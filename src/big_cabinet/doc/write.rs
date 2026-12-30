//! WriteDatums: set and remove whole datum values under an explicit write condition.

use big_hive::DocEdit;
use big_hive::ReadError;
use big_hive::coordinator::PlanError;
use big_hive::document::OpError;
use big_hive::document::Rejected;

use super::commands::Kind;
use super::commands::State;
use super::pipeline::Failure;
use super::pipeline::Plan;
use super::pipeline::digest;
use super::*;

impl DocsService {
    pub(super) async fn write(
        &self,
        context: &RequestContext,
        caller: Invocation<DocScope>,
        params: WriteDatums,
    ) -> Result<WriteReceipt, DocsError> {
        let instr_start = web_time::Instant::now(); // INSTR
        let actor = &caller.signer;
        let kinds = self
            .authorize_write(context, &caller.authority, &params.doc_id)
            .await?;
        self.authorize_drawer_write(&caller.authority, &params.doc_id, params.drawer)
            .await?;
        if params
            .set
            .keys()
            .chain(params.remove.iter())
            .any(|key| !kinds.allows(key))
        {
            return Err(DocsError::Denied);
        }
        // Conditions can disclose datum versions in a conflict even for untouched keys.
        if let WriteMode::IfDatumsUnchanged { datums } = &params.mode {
            let readable = self
                .authorize_read(context, &caller.authority, &params.doc_id)
                .await?;
            for key in datums.keys() {
                if !readable.allows(key) {
                    return Err(DocsError::Denied);
                }
                if key.tag().as_str() == Dmeta::ID {
                    return Err(DocsError::SystemDatum {
                        datum_key: key.clone(),
                    });
                }
            }
        }
        // The full request includes the drawer that selects the attributing device,
        // but not the invocation handles (which can change across a retry).
        let actor_id = actor.actor_id;
        let command = if let Some(command) = &params.command {
            let digest = digest(&("write", actor_id, &params));
            if let Some(receipt) = self.replay(command, digest, actor_id).await? {
                return Ok(receipt);
            }
            Some((command.clone(), digest))
        } else {
            None
        };
        let instr_authorized = instr_start.elapsed(); // INSTR
        let set = self.codec.schemas(params.set, &params.remove)?;
        let individual = self.acting.for_drawer(params.drawer).await;
        let plan = Plan {
            document: params.doc_id.clone(),
            doc_uuid: Uuid7::new(),
            actor: self.attributed(actor, individual).await?,
            individual,
            set,
            remove: params.remove,
            now: jiff::Timestamp::now(),
            predecessors: BTreeMap::new(),
            aliases: BTreeMap::new(),
        };
        let commit = self
            .prepare_write(
                context,
                Authorization {
                    authority: caller.handle,
                    signer: caller.via,
                },
                params.mode,
                plan,
                params.command.as_ref(),
            )
            .await?;
        let doc_id = params.doc_id;
        // Staging is cancellable and has no durable effects. From the first SQL
        // insert through settlement the service owns the command, even if the
        // caller drops its reply. Only an ambiguous commit needs boot recovery.
        let result = if let Some((command, digest)) = command {
            let commands = self.commands.clone();
            self.tasks
                .spawn(async move {
                    commands
                        .begin(
                            &command,
                            Kind::Write,
                            digest,
                            actor_id,
                            Some(&doc_id),
                            None,
                            None,
                        )
                        .await?;
                    match commit.await {
                        Ok(heads) => {
                            commands.advance(&command, State::Done, &heads).await?;
                            Ok(WriteReceipt { doc_id, heads })
                        }
                        Err(Failure::Refused(error)) => {
                            commands.discard(&command).await?;
                            Err(error)
                        }
                        Err(Failure::Ambiguous(error)) => Err(error),
                    }
                })
                .ok_or(ContextError::Cancelled)?
                .await
                .expect("datum command task panicked")
        } else {
            commit
                .await
                .map(|heads| WriteReceipt { doc_id, heads })
                .map_err(Failure::into_error)
        };
        tracing::debug!(target: "instr", ?instr_authorized, total = ?instr_start.elapsed(), "INSTR write timing"); // INSTR
        result
    }

    /// Verify, stage and sign a plan's change. The returned future owns the
    /// final authority check and submission, not a borrow of the request.
    ///
    /// Three steps run on the document's own loop, each seeing the document as it is when it runs
    /// (the hive does not hold the document across them: remote changes may land between, which
    /// is the whole difference from `big_repo`'s `with_document`): the checks (the condition,
    /// the gate over every touched datum, the predecessors of their claims), the dry staging that
    /// derives the claims to sign, and the real staging that commits. The signatures are made
    /// between the dry and the real pass, off the loop.
    ///
    /// The change is built at the heads the checks passed at. A condition that names what the
    /// document must not have done since (`IfDocUnchanged`, `IfDatumsUnchanged`) is the hive's
    /// to enforce: the real pass says `if_heads(base)`, which the document's machine checks
    /// against its live heads in the very serialization that applies the change, so of any
    /// number of writes that expect the same heads at most one commits. A refusal names the
    /// datum versions as they now stand, which is `condition` run again.
    pub(super) async fn prepare_write(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        mode: WriteMode,
        mut plan: Plan,
        command: Option<&CommandId>,
    ) -> Result<impl Future<Output = Result<Vec<ChangeHash>, Failure>> + Send + use<>, DocsError>
    {
        let instr_start = web_time::Instant::now(); // INSTR
        let doc_id = plan.document.clone();
        let document = self.handle(&doc_id).await?;
        let plan_individual = plan.individual;
        let instr_handle = instr_start.elapsed(); // INSTR
        let (base, predecessors) = {
            let (doc_id, mode, keys) = (
                doc_id.clone(),
                mode.clone(),
                plan.keys().cloned().collect::<Vec<_>>(),
            );
            Self::on_doc(&document, move |doc| -> Result<_, DocsError> {
                let base = Self::condition(&doc_id, doc, &mode)?;
                let gate = Gate::new(doc, &base);
                for key in &keys {
                    unaccepted(gate.verify(key)).map_err(|verdict| DocsError::BaseNotAccepted {
                        datum_key: key.clone(),
                        verdict,
                    })?;
                }
                let mut predecessors = BTreeMap::new();
                for key in &keys {
                    let ids = predecessor_ids(doc, key, &base, HistoryBudget::default()).map_err(
                        |error| DocsError::BaseNotAccepted {
                            datum_key: key.clone(),
                            verdict: Unaccepted::Pending {
                                reason: format!("predecessors: {error:?}"),
                            },
                        },
                    )?;
                    predecessors.insert(key.clone(), ids);
                }
                Ok((base, predecessors))
            })
            .await??
        };
        plan.predecessors = predecessors;
        let (plan, claims) = {
            let codec = Arc::clone(&self.codec);
            document
                .read_at(base.clone(), move |tx| {
                    let mut plan = plan;
                    let claims = codec.stage(tx, &mut plan, None);
                    (plan, claims)
                })
                .await
                .map_err(|error| Self::read_failure(&doc_id, error))?
        };
        let claims = claims?;
        let instr_staged = instr_start.elapsed(); // INSTR
        let signatures = self.sign(context, authorization.signer, &claims).await?;
        // A command still needs to claim its row after signing. Without claims
        // there was no signing call at all, even though actor metadata can change.
        let recheck_signer = claims.is_empty() || command.is_some();
        let instr_signed = instr_start.elapsed(); // INSTR
        let options = match command {
            Some(command) => CommitOptions::default().with_message(command.as_str()),
            None => CommitOptions::default(),
        };
        let conditional = matches!(
            mode,
            WriteMode::IfDocUnchanged { .. } | WriteMode::IfDatumsUnchanged { .. }
        );
        let codec = Arc::clone(&self.codec);
        let mut edit = DocEdit::new(move |tx| -> Result<(), OpError<DocsError>> {
            let mut plan = plan;
            codec
                .stage(tx, &mut plan, Some((&claims, &signatures)))
                .map_err(OpError::Typed)?;
            Ok(())
        })
        .at(base.clone())
        .refuse_absent()
        .commit_with(options);
        if conditional {
            edit = edit.if_heads(base);
        }
        let authority = self.authority.clone();
        let context = context.clone();
        Ok(async move {
            let inspect = async |capability| {
                authority
                    .call(
                        context.child(),
                        big_cabinet_core::authority::InspectCapability { capability },
                    )
                    .await
                    .map_err(authority_error)
            };
            if recheck_signer {
                inspect(authorization.signer).await?;
            }
            if authorization.authority != authorization.signer {
                inspect(authorization.authority).await?;
            }
            context.validate().map_err(DocsError::from)?;
            let edited = match document.edit(plan_individual, edit).await {
                Ok(edited) => edited,
                Err(PlanError::Refused {
                    why: Rejected::Aborted(error),
                    ..
                }) => return Err(Failure::Refused(error)),
                Err(PlanError::Refused {
                    why: Rejected::HeadsMoved { .. },
                    ..
                }) => {
                    return Err(Failure::Refused(
                        Self::on_doc(&document, move |doc| Self::moved(&doc_id, doc, &mode))
                            .await?,
                    ));
                }
                Err(error) => return Err(Self::edit_failure(&doc_id, error)),
            };
            let heads = edited.heads;
            tracing::debug!(target: "instr", ?instr_handle, ?instr_staged, ?instr_signed, committed = ?instr_start.elapsed(), "INSTR commit_write timing"); // INSTR
            Ok(heads)
        })
    }
}

impl DocsService {
    /// The refusal for a read the hive answered with something other than the value.
    pub(super) fn read_failure(doc_id: &DocId, error: ReadError) -> DocsError {
        match error {
            ReadError::UnknownHeads(heads) => DocsError::UnknownHeads {
                doc_id: doc_id.clone(),
                heads,
            },
            ReadError::Absent => DocsError::DocNotFound {
                doc_id: doc_id.clone(),
            },
            ReadError::Unreadable => DocsError::Denied,
            ReadError::NotYet(why) => DocsError::Pending {
                reason: format!("document {doc_id} is {why:?}"),
            },
        }
    }

    /// What a write the hive did not commit means for its command. A refusal is definite: the
    /// writer may not write the document (keyhive refused to encrypt for it: the old
    /// `NoWriteAccess`, a capability can authorize a write the node's own standing refuses), or
    /// the document is not in a state to be written. A failure of the hive's own leaves the
    /// outcome to the boot pass.
    fn edit_failure(
        doc_id: &DocId,
        error: PlanError<DocsError, std::convert::Infallible>,
    ) -> Failure {
        match error {
            PlanError::Absent(_) => Failure::Refused(DocsError::DocNotFound {
                doc_id: doc_id.clone(),
            }),
            PlanError::Denied { .. }
            | PlanError::Refused {
                why: Rejected::Denied | Rejected::Unreadable,
                ..
            } => Failure::Refused(DocsError::Denied),
            PlanError::Refused {
                why: Rejected::UnknownHeads(heads),
                ..
            } => Failure::Refused(DocsError::UnknownHeads {
                doc_id: doc_id.clone(),
                heads,
            }),
            PlanError::Refused {
                why: Rejected::Parked | Rejected::NotYet(_),
                ..
            } => Failure::Refused(DocsError::Pending {
                reason: format!("document {doc_id} cannot take a write yet"),
            }),
            error => Failure::Ambiguous(rejected(error)),
        }
    }

    /// The refusal of a conditional write whose document moved while its claims were signed:
    /// the condition against the document as it is now, or, if that holds, a conflict naming
    /// the datum versions as they stand.
    fn moved(doc_id: &DocId, doc: &Automerge, mode: &WriteMode) -> DocsError {
        let current = match Self::condition(doc_id, doc, mode) {
            Err(error) => return error,
            Ok(current) => current,
        };
        let datums = match mode {
            WriteMode::IfDatumsUnchanged { datums } => {
                Self::datum_heads(doc, &current, datums.keys().cloned())
                    .into_iter()
                    .map(|(key, heads)| (key, datum_version(doc, heads)))
                    .collect()
            }
            _ => BTreeMap::new(),
        };
        DocsError::Conflict {
            heads: current,
            datums,
        }
    }
}

impl Handler<WriteDatums> for DocsService {
    async fn call(
        &self,
        request: Envelope<WriteDatums>,
    ) -> Result<ResponseEnvelope<WriteReceipt>, DocsError> {
        let caller = self
            .datum_invocation(&request.context, &request.metadata)
            .await?;
        Ok(self
            .write(&request.context, caller, request.params)
            .await?
            .into())
    }
}

impl DocsRepo {
    /// A trusted local service may use its own docs grant to write as an authenticated
    /// caller. Possession of the repository, not a field on the RPC, selects this path.
    /// Both handles must still be live and the write remains limited by the service grant.
    pub async fn write_on_behalf(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        params: WriteDatums,
    ) -> Result<WriteReceipt, DocsError> {
        context.validate()?;
        let service = Arc::clone(&self.service);
        let context = context.clone();
        let owner = self.local_calls.clone();
        let task = self
            .local_calls
            .spawn(async move {
                let write = async {
                    let caller = service
                        .capabilities
                        .on_behalf(&context, authorization)
                        .await
                        .map_err(authority_error)?;
                    service.write(&context, caller, params).await
                };
                tokio::select! {
                    biased;
                    result = write => result,
                    _ = owner.cancelled() => Err(ContextError::Cancelled.into()),
                    _ = context.cancellation.cancelled() => Err(ContextError::Cancelled.into()),
                    _ = context.expired() => Err(ContextError::DeadlineExceeded.into()),
                }
            })
            .ok_or(ContextError::Cancelled)?;
        n0_future::task::AbortOnDropHandle::new(task)
            .await
            .expect("local datum write task panicked")
    }
}
