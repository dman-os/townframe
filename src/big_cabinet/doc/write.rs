//! WriteDatums: set and remove whole datum values under an explicit write condition.

use super::commands::Kind;
use super::commands::State;
use super::pipeline::Failure;
use super::pipeline::Plan;
use super::pipeline::digest;
use super::*;

impl DocsService {
    async fn write(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: WriteDatums,
    ) -> Result<WriteReceipt, DocsError> {
        let instr_start = n0_future::time::Instant::now(); // INSTR
        let caller = self
            .invocation(context, metadata, params.capability)
            .await?;
        let actor = &caller.signer;
        let kinds = self
            .authorize_write(context, &caller.authority, &params.doc_id)
            .await?;
        if params
            .set
            .keys()
            .chain(params.remove.iter())
            .any(|key| !kinds.allows(key))
        {
            return Err(DocsError::Denied);
        }
        let request_digest = digest(&(
            "write",
            actor.actor_id,
            &params.doc_id,
            &params.mode,
            &params.set,
            &params.remove,
        ));
        if let Some(command) = &params.command
            && let Some(receipt) = self.replay(command, request_digest, actor.actor_id).await?
        {
            return Ok(receipt);
        }
        let instr_authorized = instr_start.elapsed(); // INSTR
        let set = self.schemas(params.set, &params.remove)?;
        if let Some(command) = &params.command {
            self.commands
                .begin(
                    command,
                    Kind::Write,
                    request_digest,
                    actor.actor_id,
                    Some(&params.doc_id),
                    None,
                    None,
                )
                .await?;
        }
        let mut plan = Plan {
            document: &params.doc_id,
            doc_uuid: Uuid7::new(),
            actor,
            set,
            remove: params.remove,
            now: jiff::Timestamp::now(),
            predecessors: BTreeMap::new(),
            aliases: BTreeMap::new(),
        };
        let result = self
            .commit_write(
                context,
                caller.via,
                &params.mode,
                &mut plan,
                params.command.as_ref(),
            )
            .await;
        tracing::debug!(target: "instr", ?instr_authorized, total = ?instr_start.elapsed(), "INSTR write timing"); // INSTR
        match (&params.command, result) {
            (Some(command), Ok(heads)) => {
                self.commands.advance(command, State::Done, &heads).await?;
                Ok(WriteReceipt {
                    doc_id: params.doc_id,
                    heads,
                })
            }
            (None, Ok(heads)) => Ok(WriteReceipt {
                doc_id: params.doc_id,
                heads,
            }),
            (Some(command), Err(Failure::Refused(error))) => {
                self.commands.discard(command).await?;
                Err(error)
            }
            (_, Err(failure)) => Err(failure.into_error()),
        }
    }

    pub(super) async fn commit_write(
        &self,
        context: &RequestContext,
        capability: CapId,
        mode: &WriteMode,
        plan: &mut Plan<'_>,
        command: Option<&CommandId>,
    ) -> Result<Vec<ChangeHash>, Failure> {
        let instr_start = n0_future::time::Instant::now(); // INSTR
        let document = self.handle(plan.document).await?;
        let instr_handle = instr_start.elapsed(); // INSTR
        let staged = document
            .with_document(|doc| -> Result<_, DocsError> {
                let instr_inner = n0_future::time::Instant::now(); // INSTR
                let base = Self::condition(plan.document, doc, mode)?;
                let gate = Gate::new(doc, &base);
                for key in plan.keys() {
                    unaccepted(gate.verify(key)).map_err(|verdict| DocsError::BaseNotAccepted {
                        datum_key: key.clone(),
                        verdict,
                    })?;
                }
                let mut predecessors = BTreeMap::new();
                for key in plan.keys() {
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
                plan.predecessors = predecessors;
                let instr_verified = instr_inner.elapsed(); // INSTR
                let tx = Self::begin(doc, &base);
                let (tx, claims) = self.stage(tx, plan, None)?;
                tx.rollback();
                tracing::debug!(target: "instr", changes = doc.get_changes(&[]).len(), ?instr_verified, staged = ?instr_inner.elapsed(), "INSTR commit_write stage split"); // INSTR
                Ok((base, claims))
            })
            .await
            .map_err(repository)??;
        let (base, claims) = staged;
        let instr_staged = instr_start.elapsed(); // INSTR
        let signatures = self.sign(context, capability, &claims).await?;
        let instr_signed = instr_start.elapsed(); // INSTR
        let committed = document
            .with_document(|doc| -> Result<_, DocsError> {
                Self::condition(plan.document, doc, mode)?;
                doc.set_actor(doc_actor(&self.node_issuer, plan.document));
                let tx = Self::begin(doc, &base);
                let (tx, _) = self.stage(tx, plan, Some((&claims, &signatures)))?;
                let options = match command {
                    Some(command) => CommitOptions::default().with_message(command.as_str()),
                    None => CommitOptions::default(),
                };
                tx.commit_with(options);
                Ok(sorted(doc.get_heads()))
            })
            .await
            .map_err(|error| match commit_refusal(&error) {
                Some(denied) => Failure::Refused(denied),
                None => Failure::Ambiguous(repository(error)),
            })?;
        tracing::debug!(target: "instr", ?instr_handle, ?instr_staged, ?instr_signed, committed = ?instr_start.elapsed(), "INSTR commit_write timing"); // INSTR
        Ok(committed?)
    }
}

impl Handler<WriteDatums> for DocsService {
    async fn call(
        &self,
        request: Envelope<WriteDatums>,
    ) -> Result<ResponseEnvelope<WriteReceipt>, DocsError> {
        Ok(self
            .write(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}
