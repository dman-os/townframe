//! The two-phase write pipeline and boot recovery shared by create, write, and branch.

use big_cabinet_core::datum::reconcile_json_in;
use big_cabinet_core::dpath::DpathClaim;

use super::commands::Detail;
use super::commands::Kind;
use super::commands::Row;
use super::commands::State;
use super::*;

/// What the real pass of a write stages from the dry pass: the claims it derived and the
/// signatures over them.
pub(super) type Signed<'a> = (
    &'a BTreeMap<DatumKey, DatumClaim>,
    &'a BTreeMap<DatumKey, SignatureBytes>,
);

/// What a write intends, fixed before its first transaction so that the transaction it signs and
/// the transaction it commits are built from identical inputs.
pub(crate) struct Plan {
    pub(super) document: DocId,
    /// The `docUuid` bound to the document if it has none yet; see [`Dmeta::doc_uuid`].
    pub(super) doc_uuid: Uuid7,
    pub(super) actor: Actor,
    /// The individual of the hive the change is made as: the node's realm device in the drawer the
    /// write names (or is created in), or the steward running a membership batch.
    pub(super) individual: keyhive_core::principal::individual::id::IndividualId,
    pub(super) set: BTreeMap<DatumKey, (SchemaHandle, Json)>,
    pub(super) remove: BTreeSet<DatumKey>,
    pub(super) now: jiff::Timestamp,
    pub(super) predecessors: BTreeMap<DatumKey, Vec<SignatureId>>,
    /// Aliases minted for slots that had none when the plan was first staged.
    pub(super) aliases: BTreeMap<DatumKey, Uuid7>,
}

impl Plan {
    pub(crate) fn change_datums(
        document: DocId,
        individual: keyhive_core::principal::individual::id::IndividualId,
        actor: Actor,
        set: BTreeMap<DatumKey, (SchemaHandle, Json)>,
        remove: BTreeSet<DatumKey>,
        predecessors: BTreeMap<DatumKey, Vec<SignatureId>>,
    ) -> Self {
        Self {
            document,
            doc_uuid: Uuid7::new(),
            actor,
            individual,
            set,
            remove,
            now: jiff::Timestamp::now(),
            predecessors,
            aliases: BTreeMap::new(),
        }
    }

    pub(super) fn keys(&self) -> impl Iterator<Item = &DatumKey> {
        self.set.keys().chain(self.remove.iter())
    }
}

/// The result of a write that failed. `Ambiguous` means the change may already be committed in
/// memory while its persistence failed: its command row must survive for the boot pass to settle.
pub(super) enum Failure {
    Refused(DocsError),
    Ambiguous(DocsError),
}

impl From<DocsError> for Failure {
    fn from(error: DocsError) -> Self {
        Self::Refused(error)
    }
}

impl Failure {
    pub(super) fn into_error(self) -> DocsError {
        match self {
            Self::Refused(error) | Self::Ambiguous(error) => error,
        }
    }
}

/// The refusal for a value the write could not read back: one over the read budget says which
/// limit and how far over, so a client can act on it. The write reads under the default budget,
/// so the maximum is the default's, and the read stopped at the first step that did not fit, so
/// the observed amount is what the limit had already spent plus that step's need.
fn native_read_refusal(key: &DatumKey, error: NativeReadError) -> DocsError {
    match error {
        NativeReadError::ResourceLimit {
            limit,
            needed,
            available,
        } => {
            let maximum = limit.default_maximum();
            DocsError::ValueTooLarge {
                datum_key: key.clone(),
                limit,
                observed: (maximum - available + needed) as u64,
                maximum: maximum as u64,
            }
        }
        error => DocsError::InvalidValue {
            datum_key: key.clone(),
            reason: format!("{error:?}"),
        },
    }
}

pub(crate) fn digest(value: &impl serde::Serialize) -> [u8; 32] {
    *blake3::hash(&serde_json::to_vec(value).expect("a request serializes")).as_bytes()
}

/// What the closures that run on a document's own loop need of the service: they are `'static`,
/// which a borrow of the service is not, so the schemas travel in their own `Arc`.
pub(crate) struct Codec {
    pub(super) schema_repo: Arc<SchemaRepo>,
    pub(super) raw: CompiledSchema,
    pub(super) dmeta: DmetaSchema,
    pub(super) branch: SchemaHandle,
}

impl DocsService {
    /// The receipt of a completed command, `None` for an unknown one, and a refusal for a command
    /// still in flight or reused for a different request.
    pub(super) async fn replay(
        &self,
        command: &CommandId,
        digest: [u8; 32],
        signer: Uuid7,
    ) -> Result<Option<WriteReceipt>, DocsError> {
        let Some(row) = self.commands.get(command).await? else {
            return Ok(None);
        };
        if row.digest != digest || row.actor != signer {
            return Err(DocsError::CommandReused {
                command: command.clone(),
            });
        }
        match row.state {
            State::Done => Ok(Some(WriteReceipt {
                doc_id: row.document.expect("a done command names its document"),
                heads: row.heads,
            })),
            State::Pending | State::Committed => Err(DocsError::CommandInFlight {
                command: command.clone(),
            }),
        }
    }
}

impl Codec {
    pub(crate) fn new(schema_repo: Arc<SchemaRepo>) -> Self {
        let core = |tag: &str| {
            schema_repo
                .resolve_for_read(tag)
                .expect("SchemaRepo always registers the core datums")
        };
        let (dmeta, branch) = (core(Dmeta::ID), core(BranchPath::ID));
        Self {
            schema_repo,
            raw: CompiledSchema::compile(serde_json::json!({})).expect("the empty schema compiles"),
            dmeta: DmetaSchema::new(dmeta.compiled().clone())
                .expect("dmeta's member declarations compile on their own"),
            branch,
        }
    }

    pub(crate) fn schemas(
        &self,
        set: BTreeMap<DatumKey, Json>,
        remove: &BTreeSet<DatumKey>,
    ) -> Result<BTreeMap<DatumKey, (SchemaHandle, Json)>, DocsError> {
        for key in set.keys().chain(remove.iter()) {
            if is_system(key) {
                return Err(DocsError::SystemDatum {
                    datum_key: key.clone(),
                });
            }
            if set.contains_key(key) && remove.contains(key) {
                return Err(DocsError::SetAndRemoved {
                    datum_key: key.clone(),
                });
            }
        }
        set.into_iter()
            .map(|(key, value)| {
                if key.tag().as_str() == DpathClaim::ID {
                    DpathClaim::slot_dpath(key.slot_bytes()).map_err(|error| {
                        DocsError::InvalidSlot {
                            datum_key: key.clone(),
                            reason: error.to_string(),
                        }
                    })?;
                }
                let schema = self
                    .schema_repo
                    .require_for_write(key.tag().as_str())
                    .map_err(|_| DocsError::UnknownSchema {
                        datum_tag: key.tag().to_string(),
                    })?;
                // The write reads each value back under the default budget after reconciling it,
                // and reconciling a text costs per character. Refusing here, before the command
                // row is begun or any transaction opened, charges the incoming JSON the same
                // budget so an oversized value is refused with the same error in microseconds.
                NativeReadBudget::default()
                    .charge_json(&value)
                    .map_err(|error| native_read_refusal(&key, error))?;
                Ok((key, (schema, value)))
            })
            .collect()
    }

    /// Apply a plan to a transaction and derive the claim each touched datum's signature covers.
    ///
    /// The value a claim covers is read back from the transaction after the content mutation, not
    /// taken from the caller's JSON, and the alias it names is the smallest one visible in the
    /// transaction. `signed: None` is the dry pass: it stages with placeholder signatures so that
    /// every refusal — including dmeta's — surfaces before anything is signed, and the caller then
    /// discards the transaction. `signed: Some((claims, signatures))` is the real pass: the claims
    /// are the dry pass's, whose value is not read and hashed again, and the signatures cover them.
    pub(crate) fn stage(
        &self,
        tx: &mut Transaction<'_>,
        plan: &mut Plan,
        signed: Option<Signed<'_>>,
    ) -> Result<BTreeMap<DatumKey, DatumClaim>, DocsError> {
        let datums = match tx.get(automerge::ROOT, "datums").map_err(repository)? {
            Some((Value::Object(ObjType::Map), datums)) => datums,
            Some(_) => {
                return Err(DocsError::Repository("datums is not a map".into()));
            }
            None => tx
                .put_object(automerge::ROOT, "datums", ObjType::Map)
                .map_err(repository)?,
        };
        let values: Vec<(&DatumKey, &CompiledSchema, Json)> = plan
            .set
            .iter()
            .map(|(key, (schema, value))| (key, schema.compiled(), value.clone()))
            .collect();
        for (key, schema, value) in values {
            reconcile_json_in(tx, schema, &datums, key.to_string().as_str().into(), value)
                .map_err(|error| DocsError::InvalidValue {
                    datum_key: key.clone(),
                    reason: error.to_string(),
                })?;
        }
        for key in &plan.remove {
            if tx
                .get(&datums, key.to_string())
                .map_err(repository)?
                .is_some()
            {
                tx.delete(&datums, key.to_string()).map_err(repository)?;
            }
        }
        // Only the parts of dmeta this write decides from are read: its `docUuid` bindings, the
        // aliases bound to the touched keys, the touched keys' metadata and the actor's binding.
        // Hydrating the whole drawer's dmeta here would make every write's cost grow with the
        // number of datums the document holds.
        let touched: BTreeSet<DatumKey> = plan.keys().cloned().collect();
        let mut dmeta = match tx.get(&datums, DMETA_KEY).map_err(repository)? {
            None => Dmeta::new(plan.now),
            Some(_) => Dmeta::hydrate_for(
                &*tx,
                &datums,
                DMETA_KEY.into(),
                &self.dmeta,
                &DmetaRead {
                    datums: &touched,
                    actor: plan.actor.actor_id,
                    document: &plan.document,
                },
            )
            .map_err(repository)?,
        };
        let doc_uuid = dmeta
            .doc_uuid(&plan.document, plan.doc_uuid)
            .expect("a freshly minted document UUID is unbound");
        let mut claims = BTreeMap::new();
        for key in touched.iter().cloned() {
            // `hydrate_for` already unioned `uuids` across every concurrent copy of the entry, so
            // this is the smallest alias any creator visible to this transaction gave the datum.
            let mut uuids = dmeta
                .datums
                .get(&key)
                .map(|metadata| metadata.uuids.clone())
                .unwrap_or_default();
            let chosen = match uuids.keys().next() {
                Some(chosen) => *chosen,
                None => {
                    let alias = *plan.aliases.entry(key.clone()).or_default();
                    uuids.insert(alias, true);
                    alias
                }
            };
            let claim = match signed {
                // The real pass stages the same plan at the same base as the dry pass, so the value
                // it writes is the one the dry pass read back and hashed: reading and hashing the
                // whole value again would only repeat that cost. What can differ is cheap to
                // re-check: the claim is derived again only in debug builds, where every test
                // thereby asserts that what is signed is what is stored.
                Some((claimed, _)) => {
                    let claim = claimed[&key].clone();
                    if cfg!(debug_assertions) {
                        assert_eq!(
                            DocsService::derive_claim(&*tx, &datums, plan, &key, chosen)?,
                            claim,
                            "a plan stages the same claims twice"
                        );
                    }
                    claim
                }
                None => DocsService::derive_claim(&*tx, &datums, plan, &key, chosen)?,
            };
            let removed = claim.operation == ClaimOperation::Remove;
            claims.insert(key.clone(), claim);
            let signature = match signed {
                Some((_, signatures)) => signatures[&key].clone(),
                None => SignatureBytes::try_from([0_u8; 64].as_slice())
                    .expect("64 bytes are a signature"),
            };
            let extra = dmeta
                .datums
                .get(&key)
                .map(|metadata| metadata.extra.clone())
                .unwrap_or_default();
            dmeta.datums.insert(
                key,
                DatumMetadata {
                    uuids,
                    extra,
                    updated_at: vec![plan.now],
                    deleted_at: if removed { vec![plan.now] } else { Vec::new() },
                    signatures: vec![DatumSignature {
                        extra: Default::default(),
                        actor_uuid: plan.actor.actor_id,
                        signature,
                        doc_uuid,
                        message: None,
                        inherited: None,
                    }],
                },
            );
        }
        // Give write_in the binding we intend, not a peer's current value for
        // this UUID. It compares every held copy with that binding and only
        // inserts missing ones, leaving held metadata and timestamps alone.
        dmeta.actors.insert(
            plan.actor.actor_id,
            ActorMetadata {
                extra: Default::default(),
                created_at: vec![plan.now],
                pubkey: plan.actor.public_key.clone(),
                actor_url: plan.actor.url.clone(),
                delegation: Some(plan.actor.certificate.clone()),
            },
        );
        // Only what this write changed is validated and written back: its datums' metadata, the
        // bindings it relies on. The rest of the hydrated dmeta only informed the
        // alias and `docUuid` choices above.
        dmeta
            .write_in(
                tx,
                &self.dmeta,
                &datums,
                DMETA_KEY.into(),
                &DmetaWrite {
                    datums: &touched,
                    actor: plan.actor.actor_id,
                    doc_uuid,
                },
            )
            .map_err(repository)?;
        Ok(claims)
    }
}

impl DocsService {
    pub(super) async fn sign(
        &self,
        context: &RequestContext,
        capability: CapId,
        claims: &BTreeMap<DatumKey, DatumClaim>,
    ) -> Result<BTreeMap<DatumKey, SignatureBytes>, DocsError> {
        let mut signatures = BTreeMap::new();
        for (key, claim) in claims {
            let signed = self
                .authority
                .call(
                    context.child(),
                    SignDatumClaim {
                        via: capability,
                        claim: claim.clone(),
                    },
                )
                .await
                .map_err(authority_error)?;
            assert_eq!(
                &signed.claim, claim,
                "the signer signs the claim it was given"
            );
            signatures.insert(key.clone(), signed.signature);
        }
        Ok(signatures)
    }

    /// The datum heads of every named datum at `heads`, verified: a datum that does not verify
    /// cannot match a condition taken from an earlier read.
    pub(super) fn datum_heads(
        doc: &Automerge,
        heads: &[ChangeHash],
        keys: impl Iterator<Item = DatumKey>,
    ) -> BTreeMap<DatumKey, Vec<ChangeHash>> {
        let gate = Gate::new(doc, heads);
        keys.map(|key| {
            let heads = match gate.verify(&key) {
                Verdict::Accepted { datum_heads, .. } | Verdict::Pending { datum_heads, .. } => {
                    datum_heads
                }
                Verdict::Rejected { .. } => Vec::new(),
            };
            (key, heads)
        })
        .collect()
    }

    /// The claim a datum's signature covers: its value read back from the transaction after the
    /// content mutation, hashed.
    fn derive_claim(
        tx: &Transaction<'_>,
        datums: &automerge::ObjId,
        plan: &Plan,
        key: &DatumKey,
        chosen: Uuid7,
    ) -> Result<DatumClaim, DocsError> {
        let native = NativeValue::read_at(tx, datums, key.to_string())
            .map_err(|error| native_read_refusal(key, error))?;
        Ok(DatumClaim {
            origin_document: plan.document.clone(),
            datum_key: key.clone(),
            chosen_uuid: chosen,
            actor_uuid: plan.actor.actor_id,
            operation: if native.is_none() {
                ClaimOperation::Remove
            } else {
                ClaimOperation::Set
            },
            value_cid: native.map(|native| cid_of(&encode_native(&native))),
            predecessors: plan.predecessors.get(key).cloned().unwrap_or_default(),
        })
    }

    /// Check a write's condition against the document as it is now and return the base to write
    /// from. Run once when the write is staged and again, under the same lock as the commit, when
    /// it is committed.
    pub(super) fn condition(
        doc_id: &DocId,
        doc: &Automerge,
        mode: &WriteMode,
    ) -> Result<Vec<ChangeHash>, DocsError> {
        let current = sorted(doc.get_heads());
        match mode {
            WriteMode::IfDocUnchanged { heads } => {
                check_heads(doc_id, doc, heads)?;
                if sorted(heads.clone()) != current {
                    return Err(DocsError::Conflict {
                        heads: current,
                        datums: BTreeMap::new(),
                    });
                }
                Ok(current)
            }
            WriteMode::IfDatumsUnchanged { datums } => {
                let actual = Self::datum_heads(doc, &current, datums.keys().cloned());
                let expected: BTreeMap<_, _> = datums
                    .iter()
                    .map(|(key, version)| (key.clone(), sorted(version.heads.clone())))
                    .collect();
                if actual != expected {
                    return Err(DocsError::Conflict {
                        heads: current,
                        datums: actual
                            .into_iter()
                            .map(|(key, heads)| (key, datum_version(doc, heads)))
                            .collect(),
                    });
                }
                Ok(current)
            }
            WriteMode::AtHeads { heads } => {
                check_heads(doc_id, doc, heads)?;
                Ok(sorted(heads.clone()))
            }
            WriteMode::AtCurrent => Ok(current),
        }
    }
}

impl DocsService {
    /// Settle what a crash left in the command ledger. See [`super::commands`].
    pub(super) async fn recover(&self) -> Result<(), DocsError> {
        let context = RequestContext::root();
        for row in self.commands.unresolved().await? {
            match (row.kind, row.state, row.document.clone()) {
                // The id was never reserved, so nothing was founded.
                (Kind::Create, State::Pending, None) => {
                    self.commands.discard(&row.command).await?;
                }
                (Kind::Create, State::Pending | State::Committed, Some(document)) => {
                    let heads = if row.state == State::Pending {
                        let Some(handle) = self.target_handle(&row.command, &document).await?
                        else {
                            continue;
                        };
                        let heads = Self::heads_of(&handle).await?;
                        self.commands
                            .advance(&row.command, State::Committed, &heads)
                            .await?;
                        heads
                    } else {
                        row.heads
                    };
                    let Some(Detail::Create { owner_id }) = row.detail else {
                        unreachable!("a create row records its placement authority");
                    };
                    let placement = row.placement.expect("a create row names its placement");
                    match self
                        .settle_create(
                            &context,
                            &row.command,
                            owner_id,
                            &document,
                            &placement,
                            &heads,
                        )
                        .await
                    {
                        // Curation may lapse after founding. Keep the durable root in flight
                        // for a later boot without blocking recovery of other commands.
                        Err(DocsError::Denied)
                            if crate::drawer::owned_drawer(&placement).is_some() =>
                        {
                            continue;
                        }
                        result => result?,
                    }
                }
                (Kind::Write, State::Pending, Some(document)) => {
                    let Some(handle) = self.target_handle(&row.command, &document).await? else {
                        continue;
                    };
                    let command = row.command.clone();
                    let committed =
                        Self::on_doc(&handle, move |doc| committed_change(doc, &command)).await?;
                    match committed {
                        Some(hash) => {
                            self.commands
                                .advance(&row.command, State::Done, &[hash])
                                .await?;
                        }
                        None => self.commands.discard(&row.command).await?,
                    }
                }
                (Kind::Branch, State::Pending, None) => {
                    self.commands.discard(&row.command).await?;
                }
                (Kind::Branch, State::Pending, Some(branch)) => {
                    let Some(handle) = self.target_handle(&row.command, &branch).await? else {
                        continue;
                    };
                    let heads = Self::heads_of(&handle).await?;
                    self.commands
                        .advance(&row.command, State::Committed, &heads)
                        .await?;
                    self.recover_branch(
                        &context,
                        &Row {
                            state: State::Committed,
                            heads,
                            ..row
                        },
                    )
                    .await?;
                }
                (Kind::Branch, State::Committed, Some(_)) => {
                    self.recover_branch(&context, &row).await?;
                }
                (Kind::Merge, State::Pending, Some(target)) => {
                    let Some(Detail::Merge { heads, .. }) = &row.detail else {
                        unreachable!("a merge row records its source heads")
                    };
                    let Some(handle) = self.target_handle(&row.command, &target).await? else {
                        continue;
                    };
                    // Metadata, not `get_change_by_hash`, which re-encodes the change by scanning
                    // every operation in the document just to say it exists.
                    let heads = heads.clone();
                    let merged = Self::on_doc(&handle, move |doc| {
                        heads
                            .iter()
                            .all(|head| doc.get_change_meta_by_hash(head).is_some())
                            .then(|| sorted(doc.get_heads()))
                    })
                    .await?;
                    match merged {
                        Some(heads) => {
                            self.commands
                                .advance(&row.command, State::Done, &heads)
                                .await?;
                        }
                        None => self.commands.discard(&row.command).await?,
                    }
                }
                (kind, state, document) => {
                    unreachable!("no command reaches {kind:?}/{state:?} with {document:?}")
                }
            }
        }
        self.commands.purge_done().await
    }

    /// The existing document a pending write, merge, create or branch names. `None` once the command is
    /// discarded because the document is gone, or while the document is still materializing:
    /// whether the change landed is not yet knowable then, so the row stays in flight for the
    /// next boot pass.
    async fn target_handle(
        &self,
        command: &CommandId,
        document: &DocId,
    ) -> Result<Option<DocHandle>, DocsError> {
        match self.handle(document).await {
            Ok(handle) => Ok(Some(handle)),
            Err(DocsError::DocNotFound { .. }) => {
                self.commands.discard(command).await?;
                Ok(None)
            }
            Err(DocsError::Pending { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Settle a committed branch from its row. A backlink the origin now refuses (its branch list
    /// stopped verifying after the branch was taken) leaves the row in flight rather than failing
    /// boot: the branch exists and cannot be rolled back, and the refusal is the origin's to repair.
    pub(super) async fn recover_branch(
        &self,
        context: &RequestContext,
        row: &Row,
    ) -> Result<(), DocsError> {
        match self.settle_branch(context, row).await {
            Err(
                DocsError::BaseNotAccepted { .. }
                | DocsError::DocNotFound { .. }
                | DocsError::Pending { .. },
            ) => Ok(()),
            result => result,
        }
    }
}
