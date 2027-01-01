//! BranchDoc: fork a document into a new one and announce it on its origin.

use big_cabinet_core::DatumPin;
use big_cabinet_core::DatumReference;
use big_cabinet_core::Location;
use big_cabinet_core::ReferenceDocId;

use super::commands::Detail;
use super::commands::Kind;
use super::commands::Record;
use super::commands::Row;
use super::commands::State;
use super::create::found;
use super::pipeline::Failure;
use super::pipeline::Plan;
use super::pipeline::digest;
use super::*;

impl DocsService {
    async fn branch(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: BranchDoc,
    ) -> Result<WriteReceipt, DocsError> {
        let caller = self.datum_invocation(context, metadata).await?;
        let actor = &caller.signer;
        // A branch carries the whole source into the new document, so it needs the source at
        // every kind: a source reached for fewer would leak the rest into the copy.
        let source_kinds = self
            .authorize_read(context, &caller.authority, &params.doc_id)
            .await?;
        Self::require_all(source_kinds)?;
        if !params.stealth {
            let kinds = self
                .authorize_write(context, &caller.authority, &params.doc_id)
                .await?;
            Self::require_all(kinds)?;
        }
        self.authorize(
            context,
            &caller.authority,
            AccessRequest::Create(params.drawer),
        )
        .await?;
        // The copy lands whole in the new document, so a grant on the drawer that admits fewer
        // kinds than the source holds cannot take it.
        Self::require_all(Self::create_kinds(&caller.authority, params.drawer))?;
        let owner_id = caller.originating_actor;
        let request_digest = digest(&(
            "branch",
            actor.actor_id,
            owner_id,
            &params.doc_id,
            &params.at,
            &params.path,
            params.stealth,
            params.drawer,
        ));
        if let Some(receipt) = self
            .replay(&params.command, request_digest, actor.actor_id)
            .await?
        {
            return Ok(receipt);
        }
        let origin = self.handle(&params.doc_id).await?;
        let fork = {
            let (context, doc_id, at) = (context.clone(), params.doc_id.clone(), params.at.clone());
            Self::on_doc(&origin, move |doc| -> Result<Automerge, DocsError> {
                context.validate()?;
                let heads = resolve(&doc_id, doc, &at)?;
                doc.fork_at(&heads).map_err(repository)
            })
            .await??
        };
        let reservation = self.hive.reserve_doc();
        let branch = crate::hive::doc_id(reservation.id());
        // The branch's origin: the document's branch datum, pinned at the heads the fork was cut at.
        let origin = DatumPin::new(
            Location::new(
                DatumReference::new(
                    ReferenceDocId::Concrete(params.doc_id.clone()),
                    branch_key(&params.doc_id),
                )
                .pinned(fork.get_heads()),
                None,
            )
            .expect("a location without a fragment is valid"),
        );
        let branch_value = serde_json::json!({
            "path": params.path,
            "from": origin,
        });
        let (individual, creation) = self
            .creation(context, owner_id, params.drawer, &branch)
            .await?;
        let mut plan = Plan {
            document: branch.clone(),
            doc_uuid: Uuid7::new(),
            actor: self.attributed(&self.system_actor, individual).await?,
            individual,
            set: BTreeMap::from([(
                branch_key(&branch),
                (self.codec.branch.clone(), branch_value),
            )]),
            remove: BTreeSet::new(),
            now: jiff::Timestamp::now(),
            predecessors: BTreeMap::new(),
            aliases: BTreeMap::new(),
        };
        let initial = self
            .initial_content(context, self.issuer, individual, &mut plan, fork)
            .await?;
        let heads = sorted(initial.get_heads());
        // A stealth branch is whole once it is founded. Any other still has its backlink to write,
        // which is another document's change, so its row stays open until that is done.
        let record = Record {
            command: params.command,
            kind: Kind::Branch,
            digest: request_digest,
            actor: actor.actor_id,
            document: branch.clone(),
            detail: Some(Detail::Branch {
                origin: params.doc_id,
            }),
            state: if params.stealth {
                State::Done
            } else {
                State::Committed
            },
            heads: heads.clone(),
        };
        if !found(
            &self.hive,
            individual,
            creation,
            &reservation,
            initial,
            Some(record.clone()),
        )
        .await?
        {
            return self
                .replayed(&record.command, request_digest, actor.actor_id)
                .await;
        }
        if !params.stealth {
            self.settle_branch(context, &record.into()).await?;
        }
        Ok(WriteReceipt {
            doc_id: branch,
            heads,
        })
    }

    /// Finish a committed branch from its ledger row by announcing it on its origin, and only then
    /// acknowledge it. Replayed from the row after a crash, so it is idempotent: the backlink is
    /// recognized by its commit message.
    pub(super) async fn settle_branch(
        &self,
        context: &RequestContext,
        row: &Row,
    ) -> Result<(), DocsError> {
        let (Some(branch), Some(Detail::Branch { origin })) = (&row.document, &row.detail) else {
            unreachable!("a committed branch row names its document and origin")
        };
        let command = &row.command;
        // The backlink is a write of the origin, made as the realm device of a drawer that lists it
        // and stands at Edit over it. When no local realm may write the origin there is no backlink:
        // the branch still exists, since a doc this node cannot write may be branched (ADR 026 s4).
        if let Some(individual) = self.acting.for_listed(origin).await {
            let handle = self.handle(origin).await?;
            let announced = command.clone();
            if Self::on_doc(&handle, move |doc| committed_change(doc, &announced))
                .await?
                .is_none()
            {
                let branch_datum = branch_key(branch);
                let (heads, codec, key) = (
                    row.heads.clone(),
                    Arc::clone(&self.codec),
                    branch_datum.clone(),
                );
                let value = Self::on_doc(
                    &self.handle(branch).await?,
                    move |doc| -> Result<Json, DocsError> {
                        let view = doc.fork_at(&heads).map_err(repository)?;
                        let (_, datums) = view
                            .get(automerge::ROOT, "datums")
                            .map_err(repository)?
                            .expect("a committed branch has datums");
                        hydrate_value(
                            &view,
                            &datums,
                            key.to_string().as_str().into(),
                            codec.branch.compiled(),
                        )
                        .map_err(repository)
                    },
                )
                .await??;
                let plan = Plan {
                    document: origin.clone(),
                    doc_uuid: Uuid7::new(),
                    actor: self.attributed(&self.system_actor, individual).await?,
                    individual,
                    set: BTreeMap::from([(branch_datum, (self.codec.branch.clone(), value))]),
                    remove: BTreeSet::new(),
                    now: jiff::Timestamp::now(),
                    predecessors: BTreeMap::new(),
                    aliases: BTreeMap::new(),
                };
                let commit = self
                    .prepare_write(
                        context,
                        Authorization::identity(self.issuer),
                        WriteMode::AtCurrent,
                        plan,
                        Some(command),
                    )
                    .await?;
                commit.await.map_err(Failure::into_error)?;
            }
        }
        self.commands.finish(command, &row.heads).await
    }
}

impl Handler<BranchDoc> for DocsService {
    async fn call(
        &self,
        request: Envelope<BranchDoc>,
    ) -> Result<ResponseEnvelope<WriteReceipt>, DocsError> {
        Ok(self
            .branch(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}
