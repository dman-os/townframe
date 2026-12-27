//! CreateDoc: create a document, place it, and settle its command row.

use big_cabinet_core::dmeta::Attribution;
use big_cabinet_core::dmeta::MultibaseKey;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::commands::Detail;
use super::commands::Kind;
use super::commands::State;
use super::pipeline::Plan;
use super::pipeline::digest;
use super::*;
use crate::hive::Founding;

impl DocsService {
    async fn create(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: CreateDoc,
    ) -> Result<WriteReceipt, DocsError> {
        let instr_start = web_time::Instant::now(); // INSTR
        let caller = self
            .invocation(context, metadata, params.capability)
            .await?;
        let actor = &caller.signer;
        self.authorize(
            context,
            &caller.authority,
            AccessRequest::Create {
                placement: &params.placement,
            },
        )
        .await?;
        let kinds = Self::create_kinds(&caller.authority, &params.placement);
        if params.datums.keys().any(|key| !kinds.allows(key)) {
            return Err(DocsError::Denied);
        }
        // A scoped handle authorizes the placement but cannot prove current curation.
        // Check it before replay, schema validation, or any reservation.
        let owned = if let Some(drawer) = crate::drawer::owned_drawer(&params.placement) {
            let device = self
                .access
                .owned_founder(&drawer)
                .await
                .map_err(access_error)?
                .ok_or(DocsError::Denied)?;
            let root = Identifier::from_bytes(drawer.to_bytes32().expect("authorized drawer id"))
                .map_err(|_| DocsError::InvalidDocId { doc_id: drawer })?;
            Some((device, root))
        } else {
            None
        };
        let instr_authorized = instr_start.elapsed(); // INSTR
        let owner_id = caller.originating_actor;
        let request_digest = digest(&(
            "create",
            actor.actor_id,
            owner_id,
            &params.placement,
            &params.datums,
        ));
        if let Some(receipt) = self
            .replay(&params.command, request_digest, actor.actor_id)
            .await?
        {
            return Ok(receipt);
        }
        let set = self.codec.schemas(params.datums, &BTreeSet::new())?;
        let (individual, founding) = match owned {
            Some((device, root)) => (
                device,
                Founding::new().rooted(vec![(big_hive::Principal::Id(root), Power::Edit)]),
            ),
            None => (
                self.acting.for_placement(&params.placement).await,
                Founding::new(),
            ),
        };
        let attributed = self.attributed(actor, individual).await?;
        self.commands
            .begin(
                &params.command,
                Kind::Create,
                request_digest,
                actor.actor_id,
                None,
                Some(&params.placement),
                Some(&Detail::Create { owner_id }),
            )
            .await?;
        // The document's identity is known before it exists, because its claims name it. Nothing
        // is durable about the reservation: the founding below commits the document with all of
        // its content in one transaction, or nothing, so a crash before it leaves a command row
        // whose document the hive does not hold, which boot recovery discards.
        let reservation = self.hive.reserve_doc();
        let doc_id = crate::hive::doc_id(reservation.id());
        self.commands.set_document(&params.command, &doc_id).await?;
        let mut plan = Plan {
            document: doc_id.clone(),
            doc_uuid: Uuid7::new(),
            actor: attributed,
            individual,
            set,
            remove: BTreeSet::new(),
            now: jiff::Timestamp::now(),
            predecessors: BTreeMap::new(),
            aliases: BTreeMap::new(),
        };
        let initial = match self
            .initial_content(context, caller.via, individual, &mut plan, Automerge::new())
            .await
        {
            Ok(initial) => initial,
            Err(error) => {
                self.commands.discard(&params.command).await?;
                return Err(error);
            }
        };
        let instr_staged = instr_start.elapsed(); // INSTR
        let heads = sorted(initial.get_heads());
        self.found(
            founding.with_history(initial).reserved(&reservation),
            individual,
        )
        .await?;
        let instr_committed = instr_start.elapsed(); // INSTR
        self.commands
            .advance(&params.command, State::Committed, &heads)
            .await?;
        self.settle_create(
            context,
            &params.command,
            owner_id,
            &doc_id,
            &params.placement,
            &heads,
        )
        .await?;
        tracing::debug!(target: "instr", ?instr_authorized, ?instr_staged, ?instr_committed, total = ?instr_start.elapsed(), "INSTR create timing"); // INSTR
        Ok(WriteReceipt { doc_id, heads })
    }

    /// `actor` as it is attributed when it writes as `individual`. The gate requires an attribution
    /// certificate's issuer to be the author key the change's Automerge actor names, and the
    /// authority issues its certificates with the node key, so an actor writing as one of the
    /// node's realm devices gets a certificate of that pair, issued and signed by the device: the
    /// same binding (actor id, key, URL) with the device as issuer. It is made on every such write;
    /// signing is deterministic, so the certificate is the same one each time. Writing as the node's
    /// own individual keeps the authority's certificate.
    pub(super) async fn attributed(
        &self,
        actor: &Actor,
        individual: IndividualId,
    ) -> Result<Actor, DocsError> {
        if individual == self.acting.identity() {
            return Ok(actor.clone());
        }
        let attribution = Attribution {
            issuer: MultibaseKey::try_from(
                keyhive_crypto::identifier::Identifier::from(individual)
                    .to_bytes()
                    .as_slice(),
            )
            .map_err(repository)?,
            actor_uuid: actor.actor_id,
            pubkey: actor.public_key.clone(),
            actor_url: actor.url.clone(),
        };
        let signature = self
            .acting
            .sign_as(
                individual,
                &attribution.signing_bytes().map_err(repository)?,
            )
            .await
            .map_err(repository)?;
        let certificate = attribution
            .certificate(SignatureBytes::try_from(signature.as_slice()).map_err(repository)?)
            .map_err(repository)?;
        Ok(Actor {
            certificate,
            ..actor.clone()
        })
    }

    /// The realm device signs the whole initial history, preserving the Automerge actors.
    /// It need not itself be the root: an owned document has only the Drawer node as root.
    pub(super) async fn found(
        &self,
        founding: Founding<'_>,
        individual: IndividualId,
    ) -> Result<(), DocsError> {
        founding
            .found(&self.hive, individual)
            .await
            .map(drop)
            .map_err(|error| match error {
                big_hive::CreateError::Refused => DocsError::Denied,
                big_hive::CreateError::Unstorable => DocsError::ResourceRefused {
                    reason: error.to_string(),
                },
                big_hive::CreateError::Draining => repository(error),
            })
    }

    /// Persisted identity and content are acknowledged only once the policy has placed the
    /// document; a crash in between replays the placement from the committed row.
    pub(super) async fn settle_create(
        &self,
        context: &RequestContext,
        command: &CommandId,
        actor: Option<Uuid7>,
        document: &DocId,
        placement: &str,
        heads: &[ChangeHash],
    ) -> Result<(), DocsError> {
        self.access
            .place(context, actor, document, placement)
            .await
            .map_err(access_error)?;
        self.commands.advance(command, State::Done, heads).await
    }

    /// Stage, sign and commit a plan's change on top of `doc`, a document the hive does not hold yet:
    /// empty for a create, the origin's forked changes for a branch.
    pub(super) async fn initial_content(
        &self,
        context: &RequestContext,
        capability: CapId,
        individual: IndividualId,
        plan: &mut Plan,
        mut doc: Automerge,
    ) -> Result<Automerge, DocsError> {
        doc.set_actor(doc_actor(&individual.to_bytes(), &plan.document));
        let claims = if doc.get_heads().is_empty() {
            // A create's dry pass commits on a throwaway empty document instead of rolling back:
            // `Transaction::rollback` undoes a transaction's ops one by one, which for a large
            // initial insert costs several times the staging itself (a 240 KB Text: ~2.3 s of a
            // 2.7 s create in release, ~26 s of 33 s in debug). Committing is O(1) and the scratch
            // document is dropped. A fork (branch) keeps the rollback: its plan is one small
            // datum, and a scratch copy would have to clone the whole fork.
            let mut scratch = Automerge::new();
            scratch.set_actor(doc.get_actor().clone());
            let mut tx = scratch.transaction();
            let claims = self.codec.stage(&mut tx, plan, None)?;
            tx.commit();
            claims
        } else {
            let mut tx = doc.transaction();
            let claims = self.codec.stage(&mut tx, plan, None)?;
            tx.rollback();
            claims
        };
        let signatures = self.sign(context, capability, &claims).await?;
        let mut tx = doc.transaction();
        self.codec
            .stage(&mut tx, plan, Some((&claims, &signatures)))?;
        tx.commit();
        Ok(doc)
    }
}

impl Handler<CreateDoc> for DocsService {
    async fn call(
        &self,
        request: Envelope<CreateDoc>,
    ) -> Result<ResponseEnvelope<WriteReceipt>, DocsError> {
        Ok(self
            .create(&request.context, &request.metadata, request.params)
            .await?
            .into())
    }
}
