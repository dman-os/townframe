//! CreateDoc: found a document in a drawer.

use std::sync::Arc;

use big_cabinet_core::dmeta::Attribution;
use big_cabinet_core::dmeta::MultibaseKey;
use big_hive::DocReservation;
use big_hive::Principal;
use big_hive::coordinator::PlanError;
use big_hive::document::Rejected;
use keyhive_core::principal::individual::id::IndividualId;
use keyline::power::Power;
use sqlite_rs::SqlError;

use super::access::Creation;
use super::commands;
use super::commands::Kind;
use super::commands::Record;
use super::commands::State;
use super::pipeline::Plan;
use super::pipeline::digest;
use super::*;
use crate::hive::Founding;
use crate::hive::Hive;

/// Found the reserved document with its whole first history, its entry in the drawer it is created
/// in, and its command's receipt, in one plan: a crash leaves all of them or none. `false` when the
/// command id was taken in the meantime, which writes nothing; the caller answers from the row that
/// took it.
pub(crate) async fn found(
    hive: &Arc<Hive>,
    individual: IndividualId,
    creation: Option<Creation>,
    reservation: &DocReservation,
    history: Automerge,
    done: Option<Record>,
) -> Result<bool, DocsError> {
    let document = crate::hive::doc_id(reservation.id());
    let mut plan = big_hive::Plan::<_, SqlError>::new(hive);
    let mut founding = Founding::new().with_history(history).reserved(reservation);
    let mut listed = None;
    if let Some(creation) = creation {
        founding = founding.rooted(vec![(Principal::Id(creation.root), Power::Edit)]);
        plan.edit(&creation.handle, creation.individual, creation.listing);
        let added_by = MultibaseKey::try_from(creation.individual.to_bytes().as_slice())
            .expect("a device id is a valid ed25519 key")
            .to_string();
        listed = Some((creation.index, creation.roster, added_by));
    }
    plan.found(individual, founding.into_new_doc())
        .map_err(|error| match error {
            big_hive::CreateError::Unstorable => DocsError::ResourceRefused {
                reason: error.to_string(),
            },
            big_hive::CreateError::Refused => DocsError::Denied,
            big_hive::CreateError::Draining => repository(error),
        })?;
    let rows = Arc::new((done, listed.clone(), document.clone()));
    plan.with_rows(move |tx| {
        let rows = Arc::clone(&rows);
        Box::pin(async move {
            let (done, listed, document) = &*rows;
            if let Some(done) = done {
                commands::record(tx, done).await?;
            }
            if let Some((index, roster, added_by)) = listed {
                index
                    .created(tx, roster, document, Some(added_by.clone()))
                    .await?;
            }
            Ok(())
        })
    });
    match hive.write_docs(plan).await {
        Ok(_) => {}
        Err(PlanError::Rows(SqlError::NoRows)) => return Ok(false),
        // The seat lost the drawer after it was asked for.
        Err(
            PlanError::Denied { .. }
            | PlanError::Founding { .. }
            | PlanError::Refused {
                why: Rejected::Denied | Rejected::Unreadable,
                ..
            },
        ) => return Err(DocsError::Denied),
        Err(error) => return Err(repository(format!("{error:?}"))),
    }
    if let Some((index, _, _)) = listed {
        index.listing_committed(vec![document]);
    }
    Ok(true)
}

impl DocsService {
    async fn create(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        params: CreateDoc,
    ) -> Result<WriteReceipt, DocsError> {
        let instr_start = web_time::Instant::now(); // INSTR
        let caller = self.datum_invocation(context, metadata).await?;
        let actor = &caller.signer;
        self.authorize(
            context,
            &caller.authority,
            AccessRequest::Create(params.drawer),
        )
        .await?;
        let kinds = Self::create_kinds(&caller.authority, params.drawer);
        if params.datums.keys().any(|key| !kinds.allows(key)) {
            return Err(DocsError::Denied);
        }
        let instr_authorized = instr_start.elapsed(); // INSTR
        let owner_id = caller.originating_actor;
        let request_digest = digest(&(
            "create",
            actor.actor_id,
            owner_id,
            params.drawer,
            &params.datums,
        ));
        if let Some(receipt) = self
            .replay(&params.command, request_digest, actor.actor_id)
            .await?
        {
            return Ok(receipt);
        }
        let set = self.codec.schemas(params.datums, &BTreeSet::new())?;
        // The document's identity is known before it exists, because its claims and its entry in
        // the drawer name it. A reservation is not durable.
        let reservation = self.hive.reserve_doc();
        let doc_id = crate::hive::doc_id(reservation.id());
        let (individual, creation) = self
            .creation(context, owner_id, params.drawer, &doc_id)
            .await?;
        let mut plan = Plan {
            document: doc_id.clone(),
            doc_uuid: Uuid7::new(),
            actor: self.attributed(actor, individual).await?,
            individual,
            set,
            remove: BTreeSet::new(),
            now: jiff::Timestamp::now(),
            predecessors: BTreeMap::new(),
            aliases: BTreeMap::new(),
        };
        let initial = self
            .initial_content(context, caller.via, individual, &mut plan, Automerge::new())
            .await?;
        let instr_staged = instr_start.elapsed(); // INSTR
        let heads = sorted(initial.get_heads());
        let done = Record {
            command: params.command.clone(),
            kind: Kind::Create,
            digest: request_digest,
            actor: actor.actor_id,
            document: doc_id.clone(),
            detail: None,
            state: State::Done,
            heads: heads.clone(),
        };
        let founded = found(
            &self.hive,
            individual,
            creation,
            &reservation,
            initial,
            Some(done),
        )
        .await?;
        tracing::debug!(target: "instr", ?instr_authorized, ?instr_staged, total = ?instr_start.elapsed(), "INSTR create timing"); // INSTR
        if founded {
            Ok(WriteReceipt { doc_id, heads })
        } else {
            self.replayed(&params.command, request_digest, actor.actor_id)
                .await
        }
    }

    /// Who founds `document` in `drawer`, and how the drawer comes to own and list it.
    pub(super) async fn creation(
        &self,
        context: &RequestContext,
        actor: Option<Uuid7>,
        drawer: DrawerId,
        document: &DocId,
    ) -> Result<(IndividualId, Option<Creation>), DocsError> {
        let creation = self
            .access
            .creation(context, actor, drawer, document)
            .await
            .map_err(access_error)?;
        let individual = match &creation {
            Some(creation) => creation.individual,
            None => self.acting.for_drawer(drawer).await,
        };
        Ok((individual, creation))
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
