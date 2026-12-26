//! The keyhive operations a run performs and the reads a serve makes, as functions of the keyhive
//! instance alone: they hold no state of their own and know nothing of transactions, locks or
//! names. [`Hive`](super::Hive) calls them under the right lock and writes what keyhive reports.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;

use beekem::operation::CgkaChange;
use beekem::operation::CgkaOperation;
use future_form::Sendable;
use keyhive_codec::traits::Decode;
use keyhive_core::cgka::EphemeralKeyError;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::error::not_found::NotFound;
use keyhive_core::event::Event;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_crypto::verified::Verified;
use keyline::delegation::Delegation;
use keyline::power::Power;
use sqlite_rs::SqliteDb;
use subduction_keyhive::access::KeyhiveAccess;

use super::Fail;
use super::Kh;
use super::Membership;
use super::Ref;
use super::codec;
use super::codec::Batch;
use super::codec::BatchStep;
use super::codec::FoundKind;
use super::codec::Founded;
use super::codec::Founding;
use super::codec::Principal;
use super::codec::Resource;
use super::fault;
use super::hydrate_fault;
use super::read_fault;
use crate::coordinator::DocId;
use crate::keyhive_boundary::AgentEvents;
use crate::keyhive_boundary::EventHash;
use crate::keyhive_boundary::LockedOp;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;

pub(super) async fn membership<D, S, R>(
    keyhive: &Kh<D, S, R>,
    change: Membership,
) -> Result<(), Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    use keyhive_core::principal::document::AddMemberError;
    use keyhive_core::principal::group::RevokeMemberError;
    let (Membership::Add { who, resource, .. } | Membership::Revoke { who, resource, .. }) = change;
    // A keyhive opened from the store holds neither the prekeys of the individual it is about
    // to add nor the document it changes, until told to load them.
    keyhive
        .hydrate_individuals(&[IndividualId::from(who)])
        .await
        .map_err(hydrate_fault)?;
    if let MemberedId::DocumentId(doc) = resource {
        keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
    }
    match change {
        Membership::Add { who, resource, can } => keyhive
            .add_member(who, resource, can)
            .await
            .map(|_| ())
            .map_err(|error| match error {
                AddMemberError::Hydrate(error) => hydrate_fault(error),
                AddMemberError::KeylineStorage(error) => fault(error),
                _ => Fail::Refused,
            }),
        Membership::Revoke {
            who,
            resource,
            retain_others,
        } => keyhive
            .revoke_member(who, retain_others, resource)
            .await
            .map(|_| ())
            .map_err(|error| match error {
                RevokeMemberError::Hydrate(error) => hydrate_fault(error),
                RevokeMemberError::KeylineStorage(error) => fault(error),
                _ => Fail::Refused,
            }),
    }
}

/// Take a peer's contact card: keyhive registers the individual (or merges the prekey
/// operation into the one it holds) and announces the operation, which the run then writes
/// like any prekey operation. The card's signature was checked when it was decoded; keyhive
/// refuses one that conflicts with what it holds.
pub(super) async fn receive_card<D, S, R>(
    keyhive: &Kh<D, S, R>,
    card: &ContactCard,
) -> Result<(), Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    // a keyhive opened from the store does not hold the prekeys of an individual it knew
    keyhive
        .hydrate_individuals(&[card.id()])
        .await
        .map_err(hydrate_fault)?;
    keyhive
        .receive_contact_card(card)
        .await
        .map(|_| ())
        .map_err(|_| Fail::Refused)
}

/// Hydrate what the events and the waiting ones concern, then ingest. The prekey and CGKA
/// events that applied, those not left waiting, come back, for the caller to persist.
/// (Certificates land in Keyline as keyhive receives them, inside the open transaction.)
pub(super) async fn ingest<D, S, R>(
    keyhive: &Kh<D, S, R>,
    events: Vec<StaticEvent<Ref>>,
) -> Result<
    (
        Vec<Event<Ref>>,
        HashSet<Digest<Event<Ref>>>,
        BTreeSet<DocumentId>,
    ),
    Fail,
>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let instr_start = web_time::Instant::now(); // INSTR
    let instr_events = events.len(); // INSTR
    let mut docs: BTreeSet<DocumentId> = keyhive.pending_documents().await;
    let mut individuals: BTreeSet<IndividualId> = BTreeSet::new();
    // what the waiting events concern is hydrated as what is handed in is: a retry hands in
    // nothing, and the waiting events may name an individual or a document this instance has not
    // loaded since they arrived
    let waiting_events = keyhive.pending_events().await;
    for event in events.iter().chain(&waiting_events) {
        match event {
            StaticEvent::PrekeysExpanded(signed) => {
                individuals.insert(IndividualId::from(signed.issuer()));
            }
            StaticEvent::PrekeyRotated(signed) => {
                individuals.insert(IndividualId::from(signed.issuer()));
            }
            StaticEvent::CgkaOperation(signed) => {
                let payload: CgkaOperation = signed
                    .encoded()
                    .decode()
                    .expect("a handed-in CGKA operation decodes");
                docs.insert(DocumentId::from(payload.doc_id));
                individuals.insert(IndividualId::from(signed.issuer()));
                if let CgkaChange::Add { added_id, .. } = &payload.change {
                    individuals.insert(IndividualId::from(added_id.id()));
                }
            }
            StaticEvent::Delegated(signed) => {
                let delegation: Delegation = signed
                    .encoded()
                    .decode()
                    .expect("a handed-in delegation decodes");
                individuals.insert(IndividualId::from(signed.issuer()));
                individuals.insert(IndividualId::from(delegation.audience));
            }
            StaticEvent::Revoked(signed) => {
                individuals.insert(IndividualId::from(signed.issuer()));
            }
        }
    }
    // What an operation about these individuals needs is their prekeys, which a keyhive opened
    // from the store does not hold until it is told to load them.
    keyhive
        .hydrate_individuals(&individuals.into_iter().collect::<Vec<_>>())
        .await
        .map_err(hydrate_fault)?;
    for &doc in &docs {
        keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
    }
    let instr_hydrated = instr_start.elapsed(); // INSTR
    let handed: Vec<(Digest<StaticEvent<Ref>>, StaticEvent<Ref>)> = events
        .iter()
        .map(|event| (event.digest(), event.clone()))
        .collect();
    let digests = handed.iter().map(|(digest, _)| digest.coerce()).collect();
    keyhive.ingest_unsorted_static_events(events).await;
    let waiting = keyhive.pending_event_hashes().await;
    tracing::info!(events = instr_events, waiting = waiting.len(), ?instr_hydrated, total = ?instr_start.elapsed(), "INSTR keyhive ingest timing"); // INSTR
    let mut applied = Vec::new();
    for (digest, event) in handed {
        if waiting.contains(&digest) {
            continue;
        }
        match event {
            StaticEvent::PrekeysExpanded(signed) => {
                applied.push(Event::PrekeysExpanded(Arc::new(signed)));
            }
            StaticEvent::PrekeyRotated(signed) => {
                applied.push(Event::PrekeyRotated(Arc::new(signed)));
            }
            // one that does not verify was dropped by the ingest, and is not ours to keep
            StaticEvent::CgkaOperation(signed) => {
                if let Ok(op) = signed.verify() {
                    applied.push(Event::CgkaOperation(Arc::new(op)));
                }
            }
            StaticEvent::Delegated(_) | StaticEvent::Revoked(_) => {}
        }
    }
    Ok((applied, digests, docs))
}

/// The events the individual of `keyhive` itself may see: what a connection as it may send. A
/// round on its connection tells a peer what both have standing over (the peer's events
/// intersected with these), so what only another individual of the hive may see is not sent on
/// it, however much the peer may see, and a peer cannot learn through one of our individuals what
/// another holds.
async fn own_events<D, S, R>(keyhive: &Kh<D, S, R>) -> Result<BTreeSet<EventHash>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    KeyhiveAccess::<Sendable>::event_hashes_for_agent(keyhive, Identifier::from(keyhive.id()))
        .await
        .map_err(read_fault)
}

/// Serve one read of a peer's keyhive round. The reads are the ones `subduction_keyhive`'s
/// `KeyhiveAccess` makes of a [`Keyhive`], so what a round receives is what the protocol
/// would have read itself, and they come from the store's rows without loading any document
/// (the machine does not track what this loads, so it must load nothing it would evict).
/// `IsKnownAgent` is the one read the trait implementation makes by loading the agent as a
/// document too; here a document is known by Keyline's subjects, which cover every one the
/// store holds.
pub(in crate::keyhive_driver) async fn serve<D, S, R>(
    keyhive: &Kh<D, S, R>,
    request: ServeRequest,
) -> Result<Served, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let agent = |id: [u8; 32]| {
        Identifier::from_bytes(id).expect("a served agent is an identifier the protocol decoded")
    };
    let instr_start = web_time::Instant::now(); // INSTR
    let instr_kind = match &request {
        // INSTR
        ServeRequest::TotalOps => "total_ops", // INSTR
        ServeRequest::PendingEventHashes => "pending_event_hashes", // INSTR
        ServeRequest::IsKnownAgent(_) => "is_known_agent", // INSTR
        ServeRequest::IsKnownIndividual(_) => "is_known_individual", // INSTR
        ServeRequest::EventsForAgent { .. } => "events_for_agent", // INSTR
        ServeRequest::EventHashesForAgent(_) => "event_hashes_for_agent", // INSTR
        ServeRequest::AllAgentEvents { .. } => "all_agent_events", // INSTR
        ServeRequest::SignBytes(_) => "sign_bytes", // INSTR
        ServeRequest::ContactCard => "contact_card", // INSTR
    }; // INSTR
    let mut instr_detail = String::new(); // INSTR
    let served = match request {
        ServeRequest::TotalOps => Served::TotalOps(
            KeyhiveAccess::<Sendable>::total_ops(keyhive)
                .await
                .map_err(read_fault)?,
        ),
        ServeRequest::PendingEventHashes => {
            // a set: keyhive lists it in its hash set's order, which differs between processes,
            // so it is sorted here to make the answer (and a seeded simulation run) one value
            let mut hashes = KeyhiveAccess::<Sendable>::pending_event_hashes(keyhive)
                .await
                .map_err(read_fault)?;
            hashes.sort_unstable();
            instr_detail = format!("answer={}", hashes.len()); // INSTR
            Served::PendingEventHashes(hashes)
        }
        ServeRequest::IsKnownAgent(id) => {
            let id = agent(id);
            keyhive
                .hydrate_individuals(&[IndividualId::from(id)])
                .await
                .map_err(hydrate_fault)?;
            let known = keyhive.has_agent(id).await.map_err(fault)?;
            instr_detail = format!("agent={id:?} known={known}"); // INSTR
            Served::IsKnownAgent(known)
        }
        ServeRequest::IsKnownIndividual(id) => {
            let id = IndividualId::from(agent(id));
            keyhive
                .hydrate_individuals(&[id])
                .await
                .map_err(hydrate_fault)?;
            Served::IsKnownIndividual(keyhive.has_individual(id).await)
        }
        ServeRequest::EventsForAgent { agent: id, within } => {
            let agent = agent(id);
            let mut events =
                KeyhiveAccess::<Sendable>::events_for_agent(keyhive, agent, within.as_ref())
                    .await
                    .map_err(read_fault)?;
            let instr_pre = events.len(); // INSTR
            // `own_events` is the events of the individual itself, so a request for those is
            // already restricted to them, and need not compute them a second time.
            if agent != Identifier::from(keyhive.id()) {
                let ours = own_events(keyhive).await?;
                instr_detail = format!("agent={agent:?} pre={instr_pre} own={}", ours.len()); // INSTR
                events.retain(|hash, _| ours.contains(hash));
            } else {
                instr_detail = format!("agent={agent:?} pre={instr_pre} own=self"); // INSTR
            }
            instr_detail.push_str(&format!(" post={}", events.len())); // INSTR
            Served::EventsForAgent(events)
        }
        ServeRequest::EventHashesForAgent(id) => {
            let mut hashes = KeyhiveAccess::<Sendable>::event_hashes_for_agent(keyhive, agent(id))
                .await
                .map_err(read_fault)?;
            let instr_pre = hashes.len(); // INSTR
            let ours = own_events(keyhive).await?;
            instr_detail = format!("agent={:?} pre={instr_pre} own={}", agent(id), ours.len()); // INSTR
            hashes.retain(|hash| ours.contains(hash));
            instr_detail.push_str(&format!(" post={}", hashes.len())); // INSTR
            Served::EventHashesForAgent(hashes)
        }
        ServeRequest::AllAgentEvents { skip } => {
            let mut index = KeyhiveAccess::<Sendable>::all_agent_events(keyhive, &skip)
                .await
                .map_err(read_fault)?;
            let instr_pre = index.events.len(); // INSTR
            let ours = own_events(keyhive).await?;
            instr_detail = format!("pre={instr_pre} own={}", ours.len()); // INSTR
            index.events.retain(|(hash, _)| ours.contains(hash));
            for hashes in index.agent_hashes.values_mut() {
                hashes.retain(|hash| ours.contains(hash));
            }
            Served::AllAgentEvents(AgentEvents {
                events: index.events,
                agent_hashes: index.agent_hashes,
            })
        }
        ServeRequest::SignBytes(payload) => Served::SignBytes(
            KeyhiveAccess::<Sendable>::sign_bytes(keyhive, payload)
                .await
                .map_err(read_fault)?,
        ),
        ServeRequest::ContactCard => {
            Served::ContactCard(keyhive.get_existing_contact_card().await.to_bytes())
        }
    };
    tracing::info!(kind = instr_kind, me = ?keyhive.id(), detail = %instr_detail, total = ?instr_start.elapsed(), "INSTR keyhive serve timing"); // INSTR
    Ok(served)
}

/// The documents of the CGKA operations among `events`: the ones whose key epoch the inserts
/// bump (a trigger, so an operation already held does not count). The transaction holds the
/// epoch as it was at the last commit until `write_events` inserts them: keyhive writes
/// certificates into it, never CGKA operations.
pub(super) fn cgka_docs<'a>(events: impl Iterator<Item = &'a Event<Ref>>) -> BTreeSet<DocumentId> {
    events
        .filter_map(|event| match event {
            Event::CgkaOperation(op) => Some(DocumentId::from(op.payload().doc_id)),
            _ => None,
        })
        .collect()
}

/// The driver's document names plus any documents founded inside this locked run (before commit).
/// Avoids cloning the full hive name table on every run or founding.
pub(super) struct RunNames<'a> {
    base: &'a crate::keyhive_driver::Names,
    by_doc: BTreeMap<DocId, DocumentId>,
    by_kh: BTreeMap<DocumentId, DocId>,
}

impl<'a> RunNames<'a> {
    pub(super) fn new(base: &'a crate::keyhive_driver::Names) -> Self {
        Self {
            base,
            by_doc: BTreeMap::new(),
            by_kh: BTreeMap::new(),
        }
    }

    pub(super) fn insert(&mut self, doc: DocId, keyhive: DocumentId) {
        self.by_doc.insert(doc, keyhive);
        self.by_kh.insert(keyhive, doc);
    }

    pub(super) fn get(&self, doc: DocId) -> Option<DocumentId> {
        self.by_doc
            .get(&doc)
            .copied()
            .or_else(|| self.base.get(doc))
    }

    pub(super) fn doc_of(&self, keyhive: DocumentId) -> Option<DocId> {
        self.by_kh
            .get(&keyhive)
            .copied()
            .or_else(|| self.base.doc_of(keyhive))
    }
}

/// The named documents a run moved: the ones whose epoch differs after the operations were
/// inserted, and the ones whose readers or the powers of their readers changed (that moves what
/// this node may read of a document whether or not an operation came with it, and a reader
/// upgraded to an editor makes what it wrote materialize; the readers' diff is the one the
/// group-part rows are written from). A document keyhive learns of before it is named has no hub
/// identity yet, is not listed, and the hub reads where it stands when it starts it.
pub(super) fn moved_docs(
    named: &RunNames<'_>,
    [epochs_before, epochs_after]: [&BTreeMap<DocumentId, u64>; 2],
    [standing_before, standing_after]: [&BTreeMap<DocumentId, BTreeMap<Identifier, Power>>; 2],
) -> Vec<DocId> {
    let mut candidates = BTreeSet::new();
    candidates.extend(epochs_before.keys().copied());
    candidates.extend(epochs_after.keys().copied());
    candidates.extend(standing_before.keys().copied());
    candidates.extend(standing_after.keys().copied());
    let mut moved: Vec<DocId> = candidates
        .into_iter()
        .filter(|doc| {
            epochs_before.get(doc) != epochs_after.get(doc)
                || standing_before.get(doc) != standing_after.get(doc)
        })
        .filter_map(|doc| named.doc_of(doc))
        .collect();
    moved.sort_unstable();
    moved
}

/// A locked operation, decoded from the bytes the machine carried it in: both ends are this
/// crate, so a payload that does not decode is a bug.
pub(super) enum Operation {
    /// A refill alone.
    None,
    Membership(Membership),
    Ingest {
        from: SessionId,
        peer: [u8; 32],
        events: Vec<StaticEvent<Ref>>,
        /// Handed in by the node's own user: not judged by the closure filter.
        welcome: bool,
    },
    Card {
        from: SessionId,
        card: ContactCard,
    },
    /// Found a document (named `doc` by the machines) or a group (`None`).
    Found {
        doc: Option<DocId>,
        kind: FoundKind,
        founding: Founding,
    },
    /// A plan's keyhive steps ([`LockedOp::Batch`]); `docs` name the documents it founds, in order.
    Batch {
        docs: Vec<DocId>,
        batch: Batch,
    },
    /// Replay the waiting events and hand in nothing ([`LockedOp::Retry`]).
    Retry,
}

impl Operation {
    pub(super) fn decode(op: Option<LockedOp>) -> Self {
        match op {
            None => Self::None,
            Some(LockedOp::Membership(bytes)) => Self::Membership(Membership::decode(&bytes)),
            Some(LockedOp::Ingest {
                from,
                peer,
                events,
                welcome,
            }) => Self::Ingest {
                from,
                peer,
                events: codec::decode_events(&events),
                welcome,
            },
            Some(LockedOp::ContactCard { from, card }) => Self::Card {
                from,
                card: ContactCard::from_bytes(&card)
                    .expect("a card payload is a card the handle encoded"),
            },
            Some(LockedOp::Retry) => Self::Retry,
            Some(LockedOp::Batch { docs, spec }) => Self::Batch {
                docs,
                batch: Batch::decode(&spec),
            },
            Some(LockedOp::Found { doc, spec }) => {
                let (kind, founding) = Founding::decode(&spec);
                Self::Found {
                    doc,
                    kind,
                    founding,
                }
            }
        }
    }
}

/// What an operation handed to keyhive that applied, and where it came from.
pub(super) struct Applied {
    /// The session whose events or card the operation took.
    pub source: Option<SessionId>,
    /// The events of an ingest that applied (to persist), and the digests of all it was handed.
    pub handed: Vec<Event<Ref>>,
    pub handed_digests: HashSet<Digest<Event<Ref>>>,
    /// The documents the operation explicitly hydrated (e.g. pending/CGKA docs during ingest).
    pub hydrated: BTreeSet<DocumentId>,
    /// What a founding made: the document or group of a founding, the documents of a batch in
    /// the order they were founded.
    pub founded: Vec<Founded>,
    /// The groups a batch's steps founded, by the step's position.
    pub groups: BTreeMap<usize, GroupId>,
}

/// Run the operation against keyhive. What keyhive reports of it is the caller's to collect.
pub(super) async fn apply<D, S, R>(keyhive: &Kh<D, S, R>, op: Operation) -> Result<Applied, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let mut applied = Applied {
        source: None,
        handed: Vec::new(),
        handed_digests: HashSet::new(),
        hydrated: BTreeSet::new(),
        founded: Vec::new(),
        groups: BTreeMap::new(),
    };
    match op {
        Operation::None => {}
        Operation::Membership(change) => {
            if let Membership::Add {
                resource: MemberedId::DocumentId(doc),
                ..
            }
            | Membership::Revoke {
                resource: MemberedId::DocumentId(doc),
                ..
            } = change
            {
                applied.hydrated.insert(doc);
            }
            membership(keyhive, change).await?;
        }
        Operation::Ingest { from, events, .. } => {
            (applied.handed, applied.handed_digests, applied.hydrated) =
                ingest(keyhive, events).await?;
            applied.source = Some(from);
        }
        Operation::Retry => {
            (applied.handed, applied.handed_digests, applied.hydrated) =
                ingest(keyhive, Vec::new()).await?;
        }
        Operation::Card { from, card } => {
            receive_card(keyhive, &card).await?;
            applied.source = Some(from);
        }
        Operation::Found { kind, founding, .. } => {
            applied.founded = vec![found(keyhive, kind, founding, &BTreeMap::new()).await?];
        }
        Operation::Batch { batch: steps, .. } => {
            let Batched { documents, groups } = batch(keyhive, steps).await?;
            applied.founded = documents;
            applied.groups = groups;
        }
    }
    Ok(applied)
}

/// Found a document or a group: generate it with its roots (see [`super::codec::Roots`]), then add the
/// initial members. A document with a reserved identity that keyhive already holds is the one an
/// earlier attempt committed (the whole operation is one transaction, so it is all there), and
/// nothing more is done for it.
async fn found<D, S, R>(
    keyhive: &Kh<D, S, R>,
    kind: FoundKind,
    founding: Founding,
    groups: &BTreeMap<usize, GroupId>,
) -> Result<Founded, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    use keyhive_core::keyhive::GenerateGroupError;
    use keyhive_core::principal::document::GenerateDocError;
    // A keyhive opened from the store holds neither the coparents' nor the members' prekeys until
    // told to load them.
    let known: Vec<IndividualId> = founding
        .roots
        .audiences()
        .chain(founding.members.iter().map(|(who, _)| *who))
        .map(IndividualId::from)
        .collect();
    let roots = founding
        .roots
        .resolve(Identifier::from(keyhive.id()), groups);
    keyhive
        .hydrate_individuals(&known)
        .await
        .map_err(hydrate_fault)?;
    let founded = match kind {
        FoundKind::Document { reserved } => {
            // No content exists yet: the heads are the revocation watermark's starting point,
            // which the embedder moves as it sets the document's real heads.
            let heads = nonempty::nonempty![[0; 32]];
            let made = match reserved {
                Some(seed) => {
                    keyhive
                        .generate_doc_with_reserved_signer(
                            ed25519_dalek::SigningKey::from_bytes(&seed),
                            roots,
                            heads,
                        )
                        .await
                }
                None => keyhive.generate_doc_with_roots(roots, heads).await,
            };
            match made {
                Ok(id) => Founded::Document { id, created: true },
                Err(GenerateDocError::AlreadyExists(id)) => {
                    return Ok(Founded::Document { id, created: false });
                }
                Err(GenerateDocError::Hydrate(error)) => return Err(hydrate_fault(error)),
                Err(GenerateDocError::KeylineStorage(error)) => return Err(fault(error)),
                // Includes `OwnerCannotStartHistory` and `OwnerCannotRead`: explicit roots that
                // leave the founder unable to start the document's history (it is neither a root
                // audience nor an `Admin` of one) would store a document its peers deny the
                // first CGKA operation of, so keyhive refuses it, and that is the founding's
                // refusal (`CreateError::Refused`, `PlanError::Founding`), not a fault.
                Err(error) => {
                    tracing::warn!(?error, "keyhive refused a founding");
                    return Err(Fail::Refused);
                }
            }
        }
        FoundKind::Group { reserved } => match match reserved {
            Some(seed) => {
                keyhive
                    .generate_group_with_reserved_signer(
                        ed25519_dalek::SigningKey::from_bytes(&seed),
                        roots,
                    )
                    .await
            }
            None => keyhive.generate_group_with_roots(roots).await,
        } {
            Ok(id) => Founded::Group { id },
            Err(GenerateGroupError::KeylineStorage(error)) => return Err(fault(error)),
            Err(error) => {
                tracing::warn!(?error, "keyhive refused a founding");
                return Err(Fail::Refused);
            }
        },
    };
    let resource = match founded {
        Founded::Document { id, .. } => MemberedId::DocumentId(id),
        Founded::Group { id } => MemberedId::GroupId(id),
    };
    for (who, can) in founding.members {
        membership(keyhive, Membership::Add { who, resource, can }).await?;
    }
    Ok(founded)
}

/// The ephemeral key of `doc` for the epoch `epoch` encodes, or for the current epoch if it is
/// `None`, as [`codec::encode_epoch_key`] writes it; `None` if keyhive holds no secret for it. A
/// read of keyhive that changes none of its CGKA.
pub(in crate::keyhive_driver) async fn epoch_key<D, S, R>(
    keyhive: &Kh<D, S, R>,
    doc: DocumentId,
    epoch: Option<Vec<u8>>,
) -> Result<Option<Vec<u8>>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let asked = epoch.map(|bytes| {
        crate::keyhive_driver::codec::EpochId::from_bytes(
            bytes
                .try_into()
                .expect("the handle encodes an epoch as 64 bytes"),
        )
        .to_keyhive()
    });
    let keyed = match asked {
        None => keyhive.ephemeral_key(doc).await,
        Some(epoch) => keyhive
            .ephemeral_key_for(doc, &epoch)
            .await
            .map(|key| key.map(|key| (epoch, key))),
    };
    match keyed {
        Ok(keyed) => {
            Ok(keyed
                .map(|(epoch, key)| crate::keyhive_driver::codec::encode_epoch_key(&epoch, &key)))
        }
        // a document this replica knows nothing of (its tree arrived before the events that make
        // this individual a member, or it has a view of a document it holds no standing over) has
        // no key to give: the same "no key yet" as a member whose key has not arrived
        Err(EphemeralKeyError::NotFound(NotFound::Unknown(_))) => Ok(None),
        // the machine hydrates before it asks, so a document that is not loaded is a bug of the
        // machine's, and anything else is the store failing; keyhive refuses nothing here
        Err(error) => Err(super::fault(error)),
    }
}

/// Which of the document's `heads` (each with the hash of the CGKA operation its ciphertext's
/// group secret came from) have a current member who cannot derive that secret, and no CGKA
/// operation after both has given it to them: the heads a checkpoint is needed for.
///
/// Keyhive gives a member the secrets of before it joined in two ways. The invitation of its add
/// wraps the root secrets *its adder* could derive, and every update wraps the secrets its author
/// could derive of earlier updates (the nearest ones and the chainable ones), under its own root
/// secret, which every member of the tree at that update derives. So a member `M` added by `A`
/// derives the secret of an operation `O` unless `A` and `O` are *concurrent* (neither is in the
/// other's past: the adder had not seen `O`, and `O`'s tree did not hold `M`), and even then an
/// update `V` after both, by a member who held `O`'s secret, wraps it again for `M`. That is the
/// rule here, over the operation graph alone: `M` cannot derive `O` iff `A` and `O` are concurrent
/// and no update has both in its past and an author present at `O`.
///
/// Conservative where the graph cannot say: a removal is ignored (a removed member counts, so a
/// checkpoint may be written that nobody needed), and the author of a wrapping update is taken to
/// hold `O`'s secret if it was in the tree at `O` (the founder, or added in `O`'s past).
pub(crate) fn uncovered_heads(
    ops: &[Arc<Verified<CgkaOperation>>],
    heads: &[(sedimentree_core::loose_commit::id::CommitId, [u8; 32])],
) -> BTreeSet<sedimentree_core::loose_commit::id::CommitId> {
    let by_digest: BTreeMap<Digest<CgkaOperation>, &Arc<Verified<CgkaOperation>>> =
        ops.iter().map(|op| (op.digest(), op)).collect();
    // the causal past of an operation, itself included
    let mut pasts: BTreeMap<Digest<CgkaOperation>, BTreeSet<Digest<CgkaOperation>>> =
        BTreeMap::new();
    let mut past = |of: Digest<CgkaOperation>| -> BTreeSet<Digest<CgkaOperation>> {
        if let Some(known) = pasts.get(&of) {
            return known.clone();
        }
        let mut seen = BTreeSet::new();
        let mut todo = vec![of];
        while let Some(next) = todo.pop() {
            if !seen.insert(next) {
                continue;
            }
            if let Some(op) = by_digest.get(&next) {
                todo.extend(op.payload().predecessors().iter().copied());
            }
        }
        pasts.insert(of, seen.clone());
        seen
    };
    // each add, with the member it adds; and the adds by member, to tell who was in a tree
    let adds: Vec<(Digest<CgkaOperation>, Identifier)> = ops
        .iter()
        .filter_map(|op| match &op.payload().change {
            CgkaChange::Add { added_id, .. } => Some((op.digest(), added_id.id())),
            _ => None,
        })
        .collect();
    let updates: Vec<(Digest<CgkaOperation>, Identifier)> = ops
        .iter()
        .filter(|op| matches!(op.payload().change, CgkaChange::Update { .. }))
        .map(|op| (op.digest(), op.issuer()))
        .collect();
    let mut needed = BTreeSet::new();
    for (head, origin) in heads {
        let origin: Digest<CgkaOperation> = Digest::from(*origin);
        if !by_digest.contains_key(&origin) {
            continue;
        }
        let origin_past = past(origin);
        // whether `author` was in the tree at `origin`: the founder (never added) or added before
        let present = |author: Identifier, origin_past: &BTreeSet<Digest<CgkaOperation>>| {
            let adds_of: Vec<_> = adds.iter().filter(|(_, added)| *added == author).collect();
            adds_of.is_empty() || adds_of.iter().any(|(add, _)| origin_past.contains(add))
        };
        for (add, _) in &adds {
            let add_past = past(*add);
            if origin_past.contains(add) || add_past.contains(&origin) {
                continue;
            }
            let merged = updates.iter().any(|(update, author)| {
                let update_past = past(*update);
                update_past.contains(&origin)
                    && update_past.contains(add)
                    && present(*author, &origin_past)
            });
            if !merged {
                needed.insert(*head);
                break;
            }
        }
    }
    needed
}

/// The checkpoint `doc` is due, if any (see [`uncovered_heads`] for the rule): `heads` are the
/// tree's heads (checkpoints left out) with their ciphertexts, whose headers name the CGKA
/// operation each was encrypted under (a ciphertext that does not decode was not made by keyhive:
/// it is refused). The checkpoint covers the heads the rule names, under the group's current
/// epoch: the heads of its operation graph, so writers that see the same group write the same
/// commit.
pub(crate) async fn checkpoint<D, S, R>(
    keyhive: &Kh<D, S, R>,
    doc: DocumentId,
    heads: &[(sedimentree_core::loose_commit::id::CommitId, Vec<u8>)],
) -> Result<Option<crate::cipher::Plain>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let Some(ops) = keyhive.cgka_ops_for_doc(&doc).await else {
        return Ok(None);
    };
    let mut epochs = Vec::with_capacity(heads.len());
    for (head, blob) in heads {
        let Ok(encrypted) =
            keyhive_content::encrypted::EncryptedContent::<Vec<u8>, Ref>::decode(blob)
        else {
            return Err(Fail::Refused);
        };
        epochs.push((*head, *encrypted.group_secret_origin_hash.raw.as_bytes()));
    }
    let mut due = uncovered_heads(&ops, &epochs);
    // Keyhive issues the CGKA add of a reader when the certificate is inserted, and only for
    // documents the inserting replica holds, or as the preliminary of a member's write
    // (`reconcile_before_writing`). A reader admitted by someone who had not yet received the
    // document (a drawer's owner admits a member while a partitioned peer still holds the note
    // it wrote) is in no CGKA group of it, `uncovered_heads` (which reasons about adds the graph
    // holds) finds nothing due, and nothing else writes, so the reader would stay closed to the
    // document for good. The checkpoint is that write: it is due, covering every head, while
    // keyhive says a write would add someone. The set is keyhive's own (the one the write
    // adds), so once the checkpoint's write has added them it is empty and the next ask is None.
    if due.is_empty()
        && !keyhive
            .implied_cgka_adds(doc)
            .await
            .map_err(super::fault)?
            .is_empty()
    {
        due = heads.iter().map(|(head, _)| *head).collect();
    }
    if due.is_empty() {
        return Ok(None);
    }
    let predecessors: BTreeSet<Digest<CgkaOperation>> = ops
        .iter()
        .flat_map(|op| op.payload().predecessors().iter().copied())
        .collect();
    let epoch: BTreeSet<[u8; 32]> = ops
        .iter()
        .map(|op| op.digest())
        .filter(|digest| !predecessors.contains(digest))
        .map(|digest| *digest.raw.as_bytes())
        .collect();
    Ok(Some(crate::cipher::checkpoint_of(&epoch, due)))
}

/// The hive's name for a document a run made, as a row of the run's transaction, so a founding
/// that does not commit leaves no name behind. (A founding that found its document already made
/// committed its row the first time, so it writes none.)
pub(super) async fn write_name<D: SqliteDb>(
    tx: &big_automata_sqlite::SqlitePartTx<D>,
    naming: &[(DocId, DocumentId)],
    founded: &[Founded],
) -> Result<(), Fail> {
    // `naming` is the founded documents in order, and so are the documents among `founded`
    let created = founded.iter().filter_map(|founded| match founded {
        Founded::Document { created, .. } => Some(*created),
        Founded::Group { .. } => None,
    });
    for ((doc, keyhive_doc), created) in naming.iter().zip(created) {
        if !created {
            continue;
        }
        let id = i64::try_from(*doc).expect("an id fits a rowid");
        let row = crate::sqlite::queries::register_document(
            tx.executor(),
            id,
            keyhive_doc.to_bytes().to_vec(),
        )
        .await
        .map_err(fault)?;
        assert_eq!(row, id, "a founding's name is new");
    }
    Ok(())
}

/// The key epoch of each of `docs` as `session`'s transaction sees it.
pub(super) async fn epochs<D: SqliteDb>(
    session: &keyhive_sqlite::Session<'_, Ref, D::Write>,
    docs: &BTreeSet<DocumentId>,
) -> Result<BTreeMap<DocumentId, u64>, Fail> {
    let mut epochs = BTreeMap::new();
    for doc in docs {
        epochs.insert(*doc, session.doc_epoch(*doc).await.map_err(fault)?);
    }
    Ok(epochs)
}

/// What a [`Batch`] made: the documents it founded, in order, and each group a step founded, by the step's
/// position.
pub(super) struct Batched {
    pub documents: Vec<Founded>,
    pub groups: BTreeMap<usize, GroupId>,
}

/// Apply a plan's keyhive steps in one pass: found the groups its steps name, found its
/// document, then change every membership as ONE keyhive batch. Keyhive reconciles the readers
/// of every document it holds once per insert, so applying the changes one by one would
/// reconcile once per change inside this one transaction; the batch is signed against the state
/// before it and inserted and reconciled once ([`Keyhive::apply_membership_batch`]).
///
/// A step keyhive refuses is [`Fail::Membership`], naming the step's position; the caller rolls
/// the whole run back, which undoes the groups already founded.
pub(super) async fn batch<D, S, R>(keyhive: &Kh<D, S, R>, batch: Batch) -> Result<Batched, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    use keyhive_core::principal::document::AddMemberError;
    use keyhive_core::principal::group::RevokeMemberError;
    use keyhive_core::update::MembershipBatchError;
    use keyhive_core::update::MembershipChange;
    let Batch {
        documents,
        steps,
        reserved,
    } = batch;
    let mut groups: BTreeMap<usize, GroupId> = BTreeMap::new();
    for (at, step) in steps.iter().enumerate() {
        let BatchStep::FoundGroup(roots) = step else {
            continue;
        };
        let founding = Founding {
            roots: roots.clone(),
            members: Vec::new(),
        };
        let kind = FoundKind::Group {
            reserved: reserved.get(&at).copied(),
        };
        match found(keyhive, kind, founding, &groups).await {
            Ok(Founded::Group { id }) => groups.insert(at, id),
            Ok(Founded::Document { .. }) => unreachable!("a group founding makes a group"),
            Err(Fail::Refused) => return Err(Fail::Membership(at)),
            Err(other) => return Err(other),
        };
    }
    // in the order the caller wrote them; a document keyhive refuses is named by its position
    let mut founded = Vec::with_capacity(documents.len());
    for (at, (kind, founding)) in documents.into_iter().enumerate() {
        match found(keyhive, kind, founding, &groups).await {
            Err(Fail::Refused) => return Err(Fail::Founding(at)),
            other => founded.push(other?),
        }
    }
    let principal = |who: Principal| match who {
        Principal::Id(id) => id,
        Principal::Founded(group) => Identifier::from(groups[&group.0]),
    };
    let membered = |resource: Resource| match resource {
        Resource::Doc(doc) => MemberedId::DocumentId(doc),
        Resource::Group(group) => MemberedId::GroupId(group),
        Resource::Founded(group) => MemberedId::GroupId(groups[&group.0]),
    };
    // A keyhive opened from the store holds neither the prekeys of the individuals it is about
    // to add nor the documents it changes, until told to load them.
    let mut individuals = Vec::new();
    let mut changes = Vec::new();
    let mut steps_of = Vec::new();
    for (at, step) in steps.iter().enumerate() {
        let (who, resource, change) = match *step {
            BatchStep::FoundGroup(_) => continue,
            BatchStep::Add { who, resource, can } => (
                principal(who),
                membered(resource),
                MembershipChange::Add {
                    to_add: principal(who),
                    resource: membered(resource),
                    can,
                },
            ),
            BatchStep::Revoke {
                who,
                resource,
                retain_others,
            } => (
                principal(who),
                membered(resource),
                MembershipChange::Revoke {
                    to_revoke: principal(who),
                    resource: membered(resource),
                    retain_all_other_members: retain_others,
                },
            ),
        };
        individuals.push(IndividualId::from(who));
        if let MemberedId::DocumentId(doc) = resource {
            keyhive.hydrate(doc).await.map_err(hydrate_fault)?;
        }
        changes.push(change);
        steps_of.push(at);
    }
    keyhive
        .hydrate_individuals(&individuals)
        .await
        .map_err(hydrate_fault)?;
    // a plan that only founds has no changes to apply
    if changes.is_empty() {
        return Ok(Batched {
            documents: founded,
            groups,
        });
    }
    keyhive
        .apply_membership_batch(&changes)
        .await
        .map_err(|error| match error {
            MembershipBatchError::Add {
                error: AddMemberError::Hydrate(error),
                ..
            }
            | MembershipBatchError::Revoke {
                error: RevokeMemberError::Hydrate(error),
                ..
            }
            | MembershipBatchError::Hydrate(error) => hydrate_fault(error),
            MembershipBatchError::Add {
                error: AddMemberError::KeylineStorage(error),
                ..
            } => fault(error),
            MembershipBatchError::Revoke {
                error: RevokeMemberError::KeylineStorage(error),
                ..
            } => fault(error),
            MembershipBatchError::KeylineStorage(error) => fault(error),
            MembershipBatchError::Add { at, .. } | MembershipBatchError::Revoke { at, .. } => {
                Fail::Membership(steps_of[at])
            }
        })?;
    Ok(Batched {
        documents: founded,
        groups,
    })
}

impl Operation {
    /// The documents the operation founds, in order, by the names the machines will know them by.
    pub(super) fn found_docs(&self) -> Vec<DocId> {
        match self {
            Operation::Found { doc, .. } => doc.iter().copied().collect(),
            Operation::Batch { docs, .. } => docs.clone(),
            _ => Vec::new(),
        }
    }

    /// Whether the operation revokes anything, which records the content heads of the documents
    /// the revoked member may stand over (see `Hive::set_content_heads`).
    pub(super) fn revokes(&self) -> bool {
        match self {
            Operation::Membership(Membership::Revoke { .. }) => true,
            Operation::Batch { batch, .. } => batch
                .steps
                .iter()
                .any(|step| matches!(step, BatchStep::Revoke { .. })),
            _ => false,
        }
    }
}
