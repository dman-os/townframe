//! The closure filter: of the keyhive events a peer hands the hive, keep only what lies in the
//! ingesting individual's closure (ADR 005 section 2; `docs/scratch/keyhive-closure-filter.md`).
//!
//! **Closure** is the individual's *reach*: itself, and every subject it has positive standing
//! over through any chain of delegations (groups of groups, `Relay` standing included), with
//! revocations ignored, so it only grows. Keyline keeps it materialised (`keyline_reach`).
//!
//! The batch is judged **as a whole, before any of it is applied**: the batch's own delegations
//! extend the reach until nothing moves, so a document shared with us (founding, proof chain, the
//! grant to us, its CGKA operations and its author's prekey operation, in one frame) is kept by
//! what the batch would make reachable. Nothing is judged by applying and undoing, which in
//! keyhive is a rollback and a reopen of the instance that a stranger could force on every frame.
//!
//! | Event | Kept iff |
//! |---|---|
//! | delegation | its subject is in the reach, or is a member group of something in it (below) |
//! | revocation | the subject of the delegation it revokes is in the reach or a member group of it (found in the batch, or in Keyline) |
//! | CGKA operation | its document is in the reach |
//! | prekey operation | its issuer is *known*: the individual, the session's peer, a party to a kept delegation or CGKA operation of the batch, or an individual that already holds prekey rows here |
//!
//! **Member chains.** A document held by a direct grant can have a group among its members, and
//! the group members of its own. What a member does on the document is proved by the chain
//! document -> group -> member, whose last delegations are about the group, a subject the
//! individual has no standing over. They are kept as the document's member chain: a *member
//! group* is a group with standing under something in the reach (its stored reach meets the reach,
//! or a delegation of the batch makes it a member of a subject in the reach or of a member group,
//! to a fixpoint), and a delegation about one is kept. The member groups are a set of their own and
//! never extend the reach: a member's other memberships are not the individual's concern, and a
//! stranger's group that a member also belongs to is connected to nothing the individual reaches.
//!
//! A dropped event is not lost: a round offers a peer what the peer may see and we do not hold, so
//! an honest peer re-offers it once it belongs to the closure, and a peer never offers what we may
//! not see. That is why a wrong drop is a re-sent frame and not a loss, and why the filter may be
//! decided per ingesting individual and not over the hive's individuals: a sibling that has
//! standing over a subject receives its events on its own session, and sibling sync spreads what a
//! sibling kept to the individuals it concerns (docs/scratch/keyhive-closure-filter.md, "Which
//! local individuals").
//!
//! # What this does not bound
//!
//! A delegation that names one of our subjects as its audience is judged by its claim, not its
//! proof: a stranger can still park events that *claim to concern us* and whose proof chain never
//! arrives, as many as it can sign, and they are replayed on every ingest. They are
//! indistinguishable from a late honest proof, so structure cannot decide them. That residue is
//! the growth budgets (C81) and the pending-event GC.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use beekem::operation::CgkaChange;
use beekem::operation::CgkaOperation;
use future_form::Sendable;
use keyhive_core::certificate::decode_stored;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::contract::Keyline;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::revocation::Revocation;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::Inst;
use super::Operation;
use super::fault;
use crate::keyhive_driver::Ref;

/// What a CGKA operation does, as far as the closure and welcome filters need.
enum CgkaKind {
    Add(Identifier),
    Update,
    Remove,
}

/// An event, decoded as far as the filter needs.
enum Parsed {
    Delegation {
        digest: Digest<Delegation>,
        subject: Identifier,
        audience: Identifier,
        issuer: Identifier,
        power: Power,
    },
    Revocation {
        revoked: Digest<Delegation>,
    },
    Cgka {
        doc: Identifier,
        issuer: Identifier,
        kind: CgkaKind,
    },
    Prekey {
        issuer: Identifier,
    },
}

fn parse(event: &StaticEvent<Ref>) -> Parsed {
    try_parse(event).expect("a handed-in event decodes")
}

/// [`parse`] for events a remote node handed over unvetted: `None` when a payload does not decode.
fn try_parse(event: &StaticEvent<Ref>) -> Option<Parsed> {
    Some(match event {
        StaticEvent::Delegated(signed) => {
            let delegation: Delegation = signed.encoded().decode().ok()?;
            Parsed::Delegation {
                digest: signed.digest(),
                subject: delegation.subject,
                audience: delegation.audience,
                issuer: signed.issuer(),
                power: delegation.power,
            }
        }
        StaticEvent::Revoked(signed) => {
            let revocation: Revocation<ContentHeads<Ref>> = signed.encoded().decode().ok()?;
            Parsed::Revocation {
                revoked: revocation.revoke,
            }
        }
        StaticEvent::CgkaOperation(signed) => {
            let op: CgkaOperation = signed.encoded().decode().ok()?;
            Parsed::Cgka {
                doc: Identifier::from(op.doc_id),
                issuer: signed.issuer(),
                kind: match &op.change {
                    CgkaChange::Add { added_id, .. } => CgkaKind::Add(added_id.id()),
                    CgkaChange::Update { .. } => CgkaKind::Update,
                    CgkaChange::Remove { .. } => CgkaKind::Remove,
                },
            }
        }
        StaticEvent::PrekeysExpanded(signed) => Parsed::Prekey {
            issuer: signed.issuer(),
        },
        StaticEvent::PrekeyRotated(signed) => Parsed::Prekey {
            issuer: signed.issuer(),
        },
    })
}

/// What the filter needs of the store that the events do not say, collected by the caller (the
/// reads are async, the filter is not).
struct Inputs {
    /// The individual the events are ingested for.
    pub by: Identifier,
    /// `by`'s stored reach ([`keyline_sqlite::positive_reach_in`]).
    pub reach: BTreeSet<Identifier>,
    /// The peer the events came from; its own prekey operations are the session's.
    pub peer: Identifier,
    /// The individuals of the batch that already hold prekey rows here.
    pub held: BTreeSet<Identifier>,
    /// The subject of each stored delegation the batch's revocations name.
    pub revoked: BTreeMap<Digest<Delegation>, Identifier>,
    /// The groups among [`Lookups::foreign`] whose stored reach meets the reach: member groups of
    /// something the individual reaches, found by the caller's reads.
    pub members: BTreeSet<Identifier>,
}

/// What the caller has to read before [`keep`]: the issuers of the batch's prekey operations, the
/// delegations its revocations name (those it does not itself carry), and the groups the batch
/// may make member groups of the individual's subjects.
struct Lookups {
    issuers: BTreeSet<Identifier>,
    revoked: BTreeSet<Digest<Delegation>>,
    /// Subjects outside the extended reach: from the batch's delegations, supplemented at ingest
    /// by stored delegations its revocations name. A candidate is a member group only when its
    /// own stored reach meets [`Self::reach`]; the candidate itself never extends that reach.
    foreign: BTreeSet<Identifier>,
    /// The individual's reach extended by the batch ([`extend`]).
    reach: BTreeSet<Identifier>,
}

/// `reach` extended by the batch's own delegations until nothing moves: a delegation whose audience
/// is in the reach puts its subject there. This direction only, from audience to subject: what a
/// member belongs to besides is not the individual's reach.
fn extend(reach: &mut BTreeSet<Identifier>, parsed: &[Parsed]) {
    loop {
        let before = reach.len();
        for event in parsed {
            if let Parsed::Delegation {
                subject, audience, ..
            } = event
                && reach.contains(audience)
            {
                reach.insert(*subject);
            }
        }
        if reach.len() == before {
            break;
        }
    }
}

/// The member groups of the reach: `members` and every audience of a delegation of the batch about
/// a subject in the reach or in `members`, until nothing moves (a member group of a member group is
/// one too). A set of its own that never extends the reach, or a member's other memberships would
/// pull a stranger's groups in.
fn descend(reach: &BTreeSet<Identifier>, members: &mut BTreeSet<Identifier>, parsed: &[Parsed]) {
    loop {
        let before = members.len();
        for event in parsed {
            if let Parsed::Delegation {
                subject, audience, ..
            } = event
                && (reach.contains(subject) || members.contains(subject))
            {
                members.insert(*audience);
            }
        }
        if members.len() == before {
            break;
        }
    }
}

/// What [`keep`] needs read from the store for `events`, given `by` and its stored `reach`.
fn lookups(
    events: &[StaticEvent<Ref>],
    by: Identifier,
    mut reach: BTreeSet<Identifier>,
) -> Lookups {
    let parsed: Vec<Parsed> = events.iter().map(parse).collect();
    let (mut issuers, mut revoked, mut carried) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for event in &parsed {
        match event {
            Parsed::Prekey { issuer } => {
                issuers.insert(*issuer);
            }
            Parsed::Revocation { revoked: target } => {
                revoked.insert(*target);
            }
            Parsed::Delegation { digest, .. } => {
                carried.insert(*digest);
            }
            Parsed::Cgka { .. } => {}
        }
    }
    revoked.retain(|digest| !carried.contains(digest));
    reach.insert(by);
    extend(&mut reach, &parsed);
    let foreign = parsed
        .iter()
        .filter_map(|event| match event {
            Parsed::Delegation { subject, .. } if !reach.contains(subject) => Some(*subject),
            _ => None,
        })
        .collect();
    Lookups {
        issuers,
        revoked,
        foreign,
        reach,
    }
}

/// The events of `events` that lie in the closure, in their order, and how many were dropped.
fn keep(events: Vec<StaticEvent<Ref>>, inputs: Inputs) -> (Vec<StaticEvent<Ref>>, usize) {
    let Inputs {
        by,
        mut reach,
        peer,
        held,
        mut revoked,
        mut members,
    } = inputs;
    reach.insert(by);
    let parsed: Vec<Parsed> = events.iter().map(parse).collect();
    // the batch's own delegations extend the reach until nothing moves, and make the member
    // groups whose own delegations are the member chains of the subjects in it
    extend(&mut reach, &parsed);
    descend(&reach, &mut members, &parsed);
    let in_scope = |subject: &Identifier| reach.contains(subject) || members.contains(subject);
    for event in &parsed {
        if let Parsed::Delegation {
            digest, subject, ..
        } = event
        {
            revoked.insert(*digest, *subject);
        }
    }
    // who the kept events are about, which is whose prekey operations the batch may carry
    let mut known: BTreeSet<Identifier> = held;
    known.insert(by);
    known.insert(peer);
    let mut keeps = Vec::with_capacity(parsed.len());
    for event in &parsed {
        let kept = match event {
            Parsed::Delegation {
                subject,
                audience,
                issuer,
                ..
            } => {
                let kept = in_scope(subject);
                if kept {
                    known.extend([*audience, *issuer]);
                }
                kept
            }
            Parsed::Revocation { revoked: target } => revoked.get(target).is_some_and(&in_scope),
            Parsed::Cgka { doc, issuer, kind } => {
                let kept = reach.contains(doc);
                if kept {
                    known.insert(*issuer);
                    if let CgkaKind::Add(added) = kind {
                        known.insert(*added);
                    }
                }
                kept
            }
            // decided below, once every other event has said who it is about
            Parsed::Prekey { .. } => false,
        };
        keeps.push(kept);
    }
    for (event, kept) in parsed.iter().zip(&mut keeps) {
        if let Parsed::Prekey { issuer } = event {
            *kept = known.contains(issuer);
        }
    }
    let total = events.len();
    let kept: Vec<_> = events
        .into_iter()
        .zip(keeps)
        .filter_map(|(event, kept)| kept.then_some(event))
        .collect();
    let dropped = total - kept.len();
    (kept, dropped)
}

/// Most events a welcome proof may carry: a group's establishing closure is its founding, its
/// delegations (one per member) and the members' prekey events, which a realm group keeps in the
/// tens. A bound, so a proof cannot push an unbounded batch into the hive.
pub(crate) const WELCOME_MAX_EVENTS: usize = 256;

/// Whether `events` is only what establishes `group` (see [`LockedOp::Ingest`]'s `welcome`): the
/// group's own delegations (subject `group`), revocations of those, and the prekey operations of
/// the individuals those delegations name (issuer or audience). Anything else (a delegation about
/// another subject, a CGKA operation, a prekey operation of a stranger, an event that does not
/// decode, more than [`WELCOME_MAX_EVENTS`]) makes the whole batch not a proof of `group`. A proof
/// comes from a remote node, so it is judged without the reach the closure filter uses: the only
/// thing it may add to the graph is this one group's establishment. Signatures are keyhive's to
/// verify on ingest.
///
/// `device` ties the proof to what the inviter authenticated: the device whose realm card it
/// received, and whose session it is talking to. The invitee mints the group, so the inviter
/// cannot name it in advance; it accepts the group only if that device is a member of it (a
/// delegation of `group` to `device` that the batch does not revoke). A proof of a group that does
/// not contain the device is no use to the admission and is refused.
pub(crate) fn establishes(
    group: Identifier,
    device: Identifier,
    events: &[StaticEvent<Ref>],
) -> bool {
    if events.len() > WELCOME_MAX_EVENTS {
        return false;
    }
    let Some(parsed) = events.iter().map(try_parse).collect::<Option<Vec<_>>>() else {
        return false;
    };
    let (mut delegations, mut named) = (BTreeSet::new(), BTreeSet::new());
    for event in &parsed {
        if let Parsed::Delegation {
            digest,
            subject,
            audience,
            issuer,
            ..
        } = event
            && *subject == group
        {
            delegations.insert(*digest);
            named.extend([*audience, *issuer]);
        }
    }
    let revoked: BTreeSet<_> = parsed
        .iter()
        .filter_map(|event| match event {
            Parsed::Revocation { revoked } => Some(*revoked),
            _ => None,
        })
        .collect();
    let device_is_member = parsed.iter().any(|event| {
        matches!(event, Parsed::Delegation { digest, subject, audience, .. }
            if *subject == group && *audience == device && !revoked.contains(digest))
    });
    device_is_member
        && parsed.iter().all(|event| match event {
            Parsed::Delegation { subject, .. } => *subject == group,
            Parsed::Revocation { revoked } => delegations.contains(revoked),
            Parsed::Cgka { .. } => false,
            Parsed::Prekey { issuer } => named.contains(issuer),
        })
}

/// Keep only the events that belong to a freshly founded document's establishment: root
/// delegations signed by `doc` about `doc`, `doc`'s own CGKA operations, and the prekey
/// operations of the individuals named by those root delegations and CGKA `Add` operations.
/// Revocations and events about any other subject (such as `proxy`'s own delegations included in
/// a Keyline closure read) are dropped.
pub(crate) fn filter_doc_events(
    doc: Identifier,
    events: Vec<StaticEvent<Ref>>,
) -> Vec<StaticEvent<Ref>> {
    let parsed: Vec<Parsed> = events.iter().map(parse).collect();
    let mut named = BTreeSet::new();
    let mut keeps = Vec::with_capacity(parsed.len());
    for event in &parsed {
        let kept = match event {
            Parsed::Delegation {
                subject,
                issuer,
                audience,
                ..
            } => {
                let kept = *subject == doc && *issuer == doc;
                if kept {
                    named.extend([*issuer, *audience]);
                }
                kept
            }
            Parsed::Cgka {
                doc: op_doc,
                issuer,
                kind,
            } => {
                let kept = *op_doc == doc;
                // Only `Add` names new participants; `DocumentState::generate`'s initial `Update`
                // is signed by the owner, who is already named by its `Add`.
                if kept && let CgkaKind::Add(added) = kind {
                    named.extend([*issuer, *added]);
                }
                kept
            }
            Parsed::Revocation { .. } | Parsed::Prekey { .. } => false,
        };
        keeps.push(kept);
    }
    for (event, kept) in parsed.iter().zip(&mut keeps) {
        if let Parsed::Prekey { issuer } = event {
            *kept = named.contains(issuer);
        }
    }
    events
        .into_iter()
        .zip(keeps)
        .filter_map(|(event, kept)| kept.then_some(event))
        .collect()
}

/// Whether `events` is only what establishes a freshly founded member document `doc` (see
/// [`LockedOp::Ingest`]'s `welcome`):
///
/// - at most [`WELCOME_MAX_EVENTS`] events, all decoding under [`try_parse`];
/// - no revocations;
/// - every delegation has `subject == doc`, `issuer == doc` (signed by `doc`'s ephemeral founding
///   key), and `(audience, power)` strictly either `(proxy, Power::Edit)` or `(shared, Power::Read)`,
///   with both roots present;
/// - every CGKA operation is for `doc` and is `Add` or `Update` (never `Remove`), with at least
///   one `Add` (keyhive's `DocumentState::generate` always emits one `Add` per founder followed by
///   one owner `Update`);
/// - every prekey operation is issued by an individual named by a root delegation (`issuer` or
///   `audience`) or a CGKA `Add` operation (`issuer` or `added`).
///
/// `Update` operations do not extend `named`, so an attacker cannot smuggle a stranger's prekey
/// operation behind a bogus `Update`; the owner who signs the founding `Update` is already named
/// by its `Add`. Signatures and CGKA authorization are keyhive's to verify on ingest.
pub(crate) fn establishes_doc(
    doc: Identifier,
    proxy: Identifier,
    shared: Identifier,
    events: &[StaticEvent<Ref>],
) -> bool {
    if events.len() > WELCOME_MAX_EVENTS {
        return false;
    }
    let Some(parsed) = events.iter().map(try_parse).collect::<Option<Vec<_>>>() else {
        return false;
    };
    let mut named = BTreeSet::new();
    let (mut has_proxy_edit, mut has_shared_read, mut has_add) = (false, false, false);
    for event in &parsed {
        match event {
            Parsed::Delegation {
                subject,
                issuer,
                audience,
                power,
                ..
            } => {
                if *subject != doc || *issuer != doc {
                    return false;
                }
                let is_proxy = *audience == proxy && *power == Power::Edit;
                let is_shared = *audience == shared && *power == Power::Read;
                if !is_proxy && !is_shared {
                    return false;
                }
                has_proxy_edit |= is_proxy;
                has_shared_read |= is_shared;
                named.extend([*issuer, *audience]);
            }
            Parsed::Revocation { .. } => return false,
            Parsed::Cgka {
                doc: op_doc,
                issuer,
                kind,
            } => {
                if *op_doc != doc {
                    return false;
                }
                match kind {
                    CgkaKind::Add(added) => {
                        has_add = true;
                        named.extend([*issuer, *added]);
                    }
                    CgkaKind::Update => {}
                    CgkaKind::Remove => return false,
                }
            }
            Parsed::Prekey { .. } => {}
        }
    }
    has_proxy_edit
        && has_shared_read
        && has_add
        && parsed.iter().all(|event| match event {
            Parsed::Prekey { issuer } => named.contains(issuer),
            _ => true,
        })
}

/// Whether `event` is a single self-signed root edge of `subject` (`issuer == subject`,
/// `delegation.subject == subject`, `audience != subject`).
pub(crate) fn is_root_edge_of(subject: Identifier, event: &StaticEvent<Ref>) -> bool {
    matches!(
        try_parse(event),
        Some(Parsed::Delegation {
            subject: s,
            issuer,
            audience,
            ..
        }) if s == subject && issuer == subject && audience != subject
    )
}

/// Whether `events` is strictly one self-signed root edge establishing the existence of `subject`
/// (see [`LockedOp::Ingest`]'s `welcome`). Carrying `shared`'s root edge in an invitation lets a
/// bidder satisfy keyhive's `has_agent(shared)` check when founding its own member document, with
/// zero authority granted between the invite and target principals. Signatures are keyhive's to
/// verify on ingest.
pub(crate) fn establishes_root(subject: Identifier, events: &[StaticEvent<Ref>]) -> bool {
    events.len() == 1 && is_root_edge_of(subject, &events[0])
}

/// `op` with what lies outside `who`'s closure left out (see [`closure`]): of an ingest, the
/// events that are not about a subject `who` reaches. Nothing else is filtered.
///
/// `who`'s reach and not the hive's: a sibling individual with standing over a subject
/// receives its events on its own session, and local sibling sync spreads what one kept to the
/// individuals it concerns, so a union over the hive's individuals would only cost a read per
/// individual per frame and let a peer hand `who` what another could hold.
pub(super) async fn apply<D, S, R>(
    hive: &Hive<D, S, R>,
    who: IndividualId,
    inst: &Inst<D, S, R>,
    op: Operation,
) -> Result<Operation, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let Operation::Ingest {
        from,
        peer,
        events,
        welcome,
    } = op
    else {
        return Ok(op);
    };
    if welcome {
        return Ok(Operation::Ingest {
            from,
            peer,
            events,
            welcome,
        });
    }
    let (kept, dropped) =
        within(hive, who, inst, events, Identifier::from_bytes(peer).ok()).await?;
    if dropped > 0 {
        tracing::debug!(
            dropped,
            kept = kept.len(),
            "keyhive events outside the individual's closure were not kept"
        );
    }
    Ok(Operation::Ingest {
        from,
        peer,
        events: kept,
        welcome,
    })
}

/// [`keep`] over `events` with `who`'s reach, read in the run's transaction. `peer` is
/// the session's peer when the events came on one.
async fn within<D, S, R>(
    hive: &Hive<D, S, R>,
    who: IndividualId,
    inst: &Inst<D, S, R>,
    events: Vec<StaticEvent<Ref>>,
    peer: Option<Identifier>,
) -> Result<(Vec<StaticEvent<Ref>>, usize), Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let by = Identifier::from(who);
    let reach = Keyline::<Sendable>::positive_reach_of(&hive.routed_keyline, by)
        .await
        .map_err(fault)?
        .value;
    let mut looked = lookups(&events, by, reach);
    let (issuers, targets) = (&looked.issuers, &looked.revoked);
    let reader = hive.shared.reader(&hive.db).await.map_err(fault)?;
    let held = inst
        .store
        .session(&reader)
        .holds_prekeys(&issuers.iter().copied().map(IndividualId::from).collect())
        .await
        .map_err(fault)?
        .into_iter()
        .map(Identifier::from)
        .collect();
    reader.end().await.map_err(fault)?;
    let mut revoked = BTreeMap::new();
    for target in targets.iter().copied() {
        if let Some(Certificate::Delegation(delegation)) =
            Keyline::<Sendable>::get(&hive.routed_keyline, CertificateId::Delegation(target))
                .await
                .map_err(fault)?
                .value
        {
            let (_, delegation): (Identifier, Delegation) =
                decode_stored::<_, std::convert::Infallible>(&delegation)
                    .expect("the set holds delegations it can decode");
            // A delta need not repeat a delegation we hold. Its revocation concerns the
            // same subject, including when that subject is a member group, not in our reach.
            if !looked.reach.contains(&delegation.subject) {
                looked.foreign.insert(delegation.subject);
            }
            revoked.insert(target, delegation.subject);
        }
    }
    let mut members = BTreeSet::new();
    for group in looked.foreign {
        let theirs = Keyline::<Sendable>::positive_reach_of(&hive.routed_keyline, group)
            .await
            .map_err(fault)?
            .value;
        if !theirs.is_disjoint(&looked.reach) {
            members.insert(group);
        }
    }
    Ok(keep(
        events,
        Inputs {
            by,
            reach: looked.reach,
            peer: peer.unwrap_or(by),
            held,
            revoked,
            members,
        },
    ))
}

/// Drop the stored pending events of `who` that lie outside its closure, in one write
/// transaction with the reads that decide it, before keyhive loads them. Pending events are
/// kept only inside the closure ([`closure`]), so this makes "nothing outside the closure is
/// pending" hold from the start for rows written before the filter existed, or by an
/// individual whose reach has not grown to meet them. Reach only grows, so a row kept here is
/// never dropped by a later open.
pub(super) async fn prune<D, S, R>(
    hive: &Hive<D, S, R>,
    who: IndividualId,
    store: &SqliteKeyhiveStore<Ref, D>,
) -> Result<(), Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let tx = hive.db.begin_write().await.map_err(fault)?;
    let stored = store
        .session(&tx)
        .load_pending_events()
        .await
        .map_err(fault)?;
    if stored.is_empty() {
        return D::rollback(tx).await.map_err(fault);
    }
    let by = Identifier::from(who);
    let reach = keyline_sqlite::positive_reach_in(&tx, by)
        .await
        .map_err(fault)?;
    let digests: Vec<_> = stored.iter().map(StaticEvent::digest).collect();
    let looked = lookups(&stored, by, reach);
    let mut members = BTreeSet::new();
    for group in &looked.foreign {
        let theirs = keyline_sqlite::positive_reach_in(&tx, *group)
            .await
            .map_err(fault)?;
        if !theirs.is_disjoint(&looked.reach) {
            members.insert(*group);
        }
    }
    let (kept, dropped) = keep(
        stored,
        Inputs {
            by,
            reach: looked.reach,
            peer: by,
            held: BTreeSet::new(),
            // a pending revocation whose delegation is not pending with it names one this
            // store does not hold, which is why it waits: its subject is unknown, and unknown
            // is outside
            revoked: BTreeMap::new(),
            members,
        },
    );
    if dropped == 0 {
        return D::rollback(tx).await.map_err(fault);
    }
    let kept: BTreeSet<_> = kept.iter().map(StaticEvent::digest).collect();
    let gone: Vec<_> = digests
        .into_iter()
        .filter(|digest| !kept.contains(digest))
        .collect();
    store
        .session(&tx)
        .drop_pending_events(&gone)
        .await
        .map_err(fault)?;
    tracing::info!(
        dropped,
        "pending keyhive events outside the individual's closure were dropped at open"
    );
    D::commit(tx).await.map_err(fault)
}
