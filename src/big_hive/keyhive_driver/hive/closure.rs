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
//! | delegation | its subject is in the reach |
//! | revocation | the subject of the delegation it revokes is in the reach (found in the batch, or in Keyline) |
//! | CGKA operation | its document is in the reach |
//! | prekey operation | its issuer is *known*: the individual, the session's peer, a party to a kept delegation or CGKA operation of the batch, or an individual that already holds prekey rows here |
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
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::Certificate;
use keyline::certificate::CertificateId;
use keyline::contract::Keyline;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::Inst;
use super::Operation;
use super::fault;
use keyhive_core::certificate::decode_stored;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::identifier::Identifier;
use keyline::delegation::Delegation;
use keyline::revocation::Revocation;

use crate::keyhive_driver::Ref;
use keyhive_core::content::heads::ContentHeads;

/// An event, decoded as far as the filter needs.
enum Parsed {
    Delegation {
        digest: Digest<Delegation>,
        subject: Identifier,
        audience: Identifier,
        issuer: Identifier,
    },
    Revocation {
        revoked: Digest<Delegation>,
    },
    Cgka {
        doc: Identifier,
        issuer: Identifier,
        added: Option<Identifier>,
    },
    Prekey {
        issuer: Identifier,
    },
}

fn parse(event: &StaticEvent<Ref>) -> Parsed {
    match event {
        StaticEvent::Delegated(signed) => {
            let delegation: Delegation = signed
                .encoded()
                .decode()
                .expect("a handed-in delegation decodes");
            Parsed::Delegation {
                digest: signed.digest(),
                subject: delegation.subject,
                audience: delegation.audience,
                issuer: signed.issuer(),
            }
        }
        StaticEvent::Revoked(signed) => {
            let revocation: Revocation<ContentHeads<Ref>> = signed
                .encoded()
                .decode()
                .expect("a handed-in revocation decodes");
            Parsed::Revocation {
                revoked: revocation.revoke,
            }
        }
        StaticEvent::CgkaOperation(signed) => {
            let op: CgkaOperation = signed
                .encoded()
                .decode()
                .expect("a handed-in CGKA operation decodes");
            Parsed::Cgka {
                doc: Identifier::from(op.doc_id),
                issuer: signed.issuer(),
                added: match &op.change {
                    CgkaChange::Add { added_id, .. } => Some(added_id.id()),
                    _ => None,
                },
            }
        }
        StaticEvent::PrekeysExpanded(signed) => Parsed::Prekey {
            issuer: signed.issuer(),
        },
        StaticEvent::PrekeyRotated(signed) => Parsed::Prekey {
            issuer: signed.issuer(),
        },
    }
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
}

/// What the caller has to read before [`keep`]: the issuers of the batch's prekey operations and
/// the delegations its revocations name (those it does not itself carry).
fn lookups(events: &[StaticEvent<Ref>]) -> (BTreeSet<Identifier>, BTreeSet<Digest<Delegation>>) {
    let (mut issuers, mut revoked, mut carried) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for event in events {
        match parse(event) {
            Parsed::Prekey { issuer } => {
                issuers.insert(issuer);
            }
            Parsed::Revocation { revoked: target } => {
                revoked.insert(target);
            }
            Parsed::Delegation { digest, .. } => {
                carried.insert(digest);
            }
            Parsed::Cgka { .. } => {}
        }
    }
    revoked.retain(|digest| !carried.contains(digest));
    (issuers, revoked)
}

/// The events of `events` that lie in the closure, in their order, and how many were dropped.
fn keep(events: Vec<StaticEvent<Ref>>, inputs: Inputs) -> (Vec<StaticEvent<Ref>>, usize) {
    let Inputs {
        by,
        mut reach,
        peer,
        held,
        mut revoked,
    } = inputs;
    reach.insert(by);
    let parsed: Vec<Parsed> = events.iter().map(parse).collect();
    // the batch's own delegations extend the reach until nothing moves
    let delegations: Vec<(&Identifier, &Identifier)> = parsed
        .iter()
        .filter_map(|event| match event {
            Parsed::Delegation {
                subject, audience, ..
            } => Some((subject, audience)),
            _ => None,
        })
        .collect();
    loop {
        let before = reach.len();
        for (subject, audience) in &delegations {
            if reach.contains(*audience) {
                reach.insert(**subject);
            }
        }
        if reach.len() == before {
            break;
        }
    }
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
                let kept = reach.contains(subject);
                if kept {
                    known.extend([*audience, *issuer]);
                }
                kept
            }
            Parsed::Revocation { revoked: target } => revoked
                .get(target)
                .is_some_and(|subject| reach.contains(subject)),
            Parsed::Cgka { doc, issuer, added } => {
                let kept = reach.contains(doc);
                if kept {
                    known.insert(*issuer);
                    known.extend(*added);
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
    let Operation::Ingest { from, peer, events } = op else {
        return Ok(op);
    };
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
    let reach = hive
        .routed_keyline
        .positive_reach_of(by)
        .await
        .map_err(fault)?;
    let (issuers, targets) = lookups(&events);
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
    for target in targets {
        if let Some(Certificate::Delegation(delegation)) =
            Keyline::<Sendable>::get(&hive.routed_keyline, CertificateId::Delegation(target))
                .await
                .map_err(fault)?
                .value
        {
            let (_, delegation): (Identifier, Delegation) =
                decode_stored::<_, std::convert::Infallible>(&delegation)
                    .expect("the set holds delegations it can decode");
            revoked.insert(target, delegation.subject);
        }
    }
    Ok(keep(
        events,
        Inputs {
            by,
            reach,
            peer: peer.unwrap_or(by),
            held,
            revoked,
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
    let (kept, dropped) = keep(
        stored,
        Inputs {
            by,
            reach,
            peer: by,
            held: BTreeSet::new(),
            // a pending revocation whose delegation is not pending with it names one this
            // store does not hold, which is why it waits: its subject is unknown, and unknown
            // is outside
            revoked: BTreeMap::new(),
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
