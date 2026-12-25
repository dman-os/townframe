//! What the hive answers local sibling sync (`siblings.rs`): the reach of each individual of ours,
//! what an event touched, which instances were opened holding waiting events, and the laws of the
//! index. Free functions over the hive, so the hive's own surface stays what it was.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::async_signer::AsyncSigner;
use keyline::contract::Keyline;
use sqlite_rs::SqliteDb;

use super::Fail;
use super::Hive;
use super::fault;
use crate::keyhive_boundary::EventId;
use future_form::Sendable;

/// What a locked run is told of the driver's sibling index: the individuals of ours, whether the
/// index covers them, and (in a test world) what it holds, for the law that it equals a rebuild.
pub(crate) struct Index {
    pub ours: Vec<IndividualId>,
    pub known: bool,
    pub believed: Option<BTreeMap<IndividualId, BTreeSet<Identifier>>>,
}

/// The individuals whose instance was opened since the last call holding waiting events.
pub(in crate::keyhive_driver) fn take_reopened_pending<D, S, R>(
    hive: &Hive<D, S, R>,
) -> Vec<IndividualId>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    std::mem::take(
        &mut hive
            .state
            .lock()
            .expect("never held across a panic")
            .reopened_pending,
    )
}

/// What the events touch (see `Events`), those still remembered.
pub(in crate::keyhive_driver) fn touched<D, S, R>(
    hive: &Hive<D, S, R>,
    events: &[EventId],
) -> BTreeSet<Identifier>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let state = hive.state.lock().expect("never held across a panic");
    events
        .iter()
        .filter_map(|event| state.events.touch.get(event))
        .flatten()
        .copied()
        .collect()
}

/// The resources each of `ours` has positive standing over, and itself, as the Keyline holds them:
/// what [`Siblings`](crate::keyhive_driver::siblings::Siblings) tracks. A shared-lock call, so no
/// locked operation moves the Keyline meanwhile.
pub(in crate::keyhive_driver) async fn reach<D, S, R>(
    hive: &Hive<D, S, R>,
    ours: &[IndividualId],
) -> Result<BTreeMap<IndividualId, BTreeSet<Identifier>>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let _call = hive.shared();
    reach_of(hive, ours).await
}

/// [`reach`] under whatever lock the caller holds (a locked run reads its own transaction's
/// Keyline).
async fn reach_of<D, S, R>(
    hive: &Hive<D, S, R>,
    ours: &[IndividualId],
) -> Result<BTreeMap<IndividualId, BTreeSet<Identifier>>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let mut reach = BTreeMap::new();
    for who in ours {
        let me = Identifier::from(*who);
        let mut resources = BTreeSet::from([me]);
        resources.extend(
            Keyline::<Sendable>::positive_reach_of(&hive.routed_keyline, me)
                .await
                .map_err(fault)?
                .value,
        );
        reach.insert(*who, resources);
    }
    Ok(reach)
}

/// How a locked run updates the driver's sibling index when its commit lands: a full rebuild when
/// the index did not yet cover every local individual, or an incremental delta for the subjects
/// this run touched (positive reach is monotone, so entries are only ever added).
pub(crate) enum ReachUpdate {
    Full(BTreeMap<IndividualId, BTreeSet<Identifier>>),
    Delta(Vec<(IndividualId, Identifier)>),
}

/// The sibling index is updated in the run that moved the Keyline (or rebuilt when the driver's
/// index does not cover `ours`), inside the run's own transaction, so the commit that lands it
/// finds the index current. A refused run installs nothing.
pub(super) async fn rebuilt<D, S, R>(
    hive: &Hive<D, S, R>,
    version_before: keyline::contract::Version,
    index: &Index,
    affected: &BTreeSet<keyhive_core::principal::document::id::DocumentId>,
    touched: &super::Touched,
) -> Result<Option<ReachUpdate>, Fail>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    if !index.known {
        return Ok(Some(ReachUpdate::Full(reach_of(hive, &index.ours).await?)));
    }
    if Keyline::<Sendable>::version(&hive.routed_keyline)
        .await
        .map_err(fault)?
        == version_before
    {
        // The law of the index: a run that moved nothing leaves it as a rebuild from the Keyline
        // gives it (a test world passes what it holds; a hive outside one passes nothing).
        if let Some(believed) = &index.believed {
            assert_eq!(
                believed,
                &reach_of(hive, &index.ours).await?,
                "the sibling index equals a rebuild from the Keyline"
            );
        }
        return Ok(None);
    }
    let ours: BTreeSet<Identifier> = index
        .ours
        .iter()
        .map(|who| Identifier::from(*who))
        .collect();
    let mut subjects: BTreeSet<Identifier> =
        affected.iter().map(|doc| Identifier::from(*doc)).collect();
    for (subject, reached) in &touched.reach {
        subjects.insert(*subject);
        subjects.extend(reached.iter().copied());
    }
    let mut delta = Vec::new();
    for subject in subjects {
        if ours.contains(&subject) {
            delta.push((IndividualId::from(subject), subject));
        }
        for member in hive
            .routed_keyline
            .positive_members_of(subject)
            .await
            .map_err(fault)?
        {
            if ours.contains(&member) {
                delta.push((IndividualId::from(member), subject));
            }
        }
    }
    if let Some(believed) = &index.believed {
        let mut after = believed.clone();
        for &(who, resource) in &delta {
            after.entry(who).or_default().insert(resource);
        }
        assert_eq!(
            after,
            reach_of(hive, &index.ours).await?,
            "the incremental sibling update equals a rebuild from the Keyline"
        );
    }
    Ok(Some(ReachUpdate::Delta(delta)))
}

/// What a locked run leaves for the sibling index when its commit lands: the index update (if
/// the Keyline moved or the index was incomplete), whether the instance holds waiting events, and
/// whether it applied events.
pub(crate) struct Landed {
    pub reach: Option<ReachUpdate>,
    pub waiting: bool,
    pub applied: bool,
}

pub(super) fn landed<P, E>(
    reach: Option<ReachUpdate>,
    pending: &std::collections::HashSet<P>,
    durable: &[E],
) -> Landed {
    Landed {
        reach,
        waiting: !pending.is_empty(),
        applied: !durable.is_empty(),
    }
}

/// The law of local sibling sync: every open instance holds no waiting event that replaying them
/// against what it can read now would apply, that is, replaying leaves its waiting set as it is.
/// Asked of a quiet hive (no run in flight). The replay changes the instance's memory only (what it
/// applies is in the rows already), so it is a check, not a run.
#[cfg(test)]
pub(crate) async fn waiting_events_are_a_fixpoint<D, S, R>(
    hive: &Hive<D, S, R>,
) -> Result<(), Vec<IndividualId>>
where
    D: SqliteDb,
    S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
    R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static,
{
    let open: Vec<_> = hive
        .state
        .lock()
        .expect("never held across a panic")
        .instances
        .iter()
        .map(|(who, inst)| (*who, std::sync::Arc::clone(inst)))
        .collect();
    let mut moved = Vec::new();
    for (who, inst) in open {
        let before: BTreeSet<_> = inst
            .keyhive
            .pending_event_hashes()
            .await
            .into_iter()
            .collect();
        if before.is_empty() {
            continue;
        }
        super::ops::ingest(&inst.keyhive, Vec::new())
            .await
            .expect("a replay of waiting events");
        let after: BTreeSet<_> = inst
            .keyhive
            .pending_event_hashes()
            .await
            .into_iter()
            .collect();
        if before != after {
            moved.push(who);
        }
    }
    if moved.is_empty() { Ok(()) } else { Err(moved) }
}
