//! Portable contract suite for revisioned-store backends.
//!
//! The trait is inert: it owns no write path, so the harness supplies the
//! commit hook and the runner pins the stream semantics every consumer
//! (serial/concurrent walkers, live watches) relies on. Backends implement
//! [`RevisionedStoreContractHarness`] once and run
//! [`assert_revisioned_store_contract`] against their own storage.
//!
//! The runner is deliberately tolerant of backend batching: a backend may
//! deliver several committed revisions in one `Entries` page (stamped with
//! the page's highest revision), so assertions are order/set-based rather
//! than exact-sequence. Progress-only revisions (empty `Entries`) are a
//! per-backend capability, not part of this contract.

use super::*;

/// Supplies a store, its commit hook, and entry constructors to the
/// reusable RevisionedStore contract suite.
#[async_trait]
pub trait RevisionedStoreContractHarness: Sync
where
    <Self::Store as RevisionedStore>::Entry: Clone + PartialEq + std::fmt::Debug,
    <Self::Store as RevisionedStore>::Error: std::fmt::Debug,
{
    type Store: RevisionedStore<Revision = u64> + Sync;

    fn store(&self) -> &Self::Store;

    /// Commit one atomic revision carrying `entry`; returns the assigned
    /// revision. Revisions must be strictly increasing across calls.
    async fn commit(
        &self,
        entry: <Self::Store as RevisionedStore>::Entry,
    ) -> Result<u64, <Self::Store as RevisionedStore>::Error>;

    fn entry(&self, index: u64) -> <Self::Store as RevisionedStore>::Entry;

    /// Compare a reader-delivered entry against the harness's expected
    /// value. Defaults to structural equality; backends that stamp
    /// reader-side fields (revision, seq) into entries override this to
    /// ignore them.
    fn entries_match(
        &self,
        expected: &<Self::Store as RevisionedStore>::Entry,
        actual: &<Self::Store as RevisionedStore>::Entry,
    ) -> bool {
        expected == actual
    }

    fn all_selector(&self, after: u64) -> <Self::Store as RevisionedStore>::Selector;
}

/// Replay a reader to its replay-complete boundary, returning the
/// delivered entries in order. Empty progress revisions are skipped.
async fn replay<R, E, Error>(reader: &mut R) -> Result<Vec<E>, Error>
where
    R: RevisionedStoreReader<u64, E, Error> + ?Sized,
    E: Send + Sync,
    Error: Send + Sync,
{
    let mut out = Vec::new();
    loop {
        match reader.next(RevisionReadLimits::default()).await? {
            RevisionRead::Entries { entries, .. } => out.extend(entries),
            RevisionRead::ReplayComplete { .. } => return Ok(out),
        }
    }
}

/// Drain empty progress revisions until the replay boundary. Some
/// backends synthesize an empty `Entries` (progress-only revision)
/// before the boundary; consumers must tolerate them.
async fn drain_to_boundary<R, E, Error>(reader: &mut R) -> Result<(), Error>
where
    R: RevisionedStoreReader<u64, E, Error> + ?Sized,
    E: Send + Sync,
    Error: Send + Sync,
{
    loop {
        match reader.next(RevisionReadLimits::default()).await? {
            RevisionRead::Entries { entries, .. } => {
                assert!(
                    entries.is_empty(),
                    "expected only empty progress revisions before the boundary"
                );
            }
            RevisionRead::ReplayComplete { .. } => return Ok(()),
        }
    }
}

fn assert_replay<H>(
    harness: &H,
    actual: Vec<<H::Store as RevisionedStore>::Entry>,
    expected: Vec<<H::Store as RevisionedStore>::Entry>,
) where
    H: RevisionedStoreContractHarness,
{
    assert_eq!(
        actual.len(),
        expected.len(),
        "replay delivered a different number of entries"
    );
    for (actual, expected) in actual.iter().zip(expected.iter()) {
        assert!(
            harness.entries_match(expected, actual),
            "replay entry mismatch: expected {expected:?}, got {actual:?}"
        );
    }
}

/// Runs the portable replay, boundary, monotonicity and live-handoff
/// contract.
pub async fn assert_revisioned_store_contract<H>(harness: &H)
where
    H: RevisionedStoreContractHarness,
{
    let store = harness.store();
    let e1 = harness.entry(1);
    let e2 = harness.entry(2);
    let e3 = harness.entry(3);

    // A fresh store replays nothing and completes immediately (possibly
    // after empty progress revisions).
    let mut fresh = store
        .open(harness.all_selector(0), 0)
        .await
        .expect("open fresh store");
    drain_to_boundary(&mut fresh)
        .await
        .expect("fresh replay boundary");

    // Committed revisions replay in order, after-exclusive. Revisions
    // are backend-assigned (a backend may advance its counter per
    // mutation), so only relative ordering is asserted.
    let r1 = harness.commit(e1.clone()).await.expect("commit revision 1");
    let r2 = harness.commit(e2.clone()).await.expect("commit revision 2");
    assert!(r2 > r1, "revision {r2} must advance beyond {r1}");
    let mut reader = store
        .open(harness.all_selector(0), 0)
        .await
        .expect("open replay reader");
    assert_replay(
        harness,
        replay(&mut reader)
            .await
            .expect("replay committed revisions"),
        vec![e1.clone(), e2.clone()],
    );

    // Reopening after a revision replays only newer revisions.
    let mut partial = store
        .open(harness.all_selector(r1), r1)
        .await
        .expect("open after revision 1");
    assert_replay(
        harness,
        replay(&mut partial).await.expect("partial replay"),
        vec![e2.clone()],
    );

    // Reopening at the head replays nothing and completes immediately
    // (possibly after empty progress revisions).
    let mut at_head = store
        .open(harness.all_selector(r2), r2)
        .await
        .expect("open at head");
    drain_to_boundary(&mut at_head)
        .await
        .expect("head replay boundary");

    // A commit after open is delivered only after the replay boundary.
    let mut boundary = store
        .open(harness.all_selector(0), 0)
        .await
        .expect("open boundary reader");
    let r3 = harness.commit(e3.clone()).await.expect("commit revision 3");
    assert!(r3 > r2, "revision {r3} must advance beyond {r2}");
    assert_replay(
        harness,
        replay(&mut boundary).await.expect("replay before boundary"),
        vec![e1.clone(), e2.clone()],
    );
    let live = boundary
        .next(RevisionReadLimits::default())
        .await
        .expect("live entry after boundary");
    assert!(
        matches!(live, RevisionRead::Entries { revision, .. } if revision > r2),
        "live entry after boundary must be stamped with a revision beyond the boundary"
    );
    let RevisionRead::Entries { entries, .. } = live else {
        unreachable!("live entry matched above")
    };
    assert_eq!(
        entries.len(),
        1,
        "live entry must carry the committed entry"
    );
    assert!(
        harness.entries_match(&e3, &entries[0]),
        "live entry mismatch: expected {e3:?}, got {:?}",
        entries[0]
    );

    // Strict monotonicity: a reader never sees a revision at or below a
    // previously delivered one.
    let mut mono = store
        .open(harness.all_selector(0), 0)
        .await
        .expect("open monotonicity reader");
    let mut last = 0u64;
    loop {
        match mono
            .next(RevisionReadLimits::default())
            .await
            .expect("monotonic read")
        {
            RevisionRead::Entries { revision, .. } => {
                assert!(
                    revision > last,
                    "revision {revision} did not advance beyond {last}"
                );
                last = revision;
            }
            RevisionRead::ReplayComplete { through } => {
                assert!(through >= last, "replay boundary regressed");
                break;
            }
        }
    }

    // A reader opened beyond the head completes immediately (possibly
    // after empty progress revisions).
    let mut beyond = store
        .open(harness.all_selector(100), 100)
        .await
        .expect("open beyond head");
    drain_to_boundary(&mut beyond)
        .await
        .expect("beyond-head replay boundary");
}
