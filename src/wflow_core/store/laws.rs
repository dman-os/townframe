//! Shared backend law suites for [`LogStore`], [`SnapStore`], and [`MaterializedStore`].
//!
//! Every storage implementation (`Memory*` in PR 2, `Sqlite*` native + OPFS in PR 4) runs these
//! exact async laws so semantics cannot drift between backends.

use std::collections::BTreeMap;

use wflow_wdk::Json;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::Wait;

use crate::partition::Command;
use crate::partition::Decision;
use crate::partition::InvocationRetryPolicy;
use crate::partition::PartitionMachine;
use crate::partition::WflowTarget;
use crate::scheduler::DurableDeadline;

use super::LogError;
use super::LogStore;
use super::MaterializedError;
use super::MaterializedStore;
use super::SnapError;
use super::SnapStore;
use super::WatchChangeKind;
use super::rebuild_from_stores;

/// Verify all [`LogStore`] laws on a fresh store instance:
/// 1. Monotonic epoch bump on `open` fences older writers (`LogError::Fenced`).
/// 2. Strict `expected_lsn == frontier + 1` sequencing (`LogError::SequenceMismatch`).
/// 3. Ordered paged `read_range` round-trip.
/// 4. Bounded `trim_through` respects `archived_lsn`, fences stale epochs, and never trims above
///    `archived_lsn`.
pub async fn assert_log_store_laws<L: LogStore>(store: &L) {
    let p = 7;
    let h1 = store.open(p).await.expect("first open");
    assert_eq!(h1.partition_incarnation, p);
    assert_eq!(h1.frontier_lsn, 0);
    assert!(h1.authority_epoch >= 1);

    // Out-of-order LSN rejected.
    assert_eq!(
        store
            .append(p, h1.authority_epoch, 2, b"bad".to_vec())
            .await,
        Err(LogError::SequenceMismatch {
            expected_lsn: 2,
            actual_frontier: 0,
        })
    );

    // Append 5 entries.
    for i in 1..=5u64 {
        let lsn = store
            .append(p, h1.authority_epoch, i, format!("entry-{i}").into_bytes())
            .await
            .expect("append");
        assert_eq!(lsn, i);
    }

    // Re-open bumps epoch and fences h1.
    let h2 = store.open(p).await.expect("second open");
    assert!(h2.authority_epoch > h1.authority_epoch);
    assert_eq!(h2.frontier_lsn, 5);
    assert_eq!(
        store
            .append(p, h1.authority_epoch, 6, b"stale".to_vec())
            .await,
        Err(LogError::Fenced {
            expected_epoch: h1.authority_epoch,
            actual_epoch: h2.authority_epoch,
        })
    );
    assert_eq!(
        store.trim_through(p, h1.authority_epoch, 3, 2).await,
        Err(LogError::Fenced {
            expected_epoch: h1.authority_epoch,
            actual_epoch: h2.authority_epoch,
        })
    );

    // Paged read returns exact ascending entries.
    let p1 = store.read_range(p, 1, 2).await.expect("page 1");
    assert_eq!(p1.entries.len(), 2);
    assert_eq!(p1.entries[0].lsn, 1);
    assert_eq!(p1.entries[1].lsn, 2);
    assert_eq!(p1.next_lsn, Some(3));
    assert_eq!(p1.frontier_lsn, 5);

    let p2 = store.read_range(p, 3, 10).await.expect("page 2");
    assert_eq!(p2.entries.len(), 3);
    assert_eq!(p2.entries[2].lsn, 5);
    assert_eq!(p2.next_lsn, None);

    // Bounded trim_through deletes only <= archived_lsn (3) in pages of 2.
    let t1 = store
        .trim_through(p, h2.authority_epoch, 3, 2)
        .await
        .expect("trim page 1");
    assert_eq!(t1.trimmed_count, 2);
    assert_eq!(t1.trimmed_lsn, 2);
    assert!(t1.more_remaining);

    let t2 = store
        .trim_through(p, h2.authority_epoch, 3, 2)
        .await
        .expect("trim page 2");
    assert_eq!(t2.trimmed_count, 1);
    assert_eq!(t2.trimmed_lsn, 3);
    assert!(!t2.more_remaining);

    // Entries 4 and 5 must still exist intact.
    let rem = store.read_range(p, 1, 10).await.expect("remaining");
    let lsns: Vec<u64> = rem.entries.iter().map(|e| e.lsn).collect();
    assert_eq!(lsns, vec![4, 5]);
}

/// Verify all [`SnapStore`] laws on a fresh store instance:
/// 1. Uncommitted uploads are invisible to `load_latest`.
/// 2. `commit_pointer` is monotonic CAS (rejects stale cuts, rejects missing refs, idempotent on
///    exact same `(cut_lsn, snap_ref)`).
/// 3. `gc_older_than` deletes old snapshots while never deleting the active committed snapshot.
pub async fn assert_snap_store_laws<S: SnapStore>(store: &S) {
    let p = 11;
    assert_eq!(store.load_latest(p).await.expect("empty"), None);

    // Upload without committing pointer: still invisible.
    let r1 = store
        .put_snapshot(p, 5, b"snap-5".to_vec())
        .await
        .expect("put 5");
    assert_eq!(store.load_latest(p).await.expect("uncommitted"), None);

    // Committing an unknown ref fails.
    assert!(matches!(
        store.commit_pointer(p, 5, "missing-ref").await,
        Err(SnapError::NotFound { .. })
    ));

    // Commit pointer at 5.
    let ptr1 = store.commit_pointer(p, 5, &r1).await.expect("commit 5");
    assert_eq!(ptr1.cut_lsn, 5);
    assert_eq!(ptr1.snap_ref, r1);
    // Exact duplicate commit is idempotent.
    assert_eq!(
        store.commit_pointer(p, 5, &r1).await.expect("dup commit"),
        ptr1
    );

    let loaded = store
        .load_latest(p)
        .await
        .expect("load 5")
        .expect("present");
    assert_eq!(loaded.cut_lsn, 5);
    assert_eq!(loaded.bytes, b"snap-5");

    // Upload at 10 and commit; stale cut <= 10 rejected.
    let r2 = store
        .put_snapshot(p, 10, b"snap-10".to_vec())
        .await
        .expect("put 10");
    let r_old = store
        .put_snapshot(p, 7, b"snap-7".to_vec())
        .await
        .expect("put 7");
    store.commit_pointer(p, 10, &r2).await.expect("commit 10");
    assert_eq!(
        store.commit_pointer(p, 7, &r_old).await,
        Err(SnapError::StaleCut {
            requested_lsn: 7,
            current_lsn: 10,
        })
    );

    // GC with keep_from_lsn > committed_lsn still keeps active committed snapshot!
    let deleted = store.gc_older_than(p, 999).await.expect("gc");
    assert_eq!(deleted, 2);
    let still_loaded = store
        .load_latest(p)
        .await
        .expect("load after gc")
        .expect("active snapshot survives gc");
    assert_eq!(still_loaded.cut_lsn, 10);
    assert_eq!(still_loaded.bytes, b"snap-10");
}

/// Verify all [`MaterializedStore`] laws and full rebuild-from-snapshot+log parity.
pub async fn assert_materialized_and_rebuild_laws<L, S, M>(log: &L, snap: &S, live: &M, rebuilt: &M)
where
    L: LogStore,
    S: SnapStore,
    M: MaterializedStore,
{
    let p = 19;
    let hdr = log.open(p).await.expect("open log");
    let epoch = hdr.authority_epoch;
    let policy = InvocationRetryPolicy::bounded_default();
    let mut machine = PartitionMachine::new(p, epoch, policy);

    let apply_cmd = |machine: &mut PartitionMachine, cmd: Command| match machine.prepare(cmd) {
        Decision::Commit(tr) => {
            let lsn = machine.last_lsn() + 1;
            machine.apply(lsn, tr.clone());
            (lsn, tr)
        }
        other => panic!("expected Commit, got {other:?}"),
    };

    let pin_a = WflowTarget::pinned("orders", "v1");
    let pin_b = WflowTarget::pinned("billing", "v2");

    // 1. Submit two jobs (one timer wait, one settled receipt).
    let (lsn1, tr1) = apply_cmd(
        &mut machine,
        Command::Submit {
            key: "j1".into(),
            target: pin_a.clone(),
            args_json: Json::from("null"),
            priority: 1,
            policy: None,
            retention_ms: 100,
            now_ms: 10,
        },
    );
    let (lsn2, tr2) = apply_cmd(
        &mut machine,
        Command::Submit {
            key: "j2".into(),
            target: pin_b.clone(),
            args_json: Json::from("null"),
            priority: 0,
            policy: None,
            retention_ms: 50,
            now_ms: 10,
        },
    );

    // Out-of-order LSN rejected by MaterializedStore.
    assert_eq!(
        live.apply(p, 2, &tr2).await,
        Err(MaterializedError::SequenceMismatch {
            expected_lsn: 1,
            actual_lsn: 2,
        })
    );

    // Persist + materialize first two transitions, then take a snapshot at LSN 2.
    for (lsn, tr) in [(lsn1, &tr1), (lsn2, &tr2)] {
        let bytes = serde_json::to_vec(tr).expect("encode transition");
        log.append(p, epoch, lsn, bytes).await.expect("log append");
        live.apply(p, lsn, tr).await.expect("mat apply");
    }
    // Idempotent replay of already-applied LSN returns current rev without error.
    let rev_before = live.watch_since(p, 0, 100).await.expect("watch").rev;
    let rev_idem = live.apply(p, lsn2, &tr2).await.expect("idempotent apply");
    assert_eq!(rev_idem, rev_before);

    let snap_bytes = serde_json::to_vec(&machine.to_snapshot()).expect("encode snap");
    let snap_ref = snap.put_snapshot(p, 2, snap_bytes).await.expect("put snap");
    snap.commit_pointer(p, 2, &snap_ref)
        .await
        .expect("commit snap");
    log.trim_through(p, epoch, 2, 10).await.expect("trim log");

    // 2. Append post-snapshot transitions (LSNs 3..=9): timer wait on j1, settled receipt on j2,
    //    and retry backoff at the same fire_at_ms = 500 on j3.
    append_post_snapshot_transitions(p, epoch, &mut machine, &pin_a, log, live).await;

    // Verify live materialized queries and rebuild parity from SnapStore + trimmed LogStore.
    assert_live_and_rebuilt_parity(p, epoch, policy, &machine, &pin_a, log, snap, live, rebuilt)
        .await;
}

async fn append_post_snapshot_transitions<L: LogStore, M: MaterializedStore>(
    p: u64,
    epoch: u64,
    machine: &mut PartitionMachine,
    pin_a: &WflowTarget,
    log: &L,
    live: &M,
) {
    let apply_cmd = |machine: &mut PartitionMachine, cmd: Command| match machine.prepare(cmd) {
        Decision::Commit(tr) => {
            let lsn = machine.last_lsn() + 1;
            machine.apply(lsn, tr.clone());
            (lsn, tr)
        }
        other => panic!("expected Commit, got {other:?}"),
    };

    let (lsn3, tr3) = apply_cmd(
        machine,
        Command::GrantLease {
            key: "j1".into(),
            now_ms: 20,
        },
    );
    let lease_j1 = machine.job("j1").unwrap().current_lease().unwrap();
    let (lsn4, tr4) = apply_cmd(
        machine,
        Command::RegisterWait {
            key: "j1".into(),
            lease: lease_j1,
            step: 0,
            meta: StepMeta {
                kind: StepKind::Sleep,
                name: Some("s1".into()),
            },
            wait: Wait::Timer { duration_ms: 475 },
            now_ms: 25,
        },
    );
    let (lsn5, tr5) = apply_cmd(
        machine,
        Command::GrantLease {
            key: "j2".into(),
            now_ms: 30,
        },
    );
    let lease_j2 = machine.job("j2").unwrap().current_lease().unwrap();
    let (lsn6, tr6) = apply_cmd(
        machine,
        Command::AttemptFinished {
            key: "j2".into(),
            lease: lease_j2,
            steps: 0,
            result: Ok(Json::from("true")),
            now_ms: 100,
        },
    );
    let mut j3_policy = InvocationRetryPolicy::bounded_default();
    j3_policy.initial_delay_ms = 400;
    j3_policy.max_delay_ms = 400;
    let (lsn7, tr7) = apply_cmd(
        machine,
        Command::Submit {
            key: "j3".into(),
            target: pin_a.clone(),
            args_json: Json::from("null"),
            priority: 0,
            policy: Some(j3_policy),
            retention_ms: 100,
            now_ms: 100,
        },
    );
    let (lsn8, tr8) = apply_cmd(
        machine,
        Command::GrantLease {
            key: "j3".into(),
            now_ms: 100,
        },
    );
    let lease_j3 = machine.job("j3").unwrap().current_lease().unwrap();
    let (lsn9, tr9) = apply_cmd(
        machine,
        Command::AttemptFailed {
            key: "j3".into(),
            lease: lease_j3,
            error: "transient failure".into(),
            retry_after_ms: Some(400),
            now_ms: 100,
        },
    );

    for (lsn, tr) in [
        (lsn3, &tr3),
        (lsn4, &tr4),
        (lsn5, &tr5),
        (lsn6, &tr6),
        (lsn7, &tr7),
        (lsn8, &tr8),
        (lsn9, &tr9),
    ] {
        let bytes = serde_json::to_vec(tr).expect("encode transition");
        log.append(p, epoch, lsn, bytes).await.expect("log append");
        live.apply(p, lsn, tr).await.expect("mat apply");
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "shared store law helper checking live vs rebuilt state across all three stores"
)]
async fn assert_live_and_rebuilt_parity<L, S, M>(
    p: u64,
    epoch: u64,
    policy: InvocationRetryPolicy,
    machine: &PartitionMachine,
    pin_a: &WflowTarget,
    log: &L,
    snap: &S,
    live: &M,
    rebuilt: &M,
) where
    L: LogStore,
    S: SnapStore,
    M: MaterializedStore,
{
    assert_eq!(live.applied_lsn(p).await.expect("applied"), 9);
    assert!(live.get_job(p, "j1").await.expect("j1").is_some());
    assert!(live.get_job(p, "j2").await.expect("j2").is_none());
    assert!(live.get_job(p, "j3").await.expect("j3").is_some());
    assert!(live.get_receipt(p, "j2").await.expect("r2").is_some());

    let expected_pins = BTreeMap::from([(pin_a.clone(), 2usize)]);
    assert_eq!(live.live_pins(p).await.expect("pins"), expected_pins);

    assert!(
        live.due_deadlines(p, 499, 10)
            .await
            .expect("due before")
            .is_empty()
    );
    assert_eq!(
        live.due_deadlines(p, 500, 10).await.expect("due at 500"),
        vec![
            (
                500,
                DurableDeadline::Timer {
                    key: "j1".into(),
                    step: 0,
                }
            ),
            (500, DurableDeadline::Retry { key: "j3".into() }),
        ]
    );
    assert!(
        live.expired_receipts(p, 149, 10)
            .await
            .expect("exp before")
            .is_empty()
    );
    assert_eq!(
        live.expired_receipts(p, 150, 10).await.expect("exp at 150"),
        vec![(150, "j2".into())]
    );

    let watch = live.watch_since(p, 0, 100).await.expect("watch all");
    assert_eq!(watch.rev, 9);
    assert_eq!(watch.changes.len(), 9);
    assert_eq!(watch.changes[5].kind, WatchChangeKind::ReceiptSettled);
    assert_eq!(watch.changes[5].key, "j2");
    let tail = live.watch_since(p, 8, 100).await.expect("watch tail");
    assert_eq!(tail.changes.len(), 1);
    assert_eq!(tail.changes[0].rev, 9);

    let rebuilt_machine = rebuild_from_stores(p, epoch, policy, log, snap, rebuilt, 2)
        .await
        .expect("rebuild");

    assert_eq!(rebuilt_machine, *machine);
    assert_eq!(rebuilt.applied_lsn(p).await.expect("rebuilt lsn"), 9);
    assert_eq!(
        rebuilt.load_active_jobs(p).await.expect("rebuilt jobs"),
        live.load_active_jobs(p).await.expect("live jobs")
    );
    assert_eq!(
        rebuilt.get_receipt(p, "j2").await.expect("rebuilt r2"),
        live.get_receipt(p, "j2").await.expect("live r2")
    );
    assert_eq!(
        rebuilt.live_pins(p).await.expect("rebuilt pins"),
        live.live_pins(p).await.expect("live pins")
    );
    assert_eq!(
        rebuilt
            .due_deadlines(p, 1000, 10)
            .await
            .expect("rebuilt due"),
        live.due_deadlines(p, 1000, 10).await.expect("live due")
    );
    assert_eq!(
        rebuilt
            .expired_receipts(p, 1000, 10)
            .await
            .expect("rebuilt exp"),
        live.expired_receipts(p, 1000, 10).await.expect("live exp")
    );
}
