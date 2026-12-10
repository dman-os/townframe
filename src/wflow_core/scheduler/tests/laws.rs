//! One named test per law of [`SchedulerMachine`].

use super::*;

fn cfg(max_leases: usize, max_prunes: usize) -> SchedulerConfig {
    SchedulerConfig {
        max_in_flight_leases: max_leases,
        max_in_flight_prunes: max_prunes,
        inactivity_timeout_ms: 50,
        abort_timeout_ms: 30,
    }
}

#[test]
fn law_1_and_2_priority_fifo_and_concurrency_cap() {
    let mut s = SchedulerMachine::new(cfg(2, 2));
    s.enqueue_runnable("low1".into(), 0, 1);
    s.enqueue_runnable("high2".into(), 10, 3);
    s.enqueue_runnable("high1".into(), 10, 2);
    s.enqueue_runnable("low2".into(), 0, 4);

    assert_eq!(s.drain_grants(), vec!["high1", "high2"]);
    assert_eq!(s.in_flight_leases().len(), 2);
    // Cap reached.
    assert!(s.drain_grants().is_empty());
    // Re-enqueuing an in-flight key is ignored.
    s.enqueue_runnable("high1".into(), 99, 0);
    s.release_lease("high1");
    assert_eq!(s.drain_grants(), vec!["low1"]);
}

#[test]
fn law_3_regrant_backoff_gates_runnable_until_due() {
    let mut s = SchedulerMachine::new(cfg(4, 2));
    s.enqueue_runnable("k1".into(), 5, 1);
    s.schedule_regrant("k1".into(), 5, 1, 100);
    assert!(s.drain_grants().is_empty());
    assert_eq!(s.next_mono_deadline_ms(), Some(100));
    assert!(s.poll_local(99).is_empty());
    assert!(s.drain_grants().is_empty());

    assert!(s.poll_local(100).is_empty());
    assert_eq!(s.drain_grants(), vec!["k1"]);
}

#[test]
fn law_4_5_6_durable_deadlines_and_prune_cap() {
    let mut s = SchedulerMachine::new(cfg(4, 1));
    s.set_durable_deadline(DurableDeadline::Prune { key: "p1".into() }, 10);
    s.set_durable_deadline(DurableDeadline::Prune { key: "p2".into() }, 20);
    s.set_durable_deadline(DurableDeadline::Retry { key: "r1".into() }, 50);

    assert_eq!(s.next_wall_deadline_ms(), Some(10));
    assert_eq!(
        s.poll_durable(25),
        vec![DurableDeadline::Prune { key: "p1".into() }]
    );
    // Prune slot is full: p2 is held back and next_wall_deadline_ms reports r1 (50), not p2 (20).
    assert_eq!(s.next_wall_deadline_ms(), Some(50));
    assert!(s.poll_durable(25).is_empty());

    s.finish_prune("p1");
    assert_eq!(s.next_wall_deadline_ms(), Some(20));
    assert_eq!(
        s.poll_durable(25),
        vec![DurableDeadline::Prune { key: "p2".into() }]
    );
}

#[test]
fn law_7_and_8_local_timeouts_replace_and_clear_on_release() {
    let mut s = SchedulerMachine::new(cfg(4, 2));
    s.enqueue_runnable("k1".into(), 0, 1);
    assert_eq!(s.drain_grants(), vec!["k1"]);
    s.arm_inactivity("k1".into(), lease(1), 10);
    s.arm_abort("k1".into(), lease(1), 10);
    // Replace inactivity deadline with later one.
    s.arm_inactivity("k1".into(), lease(2), 100);
    assert_eq!(s.next_mono_deadline_ms(), Some(40));
    assert_eq!(
        s.poll_local(40),
        vec![LocalEvent::AbortExpired {
            key: "k1".into(),
            lease: lease(1),
        }]
    );
    s.release_lease("k1");
    assert_eq!(s.next_mono_deadline_ms(), None);
    // Idempotent clears.
    s.cancel_runnable("missing");
    s.clear_durable_deadline(&DurableDeadline::Retry {
        key: "missing".into(),
    });
}
