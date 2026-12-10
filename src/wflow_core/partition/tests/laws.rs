//! One named test per law of [`PartitionMachine`].

use wflow_wdk::TerminalError;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::protocol::Fault;

use super::*;

fn machine() -> PartitionMachine {
    PartitionMachine::new(1, 1, InvocationRetryPolicy::bounded_default())
}

fn meta(kind: StepKind, name: Option<&str>) -> StepMeta {
    StepMeta {
        kind,
        name: name.map(str::to_owned),
    }
}

#[test]
fn law_1_key_only_idempotency_and_reincarnation_after_prune() {
    let mut m = machine();
    submit(&mut m, "j1");
    let first_inc = m.job("j1").unwrap().incarnation;

    // Duplicate submit with different args/target is still a key-only no-op.
    assert_eq!(
        m.prepare(Command::Submit {
            key: "j1".into(),
            target: WflowTarget::pinned("other", "v2"),
            args_json: "{\"different\":true}".into(),
            priority: 9,
            policy: None,
            retention_ms: 500,
            now_ms: 20,
        }),
        Decision::Noop(NoopReason::AlreadyExists)
    );

    let lease = grant(&mut m, "j1", 20);
    commit(
        &mut m,
        Command::AttemptFinished {
            key: "j1".into(),
            lease,
            steps: 0,
            result: Ok("1".into()),
            now_ms: 30,
        },
    );
    // Still idempotent while receipt is retained.
    assert_eq!(
        m.prepare(Command::Submit {
            key: "j1".into(),
            target: WflowTarget::unpinned("order"),
            args_json: "{}".into(),
            priority: 0,
            policy: None,
            retention_ms: 1000,
            now_ms: 50,
        }),
        Decision::Noop(NoopReason::AlreadyExists)
    );

    commit(
        &mut m,
        Command::Prune {
            key: "j1".into(),
            now_ms: 1030,
        },
    );
    submit(&mut m, "j1");
    assert!(m.job("j1").unwrap().incarnation > first_inc);
}

#[test]
#[should_panic(expected = "strict LSN order")]
fn law_2_apply_requires_strict_lsn_order() {
    let mut m = machine();
    let Decision::Commit(tr) = m.prepare(Command::Submit {
        key: "j1".into(),
        target: WflowTarget::unpinned("order"),
        args_json: "{}".into(),
        priority: 0,
        policy: None,
        retention_ms: 1000,
        now_ms: 0,
    }) else {
        panic!();
    };
    m.apply(2, tr);
}

#[test]
fn law_3_epoch_and_generation_fencing() {
    let mut m = machine();
    submit(&mut m, "j1");
    let lease1 = grant(&mut m, "j1", 10);
    // Simulate restart into epoch 2.
    let snap = m.to_snapshot();
    let mut m2 = PartitionMachine::from_snapshot(snap, 2, InvocationRetryPolicy::bounded_default());
    assert_eq!(
        m2.prepare(Command::AttemptFinished {
            key: "j1".into(),
            lease: lease1,
            steps: 0,
            result: Ok("1".into()),
            now_ms: 20,
        }),
        Decision::Reject(RejectReason::StaleLease)
    );
    // Recover stale lease and grant fresh lease in epoch 2.
    commit(
        &mut m2,
        Command::RecoverStaleLease {
            key: "j1".into(),
            now_ms: 20,
        },
    );
    let lease2 = grant(&mut m2, "j1", 25);
    assert_eq!(lease2.authority_epoch, 2);
    assert_eq!(lease2.generation, 2);
    // Old lease is still rejected.
    assert_eq!(
        m2.prepare(Command::RecordStep {
            key: "j1".into(),
            lease: lease1,
            step: 0,
            meta: meta(StepKind::Run, Some("a")),
            outcome: StepOutcome::Value("1".into()),
            now_ms: 30,
        }),
        Decision::Reject(RejectReason::StaleLease)
    );
}

#[test]
fn law_4_sequential_steps_and_retry_reset() {
    let mut m = machine();
    submit(&mut m, "j1");
    let lease = grant(&mut m, "j1", 10);
    commit(
        &mut m,
        Command::AttemptFailed {
            key: "j1".into(),
            lease,
            error: "boom".into(),
            retry_after_ms: Some(10),
            now_ms: 20,
        },
    );
    assert_eq!(m.job("j1").unwrap().retry_count, 1);
    commit(
        &mut m,
        Command::FireRetry {
            key: "j1".into(),
            now_ms: 30,
        },
    );
    let lease = grant(&mut m, "j1", 30);
    assert_eq!(
        m.prepare(Command::RecordStep {
            key: "j1".into(),
            lease,
            step: 1,
            meta: meta(StepKind::Run, Some("a")),
            outcome: StepOutcome::Value("1".into()),
            now_ms: 35,
        }),
        Decision::Reject(RejectReason::StepOutOfOrder)
    );
    commit(
        &mut m,
        Command::RecordStep {
            key: "j1".into(),
            lease,
            step: 0,
            meta: meta(StepKind::Run, Some("a")),
            outcome: StepOutcome::Value("1".into()),
            now_ms: 35,
        },
    );
    let job = m.job("j1").unwrap();
    assert_eq!(job.steps.len(), 1);
    assert_eq!(job.retry_count, 0);
    assert_eq!(job.retry_loop_started_ms, None);
}

#[test]
fn law_5_durable_waits_survive_lease_revocation() {
    let mut m = machine();
    submit(&mut m, "j1");
    let lease = grant(&mut m, "j1", 10);
    commit(
        &mut m,
        Command::RegisterWait {
            key: "j1".into(),
            lease,
            step: 0,
            meta: meta(StepKind::Sleep, None),
            wait: Wait::Timer { duration_ms: 50 },
            now_ms: 100,
        },
    );
    // Revoke lease while parked.
    commit(
        &mut m,
        Command::RevokeLease {
            key: "j1".into(),
            lease,
            now_ms: 110,
        },
    );
    assert!(matches!(
        m.job("j1").unwrap().phase,
        JobPhase::Waiting { lease: None, .. }
    ));
    // Early fire is rejected.
    assert_eq!(
        m.prepare(Command::FireDeadline {
            key: "j1".into(),
            step: 0,
            now_ms: 149,
        }),
        Decision::Reject(RejectReason::DeadlineNotDue)
    );
    // Firing at deadline makes the job Runnable with the resolved step recorded.
    commit(
        &mut m,
        Command::FireDeadline {
            key: "j1".into(),
            step: 0,
            now_ms: 150,
        },
    );
    assert_eq!(m.job("j1").unwrap().phase, JobPhase::Runnable);
    assert_eq!(m.job("j1").unwrap().steps.len(), 1);
}

#[test]
fn law_6_immediate_wait_resolution_from_queued_signal_and_promise() {
    let mut m = machine();
    submit(&mut m, "j1");
    commit(
        &mut m,
        Command::SendSignal {
            key: "j1".into(),
            signal: "inbox".into(),
            message_id: "m1".into(),
            payload_json: "\"hi\"".into(),
            now_ms: 10,
        },
    );
    commit(
        &mut m,
        Command::ResolvePromise {
            key: "j1".into(),
            name: "approval".into(),
            outcome: PromiseOutcome::Resolved("true".into()),
            now_ms: 10,
        },
    );
    let lease = grant(&mut m, "j1", 15);
    let tr = commit(
        &mut m,
        Command::RegisterWait {
            key: "j1".into(),
            lease,
            step: 0,
            meta: meta(StepKind::Signal, Some("inbox")),
            wait: Wait::Signal { timeout_ms: None },
            now_ms: 20,
        },
    );
    assert!(matches!(tr, Transition::WaitResolved { .. }));
    assert_eq!(m.job("j1").unwrap().phase, JobPhase::Running { lease });

    let tr = commit(
        &mut m,
        Command::RegisterWait {
            key: "j1".into(),
            lease,
            step: 1,
            meta: meta(StepKind::Promise, Some("approval")),
            wait: Wait::Promise { timeout_ms: None },
            now_ms: 21,
        },
    );
    assert!(matches!(tr, Transition::WaitResolved { .. }));
    assert_eq!(m.job("j1").unwrap().steps.len(), 2);
}

#[test]
fn law_7_signal_dedup_and_fifo_per_topic() {
    let mut m = machine();
    submit(&mut m, "j1");
    for (sig, id, val) in [("a", "1", "10"), ("b", "1", "20"), ("a", "2", "11")] {
        commit(
            &mut m,
            Command::SendSignal {
                key: "j1".into(),
                signal: sig.into(),
                message_id: id.into(),
                payload_json: val.into(),
                now_ms: 10,
            },
        );
    }
    // Duplicate on topic "a" is a no-op; same id on topic "b" already succeeded independently.
    assert_eq!(
        m.prepare(Command::SendSignal {
            key: "j1".into(),
            signal: "a".into(),
            message_id: "1".into(),
            payload_json: "999".into(),
            now_ms: 11,
        }),
        Decision::Noop(NoopReason::DuplicateSignal)
    );
    let lease = grant(&mut m, "j1", 15);
    commit(
        &mut m,
        Command::RegisterWait {
            key: "j1".into(),
            lease,
            step: 0,
            meta: meta(StepKind::Signal, Some("b")),
            wait: Wait::Signal { timeout_ms: None },
            now_ms: 20,
        },
    );
    commit(
        &mut m,
        Command::RegisterWait {
            key: "j1".into(),
            lease,
            step: 1,
            meta: meta(StepKind::Signal, Some("a")),
            wait: Wait::Signal { timeout_ms: None },
            now_ms: 21,
        },
    );
    // Dedup still remembers consumed message_id "1" on "a".
    assert_eq!(
        m.prepare(Command::SendSignal {
            key: "j1".into(),
            signal: "a".into(),
            message_id: "1".into(),
            payload_json: "999".into(),
            now_ms: 22,
        }),
        Decision::Noop(NoopReason::DuplicateSignal)
    );
    assert_eq!(
        m.job("j1").unwrap().steps[0].outcome,
        StepOutcome::Value("20".into())
    );
    assert_eq!(
        m.job("j1").unwrap().steps[1].outcome,
        StepOutcome::Value("10".into())
    );
}

#[test]
fn law_8_one_shot_promises_are_idempotent_and_rereadable() {
    let mut m = machine();
    submit(&mut m, "j1");
    commit(
        &mut m,
        Command::ResolvePromise {
            key: "j1".into(),
            name: "p".into(),
            outcome: PromiseOutcome::Rejected(TerminalError::new("nope")),
            now_ms: 10,
        },
    );
    assert_eq!(
        m.prepare(Command::ResolvePromise {
            key: "j1".into(),
            name: "p".into(),
            outcome: PromiseOutcome::Resolved("42".into()),
            now_ms: 11,
        }),
        Decision::Noop(NoopReason::PromiseAlreadyResolved)
    );
    let lease = grant(&mut m, "j1", 15);
    for step in 0..2 {
        commit(
            &mut m,
            Command::RegisterWait {
                key: "j1".into(),
                lease,
                step,
                meta: meta(StepKind::Promise, Some("p")),
                wait: Wait::Promise { timeout_ms: None },
                now_ms: 20,
            },
        );
    }
    assert_eq!(
        m.job("j1").unwrap().steps[0].outcome,
        StepOutcome::TerminalErr(TerminalError::new("nope"))
    );
    assert_eq!(
        m.job("j1").unwrap().steps[1].outcome,
        StepOutcome::TerminalErr(TerminalError::new("nope"))
    );
}

#[test]
fn law_9_crash_revoke_does_not_count_as_failure() {
    let mut m = machine();
    submit(&mut m, "j1");
    let lease = grant(&mut m, "j1", 10);
    commit(
        &mut m,
        Command::RevokeLease {
            key: "j1".into(),
            lease,
            now_ms: 20,
        },
    );
    let job = m.job("j1").unwrap();
    assert_eq!(job.phase, JobPhase::Runnable);
    assert_eq!(job.retry_count, 0);
}

#[test]
fn law_10_bounded_retry_pause_and_kill_policies() {
    let mut m = machine();
    for (key, on_max) in [("p", OnMaxAttempts::Pause), ("k", OnMaxAttempts::Kill)] {
        commit(
            &mut m,
            Command::Submit {
                key: key.into(),
                target: WflowTarget::unpinned("w"),
                args_json: "null".into(),
                priority: 0,
                policy: Some(InvocationRetryPolicy {
                    initial_delay_ms: 10,
                    factor: BackoffFactor::TWO,
                    max_delay_ms: 100,
                    max_attempts: Some(2),
                    on_max_attempts: on_max,
                }),
                retention_ms: 500,
                now_ms: 0,
            },
        );
        let l1 = grant(&mut m, key, 10);
        commit(
            &mut m,
            Command::AttemptFailed {
                key: key.into(),
                lease: l1,
                error: "e1".into(),
                retry_after_ms: None,
                now_ms: 10,
            },
        );
        assert!(matches!(
            m.job(key).unwrap().phase,
            JobPhase::RetryBackoff { fire_at_ms: 20, .. }
        ));
        commit(
            &mut m,
            Command::FireRetry {
                key: key.into(),
                now_ms: 20,
            },
        );
        let l2 = grant(&mut m, key, 20);
        commit(
            &mut m,
            Command::AttemptFailed {
                key: key.into(),
                lease: l2,
                error: "e2".into(),
                retry_after_ms: None,
                now_ms: 20,
            },
        );
    }
    assert!(matches!(
        m.job("p").unwrap().phase,
        JobPhase::Paused {
            reason: PauseReason::MaxAttemptsExhausted { attempts: 2, .. }
        }
    ));
    assert!(matches!(
        m.receipt("k").unwrap().outcome,
        JobOutcome::RetriesExhausted { attempts: 2, .. }
    ));
}

#[test]
fn law_11_handler_unavailable_and_fault_pause_and_resume_may_repin() {
    let mut m = machine();
    commit(
        &mut m,
        Command::Submit {
            key: "j1".into(),
            target: WflowTarget::pinned("nodule", "sha256:aaa"),
            args_json: "null".into(),
            priority: 0,
            policy: None,
            retention_ms: 500,
            now_ms: 0,
        },
    );
    let l1 = grant(&mut m, "j1", 10);
    commit(
        &mut m,
        Command::HandlerUnavailable {
            key: "j1".into(),
            lease: l1,
            message: "digest evicted".into(),
            now_ms: 15,
        },
    );
    assert_eq!(m.job("j1").unwrap().retry_count, 0);
    assert!(matches!(
        m.job("j1").unwrap().phase,
        JobPhase::Paused {
            reason: PauseReason::HandlerUnavailable { .. }
        }
    ));
    // Explicit resume with re-pin.
    commit(
        &mut m,
        Command::Resume {
            key: "j1".into(),
            repin: Some(WflowTarget::pinned("nodule", "sha256:bbb")),
            now_ms: 20,
        },
    );
    assert_eq!(
        m.job("j1").unwrap().target,
        WflowTarget::pinned("nodule", "sha256:bbb")
    );
    let l2 = grant(&mut m, "j1", 25);
    commit(
        &mut m,
        Command::AttemptFaulted {
            key: "j1".into(),
            lease: l2,
            fault: Fault::Truncated {
                steps: 0,
                recorded: 1,
            },
            now_ms: 30,
        },
    );
    assert!(matches!(
        m.job("j1").unwrap().phase,
        JobPhase::Paused {
            reason: PauseReason::Faulted(Fault::Truncated { .. })
        }
    ));
}

#[test]
fn law_12_cooperative_cancel_waits_for_active_lease_to_stop() {
    let mut m = machine();
    submit(&mut m, "idle");
    commit(
        &mut m,
        Command::Cancel {
            key: "idle".into(),
            reason: "bye".into(),
            now_ms: 10,
        },
    );
    assert!(matches!(
        m.receipt("idle").unwrap().outcome,
        JobOutcome::Cancelled { .. }
    ));

    submit(&mut m, "busy");
    let lease = grant(&mut m, "busy", 10);
    commit(
        &mut m,
        Command::Cancel {
            key: "busy".into(),
            reason: "stop".into(),
            now_ms: 15,
        },
    );
    assert!(matches!(
        m.job("busy").unwrap().phase,
        JobPhase::Cancelling { .. }
    ));
    // Further progress on the cancelling lease is rejected.
    assert_eq!(
        m.prepare(Command::AttemptFinished {
            key: "busy".into(),
            lease,
            steps: 0,
            result: Ok("1".into()),
            now_ms: 20,
        }),
        Decision::Reject(RejectReason::InvalidPhase)
    );
    // Revoking confirms the lease stopped and settles as Cancelled.
    commit(
        &mut m,
        Command::RevokeLease {
            key: "busy".into(),
            lease,
            now_ms: 25,
        },
    );
    assert!(matches!(
        m.receipt("busy").unwrap().outcome,
        JobOutcome::Cancelled { .. }
    ));
}

#[test]
fn law_13_and_14_receipt_retention_and_live_pins() {
    let mut m = machine();
    commit(
        &mut m,
        Command::Submit {
            key: "j1".into(),
            target: WflowTarget::pinned("mod", "rev1"),
            args_json: "null".into(),
            priority: 0,
            policy: None,
            retention_ms: 500,
            now_ms: 100,
        },
    );
    assert_eq!(
        m.live_pins().get(&WflowTarget::pinned("mod", "rev1")),
        Some(&1)
    );
    let lease = grant(&mut m, "j1", 100);
    commit(
        &mut m,
        Command::AttemptFinished {
            key: "j1".into(),
            lease,
            steps: 0,
            result: Ok("true".into()),
            now_ms: 120,
        },
    );
    // Settled receipt does NOT hold a live handler pin.
    assert!(m.live_pins().is_empty());
    assert_eq!(m.receipt("j1").unwrap().retained_until_ms, 620);
    assert_eq!(
        m.prepare(Command::Prune {
            key: "j1".into(),
            now_ms: 619,
        }),
        Decision::Reject(RejectReason::RetentionNotExpired)
    );
    commit(
        &mut m,
        Command::Prune {
            key: "j1".into(),
            now_ms: 620,
        },
    );
    assert!(m.receipt("j1").is_none());
}
