//! Differential proptest comparing [`PartitionMachine`] (plus periodic snapshot+restore) against
//! the naive log-scanning [`Oracle`] after every command.

use proptest::prelude::*;

use wflow_wdk::TerminalError;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::protocol::Fault;

use super::super::oracle::Oracle;
use super::*;

#[derive(Debug, Clone)]
enum Op {
    Submit {
        key: u8,
        pin: Option<u8>,
        on_max_kill: bool,
        max_attempts: u8,
    },
    Grant {
        key: u8,
    },
    RecordStep {
        key: u8,
        stale: bool,
        step_offset: i8,
    },
    RegisterWait {
        key: u8,
        kind: u8,
        timeout: Option<u16>,
    },
    FireDeadline {
        key: u8,
    },
    SendSignal {
        key: u8,
        topic: u8,
        msg_id: u8,
    },
    ResolvePromise {
        key: u8,
        name: u8,
        reject: bool,
    },
    AttemptFailed {
        key: u8,
        stale: bool,
        override_delay: Option<u16>,
    },
    FireRetry {
        key: u8,
    },
    AttemptFinished {
        key: u8,
        terminal_err: bool,
    },
    AttemptFaulted {
        key: u8,
    },
    HandlerUnavailable {
        key: u8,
    },
    RevokeLease {
        key: u8,
    },
    RecoverStaleLease {
        key: u8,
    },
    Cancel {
        key: u8,
    },
    Pause {
        key: u8,
    },
    Resume {
        key: u8,
        repin: Option<u8>,
    },
    Prune {
        key: u8,
    },
    CrashAndRestore,
    Advance(u16),
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..3, proptest::option::of(0u8..3), any::<bool>(), 1u8..4).prop_map(
            |(key, pin, on_max_kill, max_attempts)| Op::Submit {
                key,
                pin,
                on_max_kill,
                max_attempts,
            }
        ),
        (0u8..3).prop_map(|key| Op::Grant { key }),
        (0u8..3, any::<bool>(), -1i8..=1).prop_map(|(key, stale, step_offset)| Op::RecordStep {
            key,
            stale,
            step_offset,
        }),
        (0u8..3, 0u8..3, proptest::option::of(0u16..50))
            .prop_map(|(key, kind, timeout)| { Op::RegisterWait { key, kind, timeout } }),
        (0u8..3).prop_map(|key| Op::FireDeadline { key }),
        (0u8..3, 0u8..2, 0u8..3).prop_map(|(key, topic, msg_id)| Op::SendSignal {
            key,
            topic,
            msg_id,
        }),
        (0u8..3, 0u8..2, any::<bool>()).prop_map(|(key, name, reject)| Op::ResolvePromise {
            key,
            name,
            reject,
        }),
        (0u8..3, any::<bool>(), proptest::option::of(0u16..30)).prop_map(
            |(key, stale, override_delay)| Op::AttemptFailed {
                key,
                stale,
                override_delay,
            }
        ),
        (0u8..3).prop_map(|key| Op::FireRetry { key }),
        (0u8..3, any::<bool>())
            .prop_map(|(key, terminal_err)| Op::AttemptFinished { key, terminal_err }),
        (0u8..3).prop_map(|key| Op::AttemptFaulted { key }),
        (0u8..3).prop_map(|key| Op::HandlerUnavailable { key }),
        (0u8..3).prop_map(|key| Op::RevokeLease { key }),
        (0u8..3).prop_map(|key| Op::RecoverStaleLease { key }),
        (0u8..3).prop_map(|key| Op::Cancel { key }),
        (0u8..3).prop_map(|key| Op::Pause { key }),
        (0u8..3, proptest::option::of(0u8..3)).prop_map(|(key, repin)| Op::Resume { key, repin }),
        (0u8..3).prop_map(|key| Op::Prune { key }),
        Just(Op::CrashAndRestore),
        (0u16..150).prop_map(Op::Advance),
    ]
}

fn key_name(k: u8) -> String {
    format!("k{k}")
}

fn target(pin: Option<u8>) -> WflowTarget {
    WflowTarget {
        wflow_key: "wf".into(),
        pin: pin.map(|p| format!("p{p}")),
    }
}

fn fake_lease() -> Lease {
    Lease {
        partition_incarnation: 1,
        authority_epoch: 0,
        job_incarnation: 0,
        generation: 0,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn machine_matches_naive_oracle_and_snapshot_roundtrip(
        ops in prop::collection::vec(any_op(), 1..80)
    ) {
        let default_policy = InvocationRetryPolicy::bounded_default();
        let mut machine = PartitionMachine::new(1, 1, default_policy);
        let mut oracle = Oracle::new(1, 1, default_policy);
        let mut now_ms = 100u64;
        let mut epoch = 1u64;

        for op in ops {
            match op {
                Op::Advance(dt) => {
                    now_ms = now_ms.saturating_add(u64::from(dt));
                    continue;
                }
                Op::CrashAndRestore => {
                    epoch += 1;
                    let snap = machine.to_snapshot();
                    let json = serde_json::to_vec(&snap).unwrap();
                    let restored: PartitionStateSnapshot = serde_json::from_slice(&json).unwrap();
                    machine = PartitionMachine::from_snapshot(restored, epoch, default_policy);
                    oracle.bump_epoch(epoch);
                    let (ojobs, oreceipts) = oracle.all_state();
                    prop_assert_eq!(machine.jobs(), &ojobs);
                    prop_assert_eq!(machine.receipts(), &oreceipts);
                    prop_assert_eq!(machine.live_pins(), oracle.live_pins());
                    continue;
                }
                _ => {}
            }

            let cmd = match op {
                Op::Submit { key, pin, on_max_kill, max_attempts } => Command::Submit {
                    key: key_name(key),
                    target: target(pin),
                    args_json: "1".into(),
                    priority: i32::from(key),
                    policy: Some(InvocationRetryPolicy {
                        initial_delay_ms: 5,
                        factor: BackoffFactor::TWO,
                        max_delay_ms: 40,
                        max_attempts: Some(u32::from(max_attempts)),
                        on_max_attempts: if on_max_kill {
                            OnMaxAttempts::Kill
                        } else {
                            OnMaxAttempts::Pause
                        },
                    }),
                    retention_ms: 50,
                    now_ms,
                },
                Op::Grant { key } => Command::GrantLease {
                    key: key_name(key),
                    now_ms,
                },
                Op::RecordStep { key, stale, step_offset } => {
                    let k = key_name(key);
                    let lease = if stale {
                        fake_lease()
                    } else {
                        machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease)
                    };
                    let cur = machine.job(&k).map_or(0i64, |j| j.steps.len() as i64);
                    let step = (cur + i64::from(step_offset)).max(0) as u64;
                    Command::RecordStep {
                        key: k,
                        lease,
                        step,
                        meta: StepMeta {
                            kind: StepKind::Run,
                            name: Some("s".into()),
                        },
                        outcome: StepOutcome::Value("1".into()),
                        now_ms,
                    }
                }
                Op::RegisterWait { key, kind, timeout } => {
                    let k = key_name(key);
                    let lease = machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease);
                    let step = machine.job(&k).map_or(0, |j| j.steps.len() as u64);
                    let (meta, wait) = match kind {
                        0 => (
                            StepMeta { kind: StepKind::Sleep, name: None },
                            Wait::Timer { duration_ms: u64::from(timeout.unwrap_or(10)) },
                        ),
                        1 => (
                            StepMeta { kind: StepKind::Signal, name: Some("s0".into()) },
                            Wait::Signal { timeout_ms: timeout.map(u64::from) },
                        ),
                        _ => (
                            StepMeta { kind: StepKind::Promise, name: Some("p0".into()) },
                            Wait::Promise { timeout_ms: timeout.map(u64::from) },
                        ),
                    };
                    Command::RegisterWait { key: k, lease, step, meta, wait, now_ms }
                }
                Op::FireDeadline { key } => {
                    let k = key_name(key);
                    let step = machine
                        .job(&k)
                        .and_then(Job::active_wait)
                        .map_or(0, |w| w.step);
                    Command::FireDeadline { key: k, step, now_ms }
                }
                Op::SendSignal { key, topic, msg_id } => Command::SendSignal {
                    key: key_name(key),
                    signal: format!("s{topic}"),
                    message_id: format!("m{msg_id}"),
                    payload_json: format!("{msg_id}"),
                    now_ms,
                },
                Op::ResolvePromise { key, name, reject } => Command::ResolvePromise {
                    key: key_name(key),
                    name: format!("p{name}"),
                    outcome: if reject {
                        PromiseOutcome::Rejected(TerminalError::new("rej"))
                    } else {
                        PromiseOutcome::Resolved("7".into())
                    },
                    now_ms,
                },
                Op::AttemptFailed { key, stale, override_delay } => {
                    let k = key_name(key);
                    let lease = if stale {
                        fake_lease()
                    } else {
                        machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease)
                    };
                    Command::AttemptFailed {
                        key: k,
                        lease,
                        error: "err".into(),
                        retry_after_ms: override_delay.map(u64::from),
                        now_ms,
                    }
                }
                Op::FireRetry { key } => Command::FireRetry {
                    key: key_name(key),
                    now_ms,
                },
                Op::AttemptFinished { key, terminal_err } => {
                    let k = key_name(key);
                    let lease = machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease);
                    let steps = machine.job(&k).map_or(0, |j| j.steps.len() as u64);
                    Command::AttemptFinished {
                        key: k,
                        lease,
                        steps,
                        result: if terminal_err {
                            Err(TerminalError::new("bad"))
                        } else {
                            Ok("9".into())
                        },
                        now_ms,
                    }
                }
                Op::AttemptFaulted { key } => {
                    let k = key_name(key);
                    let lease = machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease);
                    Command::AttemptFaulted {
                        key: k,
                        lease,
                        fault: Fault::Abandoned { step: 0 },
                        now_ms,
                    }
                }
                Op::HandlerUnavailable { key } => {
                    let k = key_name(key);
                    let lease = machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease);
                    Command::HandlerUnavailable {
                        key: k,
                        lease,
                        message: "missing".into(),
                        now_ms,
                    }
                }
                Op::RevokeLease { key } => {
                    let k = key_name(key);
                    let lease = machine.job(&k).and_then(Job::current_lease).unwrap_or_else(fake_lease);
                    Command::RevokeLease { key: k, lease, now_ms }
                }
                Op::RecoverStaleLease { key } => Command::RecoverStaleLease {
                    key: key_name(key),
                    now_ms,
                },
                Op::Cancel { key } => Command::Cancel {
                    key: key_name(key),
                    reason: "cancel".into(),
                    now_ms,
                },
                Op::Pause { key } => Command::Pause {
                    key: key_name(key),
                    reason: "op".into(),
                    now_ms,
                },
                Op::Resume { key, repin } => Command::Resume {
                    key: key_name(key),
                    repin: repin.map(|p| target(Some(p))),
                    now_ms,
                },
                Op::Prune { key } => Command::Prune {
                    key: key_name(key),
                    now_ms,
                },
                Op::Advance(_) | Op::CrashAndRestore => unreachable!(),
            };

            let d_real = machine.prepare(cmd.clone());
            let d_oracle = oracle.prepare(cmd);
            prop_assert_eq!(&d_real, &d_oracle);

            if let Decision::Commit(tr) = d_real {
                let next_lsn = machine.last_lsn() + 1;
                machine.apply(next_lsn, tr.clone());
                oracle.apply(next_lsn, tr);
            }

            let (ojobs, oreceipts) = oracle.all_state();
            prop_assert_eq!(machine.jobs(), &ojobs);
            prop_assert_eq!(machine.receipts(), &oreceipts);
            prop_assert_eq!(machine.live_pins(), oracle.live_pins());
        }
    }
}
