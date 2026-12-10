//! Differential proptest comparing [`SchedulerMachine`] against the naive flat-map [`Oracle`].

use proptest::prelude::*;

use super::super::oracle::Oracle;
use super::*;

#[derive(Debug, Clone)]
enum Op {
    Enqueue {
        key: u8,
        priority: i8,
        order: u16,
    },
    Cancel(u8),
    DrainGrants,
    Release(u8),
    ScheduleRegrant {
        key: u8,
        priority: i8,
        order: u16,
        delay: u8,
    },
    ArmInactivity {
        key: u8,
        generation: u8,
    },
    ClearInactivity(u8),
    ArmAbort {
        key: u8,
        generation: u8,
    },
    ClearAbort(u8),
    SetDurable {
        kind: u8,
        key: u8,
        step: u8,
        delay: u8,
    },
    ClearDurable {
        kind: u8,
        key: u8,
        step: u8,
    },
    PollDurable,
    FinishPrune(u8),
    PollLocal,
    AdvanceWall(u8),
    AdvanceMono(u8),
}

fn any_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u8..4, -2i8..=2, 0u16..20).prop_map(|(key, priority, order)| Op::Enqueue {
            key,
            priority,
            order,
        }),
        (0u8..4).prop_map(Op::Cancel),
        Just(Op::DrainGrants),
        (0u8..4).prop_map(Op::Release),
        (0u8..4, -2i8..=2, 0u16..20, 0u8..40).prop_map(|(key, priority, order, delay)| {
            Op::ScheduleRegrant {
                key,
                priority,
                order,
                delay,
            }
        }),
        (0u8..4, 1u8..5).prop_map(|(key, generation)| Op::ArmInactivity { key, generation }),
        (0u8..4).prop_map(Op::ClearInactivity),
        (0u8..4, 1u8..5).prop_map(|(key, generation)| Op::ArmAbort { key, generation }),
        (0u8..4).prop_map(Op::ClearAbort),
        (0u8..3, 0u8..4, 0u8..2, 0u8..40).prop_map(|(kind, key, step, delay)| Op::SetDurable {
            kind,
            key,
            step,
            delay,
        }),
        (0u8..3, 0u8..4, 0u8..2).prop_map(|(kind, key, step)| Op::ClearDurable { kind, key, step }),
        Just(Op::PollDurable),
        (0u8..4).prop_map(Op::FinishPrune),
        Just(Op::PollLocal),
        (0u8..30).prop_map(Op::AdvanceWall),
        (0u8..30).prop_map(Op::AdvanceMono),
    ]
}

fn key_name(k: u8) -> String {
    format!("k{k}")
}

fn durable(kind: u8, key: u8, step: u8) -> DurableDeadline {
    match kind {
        0 => DurableDeadline::Timer {
            key: key_name(key),
            step: u64::from(step),
        },
        1 => DurableDeadline::Retry { key: key_name(key) },
        _ => DurableDeadline::Prune { key: key_name(key) },
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn machine_matches_naive_oracle(
        max_leases in 1usize..=3,
        max_prunes in 1usize..=2,
        ops in prop::collection::vec(any_op(), 1..80),
    ) {
        let cfg = SchedulerConfig {
            max_in_flight_leases: max_leases,
            max_in_flight_prunes: max_prunes,
            inactivity_timeout_ms: 15,
            abort_timeout_ms: 10,
        };
        let mut s = SchedulerMachine::new(cfg);
        let mut o = Oracle::new(cfg);
        let mut wall_ms = 100u64;
        let mut mono_ms = 100u64;

        for op in ops {
            match op {
                Op::Enqueue { key, priority, order } => {
                    s.enqueue_runnable(key_name(key), i32::from(priority), u64::from(order));
                    o.enqueue_runnable(key_name(key), i32::from(priority), u64::from(order));
                }
                Op::Cancel(key) => {
                    s.cancel_runnable(&key_name(key));
                    o.cancel_runnable(&key_name(key));
                }
                Op::DrainGrants => {
                    prop_assert_eq!(s.drain_grants(), o.drain_grants());
                }
                Op::Release(key) => {
                    s.release_lease(&key_name(key));
                    o.release_lease(&key_name(key));
                }
                Op::ScheduleRegrant { key, priority, order, delay } => {
                    let due = mono_ms + u64::from(delay);
                    s.schedule_regrant(key_name(key), i32::from(priority), u64::from(order), due);
                    o.schedule_regrant(key_name(key), i32::from(priority), u64::from(order), due);
                }
                Op::ArmInactivity { key, generation } => {
                    s.arm_inactivity(key_name(key), lease(u64::from(generation)), mono_ms);
                    o.arm_inactivity(key_name(key), lease(u64::from(generation)), mono_ms);
                }
                Op::ClearInactivity(key) => {
                    s.clear_inactivity(&key_name(key));
                    o.clear_inactivity(&key_name(key));
                }
                Op::ArmAbort { key, generation } => {
                    s.arm_abort(key_name(key), lease(u64::from(generation)), mono_ms);
                    o.arm_abort(key_name(key), lease(u64::from(generation)), mono_ms);
                }
                Op::ClearAbort(key) => {
                    s.clear_abort(&key_name(key));
                    o.clear_abort(&key_name(key));
                }
                Op::SetDurable { kind, key, step, delay } => {
                    let d = durable(kind, key, step);
                    let due = wall_ms + u64::from(delay);
                    s.set_durable_deadline(d.clone(), due);
                    o.set_durable_deadline(d, due);
                }
                Op::ClearDurable { kind, key, step } => {
                    let d = durable(kind, key, step);
                    s.clear_durable_deadline(&d);
                    o.clear_durable_deadline(&d);
                }
                Op::PollDurable => {
                    prop_assert_eq!(s.poll_durable(wall_ms), o.poll_durable(wall_ms));
                }
                Op::FinishPrune(key) => {
                    s.finish_prune(&key_name(key));
                    o.finish_prune(&key_name(key));
                }
                Op::PollLocal => {
                    prop_assert_eq!(s.poll_local(mono_ms), o.poll_local(mono_ms));
                }
                Op::AdvanceWall(dt) => wall_ms += u64::from(dt),
                Op::AdvanceMono(dt) => mono_ms += u64::from(dt),
            }

            prop_assert_eq!(s.in_flight_leases(), o.in_flight_leases());
            prop_assert_eq!(s.in_flight_prunes(), o.in_flight_prunes());
            prop_assert_eq!(s.runnable_len(), o.runnable_len());
            prop_assert_eq!(s.next_wall_deadline_ms(), o.next_wall_deadline_ms());
            prop_assert_eq!(s.next_mono_deadline_ms(), o.next_mono_deadline_ms());
            prop_assert!(s.in_flight_leases().len() <= max_leases);
            prop_assert!(s.in_flight_prunes().len() <= max_prunes);
        }
    }
}
