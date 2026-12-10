//! Differential proptest comparing [`ActivationMachine`] against the reference [`Oracle`].

use proptest::prelude::*;

use super::super::oracle::Oracle;
use super::*;

fn any_event() -> impl Strategy<Value = ActivationEvent> {
    let key = (0u8..3).prop_map(|k| format!("k{k}"));
    let lease_strat = (1u64..=5).prop_map(lease);
    let reason = prop_oneof![
        Just(DrainReason::Revoked),
        Just(DrainReason::Inactivity),
        Just(DrainReason::Cancelled),
        Just(DrainReason::Settled),
    ];
    prop_oneof![
        (key.clone(), lease_strat.clone()).prop_map(|(key, lease)| ActivationEvent::Granted {
            key,
            lease,
            target: target("w1"),
        }),
        (key.clone(), lease_strat.clone())
            .prop_map(|(key, lease)| ActivationEvent::SpawnSucceeded { key, lease }),
        (key.clone(), lease_strat.clone(), any::<bool>()).prop_map(|(key, lease, rejected)| {
            ActivationEvent::SpawnFailed {
                key,
                lease,
                error: if rejected {
                    SpawnError::Rejected {
                        message: "rej".into(),
                    }
                } else {
                    SpawnError::Unavailable {
                        message: "unavail".into(),
                    }
                },
            }
        }),
        (key.clone(), lease_strat.clone(), 0u64..3)
            .prop_map(|(key, lease, step)| { ActivationEvent::ParkedOnWait { key, lease, step } }),
        (key.clone(), lease_strat.clone(), 0u64..3)
            .prop_map(|(key, lease, step)| { ActivationEvent::WaitResolved { key, lease, step } }),
        (key.clone(), lease_strat.clone(), reason)
            .prop_map(|(key, lease, reason)| { ActivationEvent::Drain { key, lease, reason } }),
        (key.clone(), lease_strat.clone())
            .prop_map(|(key, lease)| ActivationEvent::SessionStopped { key, lease }),
        (key, lease_strat).prop_map(|(key, lease)| ActivationEvent::AbortTimeout { key, lease }),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn machine_matches_oracle(events in prop::collection::vec(any_event(), 1..80)) {
        let cfg = ActivationConfig {
            unavailable_initial_backoff_ms: 100,
            unavailable_max_backoff_ms: 800,
        };
        let mut m = ActivationMachine::new(cfg);
        let mut o = Oracle::new(cfg);

        for ev in events {
            let am = m.handle(ev.clone());
            let ao = o.handle(ev);
            prop_assert_eq!(am, ao);
            prop_assert_eq!(m.active_count(), o.active_count());
            for k in ["k0", "k1", "k2"] {
                prop_assert_eq!(m.slot(k), o.slot(k));
                prop_assert_eq!(m.unavailable_streak(k), o.unavailable_streak(k));
            }
        }
    }
}
