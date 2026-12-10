//! One named test per law of [`ActivationMachine`].

use super::*;

fn cfg() -> ActivationConfig {
    ActivationConfig {
        unavailable_initial_backoff_ms: 100,
        unavailable_max_backoff_ms: 400,
    }
}

#[test]
fn law_1_and_7_stopped_before_replaced_and_pending_promotion() {
    let mut m = ActivationMachine::new(cfg());
    assert_eq!(
        m.handle(ActivationEvent::Granted {
            key: "k1".into(),
            lease: lease(1),
            target: target("w1"),
        }),
        vec![ActivationAction::Spawn {
            key: "k1".into(),
            lease: lease(1),
            target: target("w1"),
        }]
    );
    assert_eq!(
        m.handle(ActivationEvent::SpawnSucceeded {
            key: "k1".into(),
            lease: lease(1),
        }),
        vec![ActivationAction::PollSession {
            key: "k1".into(),
            lease: lease(1),
        }]
    );

    // Drain lease 1 and grant lease 2 while lease 1 is still stopping.
    assert_eq!(
        m.handle(ActivationEvent::Drain {
            key: "k1".into(),
            lease: lease(1),
            reason: DrainReason::Revoked,
        }),
        vec![
            ActivationAction::Abort {
                key: "k1".into(),
                lease: lease(1),
            },
            ActivationAction::ArmAbortTimeout {
                key: "k1".into(),
                lease: lease(1),
            },
        ]
    );
    // Lease 2 must NOT spawn yet.
    assert!(
        m.handle(ActivationEvent::Granted {
            key: "k1".into(),
            lease: lease(2),
            target: target("w1"),
        })
        .is_empty()
    );

    // Once lease 1 stops, lease 2 spawns immediately.
    assert_eq!(
        m.handle(ActivationEvent::SessionStopped {
            key: "k1".into(),
            lease: lease(1),
        }),
        vec![
            ActivationAction::ClearAbortTimeout { key: "k1".into() },
            ActivationAction::Spawn {
                key: "k1".into(),
                lease: lease(2),
                target: target("w1"),
            },
        ]
    );
    assert!(matches!(
        m.slot("k1"),
        Some(ActivationPhase::Spawning { lease: l, .. }) if *l == lease(2)
    ));
}

#[test]
fn law_2_stale_leases_are_fenced_and_late_spawns_dropped() {
    let mut m = ActivationMachine::new(cfg());
    m.handle(ActivationEvent::Granted {
        key: "k1".into(),
        lease: lease(2),
        target: target("w1"),
    });
    // Stale SpawnSucceeded must drop the leaked session handle.
    assert_eq!(
        m.handle(ActivationEvent::SpawnSucceeded {
            key: "k1".into(),
            lease: lease(1),
        }),
        vec![ActivationAction::DropSession {
            key: "k1".into(),
            lease: lease(1),
        }]
    );
    // Stale failure / stop / drain are no-ops.
    assert!(
        m.handle(ActivationEvent::SpawnFailed {
            key: "k1".into(),
            lease: lease(1),
            error: SpawnError::Unavailable {
                message: "old".into(),
            },
        })
        .is_empty()
    );
    assert!(
        m.handle(ActivationEvent::SessionStopped {
            key: "k1".into(),
            lease: lease(1),
        })
        .is_empty()
    );
    assert!(
        m.handle(ActivationEvent::Drain {
            key: "k1".into(),
            lease: lease(1),
            reason: DrainReason::Revoked,
        })
        .is_empty()
    );
}

#[test]
fn law_3_and_4_spawn_error_classification_and_backoff_reset() {
    let mut m = ActivationMachine::new(cfg());
    for (generation, expected_backoff) in [(1, 100), (2, 200), (3, 400), (4, 400)] {
        m.handle(ActivationEvent::Granted {
            key: "k1".into(),
            lease: lease(generation),
            target: target("w1"),
        });
        assert_eq!(
            m.handle(ActivationEvent::SpawnFailed {
                key: "k1".into(),
                lease: lease(generation),
                error: SpawnError::Unavailable {
                    message: "busy".into(),
                },
            }),
            vec![ActivationAction::RevokeAndBackoff {
                key: "k1".into(),
                lease: lease(generation),
                backoff_ms: expected_backoff,
                message: "busy".into(),
            }]
        );
    }
    assert_eq!(m.unavailable_streak("k1"), 4);

    // Success resets streak to 0.
    m.handle(ActivationEvent::Granted {
        key: "k1".into(),
        lease: lease(5),
        target: target("w1"),
    });
    m.handle(ActivationEvent::SpawnSucceeded {
        key: "k1".into(),
        lease: lease(5),
    });
    assert_eq!(m.unavailable_streak("k1"), 0);

    // Rejected reports HandlerUnavailable.
    m.handle(ActivationEvent::Granted {
        key: "k2".into(),
        lease: lease(1),
        target: target("missing"),
    });
    assert_eq!(
        m.handle(ActivationEvent::SpawnFailed {
            key: "k2".into(),
            lease: lease(1),
            error: SpawnError::Rejected {
                message: "unknown".into(),
            },
        }),
        vec![ActivationAction::ReportHandlerUnavailable {
            key: "k2".into(),
            lease: lease(1),
            target: target("missing"),
            message: "unknown".into(),
        }]
    );
    assert!(m.slot("k2").is_none());
}

#[test]
fn law_5_and_6_warm_wait_parking_wake_and_unexpected_loss() {
    let mut m = ActivationMachine::new(cfg());
    m.handle(ActivationEvent::Granted {
        key: "k1".into(),
        lease: lease(1),
        target: target("w1"),
    });
    m.handle(ActivationEvent::SpawnSucceeded {
        key: "k1".into(),
        lease: lease(1),
    });

    assert_eq!(
        m.handle(ActivationEvent::ParkedOnWait {
            key: "k1".into(),
            lease: lease(1),
            step: 3,
        }),
        vec![ActivationAction::ArmInactivity {
            key: "k1".into(),
            lease: lease(1),
        }]
    );
    // Wrong step does not wake.
    assert!(
        m.handle(ActivationEvent::WaitResolved {
            key: "k1".into(),
            lease: lease(1),
            step: 4,
        })
        .is_empty()
    );
    assert_eq!(
        m.handle(ActivationEvent::WaitResolved {
            key: "k1".into(),
            lease: lease(1),
            step: 3,
        }),
        vec![
            ActivationAction::ClearInactivity { key: "k1".into() },
            ActivationAction::ResumeSession {
                key: "k1".into(),
                lease: lease(1),
                step: 3,
            },
        ]
    );

    // Unexpected stop revokes lease.
    assert_eq!(
        m.handle(ActivationEvent::SessionStopped {
            key: "k1".into(),
            lease: lease(1),
        }),
        vec![ActivationAction::RevokeLease {
            key: "k1".into(),
            lease: lease(1),
            reason: "session lost".into(),
        }]
    );
    assert!(m.slot("k1").is_none());
}

#[test]
fn law_8_pending_grant_can_be_cancelled_while_draining() {
    let mut m = ActivationMachine::new(cfg());
    m.handle(ActivationEvent::Granted {
        key: "k1".into(),
        lease: lease(1),
        target: target("w1"),
    });
    m.handle(ActivationEvent::Drain {
        key: "k1".into(),
        lease: lease(1),
        reason: DrainReason::Cancelled,
    });
    m.handle(ActivationEvent::Granted {
        key: "k1".into(),
        lease: lease(2),
        target: target("w1"),
    });
    // Cancel pending lease 2.
    assert!(
        m.handle(ActivationEvent::Drain {
            key: "k1".into(),
            lease: lease(2),
            reason: DrainReason::Cancelled,
        })
        .is_empty()
    );
    // When lease 1 times out, slot goes to Gone (lease 2 is NOT spawned).
    assert_eq!(
        m.handle(ActivationEvent::AbortTimeout {
            key: "k1".into(),
            lease: lease(1),
        }),
        vec![
            ActivationAction::ForceDrop {
                key: "k1".into(),
                lease: lease(1),
            },
            ActivationAction::ClearAbortTimeout { key: "k1".into() },
        ]
    );
    assert!(m.slot("k1").is_none());
}
