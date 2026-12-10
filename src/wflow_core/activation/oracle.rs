//! Naive reference oracle for [`ActivationMachine`]: stores the history of events per key and
//! recomputes the current state and action from scratch via an independent match table.

use std::collections::BTreeMap;

use crate::partition::Lease;
use crate::partition::WflowTarget;

use super::ActivationAction;
use super::ActivationConfig;
use super::ActivationEvent;
use super::ActivationPhase;
use super::DrainReason;
use super::SpawnError;

#[derive(Debug, Clone)]
pub(super) struct Oracle {
    config: ActivationConfig,
    slots: BTreeMap<String, Option<ActivationPhase>>,
    streaks: BTreeMap<String, u32>,
}

impl Oracle {
    pub(super) fn new(config: ActivationConfig) -> Self {
        Self {
            config,
            slots: BTreeMap::new(),
            streaks: BTreeMap::new(),
        }
    }

    pub(super) fn slot(&self, key: &str) -> Option<&ActivationPhase> {
        self.slots.get(key).and_then(|o| o.as_ref())
    }

    pub(super) fn active_count(&self) -> usize {
        self.slots.values().filter(|o| o.is_some()).count()
    }

    pub(super) fn unavailable_streak(&self, key: &str) -> u32 {
        self.streaks.get(key).copied().unwrap_or(0)
    }

    pub(super) fn handle(&mut self, event: ActivationEvent) -> Vec<ActivationAction> {
        match event {
            ActivationEvent::Granted { key, lease, target } => self.on_granted(key, lease, target),
            ActivationEvent::SpawnSucceeded { key, lease } => self.on_spawn_succeeded(key, lease),
            ActivationEvent::SpawnFailed { key, lease, error } => {
                self.on_spawn_failed(key, lease, error)
            }
            ActivationEvent::ParkedOnWait { key, lease, step } => {
                self.on_parked_on_wait(key, lease, step)
            }
            ActivationEvent::WaitResolved { key, lease, step } => {
                self.on_wait_resolved(key, lease, step)
            }
            ActivationEvent::Drain { key, lease, reason } => self.on_drain(key, lease, reason),
            ActivationEvent::SessionStopped { key, lease } => self.on_session_stopped(key, lease),
            ActivationEvent::AbortTimeout { key, lease } => self.on_abort_timeout(key, lease),
        }
    }

    fn on_granted(
        &mut self,
        key: String,
        lease: Lease,
        target: WflowTarget,
    ) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            None => {
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::Spawning {
                        lease,
                        target: target.clone(),
                    }),
                );
                vec![ActivationAction::Spawn { key, lease, target }]
            }
            Some(ActivationPhase::Draining {
                lease: old,
                reason,
                pending: _,
            }) => {
                if old != lease {
                    self.slots.insert(
                        key,
                        Some(ActivationPhase::Draining {
                            lease: old,
                            reason,
                            pending: Some((lease, target)),
                        }),
                    );
                }
                Vec::new()
            }
            Some(other) => {
                let old = other.lease();
                if old == lease {
                    return Vec::new();
                }
                let mut out = Vec::new();
                if matches!(other, ActivationPhase::ParkedOnWait { .. }) {
                    out.push(ActivationAction::ClearInactivity { key: key.clone() });
                }
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::Draining {
                        lease: old,
                        reason: DrainReason::Superseded,
                        pending: Some((lease, target)),
                    }),
                );
                out.push(ActivationAction::Abort {
                    key: key.clone(),
                    lease: old,
                });
                out.push(ActivationAction::ArmAbortTimeout { key, lease: old });
                out
            }
        }
    }

    fn on_spawn_succeeded(&mut self, key: String, lease: Lease) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Spawning { lease: l, target }) if l == lease => {
                self.streaks.insert(key.clone(), 0);
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::Running { lease, target }),
                );
                vec![ActivationAction::PollSession { key, lease }]
            }
            Some(ActivationPhase::Draining {
                lease: l, pending, ..
            }) if l == lease => {
                let mut out = vec![
                    ActivationAction::DropSession {
                        key: key.clone(),
                        lease,
                    },
                    ActivationAction::ClearAbortTimeout { key: key.clone() },
                ];
                self.promote_pending(key, pending, &mut out);
                out
            }
            _ => vec![ActivationAction::DropSession { key, lease }],
        }
    }

    fn on_spawn_failed(
        &mut self,
        key: String,
        lease: Lease,
        error: SpawnError,
    ) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Spawning { lease: l, target }) if l == lease => {
                self.slots.insert(key.clone(), None);
                match error {
                    SpawnError::Rejected { message } => {
                        self.streaks.insert(key.clone(), 0);
                        vec![ActivationAction::ReportHandlerUnavailable {
                            key,
                            lease,
                            target,
                            message,
                        }]
                    }
                    SpawnError::Unavailable { message } => {
                        let streak = self
                            .streaks
                            .get(&key)
                            .copied()
                            .unwrap_or(0)
                            .saturating_add(1);
                        self.streaks.insert(key.clone(), streak);
                        let backoff_ms = self.config.backoff_ms(streak);
                        vec![ActivationAction::RevokeAndBackoff {
                            key,
                            lease,
                            backoff_ms,
                            message,
                        }]
                    }
                }
            }
            Some(ActivationPhase::Draining {
                lease: l, pending, ..
            }) if l == lease => {
                let mut out = vec![ActivationAction::ClearAbortTimeout { key: key.clone() }];
                self.promote_pending(key, pending, &mut out);
                out
            }
            _ => Vec::new(),
        }
    }

    fn on_parked_on_wait(&mut self, key: String, lease: Lease, step: u64) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Running { lease: l, target }) if l == lease => {
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::ParkedOnWait {
                        lease,
                        target,
                        step,
                    }),
                );
                vec![ActivationAction::ArmInactivity { key, lease }]
            }
            _ => Vec::new(),
        }
    }

    fn on_wait_resolved(&mut self, key: String, lease: Lease, step: u64) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::ParkedOnWait {
                lease: l,
                target,
                step: s,
            }) if l == lease && s == step => {
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::Running { lease, target }),
                );
                vec![
                    ActivationAction::ClearInactivity { key: key.clone() },
                    ActivationAction::ResumeSession { key, lease, step },
                ]
            }
            _ => Vec::new(),
        }
    }

    fn on_drain(
        &mut self,
        key: String,
        lease: Lease,
        reason: DrainReason,
    ) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Draining {
                lease: l,
                reason: r,
                pending: Some((pl, _)),
            }) if l != lease && pl == lease => {
                self.slots.insert(
                    key,
                    Some(ActivationPhase::Draining {
                        lease: l,
                        reason: r,
                        pending: None,
                    }),
                );
                Vec::new()
            }
            Some(
                other @ (ActivationPhase::Spawning { .. }
                | ActivationPhase::Running { .. }
                | ActivationPhase::ParkedOnWait { .. }),
            ) if other.lease() == lease => {
                let mut out = Vec::new();
                if matches!(other, ActivationPhase::ParkedOnWait { .. }) {
                    out.push(ActivationAction::ClearInactivity { key: key.clone() });
                }
                self.slots.insert(
                    key.clone(),
                    Some(ActivationPhase::Draining {
                        lease,
                        reason,
                        pending: None,
                    }),
                );
                out.push(ActivationAction::Abort {
                    key: key.clone(),
                    lease,
                });
                out.push(ActivationAction::ArmAbortTimeout { key, lease });
                out
            }
            _ => Vec::new(),
        }
    }

    fn on_session_stopped(&mut self, key: String, lease: Lease) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Draining {
                lease: l, pending, ..
            }) if l == lease => {
                let mut out = vec![ActivationAction::ClearAbortTimeout { key: key.clone() }];
                self.promote_pending(key, pending, &mut out);
                out
            }
            Some(ActivationPhase::Running { lease: l, .. }) if l == lease => {
                self.slots.insert(key.clone(), None);
                vec![ActivationAction::RevokeLease {
                    key,
                    lease,
                    reason: "session lost".to_owned(),
                }]
            }
            Some(ActivationPhase::ParkedOnWait { lease: l, .. }) if l == lease => {
                self.slots.insert(key.clone(), None);
                vec![
                    ActivationAction::ClearInactivity { key: key.clone() },
                    ActivationAction::RevokeLease {
                        key,
                        lease,
                        reason: "session lost".to_owned(),
                    },
                ]
            }
            _ => Vec::new(),
        }
    }

    fn on_abort_timeout(&mut self, key: String, lease: Lease) -> Vec<ActivationAction> {
        let current = self.slots.get(&key).and_then(|o| o.clone());
        match current {
            Some(ActivationPhase::Draining {
                lease: l, pending, ..
            }) if l == lease => {
                let mut out = vec![
                    ActivationAction::ForceDrop {
                        key: key.clone(),
                        lease,
                    },
                    ActivationAction::ClearAbortTimeout { key: key.clone() },
                ];
                self.promote_pending(key, pending, &mut out);
                out
            }
            _ => Vec::new(),
        }
    }

    fn promote_pending(
        &mut self,
        key: String,
        pending: Option<(Lease, WflowTarget)>,
        out: &mut Vec<ActivationAction>,
    ) {
        if let Some((next_lease, target)) = pending {
            self.slots.insert(
                key.clone(),
                Some(ActivationPhase::Spawning {
                    lease: next_lease,
                    target: target.clone(),
                }),
            );
            out.push(ActivationAction::Spawn {
                key,
                lease: next_lease,
                target,
            });
        } else {
            self.slots.insert(key, None);
        }
    }
}
