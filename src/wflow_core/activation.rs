//! Process-local lease and host activation machine, sans-IO.
//!
//! Coordinates `Spawning -> Running <-> ParkedOnWait -> Draining -> Gone` for each job key,
//! enforcing lease fencing, spawn error classification, exponential unavailable backoff, and
//! "stopped before replaced" draining.
//!
//! # Laws
//!
//! 1. **Single active slot per key ("stopped before replaced").** A key has at most one active
//!    slot (`Spawning`, `Running`, `ParkedOnWait`, or `Draining`). While `Draining`, a new
//!    [`ActivationEvent::Granted`] is queued as `pending` and never emits `Spawn` until
//!    `SessionStopped` or `AbortTimeout` finishes the drain.
//! 2. **Lease fencing.** Events carrying a stale `lease` are ignored, except a stale
//!    `SpawnSucceeded`, which emits [`ActivationAction::DropSession`] so the driver never leaks a
//!    late session handle.
//! 3. **Spawn error classification.** [`SpawnError::Rejected`] transitions to `Gone`, resets
//!    unavailable backoff, and emits [`ActivationAction::ReportHandlerUnavailable`] (pausing the
//!    job without burning retries). [`SpawnError::Unavailable`] transitions to `Gone`, increments
//!    capped exponential backoff, and emits [`ActivationAction::RevokeAndBackoff`].
//! 4. **Backoff reset on success.** `SpawnSucceeded` for the active `Spawning` lease resets the
//!    key's consecutive unavailable streak to `0`.
//! 5. **Warm wait parking and wake.** `ParkedOnWait` arms inactivity; `WaitResolved` on the
//!    matching `(lease, step)` clears inactivity and emits [`ActivationAction::ResumeSession`].
//! 6. **Unexpected session loss revokes lease.** `SessionStopped` while `Running` or
//!    `ParkedOnWait` transitions to `Gone` and emits [`ActivationAction::RevokeLease`] without
//!    burning retries.
//! 7. **Drain completion and pending promotion.** `SessionStopped` or `AbortTimeout` on a
//!    `Draining` lease clears the abort timeout and promotes any queued `pending` grant directly
//!    into `Spawning`.
//! 8. **Pending grant cancellation.** `Drain` targeting the queued `pending` lease drops `pending`
//!    without disturbing the currently draining lease.

use std::collections::BTreeMap;

use crate::partition::Lease;
use crate::partition::WflowTarget;
use crate::protocol::StepIndex;

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;

/// Configuration for [`ActivationMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActivationConfig {
    pub unavailable_initial_backoff_ms: u64,
    pub unavailable_max_backoff_ms: u64,
}

impl ActivationConfig {
    pub const fn bounded_default() -> Self {
        Self {
            unavailable_initial_backoff_ms: 100,
            unavailable_max_backoff_ms: 30_000,
        }
    }

    /// Exponential 2x backoff in ms for 1-based failure streak `streak`.
    pub fn backoff_ms(&self, streak: u32) -> u64 {
        if self.unavailable_initial_backoff_ms == 0 || self.unavailable_max_backoff_ms == 0 {
            return 0;
        }
        let shift = streak.saturating_sub(1).min(30);
        self.unavailable_initial_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(self.unavailable_max_backoff_ms)
    }
}

/// Classification of a host spawn failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnError {
    /// Permanent mismatch (unknown handler, missing pinned revision, invalid target).
    Rejected { message: String },
    /// Transient capacity, startup, or transport unavailability.
    Unavailable { message: String },
}

/// Why an active local lease is being drained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainReason {
    Revoked,
    Inactivity,
    Cancelled,
    Settled,
    Superseded,
}

/// Observable per-key slot state inside [`ActivationMachine`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationPhase {
    Spawning {
        lease: Lease,
        target: WflowTarget,
    },
    Running {
        lease: Lease,
        target: WflowTarget,
    },
    ParkedOnWait {
        lease: Lease,
        target: WflowTarget,
        step: StepIndex,
    },
    Draining {
        lease: Lease,
        reason: DrainReason,
        pending: Option<(Lease, WflowTarget)>,
    },
}

impl ActivationPhase {
    pub fn lease(&self) -> Lease {
        match self {
            Self::Spawning { lease, .. }
            | Self::Running { lease, .. }
            | Self::ParkedOnWait { lease, .. }
            | Self::Draining { lease, .. } => *lease,
        }
    }
}

/// Inputs driven into [`ActivationMachine::handle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationEvent {
    Granted {
        key: String,
        lease: Lease,
        target: WflowTarget,
    },
    SpawnSucceeded {
        key: String,
        lease: Lease,
    },
    SpawnFailed {
        key: String,
        lease: Lease,
        error: SpawnError,
    },
    ParkedOnWait {
        key: String,
        lease: Lease,
        step: StepIndex,
    },
    WaitResolved {
        key: String,
        lease: Lease,
        step: StepIndex,
    },
    Drain {
        key: String,
        lease: Lease,
        reason: DrainReason,
    },
    SessionStopped {
        key: String,
        lease: Lease,
    },
    AbortTimeout {
        key: String,
        lease: Lease,
    },
}

/// Side-effect commands returned by [`ActivationMachine::handle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationAction {
    Spawn {
        key: String,
        lease: Lease,
        target: WflowTarget,
    },
    PollSession {
        key: String,
        lease: Lease,
    },
    ResumeSession {
        key: String,
        lease: Lease,
        step: StepIndex,
    },
    DropSession {
        key: String,
        lease: Lease,
    },
    Abort {
        key: String,
        lease: Lease,
    },
    ForceDrop {
        key: String,
        lease: Lease,
    },
    ArmInactivity {
        key: String,
        lease: Lease,
    },
    ClearInactivity {
        key: String,
    },
    ArmAbortTimeout {
        key: String,
        lease: Lease,
    },
    ClearAbortTimeout {
        key: String,
    },
    ReportHandlerUnavailable {
        key: String,
        lease: Lease,
        target: WflowTarget,
        message: String,
    },
    RevokeAndBackoff {
        key: String,
        lease: Lease,
        backoff_ms: u64,
        message: String,
    },
    RevokeLease {
        key: String,
        lease: Lease,
        reason: String,
    },
}

/// Sans-IO host activation machine.
#[derive(Debug, Clone)]
pub struct ActivationMachine {
    config: ActivationConfig,
    slots: BTreeMap<String, ActivationPhase>,
    unavailable_streaks: BTreeMap<String, u32>,
}

impl ActivationMachine {
    pub fn new(config: ActivationConfig) -> Self {
        Self {
            config,
            slots: BTreeMap::new(),
            unavailable_streaks: BTreeMap::new(),
        }
    }

    pub fn config(&self) -> ActivationConfig {
        self.config
    }

    pub fn slot(&self, key: &str) -> Option<&ActivationPhase> {
        self.slots.get(key)
    }

    pub fn active_count(&self) -> usize {
        self.slots.len()
    }

    pub fn unavailable_streak(&self, key: &str) -> u32 {
        self.unavailable_streaks.get(key).copied().unwrap_or(0)
    }

    pub fn handle(&mut self, event: ActivationEvent) -> Vec<ActivationAction> {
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
        let mut actions = Vec::new();
        match self.slots.get_mut(&key) {
            None => {
                self.slots.insert(
                    key.clone(),
                    ActivationPhase::Spawning {
                        lease,
                        target: target.clone(),
                    },
                );
                actions.push(ActivationAction::Spawn { key, lease, target });
            }
            Some(ActivationPhase::Draining {
                lease: draining_lease,
                pending,
                ..
            }) => {
                if *draining_lease != lease {
                    *pending = Some((lease, target));
                }
            }
            Some(existing) => {
                let old_lease = existing.lease();
                if old_lease == lease {
                    return actions;
                }
                let was_parked = matches!(existing, ActivationPhase::ParkedOnWait { .. });
                *existing = ActivationPhase::Draining {
                    lease: old_lease,
                    reason: DrainReason::Superseded,
                    pending: Some((lease, target)),
                };
                if was_parked {
                    actions.push(ActivationAction::ClearInactivity { key: key.clone() });
                }
                actions.push(ActivationAction::Abort {
                    key: key.clone(),
                    lease: old_lease,
                });
                actions.push(ActivationAction::ArmAbortTimeout {
                    key,
                    lease: old_lease,
                });
            }
        }
        actions
    }

    fn on_spawn_succeeded(&mut self, key: String, lease: Lease) -> Vec<ActivationAction> {
        match self.slots.get(&key) {
            Some(ActivationPhase::Spawning { lease: l, target }) if *l == lease => {
                let target = target.clone();
                self.unavailable_streaks.remove(&key);
                self.slots
                    .insert(key.clone(), ActivationPhase::Running { lease, target });
                vec![ActivationAction::PollSession { key, lease }]
            }
            Some(ActivationPhase::Draining { lease: l, .. }) if *l == lease => {
                let mut actions = vec![ActivationAction::DropSession {
                    key: key.clone(),
                    lease,
                }];
                self.finish_drain(key, &mut actions);
                actions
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
        match self.slots.get(&key) {
            Some(ActivationPhase::Spawning { lease: l, target }) if *l == lease => {
                let target = target.clone();
                self.slots.remove(&key);
                match error {
                    SpawnError::Rejected { message } => {
                        self.unavailable_streaks.remove(&key);
                        vec![ActivationAction::ReportHandlerUnavailable {
                            key,
                            lease,
                            target,
                            message,
                        }]
                    }
                    SpawnError::Unavailable { message } => {
                        let streak = self
                            .unavailable_streaks
                            .get(&key)
                            .copied()
                            .unwrap_or(0)
                            .saturating_add(1);
                        self.unavailable_streaks.insert(key.clone(), streak);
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
            Some(ActivationPhase::Draining { lease: l, .. }) if *l == lease => {
                let mut actions = Vec::new();
                self.finish_drain(key, &mut actions);
                actions
            }
            _ => Vec::new(),
        }
    }

    fn on_parked_on_wait(
        &mut self,
        key: String,
        lease: Lease,
        step: StepIndex,
    ) -> Vec<ActivationAction> {
        match self.slots.get(&key) {
            Some(ActivationPhase::Running { lease: l, target }) if *l == lease => {
                let target = target.clone();
                self.slots.insert(
                    key.clone(),
                    ActivationPhase::ParkedOnWait {
                        lease,
                        target,
                        step,
                    },
                );
                vec![ActivationAction::ArmInactivity { key, lease }]
            }
            _ => Vec::new(),
        }
    }

    fn on_wait_resolved(
        &mut self,
        key: String,
        lease: Lease,
        step: StepIndex,
    ) -> Vec<ActivationAction> {
        match self.slots.get(&key) {
            Some(ActivationPhase::ParkedOnWait {
                lease: l,
                target,
                step: s,
            }) if *l == lease && *s == step => {
                let target = target.clone();
                self.slots
                    .insert(key.clone(), ActivationPhase::Running { lease, target });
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
        let mut actions = Vec::new();
        let Some(slot) = self.slots.get_mut(&key) else {
            return actions;
        };
        match slot {
            ActivationPhase::Draining {
                lease: l, pending, ..
            } => {
                if *l != lease
                    && pending
                        .as_ref()
                        .is_some_and(|(pending_lease, _)| *pending_lease == lease)
                {
                    *pending = None;
                }
            }
            ActivationPhase::Spawning { lease: l, .. }
            | ActivationPhase::Running { lease: l, .. }
            | ActivationPhase::ParkedOnWait { lease: l, .. }
                if *l == lease =>
            {
                let was_parked = matches!(slot, ActivationPhase::ParkedOnWait { .. });
                *slot = ActivationPhase::Draining {
                    lease,
                    reason,
                    pending: None,
                };
                if was_parked {
                    actions.push(ActivationAction::ClearInactivity { key: key.clone() });
                }
                actions.push(ActivationAction::Abort {
                    key: key.clone(),
                    lease,
                });
                actions.push(ActivationAction::ArmAbortTimeout { key, lease });
            }
            _ => {}
        }
        actions
    }

    fn on_session_stopped(&mut self, key: String, lease: Lease) -> Vec<ActivationAction> {
        match self.slots.get(&key) {
            Some(ActivationPhase::Draining { lease: l, .. }) if *l == lease => {
                let mut actions = Vec::new();
                self.finish_drain(key, &mut actions);
                actions
            }
            Some(ActivationPhase::Running { lease: l, .. }) if *l == lease => {
                self.slots.remove(&key);
                vec![ActivationAction::RevokeLease {
                    key,
                    lease,
                    reason: "session lost".to_owned(),
                }]
            }
            Some(ActivationPhase::ParkedOnWait { lease: l, .. }) if *l == lease => {
                self.slots.remove(&key);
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
        match self.slots.get(&key) {
            Some(ActivationPhase::Draining { lease: l, .. }) if *l == lease => {
                let mut actions = vec![ActivationAction::ForceDrop {
                    key: key.clone(),
                    lease,
                }];
                self.finish_drain(key, &mut actions);
                actions
            }
            _ => Vec::new(),
        }
    }

    fn finish_drain(&mut self, key: String, actions: &mut Vec<ActivationAction>) {
        let Some(ActivationPhase::Draining { pending, .. }) = self.slots.remove(&key) else {
            return;
        };
        actions.push(ActivationAction::ClearAbortTimeout { key: key.clone() });
        if let Some((next_lease, target)) = pending {
            self.slots.insert(
                key.clone(),
                ActivationPhase::Spawning {
                    lease: next_lease,
                    target: target.clone(),
                },
            );
            actions.push(ActivationAction::Spawn {
                key,
                lease: next_lease,
                target,
            });
        }
    }
}
