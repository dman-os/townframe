//! Partition scheduling machine, sans-IO: priority/FIFO runnable queue, node-wide concurrency
//! cap, unified durable deadlines (`Timer`, `Retry`, `Prune` with in-flight purge cap), and
//! monotonic local timeouts (`Regrant`, `Inactivity`, `Abort`).
//!
//! Durable deadlines use wall-clock milliseconds (`wall_ms`) because they originate from
//! persisted timestamps in [`PartitionMachine`](crate::partition::PartitionMachine). Local
//! lease timeouts and host-unavailable regrant backoffs use monotonic milliseconds (`mono_ms`),
//! so wall-clock jumps cannot prematurely evict active sessions.
//!
//! # Laws
//!
//! 1. **Priority then FIFO order.** `drain_grants` yields runnable keys in descending `priority`,
//!    tie-broken by ascending `admitted_order`, then lexicographic `key`.
//! 2. **Concurrency cap.** `in_flight_leases().len()` never exceeds `config.max_in_flight_leases`.
//!    Keys already holding an in-flight lease are not granted a second slot.
//! 3. **Regrant backoff gates runnable admission.** Scheduling a regrant removes the key from the
//!    runnable queue until `mono_ms >= fire_at_mono_ms`, at which point `poll_local` returns it
//!    to the runnable queue with its original `(priority, admitted_order)`.
//! 4. **Durable deadline exactness.** `poll_durable(wall_ms)` fires `Timer` and `Retry` deadlines
//!    with `fire_at <= wall_ms` once, and never fires a deadline with `fire_at > wall_ms`.
//! 5. **In-flight prune cap.** At most `config.max_in_flight_prunes` prune operations are in
//!    flight simultaneously; excess due prunes remain queued until `finish_prune` frees a slot,
//!    so expired receipts never starve live jobs.
//! 6. **Next-deadline accuracy.** `next_wall_deadline_ms` returns the earliest fireable durable
//!    deadline (skipping `Prune` entries while prune slots are full); `next_mono_deadline_ms`
//!    returns the earliest pending local deadline.
//! 7. **Lease-scoped local timeouts.** Arming `Inactivity` or `Abort` replaces any prior deadline
//!    of that kind for the key; `release_lease` clears both.
//! 8. **Idempotent clear/cancel.** Clearing an absent deadline or cancelling an absent key is a
//!    no-op.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::partition::Lease;
use crate::protocol::StepIndex;

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;

/// Configuration bounds for [`SchedulerMachine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerConfig {
    pub max_in_flight_leases: usize,
    pub max_in_flight_prunes: usize,
    pub inactivity_timeout_ms: u64,
    pub abort_timeout_ms: u64,
}

impl SchedulerConfig {
    pub const fn bounded_default() -> Self {
        Self {
            max_in_flight_leases: 64,
            max_in_flight_prunes: 32,
            inactivity_timeout_ms: 60_000,
            abort_timeout_ms: 30_000,
        }
    }
}

/// Durable wall-clock deadlines owned by the partition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DurableDeadline {
    Timer { key: String, step: StepIndex },
    Retry { key: String },
    Prune { key: String },
}

impl DurableDeadline {
    pub fn is_prune(&self) -> bool {
        matches!(self, Self::Prune { .. })
    }

    pub fn key(&self) -> &str {
        match self {
            Self::Timer { key, .. } | Self::Retry { key } | Self::Prune { key } => key,
        }
    }
}

/// Local monotonic timeout events emitted by [`SchedulerMachine::poll_local`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum LocalEvent {
    InactivityExpired { key: String, lease: Lease },
    AbortExpired { key: String, lease: Lease },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum LocalKey {
    Regrant { key: String },
    Inactivity { key: String },
    Abort { key: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RunnableEntry {
    priority: i32,
    admitted_order: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RegrantEntry {
    priority: i32,
    admitted_order: u64,
    fire_at_mono_ms: u64,
}

/// Sans-IO partition scheduler.
#[derive(Debug, Clone)]
pub struct SchedulerMachine {
    config: SchedulerConfig,
    runnable_queue: BTreeSet<(Reverse<i32>, u64, String)>,
    runnable_by_key: BTreeMap<String, RunnableEntry>,
    in_flight_leases: BTreeSet<String>,
    in_flight_prunes: BTreeSet<String>,

    /// Non-prune durable deadlines (`Timer`, `Retry`) indexed by `(fire_at_wall_ms, deadline)`.
    work_deadlines: BTreeSet<(u64, DurableDeadline)>,
    /// Prune deadlines kept in a separate ordered index so `next_wall_deadline_ms` and
    /// `poll_durable` respect `max_in_flight_prunes` in O(1) without scanning past blocked prunes.
    prune_deadlines: BTreeSet<(u64, DurableDeadline)>,
    durable_by_kind: BTreeMap<DurableDeadline, u64>,

    local_index: BTreeSet<(u64, LocalKey)>,
    regrants: BTreeMap<String, RegrantEntry>,
    inactivity: BTreeMap<String, (Lease, u64)>,
    abort: BTreeMap<String, (Lease, u64)>,
}

impl SchedulerMachine {
    pub fn new(config: SchedulerConfig) -> Self {
        Self {
            config,
            runnable_queue: BTreeSet::new(),
            runnable_by_key: BTreeMap::new(),
            in_flight_leases: BTreeSet::new(),
            in_flight_prunes: BTreeSet::new(),
            work_deadlines: BTreeSet::new(),
            prune_deadlines: BTreeSet::new(),
            durable_by_kind: BTreeMap::new(),
            local_index: BTreeSet::new(),
            regrants: BTreeMap::new(),
            inactivity: BTreeMap::new(),
            abort: BTreeMap::new(),
        }
    }

    pub fn config(&self) -> SchedulerConfig {
        self.config
    }

    pub fn in_flight_leases(&self) -> &BTreeSet<String> {
        &self.in_flight_leases
    }

    pub fn in_flight_prunes(&self) -> &BTreeSet<String> {
        &self.in_flight_prunes
    }

    pub fn runnable_len(&self) -> usize {
        self.runnable_by_key.len()
    }

    /// Mark `key` as runnable with `(priority, admitted_order)`. Ignored if the key already holds
    /// an in-flight lease or is waiting out a regrant backoff.
    pub fn enqueue_runnable(&mut self, key: String, priority: i32, admitted_order: u64) {
        if self.in_flight_leases.contains(&key) || self.regrants.contains_key(&key) {
            return;
        }
        if let Some(prev) = self.runnable_by_key.insert(
            key.clone(),
            RunnableEntry {
                priority,
                admitted_order,
            },
        ) {
            self.runnable_queue
                .remove(&(Reverse(prev.priority), prev.admitted_order, key.clone()));
        }
        self.runnable_queue
            .insert((Reverse(priority), admitted_order, key));
    }

    /// Remove `key` from the runnable queue and clear any pending regrant backoff for it.
    pub fn cancel_runnable(&mut self, key: &str) {
        if let Some(prev) = self.runnable_by_key.remove(key) {
            self.runnable_queue.remove(&(
                Reverse(prev.priority),
                prev.admitted_order,
                key.to_owned(),
            ));
        }
        if let Some(prev) = self.regrants.remove(key) {
            self.local_index.remove(&(
                prev.fire_at_mono_ms,
                LocalKey::Regrant {
                    key: key.to_owned(),
                },
            ));
        }
    }

    /// Pop runnable keys in `(priority desc, admitted_order asc)` order up to
    /// `config.max_in_flight_leases`.
    pub fn drain_grants(&mut self) -> Vec<String> {
        let mut granted = Vec::new();
        while self.in_flight_leases.len() < self.config.max_in_flight_leases {
            let Some((_, _, key)) = self.runnable_queue.pop_first() else {
                break;
            };
            self.runnable_by_key.remove(&key);
            self.in_flight_leases.insert(key.clone());
            granted.push(key);
        }
        granted
    }

    /// Release `key`'s concurrency slot and clear its local lease timeouts.
    pub fn release_lease(&mut self, key: &str) {
        self.in_flight_leases.remove(key);
        self.clear_inactivity(key);
        self.clear_abort(key);
    }

    /// Hold `key` out of the runnable queue until `fire_at_mono_ms`, then re-enqueue it with
    /// `(priority, admitted_order)`.
    pub fn schedule_regrant(
        &mut self,
        key: String,
        priority: i32,
        admitted_order: u64,
        fire_at_mono_ms: u64,
    ) {
        self.cancel_runnable(&key);
        self.regrants.insert(
            key.clone(),
            RegrantEntry {
                priority,
                admitted_order,
                fire_at_mono_ms,
            },
        );
        self.local_index
            .insert((fire_at_mono_ms, LocalKey::Regrant { key }));
    }

    /// Arm (or replace) the inactivity timeout for a parked lease at `mono_ms + inactivity_timeout_ms`.
    pub fn arm_inactivity(&mut self, key: String, lease: Lease, mono_ms: u64) {
        self.clear_inactivity(&key);
        let due = mono_ms.saturating_add(self.config.inactivity_timeout_ms);
        self.inactivity.insert(key.clone(), (lease, due));
        self.local_index.insert((due, LocalKey::Inactivity { key }));
    }

    pub fn clear_inactivity(&mut self, key: &str) {
        if let Some((_, due)) = self.inactivity.remove(key) {
            self.local_index.remove(&(
                due,
                LocalKey::Inactivity {
                    key: key.to_owned(),
                },
            ));
        }
    }

    /// Arm (or replace) the abort timeout for a draining/running lease at `mono_ms + abort_timeout_ms`.
    pub fn arm_abort(&mut self, key: String, lease: Lease, mono_ms: u64) {
        self.clear_abort(&key);
        let due = mono_ms.saturating_add(self.config.abort_timeout_ms);
        self.abort.insert(key.clone(), (lease, due));
        self.local_index.insert((due, LocalKey::Abort { key }));
    }

    pub fn clear_abort(&mut self, key: &str) {
        if let Some((_, due)) = self.abort.remove(key) {
            self.local_index.remove(&(
                due,
                LocalKey::Abort {
                    key: key.to_owned(),
                },
            ));
        }
    }

    /// Register or update a durable wall-clock deadline.
    pub fn set_durable_deadline(&mut self, deadline: DurableDeadline, fire_at_wall_ms: u64) {
        self.clear_durable_deadline(&deadline);
        self.durable_by_kind
            .insert(deadline.clone(), fire_at_wall_ms);
        if deadline.is_prune() {
            self.prune_deadlines.insert((fire_at_wall_ms, deadline));
        } else {
            self.work_deadlines.insert((fire_at_wall_ms, deadline));
        }
    }

    pub fn clear_durable_deadline(&mut self, deadline: &DurableDeadline) {
        if let Some(prev) = self.durable_by_kind.remove(deadline) {
            if deadline.is_prune() {
                self.prune_deadlines.remove(&(prev, deadline.clone()));
            } else {
                self.work_deadlines.remove(&(prev, deadline.clone()));
            }
        }
    }

    /// Drain all due `Timer` and `Retry` deadlines, plus due `Prune` deadlines up to the
    /// remaining `max_in_flight_prunes` capacity.
    pub fn poll_durable(&mut self, wall_ms: u64) -> Vec<DurableDeadline> {
        let mut fired = Vec::new();
        while let Some((due, _)) = self.work_deadlines.first() {
            if *due > wall_ms {
                break;
            }
            let (_, deadline) = self.work_deadlines.pop_first().unwrap();
            self.durable_by_kind.remove(&deadline);
            fired.push(deadline);
        }
        while self.in_flight_prunes.len() < self.config.max_in_flight_prunes {
            let Some((due, _)) = self.prune_deadlines.first() else {
                break;
            };
            if *due > wall_ms {
                break;
            }
            let (_, deadline) = self.prune_deadlines.pop_first().unwrap();
            self.durable_by_kind.remove(&deadline);
            self.in_flight_prunes.insert(deadline.key().to_owned());
            fired.push(deadline);
        }
        fired
    }

    /// Mark an in-flight prune as finished, freeing its slot.
    pub fn finish_prune(&mut self, key: &str) {
        self.in_flight_prunes.remove(key);
    }

    /// Drain due monotonic local deadlines: regrants re-enter the runnable queue automatically;
    /// expired inactivity and abort timeouts are returned to the driver.
    pub fn poll_local(&mut self, mono_ms: u64) -> Vec<LocalEvent> {
        let mut events = Vec::new();
        while let Some((due, _)) = self.local_index.first() {
            if *due > mono_ms {
                break;
            }
            let (_, local_key) = self.local_index.pop_first().unwrap();
            match local_key {
                LocalKey::Regrant { key } => {
                    if let Some(entry) = self.regrants.remove(&key) {
                        self.enqueue_runnable(key, entry.priority, entry.admitted_order);
                    }
                }
                LocalKey::Inactivity { key } => {
                    if let Some((lease, _)) = self.inactivity.remove(&key) {
                        events.push(LocalEvent::InactivityExpired { key, lease });
                    }
                }
                LocalKey::Abort { key } => {
                    if let Some((lease, _)) = self.abort.remove(&key) {
                        events.push(LocalEvent::AbortExpired { key, lease });
                    }
                }
            }
        }
        events
    }

    /// Earliest wall-clock ms at which `poll_durable` can fire something.
    pub fn next_wall_deadline_ms(&self) -> Option<u64> {
        let work = self.work_deadlines.first().map(|(due, _)| *due);
        let prune = if self.in_flight_prunes.len() < self.config.max_in_flight_prunes {
            self.prune_deadlines.first().map(|(due, _)| *due)
        } else {
            None
        };
        match (work, prune) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Earliest monotonic ms at which `poll_local` can fire something.
    pub fn next_mono_deadline_ms(&self) -> Option<u64> {
        self.local_index.first().map(|(due, _)| *due)
    }
}
