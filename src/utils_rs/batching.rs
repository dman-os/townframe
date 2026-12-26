//! Synchronous keyed batch accumulation with caller-supplied time.
//!
//! [`KeyedBatcher`] accumulates values per key and lets the surrounding actor
//! decide when to flush. It owns no tasks, no clocks, and no delivery: the
//! caller passes `now` and performs the send. Two policies are provided:
//!
//! - [`DebouncePolicy`]: trailing-edge delivery — a quiet window after the last
//!   push, capped by a hard maximum latency so continuous traffic cannot
//!   starve delivery.
//! - [`BatchPolicy`]: first-item deadline with size thresholds — the batch is
//!   due `max_latency` after the first push, or immediately once it reaches
//!   `max_items`/`max_bytes`.
//!
//! Both share the same accumulation machinery; only the flush decision
//! differs. The primitive knows nothing about Keyhive, BigSync, RPC, Tokio, or
//! the concrete batch representation.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::time::Duration;
use std::time::Instant;

/// Decides when a keyed batch is due.
pub trait FlushPolicy {
    /// Effective deadline for a batch whose first push was `first_push` and
    /// whose most recent push was `last_push`.
    fn deadline(&self, first_push: Instant, last_push: Instant) -> Instant;

    /// Whether a push should make the batch due immediately (size thresholds).
    ///
    /// `pushes` is the number of pushes accumulated for the key; `bytes` is
    /// the accumulated value's size as reported by the batcher's `size_of`
    /// closure. The default is `false` (deadline-driven only).
    fn flush_immediately(&self, _pushes: usize, _bytes: usize) -> bool {
        false
    }
}

/// Trailing-edge debounce: deliver `quiet_window` after the last push, but no
/// later than `max_latency` after the first push.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DebouncePolicy {
    pub quiet_window: Duration,
    pub max_latency: Duration,
}

impl FlushPolicy for DebouncePolicy {
    fn deadline(&self, first_push: Instant, last_push: Instant) -> Instant {
        (last_push + self.quiet_window).min(first_push + self.max_latency)
    }
}

/// First-item deadline with size thresholds: due `max_latency` after the first
/// push, or immediately once `max_items` pushes or `max_bytes` accumulate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchPolicy {
    pub max_latency: Duration,
    pub max_items: usize,
    pub max_bytes: usize,
}

impl FlushPolicy for BatchPolicy {
    fn deadline(&self, first_push: Instant, _last_push: Instant) -> Instant {
        first_push + self.max_latency
    }

    fn flush_immediately(&self, pushes: usize, bytes: usize) -> bool {
        pushes >= self.max_items || bytes >= self.max_bytes
    }
}

struct PendingEntry<V> {
    value: V,
    first_push: Instant,
    deadline: Instant,
    pushes: usize,
    bytes: usize,
}

pub type SizeFn<V> = Box<dyn Fn(&V) -> usize + Send + Sync>;
pub type ReduceFn<V> = Box<dyn Fn(&mut V, V) + Send + Sync>;

/// A synchronous keyed batch state machine.
///
/// Values accumulate per key; the policy decides when each key's batch is due.
/// The owner drives time (`push_with`/`take_due` take `now`) and performs
/// delivery, so the batcher can live inside an actor without owning tasks.
///
/// Deadlines are indexed by `(deadline, key)` in a [`BTreeSet`], so
/// `next_deadline` is O(1) via `first()` and `take_due` returns batches in
/// deterministic order — equal deadlines are ordered by key.
pub struct KeyedBatcher<K, V, P> {
    policy: P,
    size_of: SizeFn<V>,
    reduce: ReduceFn<V>,
    pending: BTreeMap<K, PendingEntry<V>>,
    deadlines: BTreeSet<(Instant, K)>,
}

impl<K, V, P> KeyedBatcher<K, V, P>
where
    K: Ord + Clone,
    P: FlushPolicy,
{
    /// Create a batcher with the given policy.
    ///
    /// `size_of` reports the accumulated value's byte size; it is consulted
    /// after every merge and feeds `FlushPolicy::flush_immediately` (only
    /// [`BatchPolicy`] uses it today).
    ///
    /// `reduce` combines newly pushed values into an existing pending value.
    pub fn new(
        policy: P,
        size_of: impl Fn(&V) -> usize + Send + Sync + 'static,
        reduce: impl Fn(&mut V, V) + Send + Sync + 'static,
    ) -> Self {
        Self {
            policy,
            size_of: Box::new(size_of),
            reduce: Box::new(reduce),
            pending: BTreeMap::new(),
            deadlines: BTreeSet::new(),
        }
    }

    /// Push `value` for `key`, merging into any pending batch using the
    /// configured reducer.
    ///
    /// For a new key the value is inserted as-is; for an existing key `reduce`
    /// combines it with the accumulated value. The batch's deadline is
    /// recomputed from the policy; a policy that reports an immediate flush
    /// (size thresholds) makes the batch due at `now`.
    pub fn push(&mut self, now: Instant, key: K, value: V) {
        match self.pending.get_mut(&key) {
            Some(entry) => {
                (self.reduce)(&mut entry.value, value);
                entry.pushes += 1;
                entry.bytes = (self.size_of)(&entry.value);
                self.deadlines.remove(&(entry.deadline, key.clone()));
                entry.deadline = self.policy.deadline(entry.first_push, now);
                if self.policy.flush_immediately(entry.pushes, entry.bytes) {
                    entry.deadline = now;
                }
                self.deadlines.insert((entry.deadline, key));
            }
            None => {
                let bytes = (self.size_of)(&value);
                let mut deadline = self.policy.deadline(now, now);
                if self.policy.flush_immediately(1, bytes) {
                    deadline = now;
                }
                self.pending.insert(
                    key.clone(),
                    PendingEntry {
                        value,
                        first_push: now,
                        deadline,
                        pushes: 1,
                        bytes,
                    },
                );
                self.deadlines.insert((deadline, key));
            }
        }
    }

    /// The earliest deadline across all pending batches, or `None` when empty.
    pub fn next_deadline(&self) -> Option<Instant> {
        self.deadlines.first().map(|(deadline, _)| *deadline)
    }

    /// Take and return every batch whose deadline is at or before `now`, in
    /// deterministic order (equal deadlines ordered by key).
    pub fn take_due(&mut self, now: Instant) -> Vec<(K, V)> {
        let mut due = Vec::new();
        loop {
            let Some((deadline, key)) = self.deadlines.first().cloned() else {
                break;
            };
            if deadline > now {
                break;
            }
            self.deadlines.remove(&(deadline, key.clone()));
            let entry = self
                .pending
                .remove(&key)
                .expect("deadline index and pending map must agree");
            due.push((key, entry.value));
        }
        due
    }

    /// Drop the pending batch for `key`, returning its accumulated value.
    ///
    /// Used on disconnect/unsubscribe: only that key's item is removed.
    pub fn remove(&mut self, key: &K) -> Option<V> {
        let entry = self.pending.remove(key)?;
        self.deadlines.remove(&(entry.deadline, key.clone()));
        Some(entry.value)
    }

    /// Take every pending batch regardless of deadline — the owner's explicit
    /// shutdown choice (drain) as opposed to dropping the batcher (discard).
    pub fn drain(&mut self) -> Vec<(K, V)> {
        let mut out = Vec::with_capacity(self.pending.len());
        for (key, entry) in std::mem::take(&mut self.pending) {
            out.push((key, entry.value));
        }
        self.deadlines.clear();
        out
    }

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn len(&self) -> usize {
        self.pending.len()
    }
}

#[cfg(test)]
#[path = "batching_tests.rs"]
mod tests;
