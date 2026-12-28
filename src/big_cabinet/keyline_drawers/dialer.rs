//! The minimal local Dialer (ADR 083): one sans-IO machine that turns durable communication
//! demands into dial attempts with injected time and a small replaceable policy.
//!
//! Owners supply stable demand IDs and durable contacts (an introduction, current offer or
//! configured relationship) and withdraw them when evidence satisfies the goal or the attempt
//! ends. The Dialer does not know what admission, binding or receipt means, and it never holds a
//! socket: the node driver applies [`DialAttempt`]s through the existing network adapter and
//! reports whether the dial connected. A successful connection is not completion; the demand
//! stays until its owner withdraws it, and a later bounded check is due after the policy's watch
//! interval. A failed attempt backs off exponentially, and so does a session that ends before that
//! check, so the peer is dialed again soon after it leaves without a flapping one being hammered.
//! Removing and re-adding the same reason cannot defeat a backoff already in force.

use std::collections::BTreeMap;
use std::time::Duration;

use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use jiff::Timestamp;

pub mod hosting;

/// A contact a demand may dial: candidate addresses and the expected serving identity's card.
/// An address is not an identity and an introduction is not a grant; the caller validates and
/// stores both before the demand exists.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Contact {
    pub addresses: Vec<DnodeAddress>,
    pub card: Vec<u8>,
}

/// One reason to open a path, owned by the service that committed the underlying work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Demand {
    /// Stable owner-generated reason ID. A durable fact maps to the same ID across restarts.
    pub id: String,
    /// The local individual that acts on this demand.
    pub local: GroupKey,
    pub contact: Contact,
    pub discover_devices: bool,
    /// Optional end of the durable fact. An expired demand is never dialed.
    pub expires_at: Option<Timestamp>,
}

/// The policy the Dialer applies. Peers owns physical dial attempts and failure backoff in the
/// full design (ADR 083 §2); until Peers accepts demand input, this machine owns the bounded
/// retry schedule for the demands the invite layer registers.
#[derive(Clone, Copy, Debug)]
pub(super) struct DialerPolicy {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for DialerPolicy {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(60),
        }
    }
}

/// One dial the driver should apply now. Its incarnation fences late outcomes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DialAttempt {
    pub id: String,
    pub incarnation: u64,
    pub local: GroupKey,
    pub contact: Contact,
    pub discover_devices: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum State {
    Ready,
    Dialing,
    /// Backing off after a failed attempt or a session that ended early.
    Waiting {
        until: Timestamp,
    },
    /// Connected; checked again at `until` unless the session is reported ended first.
    Connected {
        until: Timestamp,
    },
}

struct Entry {
    demand: Demand,
    incarnation: u64,
    state: State,
    failures: u32,
}

impl Entry {
    /// Counts one more failure and waits twice as long as after the last one, up to the cap.
    fn back_off(&mut self, policy: DialerPolicy, now: Timestamp) {
        self.failures = self.failures.saturating_add(1);
        let delay = policy
            .initial_backoff
            .saturating_mul(2u32.saturating_pow(self.failures - 1))
            .min(policy.max_backoff);
        self.state = State::Waiting {
            until: after(now, delay),
        };
    }
}

struct Forgotten {
    failures: u32,
    until: Timestamp,
}

/// Single-consumer mailbox. A reason has one owner, and intermediate replacements
/// can be coalesced even while the follower is blocked on a listing read.
#[derive(Default)]
pub(super) struct Updates {
    pending: std::sync::Mutex<BTreeMap<String, Option<Demand>>>,
    pub wake: tokio::sync::Notify,
}

impl Updates {
    pub fn replace(&self, reason: String, demand: Option<Demand>) {
        assert!(demand.as_ref().is_none_or(|d| d.id == reason));
        self.pending.lock().unwrap().insert(reason, demand);
        self.wake.notify_one();
    }

    pub fn drain(&self, dialer: &mut Dialer, now: Timestamp) {
        let pending = std::mem::take(&mut *self.pending.lock().unwrap());
        for (id, demand) in pending {
            if let Some(demand) = demand {
                dialer.upsert(id, demand, now);
            } else {
                dialer.remove(id, now);
            }
        }
    }
}

/// The sans-IO Dialer: reconcile demand facts, flush due attempts, report their outcomes.
pub(super) struct Dialer {
    policy: DialerPolicy,
    entries: BTreeMap<String, Entry>,
    /// Failure counts and still-held backoff windows of withdrawn demands, so removing and
    /// re-adding the same reason cannot defeat backoff (ADR 083 §2).
    forgotten: BTreeMap<String, Forgotten>,
    snapshots: std::collections::BTreeSet<String>,
    next_incarnation: u64,
}

impl Dialer {
    pub(super) fn new(policy: DialerPolicy) -> Self {
        Self {
            policy,
            entries: BTreeMap::new(),
            forgotten: BTreeMap::new(),
            snapshots: Default::default(),
            next_incarnation: 0,
        }
    }

    /// Replace only the snapshot owner's reasons. Keyed publishers use Updates.
    pub(super) fn reconcile(&mut self, demands: Vec<Demand>, now: Timestamp) {
        let mut previous = std::mem::take(&mut self.snapshots);
        for demand in demands {
            let id = demand.id.clone();
            assert!(self.snapshots.insert(id.clone()));
            previous.remove(&id);
            self.upsert(id, demand, now);
        }
        for id in previous {
            self.remove(id, now);
        }
    }

    fn remove(&mut self, id: String, now: Timestamp) {
        let Some(entry) = self.entries.remove(&id) else {
            return;
        };
        if entry.failures > 0 {
            let until = match entry.state {
                State::Waiting { until } => until,
                State::Ready | State::Dialing | State::Connected { .. } => now,
            };
            self.forgotten.insert(
                id,
                Forgotten {
                    failures: entry.failures,
                    until,
                },
            );
        } else {
            self.forgotten.remove(&id);
        }
    }
    fn upsert(&mut self, id: String, demand: Demand, now: Timestamp) {
        if let Some(entry) = self.entries.get_mut(&id) {
            let replaced = entry.demand.local != demand.local
                || entry.demand.contact != demand.contact
                || entry.demand.discover_devices != demand.discover_devices;
            entry.demand = demand;
            if replaced {
                self.next_incarnation += 1;
                entry.incarnation = self.next_incarnation;
                entry.state = State::Ready;
                entry.failures = 0;
            }
            return;
        }
        self.next_incarnation += 1;
        let (failures, state) = match self.forgotten.remove(&id) {
            Some(forgotten) => {
                let state = if forgotten.until > now {
                    State::Waiting {
                        until: forgotten.until,
                    }
                } else {
                    State::Ready
                };
                (forgotten.failures, state)
            }
            None => (0, State::Ready),
        };
        self.entries.insert(
            id,
            Entry {
                demand,
                incarnation: self.next_incarnation,
                state,
                failures,
            },
        );
    }

    /// Emit the attempts due at `now` and move them to dialing. An unchanged plan emits nothing
    /// until a dial completes or its backoff is due.
    #[cfg(test)]
    fn flush(&mut self, now: Timestamp) -> Vec<DialAttempt> {
        self.flush_up_to(now, usize::MAX)
    }

    /// Leave excess reasons ready. The next completion releases a slot and
    /// wakes the driver, which then applies the latest contacts, not stale ones.
    pub(super) fn flush_up_to(&mut self, now: Timestamp, slots: usize) -> Vec<DialAttempt> {
        let mut attempts = Vec::new();
        for entry in self.entries.values_mut() {
            if attempts.len() == slots {
                break;
            }
            if entry
                .demand
                .expires_at
                .is_some_and(|expires_at| now >= expires_at)
            {
                continue;
            }
            let due = match entry.state {
                State::Ready => true,
                State::Waiting { until } => now >= until,
                State::Connected { until } => {
                    // It held for a whole watch interval, so what came before no longer counts.
                    if now >= until {
                        entry.failures = 0;
                    }
                    now >= until
                }
                State::Dialing => false,
            };
            if !due {
                continue;
            }
            entry.state = State::Dialing;
            attempts.push(DialAttempt {
                discover_devices: entry.demand.discover_devices,
                id: entry.demand.id.clone(),
                incarnation: entry.incarnation,
                local: entry.demand.local,
                contact: entry.demand.contact.clone(),
            });
        }
        attempts
    }

    /// Report the outcome of the attempt `(id, incarnation)`. Returns whether the outcome was
    /// current; a late outcome for a withdrawn or replaced demand is ignored.
    ///
    /// A connection is evidence of a path, not of the demand's goal. Keeping the demand active
    /// schedules one bounded later check after [`DialerPolicy::max_backoff`]; the owner withdraws
    /// the demand on binding, receipt, expiry or discard.
    pub(super) fn complete(
        &mut self,
        id: &str,
        incarnation: u64,
        now: Timestamp,
        connected: bool,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(id) else {
            return false;
        };
        if entry.incarnation != incarnation || !matches!(entry.state, State::Dialing) {
            return false;
        }
        if connected {
            // Failures stay counted until the session has held for a watch interval: a peer that
            // accepts and hangs up at once is no more worth dialing than one that refuses.
            entry.state = State::Connected {
                until: after(now, self.policy.max_backoff),
            };
        } else {
            entry.back_off(self.policy, now);
        }
        true
    }

    /// Report that the session of `local` with the peer `card` names has ended. Every connected
    /// demand it served is dialed again after a backoff instead of at its next check; one that is
    /// already dialing or backing off keeps its own schedule.
    pub(super) fn disconnected(&mut self, local: GroupKey, card: &[u8], now: Timestamp) {
        let policy = self.policy;
        for entry in self.entries.values_mut() {
            if entry.demand.local == local
                && entry.demand.contact.card == card
                && matches!(entry.state, State::Connected { .. })
            {
                entry.back_off(policy, now);
            }
        }
    }

    /// The earliest future time at which a waiting demand becomes due. `None` means only an
    /// outcome, a demand change or an owner wake can move the Dialer.
    pub(super) fn next_deadline(&self, now: Timestamp) -> Option<Timestamp> {
        self.entries
            .values()
            .filter(|entry| {
                !entry
                    .demand
                    .expires_at
                    .is_some_and(|expires_at| now >= expires_at)
            })
            .filter_map(|entry| match entry.state {
                State::Waiting { until } | State::Connected { until } => Some(until),
                State::Ready | State::Dialing => None,
            })
            .min()
    }

    /// Whether `id` is still held with a dial currently in flight (for driver assertions).
    #[cfg(test)]
    fn dialing(&self, id: &str) -> bool {
        self.entries
            .get(id)
            .is_some_and(|entry| matches!(entry.state, State::Dialing))
    }
}

fn after(now: Timestamp, delay: Duration) -> Timestamp {
    let millis = i64::try_from(delay.as_millis()).unwrap_or(i64::MAX);
    Timestamp::from_millisecond(now.as_millisecond().saturating_add(millis))
        .expect("a dialer deadline stays inside the timestamp range")
}

#[cfg(test)]
#[path = "dialer_tests.rs"]
mod tests;
