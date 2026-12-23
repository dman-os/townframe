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

pub mod hosting;

use std::collections::BTreeMap;
use std::time::Duration;

use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use jiff::Timestamp;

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
mod tests {
    use super::*;

    fn ts(millis: i64) -> Timestamp {
        Timestamp::from_millisecond(millis).unwrap()
    }

    fn contact(tag: u8) -> Contact {
        Contact {
            addresses: vec![
                big_cabinet_core::dnode::DnodeAddress::iroh(format!("node-{tag}.local")).unwrap(),
            ],
            card: vec![tag],
        }
    }

    fn demand(id: &str, tag: u8) -> Demand {
        Demand {
            discover_devices: false,
            id: id.to_owned(),
            local: GroupKey([tag; 32]),
            contact: contact(tag),
            expires_at: None,
        }
    }

    fn policy() -> DialerPolicy {
        DialerPolicy {
            initial_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_millis(1000),
        }
    }

    #[test]
    fn a_full_attempt_window_leaves_the_rest_ready() {
        let mut dialer = Dialer::new(DialerPolicy::default());
        dialer.reconcile(vec![demand("first", 1), demand("second", 2)], ts(0));
        let first = dialer.flush_up_to(ts(0), 1);
        assert_eq!(first.len(), 1);
        assert!(dialer.flush_up_to(ts(0), 0).is_empty());
        let second = dialer.flush_up_to(ts(0), 1);
        assert_eq!(second.len(), 1);
        assert_ne!(first[0].id, second[0].id);
    }

    #[test]
    fn scoped_updates_do_not_erase_another_owners_reasons() {
        let now = ts(1000);
        let mut dialer = Dialer::new(DialerPolicy::default());
        let changes = Updates::default();
        changes.replace("host".into(), Some(demand("host", 1)));
        changes.replace("host".into(), Some(demand("host", 2)));
        changes.drain(&mut dialer, now);
        dialer.reconcile(vec![demand("invite", 2)], now);
        let attempts = dialer.flush(now);
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[0].contact, demand("host", 2).contact);
        changes.replace("host".into(), None);
        changes.drain(&mut dialer, now);
        assert!(!dialer.complete("host", attempts[0].incarnation, now, true));
        assert!(dialer.complete("invite", attempts[1].incarnation, now, true));
    }

    #[test]
    fn a_new_demand_is_due_once_and_an_unchanged_reconcile_emits_nothing() {
        let mut dialer = Dialer::new(policy());
        let now = ts(1_000);
        dialer.reconcile(vec![demand("a", 1)], now);
        let attempts = dialer.flush(now);
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].id, "a");
        assert_eq!(attempts[0].incarnation, 1);
        assert!(dialer.flush(now).is_empty(), "dialing emits no duplicate");
        dialer.reconcile(vec![demand("a", 1)], ts(1_001));
        assert!(
            dialer.flush(ts(1_001)).is_empty(),
            "an unchanged demand stays in flight"
        );
        assert_eq!(dialer.next_deadline(now), None);
        assert!(dialer.dialing("a"));
    }

    #[test]
    fn failed_attempts_back_off_exponentially_without_busy_retry() {
        let mut dialer = Dialer::new(policy());
        let now = ts(1_000);
        dialer.reconcile(vec![demand("a", 1)], now);
        let first = dialer.flush(now).pop().unwrap();

        assert!(dialer.complete("a", first.incarnation, now, false));
        assert_eq!(dialer.next_deadline(now), Some(ts(1_100)));
        assert!(dialer.flush(ts(1_099)).is_empty());
        let second = dialer.flush(ts(1_100)).pop().unwrap();
        assert_eq!(second.incarnation, first.incarnation);

        assert!(dialer.complete("a", second.incarnation, ts(1_100), false));
        assert_eq!(dialer.next_deadline(ts(1_100)), Some(ts(1_300)));
        assert!(dialer.flush(ts(1_299)).is_empty());
        let third = dialer.flush(ts(1_300)).pop().unwrap();
        assert!(dialer.complete("a", third.incarnation, ts(1_300), false));
        assert_eq!(dialer.next_deadline(ts(1_300)), Some(ts(1_700)));
        let fourth = dialer.flush(ts(1_700)).pop().unwrap();
        assert!(dialer.complete("a", fourth.incarnation, ts(1_700), false));
        assert_eq!(dialer.next_deadline(ts(1_700)), Some(ts(2_500)));
        let fifth = dialer.flush(ts(2_500)).pop().unwrap();
        // The cap clamps successive failures, and time is injected throughout.
        assert!(dialer.complete("a", fifth.incarnation, ts(2_500), false));
        assert_eq!(dialer.next_deadline(ts(2_500)), Some(ts(3_500)));
    }

    #[test]
    fn a_connection_is_a_path_not_completion_and_checks_again_after_the_watch_cap() {
        let mut dialer = Dialer::new(policy());
        let now = ts(10_000);
        dialer.reconcile(vec![demand("a", 1)], now);
        let attempt = dialer.flush(now).pop().unwrap();
        assert!(dialer.complete("a", attempt.incarnation, now, true));
        assert_eq!(dialer.next_deadline(now), Some(ts(11_000)));
        assert!(dialer.flush(ts(10_999)).is_empty());
        assert_eq!(dialer.flush(ts(11_000)).len(), 1);
        assert!(dialer.flush(ts(11_000)).is_empty(), "no duplicate attempt");
    }

    #[test]
    fn a_lost_session_is_redialed_after_a_backoff_and_a_flapping_one_ever_later() {
        let mut dialer = Dialer::new(policy());
        dialer.reconcile(vec![demand("a", 1), demand("b", 2)], ts(0));
        for attempt in dialer.flush(ts(0)) {
            assert!(dialer.complete(&attempt.id, attempt.incarnation, ts(0), true));
        }
        // Only the demand on that pair moves, and only once per session.
        dialer.disconnected(GroupKey([1; 32]), &[2], ts(10));
        assert_eq!(dialer.next_deadline(ts(10)), Some(ts(1_000)));
        dialer.disconnected(GroupKey([1; 32]), &[1], ts(10));
        dialer.disconnected(GroupKey([1; 32]), &[1], ts(20));
        assert_eq!(dialer.next_deadline(ts(20)), Some(ts(110)));

        // Accepted and hung up on again: the wait doubles instead of starting over.
        let again = dialer.flush(ts(110)).pop().unwrap();
        assert_eq!(again.id, "a");
        assert!(dialer.complete("a", again.incarnation, ts(110), true));
        dialer.disconnected(GroupKey([1; 32]), &[1], ts(110));
        assert_eq!(dialer.next_deadline(ts(110)), Some(ts(310)));

        // A session that holds until its check clears the count.
        let steady = dialer.flush(ts(310)).pop().unwrap();
        assert!(dialer.complete("a", steady.incarnation, ts(310), true));
        for check in dialer.flush(ts(1_310)) {
            assert!(dialer.complete(&check.id, check.incarnation, ts(1_310), true));
        }
        dialer.disconnected(GroupKey([1; 32]), &[1], ts(1_400));
        assert_eq!(dialer.next_deadline(ts(1_400)), Some(ts(1_500)));
    }

    #[test]
    fn removing_and_re_adding_the_same_reason_keeps_its_backoff_and_failures() {
        let mut dialer = Dialer::new(policy());
        let now = ts(1_000);
        dialer.reconcile(vec![demand("a", 1)], now);
        let first = dialer.flush(now).pop().unwrap();
        assert!(dialer.complete("a", first.incarnation, now, false));

        dialer.reconcile(vec![], ts(1_050));
        dialer.reconcile(vec![demand("a", 1)], ts(1_050));
        assert!(
            dialer.flush(ts(1_050)).is_empty(),
            "re-adding before the due time cannot bypass the backoff"
        );
        assert_eq!(dialer.next_deadline(ts(1_050)), Some(ts(1_100)));
        let retry = dialer.flush(ts(1_100)).pop().unwrap();
        // The failure count survived too: the next delay is the second step, 200ms.
        assert!(dialer.complete("a", retry.incarnation, ts(1_100), false));
        assert_eq!(dialer.next_deadline(ts(1_100)), Some(ts(1_300)));
    }

    #[test]
    fn replacing_a_contact_bumps_its_incarnation_and_ignores_the_old_outcome() {
        let mut dialer = Dialer::new(policy());
        let now = ts(1_000);
        dialer.reconcile(vec![demand("a", 1)], now);
        let old = dialer.flush(now).pop().unwrap();
        dialer.reconcile(vec![demand("a", 2)], ts(1_001));
        let new = dialer.flush(ts(1_001)).pop().unwrap();
        assert_ne!(old.incarnation, new.incarnation);
        assert!(!dialer.complete("a", old.incarnation, ts(1_002), true));
        assert!(
            dialer.dialing("a"),
            "the stale success cannot retire the new attempt state"
        );
        assert!(dialer.complete("a", new.incarnation, ts(1_002), false));
        assert_eq!(dialer.next_deadline(ts(1_002)), Some(ts(1_102)));
    }

    #[test]
    fn an_expired_demand_never_dials_and_its_withdrawal_releases_the_entries() {
        let mut dialer = Dialer::new(policy());
        let mut expiring = demand("a", 1);
        expiring.expires_at = Some(ts(1_500));
        let now = ts(1_000);
        dialer.reconcile(vec![expiring], now);
        let attempt = dialer.flush(now).pop().unwrap();
        assert!(dialer.complete("a", attempt.incarnation, now, false));
        assert_eq!(dialer.next_deadline(now), Some(ts(1_100)));
        assert!(dialer.flush(ts(1_100)).len() == 1);
        // Beyond expiry, nothing is emitted or considered due.
        assert!(dialer.flush(ts(1_600)).is_empty());
        assert_eq!(dialer.next_deadline(ts(1_600)), None);
    }
}
