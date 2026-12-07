//! Naive reference oracle for [`SchedulerMachine`]: flat maps and linear scans, no secondary
//! `BTreeSet` indexes.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::partition::Lease;

use super::DurableDeadline;
use super::LocalEvent;
use super::SchedulerConfig;

#[derive(Debug, Clone)]
pub(super) struct Oracle {
    config: SchedulerConfig,
    runnable: BTreeMap<String, (i32, u64)>,
    in_flight_leases: BTreeSet<String>,
    in_flight_prunes: BTreeSet<String>,
    durable: BTreeMap<DurableDeadline, u64>,
    regrants: BTreeMap<String, (i32, u64, u64)>,
    inactivity: BTreeMap<String, (Lease, u64)>,
    abort: BTreeMap<String, (Lease, u64)>,
}

impl Oracle {
    pub(super) fn new(config: SchedulerConfig) -> Self {
        Self {
            config,
            runnable: BTreeMap::new(),
            in_flight_leases: BTreeSet::new(),
            in_flight_prunes: BTreeSet::new(),
            durable: BTreeMap::new(),
            regrants: BTreeMap::new(),
            inactivity: BTreeMap::new(),
            abort: BTreeMap::new(),
        }
    }

    pub(super) fn enqueue_runnable(&mut self, key: String, priority: i32, admitted_order: u64) {
        if self.in_flight_leases.contains(&key) || self.regrants.contains_key(&key) {
            return;
        }
        self.runnable.insert(key, (priority, admitted_order));
    }

    pub(super) fn cancel_runnable(&mut self, key: &str) {
        self.runnable.remove(key);
        self.regrants.remove(key);
    }

    pub(super) fn drain_grants(&mut self) -> Vec<String> {
        let mut granted = Vec::new();
        while self.in_flight_leases.len() < self.config.max_in_flight_leases {
            let next = self
                .runnable
                .iter()
                .min_by(|(ka, (pa, oa)), (kb, (pb, ob))| {
                    pb.cmp(pa).then_with(|| oa.cmp(ob)).then_with(|| ka.cmp(kb))
                })
                .map(|(k, _)| k.clone());
            let Some(key) = next else { break };
            self.runnable.remove(&key);
            self.in_flight_leases.insert(key.clone());
            granted.push(key);
        }
        granted
    }

    pub(super) fn release_lease(&mut self, key: &str) {
        self.in_flight_leases.remove(key);
        self.inactivity.remove(key);
        self.abort.remove(key);
    }

    pub(super) fn schedule_regrant(
        &mut self,
        key: String,
        priority: i32,
        admitted_order: u64,
        fire_at_mono_ms: u64,
    ) {
        self.runnable.remove(&key);
        self.regrants
            .insert(key, (priority, admitted_order, fire_at_mono_ms));
    }

    pub(super) fn arm_inactivity(&mut self, key: String, lease: Lease, mono_ms: u64) {
        let due = mono_ms.saturating_add(self.config.inactivity_timeout_ms);
        self.inactivity.insert(key, (lease, due));
    }

    pub(super) fn clear_inactivity(&mut self, key: &str) {
        self.inactivity.remove(key);
    }

    pub(super) fn arm_abort(&mut self, key: String, lease: Lease, mono_ms: u64) {
        let due = mono_ms.saturating_add(self.config.abort_timeout_ms);
        self.abort.insert(key, (lease, due));
    }

    pub(super) fn clear_abort(&mut self, key: &str) {
        self.abort.remove(key);
    }

    pub(super) fn set_durable_deadline(&mut self, deadline: DurableDeadline, fire_at_wall_ms: u64) {
        self.durable.insert(deadline, fire_at_wall_ms);
    }

    pub(super) fn clear_durable_deadline(&mut self, deadline: &DurableDeadline) {
        self.durable.remove(deadline);
    }

    pub(super) fn poll_durable(&mut self, wall_ms: u64) -> Vec<DurableDeadline> {
        let mut work: Vec<(u64, DurableDeadline)> = self
            .durable
            .iter()
            .filter(|(d, t)| !d.is_prune() && **t <= wall_ms)
            .map(|(d, t)| (*t, d.clone()))
            .collect();
        work.sort();
        let mut fired = Vec::new();
        for (_, d) in work {
            self.durable.remove(&d);
            fired.push(d);
        }
        let mut prunes: Vec<(u64, DurableDeadline)> = self
            .durable
            .iter()
            .filter(|(d, t)| d.is_prune() && **t <= wall_ms)
            .map(|(d, t)| (*t, d.clone()))
            .collect();
        prunes.sort();
        for (_, d) in prunes {
            if self.in_flight_prunes.len() >= self.config.max_in_flight_prunes {
                break;
            }
            self.durable.remove(&d);
            self.in_flight_prunes.insert(d.key().to_owned());
            fired.push(d);
        }
        fired
    }

    pub(super) fn finish_prune(&mut self, key: &str) {
        self.in_flight_prunes.remove(key);
    }

    pub(super) fn poll_local(&mut self, mono_ms: u64) -> Vec<LocalEvent> {
        let mut due_regrants: Vec<(u64, String)> = self
            .regrants
            .iter()
            .filter(|(_, (_, _, t))| *t <= mono_ms)
            .map(|(k, (_, _, t))| (*t, k.clone()))
            .collect();
        due_regrants.sort();
        for (_, k) in due_regrants {
            if let Some((p, o, _)) = self.regrants.remove(&k) {
                self.enqueue_runnable(k, p, o);
            }
        }
        let mut raw_events: Vec<(u64, u8, String, LocalEvent)> = Vec::new();
        for (k, (lease, t)) in &self.inactivity {
            if *t <= mono_ms {
                raw_events.push((
                    *t,
                    1,
                    k.clone(),
                    LocalEvent::InactivityExpired {
                        key: k.clone(),
                        lease: *lease,
                    },
                ));
            }
        }
        for (k, (lease, t)) in &self.abort {
            if *t <= mono_ms {
                raw_events.push((
                    *t,
                    2,
                    k.clone(),
                    LocalEvent::AbortExpired {
                        key: k.clone(),
                        lease: *lease,
                    },
                ));
            }
        }
        raw_events.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        let mut events = Vec::new();
        for (_, kind, k, ev) in raw_events {
            if kind == 1 {
                self.inactivity.remove(&k);
            } else {
                self.abort.remove(&k);
            }
            events.push(ev);
        }
        events
    }

    pub(super) fn next_wall_deadline_ms(&self) -> Option<u64> {
        let prune_open = self.in_flight_prunes.len() < self.config.max_in_flight_prunes;
        self.durable
            .iter()
            .filter(|(d, _)| !d.is_prune() || prune_open)
            .map(|(_, t)| *t)
            .min()
    }

    pub(super) fn next_mono_deadline_ms(&self) -> Option<u64> {
        self.regrants
            .values()
            .map(|(_, _, t)| *t)
            .chain(self.inactivity.values().map(|(_, t)| *t))
            .chain(self.abort.values().map(|(_, t)| *t))
            .min()
    }

    pub(super) fn in_flight_leases(&self) -> &BTreeSet<String> {
        &self.in_flight_leases
    }

    pub(super) fn in_flight_prunes(&self) -> &BTreeSet<String> {
        &self.in_flight_prunes
    }

    pub(super) fn runnable_len(&self) -> usize {
        self.runnable.len()
    }
}
