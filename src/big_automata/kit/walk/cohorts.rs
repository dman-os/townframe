//! Which keys sit where: the index a consumer with many keys keeps beside its [`Walk`](super::Walk)s.
//!
//! No storage and no I/O. The consumer's rows are the truth and this is rebuilt from them at
//! boot ([`Cohorts::track`] each key at its stored position). Keys at the same position share
//! one walk: the page is read once and a job per key is derived from it. A newly declared key
//! starts at 0 and walks alone, and **joins the live walk when its position equals the walk's
//! issue position** ([`Walk::issued`](super::Walk::issued)), so at steady state there is one
//! cohort however many keys exist.
//!
//! A key joins at the walk's *issue* position, never its durable one: the pages between the two
//! are already read without it, and joining there would skip them.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use super::Pos;

pub struct Cohorts<K: Ord + Clone> {
    at: BTreeMap<K, Pos>,
    /// The same keys by position: every key is in exactly one of these.
    by_pos: BTreeMap<Pos, BTreeSet<K>>,
}

impl<K: Ord + Clone> Default for Cohorts<K> {
    fn default() -> Self {
        Self {
            at: BTreeMap::new(),
            by_pos: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone> Cohorts<K> {
    /// Declare a key (at 0) or resume it (at the position its row holds). A key already tracked
    /// moves: the consumer's row said so.
    pub fn track(&mut self, key: K, at: Pos) {
        self.untrack(&key);
        self.by_pos.entry(at).or_default().insert(key.clone());
        self.at.insert(key, at);
    }

    pub fn untrack(&mut self, key: &K) {
        let Some(at) = self.at.remove(key) else {
            return;
        };
        let group = self.by_pos.get_mut(&at).expect("a tracked key has a group");
        group.remove(key);
        if group.is_empty() {
            self.by_pos.remove(&at);
        }
    }

    /// The key's position moved to `through`: call it after the consumer's transaction that
    /// stored it committed. Positions only move forward.
    pub fn settled(&mut self, key: &K, through: Pos) {
        let at = *self.at.get(key).expect("a settled key is tracked");
        assert!(through >= at, "a key's position moved backwards");
        self.track(key.clone(), through);
    }

    pub fn position(&self, key: &K) -> Option<Pos> {
        self.at.get(key).copied()
    }

    /// The key has reached `head`.
    pub fn caught_up(&self, key: &K, head: Pos) -> bool {
        self.at.get(key).is_some_and(|at| *at >= head)
    }

    /// Keys that share a position, which share one walk, in position order.
    pub fn groups(&self) -> impl Iterator<Item = (Pos, &BTreeSet<K>)> {
        self.by_pos.iter().map(|(at, keys)| (*at, keys))
    }

    /// Keys that may join the walk whose next page begins after `issued`: those whose position
    /// is exactly `issued`, so every page the walk issues later includes them.
    pub fn joinable(&self, issued: Pos) -> impl Iterator<Item = &K> {
        self.by_pos.get(&issued).into_iter().flatten()
    }
}
