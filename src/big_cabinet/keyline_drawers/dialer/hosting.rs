//! Inbound policy for one hosted realm. Laws:
//! 1. Only live incoming sessions receive work, never dial or retry effects.
//! 2. A permit requires standing, capacity and at least one live reason. A
//!    reservation can bootstrap only from its named introducer.
//! 3. Release obsolete permits before acquisition. Session identity fences
//!    a delayed release and replaying a snapshot emits nothing.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
type Key = [u8; 32];
type Objects = BTreeSet<Key>;

/// Each reservation or active commitment is a separate reason. The caller
/// schedules commitment expiry; this policy has no polling deadline of its own.
pub struct Reason {
    pub introducer: Option<Key>,
    pub expires: i64,
    pub available: bool,
    pub objects: Objects,
}

pub struct Source<S> {
    pub peer: Key,
    pub session: S,
    pub incoming: bool,
    pub standing: Objects,
}

/// Replace the exact permit set on this incarnation only.
pub struct Change<S> {
    pub peer: Key,
    pub session: S,
    pub selected: Objects,
}

pub struct InboundPlan<S>(BTreeMap<Key, (S, Objects)>);

impl<S> Default for InboundPlan<S> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

impl<S: Clone + Eq> InboundPlan<S> {
    pub fn reconcile(
        &mut self,
        now: i64,
        reasons: &[Reason],
        sources: &[Source<S>],
    ) -> Vec<Change<S>> {
        let mut next = BTreeMap::new();
        for source in sources.iter().filter(|source| source.incoming) {
            let mut selected = Objects::new();
            for reason in reasons.iter().filter(|r| {
                r.available && r.expires > now && r.introducer.is_none_or(|key| key == source.peer)
            }) {
                selected.extend(reason.objects.intersection(&source.standing).copied());
            }
            if !selected.is_empty() {
                next.insert(source.peer, (source.session.clone(), selected));
            }
        }
        let mut changes = Vec::new();
        for (&peer, (session, previous)) in &self.0 {
            let keep = next
                .get(&peer)
                .filter(|(id, _)| id == session)
                .map(|(_, set)| set);
            if keep.is_none_or(|set| !previous.is_subset(set)) {
                changes.push(Change {
                    peer,
                    session: session.clone(),
                    selected: keep
                        .map(|set| previous.intersection(set).copied().collect())
                        .unwrap_or_default(),
                });
            }
        }
        for (&peer, (session, selected)) in &next {
            if self
                .0
                .get(&peer)
                .is_none_or(|(old, set)| old != session || !selected.is_subset(set))
            {
                changes.push(Change {
                    peer,
                    session: session.clone(),
                    selected: selected.clone(),
                });
            }
        }
        self.0 = next;
        changes
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn inbound_plan_matches_recomputation() {
        let mut plan = InboundPlan::<u32>::default();
        let mut applied = BTreeMap::new();
        let mut now = 0;
        let mut sources = Vec::new();
        let mut reasons = Vec::new();
        let mut seed = 27u32;
        // Small domains intentionally collide. Every prefix, not only the
        // quiet drain, must have exactly the model's observable permits.
        for step in 0..4000 {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            let peer = [((seed >> 12) % 3) as u8; 32];
            let doc = [((seed >> 18) % 4) as u8; 32];
            match seed >> 29 {
                0 | 1 => {
                    sources.retain(|s: &Source<u32>| s.peer != peer);
                    sources.push(Source {
                        peer,
                        session: step,
                        incoming: seed & 8 != 0,
                        standing: BTreeSet::from([doc, [1; 32]]),
                    });
                }
                2 => sources.retain(|s| s.peer != peer),
                3 => {
                    for source in &mut sources {
                        if source.peer == peer && !source.standing.remove(&doc) {
                            source.standing.insert(doc);
                        }
                    }
                }
                4 | 5 => {
                    if reasons.len() == 2 {
                        reasons.remove(0);
                    }
                    reasons.push(Reason {
                        introducer: (seed & 32 != 0).then_some(peer),
                        expires: now + 3,
                        available: true,
                        objects: BTreeSet::from([doc, [1; 32]]),
                    });
                }
                6 => {
                    for reason in &mut reasons {
                        reason.available = !reason.available;
                    }
                }
                _ => now += 1,
            }
            let mut expected = BTreeMap::new();
            for source in &sources {
                if !source.incoming {
                    continue;
                }
                for object in &source.standing {
                    if reasons.iter().any(|r| {
                        r.available
                            && now < r.expires
                            && (r.introducer.is_none() || r.introducer == Some(source.peer))
                            && r.objects.contains(object)
                    }) {
                        expected.insert((source.peer, *object), source.session);
                    }
                }
            }
            let mut acquiring = false;
            let mut late = Vec::new();
            for change in plan.reconcile(now, &reasons, &sources) {
                let old: BTreeSet<_> = applied
                    .iter()
                    .filter_map(|(&(peer, doc), &session)| {
                        (peer == change.peer && session == change.session).then_some(doc)
                    })
                    .collect();
                assert_ne!(change.selected, old);
                for &object in old.difference(&change.selected) {
                    assert!(!acquiring);
                    let key = (change.peer, object);
                    assert_eq!(applied.remove(&key), Some(change.session));
                    late.push((key, change.session));
                }
                for &object in change.selected.difference(&old) {
                    acquiring = true;
                    assert!(
                        applied
                            .insert((change.peer, object), change.session)
                            .is_none()
                    );
                }
            }
            for (key, session) in late {
                if applied.get(&key) == Some(&session) {
                    applied.remove(&key);
                }
            }
            assert_eq!(applied, expected, "after event {step}");
            assert!(plan.reconcile(now, &reasons, &sources).is_empty());
        }
    }
}
