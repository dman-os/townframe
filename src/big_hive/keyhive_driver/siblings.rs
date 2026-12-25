//! Which of the hive's individuals a commit of one of them concerns: the index behind local sibling
//! sync (`docs/scratch/local-sibling-sync.md`).
//!
//! The individuals of a hive behave, for keyhive state, as if each pair of them were a connected
//! peer pair, in process. The events are already in the shared rows and Keyline, so a sibling
//! needs only what its own memory lacks: its loaded documents of what moved evicted, its waiting
//! events replayed (a peer that is handed what a waiting event waits for does exactly that), and
//! the events its sessions owe their peers. Most siblings share no closure with a commit, and
//! they are not asked: a sibling is concerned if what the commit touched is in the closure it
//! tracks, which this index answers without a call into any instance.
//!
//! **Tracked.** An individual tracks the resources it has positive standing over (Keyline's
//! `positive_reach_of`, kept here per individual and inverted) and the documents it has a view
//! of ([`Names`](super::Names), inverted by the driver). A commit's touch is the subject of each
//! event it registered and, for a delegation or revocation, everything that subject reaches: the
//! same set as the run's `affected`.
//!
//! **Eagerly.** The standing map is rebuilt inside the locked run that moved Keyline (its version
//! differs after the operation), in the run's own transaction, and installed when that run commits:
//! before the commit's touch is looked up, so it is never stale for the commit that changed it.
//! A refused or rolled back run installs nothing.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;

/// What each individual stands over, inverted, and who holds waiting events.
#[derive(Default)]
pub(super) struct Siblings {
    /// The resources each individual has positive standing over, and itself.
    reach: BTreeMap<IndividualId, BTreeSet<Identifier>>,
    /// `reach`, inverted: the individuals that stand over a resource.
    standing: BTreeMap<Identifier, BTreeSet<IndividualId>>,
    /// The individuals whose open instance holds waiting events.
    with_pending: BTreeSet<IndividualId>,
}

impl Siblings {
    /// Replace the reach of every individual with `reach` (a rebuild, not a patch: it is the whole
    /// map the run computed, so the two directions cannot drift).
    pub(super) fn install(&mut self, reach: BTreeMap<IndividualId, BTreeSet<Identifier>>) {
        self.standing.clear();
        for (who, resources) in &reach {
            for resource in resources {
                self.standing.entry(*resource).or_default().insert(*who);
            }
        }
        self.reach = reach;
    }

    /// Add newly reached `(individual, resource)` pairs to both directions of the index. Positive
    /// reach is monotone (facts are never deleted from `keyline_reach`), so a run that moves
    /// Keyline only ever adds entries.
    pub(super) fn extend(&mut self, pairs: Vec<(IndividualId, Identifier)>) {
        for (who, resource) in pairs {
            if self.reach.entry(who).or_default().insert(resource) {
                self.standing.entry(resource).or_default().insert(who);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn entry_count(&self) -> usize {
        self.reach.values().map(BTreeSet::len).sum()
    }

    /// The individuals that stand over any of `touched`.
    pub(super) fn standing_over<'a>(
        &'a self,
        touched: impl IntoIterator<Item = &'a Identifier>,
    ) -> BTreeSet<IndividualId> {
        touched
            .into_iter()
            .filter_map(|resource| self.standing.get(resource))
            .flatten()
            .copied()
            .collect()
    }

    /// The instance of `who` holds waiting events, or no longer does (or is closed).
    pub(super) fn set_pending(&mut self, who: IndividualId, waiting: bool) {
        if waiting {
            self.with_pending.insert(who);
        } else {
            self.with_pending.remove(&who);
        }
    }

    /// The individuals whose open instance holds waiting events.
    pub(super) fn with_pending(&self) -> impl Iterator<Item = IndividualId> + '_ {
        self.with_pending.iter().copied()
    }

    /// What the index holds, for the law that it equals a rebuild.
    #[cfg(test)]
    pub(super) fn reach(&self) -> &BTreeMap<IndividualId, BTreeSet<Identifier>> {
        &self.reach
    }

    /// The inverse of the stored reach as it is now, for the law that the two directions agree.
    #[cfg(test)]
    pub(super) fn inverse_agrees(&self) -> bool {
        let mut inverted: BTreeMap<Identifier, BTreeSet<IndividualId>> = BTreeMap::new();
        for (who, resources) in &self.reach {
            for resource in resources {
                inverted.entry(*resource).or_default().insert(*who);
            }
        }
        inverted == self.standing
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identifier(seed: u8) -> Identifier {
        Identifier::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32])
                .verifying_key()
                .to_bytes(),
        )
        .expect("a verifying key is an identifier")
    }

    fn individual(seed: u8) -> IndividualId {
        IndividualId::from(identifier(seed))
    }

    /// N individuals that share nothing: a commit touching one's resource concerns that one, and
    /// the lookup does not look at the others.
    #[test]
    fn individuals_with_no_shared_closure_are_not_concerned_by_each_others_commits() {
        let mut siblings = Siblings::default();
        let reach: BTreeMap<_, _> = (1..=100u8)
            .map(|n| {
                let me = identifier(n);
                (
                    IndividualId::from(me),
                    BTreeSet::from([me, identifier(100 + n)]),
                )
            })
            .collect();
        siblings.install(reach);
        assert!(siblings.inverse_agrees());
        // a resource only individual 7 stands over
        assert_eq!(
            siblings.standing_over([&identifier(107)]),
            BTreeSet::from([individual(7)])
        );
        // a resource nobody stands over concerns nobody
        assert!(siblings.standing_over([&identifier(250)]).is_empty());
    }

    /// One shared group: every individual that stands over it is concerned by a commit that
    /// touches it, and none of the others.
    #[test]
    fn a_shared_resource_concerns_each_individual_that_stands_over_it() {
        let mut siblings = Siblings::default();
        let group = identifier(200);
        let reach: BTreeMap<_, _> = (1..=10u8)
            .map(|n| {
                let me = identifier(n);
                let mut resources = BTreeSet::from([me]);
                if n <= 3 {
                    resources.insert(group);
                }
                (IndividualId::from(me), resources)
            })
            .collect();
        siblings.install(reach);
        assert_eq!(
            siblings.standing_over([&group]),
            (1..=3).map(individual).collect()
        );
        // a rebuild replaces the whole map, so a removal is seen at once
        siblings.install(BTreeMap::from([(
            individual(1),
            BTreeSet::from([identifier(1)]),
        )]));
        assert!(siblings.standing_over([&group]).is_empty());
        assert!(siblings.inverse_agrees());
    }

    #[test]
    fn waiting_instances_are_listed_until_they_hold_none_or_close() {
        let mut siblings = Siblings::default();
        assert_eq!(siblings.with_pending().count(), 0);
        siblings.set_pending(individual(1), true);
        siblings.set_pending(individual(2), true);
        siblings.set_pending(individual(1), false);
        assert_eq!(
            siblings.with_pending().collect::<Vec<_>>(),
            vec![individual(2)]
        );
    }
}
