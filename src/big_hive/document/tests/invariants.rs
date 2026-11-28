//! The machine's own consistency, asserted at the end of every flush in test builds.

use super::*;

impl<O> Document<O> {
    pub(in crate::document) fn check(&self) {
        assert!(
            self.automerge_heads_rev <= self.known_rev,
            "automerge_heads ahead of the tree"
        );
        if matches!(self.automerge_heads, HeadsPublication::Current) {
            // current means nothing to publish now: it reflects what is applied, or, with
            // nothing applied, the tree
            let reflected = match &self.phase {
                Phase::Live(live) => live.applied_rev,
                _ => self.known_rev,
            };
            assert_eq!(
                self.automerge_heads_rev, reflected,
                "a current automerge_heads reflects the document"
            );
        }
        let mut calls = vec![];
        match &self.phase {
            Phase::Hydrating { call } => calls.push(*call),
            Phase::Live(live) => {
                assert!(
                    self.automerge_heads_rev <= live.applied_rev
                        && live.applied_rev <= self.known_rev,
                    "automerge_heads_rev <= applied_rev <= known_rev"
                );
                match &live.remote {
                    Remote::UpToDate => assert_eq!(live.applied_rev, self.known_rev),
                    Remote::Behind => {}
                    Remote::Applying { call } => calls.push(*call),
                    Remote::Blocked { refs } => assert!(!refs.is_empty()),
                }
            }
            Phase::Parked { missing } => assert!(!missing.is_empty()),
            Phase::Cold => {}
        }
        if let HeadsPublication::Publishing { call, rev, .. } = &self.automerge_heads {
            // (a failed write may have thrown the live document away since)
            calls.push(*call);
            assert!(self.plant.is_some() || *rev <= self.known_rev);
        }
        match &self.writes {
            Writes::Idle => {}
            Writes::Encrypting { call, .. } | Writes::Committing { call, .. } => {
                calls.push(*call);
                assert!(matches!(self.phase, Phase::Live(_)));
            }
            Writes::HeldForPlan { .. } => assert!(matches!(self.phase, Phase::Live(_))),
        }
        let distinct: BTreeSet<_> = calls.iter().collect();
        assert_eq!(distinct.len(), calls.len(), "one call per slot");
        assert!(
            calls.iter().all(|call| !self.stopping.contains(call)),
            "a cancelled call holds no slot"
        );
        // after a flush nothing that could start is left waiting
        if self.plant.is_none() {
            if matches!(self.phase, Phase::Live(_)) {
                assert!(
                    self.reads.is_empty() || !matches!(self.writes, Writes::Idle),
                    "a live document with no write in flight serves its reads"
                );
                if matches!(self.writes, Writes::Idle)
                    && self.readable
                    && !matches!(self.automerge_heads, HeadsPublication::Publishing { .. })
                {
                    assert!(self.queue.is_empty(), "no write in flight starts the queue");
                }
            }
            if matches!(self.phase, Phase::Cold) {
                assert!(
                    !self.wanted() || self.backing_off() || self.awaiting_actor.is_some(),
                    "a wanted cold document is hydrating"
                );
            }
        }
    }
}

impl<O> Document<O> {
    /// When a backoff ends, for a drain to wait it out.
    pub(crate) fn next_retry(&self) -> Option<Instant> {
        self.retry.until
    }

    /// The plan the document is held for, if any.
    pub(crate) fn held_plan(&self) -> Option<PlanId> {
        match self.writes {
            Writes::HeldForPlan { plan, .. } => Some(plan),
            _ => None,
        }
    }

    /// The keys of the live document, `None` if there is none.
    pub(crate) fn live_keys(&self) -> Option<std::collections::BTreeSet<String>> {
        use automerge::ReadDoc;
        match &self.phase {
            Phase::Live(live) => Some(live.doc.keys(automerge::ROOT).collect()),
            _ => None,
        }
    }

    /// The changes of the live document, `None` if there is none.
    pub(crate) fn live_changes(&self) -> Option<Vec<Change>> {
        match &self.phase {
            Phase::Live(live) => Some(live.doc.get_changes(&[]).into_iter().collect()),
            _ => None,
        }
    }

    /// The states of the four machines and the revisions, as text for traces.
    pub(crate) fn describe(&self) -> String {
        let phase = match &self.phase {
            Phase::Cold => "cold".to_string(),
            Phase::Hydrating { .. } => "hydrating".to_string(),
            Phase::Parked { .. } => "parked".to_string(),
            Phase::Live(live) => format!(
                "live@{}/{}",
                live.applied_rev,
                match live.remote {
                    Remote::UpToDate => "up",
                    Remote::Behind => "behind",
                    Remote::Applying { .. } => "applying",
                    Remote::Blocked { .. } => "blocked",
                }
            ),
        };
        let writes = match self.writes {
            Writes::Idle => "idle",
            Writes::Encrypting { .. } => "encrypting",
            Writes::Committing { .. } => "committing",
            Writes::HeldForPlan { .. } => "held",
        };
        let automerge_heads = match self.automerge_heads {
            HeadsPublication::Current => "current",
            HeadsPublication::Stale => "stale",
            HeadsPublication::Publishing { .. } => "publishing",
        };
        format!(
            "{phase} {writes} {automerge_heads} k{} f{} q{} h{} i{}",
            self.known_rev,
            self.automerge_heads_rev,
            self.queue.len(),
            self.handles.len(),
            self.interest
        )
    }
}
