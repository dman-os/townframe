//! Scripted control of the rig, for the law tests.

use super::*;

impl Sim {
    /// The kinds of the calls in flight for `doc`, oldest first, but for the checkpoint and audit questions
    /// ([`Sim::in_flight_all`] has it): which the scripts of the other laws do not look at and
    /// complete only when they need the machine evictable.
    pub(in crate::document) fn in_flight(&self, doc: usize) -> Vec<&'static str> {
        let mut kinds = self.in_flight_all(doc);
        kinds.retain(|kind| !matches!(*kind, "cover" | "audit"));
        kinds
    }

    /// Every call in flight for `doc`, oldest first.
    pub(in crate::document) fn in_flight_all(&self, doc: usize) -> Vec<&'static str> {
        self.flights
            .iter()
            .filter(|flight| flight.doc == doc)
            .map(|flight| flight.ask.kind())
            .collect()
    }

    /// The drafts (each change with the fragment it heads, if any) of the encryption in flight
    /// for `doc`.
    pub(in crate::document) fn encrypting(&self, doc: usize) -> Vec<Draft> {
        self.flights
            .iter()
            .filter(|flight| flight.doc == doc)
            .find_map(|flight| match &flight.ask {
                Ask::Encrypt(drafts) => Some(drafts.clone()),
                _ => None,
            })
            .expect("an encryption is in flight")
    }

    /// Finish the oldest call of `kind` for `doc`, failing it if `fail`. Answers whether there
    /// was one.
    pub(in crate::document) fn complete_kind(
        &mut self,
        doc: usize,
        kind: &str,
        fail: bool,
    ) -> bool {
        let Some(at) = self
            .flights
            .iter()
            .position(|flight| flight.doc == doc && flight.ask.kind() == kind)
        else {
            return false;
        };
        self.complete(at, fail);
        self.check();
        true
    }

    /// The keys of the live document, `None` if there is none.
    pub(in crate::document) fn live(&self, doc: usize) -> Option<BTreeSet<String>> {
        match &self.machines[doc].as_ref()?.doc.phase {
            Phase::Live(live) => Some(live.doc.keys(ROOT).collect()),
            _ => None,
        }
    }

    pub(in crate::document) fn describe(&self, doc: usize) -> String {
        self.machines[doc]
            .as_ref()
            .map_or("-".to_string(), |machine| machine.doc.describe())
    }

    pub(in crate::document) fn evictable(&self, doc: usize) -> bool {
        self.machines[doc]
            .as_ref()
            .is_some_and(|machine| machine.doc.evictable())
    }

    /// How many requests have not been answered.
    pub(in crate::document) fn unanswered(&self) -> usize {
        self.waiting.len()
    }

    /// Prepare a plan of plain writes on the documents of `mask`.
    pub(in crate::document) fn plan_prepare_writes(&mut self, mask: usize) {
        self.plan_prepare_kind(mask, Some(false));
    }

    /// As `complete_kind`, for a commit that lands and is reported failed.
    pub(in crate::document) fn complete_undecided(&mut self, doc: usize, now: bool) -> bool {
        let Some(at) = self
            .flights
            .iter()
            .position(|f| f.doc == doc && f.ask.kind() == "commit")
        else {
            return false;
        };
        self.complete_as(at, false, Some(now));
        self.check();
        true
    }

    pub(in crate::document) fn land_zombies(&mut self) {
        while !self.zombies.is_empty() {
            self.land_zombie(0);
        }
    }

    /// A membership change moves the document's key epoch.
    pub(in crate::document) fn move_epoch(&mut self, doc: usize) {
        self.world.docs[doc].epoch += 1;
        let model = &self.world.docs[doc];
        self.mail
            .push(Mail::Epoch(doc, model.readable, model.epoch));
    }

    pub(in crate::document) fn deliver_all(&mut self) {
        while !self.mail.is_empty() {
            self.deliver(0);
        }
    }

    /// How many notifications document `doc`'s machine has sent.
    pub(in crate::document) fn notices(&self, doc: usize) -> usize {
        self.machines[doc]
            .as_ref()
            .map_or(0, |machine| machine.notices)
    }

    /// Whether the heads the handles were told are the live document's heads.
    pub(in crate::document) fn told_the_heads(&self, doc: usize) -> bool {
        let machine = self.machines[doc].as_ref().expect("a machine");
        match &machine.doc.phase {
            Phase::Live(live) => live.doc.get_heads() == machine.told_heads,
            _ => panic!("no live document"),
        }
    }
}
