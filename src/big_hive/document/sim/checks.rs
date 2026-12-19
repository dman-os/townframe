//! What the simulation asserts of the machines and the world. The law numbers are the
//! [parent module's](crate::document).

use super::*;

impl Sim {
    /// Law 8: nothing reads a document the machine was told is unreadable.
    pub(super) fn check_readable(&self, doc: usize) {
        let machine = self.machines[doc].as_ref().expect("a machine reads");
        assert!(
            machine.told_readable,
            "doc {doc}: a read was issued for a document told to be unreadable (law 8)"
        );
    }

    /// Law 4: a document prepared for a plan starts nothing until the plan is resolved.
    pub(super) fn check_not_held(&self, doc: usize) {
        if let Some(plan) = self.held.get(&doc) {
            panic!("doc {doc}: work started while prepared for plan {plan} (law 4)");
        }
    }

    /// Law 15: a checkpoint is asked only for a live, readable document in the heads scope that
    /// has applied what the tree holds and has no write in flight, and once per applied revision
    /// and per epoch move.
    pub(super) fn check_cover(&mut self, doc: usize) {
        let machine = self.machines[doc].as_mut().expect("a machine covers");
        let Phase::Live(live) = &machine.doc.phase else {
            panic!("doc {doc}: a checkpoint was asked of a document that is not live (law 15)");
        };
        assert!(
            machine.told_readable && machine.doc.publishes,
            "doc {doc}: a checkpoint was asked of a document that is unreadable or out of the \
             heads scope (law 15)"
        );
        assert!(
            matches!(live.remote, Remote::UpToDate) && matches!(machine.doc.writes, Writes::Idle),
            "doc {doc}: a checkpoint was asked while the document was behind, blocked or writing \
             (law 15)"
        );
        assert!(
            machine.covers_asked.insert(live.applied_rev),
            "doc {doc}: a checkpoint was asked twice at revision {} under one epoch (law 15)",
            live.applied_rev
        );
    }

    /// Law 5: a frontier is never ahead of what the machine applied.
    pub(super) fn check_publish(&self, doc: usize, rev: Rev) {
        let machine = self.machines[doc].as_ref().expect("a machine publishes");
        let Phase::Live(live) = &machine.doc.phase else {
            panic!("doc {doc}: published without a live document");
        };
        assert!(
            rev <= live.applied_rev,
            "doc {doc}: frontier published at {rev}, ahead of the applied {} (law 5)",
            live.applied_rev
        );
        // its heads are committed ones: a write in flight has a change nobody may publish
        let known = self.world.committed_hashes(doc);
        assert!(
            live.doc.get_heads().iter().all(|head| known.contains(head)),
            "doc {doc}: a frontier was published with an uncommitted change in its heads (law 1)"
        );
    }

    /// A reply: a write's change is applied and committed before the caller hears of it (laws
    /// 1 and 3), a failed write left nothing, and a read sees what was acknowledged before it
    /// was asked and nothing uncommitted.
    pub(super) fn replied(&mut self, ticket: Ticket, result: Result<Out, Rejected<Out>>) {
        let waiting = self
            .waiting
            .remove(&ticket)
            .expect("a reply names a request");
        match (waiting, result) {
            (
                Waiting::Write {
                    doc,
                    tag,
                    unheld,
                    typed,
                },
                Ok(out),
            ) => {
                assert!(
                    !typed,
                    "doc {doc}: a write whose closure failed was committed (law 12)"
                );
                assert!(
                    !unheld,
                    "doc {doc}: a write at heads the document does not hold was made (law 10)"
                );
                let Some(tag) = tag else {
                    assert!(
                        out.is_empty(),
                        "a write that changes nothing returns nothing"
                    );
                    return;
                };
                let key = format!("l{tag}");
                assert_eq!(out, vec![key.clone()]);
                // (an unreadable document's live copy is dropped in the flush that replies)
                if let Some(live) = self.live(doc) {
                    assert!(
                        live.contains(&key),
                        "doc {doc}: {key} replied before applied (law 3)"
                    );
                }
                assert!(
                    self.world.visible(doc).contains(&key),
                    "doc {doc}: {key} applied but not committed (law 1)"
                );
                self.acked[doc].insert(key);
            }
            (
                Waiting::Write {
                    doc,
                    tag,
                    unheld,
                    typed,
                },
                Err(rejected),
            ) => {
                if typed {
                    // (the machine may refuse the write before the closure runs)
                    let expected = vec![format!("t{}", tag.expect("a typed write has a tag"))];
                    assert!(
                        matches!(&rejected, Rejected::Aborted(out) if *out == expected)
                            || matches!(rejected, Rejected::StaleHandle | Rejected::Unreadable),
                        "doc {doc}: a typed failure came back as {rejected:?} (law 12)"
                    );
                }
                if unheld {
                    assert!(
                        matches!(
                            rejected,
                            Rejected::UnknownHeads(_)
                                | Rejected::StaleHandle
                                | Rejected::Unreadable
                        ),
                        "doc {doc}: a write at unheld heads was refused as {rejected:?}, not as unknown heads (law 10)"
                    );
                    return;
                }
                if let Some(tag) = tag {
                    let key = format!("l{tag}");
                    assert!(
                        !self.live(doc).is_some_and(|live| live.contains(&key)),
                        "doc {doc}: a refused write ({rejected:?}) left {key} in the document (law 1)"
                    );
                    assert!(!matches!(rejected, Rejected::Op(_)));
                } else {
                    assert!(matches!(
                        rejected,
                        Rejected::Op(_)
                            | Rejected::StaleHandle
                            | Rejected::Unreadable
                            | Rejected::UnknownHeads(_)
                    ));
                }
            }
            (Waiting::Read { doc, must_see }, Ok(keys)) => {
                let keys: BTreeSet<String> = keys.into_iter().collect();
                assert!(
                    must_see.is_subset(&keys),
                    "doc {doc}: a read missed acknowledged writes {:?} (law 3)",
                    must_see.difference(&keys).collect::<Vec<_>>()
                );
                assert!(
                    keys.is_subset(&self.world.visible(doc)),
                    "doc {doc}: a read saw uncommitted state {:?} (law 1)",
                    keys.difference(&self.world.visible(doc))
                        .collect::<Vec<_>>()
                );
            }
            (Waiting::Ingest { .. }, _) => panic!("an ingest is answered by Ingested"),
            (Waiting::Read { .. }, Err(rejected)) => {
                assert!(matches!(
                    rejected,
                    Rejected::StaleHandle | Rejected::Unreadable
                ));
            }
        }
    }

    /// An ingest's answer: committed and applied before the author hears of it, or nothing left.
    pub(super) fn ingested(&mut self, ticket: Ticket, result: Result<(), Rejected<Out>>) {
        let Some(Waiting::Ingest { doc, keys }) = self.waiting.remove(&ticket) else {
            panic!("an ingest is answered once");
        };
        let visible = self.world.visible(doc);
        let live = self.live(doc);
        match result {
            Ok(()) => {
                assert!(
                    keys.iter().all(|key| visible.contains(key)),
                    "doc {doc}: {keys:?} answered before it was committed (law 1)"
                );
                // (an unreadable document's live copy is dropped in the flush that answers)
                assert!(
                    live.is_none()
                        || live
                            .as_ref()
                            .is_some_and(|live| keys.iter().all(|key| live.contains(key))),
                    "doc {doc}: {keys:?} answered but not applied"
                );
                self.acked[doc].extend(keys);
            }
            // A burst that failed landed nothing (law 14); its keys may be in the document only
            // as committed content or as another ingest still in flight.
            Err(_) => assert!(
                live.is_none_or(|live| keys
                    .iter()
                    .all(|key| !live.contains(key) || visible.contains(key)))
                    || !self.in_flight_changes(doc).is_empty(),
                "doc {doc}: a refused ingest left {keys:?} in the document (law 1)"
            ),
        }
    }

    /// The changes of the write in flight for `doc`: out for encryption or commit, or prepared
    /// for a plan.
    pub(super) fn in_flight_changes(&self, doc: usize) -> BTreeSet<ChangeHash> {
        let mut bytes: Vec<Vec<u8>> = vec![];
        for flight in self.flights.iter().filter(|flight| flight.doc == doc) {
            match &flight.ask {
                Ask::Encrypt(drafts) => {
                    bytes.extend(drafts.iter().map(|draft| draft.bytes.clone()))
                }
                Ask::Commit(plan) => bytes.extend(plan.batch.ciphertexts.iter().cloned()),
                _ => {}
            }
        }
        if let Some(plan) = self.held.get(&doc) {
            bytes.extend(
                self.plans[plan].prepared[&doc]
                    .changes
                    .iter()
                    .map(|draft| draft.bytes.clone()),
            );
        }
        bytes
            .into_iter()
            .map(|bytes| Change::from_bytes(bytes).expect("a change").hash())
            .collect()
    }

    /// After every step.
    pub(super) fn check(&mut self) {
        // law 14: a burst is all or nothing in the store, whatever failed or crashed
        for (doc, hashes) in &self.bursts {
            let committed = self.world.committed_hashes(*doc);
            let landed = hashes
                .iter()
                .filter(|hash| committed.contains(hash))
                .count();
            assert!(
                landed == 0 || landed == hashes.len(),
                "doc {doc}: a burst landed in part, {landed} of {} changes (law 14)",
                hashes.len()
            );
        }
        // a machine that has hydrated again has learned the frontier row: nothing is excused
        let live: Vec<usize> = (0..DOCS)
            .filter(|doc| {
                self.machines[*doc]
                    .as_ref()
                    .is_some_and(|m| matches!(m.doc.phase, Phase::Live(_)))
            })
            .collect();
        for doc in live {
            self.undecided.remove(&doc);
        }
        for doc in 0..DOCS {
            let revs = (self.world.frontier_rev(doc), self.world.tree_rev(doc));
            assert!(
                revs.0 <= revs.1,
                "doc {doc}: frontier {} ahead of the tree {}",
                revs.0,
                revs.1
            );
            let Some(machine) = self.machines[doc].as_ref() else {
                continue;
            };
            // the machine's idea of the frontier is the row in the store: both change only when
            // a publication or a commit lands, in the same step
            // Exactly: the store's, or, until it hydrates again, what it was before a commit it
            // was told failed wrote its row.
            let lost = self.undecided.get(&doc).copied();
            assert!(
                machine.doc.frontier_rev == revs.0 || lost == Some(machine.doc.frontier_rev),
                "doc {doc}: the machine thinks the frontier is at {}, the store has it at {} (law 5)",
                machine.doc.frontier_rev,
                revs.0
            );
            if let Phase::Live(live) = &machine.doc.phase {
                // law 1: the live document holds only committed changes, besides the one change
                // of the write in flight, which nobody may look at
                let committed = self.world.committed_hashes(doc);
                let in_flight = self.in_flight_changes(doc);
                for change in live.doc.get_changes(&[]) {
                    assert!(
                        committed.contains(&change.hash()) || in_flight.contains(&change.hash()),
                        "doc {doc}: the live document holds a change that is neither committed nor \
                         the write in flight (law 1)"
                    );
                }
                assert!(machine.doc.known_rev <= revs.1);
            }
            if let Phase::Parked { .. } = &machine.doc.phase {
                // law 6: there is a reason, or the epoch move that ends it is on its way
                let on_its_way = self
                    .mail
                    .iter()
                    .any(|mail| matches!(mail, Mail::Epoch(d, ..) if *d == doc));
                assert!(
                    !self.world.docs[doc].keyless().is_empty()
                        || on_its_way
                        || !self.world.docs[doc].readable,
                    "doc {doc}: parked with every key present (law 6)"
                );
            }
            if machine.doc.evictable() {
                // law 7: nothing is left in any of the places a machine can hold work
                let calls = self.flights.iter().any(|flight| flight.doc == doc);
                let asked = self.waiting.values().any(|waiting| match waiting {
                    Waiting::Write { doc: d, .. }
                    | Waiting::Read { doc: d, .. }
                    | Waiting::Ingest { doc: d, .. } => *d == doc,
                });
                assert!(
                    machine.handles.is_empty()
                        && machine.interest == 0
                        && !calls
                        && !asked
                        && !self.held.contains_key(&doc),
                    "doc {doc}: evictable with work left (law 7)"
                );
            }
        }
    }

    /// After a quiet drain.
    pub(super) fn check_quiet(&self) {
        assert!(self.flights.is_empty() && self.mail.is_empty());
        for doc in 0..DOCS {
            let model = &self.world.docs[doc];
            let machine = self.machines[doc].as_ref();
            let parked = machine.is_some_and(|m| matches!(m.doc.phase, Phase::Parked { .. }));
            if let Some(machine_sim) = machine {
                let machine = &machine_sim.doc;
                assert!(machine.stopping.is_empty() && machine.pending.is_empty());
                assert!(matches!(machine.writes, Writes::Idle) || self.held.contains_key(&doc));
                assert!(!matches!(machine.phase, Phase::Hydrating { .. }));
                if !parked {
                    assert!(machine.queue.is_empty(), "doc {doc}: writes left waiting");
                }
                if let Phase::Live(live) = &machine.phase
                    && model.readable
                {
                    assert_eq!(
                        live.doc.keys(ROOT).collect::<BTreeSet<_>>(),
                        self.world.visible(doc),
                        "doc {doc}: a quiet live document is exactly what a reader may see"
                    );
                    assert!(
                        !matches!(live.remote, Remote::Behind | Remote::Applying { .. }),
                        "doc {doc}: still behind"
                    );
                    // law 6: a block waits for keys, and a document whose keys are all present
                    // has nothing to wait for
                    assert!(
                        !matches!(live.remote, Remote::Blocked { .. })
                            || !model.keyless().is_empty(),
                        "doc {doc}: blocked with every key present (law 6)"
                    );
                    // The committed changes and the live document are one DAG, change for change:
                    // what the store holds as commits (one per change, parented by its deps) is
                    // what automerge has. Only without keyless content, which a live document
                    // cannot hold.
                    if model.keyless().is_empty() {
                        self.world
                            .assert_dag(doc, machine.live_changes().as_deref());
                    }
                    // law 9: whoever holds a handle was told where the heads are
                    assert!(
                        machine_sim.handles.is_empty()
                            || live.doc.get_heads() == machine_sim.told_heads,
                        "doc {doc}: the heads moved and the handles were not told (law 9)"
                    );
                }
                if parked && model.readable {
                    assert!(
                        !model.keyless().is_empty(),
                        "doc {doc}: parked with every key present (law 6)"
                    );
                }
            }
            if model.readable && model.keyless().is_empty() {
                assert_eq!(
                    self.world.frontier_rev(doc),
                    self.world.tree_rev(doc),
                    "doc {doc}: a readable document is left with a stale frontier (law 5)"
                );
                assert!(
                    model.tree_rev == 0 || self.world.frontier_epoch(doc) == model.epoch,
                    "doc {doc}: a readable document is left with a frontier of an older key epoch (law 5)"
                );
            }
        }
        for waiting in self.waiting.values() {
            let (Waiting::Write { doc, .. }
            | Waiting::Read { doc, .. }
            | Waiting::Ingest { doc, .. }) = waiting;
            let parked = self.machines[*doc]
                .as_ref()
                .is_some_and(|m| matches!(m.doc.phase, Phase::Parked { .. }));
            assert!(parked, "doc {doc}: a request was left unanswered");
        }
    }
}
