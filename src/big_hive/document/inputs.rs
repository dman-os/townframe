//! The inputs of [`Document`]: each records what happened and decides what it can. The commands
//! that need the clock, and the starting of work, are [`Document::flush`]'s.

use super::*;

impl<O> Document<O> {
    // ── handles and lifetime ────────────────────────────────────────────────────────────────

    pub fn opened(&mut self) -> Handle {
        let id = self.next_handle;
        self.next_handle += 1;
        self.handles.insert(id);
        Handle {
            generation: self.generation,
            id,
        }
    }

    /// A handle of another generation is a handle of a machine that is gone: nothing to do.
    pub fn handle_dropped(&mut self, handle: Handle) {
        if handle.generation != self.generation {
            return;
        }
        assert!(self.handles.remove(&handle.id), "a handle is dropped once");
        // A handle is dropped only when nothing borrows it, so a read it asked for that is still
        // waiting (for keys of a parked document, for a hydration, for a write) has a caller that
        // gave up. Left queued, the read would keep the machine from being evictable for as long
        // as the document stays unreadable, and a draining Hub waits for eviction. Writes are
        // different: a write that was asked for is committed whoever waits for it.
        let (dropped, kept): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.reads)
            .into_iter()
            .partition(|asked| asked.handle == handle);
        self.reads = kept;
        for asked in dropped {
            self.reply(asked.ticket, Err(Rejected::StaleHandle));
        }
    }

    pub fn interest_acquired(&mut self) {
        self.interest += 1;
    }

    pub fn interest_released(&mut self) {
        self.interest = self
            .interest
            .checked_sub(1)
            .expect("an interest is released once");
    }

    fn is_open(&self, handle: Handle) -> bool {
        handle.generation == self.generation && self.handles.contains(&handle.id)
    }

    // ── requests of handles ─────────────────────────────────────────────────────────────────

    /// Queue a write by the individual `by`: its change is made under `by`'s actor and encrypted
    /// and judged as `by`. Its closure runs when the write reaches the front of the queue and the
    /// document is live and idle; the reply comes after the change is committed and applied.
    pub fn write(&mut self, ticket: Ticket, handle: Handle, by: IndividualId, edit: Edit<O>) {
        if !self.is_open(handle) {
            self.pending.push(Command::Wrote {
                ticket,
                result: Err(Rejected::StaleHandle),
            });
        } else {
            self.queue.push_back(Queued::Write {
                ticket,
                by,
                work: Work::Op(edit),
            });
        }
    }

    /// Queue changes an external author built on a document of their own, as automerge changes.
    /// They are applied, persisted and released like a write, and the answer is
    /// [`Command::Ingested`]. Changes the document already holds are a no-op. Needs no handle:
    /// the author is not one of ours; `by` is the individual that commits them (encrypts and
    /// signs), whose standing decides whether they are accepted.
    ///
    /// `changes` come in causal order (a change after those it depends on, as automerge's
    /// `get_changes` gives them). They are a burst: one write, made all at once, encrypted as one
    /// batch and committed in one transaction as a sedimentree commit each (named by its hash,
    /// parented by its dependencies), and the answer comes after that commit. A burst is all or
    /// nothing (see the module docs).
    pub fn ingest(&mut self, ticket: Ticket, by: IndividualId, changes: Vec<Change>) {
        let mut later = BTreeSet::new();
        for change in changes.iter().rev() {
            assert!(
                change.deps().iter().all(|dep| !later.contains(dep)),
                "an author's changes come in causal order"
            );
            later.insert(change.hash());
        }
        self.queue.push_back(Queued::Write {
            ticket,
            by,
            work: Work::Changes(changes),
        });
    }

    /// Queue a read. It is served as soon as the document is live and no write is in flight,
    /// from committed state.
    pub fn read(&mut self, ticket: Ticket, handle: Handle, op: ReadOp<O>) {
        self.ask(ticket, handle, Read::Doc(op), true);
    }

    /// A read that does not wait: served by the flush that follows if the document is live and no
    /// write is in flight, and otherwise answered [`Rejected::NotYet`] with what the document is
    /// doing. It never joins the queue of reads that a hydration or a write holds.
    pub fn try_read(&mut self, ticket: Ticket, handle: Handle, op: ReadOp<O>) {
        self.ask(ticket, handle, Read::Doc(op), false);
    }

    /// Queue any [`Read`], waiting or not.
    pub fn ask(&mut self, ticket: Ticket, handle: Handle, read: Read<O>, wait: bool) {
        if !self.is_open(handle) {
            self.reply(ticket, Err(Rejected::StaleHandle));
        } else {
            self.reads.push_back(Asked {
                ticket,
                handle,
                read,
                wait,
            });
        }
    }

    /// The Hub's answer to [`Command::NewActor`].
    pub fn actor_assigned(&mut self, call: CallId, actor: ActorId) {
        if let Some((awaited, by)) = self.awaiting_actor
            && awaited == call
        {
            self.awaiting_actor = None;
            self.actors.insert(by, actor);
        }
    }

    /// Mark the writers whose actor is one of `held_back` for replacement, and answer whether any
    /// is.
    fn retire_held_back(&mut self, held_back: &BTreeSet<ActorId>) -> bool {
        for (by, actor) in &self.actors {
            if held_back.contains(actor) {
                self.retire_actor.insert(*by);
            }
        }
        !self.retire_actor.is_empty()
    }

    /// The actor `by`'s changes are made under: the Hub's, until it replaces it.
    pub(super) fn actor_for(&mut self, by: IndividualId) -> ActorId {
        let of = &self.actor_of;
        self.actors.entry(by).or_insert_with(|| of.of(by)).clone()
    }

    pub(super) fn reply(&mut self, ticket: Ticket, result: Result<O, Rejected<O>>) {
        self.pending.push(Command::Reply { ticket, result });
    }

    /// Answer a write: a closure's output is a [`Command::Reply`], an ingest's a
    /// [`Command::Ingested`].
    pub(super) fn answer(
        &mut self,
        ticket: Ticket,
        ingest: bool,
        result: Result<Written<Option<O>>, Rejected<O>>,
    ) {
        match (ingest, result) {
            (
                false,
                Ok(Written {
                    out: Some(out),
                    heads,
                }),
            ) => self.pending.push(Command::Wrote {
                ticket,
                result: Ok(Written { out, heads }),
            }),
            (false, Err(error)) => self.pending.push(Command::Wrote {
                ticket,
                result: Err(error),
            }),
            (true, result) => self.pending.push(Command::Ingested {
                ticket,
                result: result.map(|written| written.heads),
            }),
            (false, Ok(Written { out: None, .. })) => {
                unreachable!("a closure's write has an output")
            }
        }
    }

    // ── the Hub ─────────────────────────────────────────────────────────────────────────────

    /// The change feed reports the tree at `rev`. Revisions only move forward: an older or
    /// repeated one changes nothing.
    pub fn tree_changed(&mut self, rev: Rev) {
        if rev <= self.known_rev {
            return;
        }
        self.known_rev = rev;
        if let Frontier::Current = self.frontier {
            self.frontier = Frontier::Stale;
        }
        match &mut self.phase {
            Phase::Live(live) => match live.remote {
                Remote::UpToDate => live.remote = Remote::Behind,
                // new content may unblock what was blocked, or be blocked itself: ask again
                Remote::Blocked { .. } => live.remote = Remote::Behind,
                Remote::Behind | Remote::Applying { .. } => {}
            },
            // The same for a parked document: a write's envelope lists the key of each predecessor
            // it names, so content that arrives later can open what is parked on without any
            // epoch move (keyhive's causal decrypt). It reads the tree again from the start,
            // which is what a hydration does.
            Phase::Parked { .. } => self.phase = Phase::Cold,
            // (a hydration in flight is told when it answers: see `hydrated`)
            Phase::Cold | Phase::Hydrating { .. } => {}
        }
    }

    /// The keyhive epoch for this document moved to `epoch`, and the document is `readable` now.
    /// Content that was missing keys is tried again; losing access cancels what is being read
    /// and drops the live document once nothing is in flight. A move with the heads unchanged
    /// still owes the frontier a new row: the one published says the document was materialized
    /// at the older epoch, and a consumer following the frontier learns of the move only from a
    /// row that differs.
    pub fn epoch_moved(&mut self, readable: bool, epoch: Epoch) {
        self.readable = readable;
        self.epoch = self.epoch.max(epoch);
        if matches!(self.frontier, Frontier::Current) && self.epoch_owed() {
            self.frontier = Frontier::Stale;
        }
        // a membership change alters the checkpoint rule's answer with no commit to show for it
        self.covered = None;
        if !readable {
            self.cancel_reading();
            return;
        }
        // a revocation may have arrived with the move: ask whether what is applied still stands
        self.audit_due = true;
        self.retry = Retry::default();
        // A read in flight began under the keys from before this move, and may answer
        // `blocked` for content whose key has just arrived. Nothing would wake the document
        // from that answer (a park or a block waits for an epoch move, and this was it), so the
        // read is cancelled and asked again under the new keys, as for lost access. That
        // costs one read that would often have been fine, but needs no state of its own:
        // marking the answer stale instead would add a flag to both `Hydrating` and `Applying`
        // and end in the same second read.
        self.cancel_reading();
        match &mut self.phase {
            Phase::Parked { .. } => self.phase = Phase::Cold,
            Phase::Live(live) => {
                // A keyhive move may be a grant that makes the author of a withheld item an
                // editor: read again, which finds only what was not given before.
                if matches!(live.remote, Remote::Blocked { .. })
                    || (live.withheld && matches!(live.remote, Remote::UpToDate))
                {
                    live.remote = Remote::Behind;
                }
            }
            Phase::Cold | Phase::Hydrating { .. } => {}
        }
    }

    /// Whether the document is in the node's heads scope now ([`crate::scope`]). Out of it the
    /// machine owes no frontier: it hydrates for nobody's heads, starts no publication and puts
    /// no frontier row in a commit. A publication already out is not recalled (the executor
    /// refuses a row for a document out of the scope, and the Hub retracts what had landed). In
    /// it again, a frontier that is behind is brought up to date as for any document.
    pub fn heads_moved(&mut self, publishes: bool) {
        if publishes && !self.publishes {
            // a publication the store refused while the document was out of the scope backed the
            // machine off; being in it again is a new situation
            self.retry = Retry::default();
        }
        self.publishes = publishes;
    }

    /// A [`Command::Audit`] ended. `Done(true)`: a change the live document applied is no longer
    /// admissible (a revocation arrived whose watermark does not reach it), so the document is
    /// rebuilt from storage, which leaves the change out. If it has already gone cold,
    /// its frontier still needs checking. `Done(false)` changes
    /// nothing; a cancelled audit never reached the backend and is asked again.
    pub fn audited(&mut self, call: CallId, outcome: Outcome<bool>) {
        if self.auditing != Some(call) {
            return;
        }
        self.auditing = None;
        match outcome {
            Outcome::Done(false) => {}
            Outcome::Done(true) => {
                if let Phase::Live(live) = &mut self.phase {
                    live.rebuild = true;
                } else if matches!(self.frontier, Frontier::Current) {
                    // A failed write may already have dropped the live document.
                    // Its published row still needs checking against a fresh read.
                    self.frontier = Frontier::Stale;
                }
            }
            Outcome::Cancelled => self.audit_due = true,
            Outcome::Failed => unreachable!("an audit reads and judges, it does not fail"),
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { .. } => unreachable!("only a commit goes stale"),
        }
    }

    fn cancel_reading(&mut self) {
        let call = match &mut self.phase {
            Phase::Hydrating { call } => {
                let call = *call;
                self.phase = Phase::Cold;
                Some(call)
            }
            Phase::Live(live) => match live.remote {
                Remote::Applying { call } => {
                    live.remote = Remote::Behind;
                    Some(call)
                }
                _ => None,
            },
            _ => None,
        };
        if let Some(call) = call {
            self.stopping.insert(call);
            self.pending.push(Command::Cancel { call });
        }
    }

    // ── the Write coordinator ───────────────────────────────────────────────────────────────

    /// Queue the preparation of a change by `by` for `plan`. It is answered with
    /// [`Command::Prepared`] when it reaches the front of the queue and the document is idle, and
    /// then the document is held for the plan.
    pub fn prepare(&mut self, plan: PlanId, by: IndividualId, edit: Edit<O>) {
        self.queue.push_back(Queued::Plan {
            plan,
            by,
            work: Work::Op(edit),
        });
    }

    /// [`Document::prepare`] or [`Document::prepare_ingest`], by what the work is.
    pub fn prepare_work(&mut self, plan: PlanId, by: IndividualId, work: Work<O>) {
        match work {
            Work::Op(edit) => self.prepare(plan, by, edit),
            Work::Changes(changes) => self.prepare_ingest(plan, by, changes),
        }
    }

    /// As [`Document::prepare`], for the changes (a burst, in causal order) an external author
    /// built. A plan carries one batch per document: the batch is prepared together, and its
    /// changes may name one another as predecessors (see the module docs).
    pub fn prepare_ingest(&mut self, plan: PlanId, by: IndividualId, changes: Vec<Change>) {
        self.queue.push_back(Queued::Plan {
            plan,
            by,
            work: Work::Changes(changes),
        });
    }

    /// The plan committed: its change, already in the live document, is now committed, and the
    /// document is released.
    pub fn apply(&mut self, plan: PlanId, landed: Landed) {
        let Writes::HeldForPlan {
            plan: held,
            frontier,
            ..
        } = std::mem::replace(&mut self.writes, Writes::Idle)
        else {
            panic!("apply for plan {plan}, which holds no document");
        };
        assert_eq!(held, plan, "apply names the plan that holds the document");
        self.land(frontier.as_ref(), landed);
    }

    /// The plan did not commit: its change is thrown away with the live document, which is
    /// hydrated again from committed state. A plan still waiting in the queue is forgotten.
    pub fn abort(&mut self, plan: PlanId) {
        match &self.writes {
            Writes::HeldForPlan {
                plan: held,
                by,
                changed,
                ..
            } if *held == plan => {
                let (by, changed) = (*by, *changed);
                self.writes = Writes::Idle;
                // A plan that changed nothing has nothing to forget. Otherwise the coordinator
                // may have sent the commit before it gave up on the plan, so the change is
                // thrown away and the writer's next one is made under a fresh actor.
                if changed {
                    self.forget_write(true, by);
                }
            }
            _ => self
                .queue
                .retain(|queued| !matches!(queued, Queued::Plan { plan: p, .. } if *p == plan)),
        }
    }

    // ── outcomes ────────────────────────────────────────────────────────────────────────────

    pub fn hydrated(&mut self, call: CallId, outcome: Outcome<Materialized>) {
        if self.stopping.remove(&call) {
            return;
        }
        if !matches!(self.phase, Phase::Hydrating { call: c } if c == call) {
            return;
        }
        match outcome {
            Outcome::Done(found) => {
                self.retry.failures = 0;
                let mut doc = Automerge::new().with_actor(unwritten());
                let mut stuck = Stuck::default();
                let held_back = apply_found(&mut doc, &mut stuck, found.bundles, found.changes);
                if self.retire_held_back(&held_back) {
                    // a document that does not hold a writer's own stored change is not written
                    // to under that actor (law 12): another is asked for, and the tree is read
                    // again under it
                    self.phase = Phase::Cold;
                    self.ask_actor();
                    return;
                }
                if unservable(&doc, &found.blocked) {
                    // The tree moved on while this was read (`tree_changed` finds a hydration
                    // in flight and leaves it): the content that arrived may carry the keys it
                    // lacks, and nothing else would wake a parked document, so it reads again.
                    self.phase = if found.rev < self.known_rev {
                        Phase::Cold
                    } else {
                        Phase::Parked {
                            missing: found.blocked,
                        }
                    };
                    return;
                }
                self.known_rev = self.known_rev.max(found.rev);
                self.frontier_rev = self.frontier_rev.max(found.frontier.rev);
                self.frontier_epoch = self.frontier_epoch.max(found.frontier.epoch);
                // A revocation can retract changes after publication, without changing
                // the stored tree or key epoch. A matching revision alone would leave
                // followers waiting for heads absent from the rebuilt document.
                let heads = doc.get_heads();
                self.frontier = if self.frontier_rev >= found.rev
                    && !self.epoch_owed()
                    && found.frontier.heads == heads
                {
                    Frontier::Current
                } else {
                    Frontier::Stale
                };
                let mut live = Live {
                    doc,
                    stuck,
                    applied_rev: found.rev,
                    // what could not be read is blocked, as after a live read
                    // ([`Document::decrypted`]); `settle` turns a tree that moved on into a read
                    remote: if found.blocked.is_empty() {
                        Remote::UpToDate
                    } else {
                        Remote::Blocked {
                            refs: found.blocked,
                        }
                    },
                    withheld: found.withheld,
                    rebuild: false,
                    held_back,
                };
                settle(&mut live, self.known_rev);
                // A hydration is a document appearing, or reappearing after a park, a failed
                // write or an eviction. Its heads are news to whoever holds a handle unless
                // they are what was last announced (law 9). The origin is `Remote`: the
                // content came from the tree, not from a write of a handle that is waiting
                // for its own answer.
                if !self.handles.is_empty() && heads != self.told {
                    self.told.clone_from(&heads);
                    self.pending.push(Command::Notify {
                        origin: Origin::Remote,
                        heads,
                    });
                }
                self.phase = Phase::Live(Box::new(live));
            }
            Outcome::Failed => {
                self.phase = Phase::Cold;
                self.failed();
            }
            Outcome::Cancelled => self.phase = Phase::Cold,
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { .. } => unreachable!("only a commit goes stale"),
        }
    }

    pub fn decrypted(&mut self, call: CallId, outcome: Outcome<Materialized>) {
        if self.stopping.remove(&call) {
            return;
        }
        let Phase::Live(live) = &mut self.phase else {
            return;
        };
        if !matches!(live.remote, Remote::Applying { call: c } if c == call) {
            return;
        }
        match outcome {
            Outcome::Done(found) => {
                assert!(
                    found.rev >= live.applied_rev,
                    "reads of the tree never go back"
                );
                self.retry.failures = 0;
                let before = live.doc.get_heads();
                let held_back =
                    apply_found(&mut live.doc, &mut live.stuck, found.bundles, found.changes);
                // as a hydration's: the pump moves a writer to another actor once no write holds
                // the live document
                for (by, actor) in &self.actors {
                    if held_back.contains(actor) {
                        self.retire_actor.insert(*by);
                    }
                }
                live.held_back.extend(held_back);
                // A write holds the live document (it may be a plan's, waiting on other documents,
                // or a change that made nothing): it is not thrown away from under it.
                if matches!(self.writes, Writes::Idle) && unservable(&live.doc, &found.blocked) {
                    // the same rule as a hydration's: a document that has read nothing parks
                    let park = found.rev >= self.known_rev;
                    live.remote = Remote::Behind;
                    self.go_cold();
                    if park {
                        self.phase = Phase::Parked {
                            missing: found.blocked,
                        };
                    }
                    return;
                }
                live.applied_rev = found.rev;
                live.withheld = found.withheld;
                self.known_rev = self.known_rev.max(found.rev);
                // (a tree that moved on while this was read is asked again, blocked or not)
                live.remote = if self.known_rev > live.applied_rev {
                    Remote::Behind
                } else if !found.blocked.is_empty() {
                    Remote::Blocked {
                        refs: found.blocked,
                    }
                } else {
                    Remote::UpToDate
                };
                let heads = live.doc.get_heads();
                if matches!(self.frontier, Frontier::Current)
                    && (heads != before || live.applied_rev > self.frontier_rev)
                {
                    self.frontier = Frontier::Stale;
                }
                // While a write is in flight the heads include its uncommitted change, so
                // nobody is told; the write's end (or the hydration after its failure) tells.
                #[cfg(test)]
                let quiet = !matches!(self.writes, Writes::Idle)
                    && self.plant != Some(Plant::NotifyDuringWrite);
                #[cfg(not(test))]
                let quiet = !matches!(self.writes, Writes::Idle);
                if heads != before && !quiet {
                    self.told.clone_from(&heads);
                    self.pending.push(Command::Notify {
                        origin: Origin::Remote,
                        heads,
                    });
                }
            }
            Outcome::Failed => {
                live.remote = Remote::Behind;
                self.failed();
            }
            Outcome::Cancelled => live.remote = Remote::Behind,
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { .. } => unreachable!("only a commit goes stale"),
        }
    }

    pub fn encrypted(&mut self, call: CallId, outcome: Outcome<EncryptedBatch>) {
        if !matches!(self.writes, Writes::Encrypting { call: c, .. } if c == call) {
            return;
        }
        let Writes::Encrypting {
            ticket,
            built,
            attempts,
            ..
        } = std::mem::replace(&mut self.writes, Writes::Idle)
        else {
            unreachable!("matched above");
        };
        let enc = match outcome {
            Outcome::Done(enc) => enc,
            // keyhive refused the writer: nothing was applied, and retrying cannot help
            Outcome::Denied => {
                self.forget_write(false, built.by);
                self.end_write(ticket, built, Err(Rejected::Denied));
                return;
            }
            // (an encryption is never stale: only a commit checks an epoch)
            Outcome::Failed | Outcome::Cancelled | Outcome::Stale { .. } => {
                self.forget_write(false, built.by);
                self.end_write(ticket, built, Err(Rejected::Failed));
                return;
            }
        };
        let call = self.fresh_call();
        self.pending.push(Command::Commit {
            call,
            plan: Plan {
                batch: enc.clone(),
                frontier: built.frontier.clone(),
                if_epoch: Some(enc.epoch),
                heads: built.heads.clone(),
            },
        });
        self.writes = Writes::Committing {
            call,
            ticket,
            token: enc.token,
            built,
            attempts,
        };
    }

    pub fn committed(&mut self, call: CallId, outcome: Outcome<Landed>) {
        if !matches!(self.writes, Writes::Committing { call: c, .. } if c == call) {
            return;
        }
        let Writes::Committing {
            ticket,
            token,
            built,
            attempts,
            ..
        } = std::mem::replace(&mut self.writes, Writes::Idle)
        else {
            unreachable!("matched above");
        };
        match outcome {
            Outcome::Stale { .. } => self.stale(ticket, token, built, attempts),
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Done(landed) => {
                self.pending.push(Command::SettleEncrypt {
                    token,
                    applied: true,
                });
                self.land(built.frontier.as_ref(), landed);
                // the change is committed before the caller hears of it (law 3)
                self.end_write(ticket, built, Ok(()));
            }
            Outcome::Failed | Outcome::Cancelled => {
                self.pending.push(Command::SettleEncrypt {
                    token,
                    applied: false,
                });
                // a commit that failed may have landed: the writer's next change takes a fresh actor
                self.forget_write(true, built.by);
                self.end_write(ticket, built, Err(Rejected::Failed));
            }
        }
    }

    /// The commit found the document's epoch moved and wrote nothing: drop the preparation,
    /// encrypt the same change again under the new epoch, and commit again. The change stays in
    /// the live document, which stays held, so nothing else about the write changes.
    fn stale(&mut self, ticket: Ticket, token: u64, built: Built<O>, attempts: u32) {
        self.pending.push(Command::SettleEncrypt {
            token,
            applied: false,
        });
        #[cfg(test)]
        if self.plant == Some(Plant::ApplyOnStale) {
            let landed = match &self.phase {
                Phase::Live(live) => Landed {
                    rev: self.known_rev,
                    prior_rev: live.applied_rev,
                },
                _ => unreachable!("a write holds a live document"),
            };
            self.land(built.frontier.as_ref(), landed);
            self.end_write(ticket, built, Ok(()));
            return;
        }
        if attempts >= self.config.max_stale_retries {
            // the commit wrote nothing, so no actor is at risk: the change is just forgotten
            self.forget_write(false, built.by);
            self.end_write(ticket, built, Err(Rejected::Stale));
            return;
        }
        let call = self.fresh_call();
        self.pending.push(Command::PrepareEncrypt {
            call,
            by: built.by,
            changes: built.drafts.clone(),
        });
        self.writes = Writes::Encrypting {
            call,
            ticket,
            built,
            attempts: attempts + 1,
        };
    }

    /// A write of the queue ended with `result`: its ticket is answered, once, with the closure's
    /// output or the burst's acknowledgement, or with why it failed.
    fn end_write(&mut self, ticket: Ticket, built: Built<O>, result: Result<(), Rejected<O>>) {
        let ingest = built.out.is_none();
        self.answer(
            ticket,
            ingest,
            result.map(|()| Written {
                out: built.out,
                heads: built.heads,
            }),
        );
    }

    /// A [`Command::Cover`] ended: a checkpoint was written, none was due, or none could be
    /// written (a reader cannot). Which of them changes nothing here: the tree's revision moves
    /// if one was written, and the question is not asked again for this revision. A failed
    /// question is not retried on a ladder either; it is asked again when the tree or the epoch
    /// moves. Only a cancelled one is asked again, as it never reached the cipher.
    pub fn covered(&mut self, call: CallId, outcome: Outcome<()>) {
        if self.covering != Some(call) {
            return;
        }
        self.covering = None;
        match outcome {
            Outcome::Done(()) | Outcome::Failed => {}
            Outcome::Cancelled => self.covered = None,
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { .. } => unreachable!("only a commit goes stale"),
        }
    }

    pub fn published(&mut self, call: CallId, outcome: Outcome<()>) {
        let Frontier::Publishing {
            call: c,
            rev,
            epoch,
            heads,
        } = &self.frontier
        else {
            return;
        };
        if *c != call {
            return;
        }
        let (rev, epoch, heads) = (*rev, *epoch, heads.clone());
        match outcome {
            Outcome::Done(()) => {
                self.retry.failures = 0;
                self.frontier_rev = rev;
                self.frontier_epoch = self.frontier_epoch.max(epoch);
                // What was published is current only if the document is still exactly that: a
                // write may have started, remote content been applied, or the epoch moved, since
                // it was issued.
                let unchanged = !self.epoch_owed()
                    && matches!(
                        &self.phase,
                        Phase::Live(live)
                            if live.applied_rev == rev && live.doc.get_heads() == heads
                    );
                self.frontier = if unchanged {
                    Frontier::Current
                } else {
                    Frontier::Stale
                };
            }
            Outcome::Failed => {
                self.frontier = Frontier::Stale;
                self.failed();
            }
            Outcome::Cancelled => self.frontier = Frontier::Stale,
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { .. } => unreachable!("only a commit goes stale"),
        }
    }

    // ── shared transitions ──────────────────────────────────────────────────────────────────

    /// The change in the live document is now committed. `row` is the frontier row the commit
    /// carried, if it carried one: the store wrote it exactly if the tree was at its
    /// `if_prior_rev` before the batch.
    fn land(&mut self, row: Option<&FrontierRow>, landed: Landed) {
        let Phase::Live(live) = &mut self.phase else {
            unreachable!("a write holds a live document");
        };
        let wrote = row.map(|row| row.if_prior_rev) == Some(landed.prior_rev);
        #[cfg(test)]
        let wrote = if self.plant == Some(Plant::FrontierByCurrentRev) {
            row.is_some() && landed.prior_rev == live.applied_rev
        } else {
            wrote
        };
        // The tree held nothing this machine had not applied exactly when it was at the
        // revision applied (remote content may have been applied since the change was made).
        #[cfg(test)]
        let trust = self.plant == Some(Plant::TrustLandedRev);
        #[cfg(not(test))]
        let trust = false;
        let gap_free = trust || landed.prior_rev == live.applied_rev;
        self.known_rev = self.known_rev.max(landed.rev);
        if gap_free {
            live.applied_rev = live.applied_rev.max(landed.rev);
        }
        settle(live, self.known_rev);
        if wrote {
            self.frontier_rev = landed.rev;
            self.frontier_epoch = self
                .frontier_epoch
                .max(row.expect("a row was written").epoch);
            let applied = live.applied_rev == landed.rev;
            // (the fields, not `epoch_owed`: `live` borrows the phase)
            let owed = self.known_rev > 0 && self.epoch > self.frontier_epoch;
            self.frontier = if applied && !owed {
                Frontier::Current
            } else {
                Frontier::Stale
            };
        } else if matches!(self.frontier, Frontier::Current) {
            self.frontier = Frontier::Stale;
        }
        let heads = live.doc.get_heads();
        self.told.clone_from(&heads);
        self.pending.push(Command::Notify {
            origin: Origin::Local,
            heads,
        });
    }

    fn failed(&mut self) {
        self.retry.failures += 1;
        self.retry.arm = true;
    }
}

/// A document that is up to date, or blocked on keys, and finds the tree ahead is behind: what
/// is new may be readable, and nothing else would ask again. Nothing else moves here: `Behind`
/// also means "ask again" (keys arrived for blocked content), which only a decryption ends.
/// Whether a document that has applied what a read found has nothing to serve while content
/// lacks a key: it parks rather than serve an empty document a write could fork. With anything
/// readable it serves that and is blocked on the rest. A hydration and a live read share this.
fn unservable(doc: &Automerge, blocked: &[ContentRef]) -> bool {
    !blocked.is_empty() && doc.get_heads().is_empty()
}

/// The actor a live document carries before a write gives it its writer's: no change is ever made
/// under it, and a fixed value keeps the machine from taking randomness.
fn unwritten() -> ActorId {
    ActorId::from(&[0u8; 16][..])
}

fn settle(live: &mut Live, known_rev: Rev) {
    if matches!(live.remote, Remote::UpToDate | Remote::Blocked { .. })
        && known_rev > live.applied_rev
    {
        live.remote = Remote::Behind;
    }
}

/// Apply what a read found to `doc`, and keep in `stuck` whatever cannot be applied yet.
///
/// automerge queues a change whose dependencies are missing and applies it when they arrive, so
/// on a document that has content nothing needs keeping here. An *empty* document is the
/// exception: `load_incremental` on it replaces the document, which drops everything an earlier
/// change or bundle had queued in it. So while the document would still be empty after
/// everything given so far, all of it stays in `stuck` (and the document is reset, to hold no
/// half-applied queue), and every later call tries it all again together with what is new.
/// Bundles that start the document go first, then the changes, which may depend on them, then
/// the bundles that waited. Nothing is ever dropped: it leaves `stuck` once the document has
/// content, because from then on the document's own queue holds it.
///
/// Bundles were checked loadable by the driver, so a failure to load one is a bug.
///
/// Answers the actors of the changes that were given and are not in the document: each waits in
/// automerge's queue (or in `stuck`) behind a change that is withheld or whose key has not
/// arrived. A writer under such an actor must not write again, since its next change would take
/// the sequence number that change has (law 12): the caller moves it to another actor.
fn apply_found(
    doc: &mut Automerge,
    stuck: &mut Stuck,
    bundles: Vec<Vec<u8>>,
    changes: Vec<Change>,
) -> BTreeSet<ActorId> {
    stuck.bundles.extend(bundles);
    stuck.changes.extend(changes);
    if stuck.bundles.is_empty() && stuck.changes.is_empty() {
        return BTreeSet::new();
    }
    let actor = doc.get_actor().clone();
    let mut waiting = std::mem::take(&mut stuck.bundles);
    // bundles that can start an empty document, in as many passes as it takes
    while doc.get_heads().is_empty() && !waiting.is_empty() {
        let before = waiting.len();
        waiting = load_bundles(doc, waiting);
        if waiting.len() == before {
            break;
        }
    }
    let changes = std::mem::take(&mut stuck.changes);
    for change in &changes {
        // INSTR
        tracing::info!(
            seq = change.seq(),
            message = ?change.message(),
            hash = %change.hash(),
            "INSTR apply committed change"
        );
    }
    if let Err(error) = doc.apply_changes(changes.iter().cloned()) {
        // INSTR: which two changes share the (actor, seq): hashes, messages, times, dependencies
        let seen = |change: &Change| {
            format!(
                "{} actor {} seq {} msg {:?} time {} deps {:?}",
                change.hash(),
                change.actor_id(),
                change.seq(),
                change.message(),
                change.timestamp(),
                change.deps()
            )
        };
        let culprit = match &error {
            automerge::AutomergeError::DuplicateSeqNumber(_, culprit) => Some(culprit.clone()),
            _ => None,
        };
        let held: Vec<String> = doc
            .get_changes(&[])
            .iter()
            .filter(|held| {
                culprit
                    .as_ref()
                    .is_none_or(|culprit| held.actor_id() == culprit)
            })
            .map(seen)
            .collect();
        let incoming: Vec<String> = changes
            .iter()
            .filter(|incoming| {
                culprit
                    .as_ref()
                    .is_none_or(|culprit| incoming.actor_id() == culprit)
            })
            .map(seen)
            .collect();
        panic!(
            "committed changes apply: {error:?}; this machine's document is under {actor}; the document holds {held:#?}; incoming {incoming:#?}"
        );
    }
    let held_back: BTreeSet<ActorId> = changes
        .iter()
        .filter(|change| automerge::ReadDoc::get_change_by_hash(&*doc, &change.hash()).is_none())
        .map(|change| change.actor_id().clone())
        .collect();
    if doc.get_heads().is_empty() {
        // still nothing to stand on: keep it all, and drop the half-applied queue
        stuck.bundles = waiting;
        stuck.changes = changes;
        *doc = Automerge::new().with_actor(actor);
    } else {
        load_bundles(doc, waiting);
    }
    held_back
}

/// Load `bundles` into `doc`; those that left it empty are returned.
fn load_bundles(doc: &mut Automerge, bundles: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    let mut deferred = Vec::new();
    for bundle in bundles {
        doc.load_incremental(&bundle)
            .expect("a committed fragment loads");
        if doc.get_heads().is_empty() {
            deferred.push(bundle);
        }
    }
    deferred
}
