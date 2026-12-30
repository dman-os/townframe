//! [`Document::flush`]: where queued work starts, the clock is read, and the machine's pending
//! commands leave.

use automerge::ReadDoc;
#[cfg(test)]
use automerge::transaction::CommitOptions;

use super::*;

impl<O> Document<O> {
    /// Start what the inputs since the last flush made possible, and take the commands.
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<O>>) {
        self.read_clock(now);
        self.pump();
        self.refuse_unserved_tries();
        self.start_cover();
        self.start_audit();
        self.tick_idle(now);
        out.append(&mut self.pending);
        #[cfg(test)]
        self.check();
    }

    /// When the driver should flush next: a backoff ending, or the idle deadline.
    pub fn next_due(&self) -> Option<Instant> {
        let idle = match self.idle {
            IdleClock::Counting(due) => Some(due),
            IdleClock::Busy | IdleClock::Reported => None,
        };
        [self.retry.until, idle].into_iter().flatten().min()
    }

    /// Whether the machine may be stopped without losing anything (law 7): no handle, no
    /// interest, nothing in flight, nothing held, and no catch-up left to do.
    pub fn evictable(&self) -> bool {
        self.handles.is_empty()
            && self.interest == 0
            && matches!(self.writes, Writes::Idle)
            && self.queue.is_empty()
            && self.reads.is_empty()
            && self.stopping.is_empty()
            && self.awaiting_actor.is_none()
            && self.retire_actor.is_empty()
            && self.covering.is_none()
            && !self.cover_due()
            && self.auditing.is_none()
            && !self.audit_pending()
            && self.pending.is_empty()
            && !matches!(self.frontier, Frontier::Publishing { .. })
            && !matches!(self.phase, Phase::Hydrating { .. })
            && !self.has_catch_up()
    }

    /// Whether a readable document still has remote content or a frontier to bring up to date.
    /// A parked or blocked document does not: it waits for keys, which the Hub wakes it for.
    /// The content a parked or blocked document waits on, for the Hub to park it by.
    pub fn missing(&self) -> &[ContentRef] {
        match &self.phase {
            Phase::Parked { missing } => missing,
            Phase::Live(live) => match &live.remote {
                Remote::Blocked { refs } => refs,
                _ => &[],
            },
            Phase::Cold | Phase::Hydrating { .. } => &[],
        }
    }

    /// Whether a readable document still has remote content or a frontier to bring up to date,
    /// or a frontier row in flight that has not landed: what the Hub's catch-up waits on. A
    /// parked or blocked document does not (see [`Document::missing`]).
    pub fn catching_up(&self) -> bool {
        self.readable
            && (self.has_catch_up() || matches!(self.frontier, Frontier::Publishing { .. }))
    }

    fn has_catch_up(&self) -> bool {
        if !self.readable {
            return false;
        }
        match &self.phase {
            Phase::Cold => self.publishes && matches!(self.frontier, Frontier::Stale),
            Phase::Live(live) if live.rebuild => true,
            Phase::Live(live) => match live.remote {
                Remote::Behind | Remote::Applying { .. } => true,
                Remote::UpToDate => self.publishes && matches!(self.frontier, Frontier::Stale),
                Remote::Blocked { .. } => false,
            },
            Phase::Hydrating { .. } => true,
            Phase::Parked { .. } => false,
        }
    }

    fn read_clock(&mut self, now: Instant) {
        if self.retry.arm {
            self.retry.arm = false;
            let steps = self.retry.failures.saturating_sub(1).min(16);
            let wait = self
                .config
                .min_backoff
                .saturating_mul(1 << steps)
                .min(self.config.max_backoff);
            self.retry.until = Some(now + wait);
        }
        if self.retry.until.is_some_and(|until| until <= now) {
            self.retry.until = None;
        }
    }

    fn tick_idle(&mut self, now: Instant) {
        if !self.evictable() {
            self.idle = IdleClock::Busy;
            return;
        }
        match self.idle {
            IdleClock::Busy => self.idle = IdleClock::Counting(now + self.config.idle_ttl),
            IdleClock::Counting(due) if due <= now => {
                self.idle = IdleClock::Reported;
                self.pending.push(Command::Evictable);
            }
            IdleClock::Counting(_) | IdleClock::Reported => {}
        }
    }

    pub(super) fn backing_off(&self) -> bool {
        self.retry.until.is_some()
    }

    /// Whether somebody needs the document in memory.
    pub(super) fn wanted(&self) -> bool {
        #[cfg(test)]
        if self.plant == Some(Plant::HydrateUnreadable) {
            return true;
        }
        self.readable
            && (!self.handles.is_empty()
                || self.interest > 0
                || !self.queue.is_empty()
                || !self.reads.is_empty()
                || (self.publishes && matches!(self.frontier, Frontier::Stale)))
    }

    fn pump(&mut self) {
        if !self.readable {
            self.refuse_waiting();
            self.drop_live_when_idle();
        }
        loop {
            // a live document that does not hold a change of a writer's actor is thrown away once
            // no write holds it, and hydrated again under another actor for that writer (one
            // writer at a time: the answer to the call is awaited before the next is asked)
            if !self.retire_actor.is_empty() && matches!(self.writes, Writes::Idle) {
                self.go_cold();
                self.ask_actor();
            }
            match &self.phase {
                Phase::Cold => {
                    // Hydration compares the rebuilt heads to the stored row. Do not
                    // let a publication replace that row after the snapshot is taken.
                    if self.wanted()
                        && !self.backing_off()
                        && self.awaiting_actor.is_none()
                        && !matches!(self.frontier, Frontier::Publishing { .. })
                    {
                        let call = self.fresh_call();
                        self.phase = Phase::Hydrating { call };
                        self.pending.push(Command::Hydrate { call });
                    }
                    return;
                }
                Phase::Hydrating { .. } => return,
                Phase::Parked { .. } => {
                    self.refuse_plans();
                    return;
                }
                Phase::Live(live) => {
                    // An audit found applied changes that no longer stand: hydrate again from
                    // storage, once no write holds the live document.
                    if live.rebuild && matches!(self.writes, Writes::Idle) {
                        self.go_cold();
                        continue;
                    }
                }
            }
            self.serve_reads();
            if !self.step_pipeline() {
                return;
            }
        }
    }

    /// Unreadable: nothing waiting can ever be served, so it is refused.
    fn refuse_waiting(&mut self) {
        for asked in std::mem::take(&mut self.reads) {
            self.reply(asked.ticket, Err(Rejected::Unreadable));
        }
        for queued in std::mem::take(&mut self.queue) {
            match queued {
                Queued::Write { ticket, work, .. } => self.answer(
                    ticket,
                    matches!(work, Work::Changes(_)),
                    Err(Rejected::Unreadable),
                ),
                Queued::Plan { plan, .. } => self.pending.push(Command::Prepared {
                    plan,
                    result: Err(Rejected::Unreadable),
                }),
            }
        }
    }

    /// A plan holds every document it has prepared until all are, so it cannot wait on keys
    /// that may never come: a parked document refuses to prepare. (Single writes wait.)
    fn refuse_plans(&mut self) {
        let (plans, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut self.queue)
            .into_iter()
            .partition(|queued| matches!(queued, Queued::Plan { .. }));
        self.queue = rest.into();
        for queued in plans {
            let Queued::Plan { plan, .. } = queued else {
                unreachable!("partitioned");
            };
            self.pending.push(Command::Prepared {
                plan,
                result: Err(Rejected::Parked),
            });
        }
    }

    fn drop_live_when_idle(&mut self) {
        let Phase::Live(live) = &self.phase else {
            return;
        };
        let idle = matches!(self.writes, Writes::Idle)
            && !matches!(live.remote, Remote::Applying { .. })
            && !matches!(self.frontier, Frontier::Publishing { .. });
        if idle {
            self.go_cold();
        }
    }

    /// A write ended without a commit: forget its change by throwing the live document away.
    /// Remote changes applied during the write were not announced, so the hydration that
    /// replaces the document tells the listeners (law 9).
    /// The commit of `by`'s change may have landed (`undecided`), so `by` takes another actor.
    pub(super) fn forget_write(&mut self, undecided: bool, by: IndividualId) {
        self.go_cold();
        #[cfg(test)]
        let ask = undecided && self.plant != Some(Plant::ReuseActor);
        #[cfg(not(test))]
        let ask = undecided;
        if ask {
            self.retire_actor.insert(by);
            self.ask_actor();
        }
    }

    /// Ask the Hub for another actor for a writer whose actor is to be replaced (law 12), unless
    /// a call for one is out (the others wait their turn in `retire_actor`).
    pub(super) fn ask_actor(&mut self) {
        if self.awaiting_actor.is_none()
            && let Some(by) = self.retire_actor.pop_first()
        {
            let call = self.fresh_call();
            self.awaiting_actor = Some((call, by));
            self.pending.push(Command::NewActor { call, by });
        }
    }

    /// Throw the live document away. It is hydrated again when somebody wants it, from
    /// committed state; this is how a failed write forgets its change.
    pub(super) fn go_cold(&mut self) {
        // a remote read in flight answers a document that is gone
        if let Phase::Live(live) = &mut self.phase
            && let Remote::Applying { call } = live.remote
        {
            self.stopping.insert(call);
            self.pending.push(Command::Cancel { call });
        }
        // Carry a positive audit across the loss of the live document, even after
        // a write landed a row with matching counters. A publication still out
        // settles itself as stale since there is no longer a live document.
        let rebuild = matches!(&self.phase, Phase::Live(live) if live.rebuild);
        self.phase = Phase::Cold;
        if (rebuild || self.frontier_behind()) && matches!(self.frontier, Frontier::Current) {
            self.frontier = Frontier::Stale;
        }
    }

    /// Serve the waiting reads, unless a write is in flight: the live document then holds a
    /// change that is not committed, and no reader may see it (law 1).
    fn serve_reads(&mut self) {
        #[cfg(test)]
        let held = self.plant != Some(Plant::ServeReadsDuringWrite);
        #[cfg(not(test))]
        let held = true;
        if held && !matches!(self.writes, Writes::Idle) {
            return;
        }
        let Phase::Live(live) = &mut self.phase else {
            unreachable!("reads are served from a live document");
        };
        for Asked { ticket, read, .. } in std::mem::take(&mut self.reads) {
            let result = match read {
                Read::Doc(op) => Ok(op(&live.doc)),
                Read::At { heads, op } => {
                    let unheld: Vec<ChangeHash> = heads
                        .iter()
                        .filter(|head| live.doc.get_change_meta_by_hash(head).is_none())
                        .copied()
                        .collect();
                    if unheld.is_empty() {
                        Ok(read_at(&mut live.doc, &heads, op))
                    } else {
                        Err(Rejected::UnknownHeads(unheld))
                    }
                }
            };
            self.pending.push(Command::Reply { ticket, result });
        }
    }

    /// The reads that do not wait and were not served by this flush's pump: the document is not
    /// readable now, so they are refused with the state it is in. (A read that waits is
    /// served by a later flush; one that does not would have held the caller on a hydration or a
    /// write, which is the point of asking without waiting.)
    fn refuse_unserved_tries(&mut self) {
        if self.reads.iter().all(|asked| asked.wait) {
            return;
        }
        let why = match &self.phase {
            Phase::Cold | Phase::Hydrating { .. } => NotYet::Hydrating,
            Phase::Parked { .. } => NotYet::Parked,
            Phase::Live(_) => NotYet::Writing,
        };
        let (waiting, tries): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.reads)
            .into_iter()
            .partition(|asked| asked.wait);
        self.reads = waiting;
        for asked in tries {
            self.reply(asked.ticket, Err(Rejected::NotYet(why)));
        }
    }

    /// Whether a prepared plan keeps the document from starting anything else (law 4).
    fn plan_holds(&self) -> bool {
        #[cfg(test)]
        return self.plant != Some(Plant::PlanDoesNotHold);
        #[cfg(not(test))]
        true
    }

    /// Start what can start on a live document. Remote materialization runs alongside a write.
    /// A write starts when none is in flight and no publication is out; the frontier is
    /// published only when no write is in flight and none is queued, since its heads would
    /// otherwise include an uncommitted change. The two never overlap, so the rows of the
    /// frontier are ordered by the machine itself and not by any driver: a plan's commit is
    /// run by the Write coordinator, not by this document's driver.
    /// Answers whether a write finished at once, so the next may start in the same flush.
    fn step_pipeline(&mut self) -> bool {
        let Phase::Live(live) = &self.phase else {
            unreachable!("the pipeline runs on a live document");
        };
        let writing = match self.writes {
            Writes::Idle => false,
            Writes::HeldForPlan { .. } => self.plan_holds(),
            Writes::Encrypting { .. } | Writes::Committing { .. } => true,
        };
        let publishing = matches!(self.frontier, Frontier::Publishing { .. });
        let applying = matches!(live.remote, Remote::Applying { .. });
        let behind = matches!(live.remote, Remote::Behind);
        let up_to_date = matches!(live.remote, Remote::UpToDate);
        let stale = matches!(self.frontier, Frontier::Stale);
        #[cfg(test)]
        let publish_while_writing = self.plant == Some(Plant::PublishDuringWrite);
        #[cfg(not(test))]
        let publish_while_writing = false;
        #[cfg(test)]
        if self.plant == Some(Plant::FrontierAhead) && behind && stale && !publishing && !writing {
            self.start_publish();
            return false;
        }
        if behind && !applying && self.readable && !self.backing_off() {
            self.start_decrypt();
        }
        #[cfg(test)]
        let write_while_publishing = self.plant == Some(Plant::WriteWhilePublishing);
        #[cfg(not(test))]
        let write_while_publishing = false;
        if !writing && (!publishing || write_while_publishing) && !self.queue.is_empty() {
            return self.start_write();
        }
        let idle = (!writing && self.queue.is_empty()) || publish_while_writing;
        if idle && up_to_date && stale && self.publishes && !publishing && !self.backing_off() {
            self.start_publish();
        }
        false
    }

    /// Whether the checkpoint question is worth asking now (GAP4, module docs): the document is
    /// live, readable and in the heads scope (a node asks only for the documents it materializes
    /// heads for, so a relay out of the scope never writes checkpoints), has applied everything the
    /// tree holds that it can read (a blocked read waits for keys, which a checkpoint cannot
    /// supply), holds no write (the tree is about to change under it), and has not asked about this
    /// revision under these keys. The rule itself (`uncovered_heads`) reads keyhive's operation
    /// graph and is the cipher's; this decides only when to ask.
    fn cover_due(&self) -> bool {
        let Phase::Live(live) = &self.phase else {
            return false;
        };
        self.readable
            && self.publishes
            && matches!(live.remote, Remote::UpToDate)
            && matches!(self.writes, Writes::Idle)
            && self.covered != Some(live.applied_rev)
    }

    /// Whether a keyhive move is still to be audited: asked once per move, of a live document
    /// (a document that is not live applied nothing, and what it hydrates next is judged afresh).
    fn audit_pending(&self) -> bool {
        self.audit_due && matches!(self.phase, Phase::Live(_))
    }

    fn start_audit(&mut self) {
        if self.auditing.is_some() || !self.audit_pending() {
            return;
        }
        self.audit_due = false;
        let call = self.fresh_call();
        self.auditing = Some(call);
        self.pending.push(Command::Audit { call });
    }

    fn start_cover(&mut self) {
        if self.covering.is_some() || !self.cover_due() {
            return;
        }
        let Phase::Live(live) = &self.phase else {
            unreachable!("a cover is due only for a live document");
        };
        self.covered = Some(live.applied_rev);
        let call = self.fresh_call();
        self.covering = Some(call);
        self.pending.push(Command::Cover { call });
    }

    fn start_decrypt(&mut self) {
        let call = self.fresh_call();
        let known_rev = self.known_rev;
        let Phase::Live(live) = &mut self.phase else {
            unreachable!("the pipeline runs on a live document");
        };
        live.remote = Remote::Applying { call };
        self.pending.push(Command::Decrypt {
            call,
            heads: live.doc.get_heads(),
            rev: known_rev,
        });
    }

    fn start_publish(&mut self) {
        let call = self.fresh_call();
        let Phase::Live(live) = &self.phase else {
            unreachable!("the pipeline runs on a live document");
        };
        let rev = live.applied_rev;
        #[cfg(test)]
        let rev = if self.plant == Some(Plant::FrontierAhead) {
            self.known_rev
        } else {
            rev
        };
        let heads = live.doc.get_heads();
        let epoch = self.epoch;
        self.pending.push(Command::PublishFrontier {
            call,
            heads: heads.clone(),
            rev,
            epoch,
        });
        self.frontier = Frontier::Publishing {
            call,
            rev,
            epoch,
            heads,
        };
    }

    /// Make the front of the queue on the live document and start its commit (or answer the
    /// plan). Answers `true` if the pipeline is free again: the write failed or changed nothing.
    fn start_write(&mut self) -> bool {
        #[cfg(test)]
        let lifo = self.plant == Some(Plant::LifoQueue);
        #[cfg(not(test))]
        let lifo = false;
        let at = if lifo { self.queue.len() - 1 } else { 0 };
        let (Queued::Write { by, .. } | Queued::Plan { by, .. }) = &self.queue[at];
        let by = *by;
        // A writer whose own change the live document was given and does not hold (it waits behind
        // a withheld one) takes another actor before it writes, as a read that finds this out
        // makes it ([`Document::retire_held_back`]), and the write waits for the hydration under
        // it. A writer is told so on its first write: its actor is not known before.
        let actor = self.actor_for(by);
        let Phase::Live(live) = &self.phase else {
            unreachable!("a write is made on a live document");
        };
        if live.held_back.contains(&actor) {
            self.retire_actor.insert(by);
            return true;
        }
        let next = self.queue.remove(at);
        match next.expect("a write is due") {
            Queued::Write { ticket, by, work } => {
                let ingest = matches!(work, Work::Changes(_));
                match self.build(by, work) {
                    Err(error) => {
                        self.answer(ticket, ingest, Err(error));
                        true
                    }
                    Ok(Drafted {
                        drafts, out, heads, ..
                    }) if drafts.is_empty() => {
                        self.answer(ticket, ingest, Ok(Written { out, heads }));
                        true
                    }
                    Ok(Drafted {
                        drafts,
                        frontier,
                        out,
                        heads,
                    }) => {
                        self.start_encrypt(ticket, by, drafts, frontier, out, heads);
                        false
                    }
                }
            }
            Queued::Plan { plan, by, work } => match self.build(by, work) {
                Err(error) => {
                    self.pending.push(Command::Prepared {
                        plan,
                        result: Err(error),
                    });
                    true
                }
                Ok(Drafted {
                    drafts,
                    frontier,
                    out,
                    heads,
                }) => {
                    let changed = !drafts.is_empty();
                    self.pending.push(Command::Prepared {
                        plan,
                        result: Ok(PlanPrepared {
                            changes: drafts,
                            frontier: frontier.clone(),
                            out,
                            heads,
                        }),
                    });
                    self.writes = Writes::HeldForPlan {
                        plan,
                        by,
                        frontier,
                        changed,
                    };
                    false
                }
            },
        }
    }

    /// The changes in `drafts` are made: send them, each with its fragment, for encryption as
    /// one batch, and wait for it.
    fn start_encrypt(
        &mut self,
        ticket: Ticket,
        by: IndividualId,
        drafts: Vec<Draft>,
        frontier: Option<FrontierRow>,
        out: Option<O>,
        heads: Vec<ChangeHash>,
    ) {
        let call = self.fresh_call();
        self.pending.push(Command::PrepareEncrypt {
            call,
            by,
            changes: drafts.clone(),
        });
        self.writes = Writes::Encrypting {
            call,
            ticket,
            built: Built {
                by,
                drafts,
                frontier,
                out,
                heads,
            },
            attempts: 0,
        };
    }

    /// Make the work on the live document: run the closure in a transaction and commit it, or
    /// apply the author's changes, and take the bytes of what changed. The change is in the live
    /// document from here until the write ends, which is why nothing may look at it.
    fn build(&mut self, by: IndividualId, work: Work<O>) -> Result<Drafted<O>, Rejected<O>> {
        let actor = self.actor_for(by);
        // A boundary change's fragment is taken from the live document right after the change is
        // applied, before the commit: the bundle goes through encryption with the change and
        // lands in the same transaction.
        let flaws = Fragmenting {
            depth: self.config.depth,
            #[cfg(test)]
            skip: self.plant == Some(Plant::DropFragment),
            #[cfg(test)]
            short: self.plant == Some(Plant::ShortFragment),
        };
        let Phase::Live(live) = &mut self.phase else {
            unreachable!("a write is made on a live document");
        };
        let (drafts, out): (Vec<Draft>, Option<O>) = match work {
            Work::Op(Edit {
                op,
                at,
                if_heads,
                commit,
            }) => {
                if let Some(expected) = if_heads {
                    expect_heads(&live.doc, &expected)?;
                }
                // one live document serves every writer: the change is made under `by`'s actor
                live.doc.set_actor(actor);
                let mut tx = match at {
                    None => live.doc.transaction(),
                    Some(heads) => {
                        let unheld: Vec<ChangeHash> = heads
                            .iter()
                            .filter(|head| live.doc.get_change_meta_by_hash(head).is_none())
                            .copied()
                            .collect();
                        #[cfg(test)]
                        let ignore = self.plant == Some(Plant::WriteAtUnheldHeads);
                        #[cfg(not(test))]
                        let ignore = false;
                        if !unheld.is_empty() && !ignore {
                            return Err(Rejected::UnknownHeads(unheld));
                        }
                        let mut current = live.doc.get_heads();
                        current.sort();
                        let mut wanted = heads.clone();
                        wanted.sort();
                        wanted.dedup();
                        // At the current heads a plain transaction is the same write, and
                        // automerge answers a transaction scoped to a clock with slower reads.
                        if wanted == current || !unheld.is_empty() {
                            live.doc.transaction()
                        } else {
                            live.doc
                                .transaction_at(PatchLog::null(), &heads)
                                .expect("a null patch log matches any document")
                        }
                    }
                };
                // a failed closure leaves `tx` to roll itself back
                let out = match op(&mut tx) {
                    Ok(out) => out,
                    Err(error) => {
                        #[cfg(test)]
                        if self.plant == Some(Plant::CommitFailedClosure) {
                            tx.commit();
                        }
                        return Err(match error {
                            OpError::Automerge(error) => Rejected::Op(error.to_string()),
                            OpError::Typed(typed) => Rejected::Aborted(typed),
                        });
                    }
                };
                #[cfg(test)]
                let commit = if self.plant == Some(Plant::DropCommitOptions) {
                    CommitOptions::default()
                } else {
                    commit
                };
                let (hash, _) = tx.commit_with(commit);
                let Some(hash) = hash else {
                    return Ok(Drafted {
                        drafts: Vec::new(),
                        frontier: None,
                        out: Some(out),
                        heads: live.doc.get_heads(),
                    });
                };
                // The change is looked up by the hash the commit returned: a write at heads is made
                // under an actor automerge derives from ours, so it is not our last local change.
                // The chunk form: automerge DEFLATEs a change over 256 bytes, and ciphertext cannot
                // be compressed afterwards. Its hash (the commit id) covers the uncompressed form.
                let mut change = live
                    .doc
                    .get_change_by_hash(&hash)
                    .expect("the change just made");
                let bytes = change.bytes().into_owned();
                (vec![flaws.draft(&live.doc, hash, bytes)], Some(out))
            }
            Work::Changes(changes) => {
                // Changes the document holds already are a no-op (a burst sent again).
                let fresh: Vec<Change> = changes
                    .into_iter()
                    .filter(|change| live.doc.get_change_meta_by_hash(&change.hash()).is_none())
                    .collect();
                if fresh.is_empty() {
                    return Ok(Drafted {
                        drafts: Vec::new(),
                        frontier: None,
                        out: None,
                        heads: live.doc.get_heads(),
                    });
                }
                // A change whose dependencies are neither held nor earlier in the burst cannot be
                // encrypted (keyhive holds no key for those predecessors) and automerge would only
                // queue it: refuse before anything is applied, so the document is untouched.
                let mut known: BTreeSet<ChangeHash> = BTreeSet::new();
                let mut missing: Vec<ChangeHash> = Vec::new();
                for change in &fresh {
                    for dep in change.deps() {
                        if !known.contains(dep) && live.doc.get_change_meta_by_hash(dep).is_none() {
                            missing.push(*dep);
                        }
                    }
                    known.insert(change.hash());
                }
                if !missing.is_empty() {
                    return Err(Rejected::MissingDependencies(missing));
                }
                // the chunk form, as for a closure's change
                // Each change is applied and its fragment taken before the next: the fragment of
                // a change is built from the document as it is after that change, in order, so
                // it may cover earlier changes of this burst (law 13).
                let mut drafts = Vec::with_capacity(fresh.len());
                for mut change in fresh {
                    // the chunk form, as for a closure's change
                    let bytes = change.bytes().into_owned();
                    let hash = change.hash();
                    live.doc
                        .apply_changes([change])
                        .expect("an author's change applies");
                    drafts.push(flaws.draft(&live.doc, hash, bytes));
                }
                (drafts, None)
            }
        };
        // A document that is behind or blocked has heads that are not the heads at a revision,
        // and one out of the heads scope publishes none, in its commits as anywhere.
        let frontier =
            (self.publishes && matches!(live.remote, Remote::UpToDate)).then(|| FrontierRow {
                heads: live.doc.get_heads(),
                if_prior_rev: live.applied_rev,
                epoch: self.epoch,
            });
        Ok(Drafted {
            drafts,
            frontier,
            out,
            heads: live.doc.get_heads(),
        })
    }
}

/// How a write turns a change it has made into a [`Draft`]: with the fragment the change heads, if
/// its hash is of a boundary depth under `depth`. In tests two planted bugs distort it.
#[derive(Clone, Copy)]
struct Fragmenting {
    depth: fn(CommitId) -> Depth,
    #[cfg(test)]
    skip: bool,
    #[cfg(test)]
    short: bool,
}

impl Fragmenting {
    /// The draft of the change `hash` ('bytes'), which is in `doc` already.
    fn draft(self, doc: &Automerge, hash: ChangeHash, bytes: Vec<u8>) -> Draft {
        #[cfg(test)]
        let (skip, short) = (self.skip, self.short);
        #[cfg(not(test))]
        let (skip, short) = (false, false);
        let fragment = if skip {
            None
        } else {
            self.bundle(doc, hash, short)
        };
        #[cfg(test)]
        if tracing::enabled!(target: "canary_history", tracing::Level::DEBUG) {
            let change = doc
                .get_change_by_hash(&hash)
                .expect("draft is in the document");
            tracing::debug!(target: "canary_history", %hash, message = ?change.message(), deps = ?change.deps(), boundary = fragment.is_some(), "draft");
        }
        Draft { bytes, fragment }
    }

    /// The fragment `head` heads in `doc`, if its hash is of a boundary depth: the
    /// members of the fragment (everything between `head` and the changes just outside it) as one
    /// automerge bundle.
    ///
    /// The fragment is `get_fragment`'s and its bundle is `bundle`'s, which is how `big_repo` built
    /// the fragments it stored; the members are in `doc` because `head` is, and automerge caches a
    /// fragment when its head is applied. The cost is the size of the fragment, paid once per
    /// boundary change (about one change in 256 at depth one, with deeper fragments rarer and larger).
    fn bundle(self, doc: &Automerge, head: ChangeHash, short: bool) -> Option<Bundle> {
        if !(self.depth)(CommitId::new(head.0)).is_boundary() {
            return None;
        }
        let fragment = doc
            .get_fragment(head)
            .expect("a change of the live document has its fragment");
        let members: BTreeSet<ChangeHash> = fragment.members.iter().copied().collect();
        // a planted bug bundles one member too few
        let bundled = fragment.members.into_iter().skip(usize::from(short));
        let bundle = doc
            .bundle(bundled)
            .expect("a fragment's members are in the document");
        // Verified before it is committed: a fragment that covers the wrong set of changes would let
        // minimization delete loose commits whose content no stored item holds anymore.
        let held: BTreeSet<ChangeHash> = bundle
            .to_changes()
            .expect("a bundle just made decodes")
            .iter()
            .map(Change::hash)
            .collect();
        assert_eq!(
            held, members,
            "a fragment's bundle holds exactly the fragment's members"
        );
        let bytes = bundle.bytes().to_vec();
        assert!(
            Automerge::new().load_incremental(&bytes).is_ok(),
            "a bundle just made loads"
        );
        Some(Bundle {
            boundary: fragment.boundary,
            checkpoints: fragment.checkpoints,
            bytes,
        })
    }
}

/// The drafts of a whole existing history, in causal order: what a document founded with this
/// history stores as its first commits. Each change is applied to a fresh document and its
/// fragment taken before the next, exactly as a burst of an author's changes is
/// ([`Work::Changes`]), because a fragment is built from the document as it is after its head
/// is applied and may cover the changes before it. Reading a boundary change's fragment out of
/// `history` itself would hand back a bundle of whatever that document cached when it was
/// loaded, which is no promise about this change's members.
pub(crate) fn drafts_of(history: &Automerge, depth: fn(CommitId) -> Depth) -> Vec<Draft> {
    let fragmenting = Fragmenting {
        depth,
        #[cfg(test)]
        skip: false,
        #[cfg(test)]
        short: false,
    };
    let changes = history.get_changes(&[]);
    let mut replay = Automerge::new();
    let mut drafts = Vec::with_capacity(changes.len());
    for mut change in changes {
        let bytes = change.bytes().into_owned();
        let hash = change.hash();
        replay
            .apply_changes([change])
            .expect("a change of a document applies to its own history in order");
        drafts.push(fragmenting.draft(&replay, hash, bytes));
    }
    drafts
}

/// Run `op` over `doc` as of `heads` and roll the transaction back, whatever `op` did. See
/// [`ReadAtOp`] on why the live document may be lent mutably for it.
fn read_at<O>(doc: &mut Automerge, heads: &[ChangeHash], op: ReadAtOp<O>) -> O {
    let mut wanted = heads.to_vec();
    wanted.sort();
    wanted.dedup();
    let mut current = doc.get_heads();
    current.sort();
    // At the current heads a plain transaction reads the same, and automerge answers a
    // transaction scoped to a clock with slower reads (as for a write at heads).
    let mut tx = if wanted == current {
        doc.transaction()
    } else {
        doc.transaction_at(PatchLog::null(), heads)
            .expect("a null patch log matches any document")
    };
    let out = op(&mut tx);
    tx.rollback();
    out
}

/// Whether two head sets are the same set: heads are a set of hashes, in no order.
fn same_heads(a: &[ChangeHash], b: &[ChangeHash]) -> bool {
    let (mut a, mut b) = (a.to_vec(), b.to_vec());
    a.sort();
    a.dedup();
    b.sort();
    b.dedup();
    a == b
}

/// Refuse a write that expects the live heads ([`Edit::if_heads`]) if the document has others.
/// This is judged here, against the live heads at the moment the write is applied, because the
/// machine is what serializes writes with remote content (law 1): a check in the caller's closure
/// would see only its transaction's heads, and one the caller makes before submitting races every
/// change applied between its read and this point.
fn expect_heads<O>(doc: &Automerge, expected: &[ChangeHash]) -> Result<(), Rejected<O>> {
    let live = doc.get_heads();
    if same_heads(expected, &live) {
        Ok(())
    } else {
        Err(Rejected::HeadsMoved { live })
    }
}
