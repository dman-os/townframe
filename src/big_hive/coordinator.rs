//! The Write coordinator: the one place a write that spans several documents is run, as a pure
//! state machine. A caller hands it changes for documents D1..Dn (each one a closure to run, or
//! changes an external author already built) and gets back either every document's change,
//! committed, or none of them. The [Document machine](crate::document) is what holds one
//! document; this machine is what makes N of them move together.
//!
//! # What it is, and what it is not
//!
//! Like the Document machine it is sans-IO: no awaits, no clock, no IO, no channels, no
//! locks. Every input is a method; everything it wants done leaves as a [`Command`] from the next
//! [`Coordinator::flush`]. (It reads no clock, because nothing in it waits for time: a plan waits
//! for other plans and for answers, never for a deadline. So `flush` takes no `now`, and there
//! is no `next_due`.) A driver owns it, forwards the commands to the Document machines, the
//! Keyhive boundary and storage, and reports each answer back through the input that names it.
//! The Keyhive boundary, the storage and the Hub are other pieces; their interface here is the
//! commands and inputs below, kept abstract.
//!
//! Every write enters the hive through one API,
//! [`HubHandle::submit`](crate::hub::driver::HubHandle::submit), which takes `(document, work)` for
//! N documents. A plan of one document is delegated by `submit` to the Document machine, which runs
//! the same protocol with n = 1 itself and batches a burst of writes to one document, so a
//! single-document write never pays this machine's extra round trips (the prepare, the prepared
//! answer, the apply and the reply), and it cannot join a deadlock cycle (one lock, and commits
//! serialize in SQLite regardless: `docs/scratch/big-hive-runtime.md`, line 470). This machine runs
//! the plans of two or more documents, and it
//! is the back end for every multi-document shape: a caller that locks
//! several documents on its own side (a `BigDocHandle`-level lock, not in any machine) and mutates
//! their live docs submits a plan of closures; a client that holds its own automerge document
//! and sends change bytes for several documents submits a plan of ingests. Both go down the same
//! path with the same laws, and the laws hold for n = 1 as well, which is how the machine is
//! simulated. A plan carries one batch per document: the changes of a document in a plan
//! (one for a closure, any number for an author's burst, in causal order) are encrypted as one
//! preparation, in order, so a change may name an earlier one of its batch as a predecessor
//! although no key of it is stored yet (see the Document machine's notes on batches). Two
//! batches of one document in one plan are still not possible: every encryption of a plan is
//! prepared before any of its commits lands, so the second could not find the first's keys.
//!
//! # The protocol, in order
//!
//! 1. **Admission.** [`Coordinator::submit`] queues a plan. A plan starts only when its
//!    documents are disjoint from those of every plan in flight, and a plan waits behind every
//!    earlier plan, queued or in flight, that shares a document with it: plans that share a
//!    document start in the order they were submitted. A plan that shares nothing with the plans
//!    ahead of it starts as soon as its documents are free, even past a plan that is blocked.
//!    Because this is the only place plans start, two plans that overlap can never wait on each
//!    other in a cycle. (A [`Config::max_plans`] window bounds how many are in flight, so the mailboxes
//!    around it have a known size.)
//! 2. **Prepare.** [`Command::Prepare`] goes to each Document, with the work. The Document runs
//!    it on its live document, answers with the change (its bytes and, for a boundary change, its
//!    fragment's bundle) and the frontier row the commit
//!    must carry, and holds itself until it is told the plan's fate. A Document that cannot
//!    prepare (it is parked on keys that have not arrived, or the node may not read it) refuses.
//! 3. **Encrypt.** [`Command::PrepareEncrypt`] goes to the Keyhive boundary for each document that
//!    changed. Encrypting changes no memory, and a prepared encryption that is not committed must
//!    be dropped: [`Command::SettleEncrypt`] says which.
//! 4. **Commit.** One [`Command::Commit`] carries the whole plan: for each document its encrypted
//!    change and its frontier row (with `if_prior_rev`). The driver runs it as one transaction,
//!    so the plan's rows land together or not at all, and answers with what each document's tree
//!    reported ([`Landed`]).
//! 5. **Release.** On a commit, each changed document gets [`Command::Apply`] with its `Landed`;
//!    on any failure each gets [`Command::Abort`]. A document that changed nothing is always
//!    aborted, which costs it nothing. [`Command::Reply`] answers the caller.
//!
//! **A plan may also carry a locked keyhive operation** (a founding or a membership batch), which the driver holds
//! beside the machine: the machine only knows what kind it is (`submit`'s [`PlanKind`]).
//! Such a plan commits even if every document turned out to change nothing, and its one commit
//! is the operation's locked run, which writes the plan's rows in the operation's transaction
//! (see the keyhive driver's docs, "A founding in a plan"). Everything else, the laws included,
//! is the same, except for a batch.
//!
//! **A membership batch plan skips Encrypting** ([`PlanKind::Batch`]). The batch moves the key
//! epoch of every document it touches (a revocation rotates the CGKA keys), so an encryption made
//! before the commit would always be under a stale epoch and every attempt would be refused; and
//! the commit's run holds the exclusive keyhive lock, so nothing else can move an epoch between
//! the run's own encryption (after the batch, under the epochs it produced) and its commit. The
//! plan goes from preparing to committing with the plain changes ([`Command::CommitUnsealed`]),
//! and has no tokens to settle and no stale retries.
//!
//! # The states of a plan
//!
//! `Queued`, then `Preparing` (waiting for every Document's answer), `Encrypting` (waiting for
//! every encryption), `Committing` (waiting for the one commit), then it is gone: committed and
//! applied, or aborted. There is no state that waits for the Documents after the release: the
//! commands to one Document arrive in the order they were issued, so an abort is always seen
//! before the next plan's prepare for that Document, and the machine never needs an answer.
//!
//! # Failure
//!
//! A refusal to prepare, a failed encryption or a failed commit aborts the whole plan and the
//! caller gets the reason ([`PlanError`]): the first refusal names its document. An abort is
//! clean: every Document that was sent a prepare and did not refuse gets exactly one
//! release, every prepared encryption is settled as not applied (including one that is still
//! in flight when the plan aborts; its answer, when it comes, is settled the same way), and
//! calls still out are cancelled. A commit that failed may have run all the same: the Documents
//! that are aborted after a commit was sent take a fresh actor (the Document machine does this
//! on every abort of a change), so they cannot collide with it.
//!
//! # Laws
//!
//! 1. **Documents in flight are disjoint.** No document is in two plans at once.
//! 2. **All or nothing.** A plan's changes (every change of every document's batch, a burst's
//!    included) are committed together by one commit, or none of them is: no commit carries a part of a plan, and a plan that fails is never partly
//!    committed.
//! 3. **Every prepared Document is released exactly once.** A Document that was sent a prepare
//!    and did not refuse gets exactly one of apply or abort, and never both. A Document that
//!    refused gets none, because it holds nothing.
//! 4. **Plans that share a document start in submission order.** A queued plan starts only
//!    after every plan submitted before it that names one of its documents has started. (Plans
//!    that share no document are unordered: one may start while an earlier one is blocked.)
//! 5. **A refusal aborts cleanly.** A refused prepare aborts the whole plan: nothing is
//!    committed, every other Document is released, and the caller is told which document
//!    refused.
//! 6. **One answer, one settlement.** Every plan is answered exactly once, and every prepared
//!    encryption is settled exactly once.
//! 7. **A stale commit applies nothing.** A commit that reports a document's key epoch moved
//!    wrote nothing, so no Document is applied; the stale encryption is settled as not applied.
//! 8. **A retry re-encrypts under the new epoch.** The next commit carries, for the stale
//!    document, the epoch of a new encryption answer, and the plan's documents stay held
//!    throughout. Only the stale document is encrypted again: each document's epoch is checked
//!    on its own at every commit, so the others' encryptions are still good unless their own
//!    epoch moved, which the next stale answer would say. Past the retry limit the plan aborts
//!    with [`PlanError::Stale`].
//! 9. **Only a plan's own documents' epochs matter.** The store checks the epochs of the plan's
//!    documents and no others: a membership change in an unrelated document never fails a plan.
//!    A stale answer that names a document outside the plan is a bug and panics.
//!
//! # Where its neighbours come in
//!
//! The Document machine's inputs [`prepare_work`](crate::document::Document::prepare_work),
//! `apply` and `abort` are the ends of this machine's commands, and its `Prepared` command is
//! this machine's [`Coordinator::prepared`]. The Keyhive boundary answers
//! [`Coordinator::encrypted`]; storage answers [`Coordinator::committed`]. The Hub does not
//! come into it: a plan names the documents it needs, and the Hub's job of starting their
//! Document machines is done before the plan is submitted.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use automerge::ChangeHash;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;

use crate::document::CallId;
use crate::document::Draft;
use crate::document::EncryptedBatch;
use crate::document::Epoch;
use crate::document::FrontierRow;
use crate::document::Landed;
use crate::document::Outcome;
use crate::document::PlanId;
use crate::document::PlanPrepared;
use crate::document::Rejected;
use crate::document::Ticket;
use crate::document::Work;
use crate::document::Written;

pub mod driver;
#[cfg(test)]
mod sim;
#[cfg(test)]
mod tests;

/// A document, as the Hub names it.
pub type DocId = u64;

#[derive(Debug, Clone)]
pub struct Config {
    /// The most plans in flight at once.
    pub max_plans: usize,
    /// How many times a plan whose commit found a document's epoch stale encrypts that document
    /// again before it is aborted with [`PlanError::Stale`].
    pub max_stale_retries: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_plans: 8,
            max_stale_retries: 3,
        }
    }
}

/// Why a plan did not commit. Nothing was changed.
///
/// `R` is what the caller's rows ([`Plan::with_rows`](crate::Plan::with_rows)) failed with:
/// the caller's own error in what [`write_docs`](crate::BigHive::write_docs) answers (`PlanError<E, E>`),
/// `()` inside the hive, where the coordinator knows only that they refused and the facade holds
/// the error, and [`Infallible`](std::convert::Infallible) in the answers of a write of one
/// document, which carries no rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError<O, R = ()> {
    /// A document could not prepare its part.
    Refused { doc: DocId, why: Rejected<O> },
    /// Keyhive refused to encrypt the change of `doc`: the writer may not write it.
    Denied { doc: DocId },
    /// Encrypting or committing failed.
    Failed,
    /// The key epoch of `doc` kept moving between encryption and commit, past the retry limit.
    Stale { doc: DocId },
    /// The plan's founding names a reservation whose document this hive already holds: the plan
    /// that founded it committed.
    AlreadyFounded,
    /// A document the plan names is not held by the hive (a handle opened before it arrived,
    /// which [`BigDocHandle::ready`](crate::BigDocHandle::ready) waits for). Refused before the
    /// plan took any lock, with nothing stored; the plan does not wait for the arrival, since
    /// it would wait holding the documents it names.
    Absent(DocumentId),
    /// The plan's keyhive run was refused for a reason of the acting individual's keys, not of
    /// any step or document of the plan: the embedder could not give its keys, or its signer
    /// refused to sign the run's prekey refill (a keystore that is locked or unreachable).
    /// Nothing was stored; the plan may be tried again once the keys are available.
    KeysUnavailable,
    /// Keyhive refused the plan's founding at position `at` among the documents the plan founds
    /// ([`Plan::found`](crate::Plan::found), in the order it was called; 0 for a plan that founds
    /// one): a root it does not know, a founder that cannot start the document's history ... The
    /// shared leaf `Refused` of the facade's errors ([`CreateError::Refused`](crate::CreateError),
    /// [`MembershipError::Refused`](crate::MembershipError)), not a failure of the hive. Nothing was
    /// stored: the groups and documents founded before it were undone with the rest, and the
    /// reservations the plan was given still hold their keys, to found again.
    Founding { at: usize },
    /// Keyhive refused the step of the plan's membership batch at position `at` among the steps the
    /// caller wrote (a group it could not found, a grant its author may not make, a revocation of
    /// a member that is not one ...). Nothing was stored: the steps before it were undone with the
    /// rest.
    Membership { at: usize },
    /// The plan's rows ([`Plan::with_rows`](crate::Plan::with_rows)) failed with the caller's own
    /// error, given back as it was. Nothing was stored.
    Rows(R),
}

impl<O, R> PlanError<O, R> {
    /// The same error with the caller's own failure ([`Rejected::Aborted`]) turned into another
    /// type.
    pub fn map_aborted<P>(self, convert: impl FnOnce(O) -> P) -> PlanError<P, R> {
        match self {
            PlanError::Refused { doc, why } => PlanError::Refused {
                doc,
                why: why.map_aborted(convert),
            },
            PlanError::Denied { doc } => PlanError::Denied { doc },
            PlanError::Failed => PlanError::Failed,
            PlanError::Stale { doc } => PlanError::Stale { doc },
            PlanError::AlreadyFounded => PlanError::AlreadyFounded,
            PlanError::Absent(document) => PlanError::Absent(document),
            PlanError::KeysUnavailable => PlanError::KeysUnavailable,
            PlanError::Founding { at } => PlanError::Founding { at },
            PlanError::Membership { at } => PlanError::Membership { at },
            PlanError::Rows(rows) => PlanError::Rows(rows),
        }
    }

    /// The same error with what the rows failed with turned into another type.
    pub fn map_rows<S>(self, convert: impl FnOnce(R) -> S) -> PlanError<O, S> {
        match self {
            PlanError::Refused { doc, why } => PlanError::Refused { doc, why },
            PlanError::Denied { doc } => PlanError::Denied { doc },
            PlanError::Failed => PlanError::Failed,
            PlanError::Stale { doc } => PlanError::Stale { doc },
            PlanError::AlreadyFounded => PlanError::AlreadyFounded,
            PlanError::Absent(document) => PlanError::Absent(document),
            PlanError::KeysUnavailable => PlanError::KeysUnavailable,
            PlanError::Founding { at } => PlanError::Founding { at },
            PlanError::Membership { at } => PlanError::Membership { at },
            PlanError::Rows(rows) => PlanError::Rows(convert(rows)),
        }
    }
}

/// Why a plan's commit stopped for a reason of the plan itself (not a failure of the store and
/// not a stale epoch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStop {
    /// The run was refused for a reason of the acting individual's keys.
    KeysUnavailable,
    /// Keyhive refused the founding at this position among the plan's foundings.
    Founding(usize),
    /// Keyhive refused the step of the plan's membership batch at this position.
    Membership(usize),
    /// Keyhive would not encrypt the plan's change of this document once the batch was applied.
    Denied(DocId),
    /// The caller's rows refused.
    RowsAborted,
}

/// A plan's answer: each document's output, in the order the plan named its documents, or why
/// nothing was committed.
pub type Answer<O> = Result<Vec<(DocId, Written<Option<O>>)>, PlanError<O>>;

/// One document's rows of a plan's commit, by kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocRows {
    pub doc: DocId,
    pub batch: EncryptedBatch,
    pub frontier: Option<FrontierRow>,
    /// The live document's heads with the plan's changes in them, as the Document prepared them:
    /// the content heads the commit records as keyhive's revocation watermark.
    pub heads: Vec<ChangeHash>,
    /// The store refuses the commit if this document's epoch is no longer this. Only the
    /// plan's own documents are checked.
    pub if_epoch: Option<Epoch>,
}

/// The locked keyhive operation a plan carries, which the driver holds beside the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanKind {
    /// None: the plan is documents only.
    Documents,
    /// A founding: the plan's documents are encrypted first ([`Stage::Encrypting`]) and the
    /// operation commits them in its own transaction. Founding moves no other document's epoch,
    /// so those encryptions stay good.
    Founding,
    /// A membership batch: the operation commits the plan's documents too, but encrypts them
    /// itself, after the batch, and the plan goes from preparing straight to committing, with
    /// no [`Stage::Encrypting`]. The batch moves the key epoch of every document it touches (a
    /// revocation rotates the CGKA keys), so an encryption made before the commit would always be
    /// under a stale epoch, and the commit's run holds the exclusive keyhive lock, so nothing
    /// else can move an epoch between its own encryption and its commit. No stale retry exists
    /// for such a plan.
    Batch,
}

/// One document of a plan: the work to do on it and the individual that does it. The plan names
/// each document once, and a plan's entries may be by different individuals: the work is made
/// under its writer's actor, and encrypted and judged as the writer.
pub struct Entry<O> {
    pub doc: DocId,
    pub by: IndividualId,
    pub work: Work<O>,
}

/// One document's changes of a [`PlanKind::Batch`] plan, which the commit's run encrypts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocChanges {
    pub doc: DocId,
    /// The individual that wrote the changes.
    pub by: IndividualId,
    pub changes: Vec<Draft>,
    pub frontier: Option<FrontierRow>,
    /// The live document's heads with the changes in them, as the Document prepared them.
    pub heads: Vec<ChangeHash>,
}

#[derive(Debug)]
pub enum Command<O> {
    /// Tell a Document machine to prepare `work` by `by` for `plan`.
    Prepare {
        doc: DocId,
        by: IndividualId,
        plan: PlanId,
        work: Work<O>,
    },
    /// Ask the Keyhive boundary to encrypt a document's batch of changes, in order.
    PrepareEncrypt {
        call: CallId,
        plan: PlanId,
        doc: DocId,
        by: IndividualId,
        changes: Vec<Draft>,
    },
    /// Commit every row of the plan in one transaction.
    Commit {
        call: CallId,
        plan: PlanId,
        rows: Vec<DocRows>,
    },
    /// Commit the plan's changes, which the commit's own run encrypts ([`PlanKind::Batch`]).
    CommitUnsealed {
        call: CallId,
        plan: PlanId,
        docs: Vec<DocChanges>,
    },
    /// The preparation `token` was committed (`applied`) or will not be.
    SettleEncrypt { token: u64, applied: bool },
    /// The plan committed: the Document applies it, with what its tree reported.
    Apply {
        doc: DocId,
        plan: PlanId,
        landed: Landed,
    },
    /// The plan did not commit (or this document changed nothing): release the Document.
    Abort { doc: DocId, plan: PlanId },
    /// Abort a call in flight. Its outcome is still reported.
    Cancel { call: CallId },
    /// The plan's answer: each document's output (`None` for an ingest and for a document that
    /// changed nothing), in the order the plan named its documents.
    Reply { ticket: Ticket, result: Answer<O> },
}

/// A plan the caller submitted, waiting to start.
struct Queued<O> {
    ticket: Ticket,
    plan: PlanId,
    writes: Vec<Entry<O>>,
    kind: PlanKind,
}

/// What a Document answered to its prepare.
struct Prepared<O> {
    /// The document's changes with their fragments, in order; empty if it changed nothing.
    changes: Vec<Draft>,
    frontier: Option<FrontierRow>,
    out: Option<O>,
    heads: Vec<ChangeHash>,
}

enum Stage<O> {
    /// Waiting for the Documents named in `waiting`.
    Preparing {
        waiting: BTreeSet<DocId>,
        prepared: BTreeMap<DocId, Prepared<O>>,
    },
    /// Waiting for the encryptions in `calls`.
    Encrypting {
        calls: BTreeMap<CallId, DocId>,
        prepared: BTreeMap<DocId, Prepared<O>>,
        encrypted: BTreeMap<DocId, EncryptedBatch>,
    },
    /// Waiting for the commit.
    Committing {
        call: CallId,
        prepared: BTreeMap<DocId, Prepared<O>>,
        encrypted: BTreeMap<DocId, EncryptedBatch>,
    },
}

struct Running<O> {
    ticket: Ticket,
    /// The plan's documents in the order it named them.
    docs: Vec<DocId>,
    /// Who writes each of them.
    writers: BTreeMap<DocId, IndividualId>,
    stage: Stage<O>,
    /// Encryptions repeated so far because the commit found an epoch stale.
    stale_retries: u32,
    /// The locked keyhive operation the plan commits in its transaction (the driver holds it): a
    /// plan with one commits even if every document turned out to change nothing.
    kind: PlanKind,
}

/// Bugs planted on purpose, to show the simulation catches them (see `tests`).
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plant {
    /// A plan starts although a document of it is in another plan (law 1).
    AdmitOverlapping,
    /// A plan starts ahead of an earlier one that shares a document with it (law 4).
    Overtake,
    /// A failed encryption still commits the plan's other rows (law 2).
    CommitDespiteFailure,
    /// An aborted plan leaves its prepared Documents held (laws 3 and 5).
    ForgetToAbort,
    /// An aborted plan forgets to settle its encryptions (law 6).
    ForgetToSettle,
    /// A commit found stale is applied as if it had landed (law 7).
    ApplyOnStale,
    /// The store checks the epoch of every document, not only the plan's (law 9). The machine
    /// is not at fault here: the simulation's store is, and the machine refuses its answer.
    CheckAllEpochs,
}

/// The machine.
pub struct Coordinator<O> {
    config: Config,
    next_plan: PlanId,
    next_call: CallId,
    queue: VecDeque<Queued<O>>,
    running: BTreeMap<PlanId, Running<O>>,
    /// The documents of the plans in flight.
    busy: BTreeSet<DocId>,
    /// Calls of plans that aborted: when one answers with an encryption, it is settled as not
    /// applied.
    orphans: BTreeSet<CallId>,
    pending: Vec<Command<O>>,
    #[cfg(test)]
    plant: Option<Plant>,
}

impl<O> Coordinator<O> {
    pub fn new(config: Config) -> Self {
        assert!(config.max_plans >= 1, "at least one plan in flight");
        Self {
            config,
            next_plan: 0,
            next_call: 0,
            queue: VecDeque::new(),
            running: BTreeMap::new(),
            busy: BTreeSet::new(),
            orphans: BTreeSet::new(),
            pending: Vec::new(),
            #[cfg(test)]
            plant: None,
        }
    }

    /// Queue a plan: `writes` names each document once, with its work and its writer. Answers
    /// the plan's id, which is how the Documents know it. The answer to the caller is
    /// [`Command::Reply`].
    pub fn submit(&mut self, ticket: Ticket, writes: Vec<Entry<O>>, kind: PlanKind) -> PlanId {
        assert!(
            !writes.is_empty() || kind != PlanKind::Documents,
            "a plan writes or carries a keyhive operation"
        );
        let docs: BTreeSet<_> = writes.iter().map(|entry| entry.doc).collect();
        assert_eq!(docs.len(), writes.len(), "a plan names a document once");
        self.next_plan += 1;
        let plan = self.next_plan;
        self.queue.push_back(Queued {
            ticket,
            plan,
            writes,
            kind,
        });
        plan
    }

    /// A Document's answer to its prepare ([`Command::Prepared`] of the Document machine). An
    /// answer for a plan that is no longer waiting for it changes nothing.
    pub fn prepared(
        &mut self,
        doc: DocId,
        plan: PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    ) {
        let Some(running) = self.running.get_mut(&plan) else {
            return;
        };
        let Stage::Preparing { waiting, prepared } = &mut running.stage else {
            return;
        };
        if !waiting.remove(&doc) {
            return;
        }
        match result {
            Ok(answer) => {
                prepared.insert(
                    doc,
                    Prepared {
                        changes: answer.changes,
                        frontier: answer.frontier,
                        out: answer.out,
                        heads: answer.heads,
                    },
                );
                if waiting.is_empty() {
                    self.encrypt(plan);
                }
            }
            Err(why) => self.abort(plan, PlanError::Refused { doc, why }, Some(doc)),
        }
    }

    /// The Keyhive boundary's answer to a [`Command::PrepareEncrypt`].
    pub fn encrypted(&mut self, call: CallId, outcome: Outcome<EncryptedBatch>) {
        if self.orphans.remove(&call) {
            // the plan is gone: a preparation made for it is dropped
            if let Outcome::Done(enc) = outcome {
                self.settle(enc.token, false);
            }
            return;
        }
        let Some((plan, doc)) =
            self.running
                .iter()
                .find_map(|(plan, running)| match &running.stage {
                    Stage::Encrypting { calls, .. } => calls.get(&call).map(|doc| (*plan, *doc)),
                    _ => None,
                })
        else {
            return;
        };
        let running = self.running.get_mut(&plan).expect("found above");
        let Stage::Encrypting {
            calls, encrypted, ..
        } = &mut running.stage
        else {
            unreachable!("found above");
        };
        calls.remove(&call);
        let all_in = calls.is_empty();
        match outcome {
            Outcome::Done(enc) => {
                encrypted.insert(doc, enc);
                if all_in {
                    self.commit(plan);
                }
            }
            // (an encryption is never stale: only a commit checks an epoch)
            Outcome::Failed | Outcome::Denied | Outcome::Cancelled | Outcome::Stale { .. } => {
                #[cfg(test)]
                if self.plant == Some(Plant::CommitDespiteFailure) {
                    if all_in && !encrypted.is_empty() {
                        self.commit(plan);
                    }
                    return;
                }
                // keyhive saying the writer may not write the document is the plan refused for it
                let error = if matches!(outcome, Outcome::Denied) {
                    PlanError::Denied { doc }
                } else {
                    PlanError::Failed
                };
                self.abort(plan, error, None);
            }
        }
    }

    /// A [`Command::Commit`] stopped for a reason of the plan's own, and wrote nothing.
    pub fn commit_stopped(&mut self, call: CallId, stop: CommitStop) {
        let Some(plan) = self
            .running
            .iter()
            .find_map(|(plan, running)| match &running.stage {
                Stage::Committing { call: c, .. } if *c == call => Some(*plan),
                _ => None,
            })
        else {
            return;
        };
        let error = match stop {
            CommitStop::KeysUnavailable => PlanError::KeysUnavailable,
            CommitStop::Founding(at) => PlanError::Founding { at },
            CommitStop::Membership(at) => PlanError::Membership { at },
            CommitStop::Denied(doc) => PlanError::Denied { doc },
            CommitStop::RowsAborted => PlanError::Rows(()),
        };
        self.abort(plan, error, None);
    }

    /// The storage's answer to a [`Command::Commit`]: what each document's tree reported.
    pub fn committed(&mut self, call: CallId, outcome: Outcome<Vec<(DocId, Landed)>>) {
        let Some(plan) = self
            .running
            .iter()
            .find_map(|(plan, running)| match &running.stage {
                Stage::Committing { call: c, .. } if *c == call => Some(*plan),
                _ => None,
            })
        else {
            return;
        };
        match outcome {
            Outcome::Done(landed) => self.release(plan, landed),
            Outcome::Failed | Outcome::Cancelled => self.abort(plan, PlanError::Failed, None),
            Outcome::Denied => unreachable!("only an encryption is denied"),
            Outcome::Stale { doc } => self.stale(plan, doc as DocId),
        }
    }

    /// The commit found `doc`'s epoch moved and wrote nothing. Encrypt that document again, under
    /// the new epoch, and commit again; the others keep their encryptions, because the store
    /// checks each document's own epoch again at the next commit, and the plan's documents stay
    /// held throughout. Past the retry limit the plan aborts.
    fn stale(&mut self, plan: PlanId, doc: DocId) {
        let running = self.running.get_mut(&plan).expect("a plan in flight");
        assert!(
            running.kind != PlanKind::Batch,
            "a batch plan's commit validates no epoch"
        );
        assert!(
            running.docs.contains(&doc),
            "a commit is stale only for a document of its plan (law 9)"
        );
        #[cfg(test)]
        if self.plant == Some(Plant::ApplyOnStale) {
            let Stage::Committing { encrypted, .. } = &running.stage else {
                unreachable!("a stale answer is to a commit");
            };
            let landed = encrypted
                .keys()
                .map(|doc| {
                    (
                        *doc,
                        Landed {
                            rev: 0,
                            prior_rev: 0,
                        },
                    )
                })
                .collect();
            self.release(plan, landed);
            return;
        }
        if running.stale_retries >= self.config.max_stale_retries {
            self.abort(plan, PlanError::Stale { doc }, None);
            return;
        }
        running.stale_retries += 1;
        let Stage::Committing {
            prepared,
            encrypted,
            ..
        } = &mut running.stage
        else {
            unreachable!("a stale answer is to a commit");
        };
        let (prepared, mut encrypted) = (std::mem::take(prepared), std::mem::take(encrypted));
        let stale = encrypted
            .remove(&doc)
            .expect("the stale document was encrypted");
        let changes = prepared[&doc].changes.clone();
        assert!(!changes.is_empty(), "an encrypted document changed");
        running.stage = Stage::Encrypting {
            calls: BTreeMap::new(),
            prepared,
            encrypted,
        };
        let call = self.fresh_call();
        let running = self.running.get_mut(&plan).expect("a plan in flight");
        let Stage::Encrypting { calls, .. } = &mut running.stage else {
            unreachable!("just set");
        };
        calls.insert(call, doc);
        let by = running.writers[&doc];
        self.pending.push(Command::SettleEncrypt {
            token: stale.token,
            applied: false,
        });
        self.pending.push(Command::PrepareEncrypt {
            call,
            plan,
            doc,
            by,
            changes,
        });
    }

    /// Start the plans that can start, and take the commands.
    pub fn flush(&mut self, out: &mut Vec<Command<O>>) {
        self.admit();
        out.append(&mut self.pending);
    }

    /// Whether nothing is queued or in flight, for a driver that is draining.
    pub fn is_idle(&self) -> bool {
        self.queue.is_empty() && self.running.is_empty() && self.orphans.is_empty()
    }

    fn fresh_call(&mut self) -> CallId {
        self.next_call += 1;
        self.next_call
    }

    fn settle(&mut self, token: u64, applied: bool) {
        self.pending.push(Command::SettleEncrypt { token, applied });
    }

    // ── the stages ──────────────────────────────────────────────────────────────────────────

    /// Start the plans that can start, within the window: one whose documents are free and that
    /// shares none with a plan ahead of it in the queue (which is blocked, or it would have
    /// started). Scanning the queue in order and remembering the documents of the plans passed
    /// over is what keeps plans that share a document in submission order.
    fn admit(&mut self) {
        #[cfg(test)]
        let overlap_ok = self.plant == Some(Plant::AdmitOverlapping);
        #[cfg(not(test))]
        let overlap_ok = false;
        #[cfg(test)]
        let overtake = self.plant == Some(Plant::Overtake);
        #[cfg(not(test))]
        let overtake = false;
        while self.running.len() < self.config.max_plans {
            let mut passed: BTreeSet<DocId> = BTreeSet::new();
            let mut found = None;
            for (at, queued) in self.queue.iter().enumerate() {
                let free = overlap_ok
                    || queued
                        .writes
                        .iter()
                        .all(|entry| !self.busy.contains(&entry.doc));
                let behind = queued
                    .writes
                    .iter()
                    .any(|entry| passed.contains(&entry.doc));
                if free && (!behind || overtake) {
                    found = Some(at);
                    break;
                }
                passed.extend(queued.writes.iter().map(|entry| entry.doc));
            }
            let Some(at) = found else {
                return;
            };
            let queued = self.queue.remove(at).expect("found above");
            self.start(queued);
        }
    }

    fn start(&mut self, queued: Queued<O>) {
        let Queued {
            ticket,
            plan,
            writes,
            kind,
        } = queued;
        let no_entries = writes.is_empty();
        let docs: Vec<DocId> = writes.iter().map(|entry| entry.doc).collect();
        let writers = writes.iter().map(|entry| (entry.doc, entry.by)).collect();
        self.busy.extend(docs.iter().copied());
        for Entry { doc, by, work } in writes {
            self.pending.push(Command::Prepare {
                doc,
                by,
                plan,
                work,
            });
        }
        self.running.insert(
            plan,
            Running {
                ticket,
                stage: Stage::Preparing {
                    waiting: docs.iter().copied().collect(),
                    prepared: BTreeMap::new(),
                },
                docs,
                writers,
                stale_retries: 0,
                kind,
            },
        );
        // a plan that only carries a keyhive operation (foundings with no entry) has nothing to
        // wait for
        if no_entries {
            self.encrypt(plan);
        }
    }

    /// Every Document has prepared: encrypt the changes, or finish at once if none changed.
    fn encrypt(&mut self, plan: PlanId) {
        let running = self.running.get_mut(&plan).expect("a plan in flight");
        let Stage::Preparing { prepared, .. } = &mut running.stage else {
            unreachable!("encrypting follows preparing");
        };
        let prepared = std::mem::take(prepared);
        let changed: Vec<(DocId, Vec<Draft>)> = running
            .docs
            .iter()
            .filter(|doc| !prepared[doc].changes.is_empty())
            .map(|doc| (*doc, prepared[doc].changes.clone()))
            .collect();
        if running.kind == PlanKind::Batch {
            // the commit's run encrypts the changes after its batch (see [`PlanKind::Batch`]), and
            // commits even if every document changed nothing
            let docs = running
                .docs
                .iter()
                .filter(|doc| !prepared[doc].changes.is_empty())
                .map(|doc| DocChanges {
                    doc: *doc,
                    by: running.writers[doc],
                    changes: prepared[doc].changes.clone(),
                    frontier: prepared[doc].frontier.clone(),
                    heads: prepared[doc].heads.clone(),
                })
                .collect();
            let call = self.fresh_call();
            let running = self.running.get_mut(&plan).expect("a plan in flight");
            running.stage = Stage::Committing {
                call,
                prepared,
                encrypted: BTreeMap::new(),
            };
            self.pending
                .push(Command::CommitUnsealed { call, plan, docs });
            return;
        }
        if changed.is_empty() {
            let keyhive_op = running.kind == PlanKind::Founding;
            running.stage = Stage::Encrypting {
                calls: BTreeMap::new(),
                prepared,
                encrypted: BTreeMap::new(),
            };
            if keyhive_op {
                // nothing to encrypt, but the operation is part of the plan: it commits alone
                self.commit(plan);
            } else {
                self.release(plan, vec![]);
            }
            return;
        }
        let mut calls = BTreeMap::new();
        for (doc, changes) in changed {
            let call = self.fresh_call();
            calls.insert(call, doc);
            let by = self.running[&plan].writers[&doc];
            self.pending.push(Command::PrepareEncrypt {
                call,
                plan,
                doc,
                by,
                changes,
            });
        }
        let running = self.running.get_mut(&plan).expect("a plan in flight");
        running.stage = Stage::Encrypting {
            calls,
            prepared,
            encrypted: BTreeMap::new(),
        };
    }

    /// Every change is encrypted: one commit for the whole plan.
    fn commit(&mut self, plan: PlanId) {
        let call = self.fresh_call();
        let running = self.running.get_mut(&plan).expect("a plan in flight");
        let Stage::Encrypting {
            prepared,
            encrypted,
            ..
        } = &mut running.stage
        else {
            unreachable!("committing follows encrypting");
        };
        let (prepared, encrypted) = (std::mem::take(prepared), std::mem::take(encrypted));
        let rows = running
            .docs
            .iter()
            .filter_map(|doc| {
                Some(DocRows {
                    doc: *doc,
                    batch: encrypted.get(doc)?.clone(),
                    frontier: prepared[doc].frontier.clone(),
                    heads: prepared[doc].heads.clone(),
                    if_epoch: Some(encrypted[doc].epoch),
                })
            })
            .collect();
        running.stage = Stage::Committing {
            call,
            prepared,
            encrypted,
        };
        self.pending.push(Command::Commit { call, plan, rows });
    }

    /// The plan committed (or changed nothing, with `landed` empty): apply to the documents
    /// that changed, release the ones that did not, settle the encryptions, answer the caller.
    fn release(&mut self, plan: PlanId, landed: Vec<(DocId, Landed)>) {
        let running = self.running.remove(&plan).expect("a plan in flight");
        let (prepared, encrypted) = match running.stage {
            Stage::Committing {
                prepared,
                encrypted,
                ..
            } => (prepared, encrypted),
            Stage::Encrypting {
                prepared,
                encrypted,
                ..
            } => (prepared, encrypted),
            Stage::Preparing { .. } => unreachable!("a plan is released after it has prepared"),
        };
        // a batch plan's documents are encrypted by its commit, so what it wrote is what changed
        let wrote = if running.kind == PlanKind::Batch {
            prepared
                .values()
                .filter(|prepared| !prepared.changes.is_empty())
                .count()
        } else {
            encrypted.len()
        };
        assert_eq!(landed.len(), wrote, "a commit reports each of its rows");
        let mut landed: BTreeMap<DocId, Landed> = landed.into_iter().collect();
        for doc in &running.docs {
            self.busy.remove(doc);
            match landed.remove(doc) {
                Some(landed) => self.pending.push(Command::Apply {
                    doc: *doc,
                    plan,
                    landed,
                }),
                None => self.pending.push(Command::Abort { doc: *doc, plan }),
            }
        }
        for enc in encrypted.values() {
            self.settle(enc.token, true);
        }
        let mut prepared = prepared;
        let outs = running
            .docs
            .iter()
            .map(|doc| {
                let prepared = prepared
                    .get_mut(doc)
                    .expect("every document of a plan prepared");
                let written = Written {
                    out: prepared.out.take(),
                    heads: std::mem::take(&mut prepared.heads),
                };
                (*doc, written)
            })
            .collect();
        self.pending.push(Command::Reply {
            ticket: running.ticket,
            result: Ok(outs),
        });
    }

    /// The plan did not commit: release every Document that holds something, settle every
    /// encryption, cancel the calls still out and answer the caller. `refused` is the document
    /// that refused, which holds nothing.
    fn abort(&mut self, plan: PlanId, error: PlanError<O>, refused: Option<DocId>) {
        let running = self.running.remove(&plan).expect("a plan in flight");
        // (a commit that failed has reported, and an encryption that failed was removed)
        let (calls, encrypted) = match running.stage {
            Stage::Preparing { .. } => (BTreeMap::new(), BTreeMap::new()),
            Stage::Encrypting {
                calls, encrypted, ..
            } => (calls, encrypted),
            Stage::Committing { encrypted, .. } => (BTreeMap::new(), encrypted),
        };
        #[cfg(test)]
        let leave_held = self.plant == Some(Plant::ForgetToAbort);
        #[cfg(not(test))]
        let leave_held = false;
        #[cfg(test)]
        let skip_settle = self.plant == Some(Plant::ForgetToSettle);
        #[cfg(not(test))]
        let skip_settle = false;
        for doc in &running.docs {
            self.busy.remove(doc);
            if Some(*doc) != refused && !leave_held {
                self.pending.push(Command::Abort { doc: *doc, plan });
            }
        }
        if !skip_settle {
            for enc in encrypted.values() {
                self.settle(enc.token, false);
            }
        }
        for call in calls.into_keys() {
            self.orphans.insert(call);
            self.pending.push(Command::Cancel { call });
        }
        self.pending.push(Command::Reply {
            ticket: running.ticket,
            result: Err(error),
        });
    }
}
