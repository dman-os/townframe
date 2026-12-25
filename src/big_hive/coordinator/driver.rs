//! The Write coordinator driver: one loop that owns the [`Coordinator`] machine and runs its
//! commands, the same pattern as the [Document driver](crate::document::driver) and sharing its
//! backend and its [`Cipher`]. It is how a write that spans documents becomes one transaction.
//!
//! The coordinator's commands go three ways:
//!
//! - **To Document loops**: `Prepare`, `Apply` and `Abort` are inputs to the named documents'
//!   loops, reached through [`Documents`], which the embedder (the Hub's driver) implements as its
//!   registry of running documents. A document answers `Prepare` with `Prepared`, which its loop
//!   sends back here ([`CoordinatorHandle::prepared`]). Nobody awaits another loop: the
//!   coordinator's loop only ever sends and is answered by an input.
//! - **To the Keyhive boundary**: `PrepareEncrypt` and `SettleEncrypt`, as calls on the
//!   [`Cipher`], through the same translation as the Document driver's
//!   ([`translate::encrypt`]).
//! - **To storage**: `Commit` carries every document's encrypted batch, and the driver runs the
//!   whole plan as one [`Backend::commit`], so its rows land together or not at all.
//!
//! The input channel is unbounded, as the Document driver's is, until the machines' windows are
//! measured (runtime doc, open question 3).
//!
//! The coordinator reads no clock and has no deadline, so the loop waits on inputs and call
//! outcomes only.
//!
//! # Encryptions across a stale retry
//!
//! A plan whose commit finds one document's epoch moved encrypts only that document again, and
//! commits the others' earlier encryptions a second time (coordinator law 8). The driver therefore
//! keeps what each encryption left ([`Extras`]) by token until the machine settles it, and a
//! commit *copies* it. (The Document driver, whose machine re-encrypts its own change, moves it.)
//!
//! # Laws
//!
//! The driver laws of the Document driver, for this machine: every command executes once, every
//! call's outcome is reported once (a cancelled call reports `Cancelled`), every submitted plan is
//! answered once, and every preparation is settled once (by the machine, or when the loop ends).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::calls::Aborts;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use futures::channel::oneshot;
use keyhive_core::principal::individual::id::IndividualId;

use super::Answer;
use super::CallId;
use super::Command;
use super::CommitStop;
use super::Config;
use super::Coordinator;
use super::DocChanges;
use super::DocId;
use super::DocRows;
use super::Entry;
use super::PlanKind;
use crate::backend::Backend;
use crate::cipher::Cipher;
use crate::cipher::PlanEntries;
use crate::cipher::PlanOp;
use crate::document::Draft;
use crate::document::EncryptedBatch;
use crate::document::Landed;
use crate::document::Outcome;
use crate::document::PlanId;
use crate::document::PlanPrepared;
use crate::document::Rejected;
use crate::document::Ticket;
use crate::document::driver::Input as DocumentInput;
use crate::executor::Rows;
use crate::executor::Verdict;
use crate::keyhive_driver::PlanStop;
use crate::translate;
use crate::translate::Extras;
use crate::translate::Unsealed;
use crate::translate::Write;

/// The registry of running Document loops, as the coordinator reaches them. A document of a plan
/// must have a running loop (the Hub starts them before a plan is submitted), so a document with
/// none is a bug and the implementation panics.
pub trait Documents<O> {
    fn send(&self, doc: DocId, input: DocumentInput<O>);
}

/// What reaches the coordinator's loop.
pub enum Input<O> {
    Submit {
        writes: Vec<Entry<O>>,
        /// A locked keyhive operation that commits in the plan's transaction (see
        /// [`PlanOp`]).
        op: Option<PlanOp>,
        /// The caller's own rows, written in the plan's transaction ([`Rows`]).
        rows: Option<Rows>,
        reply: oneshot::Sender<Answer<O>>,
    },
    /// A Document's answer to its `Prepare`.
    Prepared {
        doc: DocId,
        plan: crate::document::PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    },
}

/// The way into a running coordinator loop. Clones share it; the loop ends when the last drops.
pub struct CoordinatorHandle<O> {
    inputs: async_channel::Sender<Input<O>>,
}

impl<O> Clone for CoordinatorHandle<O> {
    fn clone(&self) -> Self {
        Self {
            inputs: self.inputs.clone(),
        }
    }
}

impl<O> CoordinatorHandle<O> {
    /// The handle and the loop, which the embedder spawns.
    pub fn start<B: Backend, C: Cipher, R: Documents<O>>(
        config: Config,
        clock: Clock,
        backend: Arc<B>,
        cipher: Arc<C>,
        documents: Arc<R>,
    ) -> (Self, impl Future<Output = ()> + use<B, C, R, O>) {
        let (inputs, receiver) = async_channel::unbounded();
        let driver = Driver {
            clock,
            backend,
            cipher,
            documents,
            machine: Coordinator::new(config),
            aborts: Aborts::default(),
            encryptions: BTreeMap::new(),
            tickets: BTreeMap::new(),
            ops: BTreeMap::new(),
            rows: BTreeMap::new(),
            next_ticket: 0,
        };
        (Self { inputs }, driver.run(receiver))
    }

    fn send(&self, input: Input<O>) {
        self.inputs
            .try_send(input)
            .expect("the coordinator loop outlives its handles");
    }

    /// Run `writes` (each document once, with its work and its writer) as one plan. Answered with each
    /// document's output once every change is committed, or with why nothing was.
    pub async fn submit(
        &self,
        writes: Vec<Entry<O>>,
        op: Option<PlanOp>,
        rows: Option<Rows>,
    ) -> Answer<O> {
        let (reply, answer) = oneshot::channel();
        self.send(Input::Submit {
            writes,
            op,
            rows,
            reply,
        });
        answer.await.expect("the loop answers every plan")
    }

    /// A Document's answer to its prepare: the Document driver's forwarding of `Prepared`.
    pub fn prepared(
        &self,
        doc: DocId,
        plan: crate::document::PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    ) {
        self.send(Input::Prepared { doc, plan, result });
    }
}

#[derive(Debug, Clone, Copy)]
enum Kind {
    Encrypt,
    Commit,
}

enum Call {
    Encrypt {
        doc: DocId,
        by: IndividualId,
        changes: Vec<Draft>,
    },
    Commit {
        writes: Vec<Write>,
        op: Option<Arc<PlanOp>>,
        rows: Option<Rows>,
    },
    /// A batch plan's commit, whose run encrypts the changes.
    CommitUnsealed {
        docs: Vec<DocChanges>,
        op: Arc<PlanOp>,
        rows: Option<Rows>,
    },
}

enum Done {
    Encrypted {
        call: CallId,
        outcome: Outcome<(EncryptedBatch, Box<Extras>)>,
    },
    Committed {
        call: CallId,
        outcome: Outcome<Vec<(DocId, Landed)>>,
    },
    /// A commit that stopped for a reason of its plan's own.
    CommitStopped {
        call: CallId,
        stop: CommitStop,
    },
    Cancelled {
        call: CallId,
        kind: Kind,
    },
}

/// The one function every call is run by, so the pool holds one future type.
async fn run_call<B: Backend, C: Cipher>(
    backend: Arc<B>,
    cipher: Arc<C>,
    call: CallId,
    what: Call,
) -> Done {
    match what {
        Call::Encrypt { doc, by, changes } => Done::Encrypted {
            call,
            outcome: translate::encrypt(&*cipher, doc, by, changes).await,
        },
        Call::Commit {
            writes,
            op: None,
            rows,
        } => match backend.commit(writes, rows).await {
            Ok(Verdict::RowsAborted) => Done::CommitStopped {
                call,
                stop: CommitStop::RowsAborted,
            },
            verdict => Done::Committed {
                call,
                outcome: translate::landed(verdict),
            },
        },
        Call::Commit {
            writes,
            op: Some(op),
            rows,
        } => {
            // the operation's own documents are not the plan's: the machine is told of the plan's
            let docs: BTreeSet<DocId> = writes.iter().map(|write| write.doc).collect();
            let outcome = match cipher
                .commit_plan(&op, PlanEntries::Sealed(writes), rows)
                .await
            {
                Ok(executed) => Outcome::Done(
                    executed
                        .landed()
                        .into_iter()
                        .filter(|(doc, _)| docs.contains(doc))
                        .collect(),
                ),
                Err(PlanStop::Stale(doc)) => Outcome::Stale { doc },
                Err(PlanStop::Draining) => Outcome::Failed,
                Err(PlanStop::Membership(_) | PlanStop::Denied(_)) => {
                    unreachable!("only a batch plan's run refuses a step or encrypts")
                }
                Err(PlanStop::Founding(at)) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::Founding(at),
                    };
                }
                Err(PlanStop::KeysUnavailable) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::KeysUnavailable,
                    };
                }
                Err(PlanStop::RowsAborted) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::RowsAborted,
                    };
                }
            };
            Done::Committed { call, outcome }
        }
        Call::CommitUnsealed { docs, op, rows } => {
            let wanted: BTreeSet<DocId> = docs.iter().map(|docs| docs.doc).collect();
            let Some(entries) = docs
                .into_iter()
                .map(
                    |DocChanges {
                         doc,
                         by,
                         changes,
                         frontier,
                         heads,
                     }| Unsealed::of(doc, by, changes, frontier, heads),
                )
                .collect::<Option<Vec<_>>>()
            else {
                // a change the commit format cannot hold (see `translate::encrypt`)
                return Done::Committed {
                    call,
                    outcome: Outcome::Failed,
                };
            };
            let outcome = match cipher
                .commit_plan(&op, PlanEntries::Unsealed(entries), rows)
                .await
            {
                Ok(executed) => Outcome::Done(
                    executed
                        .landed()
                        .into_iter()
                        .filter(|(doc, _)| wanted.contains(doc))
                        .collect(),
                ),
                Err(PlanStop::Stale(_)) => unreachable!("a batch plan validates no epoch"),
                Err(PlanStop::Draining) => Outcome::Failed,
                Err(PlanStop::KeysUnavailable) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::KeysUnavailable,
                    };
                }
                Err(PlanStop::Membership(at)) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::Membership(at),
                    };
                }
                Err(PlanStop::Founding(at)) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::Founding(at),
                    };
                }
                Err(PlanStop::Denied(doc)) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::Denied(doc),
                    };
                }
                Err(PlanStop::RowsAborted) => {
                    return Done::CommitStopped {
                        call,
                        stop: CommitStop::RowsAborted,
                    };
                }
            };
            Done::Committed { call, outcome }
        }
    }
}

struct Driver<B, C, R, O> {
    clock: Clock,
    backend: Arc<B>,
    cipher: Arc<C>,
    documents: Arc<R>,
    machine: Coordinator<O>,
    aborts: Aborts<CallId>,
    /// What encryptions left for their commits, by preparation token, until settled.
    encryptions: BTreeMap<u64, Box<Extras>>,
    tickets: BTreeMap<Ticket, (PlanId, oneshot::Sender<Answer<O>>)>,
    /// The keyhive operation of each plan that carries one, until the plan is answered: a plan
    /// that commits again after a stale epoch commits the same operation again.
    ops: BTreeMap<PlanId, Arc<PlanOp>>,
    /// The caller's rows of each plan that carries any, until the plan is answered.
    rows: BTreeMap<PlanId, Rows>,
    next_ticket: Ticket,
}

impl<B: Backend, C: Cipher, R: Documents<O>, O> Driver<B, C, R, O> {
    async fn run(mut self, inputs: async_channel::Receiver<Input<O>>) {
        let mut calls = Pool::default();
        loop {
            calls.extend(self.flush());
            let now = (self.clock)();
            match calls
                .wait(&inputs, std::future::pending::<Infallible>(), now, None)
                .await
            {
                Event::Done(done) => self.feed(done),
                Event::Input(Some(input)) => self.input(input),
                Event::Input(None) => break,
                Event::Extra(never) => match never {},
                Event::Timer => unreachable!("the coordinator has no deadline"),
            }
        }
        for token in std::mem::take(&mut self.encryptions).into_keys() {
            self.cipher.settle(token, false);
        }
    }

    fn input(&mut self, input: Input<O>) {
        match input {
            Input::Submit {
                writes,
                op,
                rows,
                reply,
            } => {
                self.next_ticket += 1;
                let kind = match &op {
                    None => PlanKind::Documents,
                    Some(PlanOp::Found(_)) => PlanKind::Founding,
                    Some(PlanOp::Batch(_)) => PlanKind::Batch,
                };
                let plan = self.machine.submit(self.next_ticket, writes, kind);
                if let Some(op) = op {
                    self.ops.insert(plan, Arc::new(op));
                }
                if let Some(rows) = rows {
                    self.rows.insert(plan, rows);
                }
                self.tickets.insert(self.next_ticket, (plan, reply));
            }
            Input::Prepared { doc, plan, result } => self.machine.prepared(doc, plan, result),
        }
    }

    fn feed(&mut self, done: Done) {
        match done {
            Done::Encrypted { call, outcome } => {
                self.aborts.finish(&call);
                let outcome = match outcome {
                    Outcome::Done((encrypted, extras)) => {
                        self.encryptions.insert(encrypted.token, extras);
                        Outcome::Done(encrypted)
                    }
                    Outcome::Failed => Outcome::Failed,
                    Outcome::Cancelled => Outcome::Cancelled,
                    Outcome::Denied => Outcome::Denied,
                    Outcome::Stale { doc } => Outcome::Stale { doc },
                };
                self.machine.encrypted(call, outcome);
            }
            Done::Committed { call, outcome } => {
                self.aborts.finish(&call);
                self.machine.committed(call, outcome);
            }
            Done::CommitStopped { call, stop } => {
                self.aborts.finish(&call);
                self.machine.commit_stopped(call, stop);
            }
            Done::Cancelled { call, kind } => {
                self.aborts.finish(&call);
                match kind {
                    Kind::Encrypt => self.machine.encrypted(call, Outcome::Cancelled),
                    Kind::Commit => self.machine.committed(call, Outcome::Cancelled),
                }
            }
        }
    }

    fn issue(
        &mut self,
        call: CallId,
        kind: Kind,
        what: Call,
    ) -> impl Future<Output = Done> + use<B, C, R, O> {
        let run = run_call(
            Arc::clone(&self.backend),
            Arc::clone(&self.cipher),
            call,
            what,
        );
        self.aborts.track(call, run, Done::Cancelled { call, kind })
    }

    fn flush(&mut self) -> Vec<impl Future<Output = Done> + use<B, C, R, O>> {
        let mut commands = Vec::new();
        self.machine.flush(&mut commands);
        let mut issued = Vec::new();
        for command in commands {
            match command {
                Command::Prepare {
                    doc,
                    by,
                    plan,
                    work,
                } => {
                    self.documents
                        .send(doc, DocumentInput::Prepare { plan, by, work });
                }
                Command::PrepareEncrypt {
                    call,
                    doc,
                    by,
                    changes,
                    ..
                } => {
                    issued.push(self.issue(call, Kind::Encrypt, Call::Encrypt { doc, by, changes }))
                }
                Command::Commit {
                    call, plan, rows, ..
                } => {
                    let writes = rows
                        .into_iter()
                        .map(
                            |DocRows {
                                 doc,
                                 batch,
                                 frontier,
                                 heads,
                                 if_epoch,
                             }| {
                                let extras = self
                                    .encryptions
                                    .get(&batch.token)
                                    .expect("a commit names an encryption this driver holds")
                                    .clone();
                                Write {
                                    doc,
                                    changes: Some((batch, extras)),
                                    frontier,
                                    if_epoch,
                                    applied: Some(heads),
                                }
                            },
                        )
                        .collect();
                    let op = self.ops.get(&plan).cloned();
                    let rows = self.rows.get(&plan).cloned();
                    issued.push(self.issue(call, Kind::Commit, Call::Commit { writes, op, rows }));
                }
                Command::CommitUnsealed { call, plan, docs } => {
                    let op = self
                        .ops
                        .get(&plan)
                        .cloned()
                        .expect("a batch plan carries its operation");
                    let rows = self.rows.get(&plan).cloned();
                    issued.push(self.issue(
                        call,
                        Kind::Commit,
                        Call::CommitUnsealed { docs, op, rows },
                    ));
                }
                Command::SettleEncrypt { token, applied } => {
                    self.encryptions.remove(&token);
                    self.cipher.settle(token, applied);
                }
                Command::Apply { doc, plan, landed } => {
                    self.documents
                        .send(doc, DocumentInput::Apply { plan, landed });
                }
                Command::Abort { doc, plan } => {
                    self.documents.send(doc, DocumentInput::Abort { plan });
                }
                Command::Cancel { call } => self.aborts.cancel(&call),
                Command::Reply { ticket, result } => {
                    let (plan, reply) = self
                        .tickets
                        .remove(&ticket)
                        .expect("a plan's answer names a plan that is waiting");
                    self.ops.remove(&plan);
                    self.rows.remove(&plan);
                    // a caller that stopped waiting needs no answer
                    reply.send(result).ok();
                }
            }
        }
        issued
    }
}
