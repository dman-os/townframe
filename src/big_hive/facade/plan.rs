//! A write of several documents at once ([`Plan`]): every entry commits, or none does.
//!
//! # What it is
//!
//! A [`Plan`] collects one entry per document: a closure that mutates the document's live
//! automerge document ([`Plan::edit`]) or changes an external author built ([`Plan::ingest`]).
//! [`BigHive::write_docs`] hands it to [`HubHandle::submit`](crate::hub::driver::HubHandle::submit)
//! with every entry, and the Write coordinator ([`crate::coordinator`]) prepares all of them,
//! encrypts all of them and commits all of them in one SQLite transaction, or commits none. It is
//! the same path every single-document write takes with N = 1; there is no second one. N is
//! usually two or three and may be some tens: a plan prepares and encrypts its documents
//! together, so its cost is that of N writes, with one commit.
//!
//! # Acting individuals
//!
//! A document of a plan is named by the handle it was opened through, and a handle is a view of
//! one individual ([`BigDocHandle::individual`]). Each entry is written as its own view's
//! individual, under that individual's signature, keys and actor, so one plan may carry entries
//! of several individuals of the hive. The write gate judges each entry on its own
//! ([`Catalog::writable`](crate::hub::catalog)), and one the acting individual may not write
//! refuses the whole plan ([`PlanError::Denied`]) before anything is prepared or stored.
//!
//! # Locking
//!
//! There is no lock on the caller's side. The coordinator starts a plan only when its documents
//! are disjoint from every plan in flight and starts plans that share a document in submission
//! order (coordinator laws 1 and 4), and that is the only place a plan starts, so two plans over
//! overlapping documents can never wait on each other in a cycle, whatever order their entries
//! name the documents in. (A caller that locked N handles in some order itself would be adding a
//! second way to deadlock, not removing one.)
//!
//! # Founding in a plan
//!
//! [`Plan::found`] adds one document's founding to the plan: it commits in the plan's own
//! SQLite transaction, so the document exists with all its content exactly when every entry
//! committed. Creating a document and granting at birth is one founding already (its
//! `parents` sign the admin root edges in it). The founding is a locked keyhive operation: the
//! plan's entries are prepared and encrypted as for any plan, then the operation takes the
//! exclusive keyhive lock and writes the plan's rows into its transaction (lock order: keyhive,
//! then documents). Founding moves no other document's key epoch, so the entries keep their
//! encryptions. Membership changes on existing principals are not part of a plan; they run as
//! their own operation.
//!
//! # The caller's rows in a plan
//!
//! [`Plan::with_rows`] adds a closure of SQL on the plan's own commit transaction, run after the
//! plan's checks and rows and before COMMIT, so the caller's own rows (an index of the documents
//! it writes, a ledger of the plan) commit with the plan or not at all. An error from it aborts
//! the whole plan ([`PlanError::Rows`], with the caller's error as it was). It holds the hive's
//! single writer, so it is SQL on the given transaction and nothing else; it is `Fn` because the
//! plan may be committed again after a key epoch moved; and it touches the caller's tables only,
//! in the same database. The method's docs state each of these where the caller reads them.
//!
//! # A document the hive does not hold
//!
//! A handle may be opened before its document arrives ([`BigHive::get_doc`]). Naming one in a
//! plan is not an error of the caller's but a state of the world, so the plan is refused with
//! [`PlanError::Absent`] (naming the document), before it takes any lock or prepares anything,
//! and nothing is stored. The plan does not wait for the arrival: it would wait holding the other
//! documents it names. A caller that wants the document in its plan waits for it first
//! ([`BigDocHandle::ready`]) and builds the plan after. A handle whose document arrived and that
//! has not been used since needs no such wait: the plan finds the document when it is written.
//!
//! # What a plan may not name
//!
//! A document once: two entries for one document, or for two views of one document (they share
//! a tree, and their encryptions are prepared before either commits, so the second could not find
//! the first's keys), are a programming error and panic when the second is added.

use std::convert::Infallible;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::Mutex;

use keyhive_core::principal::document::id::DocumentId;
use sqlite_rs::SqliteDb;

use super::BigDocHandle;
use super::BigHive;
use super::CreateError;
use super::DocEdit;
use super::DocReservation;
use super::NewDoc;
use super::Output;
use crate::cipher::Foundation;
use crate::cipher::PlanOp;
use crate::coordinator::DocId;
use crate::coordinator::PlanError;
use crate::document::Work;
use crate::executor::Rows;
use crate::hub::driver::Spawn as _;
use crate::translate::Genesis;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::depth::DepthMetric;

/// Where the output of one entry of a plan is, once the plan committed: what the entry's closure
/// answered with ([`PlanOutputs::take`]).
#[derive(Debug)]
pub struct Slot<R> {
    at: usize,
    answers: PhantomData<fn() -> R>,
}

/// The entries of a write of several documents, built by the caller and committed together by
/// [`BigHive::write_docs`]. `E` is the one failure of the caller's own that any closure of the
/// plan may give ([`OpError::Typed`](crate::document::OpError::Typed)).
pub struct Plan<D: SqliteDb, E = Infallible> {
    hive: Arc<BigHive<D>>,
    /// The entries, in the order they were added.
    writes: Vec<(Target, Work<Output>)>,
    /// The document each entry is of, to refuse a second entry for it.
    documents: Vec<DocumentId>,
    /// The document the plan founds in its transaction, if any.
    founding: Option<Founding>,
    /// The caller's own rows, written in the plan's transaction ([`Plan::with_rows`]).
    rows: Option<PlanRows<D, E>>,
    failure: PhantomData<fn() -> E>,
}

/// The caller's rows of a plan and the error they last gave: the machines carry the first
/// erased, and a refusal of it is answered with the second ([`PlanError::Rows`]).
struct PlanRows<D: SqliteDb, E> {
    rows: Rows,
    /// What the closure failed with in the last run, taken when the plan answers.
    failure: Arc<Mutex<Option<E>>>,
    database: PhantomData<fn() -> D>,
}

impl<D: SqliteDb, E: Send + 'static> Plan<D, E> {
    /// A plan with no entries, of documents of `hive`.
    pub fn new(hive: &Arc<BigHive<D>>) -> Self {
        Self {
            hive: Arc::clone(hive),
            writes: Vec::new(),
            documents: Vec::new(),
            founding: None,
            rows: None,
            failure: PhantomData,
        }
    }

    /// Also run `rows` inside the plan's own commit transaction: after the plan's checks (every
    /// document's epoch, the founding's keyhive rules) and every row of the plan, and before
    /// COMMIT. Its writes commit with the plan or go with its rollback, and an `Err` from it
    /// aborts the whole plan: no document changes, no founding, none of its rows, and
    /// [`write_docs`](BigHive::write_docs) answers [`PlanError::Rows`] with the error as it was.
    ///
    /// What the closure may do, and what it is held to:
    /// - **Only SQL on the transaction it is given**, awaited in place: it holds the hive's single
    ///   writer, so anything else it waits for (a lock, a channel, the network, another of the
    ///   hive's calls) stalls every write of the hive, and a call into the hive that needs the
    ///   writer waits for it for ever.
    /// - **Re-runnable**: it is `Fn`, and it runs again on every attempt that reaches COMMIT; an
    ///   attempt that finds a document's key epoch moved stops before it (the plan is then
    ///   encrypted again and committed again). A closure of an attempt that then fails is rolled
    ///   back with its transaction, so only the attempt that commits leaves its rows.
    /// - **The caller's own tables only**, in the same database the hive runs on
    ///   (`node.sqlite`): never the hive's own tables, which the plan has just written in this
    ///   transaction and which a statement of the closure could corrupt.
    ///
    /// At most one per plan: a second call replaces the first.
    pub fn with_rows<F>(&mut self, rows: F)
    where
        F: for<'a> Fn(&'a D::Write) -> BoxFuture<'a, Result<(), E>> + Send + Sync + 'static,
    {
        let failure = Arc::new(Mutex::new(None));
        let keep = Arc::clone(&failure);
        let rows = Rows::new::<D>(move |tx| {
            let attempt = rows(tx);
            let keep = Arc::clone(&keep);
            Box::pin(async move {
                attempt.await.map_err(|error| {
                    *keep.lock().expect("never held across a panic") = Some(error);
                })
            })
        });
        self.rows = Some(PlanRows {
            rows,
            failure,
            database: PhantomData,
        });
    }

    /// An entry that makes `edit` on the live document of `handle` as its individual, and answers
    /// with the closure's output in the returned slot. A handle whose document the hive does not
    /// hold makes [`BigHive::write_docs`] answer [`PlanError::Absent`] (see the
    /// [module docs](self)).
    pub fn edit<R: Send + 'static>(
        &mut self,
        handle: &BigDocHandle<D>,
        edit: DocEdit<R, E>,
    ) -> Slot<R> {
        self.push(handle, Work::Op(edit.erase()))
    }

    /// An entry that commits changes an external author built on a document of their own, as
    /// [`BigDocHandle::ingest`] does for one document. A handle whose document the hive does not
    /// hold makes [`BigHive::write_docs`] answer [`PlanError::Absent`].
    pub fn ingest(&mut self, handle: &BigDocHandle<D>, changes: Vec<automerge::Change>) {
        self.push::<()>(handle, Work::Changes(changes));
    }

    /// Also found a document in the plan's transaction: as `by`, with `new`'s parents as admins
    /// (so creating a document and granting its group is one founding) and its content as its
    /// first history. The document exists, with all its content, exactly when every entry of the
    /// plan committed. At most one per plan, and it needs at least one entry besides.
    ///
    /// Answers the identity the document will have, which the caller may put into the plan's
    /// closures (`new`'s reservation, or a fresh one).
    ///
    /// It commits as part of a locked keyhive operation: the exclusive keyhive lock is taken
    /// first, then the plan's documents are already held. Founding a document moves no other
    /// document's key epoch, so the entries are encrypted under their own current epochs. A
    /// reservation whose document this hive already holds is
    /// [`PlanError::AlreadyFounded`]: the plan that founded it committed.
    pub fn found(&mut self, by: IndividualId, new: NewDoc) -> Result<DocumentId, CreateError> {
        assert!(
            self.founding.is_none(),
            "a plan founds at most one document"
        );
        let NewDoc {
            parents,
            content,
            reservation,
        } = new;
        let reservation = reservation.unwrap_or_else(|| self.hive.reserve_doc());
        let genesis = content
            .map(|history| {
                Genesis::of(&history, |id| CountLeadingZeroBytes.to_depth(id))
                    .ok_or(CreateError::Unstorable)
            })
            .transpose()?;
        let id = reservation.id();
        self.founding = Some(Founding {
            by,
            reservation,
            parents,
            genesis,
        });
        Ok(id)
    }

    fn push<R>(&mut self, handle: &BigDocHandle<D>, work: Work<Output>) -> Slot<R> {
        assert!(
            Arc::ptr_eq(&self.hive, &handle.hive),
            "a plan holds documents of one hive"
        );
        // a handle that has not been used since its document arrived is unbound, and is resolved
        // when the plan is written
        let target = match handle.bound_doc() {
            Some(doc) => Target::Bound(doc),
            None => Target::Unbound(handle.document_id, handle.individual),
        };
        assert!(
            !self.documents.contains(&handle.document_id),
            "a plan names a document once, whichever individual's view it is"
        );
        self.documents.push(handle.document_id);
        self.writes.push((target, work));
        Slot {
            at: self.writes.len() - 1,
            answers: PhantomData,
        }
    }
}

/// Which of the hive's views an entry of a plan writes.
enum Target {
    /// The view the handle already holds.
    Bound(DocId),
    /// The view of `individual` in `document`, which the handle had not bound when the entry was
    /// added: found when the plan is written, or the document is absent.
    Unbound(DocumentId, IndividualId),
}

/// What a committed plan's entries answered with.
pub struct PlanOutputs {
    outputs: Vec<Option<Output>>,
}

impl PlanOutputs {
    /// The output of the entry `slot` names. Taking it twice is a programming error.
    pub fn take<R: Send + 'static>(&mut self, slot: Slot<R>) -> R {
        let out = self.outputs[slot.at]
            .take()
            .expect("an entry's output is taken once");
        *out.downcast::<R>().expect("the slot's own output")
    }
}

/// The founding a plan carries, ready to commit.
struct Founding {
    by: IndividualId,
    reservation: DocReservation,
    parents: Vec<Identifier>,
    genesis: Option<Genesis>,
}

impl<D: SqliteDb> BigHive<D> {
    /// Commit every entry of `plan`, or none: see the [module docs](self). Answered once the
    /// plan is durable. A refusal names its document ([`PlanError`]) and nothing was stored.
    ///
    /// A plan that founds a document runs to its end even if this future is dropped, so a caller
    /// that gives up cannot leave the directory out of step with a founding that committed anyway
    /// (as [`create_doc`](Self::create_doc)).
    pub async fn write_docs<E: Send + 'static>(
        &self,
        plan: Plan<D, E>,
    ) -> Result<PlanOutputs, PlanError<E, E>> {
        let Plan {
            writes,
            documents,
            founding,
            rows,
            ..
        } = plan;
        let (rows, rows_failure) = match rows {
            Some(PlanRows { rows, failure, .. }) => (Some(rows), Some(failure)),
            None => (None, None),
        };
        assert!(!writes.is_empty(), "a plan writes something");
        // before anything is locked or prepared: a document not held is refused, not waited for
        let mut resolved = Vec::with_capacity(writes.len());
        for (target, work) in writes {
            let doc = match target {
                Target::Bound(doc) => doc,
                Target::Unbound(document, individual) => self
                    .view_of(document, individual)
                    .await
                    .ok_or(PlanError::Absent(document))?,
            };
            resolved.push((doc, work));
        }
        let writes = resolved;
        let docs: Vec<DocId> = writes.iter().map(|(doc, _)| *doc).collect();
        let answered = match founding {
            None => self
                .hub
                .submit_with(writes, None, rows)
                .await
                .expect("the hive cannot drain while a handle is held"),
            Some(Founding {
                by,
                reservation,
                parents,
                genesis,
            }) => {
                let Some(doc) = self.directory.reserve(reservation.id(), self.acting(by)) else {
                    return Err(PlanError::AlreadyFounded);
                };
                let op = PlanOp::Found(Box::new(Foundation {
                    by,
                    doc,
                    reserved: reservation.key,
                    founding: crate::keyhive_driver::Founding {
                        coparents: parents,
                        members: Vec::new(),
                    },
                    genesis,
                }));
                let (hub, directory) = (self.hub.clone(), self.directory.clone());
                let (answer, answered) = oneshot::channel();
                // in the hive's set of spawned loops and not a task of its own, so that a hive
                // that is stopped waits for the plan and one that is killed ends it; it holds the
                // pieces it needs and not the hive, which may be shut down once it answers
                self.loops.documents.spawn(async move {
                    let answered = hub
                        .submit_with(writes, Some(op), rows)
                        .await
                        .expect("the hive cannot drain while a handle is held");
                    match &answered {
                        Ok(_) => directory.settle(doc),
                        Err(_) => directory.release(doc),
                    }
                    // the caller may have given up, which the plan does not wait for
                    answer.send(answered).ok();
                });
                answered
                    .await
                    .expect("the plan runs to its end unless the hive is killed")
            }
        };
        self.observer
            .record("plan.commit", &(documents, answered.is_ok()));
        let answer = answered.map_err(|error| {
            error
                .map_aborted(|typed| {
                    *typed
                        .downcast::<E>()
                        .expect("a typed failure is the plan's own")
                })
                .map_rows(|()| {
                    // the closure that refused left the error it refused with
                    rows_failure
                        .and_then(|failure| {
                            failure.lock().expect("never held across a panic").take()
                        })
                        .expect("rows that refused left their error")
                })
        })?;
        assert_eq!(
            answer.iter().map(|(doc, _)| *doc).collect::<Vec<_>>(),
            docs,
            "a plan answers each of its documents, in order"
        );
        Ok(PlanOutputs {
            outputs: answer.into_iter().map(|(_, out)| out).collect(),
        })
    }
}
