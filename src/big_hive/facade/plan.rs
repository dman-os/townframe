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
//! # What a plan may not name
//!
//! A document once: two entries for one document, or for two views of one document (they share
//! a tree, and their encryptions are prepared before either commits, so the second could not find
//! the first's keys), are a programming error and panic when the second is added.

use std::convert::Infallible;
use std::marker::PhantomData;
use std::sync::Arc;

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
use crate::hub::driver::Spawn as _;
use crate::translate::Genesis;
use futures::channel::oneshot;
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
    writes: Vec<(DocId, Work<Output>)>,
    /// The document each entry is of, to refuse a second entry for it.
    documents: Vec<DocumentId>,
    /// The document the plan founds in its transaction, if any.
    founding: Option<Founding>,
    failure: PhantomData<fn() -> E>,
}

impl<D: SqliteDb, E: Send + 'static> Plan<D, E> {
    /// A plan with no entries, of documents of `hive`.
    pub fn new(hive: &Arc<BigHive<D>>) -> Self {
        Self {
            hive: Arc::clone(hive),
            writes: Vec::new(),
            documents: Vec::new(),
            founding: None,
            failure: PhantomData,
        }
    }

    /// An entry that makes `edit` on the live document of `handle` as its individual, and answers
    /// with the closure's output in the returned slot.
    pub fn edit<R: Send + 'static>(
        &mut self,
        handle: &BigDocHandle<D>,
        edit: DocEdit<R, E>,
    ) -> Slot<R> {
        self.push(handle, Work::Op(edit.erase()))
    }

    /// An entry that commits changes an external author built on a document of their own, as
    /// [`BigDocHandle::ingest`] does for one document.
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
        assert!(
            !self.documents.contains(&handle.document_id),
            "a plan names a document once, whichever individual's view it is"
        );
        self.documents.push(handle.document_id);
        self.writes.push((handle.doc, work));
        Slot {
            at: self.writes.len() - 1,
            answers: PhantomData,
        }
    }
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
    ) -> Result<PlanOutputs, PlanError<E>> {
        let Plan {
            hive,
            writes,
            documents,
            founding,
            ..
        } = plan;
        assert!(!writes.is_empty(), "a plan writes something");
        let docs: Vec<DocId> = writes.iter().map(|(doc, _)| *doc).collect();
        let answered = match founding {
            None => self
                .hub
                .submit(writes)
                .await
                .expect("the hive cannot drain while a handle is held"),
            Some(founding) => {
                let Some(founded) = hive.reserve(founding) else {
                    return Err(PlanError::AlreadyFounded);
                };
                let (answer, answered) = oneshot::channel();
                let spawned = Arc::clone(&hive);
                // in the hive's set of spawned loops and not a task of its own, so that a hive
                // that is stopped waits for the founding and one that is killed ends it
                hive.loops.documents.spawn(async move {
                    let answered = spawned.found_in(founded, writes).await;
                    // the caller may have given up, which the founding does not wait for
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
            error.map_aborted(|typed| {
                *typed
                    .downcast::<E>()
                    .expect("a typed failure is the plan's own")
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

    /// The name this hive gives the document a plan founds, reserved; `None` if the hive holds the
    /// reservation's document already.
    fn reserve(&self, founding: Founding) -> Option<Founded> {
        let Founding {
            by,
            reservation,
            parents,
            genesis,
        } = founding;
        let doc = self.directory.reserve(reservation.id(), self.acting(by))?;
        Some(Founded {
            doc,
            op: PlanOp::Found(Box::new(Foundation {
                by,
                doc,
                reserved: reservation.key,
                founding: crate::keyhive_driver::Founding {
                    coparents: parents,
                    members: Vec::new(),
                },
                genesis,
            })),
        })
    }

    /// Submit `writes` with the founding that was reserved, and settle the reservation by what
    /// came of it.
    async fn found_in(
        &self,
        Founded { doc, op }: Founded,
        writes: Vec<(DocId, Work<Output>)>,
    ) -> crate::coordinator::Answer<Output> {
        let answered = self
            .hub
            .submit_with(writes, Some(op))
            .await
            .expect("the hive cannot drain while a handle is held");
        match &answered {
            Ok(_) => self.directory.settle(doc),
            Err(_) => self.directory.release(doc),
        }
        answered
    }
}

/// A founding whose name is reserved, until the plan that carries it is answered.
struct Founded {
    doc: DocId,
    op: PlanOp,
}
