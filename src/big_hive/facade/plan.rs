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
use super::DocEdit;
use super::Output;
use crate::coordinator::DocId;
use crate::coordinator::PlanError;
use crate::document::Work;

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
    failure: PhantomData<fn() -> E>,
}

impl<D: SqliteDb, E: Send + 'static> Plan<D, E> {
    /// A plan with no entries, of documents of `hive`.
    pub fn new(hive: &Arc<BigHive<D>>) -> Self {
        Self {
            hive: Arc::clone(hive),
            writes: Vec::new(),
            documents: Vec::new(),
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

impl<D: SqliteDb> BigHive<D> {
    /// Commit every entry of `plan`, or none: see the [module docs](self). Answered once the
    /// plan is durable. A refusal names its document ([`PlanError`]) and nothing was stored.
    pub async fn write_docs<E: Send + 'static>(
        &self,
        plan: Plan<D, E>,
    ) -> Result<PlanOutputs, PlanError<E>> {
        let Plan {
            writes, documents, ..
        } = plan;
        assert!(!writes.is_empty(), "a plan writes something");
        let docs: Vec<DocId> = writes.iter().map(|(doc, _)| *doc).collect();
        let answered = self
            .hub
            .submit(writes)
            .await
            .expect("the hive cannot drain while a handle is held");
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
}
