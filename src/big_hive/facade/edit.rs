//! A write to one document as a caller describes it ([`DocEdit`]).

use std::convert::Infallible;

use automerge::AutomergeError;
use automerge::ChangeHash;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transaction;

use super::Output;
use crate::document::Edit;
use crate::document::OpError;

type Op<R, E> = Box<dyn FnOnce(&mut Transaction<'_>) -> Result<R, OpError<E>> + Send>;

/// A write: the closure that builds the change in a transaction, and how the change is made.
///
/// `R` is what the closure answers with once its change is durable, and `E` the failure of the
/// caller's own that it may give instead ([`OpError::Typed`]), which
/// [`BigDocHandle::edit`](super::BigDocHandle::edit) hands back as it was, in
/// [`Rejected::Aborted`](crate::document::Rejected::Aborted). The machines under the facade carry
/// one boxed output type for every write and read of the hive, so the types are erased here, at
/// the edge, and put back by the handle's call: no type parameter reaches below the facade.
///
/// A write is made at the document's current heads and committed with the default options, unless
/// it says otherwise ([`DocEdit::at`], [`DocEdit::commit_with`]).
pub struct DocEdit<R, E = Infallible> {
    op: Op<R, E>,
    at: Option<Vec<ChangeHash>>,
    if_heads: Option<Vec<ChangeHash>>,
    commit: CommitOptions,
    wait: bool,
}

impl<R: Send + 'static, E: Send + 'static> DocEdit<R, E> {
    /// A write that builds its change with `op`. An automerge error converts with `?`; a failure
    /// of the caller's own is returned as [`OpError::Typed`]. Either rolls the transaction back.
    pub fn new(
        op: impl FnOnce(&mut Transaction<'_>) -> Result<R, OpError<E>> + Send + 'static,
    ) -> Self {
        Self {
            op: Box::new(op),
            at: None,
            if_heads: None,
            commit: CommitOptions::default(),
            wait: true,
        }
    }

    /// Build the change at `heads` instead of the document's current heads: its transaction reads
    /// the document as of them, and the change depends on them and on nothing else. Refused with
    /// [`Rejected::UnknownHeads`](crate::document::Rejected::UnknownHeads) if the live document
    /// does not hold every one of them; the write does not wait for them.
    pub fn at(mut self, heads: Vec<ChangeHash>) -> Self {
        self.at = Some(heads);
        self
    }

    /// Refuse the write unless the document's **live** heads are exactly `heads` when it is applied:
    /// otherwise [`Rejected::HeadsMoved`](crate::document::Rejected::HeadsMoved) (in
    /// [`PlanError::Refused`](crate::PlanError::Refused)) with the heads it found, and nothing
    /// is written. This is a precondition on the document as it is, where [`at`](Self::at) is what
    /// the change is built on: a caller that read the document at `heads` and writes only if it
    /// has not moved since, so of any number of writes that expect the same heads at most one
    /// commits.
    ///
    /// The document's machine checks it, in the same serialization that applies the change, because
    /// the closure cannot: its transaction sees only its own heads, and remote content may be
    /// applied to the live document between the caller's read and the closure's run, which a
    /// check made before submitting would miss as well.
    pub fn if_heads(mut self, heads: Vec<ChangeHash>) -> Self {
        self.if_heads = Some(heads);
        self
    }

    /// Refuse, at once, a write to a document the hive does not hold, with
    /// [`PlanError::Absent`](crate::PlanError::Absent), where the default waits for it to arrive,
    /// possibly for ever (see [`BigDocHandle`](super::BigDocHandle)): for a caller, such as a
    /// service call, that must answer. An option of the write and not a second verb, so the one
    /// `edit` stays the one path every write takes. It refuses only absence: a held document that
    /// is still hydrating or waiting for keys is waited for as ever. A write in a [`Plan`](crate::Plan)
    /// never waits for an absent document and is refused either way, so this changes nothing there.
    pub fn refuse_absent(mut self) -> Self {
        self.wait = false;
        self
    }

    /// Commit the change with these options, its message and time, which are part of the change
    /// (and so of its hash). A caller that must find its change again after a crash looks for the
    /// message it gave here.
    pub fn commit_with(mut self, options: CommitOptions) -> Self {
        self.commit = options;
        self
    }

    /// Whether the write waits for an absent document ([`refuse_absent`](Self::refuse_absent)).
    pub(super) fn waits(&self) -> bool {
        self.wait
    }

    /// The write the machines run: the closure's answer and failure boxed.
    pub(super) fn erase(self) -> Edit<Output> {
        let Self {
            op,
            at,
            if_heads,
            commit,
            wait: _,
        } = self;
        let edit = Edit::new(move |tx| match op(tx) {
            Ok(out) => Ok(Box::new(out) as Output),
            Err(OpError::Automerge(error)) => Err(OpError::Automerge(error)),
            Err(OpError::Typed(error)) => Err(OpError::Typed(Box::new(error) as Output)),
        })
        .commit_with(commit);
        let edit = match at {
            Some(heads) => edit.at(heads),
            None => edit,
        };
        match if_heads {
            Some(heads) => edit.if_heads(heads),
            None => edit,
        }
    }
}

impl<R: Send + 'static> DocEdit<R, Infallible> {
    /// A write that can only fail in automerge, as a closure of `big_repo`'s `with_document` could.
    pub fn plain(
        op: impl FnOnce(&mut Transaction<'_>) -> Result<R, AutomergeError> + Send + 'static,
    ) -> Self {
        Self::new(move |tx| op(tx).map_err(OpError::Automerge))
    }
}

/// What a committed [`DocEdit`] answers with: the closure's value and the document's heads
/// after the commit, which a receipt of the write names.
///
/// The heads are those the live document had when the change was applied, with the change in
/// them, and the commit made them durable; if the closure changed nothing they are the heads it
/// already had. Remote content may have been applied since, so they are the document as the write
/// left it and not as it is now.
#[derive(Debug, Clone, PartialEq)]
pub struct Edited<R> {
    pub value: R,
    pub heads: Vec<ChangeHash>,
}
