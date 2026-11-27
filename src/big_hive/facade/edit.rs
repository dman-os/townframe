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
    commit: CommitOptions,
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
            commit: CommitOptions::default(),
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

    /// Commit the change with these options, its message and time, which are part of the change
    /// (and so of its hash). A caller that must find its change again after a crash looks for the
    /// message it gave here.
    pub fn commit_with(mut self, options: CommitOptions) -> Self {
        self.commit = options;
        self
    }

    /// The write the machines run: the closure's answer and failure boxed.
    pub(super) fn erase(self) -> Edit<Output> {
        let Self { op, at, commit } = self;
        let edit = Edit::new(move |tx| match op(tx) {
            Ok(out) => Ok(Box::new(out) as Output),
            Err(OpError::Automerge(error)) => Err(OpError::Automerge(error)),
            Err(OpError::Typed(error)) => Err(OpError::Typed(Box::new(error) as Output)),
        })
        .commit_with(commit);
        match at {
            Some(heads) => edit.at(heads),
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
