//! How a caller describes a write: the closure that builds the change ([`Edit`]) and how it
//! can fail ([`OpError`]).

use automerge::AutomergeError;
use automerge::ChangeHash;
use automerge::transaction::CommitOptions;
use automerge::transaction::Transaction;

/// A write's closure: builds a change in a transaction on the live document. Its output is
/// delivered once the change is committed. If it fails, the transaction is rolled back and the
/// caller is answered with the failure ([`OpError`]).
pub(super) type Op<O> = Box<dyn FnOnce(&mut Transaction<'_>) -> Result<O, OpError<O>> + Send>;

/// Why a write's closure failed. The hive has one output type `O` per hive for every read and
/// write, so a failure the caller defined itself travels as one: the closure returns it as
/// [`OpError::Typed`] and the caller gets it back, intact, in [`Rejected::Aborted`](super::Rejected::Aborted). (A second type
/// parameter for errors would run through the machines, the coordinator and both drivers to
/// carry a value that none of them looks at.) An automerge error from the transaction converts with
/// `?`.
#[derive(Debug)]
pub enum OpError<O> {
    Automerge(AutomergeError),
    Typed(O),
}

impl<O> From<AutomergeError> for OpError<O> {
    fn from(error: AutomergeError) -> Self {
        Self::Automerge(error)
    }
}

/// A write: the closure that builds the change, and how the change is made. A write is made at
/// the document's current heads unless it names others ([`Edit::at`]).
pub struct Edit<O> {
    pub(super) op: Op<O>,
    /// The heads the change is built on: its transaction reads the document as of them, and the
    /// change depends on them and on nothing else. Refused with [`Rejected::UnknownHeads`](super::Rejected::UnknownHeads) if the
    /// live document does not hold every one of them; the machine does not wait for them (see
    /// law 10).
    pub(super) at: Option<Vec<ChangeHash>>,
    /// The heads the live document must have when the write is applied, or it is refused with
    /// [`Rejected::HeadsMoved`](super::Rejected::HeadsMoved) and nothing changes (law 10). Not
    /// [`at`](Self::at): that is what the change is built on, and this is what the document
    /// must still be.
    pub(super) if_heads: Option<Vec<ChangeHash>>,
    /// The commit's message and time, which are part of the change (and so of its hash). A caller
    /// that must find its change again after a crash looks for the message it gave here.
    pub(super) commit: CommitOptions,
}

impl<O> Edit<O> {
    pub fn new(
        op: impl FnOnce(&mut Transaction<'_>) -> Result<O, OpError<O>> + Send + 'static,
    ) -> Self {
        Self {
            op: Box::new(op),
            at: None,
            if_heads: None,
            commit: CommitOptions::default(),
        }
    }

    /// Require the document's live heads to be exactly `heads` when the write is applied.
    pub fn if_heads(mut self, heads: Vec<ChangeHash>) -> Self {
        self.if_heads = Some(heads);
        self
    }

    /// Build the change at `heads` instead of the document's current heads.
    pub fn at(mut self, heads: Vec<ChangeHash>) -> Self {
        self.at = Some(heads);
        self
    }

    /// Commit the change with these options (its message and time) instead of the defaults.
    pub fn commit_with(mut self, options: CommitOptions) -> Self {
        self.commit = options;
        self
    }
}

/// What a committed write answers with: the closure's output (`T`; an `Option` for the answer of
/// a plan, whose ingests have none) and the document's heads at the moment the change was
/// applied, which the commit then made durable.
#[derive(Debug, Clone, PartialEq)]
pub struct Written<T> {
    pub out: T,
    pub heads: Vec<ChangeHash>,
}
