//! The reads of a [`Document`](super::Document): what a read asks of the live document, and why one that
//! does not wait is refused.

use automerge::ChangeHash;

use super::Handle;
use super::Ticket;

/// A read's closure over the live document, which only ever holds committed state.
pub type ReadOp<O> = Box<dyn FnOnce(&automerge::Automerge) -> O + Send>;

/// A read's closure over the document **as of given heads**, which only ever holds committed
/// state ([`Read::At`]).
///
/// It is handed the transaction automerge scopes to those heads, because that is the one way to
/// read at heads that does not rebuild the clock of the heads on every call (the `*_at` reads of
/// [`automerge::Automerge`] do, which makes a listing quadratic) and does not copy the document
/// (`fork_at`). Opening that transaction needs `&mut Automerge`, which a read of the shared
/// live document does not have, so the machine opens it itself and **rolls it back after the
/// closure, whatever the closure did**. That is what makes lending the live document mutably
/// safe: the closure holds only the transaction (a `&mut Transaction`: it cannot commit it,
/// which takes the transaction by value, and the transaction hands out no access to the
/// document beneath it), whatever it writes to the transaction is undone with it, and the
/// change graph, the heads and the saved bytes of the document are what they were.
pub type ReadAtOp<O> = Box<dyn FnOnce(&mut automerge::transaction::Transaction<'_>) -> O + Send>;

/// What a read asks of the live document.
pub enum Read<O> {
    /// The document as it is ([`ReadOp`]).
    Doc(ReadOp<O>),
    /// The document as of `heads` ([`ReadAtOp`]); [`Rejected::UnknownHeads`](super::Rejected::UnknownHeads) if it does not hold
    /// them.
    At {
        heads: Vec<ChangeHash>,
        op: ReadAtOp<O>,
    },
}

/// Why a read that does not wait ([`Document::try_read`](super::Document::try_read)) was not served: what the document is
/// doing instead, so the caller can decide whether to ask again (and when) or do something else.
/// Each is a state the machine leaves by itself, or on a keyhive epoch move or a tree change;
/// none is a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotYet {
    /// There is no live document yet: it is not read in from storage, or a hydration is out (or
    /// backing off after a failure), or a write that failed threw the document away and it is
    /// read in again.
    Hydrating,
    /// The document holds content and the keys of none of it have arrived. Reads and writes wait
    /// for the keyhive epoch of the document to move, or its tree to.
    Parked,
    /// A write (or a plan's prepared change) is in the live document and not yet committed, and
    /// nobody may look at it (law 1): the read is served when the write ends.
    Writing,
}

/// A read in the queue.
pub(super) struct Asked<O> {
    pub(super) ticket: Ticket,
    pub(super) handle: Handle,
    pub(super) read: Read<O>,
    /// Whether the read waits for the document to be readable.
    pub(super) wait: bool,
}
