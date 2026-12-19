//! What a caller learns about a document's availability: [`Availability`], and the Hub's half of
//! the answer ([`Hub::availability`]). The other half, whether the tree holds content this node can
//! read, is storage's, which the driver reads.

use super::*;

/// Whether a document can be used here, as an embedder asks before it relies on one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    /// The hive holds no content of the document that this node can read: nothing was ever
    /// written to its tree, or this node may not read it.
    Missing,
    /// Content is here and being brought up to date: a catch-up is queued or running, or the
    /// Document has not yet said it has nothing left.
    Pending,
    /// Content is here, but some of it has no key yet. Nothing more happens until the keyhive
    /// epoch moves.
    Parked,
    /// Readable, and nothing is owed to it.
    Ready,
}

impl<P, L> Hub<P, L>
where
    P: Ord + Clone + Debug,
    L: Ord + Clone + Debug,
{
    /// Whether the document can be used, given `held`: that the tree holds content this node can
    /// read, which the driver reads from storage (the Hub holds neither). A running Document's
    /// status counts only once it describes the machine after everything sent to it, so a
    /// Document that has not yet reported is `Pending`.
    pub fn availability(&self, doc: DocId, held: bool) -> Availability {
        if !held {
            return Availability::Missing;
        }
        let Some(entry) = self.docs.get(&doc) else {
            return Availability::Ready;
        };
        match entry.pursuit {
            Pursuit::Parked => return Availability::Parked,
            Pursuit::Queued { .. } | Pursuit::Running { .. } => return Availability::Pending,
            Pursuit::None => {}
        }
        match entry.run.machine() {
            None => Availability::Ready,
            Some(running) => match running.settled() {
                None => Availability::Pending,
                Some(status) if status.parked => Availability::Parked,
                Some(status) if status.catching_up => Availability::Pending,
                Some(_) => Availability::Ready,
            },
        }
    }
}
