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

/// What a sync's wait learns of a document once it has settled ([`HubHandle::settled`]): the
/// receipt of `sync_doc_with_peer`. A readable document is always caught up whether or not a
/// handle holds it, so `Applied` is stronger than the old `Ready` for a document nobody held.
///
/// [`HubHandle::settled`]: super::driver::HubHandle::settled
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// The Document applied the content and published its automerge_heads: nothing is owed to it.
    Applied,
    /// The content is stored, and this replica cannot read the document (a relay, or a grant
    /// that has not arrived: the Hub applies it when it flips readable).
    Stored,
    /// The content is stored, and the Document cannot apply all of it yet: it lacks keys for
    /// these refs (the old `MaterializationBlocker`s). The epoch move that brings them wakes it.
    Pending(Arc<[ContentRef]>),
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
            Pursuit::Parked(_) => return Availability::Parked,
            Pursuit::Queued { .. } | Pursuit::Running { .. } => return Availability::Pending,
            Pursuit::None => {}
        }
        match entry.run.machine() {
            None => Availability::Ready,
            Some(running) => match running.settled() {
                None => Availability::Pending,
                Some(status) if status.parked() => Availability::Parked,
                Some(status) if status.catching_up => Availability::Pending,
                Some(_) => Availability::Ready,
            },
        }
    }

    /// The content a document that is [`Availability::Parked`] lacks keys for: what its catch-up
    /// found blocked, or what its running machine last said. Empty for a document that is not
    /// parked.
    pub fn blocked(&self, doc: DocId) -> Arc<[ContentRef]> {
        let Some(entry) = self.docs.get(&doc) else {
            return Arc::default();
        };
        match &entry.pursuit {
            Pursuit::Parked(blocked) => Arc::clone(blocked),
            _ => entry
                .run
                .machine()
                .and_then(|running| running.settled())
                .and_then(|status| status.blocked.clone())
                .unwrap_or_default(),
        }
    }
}
