//! Caller-driven sync: [`BigHive::sync_doc_with_peer`] and [`BigHive::sync_keyhive_with_peer`], the
//! old `BigRepo::sync_doc_with_peer_receipt` and `sync_keyhive_with_peer` (`big_repo/lib.rs:707-719`,
//! `runtime2/handle.rs:399-507`), in the facade's service shape: the acting individual is an
//! argument, as in every other method.
//!
//! Neither is how the hive keeps itself in sync: the connection's part driver fetches what a peer
//! notifies, and the Hub runs a keyhive round on every connection and every notification. These
//! are for a caller that must **know**: that a document it was told of is here and applied, or that
//! the peer's keyhive events have landed. They are not a second pipeline: the doc pull is the one a
//! fetch makes (`HiveSync::sync_doc`), and the wait after it is the Hub's own durable catch-up
//! ([`HubHandle::settled`](crate::hub::driver::HubHandle::settled)).
//!
//! # `sync_doc_with_peer`
//!
//! Pulls the document's tree from the peer over the session of the acting individual, then waits
//! until the Document has applied what the tree now holds or knows it cannot. What the pull
//! stores and what it projects (the tree's heads into the part store, group membership) are in the
//! same transaction, so there is nothing else to wait for. The receipt is the answer:
//!
//! - [`Applied`](SyncDocReceipt::Applied): the Document applied the content and published its
//!   frontier. Stronger than the old `Ready`, which only said a live worker had merged it: a
//!   readable document is always caught up here, held or not.
//! - [`Stored`](SyncDocReceipt::Stored): the content is stored and this replica cannot read the
//!   document (a relay, or a grant that has not arrived: the Hub applies it when it flips
//!   readable).
//! - [`Pending`](SyncDocReceipt::Pending): the content is stored and the Document cannot apply all
//!   of it yet because keys are missing; `blocked` names the refs (the old
//!   `MaterializationBlocker`s). The keyhive pull that brings the keys wakes it.
//!
//! The pull has no deadline of its own beyond subduction's call timeout, and the wait after it
//! has none at all (a Document retries hydration on a backoff): a caller that gives up drops the
//! future, which changes nothing in the hive, or wraps it in its own timeout.
//!
//! # `sync_keyhive_with_peer`
//!
//! Runs a keyhive round with the peer that **began after the call** and waits for it. It returns
//! once the round's events are ingested durably (the peer's reply landed and was committed) and
//! the Hub has been told which documents the commits moved ([`Handle::notices_handed_on`]): the
//! old "applied and projected". The Hub's own catch-up that the moves queue is not waited for
//! (that is what `sync_doc_with_peer` is for), as the old call did not wait for rematerialization.
//! Wants that arrive during a round share the one round that follows it, and a caller that drops
//! its future never starts one (Hub law 9b).
//!
//! [`Handle::notices_handed_on`]: crate::keyhive_driver::Handle::notices_handed_on

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;
use subduction_core::peer::id::PeerId;
use utils_rs::prelude::eyre;

use super::BigHive;
use super::Disconnected;
use crate::document::ContentRef;
use crate::hub::Draining;
use crate::hub::RoundEnd;
use crate::hub::RoundFailure;
use crate::hub::Settled;
use crate::sync::SyncDocFailure;

mod freshness;
pub use freshness::DocFreshness;
pub(super) use freshness::record_doc_source;
pub(super) use freshness::record_last_full_sync;

/// What a sync of a document learned once the Document settled. See the [module docs](self).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncDocReceipt {
    /// The Document applied the content and published its frontier.
    Applied,
    /// The content is stored, and this replica cannot read the document.
    Stored,
    /// The content is stored, and the Document lacks keys for `blocked`.
    Pending { blocked: Vec<ContentRef> },
}

/// Why a sync of a document did not produce a receipt.
#[derive(Debug, thiserror::Error)]
pub enum SyncDocError {
    /// The peer does not hold the document's tree.
    #[error("the peer does not hold the document")]
    NotFound,
    /// The peer refused the pull: by its Keyline we have no standing.
    #[error("the peer refused the document request")]
    Unauthorized,
    /// Our own policy denied the pull before it disclosed anything: our Keyline does not give the
    /// peer the standing it asks. `local_state` is what our Keyline holds.
    #[error("our own policy denied the pull: {local_state}")]
    Policy { local_state: String },
    /// The transport failed or the call timed out.
    #[error("the pull failed: {0}")]
    Transport(eyre::Report),
    /// The acting individual has no connection to the peer: it runs no node, the peer was never
    /// connected to it, or the connection was lost while the call waited. A peer's refusal is
    /// none of this: it is [`Unauthorized`](Self::Unauthorized) or [`NotFound`](Self::NotFound).
    #[error("not connected to the peer")]
    Disconnected,
    /// The hive is draining.
    #[error("the hive is draining")]
    Draining,
}

/// Why a keyhive sync with a peer did not complete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SyncKeyhiveError {
    /// The acting individual is not connected to the peer, or the connection was lost while the
    /// round waited.
    #[error("not connected to the peer")]
    Disconnected,
    /// The round ran and did not complete: what stopped it is a typed answer (we hold no card of
    /// the peer, the peer's reply failed), which a disconnect is not.
    #[error("the keyhive round failed: {0:?}")]
    Failed(RoundFailure),
    /// The hive is draining.
    #[error("the hive is draining")]
    Draining,
}

impl From<Disconnected> for SyncDocError {
    fn from(Disconnected: Disconnected) -> Self {
        Self::Disconnected
    }
}

impl From<Draining> for SyncDocError {
    fn from(Draining: Draining) -> Self {
        Self::Draining
    }
}

impl From<Disconnected> for SyncKeyhiveError {
    fn from(Disconnected: Disconnected) -> Self {
        Self::Disconnected
    }
}

impl From<Draining> for SyncKeyhiveError {
    fn from(Draining: Draining) -> Self {
        Self::Draining
    }
}

impl<D: SqliteDb> BigHive<D> {
    /// Pull the document from `peer` as `by`, then wait until the Document has applied it or
    /// knows it cannot ([`SyncDocReceipt`]). See the [module docs](self).
    pub async fn sync_doc_with_peer(
        &self,
        by: IndividualId,
        doc: DocumentId,
        peer: Identifier,
    ) -> Result<SyncDocReceipt, SyncDocError> {
        let by = self.acting(by);
        let principal = PeerId::new(Identifier::from(by).to_bytes());
        // The document is named, not registered: the content path registers it once the pull
        // stored content, so a refused ask (a stranger's, for a document that exists or not)
        // leaves no row, `doc_ids` does not list it and `get_doc` says `Missing`.
        let names = super::directory::names_of(doc);
        // (the content path is held for the pull only: the wait after it is long, and the node's
        // stop expects to hold the only one)
        {
            let content = self.slot.content(principal).ok_or(Disconnected)?;
            content
                .sync_doc(PeerId::new(peer.to_bytes()), &names)
                .await
                .map_err(|why| match why {
                    SyncDocFailure::NotFound => SyncDocError::NotFound,
                    SyncDocFailure::Unauthorized => SyncDocError::Unauthorized,
                    SyncDocFailure::LocalPolicy { local_state } => {
                        SyncDocError::Policy { local_state }
                    }
                    SyncDocFailure::NotConnected => SyncDocError::Disconnected,
                    SyncDocFailure::Failed(error) => SyncDocError::Transport(error),
                })?;
        }
        let id = self
            .directory
            .lookup(doc)
            .expect("a pull that stored content registered the document");
        Ok(match self.hub.settled(id).await? {
            Settled::Applied => SyncDocReceipt::Applied,
            Settled::Stored => SyncDocReceipt::Stored,
            Settled::Pending(blocked) => SyncDocReceipt::Pending {
                blocked: blocked.to_vec(),
            },
        })
    }

    /// Run a keyhive round with `peer` as `by` that began after this call, and wait until its
    /// events are ingested durably and the Hub has been told which documents they moved. See the
    /// [module docs](self).
    pub async fn sync_keyhive_with_peer(
        &self,
        by: IndividualId,
        peer: Identifier,
    ) -> Result<(), SyncKeyhiveError> {
        let by = self.acting(by);
        let principal = PeerId::new(Identifier::from(by).to_bytes());
        match self
            .hub
            .reconcile(PeerId::new(peer.to_bytes()), principal)
            .await
        {
            RoundEnd::Reconciled => {}
            // never connected, or lost while the call waited: the caller reconnects either way
            RoundEnd::NotConnected | RoundEnd::PeerLost => return Err(Disconnected.into()),
            RoundEnd::Failed(why) => return Err(SyncKeyhiveError::Failed(why)),
            RoundEnd::Draining => return Err(Draining.into()),
        }
        self.keyhive.notices_handed_on().await;
        Ok(())
    }
}
