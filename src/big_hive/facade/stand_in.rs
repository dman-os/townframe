//! The one test helper of the facade: what a peer's sync would deliver to the hive, until sync
//! exists. It is deleted when the sync-in path (registering the document a peer's tree names,
//! ingesting a peer's keyhive events, storing a peer's commits) is a public API of
//! [`BigHive`], and the tests that use it then drive that.
//!
//! Founding a document through the facade (`create_doc`, lane 53) will replace the founding half
//! of what the tests below the facade still do by hand: they found on a peer keyhive and
//! register the document here, as the first tree a peer sends would.

use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use sqlite_rs::SqliteDb;

use super::BigHive;
use crate::backend::Backend as _;
use crate::coordinator::DocId;
use crate::executor::Verdict;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::Ref;
use crate::translate::Write;
use big_automata::rev::Rev;

/// See the [module docs](self).
pub(crate) struct SyncStandIn<'a, D: SqliteDb>(&'a BigHive<D>);

impl<D: SqliteDb> BigHive<D> {
    pub(crate) fn sync_stand_in(&self) -> SyncStandIn<'_, D> {
        SyncStandIn(self)
    }
}

impl<D: SqliteDb> SyncStandIn<'_, D> {
    /// The hive holds `doc` from now on: what the first tree a peer sends for it would do.
    pub(crate) async fn register(&self, doc: DocumentId) -> DocId {
        self.0.directory.register(doc).await
    }

    /// Keyhive events a peer sent, from session `source`, ingested under keyhive's locked path.
    pub(crate) async fn ingest_keyhive_events(
        &self,
        source: u64,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), LockedError> {
        self.0.keyhive.ingest(source, events).await
    }

    /// A peer's commit, stored in our tree as sync would store it. The revision of the tree after.
    pub(crate) async fn commit_remote(&self, write: Write) -> Rev {
        match self
            .0
            .backend
            .commit(vec![write])
            .await
            .expect("the backend runs it")
        {
            Verdict::Committed(executed) => executed.tree_rev.expect("a new commit moved the tree"),
            Verdict::Stale { doc } => panic!("a remote commit was stale on document {doc}"),
        }
    }
}

impl<D: SqliteDb> SyncStandIn<'_, D> {
    /// Our prekey operations, which a peer needs to know us (the facade's missing
    /// `local_keyhive_contact_card`).
    pub(crate) async fn prekey_ops(
        &self,
    ) -> Vec<std::sync::Arc<keyhive_core::principal::individual::op::KeyOp>> {
        let reader = self.0.db.begin_read().await.expect("a read begins");
        let ops = self
            .0
            .keyhive_store
            .session(&reader)
            .load_prekey_ops(keyhive_core::principal::individual::id::IndividualId::from(
                self.0.us,
            ))
            .await
            .expect("the prekey operations load");
        D::end_read(reader).await.expect("a read ends");
        ops
    }
}
