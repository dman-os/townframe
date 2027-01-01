//! Persisted document freshness and last-full-sync timestamps (ADR 2026-12-29).
//!
//! Two small SQLite tables track what a reader needs without version vectors or per-(doc, anchor)
//! rows:
//! - `hive_doc_freshness (tree_id, source_peer, stale)`: the peer that delivered a document's
//!   latest content and whether an unmirrored/passed change marked it stale.
//! - `hive_last_full_sync (peer, local_id, synced_at_ms)`: when the last full part sync round with
//!   an anchor finished for a given local identity.

use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;

use crate::facade::BigHive;

/// Persisted freshness state of one document tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DocFreshness {
    /// The anchor peer that delivered the document's latest content, if recorded.
    pub source_peer: Option<Identifier>,
    /// Whether a passed or unmirrored change has marked the document stale.
    pub stale: bool,
}

pub(in crate::facade) async fn record_last_full_sync<D: SqliteDb>(
    db: &D,
    peer: [u8; 32],
    local_id: [u8; 32],
    synced_at_ms: i64,
) {
    let tx = db.begin_write().await.expect("a write begins");
    crate::sqlite::queries::record_last_full_sync(
        &tx,
        peer.to_vec(),
        local_id.to_vec(),
        synced_at_ms,
    )
    .await
    .expect("recording last full sync succeeds");
    D::commit(tx).await.expect("a write commits");
}

pub(in crate::facade) async fn record_doc_source<D: SqliteDb>(
    db: &D,
    tree_id: [u8; 32],
    source_peer: [u8; 32],
) {
    let tx = db.begin_write().await.expect("a write begins");
    crate::sqlite::queries::record_doc_source(&tx, tree_id.to_vec(), source_peer.to_vec())
        .await
        .expect("recording doc source succeeds");
    D::commit(tx).await.expect("a write commits");
}

impl<D: SqliteDb> BigHive<D> {
    /// Read the persisted freshness state of `document_id`, or `None` if no row exists yet.
    pub async fn doc_freshness(&self, document_id: &DocumentId) -> Option<DocFreshness> {
        let tree_id = crate::facade::directory::names_of(*document_id).tree;
        let reader = self.db.begin_read().await.expect("a read begins");
        let row = crate::sqlite::queries::doc_freshness(&reader, tree_id.as_bytes().to_vec())
            .await
            .expect("reading doc freshness succeeds");
        D::end_read(reader).await.expect("a read ends");
        row.map(|row| DocFreshness {
            source_peer: row.source_peer.map(|bytes| {
                let raw: [u8; 32] = bytes
                    .try_into()
                    .expect("hive_doc_freshness enforces 32-byte source_peer");
                Identifier::from_bytes(raw).expect("stored source_peer is a valid Identifier")
            }),
            stale: row.stale,
        })
    }

    /// Mark `document_id` stale so the next open refreshes it from a serving peer.
    pub async fn mark_doc_stale(&self, document_id: &DocumentId) {
        let tree_id = crate::facade::directory::names_of(*document_id).tree;
        let tx = self.db.begin_write().await.expect("a write begins");
        crate::sqlite::queries::mark_doc_stale(&tx, tree_id.as_bytes().to_vec())
            .await
            .expect("marking doc stale succeeds");
        D::commit(tx).await.expect("a write commits");
    }

    /// When the last full sync round finished with `peer` for `by`, in milliseconds since the Unix
    /// epoch.
    pub async fn last_full_sync(&self, by: IndividualId, peer: Identifier) -> Option<i64> {
        let by = self.acting(by);
        let local_id = Identifier::from(by).to_bytes().to_vec();
        let reader = self.db.begin_read().await.expect("a read begins");
        let ts =
            crate::sqlite::queries::last_full_sync(&reader, peer.to_bytes().to_vec(), local_id)
                .await
                .expect("reading last full sync succeeds");
        D::end_read(reader).await.expect("a read ends");
        ts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn freshness_persists_and_isolates_by_peer_and_local_id() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("freshness.sqlite");
        let runtime = sqlite_rs::SqliteRuntime::new(sqlite_rs::RuntimeConfig {
            workers: 1,
            ..sqlite_rs::RuntimeConfig::default()
        });
        let db = runtime.database(&path, crate::MIGRATIONS, crate::MIGRATION_TABLE);

        let peer_a = [1u8; 32];
        let peer_b = [2u8; 32];
        let local_1 = [11u8; 32];
        let local_2 = [12u8; 32];
        let tree = [42u8; 32];

        // Different (peer, local_id) pairs stay isolated and timestamps do not go backwards.
        record_last_full_sync(&db, peer_a, local_1, 1000).await;
        record_last_full_sync(&db, peer_a, local_1, 500).await;
        record_last_full_sync(&db, peer_a, local_2, 2000).await;
        record_last_full_sync(&db, peer_b, local_1, 3000).await;

        // Recording a source clears stale; marking stale preserves source_peer.
        record_doc_source(&db, tree, peer_a).await;
        let tx = db.begin_write().await.unwrap();
        crate::sqlite::queries::mark_doc_stale(&tx, tree.to_vec())
            .await
            .unwrap();
        sqlite_rs::Database::commit(tx).await.unwrap();
        drop(db);

        // Reopen from disk to prove durability.
        let db = runtime.database(&path, crate::MIGRATIONS, crate::MIGRATION_TABLE);
        let reader = db.begin_read().await.unwrap();
        assert_eq!(
            crate::sqlite::queries::last_full_sync(&reader, peer_a.to_vec(), local_1.to_vec())
                .await
                .unwrap(),
            Some(1000)
        );
        assert_eq!(
            crate::sqlite::queries::last_full_sync(&reader, peer_a.to_vec(), local_2.to_vec())
                .await
                .unwrap(),
            Some(2000)
        );
        assert_eq!(
            crate::sqlite::queries::last_full_sync(&reader, peer_b.to_vec(), local_1.to_vec())
                .await
                .unwrap(),
            Some(3000)
        );
        assert_eq!(
            crate::sqlite::queries::last_full_sync(&reader, peer_b.to_vec(), local_2.to_vec())
                .await
                .unwrap(),
            None
        );
        let row = crate::sqlite::queries::doc_freshness(&reader, tree.to_vec())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.source_peer, Some(peer_a.to_vec()));
        assert!(row.stale);
        sqlite_rs::Database::end_read(reader).await.unwrap();

        // A fresh pull from peer_b updates source_peer and clears stale.
        record_doc_source(&db, tree, peer_b).await;
        let reader = db.begin_read().await.unwrap();
        let row = crate::sqlite::queries::doc_freshness(&reader, tree.to_vec())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.source_peer, Some(peer_b.to_vec()));
        assert!(!row.stale);
        sqlite_rs::Database::end_read(reader).await.unwrap();
    }
}
