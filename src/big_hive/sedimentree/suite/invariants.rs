//! What must hold of the stored rows after any history, checked by reading the tables directly.

use std::collections::BTreeSet;

use sedimentree_core::blob::Blob;
use sedimentree_core::blob::has_meta::HasBlobMeta;
use sedimentree_core::crypto::digest::Digest;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::sedimentree::Sedimentree;
use sqlite_rs::Database;
use sqlite_rs::Sql;
use subduction_crypto::signed::Signed;

async fn column(db: &Database, sql: &Sql, name: &str) -> Vec<Vec<u8>> {
    sql.query(db)
        .await
        .unwrap()
        .rows
        .iter()
        .map(|row| row.get::<Vec<u8>>(name).unwrap())
        .collect()
}

/// Every table, row by row, for comparing a database with itself at another time.
pub(crate) async fn dump(db: &Database) -> Vec<String> {
    let mut lines = Vec::new();
    for (table, order) in [
        ("sedimentree_trees", &["tree_id"][..]),
        ("sedimentree_commits", &["tree_id", "commit_id"]),
        ("sedimentree_fragments", &["tree_id", "fragment_head"]),
    ] {
        let mut select = Sql::new("SELECT * FROM ");
        select.ident(table).push(" ORDER BY ");
        for (index, column) in order.iter().enumerate() {
            if index != 0 {
                select.push(", ");
            }
            select.ident(column);
        }
        let rows = select.query(db).await.unwrap();
        for row in rows.rows {
            lines.push(format!("{table} {row:?}"));
        }
    }
    lines
}

/// The invariants of the module docs, from the file.
pub(crate) async fn assert_invariants(db: &Database) {
    // Rows have a live tree, and a dead tree has no rows (no foreign key says so).
    for table in ["sedimentree_commits", "sedimentree_fragments"] {
        let mut select = Sql::new("SELECT tree_id FROM ");
        select
            .ident(table)
            .push(" WHERE tree_id NOT IN (SELECT tree_id FROM sedimentree_trees WHERE live = 1)");
        let orphans = column(db, &select, "tree_id").await;
        assert!(
            orphans.is_empty(),
            "{table} has rows of a tree that is not live"
        );
    }

    // `rev` is the hive's sequence: the latest is the table's maximum (uniqueness is the index's).
    let revs: BTreeSet<i64> = crate::sqlite::queries::tree_revs(db)
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert!(revs.iter().all(|rev| *rev > 0));

    for tree in crate::sqlite::queries::live_tree_ids(db).await.unwrap() {
        let commits = crate::sqlite::queries::tree_commit_rows(db, tree.clone())
            .await
            .unwrap();
        let fragments = crate::sqlite::queries::tree_fragment_rows(db, tree)
            .await
            .unwrap();
        let mut payload_commits = Vec::new();
        for row in &commits {
            let payload = Signed::<LooseCommit>::try_decode(&row.signed)
                .unwrap()
                .try_decode_trusted_payload()
                .unwrap();
            assert_eq!(payload.head().as_bytes().to_vec(), row.commit_id);
            assert_eq!(Digest::hash(&payload).as_bytes().to_vec(), row.digest);
            assert_eq!(Blob::new(row.blob.clone()).meta(), *payload.blob_meta());
            payload_commits.push(payload);
        }
        let mut payload_fragments = Vec::new();
        for row in &fragments {
            let payload = Signed::<Fragment>::try_decode(&row.signed)
                .unwrap()
                .try_decode_trusted_payload()
                .unwrap();
            assert_eq!(payload.head().as_bytes().to_vec(), row.fragment_head);
            assert_eq!(Digest::hash(&payload).as_bytes().to_vec(), row.digest);
            assert_eq!(Blob::new(row.blob.clone()).meta(), payload.blob_meta());
            payload_fragments.push(payload);
        }
        // Law 1: the rows are their own minimal form.
        let tree = Sedimentree::new(payload_fragments, payload_commits);
        assert!(
            tree.minimize(&CountLeadingZeroBytes) == tree,
            "the stored rows are not minimal"
        );
    }
}
