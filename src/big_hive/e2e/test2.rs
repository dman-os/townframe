//! test2's behaviours, written natively against the hive. `big_repo`'s test2 suite drove its
//! nodes by hand, one `sync_*` call per step, and so could assert states between its rounds; the
//! hive runs its own rounds and pulls, so each test here states the behaviour and waits on a
//! public condition of the hive ([`BigHive::agent_access_on`], [`BigHive::keyhive_events_for`],
//! a read returning the value) for the outcome. `docs/scratch/test2-coverage.md` says which
//! test2 test each of these covers and which behaviours are still uncovered.

mod access_matrix;
mod encryption;
mod keyhive_rpc;
mod notifications;
mod restart;
mod revocation;
mod stress;
mod topologies;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use keyhive_core::principal::document::id::DocumentId;

use super::nodes::Node;

/// Write `value` at `key` of `doc`, which `node` holds.
async fn write(node: &Node, doc: DocumentId, key: &'static str, value: &'static str) {
    let handle = node
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("the node holds the document");
    handle
        .with_document(move |tx| tx.put(ROOT, key, value))
        .await
        .expect("the write commits");
}

/// The string at `key` of the node's copy of `doc` as it is now, without waiting for anything to
/// arrive: `None` if the node does not hold the document or the key is not there.
async fn peek(node: &Node, doc: DocumentId, key: &'static str) -> Option<String> {
    let handle = node.get_doc(&doc).await.unwrap().into_ready(doc).ok()?;
    handle
        .with_document_read(move |doc| {
            doc.get(ROOT, key)
                .expect("a read of a key")
                .map(|(value, _)| value.into_string().expect("a string value"))
        })
        .await
        .expect("a read")
}

/// Whether any byte `node`'s database stores holds `needle`: every column of every table, so
/// that a plaintext left in a commit, a fragment, a keyhive row or anywhere else is found. The
/// scan is of the values as SQLite stores them (text and blobs).
async fn stored_anywhere(node: &Node, needle: &[u8]) -> bool {
    use sqlite_rs::SqlValue;

    let db = node.db();
    let tables = db
        .query(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
            (),
        )
        .await
        .expect("the database lists its tables");
    for table in tables.rows {
        let name = table.get::<String>("name").expect("a table name");
        let rows = db
            .query(&format!("SELECT * FROM \"{name}\""), ())
            .await
            .expect("the database reads a table");
        for row in rows.rows {
            for value in row.into_values() {
                let found = match value {
                    SqlValue::Text(text) => text
                        .as_bytes()
                        .windows(needle.len())
                        .any(|window| window == needle),
                    SqlValue::Blob(bytes) => {
                        bytes.windows(needle.len()).any(|window| window == needle)
                    }
                    SqlValue::Null | SqlValue::Integer(_) | SqlValue::Real(_) => false,
                };
                if found {
                    return true;
                }
            }
        }
    }
    false
}

/// The heads of `node`'s copy of `doc`, sorted, once it reads at all (a read of a document that is
/// not yet readable here waits for it).
async fn heads(node: &Node, doc: DocumentId) -> Vec<automerge::ChangeHash> {
    let handle = node.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    let mut heads = handle
        .with_document_read(|doc| doc.get_heads())
        .await
        .expect("the node reads its own copy");
    heads.sort();
    heads
}
