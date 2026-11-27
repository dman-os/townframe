//! test2's behaviours, written natively against the hive. `big_repo`'s test2 suite drove its
//! nodes by hand, one `sync_*` call per step, and so could assert states between its rounds; the
//! hive runs its own rounds and pulls, so each test here states the behaviour and waits on a
//! public condition of the hive ([`BigHive::agent_access_on`], [`BigHive::keyhive_events_for`],
//! a read returning the value) for the outcome. `docs/scratch/test2-coverage.md` says which
//! test2 test each of these covers and which behaviours are still uncovered.

mod keyhive_rpc;
mod revocation;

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
