//! test2's `encryption.rs`, as behaviours (see the coverage ledger for the mapping): what the
//! hive stores is ciphertext (law L14), so a node that holds a document's tree without the keys
//! to read it, or that was revoked from it, learns nothing from its own disk, and a member reads
//! what it is entitled to however long ago it was written and across restarts.
//!
//! A `Relay` is a node whose own identity holds [`Power::Relay`] over the document: ciphertext
//! may travel to it and it can hold the tree, and it is never a reader.

use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::link;
use super::super::nodes::until;
use super::stored_anywhere;
use super::write;
use crate::document::Rejected;

const SECRET: &str = "plaintext-that-must-never-rest-on-a-disk";
const EDITORS: &str = "what-the-editor-wrote-is-no-more-readable";

/// An owner, an editor that wrote too and a relay, all converged on one document.
async fn converged_with_a_relay() -> (
    Node,
    Node,
    Node,
    keyhive_core::principal::document::id::DocumentId,
) {
    let (a, b, relay) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&a, &relay).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", SECRET).await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    a.grant_doc_access(doc, relay.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some(SECRET));
    write(&b, doc, "editor", EDITORS).await;
    assert_eq!(read(&a, &doc, "editor").await.as_deref(), Some(EDITORS));
    (a, b, relay, doc)
}

/// Every disk of a document's owner, its editor and a relay of it stores only ciphertext of what
/// was written: no byte of any table holds the text.
#[tokio::test]
async fn no_disk_holds_what_was_written_in_the_clear() {
    let (a, b, relay, doc) = converged_with_a_relay().await;
    until("the relay holds both writes' tree", async || {
        // a relay's tree catches up with the owner's, whose automerge_heads it was told of
        relay
            .doc_head_state(&doc)
            .await
            .is_some_and(|state| state.loose_commits + state.fragments >= 2)
    })
    .await;

    // the scan can see what a disk holds: the keyhive stores the node's own identity
    assert!(stored_anywhere(&a, &a.local_peer_id().to_bytes()).await);
    for (who, node) in [("owner", &a), ("editor", &b), ("relay", &relay)] {
        assert!(
            node.doc_head_state(&doc)
                .await
                .is_some_and(|state| state.loose_commits + state.fragments > 0),
            "the {who} stores the document's commits"
        );
        for text in [SECRET, EDITORS] {
            assert!(
                !stored_anywhere(node, text.as_bytes()).await,
                "the {who}'s database holds no byte of {text:?}"
            );
        }
    }
    a.shutdown().await;
    b.shutdown().await;
    relay.shutdown().await;
}

/// A node that holds a document's tree (it may be sent ciphertext) and has no key to it cannot
/// read it: the hive refuses the read rather than answering from what it stores.
#[tokio::test]
async fn a_node_holding_the_tree_without_the_key_cannot_read_it() {
    let (a, b, relay, doc) = converged_with_a_relay().await;
    until("the relay holds the tree", async || {
        relay
            .doc_head_state(&doc)
            .await
            .is_some_and(|state| state.loose_commits + state.fragments > 0)
    })
    .await;
    let handle = relay.get_doc(&doc).await.unwrap().into_ready(doc).unwrap();
    let refused = handle.with_document_read(|doc| doc.get_heads().len()).await;
    assert!(
        matches!(refused, Err(Rejected::Unreadable)),
        "a relay's read is refused: {:?}",
        refused.map_err(|_| ())
    );
    drop(handle);
    a.shutdown().await;
    b.shutdown().await;
    relay.shutdown().await;
}

/// A member decrypts what was written before it joined and what is written after, and what it
/// writes in turn is decrypted by the owner.
#[tokio::test]
async fn a_member_decrypts_what_was_written_before_and_after_it_joined() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "pre", "before-the-grant").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    write(&a, doc, "post", "after-the-grant").await;

    assert_eq!(
        read(&b, &doc, "pre").await.as_deref(),
        Some("before-the-grant")
    );
    assert_eq!(
        read(&b, &doc, "post").await.as_deref(),
        Some("after-the-grant")
    );
    write(&b, doc, "member", "from-the-member").await;
    assert_eq!(
        read(&a, &doc, "member").await.as_deref(),
        Some("from-the-member")
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// What a reader was revoked before never reaches its disk: the post-revocation text is on no
/// byte it stores (and its tree does not move, see the revocation tests).
#[tokio::test]
async fn what_is_written_after_a_revocation_is_not_on_the_revoked_readers_disk() {
    const AFTER: &str = "written-after-the-revocation";
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "before", "read-before").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(
        read(&b, &doc, "before").await.as_deref(),
        Some("read-before")
    );

    a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
    until("b learns it was revoked", async || {
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await
            .is_none()
    })
    .await;
    write(&a, doc, "after", AFTER).await;
    let control = a.create_doc().await.unwrap();
    write(&a, control, "k", "control").await;
    a.grant_doc_access(control, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &control, "k").await.as_deref(), Some("control"));

    assert!(!stored_anywhere(&b, AFTER.as_bytes()).await);
    a.shutdown().await;
    b.shutdown().await;
}

/// The keys a node keeps survive its restart: after both nodes restart, history still decrypts
/// on the reader, what the owner writes in the new session decrypts too, and the reader writes.
#[tokio::test]
async fn history_still_decrypts_after_every_node_restarts() {
    let (mut a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "history", "from-the-first-session").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    assert_eq!(
        read(&b, &doc, "history").await.as_deref(),
        Some("from-the-first-session")
    );

    a.restart().await;
    b.restart().await;
    assert_eq!(
        read(&b, &doc, "history").await.as_deref(),
        Some("from-the-first-session"),
        "no connection yet: the reader's own keys and tree decrypt it"
    );
    link(&a, &b).await;
    write(&a, doc, "next", "from-the-second-session").await;
    assert_eq!(
        read(&b, &doc, "next").await.as_deref(),
        Some("from-the-second-session")
    );
    write(&b, doc, "back", "from-the-reader").await;
    assert_eq!(
        read(&a, &doc, "back").await.as_deref(),
        Some("from-the-reader")
    );
    a.shutdown().await;
    b.shutdown().await;
}
