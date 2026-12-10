//! test2's `restart.rs`, as behaviours (see the coverage ledger for the mapping): a restart loses
//! nothing (law L10). What a node held and could write before it is held and writable after, with
//! no connection and no sync, whichever side restarts and in whichever order the membership and
//! the content were made; and what the peers learn afterwards arrives with no round asked for.

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::Wire;
use super::heads;
use super::peek;
use super::write;
use crate::SyncDocError;
use crate::SyncDocReceipt;

#[derive(Debug, Clone, Copy)]
enum Restarts {
    Nobody,
    Owner,
    Reader,
    Both,
}

/// The owner founds a document, writes it and grants the reader before the two have ever
/// connected (the content before the grant, or after it), then `restarts` restart, then they
/// connect: the owner's copy is the same after its restart, with no sync, and the reader reads the
/// content and writes back.
async fn restart_before_the_first_connection(content_first: bool, restarts: Restarts) {
    let (mut a, mut b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    if content_first {
        write(&a, doc, "content", "first").await;
    }
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    if !content_first {
        write(&a, doc, "content", "first").await;
    }
    write(&a, doc, "second", "write").await;
    let before = heads(&a, doc).await;

    if matches!(restarts, Restarts::Owner | Restarts::Both) {
        a.restart().await;
        assert_eq!(
            heads(&a, doc).await,
            before,
            "the owner's copy is what it was, with nobody to sync with"
        );
        write(&a, doc, "after-restart", "still-writable").await;
    }
    if matches!(restarts, Restarts::Reader | Restarts::Both) {
        b.restart().await;
    }
    link(&a, &b).await;

    assert_eq!(read(&b, &doc, "content").await.as_deref(), Some("first"));
    assert_eq!(read(&b, &doc, "second").await.as_deref(), Some("write"));
    if matches!(restarts, Restarts::Owner | Restarts::Both) {
        assert_eq!(
            read(&b, &doc, "after-restart").await.as_deref(),
            Some("still-writable"),
            "a write of the owner's new session is served"
        );
    }
    write(&b, doc, "from-reader", "after-it-all").await;
    assert_eq!(
        read(&a, &doc, "from-reader").await.as_deref(),
        Some("after-it-all")
    );
    a.shutdown().await;
    b.shutdown().await;
}

utils_rs::table_tests! {
    restart_cases tokio,
    (content_first, restarts),
    {
        restart_before_the_first_connection(content_first, restarts).await;
    },
    enable_tracing: false,
    multi_thread: false,
}

restart_cases! {
    membership_first_nobody_restarts: (false, Restarts::Nobody),
    membership_first_owner_restarts: (false, Restarts::Owner),
    membership_first_reader_restarts: (false, Restarts::Reader),
    membership_first_both_restart: (false, Restarts::Both),
    payload_first_nobody_restarts: (true, Restarts::Nobody),
    payload_first_owner_restarts: (true, Restarts::Owner),
    payload_first_reader_restarts: (true, Restarts::Reader),
    payload_first_both_restart: (true, Restarts::Both),
}

/// The payload reaches the reader **before** its membership, in an order the test forces by the
/// order of its calls and not by which node wrote first: the reader asks for the document's tree
/// while it holds no standing, which its own policy refuses (nothing is stored); the nodes then
/// restart or not, the owner grants, the reader reconciles keyhive, and the same ask applies. The
/// reader reads the content and writes back (old `restart.rs`'s `payload_first` cases, which the
/// pipeline's own order made unforced in `restart_cases`).
async fn payload_asked_for_before_membership(owner_restarts: bool, reader_restarts: bool) {
    let (mut a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "content", "first").await;
    let refusal = b
        .node()
        .sync_doc_with_peer(doc, a.local_peer_id())
        .await
        .expect_err("b holds no standing over the document");
    assert!(
        matches!(
            refusal,
            SyncDocError::Policy { .. } | SyncDocError::Unauthorized | SyncDocError::NotFound
        ),
        "{refusal:?}"
    );
    assert!(
        b.doc_head_state(&doc).await.is_none(),
        "the refused ask left no row, as no tree"
    );

    if owner_restarts {
        a.restart().await;
    }
    if reader_restarts {
        b.restart().await;
    }
    if owner_restarts || reader_restarts {
        link(&a, &b).await;
    }
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    write(&a, doc, "second", "write").await;

    b.node()
        .sync_keyhive_with_peer(a.local_peer_id())
        .await
        .expect("b reconciles keyhive with a");
    assert_eq!(
        b.node()
            .sync_doc_with_peer(doc, a.local_peer_id())
            .await
            .expect("b pulls from a"),
        SyncDocReceipt::Applied
    );
    assert_eq!(peek(&b, doc, "content").await.as_deref(), Some("first"));
    assert_eq!(peek(&b, doc, "second").await.as_deref(), Some("write"));
    write(&b, doc, "from-reader", "after-it-all").await;
    assert_eq!(
        read(&a, &doc, "from-reader").await.as_deref(),
        Some("after-it-all")
    );
    a.shutdown().await;
    b.shutdown().await;
}

utils_rs::table_tests! {
    forced_order_cases tokio,
    (owner_restarts, reader_restarts),
    {
        payload_asked_for_before_membership(owner_restarts, reader_restarts).await;
    },
    enable_tracing: false,
    multi_thread: false,
}

forced_order_cases! {
    payload_first_nobody_restarts: (false, false),
    payload_first_owner_restarts: (true, false),
    payload_first_reader_restarts: (false, true),
    payload_first_both_restart: (true, true),
}

/// A write made while the two are apart is pulled after the reader restarts, with no round and no
/// document ask asked for. The reader's session with the owner ends, the owner then writes content
/// the reader has no copy of, and the reader reopens on its database: its peer cursors are
/// persisted with the old session's position, so the new connection must resume from them rather
/// than settle past what the reader lacks, and the write must arrive without anyone driving a sync.
/// The `restart_cases` table restarts a reader whose connection never carried this content, so
/// nothing there can fail in this way — this is the liveness half of law L10 (a restart loses no
/// write), where the lost write is one made *during* the outage.
#[tokio::test]
async fn a_write_while_apart_is_pulled_after_the_readers_restart_with_no_ask() {
    let (a, mut b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "before").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "title").await.as_deref(), Some("before"));

    wire.cut().await;
    drop(wire);
    write(&a, doc, "while-apart", "written").await;
    b.restart().await;
    link(&a, &b).await;

    assert_eq!(
        read(&b, &doc, "while-apart").await.as_deref(),
        Some("written"),
        "the write made while apart arrives with no round asked for"
    );
    assert_eq!(
        heads(&a, doc).await,
        heads(&b, doc).await,
        "the reader caught the whole tree up, not only the one key"
    );
    let state = b.doc_head_state(&doc).await.expect("b holds the tree");
    assert_eq!(
        state.automerge_heads_rev, state.tree_rev,
        "b's live copy caught up to everything it stores"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// Both ends restart after they converged: each still holds the document exactly as it was, with
/// no connection, can still write it, and what they write in the new sessions reaches the other.
#[tokio::test]
async fn both_endpoints_restart_and_the_document_is_as_it_was() {
    let (mut a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "owner", "wrote").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "owner").await.as_deref(), Some("wrote"));
    write(&b, doc, "editor", "wrote").await;
    assert_eq!(read(&a, &doc, "editor").await.as_deref(), Some("wrote"));
    let (owner_before, editor_before) = (heads(&a, doc).await, heads(&b, doc).await);
    assert_eq!(owner_before, editor_before, "they had converged");

    a.restart().await;
    b.restart().await;
    assert_eq!(heads(&a, doc).await, owner_before);
    assert_eq!(heads(&b, doc).await, editor_before);
    assert_eq!(read(&b, &doc, "owner").await.as_deref(), Some("wrote"));

    write(&a, doc, "owner-again", "after-restart").await;
    write(&b, doc, "editor-again", "after-restart").await;
    link(&a, &b).await;
    assert_eq!(
        read(&a, &doc, "editor-again").await.as_deref(),
        Some("after-restart")
    );
    assert_eq!(
        read(&b, &doc, "owner-again").await.as_deref(),
        Some("after-restart")
    );
    assert_eq!(heads(&a, doc).await, heads(&b, doc).await);
    a.shutdown().await;
    b.shutdown().await;
}

/// After the reader restarts, what the owner does next reaches it with no round asked for: a
/// write to the document it holds and a new document it is granted.
#[tokio::test]
async fn after_a_restart_a_change_and_a_new_membership_arrive_on_their_own() {
    let (a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "k", "v1").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "k").await.as_deref(), Some("v1"));

    b.restart().await;
    link(&a, &b).await;
    write(&a, doc, "k2", "v2").await;
    let second = a.create_doc().await.unwrap();
    write(&a, second, "k", "new-document").await;
    a.grant_doc_access(second, b.local_peer_id(), Power::Read)
        .await
        .unwrap();

    assert_eq!(read(&b, &doc, "k2").await.as_deref(), Some("v2"));
    assert_eq!(
        read(&b, &second, "k").await.as_deref(),
        Some("new-document")
    );
    a.shutdown().await;
    b.shutdown().await;
}
