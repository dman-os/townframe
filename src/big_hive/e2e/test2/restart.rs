//! test2's `restart.rs`, as behaviours (see the coverage ledger for the mapping): a restart loses
//! nothing (law L10). What a node held and could write before it is held and writable after, with
//! no connection and no sync, whichever side restarts and in whichever order the membership and
//! the content were made; and what the peers learn afterwards arrives with no round asked for.

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::heads;
use super::write;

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
