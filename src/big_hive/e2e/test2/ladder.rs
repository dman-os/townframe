//! test2's `ladder.rs`, as behaviours (see the coverage ledger for the mapping): the two-node
//! ladder from the first replication up to the long history that is rehydrated, diverged and
//! reopened. Each rung is a smoke test of what the one before it stands on, and each ends with
//! the two nodes at the same heads (the old "Tier 0" parity of the sedimentree and of what is
//! materialized).

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::Wire;
use super::heads;
use super::key_count;
use super::peek;
use super::shared;
use super::until_converged;
use super::write;
use super::write_until_fragments;

/// A document that exists before the two nodes ever connect is replicated by the connection and
/// the grant that follows it, whichever of the two came first: `a` writes, the nodes connect,
/// then `a` grants (old `tier1_document_created_before_connection_replicates`).
#[tokio::test]
async fn a_document_written_before_the_connection_replicates_once_it_is_granted() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    introduce(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "before connection").await;
    link(&a, &b).await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();

    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("before connection")
    );
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// The first rung: a document founded on a connected node and granted replicates, and the two
/// trees agree commit for commit (old `tier1_connected_document_replicates_and_preserves_head_parity`).
#[tokio::test]
async fn a_connected_document_replicates_and_both_sides_hold_the_same_tree() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "ladder rung 1").await;

    until_converged(&[&a, &b], doc).await;
    let (ours, theirs) = (
        a.doc_head_state(&doc).await.unwrap(),
        b.doc_head_state(&doc).await.unwrap(),
    );
    assert_eq!(
        (ours.loose_commits, ours.fragments),
        (theirs.loose_commits, theirs.fragments),
        "the same history is the same commits and fragments"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// The second rung: an edit of the owner after the first replication reaches the reader (old
/// `tier1_connected_document_update_propagates_to_reader_after_first_replication`).
#[tokio::test]
async fn an_update_after_the_first_replication_reaches_the_reader() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "first rung").await;

    write(&a, doc, "title", "second rung").await;
    assert_eq!(peek(&a, doc, "title").await.as_deref(), Some("second rung"));
    until("the reader reads the update", async || {
        peek(&b, doc, "title").await.as_deref() == Some("second rung")
    })
    .await;
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// The third rung: an editor's edit propagates back to the owner (old
/// `tier1_reader_edit_propagates_back_to_owner`).
#[tokio::test]
async fn an_editors_edit_propagates_back_to_the_owner() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "owner value").await;

    write(&b, doc, "title", "editor value").await;
    until("the owner reads the edit", async || {
        peek(&a, doc, "title").await.as_deref() == Some("editor value")
    })
    .await;
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// Divergent edits made while the nodes are apart converge when they meet, each keeping both
/// branches (old `tier1_divergent_edits_converge_bidirectionally`).
#[tokio::test]
async fn divergent_edits_converge_bidirectionally() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "base").await;
    wire.cut().await;

    write(&a, doc, "owner_note", "owner branch").await;
    write(&b, doc, "editor_note", "editor branch").await;
    assert_ne!(heads(&a, doc).await, heads(&b, doc).await);

    wire.heal().await;
    for node in [&a, &b] {
        assert_eq!(
            read(node, &doc, "owner_note").await.as_deref(),
            Some("owner branch"),
            "a node is missing the owner branch"
        );
        assert_eq!(
            read(node, &doc, "editor_note").await.as_deref(),
            Some("editor branch"),
            "a node is missing the editor branch"
        );
    }
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// The largest rung: a long history, with fragments, is replicated to an editor; the editor
/// restarts and rehydrates it from storage, both write divergent branches, they converge, the
/// editor restarts again and reads everything it converged to (old
/// `tier1_long_history_rehydrate_mutate_diverge_and_reopen`).
#[tokio::test]
async fn a_long_history_survives_rehydration_divergence_and_a_reopen() {
    let (a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    let written = write_until_fragments(&a, doc, 1).await;
    write(&a, doc, "title", "long history base").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("long history base")
    );
    until_converged(&[&a, &b], doc).await;
    assert!(
        b.doc_head_state(&doc).await.unwrap().fragments >= 1,
        "the editor holds the history as fragments too ({written} changes)"
    );

    // the editor reopens, rehydrating the history from storage, and writes; the owner writes its
    // own branch, concurrently
    b.restart().await;
    link(&a, &b).await;
    write(&b, doc, "editor_after_rehydrate", "editor branch").await;
    write(&a, doc, "owner_branch", "owner branch").await;
    for node in [&a, &b] {
        assert_eq!(
            read(node, &doc, "owner_branch").await.as_deref(),
            Some("owner branch"),
            "a node is missing the owner branch"
        );
        assert_eq!(
            read(node, &doc, "editor_after_rehydrate").await.as_deref(),
            Some("editor branch"),
            "a node is missing the editor branch"
        );
    }
    until_converged(&[&a, &b], doc).await;

    b.restart().await;
    assert_eq!(
        peek(&b, doc, "owner_branch").await.as_deref(),
        Some("owner branch")
    );
    assert_eq!(
        peek(&b, doc, "editor_after_rehydrate").await.as_deref(),
        Some("editor branch")
    );
    assert_eq!(
        key_count(&b, doc).await,
        written + 3,
        "every change of the history, the title and the two branches"
    );
    link(&a, &b).await;
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}
