//! test2's `convergence.rs`, as behaviours (see the coverage ledger for the mapping): what a sync
//! brings is exactly what the peer lacks, a sync that brings nothing changes nothing, and writes
//! made while the two nodes were apart (or while a sync is in flight) all survive and agree.
//!
//! The old tests asserted between their syncs, which the hive's own pipeline does not allow
//! unless the nodes are really apart: [`Wire`] cuts the transport, and the two calls of the
//! sync API ([`BigHive::sync_doc_with_peer`](crate::BigHive::sync_doc_with_peer) and its
//! keyhive twin) are the barriers whose receipts say that the Document applied what the round
//! brought.

use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::link;
use super::super::nodes::until;
use super::Wire;
use super::heads;
use super::peek;
use super::shared;
use super::until_converged;
use super::write;
use crate::SyncDocReceipt;

/// Where `node`'s copy of the document stands in storage: the tree's revision and how many
/// commits and fragments it holds.
async fn stored(
    node: &Node,
    doc: keyhive_core::principal::document::id::DocumentId,
) -> (u64, usize) {
    let state = node.doc_head_state(&doc).await.expect("the node holds it");
    (state.tree_rev, state.loose_commits + state.fragments)
}

/// A sync of what the peer already holds changes nothing: not the tree, not the heads, and the
/// receipt says the Document applied it (old `tier4_repeated_sync_is_idempotent` and
/// `tier4_rapid_fire_then_idle_sync_converges_once`, whose six rapid writes are one history).
#[tokio::test]
async fn a_sync_of_what_the_peer_already_holds_changes_nothing() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "idempotent").await;
    for index in 0..6 {
        write(&a, doc, "rapid", ["0", "1", "2", "3", "4", "5"][index]).await;
    }
    until("b holds the last of the burst", async || {
        peek(&b, doc, "rapid").await.as_deref() == Some("5")
    })
    .await;
    let (tree, heads_before) = (stored(&b, doc).await, heads(&b, doc).await);

    for _ in 0..2 {
        assert_eq!(
            b.node()
                .sync_doc_with_peer(doc, a.local_peer_id())
                .await
                .expect("b pulls from a"),
            SyncDocReceipt::Applied
        );
    }
    assert_eq!(stored(&b, doc).await, tree, "nothing was stored");
    assert_eq!(heads(&b, doc).await, heads_before);
    assert_eq!(heads(&a, doc).await, heads_before);
    assert_eq!(peek(&b, doc, "rapid").await.as_deref(), Some("5"));
    a.shutdown().await;
    b.shutdown().await;
}

/// A write on one side while the two are apart breaks their agreement, and the next sync restores
/// it, bringing exactly the one commit the peer lacked and no more (old
/// `tier4_new_data_breaks_convergence_then_restores_it` and
/// `tier4_delta_sync_advances_only_the_new_frontier`: the delta is one commit, where an
/// implementation that sent the whole tree again would store the same set and fail the old one
/// no better, which is why the new count is the commits stored, not what crossed).
#[tokio::test]
async fn a_write_while_apart_breaks_agreement_and_a_sync_restores_it_with_one_commit() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "delta-base").await;
    until_converged(&[&a, &b], doc).await;
    let (rev_before, commits_before) = stored(&b, doc).await;
    wire.cut().await;

    write(&a, doc, "phase", "new-data").await;
    assert_ne!(
        heads(&a, doc).await,
        heads(&b, doc).await,
        "a new local write advances a's frontier alone"
    );
    assert_eq!(peek(&b, doc, "phase").await, None);

    wire.heal().await;
    // a's write carries a key update that b's keyhive must have to open it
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
    assert_eq!(peek(&b, doc, "phase").await.as_deref(), Some("new-data"));
    assert_eq!(heads(&a, doc).await, heads(&b, doc).await);
    let (rev_after, commits_after) = stored(&b, doc).await;
    assert!(rev_after > rev_before);
    assert_eq!(
        commits_after,
        commits_before + 1,
        "b stored the one commit it lacked"
    );
    a.shutdown().await;
    b.shutdown().await;
}

/// A document whose handles are all dropped, and whose machine the hive has stopped, still
/// receives what the owner writes next and reads it when opened again (old
/// `tier4_evicted_doc_can_sync_and_materialize_again`).
#[tokio::test]
async fn an_evicted_document_receives_and_reads_what_arrives_while_it_is_stopped() {
    let mut config = crate::Config::default();
    config.hub.document.machine.idle_ttl = std::time::Duration::from_millis(5);
    config.hub.hub.interest_grace = std::time::Duration::from_millis(5);
    config.backoff = Node::config().backoff;
    let (a, b) = (Node::open(1).await, Node::open_with(2, config).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Read, "eviction").await;
    b.until_evicted().await;

    write(&a, doc, "after_drop", "received").await;
    assert_eq!(
        read(&b, &doc, "after_drop").await.as_deref(),
        Some("received")
    );
    assert_eq!(heads(&a, doc).await, heads(&b, doc).await);
    a.shutdown().await;
    b.shutdown().await;
}

/// A document written through a handle that is dropped, and whose machine the hive then stops,
/// reads back from storage when it is opened again, with nothing in memory (old
/// `with_document_roundtrip_rehydrates_from_storage`).
#[tokio::test]
async fn a_document_that_was_evicted_reads_back_from_storage() {
    let mut config = crate::Config::default();
    config.hub.document.machine.idle_ttl = std::time::Duration::from_millis(5);
    config.hub.hub.interest_grace = std::time::Duration::from_millis(5);
    let a = Node::open_with(1, config).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "first", "one").await;
    write(&a, doc, "second", "two").await;
    let before = heads(&a, doc).await;
    a.until_evicted().await;

    assert_eq!(peek(&a, doc, "first").await.as_deref(), Some("one"));
    assert_eq!(peek(&a, doc, "second").await.as_deref(), Some("two"));
    assert_eq!(heads(&a, doc).await, before);
    a.shutdown().await;
}

/// Both editors write while apart, and the two branches merge when they meet: each reads both
/// branches, they stand at the same heads, and what decrypts on one decrypts on the other (old
/// `tier4_fork_then_merge_preserves_decryption`, which is also EN6).
#[tokio::test]
async fn a_fork_merges_and_both_branches_decrypt_on_both_sides() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "merge-base").await;
    wire.cut().await;

    write(&a, doc, "owner_branch", "kept").await;
    write(&b, doc, "editor_branch", "kept").await;
    assert_ne!(heads(&a, doc).await, heads(&b, doc).await);

    wire.heal().await;
    for (node, peer) in [(&b, &a), (&a, &b)] {
        node.node()
            .sync_keyhive_with_peer(peer.local_peer_id())
            .await
            .expect("a keyhive round");
        assert_eq!(
            node.node()
                .sync_doc_with_peer(doc, peer.local_peer_id())
                .await
                .expect("a pull"),
            SyncDocReceipt::Applied
        );
    }
    for node in [&a, &b] {
        assert_eq!(
            peek(node, doc, "owner_branch").await.as_deref(),
            Some("kept")
        );
        assert_eq!(
            peek(node, doc, "editor_branch").await.as_deref(),
            Some("kept")
        );
    }
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// Both editors write while a pull is in flight: the pull, the owner's write and the editor's
/// write run at once, and what each wrote is on both sides afterwards, at the same heads (old
/// `tier4_concurrent_edit_while_sync_in_flight`).
#[tokio::test]
async fn edits_made_while_a_sync_is_in_flight_survive_it_and_converge() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = shared(&a, &b, Power::Edit, "concurrent-sync").await;

    let (pulled, (), ()) = tokio::join!(
        a.node().sync_doc_with_peer(doc, b.local_peer_id()),
        write(&a, doc, "field_a", "from_left"),
        write(&b, doc, "field_b", "from_right"),
    );
    pulled.expect("the pull completes");

    for (node, peer) in [(&b, &a), (&a, &b)] {
        node.node()
            .sync_keyhive_with_peer(peer.local_peer_id())
            .await
            .expect("a keyhive round");
        node.node()
            .sync_doc_with_peer(doc, peer.local_peer_id())
            .await
            .expect("a follow-up pull");
    }
    for node in [&a, &b] {
        assert_eq!(
            read(node, &doc, "field_a").await.as_deref(),
            Some("from_left")
        );
        assert_eq!(
            read(node, &doc, "field_b").await.as_deref(),
            Some("from_right")
        );
    }
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}
