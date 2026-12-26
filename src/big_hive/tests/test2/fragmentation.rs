//! test2's `fragmentation.rs`, as behaviours (see the coverage ledger for the mapping): a history
//! long enough to cross boundaries of the tree's metric is stored as fragments, and the fragments
//! are what two real hives exchange, store, reload and agree on. The one-hive tests of
//! fragments (`tests/fragments.rs`, `tests/hub_keyhive.rs`) stage trees by hand or write on one hive;
//! this is the same on two, over the real keyhive and the real handshake.

use keyline::power::Power;

use super::heads;
use super::key_count;
use super::peek;
use super::until_converged;
use super::write;
use super::write_until_fragments;
use crate::tests::content::read;
use crate::tests::nodes::Node;
use crate::tests::nodes::link;
use crate::tests::nodes::until;

/// What a node stores of a document's tree: its commits and its fragments.
async fn shape(
    node: &Node,
    doc: keyhive_core::principal::document::id::DocumentId,
) -> (usize, usize) {
    let state = node.doc_head_state(&doc).await.expect("the node holds it");
    (state.loose_commits, state.fragments)
}

/// The owner writes until its tree holds a fragment, then more, before it grants the reader: the
/// reader receives the tree as it is stored (fragments and the loose commits after them, the
/// same shape on both sides), reads all of the history from before the boundary and after it,
/// and both reload it from storage after a restart and stand at the same heads (old
/// `tier6_fragmentation_convergence`, which forced a boundary commit by writing until a hash had
/// a leading zero byte, as the tree's metric does).
#[tokio::test]
async fn a_tree_with_fragments_replicates_and_both_sides_reload_it() {
    let (mut a, mut b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "ancestor", "present").await;
    let boundary = write_until_fragments(&a, doc, 1).await;
    for tail in ["post_boundary_0", "post_boundary_1", "post_boundary_2"] {
        write(&a, doc, tail, "yes").await;
    }
    let (_, fragments) = shape(&a, doc).await;
    assert!(
        fragments >= 1,
        "at least one fragment exists after a boundary change ({boundary} writes)"
    );

    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "ancestor").await.as_deref(), Some("present"));
    assert_eq!(
        read(&b, &doc, "post_boundary_2").await.as_deref(),
        Some("yes")
    );
    until_converged(&[&a, &b], doc).await;
    until("the reader stores the tree as the owner does", async || {
        shape(&b, doc).await == shape(&a, doc).await
    })
    .await;
    let expected_keys = key_count(&a, doc).await;
    assert_eq!(key_count(&b, doc).await, expected_keys);

    // both reload from storage, with no connection: the fragments hydrate to the same history
    let (before_a, before_b) = (heads(&a, doc).await, heads(&b, doc).await);
    a.restart().await;
    b.restart().await;
    for node in [&a, &b] {
        assert_eq!(
            peek(node, doc, "ancestor").await.as_deref(),
            Some("present"),
            "the reloaded document holds what was before the boundary"
        );
        assert_eq!(
            peek(node, doc, "post_boundary_1").await.as_deref(),
            Some("yes")
        );
        assert_eq!(key_count(node, doc).await, expected_keys);
    }
    assert_eq!(heads(&a, doc).await, before_a);
    assert_eq!(heads(&b, doc).await, before_b);
    assert_eq!(before_a, before_b);
    a.shutdown().await;
    b.shutdown().await;
}
