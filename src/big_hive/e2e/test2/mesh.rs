//! The rest of test2's `topologies.rs`, as behaviours (see the coverage ledger for the mapping):
//! nodes joined in a triangle, a cycle (the old "partial mesh") and across a partition, where a
//! document arrives by more than one road, the roads are cut and joined again, and a member that
//! was away learns its standing late. `topologies.rs` has the line, the star and the relay.
//!
//! The old tests named the peer each node pulled from (`b_a.sync_doc_with_peer`, `c_b...`), which
//! the hive's own pipeline chooses; where the road a copy travelled is the claim, these use
//! [`BigHive::sync_doc_with_peer`](crate::BigHive::sync_doc_with_peer), whose receipt says the
//! Document applied what that peer gave. The old tests granted a public agent so that nodes that
//! never met could read; the hive's pinned keyhive has no public agent (AM10 in the ledger), so
//! each reader is granted by name, and the owner holds each reader's contact card.

use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::Wire;
use super::heads;
use super::peek;
use super::until_converged;
use super::until_power;
use super::write;
use crate::SyncDocError;
use crate::SyncDocReceipt;

/// What `node` stores of the document's tree: commits and fragments.
async fn stored(node: &Node, doc: DocumentId) -> usize {
    node.doc_head_state(&doc)
        .await
        .map_or(0, |state| state.loose_commits + state.fragments)
}

/// Pull `doc` from `peer` as `node` does after a keyhive round with it: the receipt says the
/// Document applied what `peer` gave.
async fn pull(node: &Node, peer: &Node, doc: DocumentId) {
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

/// Four nodes in a cycle A-B-C-D-A, with every road in the cycle open, and the owner (A) holding
/// the cards of the two it is not joined to.
async fn cycle() -> [Node; 4] {
    let nodes = [
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
        Node::open(4).await,
    ];
    for (x, y) in [(0, 1), (1, 2), (2, 3), (3, 0)] {
        link(&nodes[x], &nodes[y]).await;
    }
    introduce(&nodes[0], &nodes[2]).await;
    nodes
}

/// Three nodes each joined to the other two: both readers get the document, one from the owner
/// and the other from the first reader and not the owner, and all three stand at the same heads
/// (old `tier3_triangle_replication`).
#[tokio::test]
async fn a_triangle_replicates_whichever_road_a_copy_travels() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    for (x, y) in [(&a, &b), (&b, &c), (&c, &a)] {
        link(x, y).await;
    }
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "triangle-doc").await;
    for reader in [&b, &c] {
        a.grant_doc_access(doc, reader.local_peer_id(), Power::Read)
            .await
            .unwrap();
    }

    until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
    pull(&b, &a, doc).await;
    pull(&c, &b, doc).await;
    for reader in [&b, &c] {
        assert_eq!(
            peek(reader, doc, "title").await.as_deref(),
            Some("triangle-doc")
        );
    }
    until_converged(&[&a, &b, &c], doc).await;
    for node in [&b, &c] {
        let owed = a.keyhive_events_for(node.local_peer_id()).await;
        assert!(
            owed.is_subset(&node.keyhive_events_for(node.local_peer_id()).await),
            "a node holds what the owner would send it"
        );
    }
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A cycle of four nodes: every node has a road to every other and none is joined to all. The
/// document is pulled one hop at a time along A, B, C, D, and the D-A road is not used, and
/// all four end at the same heads (old `tier3_partial_mesh_replication`).
#[tokio::test]
async fn a_cycle_replicates_hop_by_hop_along_one_side() {
    let [a, b, c, d] = cycle().await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "partial-mesh").await;
    for reader in [&b, &c, &d] {
        a.grant_doc_access(doc, reader.local_peer_id(), Power::Read)
            .await
            .unwrap();
    }

    pull(&b, &a, doc).await;
    pull(&c, &b, doc).await;
    pull(&d, &c, doc).await;
    assert_eq!(
        peek(&d, doc, "title").await.as_deref(),
        Some("partial-mesh")
    );
    until_converged(&[&a, &b, &c, &d], doc).await;
    for node in [a, b, c, d] {
        node.shutdown().await;
    }
}

/// A document reaches a node by two roads, the long way round the cycle (A, B, C, D) and the
/// short one (A, D): the second delivery is harmless: it stores nothing new, the nodes stand at one
/// set of heads, and every node stores the same tree as the owner (old
/// `tier3_duplicate_delivery_harmless`).
#[tokio::test]
async fn a_document_delivered_by_two_roads_is_stored_once() {
    let [a, b, c, d] = cycle().await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "dup-delivery").await;
    for reader in [&b, &c, &d] {
        a.grant_doc_access(doc, reader.local_peer_id(), Power::Read)
            .await
            .unwrap();
    }

    pull(&b, &a, doc).await;
    pull(&c, &b, doc).await;
    pull(&d, &c, doc).await;
    let held = stored(&d, doc).await;
    pull(&d, &a, doc).await;
    assert_eq!(
        stored(&d, doc).await,
        held,
        "the second road brought nothing new"
    );
    until_converged(&[&a, &b, &c, &d], doc).await;
    for node in [&b, &c, &d] {
        assert_eq!(stored(node, doc).await, stored(&a, doc).await);
    }
    assert_eq!(
        peek(&d, doc, "title").await.as_deref(),
        Some("dup-delivery")
    );
    for node in [a, b, c, d] {
        node.shutdown().await;
    }
}

/// Two nodes that are partitioned, the owner writing while they are: they converge when the
/// partition heals, and the reader reads what was written during it (old
/// `tier3_partition_then_heal`).
#[tokio::test]
async fn a_partition_heals_and_the_reader_reads_what_was_written_during_it() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&a, &b).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "partition-start").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(
        read(&b, &doc, "title").await.as_deref(),
        Some("partition-start")
    );

    wire.cut().await;
    write(&a, doc, "phase", "partitioned-write").await;
    assert_eq!(peek(&b, doc, "phase").await, None);

    wire.heal().await;
    assert_eq!(
        read(&b, &doc, "phase").await.as_deref(),
        Some("partitioned-write"),
        "the reader sees content written during the partition"
    );
    until_converged(&[&a, &b], doc).await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A cycle of four, converged, is split in two halves by cutting A-B and C-D, and an editor in
/// each half writes; when the roads join again all four nodes hold both branches and the same
/// heads (old `tier3_partial_mesh_partition_heal`).
#[tokio::test]
async fn a_cycle_split_in_two_halves_merges_both_branches_when_it_heals() {
    let (a, b, c, d) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
        Node::open(4).await,
    );
    let mut a_b = Wire::open(&a, &b).await;
    let mut c_d = Wire::open(&c, &d).await;
    let _b_c = Wire::open(&b, &c).await;
    let _d_a = Wire::open(&d, &a).await;
    introduce(&a, &c).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "mesh-partition").await;
    for editor in [&b, &c, &d] {
        a.grant_doc_access(doc, editor.local_peer_id(), Power::Edit)
            .await
            .unwrap();
    }
    for node in [&b, &c, &d] {
        assert_eq!(
            read(node, &doc, "title").await.as_deref(),
            Some("mesh-partition")
        );
    }
    until_converged(&[&a, &b, &c, &d], doc).await;

    // the halves are {B, C} and {D, A}
    a_b.cut().await;
    c_d.cut().await;
    write(&a, doc, "owner_branch", "from-a").await;
    write(&c, doc, "reader_branch", "from-c").await;
    assert_ne!(heads(&a, doc).await, heads(&c, doc).await);

    a_b.heal().await;
    c_d.heal().await;
    for node in [&a, &b, &c, &d] {
        assert_eq!(
            read(node, &doc, "owner_branch").await.as_deref(),
            Some("from-a")
        );
        assert_eq!(
            read(node, &doc, "reader_branch").await.as_deref(),
            Some("from-c")
        );
    }
    until_converged(&[&a, &b, &c, &d], doc).await;
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
    d.shutdown().await;
}

/// A reader that was away when the owner founded, wrote and granted learns its standing when the
/// partition heals, and has it **the moment its keyhive round returns** (no waiting: the round's
/// ingest is what the call waits for), then reads the document (old
/// `tier3_late_peer_learns_grant_after_partition_heal`, whose bisect legs searched for which round
/// delivered the grant; the call's receipt is that answer).
#[tokio::test]
async fn a_late_peer_learns_its_grant_when_the_partition_heals() {
    let (owner, reader) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&owner, &reader).await;
    wire.cut().await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "title", "late-learn").await;
    owner
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(
        reader
            .agent_access_on(reader.local_peer_id(), doc.into())
            .await,
        None
    );

    wire.heal().await;
    reader
        .node()
        .sync_keyhive_with_peer(owner.local_peer_id())
        .await
        .expect("the reader reconciles keyhive with the owner");
    assert_eq!(
        reader
            .agent_access_on(reader.local_peer_id(), doc.into())
            .await,
        Some(Power::Read),
        "the grant arrived with the round"
    );
    pull(&reader, &owner, doc).await;
    assert_eq!(
        peek(&reader, doc, "title").await.as_deref(),
        Some("late-learn")
    );
    owner.shutdown().await;
    reader.shutdown().await;
}

/// A grant made while the two are apart reaches the peer **on its own** when they connect again:
/// nothing asks for a round and nothing pulls the document by hand, which is the automatic half of
/// [`a_late_peer_learns_its_grant_when_the_partition_heals`] (that one drove the keyhive round and
/// the content pull itself, to prove which call delivered what). The grant is the only thing that
/// changed while the two were apart, so only the new connection's own work can carry it: the
/// reader's Keyline must learn the standing and the document that standing opens must be demanded
/// and read without either side being told to.
#[tokio::test]
async fn a_grant_made_while_apart_reaches_the_peer_and_its_document_on_its_own() {
    let (owner, reader) = (Node::open(1).await, Node::open(2).await);
    let mut wire = Wire::open(&owner, &reader).await;
    wire.cut().await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "title", "while-apart").await;
    owner
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(
        reader
            .agent_access_on(reader.local_peer_id(), doc.into())
            .await,
        None,
        "apart: the reader knows nothing of the document"
    );

    wire.heal().await;
    until(
        "the reader's own keyhive learns the grant without being asked",
        async || {
            reader
                .agent_access_on(reader.local_peer_id(), doc.into())
                .await
                == Some(Power::Read)
        },
    )
    .await;
    until(
        "the reader reads the document the grant opened",
        async || peek(&reader, doc, "title").await.as_deref() == Some("while-apart"),
    )
    .await;
    assert_eq!(
        heads(&owner, doc).await,
        heads(&reader, doc).await,
        "the reader caught the tree up too"
    );
    owner.shutdown().await;
    reader.shutdown().await;
}

/// In a line A-B-C the reader (C) asks the middle node for a document whose payload B holds, and
/// whose membership C has not been given: the ask is **refused**, by C's own policy (it has no
/// standing it could pull on) and nothing is stored; then the owner grants C, the membership
/// reaches C by B, and the same pull applies (old `tier3_opposite_order_membership_payload`,
/// payload before membership, now forced by the order of the calls).
#[tokio::test]
async fn a_payload_asked_for_before_its_membership_is_refused_and_applies_after_it() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&b, &c).await;
    introduce(&a, &c).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "title", "opposite-order").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    until("b stores a's tree", async || stored(&b, doc).await > 0).await;

    let refusal = c
        .node()
        .sync_doc_with_peer(doc, b.local_peer_id())
        .await
        .expect_err("c holds no membership of the document");
    assert!(
        matches!(refusal, SyncDocError::Policy { .. }),
        "c's own policy refuses before asking: {refusal:?}"
    );
    assert_eq!(stored(&c, doc).await, 0, "nothing was stored");

    a.grant_doc_access(doc, c.local_peer_id(), Power::Read)
        .await
        .unwrap();
    until_power(&b, c.local_peer_id(), doc, Some(Power::Read)).await;
    pull(&c, &b, doc).await;
    assert_eq!(
        peek(&c, doc, "title").await.as_deref(),
        Some("opposite-order")
    );
    until_converged(&[&a, &c], doc).await;
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}
