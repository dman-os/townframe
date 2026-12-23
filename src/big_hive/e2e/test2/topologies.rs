//! test2's `topologies.rs`, as behaviours (see the coverage ledger for the mapping): nodes that
//! are not all connected to each other converge (law L5): a document reaches a peer through the
//! peer it is connected to, a star's spokes agree through its hub, and a node that holds only
//! [`Power::Relay`] over a document stores and forwards its tree, never reads it and never
//! materializes it (law L9) -- including when the writer has gone by the time the reader asks.

use big_automata::part_store::PartStoreRead as _;
use big_automata_rpc_core::ObjKey;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;

use super::super::content::read;
use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;
use super::heads;
use super::stored_anywhere;
use super::until_converged;
use super::write;
use crate::document::Rejected;

/// Three editors in a line, A to B to C, where A and C are not connected: what each writes
/// reaches the others through B, and all three stand at the same heads.
#[tokio::test]
async fn a_line_converges_through_its_middle() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&b, &c).await;
    // A names C to grant it, which needs C's card and no connection
    introduce(&a, &c).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "from-a", "wrote").await;
    for editor in [&b, &c] {
        a.grant_doc_access(doc, editor.local_peer_id(), Power::Edit)
            .await
            .unwrap();
    }

    assert_eq!(read(&c, &doc, "from-a").await.as_deref(), Some("wrote"));
    write(&c, doc, "from-c", "wrote").await;
    assert_eq!(read(&a, &doc, "from-c").await.as_deref(), Some("wrote"));
    write(&b, doc, "from-b", "wrote").await;
    assert_eq!(read(&a, &doc, "from-b").await.as_deref(), Some("wrote"));
    assert_eq!(read(&c, &doc, "from-b").await.as_deref(), Some("wrote"));
    until_converged(&[&a, &b, &c], doc).await;
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A hub with three readers that are not connected to each other: what the hub wrote, before they
/// joined and after, reaches each of them, and all four stand at the same heads.
#[tokio::test]
async fn a_star_converges_through_its_hub() {
    let hub = Node::open(1).await;
    let spokes = [
        Node::open(2).await,
        Node::open(3).await,
        Node::open(4).await,
    ];
    let doc = hub.create_doc().await.unwrap();
    write(&hub, doc, "before", "wrote").await;
    for spoke in &spokes {
        link(&hub, spoke).await;
        hub.grant_doc_access(doc, spoke.local_peer_id(), Power::Read)
            .await
            .unwrap();
    }
    write(&hub, doc, "after", "wrote").await;
    for spoke in &spokes {
        assert_eq!(read(spoke, &doc, "before").await.as_deref(), Some("wrote"));
        assert_eq!(read(spoke, &doc, "after").await.as_deref(), Some("wrote"));
    }
    let nodes: Vec<&Node> = std::iter::once(&hub).chain(spokes.iter()).collect();
    until_converged(&nodes, doc).await;
    hub.shutdown().await;
    for spoke in spokes {
        spoke.shutdown().await;
    }
}

/// How many commits and fragments `node` stores of `doc`'s tree.
async fn stored(node: &Node, doc: DocumentId) -> usize {
    node.doc_head_state(&doc)
        .await
        .map_or(0, |state| state.loose_commits + state.fragments)
}

/// Wait until `node` stores as much of `doc`'s tree as `owner` does (trees are stored minimal,
/// so the same history is the same number of commits and fragments).
async fn until_stores_what_the_owner_does(node: &Node, owner: &Node, doc: DocumentId) {
    until("the node stores the owner's tree", async || {
        let theirs = stored(owner, doc).await;
        theirs > 0 && stored(node, doc).await == theirs
    })
    .await;
}

/// A node that holds only `Relay` over a document stores and follows its tree and never
/// materializes it: the hive refuses every read of it, and the document never publishes a
/// frontier from there (it has none to publish: a frontier is the heads of a live document).
#[tokio::test]
async fn a_relay_only_node_follows_the_tree_and_never_materializes_it() {
    let (a, relay) = (Node::open(1).await, Node::open(2).await);
    link(&a, &relay).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "first", "wrote").await;
    a.grant_doc_access(doc, relay.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    until_stores_what_the_owner_does(&relay, &a, doc).await;
    write(&a, doc, "second", "wrote").await;
    write(&a, doc, "third", "wrote").await;
    until_stores_what_the_owner_does(&relay, &a, doc).await;

    let handle = relay.get_doc(&doc).await.unwrap();
    let read = handle.read(|doc| doc.get_heads()).await;
    assert!(
        matches!(read, Err(Rejected::Unreadable)),
        "a node with only Relay standing does not read the document"
    );
    drop(handle);
    let state = relay.doc_head_state(&doc).await.unwrap();
    assert_eq!(
        state.automerge_heads_rev, 0,
        "a relay never publishes a frontier"
    );
    assert!(state.tree_rev > 0);
    a.shutdown().await;
    relay.shutdown().await;
}

/// What the owner writes in the relay tests, and which nothing a relay stores may contain.
const SECRET: &str = "a-secret-only-members-read";

/// Heavy seed 0x4ea7, d7: the relay got the writer's tree before the link
/// broke. Equal ciphertext heads cannot make an isolated key operation arrive.
#[tokio::test]
async fn a_relay_can_forward_a_tree_before_its_key_update_and_heal_it_later() {
    let (owner, relay, writer) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&owner, &relay).await;
    introduce(&owner, &writer).await;
    let mut wire = super::Wire::open(&writer, &relay).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "base", "before").await;
    owner
        .grant_doc_access(doc, relay.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    owner
        .grant_doc_access(doc, writer.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    assert_eq!(read(&writer, &doc, "base").await.as_deref(), Some("before"));
    wire.cut().await;
    let before = super::cgka_digests(writer.db(), doc).await;
    write(&writer, doc, "first", SECRET).await;
    write(&writer, doc, "second", "after").await;
    let after = super::cgka_digests(writer.db(), doc).await;
    let update = *after
        .difference(&before)
        .next()
        .expect("the writer rotated");
    relay.receive_tree_only(&writer, doc).await;
    let tree = writer.tree_heads(&doc).await.unwrap();
    until("the owner received the ciphertext", async || {
        owner.tree_heads(&doc).await.as_ref() == Some(&tree)
    })
    .await;
    for node in [&owner, &relay] {
        assert!(!super::cgka_digests(node.db(), doc).await.contains(&update));
    }
    assert_eq!(
        super::peek(&owner, doc, "base").await.as_deref(),
        Some("before")
    );
    assert_eq!(super::peek(&owner, doc, "first").await, None);
    let parked = owner.doc_head_state(&doc).await.unwrap();
    assert_ne!(parked.automerge_heads_rev, parked.tree_rev);

    wire.heal().await;
    assert_eq!(read(&owner, &doc, "second").await.as_deref(), Some("after"));
    assert_eq!(
        super::peek(&owner, doc, "first").await.as_deref(),
        Some(SECRET)
    );
    for node in [&owner, &relay] {
        assert!(super::cgka_digests(node.db(), doc).await.contains(&update));
    }
    assert_eq!(owner.tree_heads(&doc).await.unwrap(), tree);
    assert_eq!(relay.documents_running(), 0);
    assert!(!stored_anywhere(&relay, SECRET.as_bytes()).await);
    owner.shutdown().await;
    relay.shutdown().await;
    writer.shutdown().await;
}

/// A reader linked **only** to a relay (owner to relay to reader, the owner and the reader never
/// connected) reads the owner's document, including what is written after the reader connected.
/// The relay is a node like any other (the same `serve`), whose identity holds `Relay` and
/// nothing else: it stores and forwards the ciphertext, never starts a Document for it, and has
/// the plaintext nowhere in its database.
#[tokio::test]
async fn a_reader_linked_only_to_a_relay_reads_the_owners_document() {
    let (owner, relay, reader) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&owner, &relay).await;
    link(&reader, &relay).await;
    // the owner names the reader to grant it, which needs its card and no connection
    introduce(&owner, &reader).await;
    let doc = owner.create_doc().await.unwrap();
    write(&owner, doc, "first", SECRET).await;
    owner
        .grant_doc_access(doc, relay.local_peer_id(), Power::Relay)
        .await
        .unwrap();
    owner
        .grant_doc_access(doc, reader.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&reader, &doc, "first").await.as_deref(), Some(SECRET));

    // a write made after the reader is connected reaches it the same way
    write(&owner, doc, "second", "wrote").await;
    assert_eq!(
        read(&reader, &doc, "second").await.as_deref(),
        Some("wrote")
    );
    until_converged(&[&owner, &reader], doc).await;

    // the relay holds the tree and never started a Document for it (nothing has asked it for one)
    until_stores_what_the_owner_does(&relay, &owner, doc).await;
    assert_eq!(
        relay.documents_running(),
        0,
        "a Document never starts for what the node cannot read"
    );
    assert!(
        !stored_anywhere(&relay, SECRET.as_bytes()).await,
        "the relay holds ciphertext only"
    );

    // a frontier (automerge heads, which only a node that materializes has) is local. The owner
    // and the reader publish one, listed by the frontier scope of the document's group parts; the
    // relay, which has no heads, publishes none
    let frontier = crate::heads::key(doc);
    let object = ObjKey::new(&doc.to_bytes());
    for node in [&owner, &relay, &reader] {
        let store = node.automerge_heads_part_store();
        let frontier_state = store
            .obj_states(std::slice::from_ref(&frontier))
            .await
            .unwrap()
            .remove(0);
        let object_parts = node
            .node()
            .part_store()
            .ns(&crate::HIVE_DOCS)
            .obj_states(std::slice::from_ref(&object))
            .await
            .unwrap()
            .remove(0)
            .map(|state| state.parts)
            .unwrap_or_default();
        // a frontier is published once it has a payload: the worker pre-creates its membership
        // (pending) for documents the node holds, which lists nothing
        let listed: std::collections::BTreeSet<_> = frontier_state
            .filter(|state| state.content.is_some())
            .map(|state| state.parts)
            .unwrap_or_default();
        if std::ptr::eq(node, &relay) {
            assert!(listed.is_empty(), "a relay publishes no frontier");
        } else {
            // the object lane (a hive-local part nobody is granted, which every held tree joins) is no
            // group's: no frontier follows a tree into it. The hive-wide part lists every frontier.
            let mut wanted: std::collections::BTreeSet<_> = object_parts
                .iter()
                .filter(|part| **part != crate::sedimentree::object_lane_part())
                .map(crate::heads::part)
                .collect();
            wanted.insert(crate::heads::all_part());
            assert_eq!(listed, wanted, "frontiers are listed by group part");
            assert!(!wanted.is_empty());
        }
    }
    // and no peer is served one: the owner's own part is served to the reader, a part of the
    // local-only heads namespace is not (the store refuses the namespace), whoever asks
    let ask = async |from: &Node,
                     asker: &Node,
                     namespace: &big_automata_rpc_core::Namespace,
                     part: big_automata_rpc_core::PartKey| {
        let client = super::super::nodes::Client::to(from.node(), asker.local_peer_id());
        crate::PeerRpc::part_summaries(
            &client,
            big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest {
                namespace: namespace.clone(),
                parts: [(part, 0)].into_iter().collect(),
            },
        )
        .await
        .expect("the part store answers")
        .expect("the request is well formed")
    };
    let group_part: Vec<big_automata_rpc_core::PartKey> = owner
        .node()
        .part_store()
        .ns(&crate::HIVE_DOCS)
        .obj_states(std::slice::from_ref(&object))
        .await
        .unwrap()
        .remove(0)
        .expect("the owner's object is in parts")
        .parts
        .into_iter()
        .collect();
    assert!(!group_part.is_empty());
    let reader_part = big_automata_rpc_core::PartKey::new(&reader.local_peer_id().to_bytes());
    assert!(
        !ask(&owner, &reader, &crate::HIVE_DOCS, reader_part)
            .await
            .summaries
            .is_empty(),
        "the reader is served its own part (the control: the asker is allowed)"
    );
    for node in [&owner, &relay] {
        for asker in [&reader, &relay] {
            for part in &group_part {
                let local = crate::heads::part(part);
                assert!(
                    ask(node, asker, &crate::HIVE_HEADS, local)
                        .await
                        .summaries
                        .is_empty(),
                    "a peer was told of a frontier-scope part"
                );
            }
        }
    }
    // the access feed is local too: the owner holds the document's entry (a feed the grants wrote),
    // and no node tells any asker of its part, nor of the object that holds the entry
    let entry = crate::access_feed::access_key(
        keyhive_crypto::identifier::Identifier::from_bytes(doc.to_bytes()).unwrap(),
    );
    assert!(
        owner
            .access_part_store()
            .obj_states(std::slice::from_ref(&entry))
            .await
            .unwrap()
            .remove(0)
            .is_some(),
        "the owner's feed holds the document's entry"
    );
    for node in [&owner, &relay] {
        for asker in [&reader, &relay] {
            assert!(
                ask(
                    node,
                    asker,
                    &crate::HIVE_ACCESS,
                    crate::BigHive::<sqlite_rs::Database>::access_part()
                )
                .await
                .summaries
                .is_empty(),
                "a peer was told of the access feed"
            );
        }
    }
    owner.shutdown().await;
    relay.shutdown().await;
    reader.shutdown().await;
}

/// A member between a writer and a reader that are never connected keeps what the writer wrote
/// for the reader that asks after the writer has gone.
#[tokio::test]
async fn a_member_in_the_middle_forwards_after_the_writer_has_gone() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    introduce(&a, &c).await;
    let doc = a.create_doc().await.unwrap();
    write(&a, doc, "first", "wrote").await;
    a.grant_doc_access(doc, b.local_peer_id(), Power::Edit)
        .await
        .unwrap();
    a.grant_doc_access(doc, c.local_peer_id(), Power::Read)
        .await
        .unwrap();
    assert_eq!(read(&b, &doc, "first").await.as_deref(), Some("wrote"));
    // the reader is away; the writer writes more, the middle takes it, and the writer is gone
    write(&a, doc, "second", "wrote").await;
    assert_eq!(read(&b, &doc, "second").await.as_deref(), Some("wrote"));
    let owner_heads = heads(&a, doc).await;
    a.shutdown().await;

    link(&c, &b).await;
    assert_eq!(read(&c, &doc, "first").await.as_deref(), Some("wrote"));
    assert_eq!(read(&c, &doc, "second").await.as_deref(), Some("wrote"));
    assert_eq!(
        heads(&c, doc).await,
        owner_heads,
        "the reader has all of it"
    );
    b.shutdown().await;
    c.shutdown().await;
}
