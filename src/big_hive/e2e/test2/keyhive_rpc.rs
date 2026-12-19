//! test2's `keyhive_rpc.rs`, as behaviours: a keyhive change reaches the peers that may know of
//! it with nobody asking for a round, over one edge, across a line, and for a revocation, whose
//! only audience is the agent it revokes. "Learned" is the public condition that the peer holds
//! every event the hive would send it ([`BigHive::keyhive_events_for`]).

use std::collections::BTreeSet;

use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

use super::super::nodes::Node;
use super::super::nodes::introduce;
use super::super::nodes::link;
use super::super::nodes::until;

/// What `from` would send `to`, which `to` does not hold yet.
async fn owed(from: &Node, to: &Node) -> BTreeSet<[u8; 32]> {
    let held = to.keyhive_events_for(to.local_peer_id()).await;
    from.keyhive_events_for(to.local_peer_id())
        .await
        .difference(&held)
        .copied()
        .collect()
}

async fn until_learned(from: &Node, to: &Node) {
    until("the peer holds every event it is owed", async || {
        owed(from, to).await.is_empty()
    })
    .await;
}

/// A document founded with a peer as coparent, over a connection that was up before the document
/// existed, is learned by that peer unasked.
#[tokio::test]
async fn a_coparent_of_a_new_document_learns_it_with_no_round_asked_for() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;

    let doc = a
        .create_doc_with_parents(vec![b.local_peer_id()])
        .await
        .expect("a founds a document with b as coparent");
    assert!(!owed(&a, &b).await.is_empty(), "the founding is news to b");
    until_learned(&a, &b).await;
    until("b's keyhive reports it a member", async || {
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await
            .is_some()
    })
    .await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A peer that pulls a change tells its other peers: across a line a - b - c, c, which a has no
/// connection to, learns what a founded with b and c as coparents.
#[tokio::test]
async fn a_pulled_keyhive_change_is_forwarded_across_a_line() {
    let (a, b, c) = (
        Node::open(1).await,
        Node::open(2).await,
        Node::open(3).await,
    );
    link(&a, &b).await;
    link(&b, &c).await;
    // a names c without being connected to it, so it holds c's card
    introduce(&a, &c).await;

    let doc = a
        .create_doc_with_parents(vec![b.local_peer_id(), c.local_peer_id()])
        .await
        .expect("a founds a document with b and c as coparents");
    assert!(!owed(&a, &c).await.is_empty(), "the founding is news to c");
    until_learned(&a, &c).await;
    until("c's keyhive reports it a member", async || {
        c.agent_access_on(c.local_peer_id(), Identifier::from(doc))
            .await
            .is_some()
    })
    .await;
    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A revocation reaches the agent it revokes, whose own events are what it carries: the member
/// learns it was revoked with nobody asking for a round.
#[tokio::test]
async fn a_revocation_reaches_the_revoked_member_with_no_round_asked_for() {
    let (a, b) = (Node::open(1).await, Node::open(2).await);
    link(&a, &b).await;
    let doc = a.create_doc().await.expect("a founds a document");
    a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
        .await
        .expect("a grants b");
    until("b's keyhive reports the grant", async || {
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await
            == Some(Power::Read)
    })
    .await;

    a.revoke_doc_access(doc, b.local_peer_id())
        .await
        .expect("a revokes b");
    assert!(
        !owed(&a, &b).await.is_empty(),
        "the revocation is news to b"
    );
    until_learned(&a, &b).await;
    until("b's keyhive reports it lost access", async || {
        b.agent_access_on(b.local_peer_id(), Identifier::from(doc))
            .await
            .is_none()
    })
    .await;
    a.shutdown().await;
    b.shutdown().await;
}
