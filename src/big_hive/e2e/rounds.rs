//! Two hives connected, each opened the production way ([`BigHive::open`]) and driven through the
//! facade only: what one keyhive learns, the other learns from the rounds the Hub runs, and no
//! test asks for a round. The transport is subduction's in-process channel pair, over which the
//! hives do the real handshake.

use std::collections::BTreeSet;

use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::transport::Transport;

use super::nodes::Cuttable;
use super::nodes::Node;
use super::nodes::introduce;
use super::nodes::link_over;
use super::nodes::until;

/// Two linked-to-be nodes that know each other's introductions.
pub(super) struct Pair {
    pub(super) a: Node,
    pub(super) b: Node,
}

impl Pair {
    pub(super) async fn open() -> Self {
        let (a, b) = (Node::open(1).await, Node::open(2).await);
        introduce(&a, &b).await;
        Self { a, b }
    }

    /// `a` dials `b` over a pair of transports.
    pub(super) async fn connect<T>(&self, ours: T, theirs: T)
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        link_over(&self.a, &self.b, ours, theirs).await;
    }

    /// `a` grants `b` read on a document of its own, and `b` is waited on to hold every event `a`
    /// would send it, which is what a round carries.
    pub(super) async fn a_grants_b_and_b_learns_it(&self) -> DocumentId {
        let (a, b) = (&self.a, &self.b);
        let doc = a.create_doc().await.expect("a founds a document");
        let held_before = b.keyhive_events_for(b.local_peer_id()).await;
        a.grant_doc_access(doc, b.local_peer_id(), Power::Read)
            .await
            .expect("a grants b");
        let owed: BTreeSet<_> = a.keyhive_events_for(b.local_peer_id()).await;
        assert!(
            !owed.is_subset(&held_before),
            "the grant is news to b: a holds events b does not"
        );
        until("b holds every event a would send it", async || {
            owed.is_subset(&b.keyhive_events_for(b.local_peer_id()).await)
        })
        .await;
        doc
    }

    pub(super) async fn close(self) {
        self.a.shutdown().await;
        self.b.shutdown().await;
    }
}

#[tokio::test]
async fn a_grant_on_one_hive_is_learned_by_its_peer_with_no_round_asked_for() {
    let pair = Pair::open().await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    pair.a_grants_b_and_b_learns_it().await;

    pair.close().await;
}

#[tokio::test]
async fn a_lost_connection_ends_its_session_and_the_peers_connect_again_and_keep_learning() {
    let pair = Pair::open().await;
    let (ours, theirs) = Cuttable::pair();
    pair.connect(ours.clone(), theirs.clone()).await;
    pair.a_grants_b_and_b_learns_it().await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.node().has_session(b) && pair.b.node().has_session(a));

    ours.cut();
    theirs.cut();
    until("both hives end the session", async || {
        !pair.a.node().has_session(b) && !pair.b.node().has_session(a)
    })
    .await;

    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;
    pair.a_grants_b_and_b_learns_it().await;

    pair.close().await;
}
