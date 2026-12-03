//! Two hives connected, each opened the production way ([`BigHive::open`]) and driven through the
//! facade only: what one keyhive learns, the other learns from the rounds the Hub runs, and no
//! test asks for a round. The transport is subduction's in-process channel pair, over which the
//! hives do the real handshake.

use std::collections::BTreeSet;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::transport::Transport;

use super::nodes::Node;
use super::nodes::introduce;
use super::nodes::link_over;
use super::nodes::until;

mod sync_api;

/// A channel transport that can be cut: from then on its reads and writes fail, including a read
/// that is already waiting (which is how a dead socket looks to the node's reader).
#[derive(Clone)]
pub(super) struct Cuttable {
    inner: ChannelTransport,
    cut: tokio::sync::watch::Sender<bool>,
}

impl Cuttable {
    pub(super) fn pair() -> (Self, Self) {
        let (a, b) = ChannelTransport::pair();
        let wrap = |inner| Self {
            inner,
            cut: tokio::sync::watch::channel(false).0,
        };
        (wrap(a), wrap(b))
    }

    pub(super) fn cut(&self) {
        self.cut.send_replace(true);
    }

    /// Whether it was cut, by [`cut`](Self::cut) or by the node disconnecting it.
    pub(super) fn is_cut(&self) -> bool {
        *self.cut.borrow()
    }
}

impl PartialEq for Cuttable {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the transport was cut")]
pub(super) struct Cut;

impl Transport<Sendable> for Cuttable {
    type SendError = Cut;
    type RecvError = Cut;
    type DisconnectionError = std::convert::Infallible;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), Cut>> {
        let bytes = bytes.to_vec();
        async move {
            if *self.cut.borrow() {
                return Err(Cut);
            }
            self.inner.send_bytes(&bytes).await.map_err(|_| Cut)
        }
        .boxed()
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, Cut>> {
        async move {
            let mut cut = self.cut.subscribe();
            tokio::select! {
                bytes = self.inner.recv_bytes() => bytes.map_err(|_| Cut),
                _ = cut.wait_for(|cut| *cut) => Err(Cut),
            }
        }
        .boxed()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), std::convert::Infallible>> {
        async {
            self.cut();
            Ok(())
        }
        .boxed()
    }
}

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

/// Two connections of a pair (the second made while the first lives) and the older closed: the
/// session stays on the newer, and a grant made afterwards is learned over it. Found by the
/// simulated churn (seed 14), which judged it at a quiet point; the stress's retire move checked
/// only that the session was still up.
#[tokio::test]
async fn the_survivor_of_two_connections_carries_the_rounds_when_the_older_is_closed() {
    let pair = Pair::open().await;
    let (ours, theirs) = ChannelTransport::pair();
    let (older_a, older_b) = link_over(&pair.a, &pair.b, ours, theirs).await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;
    pair.a.node().close_connection(&older_a).await;
    pair.b.node().close_connection(&older_b).await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.node().has_session(b) && pair.b.node().has_session(a));

    pair.a_grants_b_and_b_learns_it().await;

    pair.close().await;
}
