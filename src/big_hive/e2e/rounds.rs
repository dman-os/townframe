//! Two hives connected, each opened the production way ([`BigHive::open`]) and driven through the
//! facade only: what one keyhive learns, the other learns from the rounds the Hub runs, and no
//! test asks for a round. The transport is subduction's in-process channel pair, over which the
//! hives do the real handshake.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;

use future_form::Sendable;
use futures::FutureExt;
use keyhive_core::principal::document::id::DocumentId;
use keyline::power::Power;
use sqlite_rs::Database;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::transport::Transport;

use big_automata::PeerKey;
use big_automata::long_poll::RuntimeTimer;
use big_automata::replay::wire::CloseSession;
use big_automata::replay::wire::PageSession;
use big_automata::replay::wire::SessionError;
use big_automata::replay::wire::SessionPage;
use big_automata::replay::wire::SessionUpdated;
use big_automata::replay::wire::UpdateSession;
use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::bucket::BucketsError;
use big_automata::sync::rpc::bucket::GetChangedBucketsRequest;
use big_automata::sync::rpc::bucket::GetChangedBucketsResponse;
use big_automata::sync::rpc::bucket::LeafBucketsRequest;
use big_automata::sync::rpc::bucket::LeafBucketsResponse;
use big_automata::sync::rpc::in_process::InProcessClient;
use big_automata::sync::rpc::in_process::InProcessServer;
use big_automata::sync::rpc::summary::PartSummariesError;
use big_automata::sync::rpc::summary::PartSummariesRequest;
use big_automata::sync::rpc::summary::PartSummariesResponse;
use big_automata_sqlite::SqlitePartStore;

use super::hub_keyhive::TestEmbedder;
use crate::BigHive;
use crate::Config;
use crate::PeerRpc;

/// A channel transport that can be cut: from then on its reads and writes fail, including a read
/// that is already waiting (which is how a dead socket looks to the node's reader).
#[derive(Clone)]
struct Cuttable {
    inner: ChannelTransport,
    cut: tokio::sync::watch::Sender<bool>,
}

impl Cuttable {
    fn pair() -> (Self, Self) {
        let (a, b) = ChannelTransport::pair();
        let wrap = |inner| Self {
            inner,
            cut: tokio::sync::watch::channel(false).0,
        };
        (wrap(a), wrap(b))
    }

    fn cut(&self) {
        self.cut.send_replace(true);
    }
}

impl PartialEq for Cuttable {
    fn eq(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the transport was cut")]
struct Cut;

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
        async { Ok(()) }.boxed()
    }
}

/// A peer's part-store service, reached in process: what an embedder's iroh client is in
/// production.
pub(super) struct Client(InProcessClient<SqlitePartStore<Database>, RuntimeTimer>);

impl Client {
    /// The service of `served`, called as the hive whose key is `reader`.
    pub(super) fn to(
        served: &BigHive<Database>,
        reader: keyhive_crypto::identifier::Identifier,
    ) -> Self {
        Self(InProcessClient::new(
            Arc::new(InProcessServer::new(served.serving(), RuntimeTimer)),
            PeerKey::new(&reader.to_bytes()),
            Arc::new(web_time::Instant::now),
        ))
    }
}

impl PeerRpc for Client {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>> {
        self.0.part_summaries(req).boxed()
    }

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        self.0.update_replay_session(req).boxed()
    }

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        self.0.page_replay_session(req).boxed()
    }

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        self.0.close_replay_session(req).boxed()
    }

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        self.0.get_changed_buckets(req).boxed()
    }

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        self.0.leaf_buckets(req).boxed()
    }
}

/// Wait, in small steps of real time, for `condition` to hold.
async fn until(what: &str, mut condition: impl AsyncFnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(30), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "never held: {what}");
}

/// Two hives that know each other's introductions (taken out of band).
pub(super) struct Pair {
    pub(super) a: Arc<BigHive<Database>>,
    pub(super) b: Arc<BigHive<Database>>,
}

impl Pair {
    pub(super) async fn open(embedders: &(TestEmbedder, TestEmbedder)) -> Self {
        let config = |seed| {
            let mut config = Config::new([seed; 32]);
            config.backoff = crate::Backoff {
                min: Duration::from_millis(20),
                max: Duration::from_millis(200),
            };
            config
        };
        let a = BigHive::open(&embedders.0, config(1)).await;
        let b = BigHive::open(&embedders.1, config(2)).await;
        a.receive_keyhive_contact_card(&b.local_keyhive_contact_card().await)
            .await
            .expect("a takes b's card");
        b.receive_keyhive_contact_card(&a.local_keyhive_contact_card().await)
            .await
            .expect("b takes a's card");
        Self { a, b }
    }

    /// `a` dials `b` over a pair of transports.
    pub(super) async fn connect<T>(&self, ours: T, theirs: T)
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let (dialed, accepted) = tokio::join!(
            self.a.connect(
                ours,
                Client::to(&self.b, self.a.local_peer_id()),
                self.b.local_peer_id()
            ),
            self.b
                .accept(theirs, Client::to(&self.a, self.b.local_peer_id()))
        );
        assert_eq!(dialed.expect("a dials b"), self.b.local_peer_id());
        assert_eq!(accepted.expect("b accepts"), self.a.local_peer_id());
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
    let embedders = (TestEmbedder::new().await, TestEmbedder::new().await);
    let pair = Pair::open(&embedders).await;
    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;

    pair.a_grants_b_and_b_learns_it().await;

    pair.close().await;
}

#[tokio::test]
async fn a_lost_connection_ends_its_session_and_the_peers_connect_again_and_keep_learning() {
    let embedders = (TestEmbedder::new().await, TestEmbedder::new().await);
    let pair = Pair::open(&embedders).await;
    let (ours, theirs) = Cuttable::pair();
    pair.connect(ours.clone(), theirs.clone()).await;
    pair.a_grants_b_and_b_learns_it().await;
    let (a, b) = (pair.a.local_peer_id(), pair.b.local_peer_id());
    assert!(pair.a.has_session(b) && pair.b.has_session(a));

    ours.cut();
    theirs.cut();
    until("both hives end the session", async || {
        !pair.a.has_session(b) && !pair.b.has_session(a)
    })
    .await;

    let (ours, theirs) = ChannelTransport::pair();
    pair.connect(ours, theirs).await;
    pair.a_grants_b_and_b_learns_it().await;

    pair.close().await;
}
