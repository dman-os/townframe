//! The fixture every two-hive e2e test stands on: a [`Node`] is one [`BigHive`] opened the
//! production way on its own SQLite, [`link`] connects two of them with the real handshake over
//! an in-process transport (and the content RPC both ways, and each side holding the other's
//! contact card), and [`Node::restart`] shuts a node down and opens it again on the same
//! database. A test waits for an outcome through a public condition of the hive or the
//! behaviour's own observable ([`until`] polls it), never by driving a round.

use std::sync::Arc;
use std::time::Duration;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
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
pub(super) async fn until(what: &str, mut condition: impl AsyncFnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(30), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "never held: {what}");
}

/// One hive on its own database, which outlives the hive: [`restart`](Self::restart) opens a
/// new hive on it. Derefs to the running hive.
pub(super) struct Node {
    embedder: TestEmbedder,
    seed: u8,
    hive: Option<Arc<BigHive<Database>>>,
}

impl Node {
    /// A node whose hive is seeded with `seed` (its identity is made once, from it, and loaded
    /// on every later open).
    pub(super) async fn open(seed: u8) -> Self {
        let embedder = TestEmbedder::new().await;
        let hive = Self::boot(&embedder, seed).await;
        Self {
            embedder,
            seed,
            hive: Some(hive),
        }
    }

    async fn boot(embedder: &TestEmbedder, seed: u8) -> Arc<BigHive<Database>> {
        let mut config = Config::new([seed; 32]);
        config.backoff = crate::Backoff {
            min: Duration::from_millis(20),
            max: Duration::from_millis(200),
        };
        BigHive::open(embedder, config).await
    }

    /// Shut the hive down and open another on the same database. Its connections are gone: the
    /// peers are linked again by the test.
    pub(super) async fn restart(&mut self) {
        self.hive
            .take()
            .expect("the node is running")
            .shutdown()
            .await;
        self.hive = Some(Self::boot(&self.embedder, self.seed).await);
    }

    pub(super) async fn shutdown(mut self) {
        self.hive
            .take()
            .expect("the node is running")
            .shutdown()
            .await;
    }
}

impl std::ops::Deref for Node {
    type Target = Arc<BigHive<Database>>;

    fn deref(&self) -> &Self::Target {
        self.hive.as_ref().expect("the node is running")
    }
}

/// Each node takes the other's contact card, which is what lets either found a document for
/// the other or run a keyhive round with it. Out of band in production; idempotent.
pub(super) async fn introduce(a: &Node, b: &Node) {
    a.receive_keyhive_contact_card(&b.local_keyhive_contact_card().await)
        .await
        .expect("a takes b's card");
    b.receive_keyhive_contact_card(&a.local_keyhive_contact_card().await)
        .await
        .expect("b takes a's card");
}

/// `a` dials `b` over an in-process channel pair: the handshake is the real one, each side
/// calls the other's part store in process, and the cards are exchanged first.
pub(super) async fn link(a: &Node, b: &Node) {
    let (ours, theirs) = ChannelTransport::pair();
    link_over(a, b, ours, theirs).await;
}

/// [`link`] over transports the test holds on to (to cut them, say).
pub(super) async fn link_over<T>(a: &Node, b: &Node, ours: T, theirs: T)
where
    T: Transport<Sendable> + Send + Sync + 'static,
{
    introduce(a, b).await;
    let (dialed, accepted) = tokio::join!(
        a.connect(ours, Client::to(b, a.local_peer_id()), b.local_peer_id()),
        b.accept(theirs, Client::to(a, b.local_peer_id()))
    );
    assert_eq!(dialed.expect("a dials b"), b.local_peer_id());
    assert_eq!(accepted.expect("b accepts"), a.local_peer_id());
}
