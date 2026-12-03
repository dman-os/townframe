//! The content path of the hive's peers: what a connection carries besides keyhive rounds. A peer
//! that has granted us a document is pulled from, and its tree arrives in our stores.
//!
//! # Two transports, two jobs
//!
//! The subduction connection ([`ServingNode::connect`]) carries keyhive rounds and the sedimentree
//! pulls. The part store's sync (which objects changed, and their sedimentree heads) is `big_automata`'s
//! service protocol, whose production transport is `big_automata_iroh` on a connection of its own,
//! as `big_repo` ran big_sync on its own ALPN. The embedder owns both, so it gives the hive the
//! second one as a [`PeerRpc`] when it connects, and binds [`ServingNode::part_store`] to its server so
//! the peer can pull ours.
//!
//! # What a connection starts
//!
//! - a `PeerDriver` pulling the one part of our own principal from the peer: the peer keeps one
//!   group part per principal, holding the tree object (payload: the sedimentree heads) of every
//!   document it serves that principal, which any node holding the ciphertext publishes, a
//!   relay included (the keyhive driver writes the membership, and the principal's access to the
//!   part, in the transaction that changes keyhive's membership). The part carries no frontier:
//!   a frontier is in the frontier scope's parts, which nobody is granted, so the replay never
//!   names one;
//! - the outbox's connection to the peer, so the wants the driver records are fetched from it. A
//!   want is a document's tree object, fetched by a subduction pull of its sedimentree
//!   ([`SubductionPull`]) over the connection, which the peer's policy answers by Keyline
//!   standing and ours accepts by the peer's standing in our Keyline.
//!
//! A tree object we are not yet a member of (keyhive has not told us of the grant) is held, and
//! released by the keyhive driver in the transaction that adds the membership ([`OnMember`]); a
//! want whose pull is refused meanwhile is retried by the outbox on its backoff, which is how
//! the sync races keyhive membership by design.
//!
//! # Routes
//!
//! The Hub's per-document routes ([`Network::add_route`](crate::hub::driver::Network)) are
//! subsumed by the part route a connection starts: the part carries every document the peer
//! serves us, so there is nothing to add per document, and the object routes the machine has
//! for it are not served (see `sync`). They are accepted and do nothing.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_automata::PartKey;
use big_automata::PeerKey;
use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::durable_outbox::DriverConfig as OutboxConfig;
use big_automata::durable_outbox::HeldConfig;
use big_automata::durable_outbox::OutboxHandle;
use big_automata::kit::Clock;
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
use big_automata::sync::rpc::summary::PartSummariesError;
use big_automata::sync::rpc::summary::PartSummariesRequest;
use big_automata::sync::rpc::summary::PartSummariesResponse;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePartTx;
use big_automata_sqlite::SqlitePeerCursors;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::principal::document::id::DocumentId;
use n0_future::task::JoinSet;
use sqlite_rs::SqliteDb;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use utils_rs::prelude::Res;

use super::directory::DocDirectory;
use super::directory::names_of;
use super::net::Node;
use crate::keyhive_driver::OnMember;
use crate::sync::HiveSync;
use crate::sync::SubductionPull;

/// How fast the content path retries, which a test wants small and a deployment wants backed
/// off.
#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    pub min: Duration,
    pub max: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self {
            min: Duration::from_secs(1),
            max: Duration::from_secs(60),
        }
    }
}

/// A peer's part-store service, as the hive calls it: [`BigSyncRpcClient`] with its futures boxed.
/// The embedder implements it over its RPC transport (`big_automata_iroh`'s client, or
/// `InProcessClient` in a test), where the types are concrete and the futures are known to be
/// `Send`, which no bound on a generic client can say.
pub trait PeerRpc: Send + Sync + 'static {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>>;

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>>;

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>>;

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>>;

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>>;

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>>;
}

/// A [`PeerRpc`] as the drivers' client.
#[derive(Clone)]
pub(super) struct Rpc(pub(super) Arc<dyn PeerRpc>);

impl BigSyncRpcClient for Rpc {
    async fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>> {
        self.0.part_summaries(req).await
    }

    async fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BigSyncRpcResult<Result<SessionUpdated, SessionError>> {
        self.0.update_replay_session(req).await
    }

    async fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BigSyncRpcResult<Result<SessionPage, SessionError>> {
        self.0.page_replay_session(req).await
    }

    async fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BigSyncRpcResult<Result<(), SessionError>> {
        self.0.close_replay_session(req).await
    }

    async fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>> {
        self.0.get_changed_buckets(req).await
    }

    async fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>> {
        self.0.leaf_buckets(req).await
    }
}

/// The session that reaches a peer: its key as remote, our principal as local.
type SessionOf = Box<dyn Fn(&PeerKey) -> Option<Session> + Send + Sync>;

/// What `Peers` pulls with: a subduction pull over the node.
pub(super) type Puller<D> = SubductionPull<Node<D>, SessionOf>;

type SyncOf<D> = HiveSync<D, Puller<D>, DocDirectory<D>>;

/// The content path of the hive: the sync backend, the outbox, and a driver per connected peer.
pub(super) struct Content<D: SqliteDb> {
    sync: SyncOf<D>,
    outbox: OutboxHandle,
    db: D,
    parts: SqlitePartStore<D>,
    clock: Clock,
    /// The part we pull from every peer: our own principal's.
    ours: PartKey,
    backoff: Backoff,
    drivers: Mutex<BTreeMap<[u8; 32], PeerDriver<Rpc>>>,
    /// The loops, to be joined at shutdown: a panic in one is reported there.
    loops: Mutex<JoinSet<()>>,
}

/// The sync backend releases the wants held for a membership in the transaction that adds it.
struct Release<D: SqliteDb>(SyncOf<D>);

impl<D: SqliteDb> OnMember<D> for Release<D> {
    fn added<'a>(
        &'a self,
        tx: &'a mut SqlitePartTx<D>,
        doc: DocumentId,
        part: &'a PartKey,
    ) -> BoxFuture<'a, Res<()>> {
        async move {
            self.0.release_in(tx, &names_of(doc), part).await?;
            Ok(())
        }
        .boxed()
    }
}

impl<D: SqliteDb> Content<D> {
    /// Open the content path over `parts` and start the outbox. Returns the hook the keyhive
    /// driver calls when a membership lands.
    #[expect(clippy::too_many_arguments, reason = "the pieces of one content path")]
    pub(super) async fn start(
        db: D,
        parts: SqlitePartStore<D>,
        clock: Clock,
        directory: DocDirectory<D>,
        node: Arc<Node<D>>,
        us: PeerId,
        ours: PartKey,
        primary: bool,
        backoff: Backoff,
    ) -> (Self, Arc<dyn OnMember<D>>) {
        // Each node has wants and held wants of its own: a want is advertised by a peer of one
        // node and fetched over that node's session, and landing it must not take it from
        // another's. The hive's own identity keeps the tables it always had.
        let scope = if primary {
            String::new()
        } else {
            us.as_bytes()
                .iter()
                .fold(String::from("/"), |mut scope, byte| {
                    use std::fmt::Write as _;
                    write!(scope, "{byte:02x}").expect("a string is written");
                    scope
                })
        };
        let sessions: SessionOf = Box::new(move |peer: &PeerKey| {
            let bytes: [u8; 32] = peer.as_bytes().try_into().ok()?;
            Some(Session::new(PeerId::new(bytes), us))
        });
        let now_ms: crate::sync::NowMs = Arc::new(|| {
            u64::try_from(
                web_time::SystemTime::now()
                    .duration_since(web_time::UNIX_EPOCH)
                    .expect("the clock is after the Unix epoch")
                    .as_millis(),
            )
            .expect("milliseconds fit")
        });
        let sync = HiveSync::open(
            parts.clone(),
            SubductionPull::new(node, sessions),
            directory,
            HeldConfig::default(),
            now_ms,
            &scope,
        )
        .await
        .expect("the sync backend opens");
        let mut outbox_config = OutboxConfig::new("hive");
        outbox_config.outbox.min_backoff = backoff.min;
        outbox_config.outbox.max_backoff = backoff.max;
        let (outbox, outbox_loop) = OutboxHandle::start(
            outbox_config,
            Arc::clone(&clock),
            sync.wants_store(),
            sync.clone(),
        );
        let mut loops = JoinSet::new();
        loops.spawn(outbox_loop);
        let release: Arc<dyn OnMember<D>> = Arc::new(Release(sync.clone()));
        (
            Self {
                sync,
                outbox,
                db,
                parts,
                clock,
                ours,
                backoff,
                drivers: Mutex::default(),
                loops: Mutex::new(loops),
            },
            release,
        )
    }

    /// A connection to `peer` is up, with `rpc` to its part store: pull our part from it.
    pub(super) async fn attach(&self, peer: PeerId, rpc: Arc<dyn PeerRpc>) {
        let key = PeerKey::new(peer.as_bytes());
        let mut config = DriverConfig::new(key.clone(), "hive");
        config.min_backoff = self.backoff.min;
        config.max_backoff = self.backoff.max;
        let (driver, run) = PeerDriver::start(
            config,
            Arc::clone(&self.clock),
            Facts::new(),
            self.sync.peer(key.clone()),
            SqlitePeerCursors::new(self.db.clone()),
            self.parts.clone(),
        );
        self.loops
            .lock()
            .expect("never held across a panic")
            .spawn(run);
        driver.connect(Rpc(rpc));
        driver
            .update_routes(RouteUpdate {
                added_parts: vec![self.ours.clone()],
                ..RouteUpdate::default()
            })
            .await;
        self.outbox.peer_connected(key);
        let previous = self
            .drivers
            .lock()
            .expect("never held across a panic")
            .insert(*peer.as_bytes(), driver);
        assert!(previous.is_none(), "a peer has one connection at a time");
    }

    /// The connection to `peer` is gone: its driver ends and its wants wait for another provider.
    pub(super) fn detach(&self, peer: PeerId) {
        let driver = self
            .drivers
            .lock()
            .expect("never held across a panic")
            .remove(peer.as_bytes());
        if let Some(driver) = driver {
            driver.disconnect();
            self.outbox.peer_disconnected(PeerKey::new(peer.as_bytes()));
        }
    }

    /// End every loop: the drivers (when their handles drop), then the outbox (its handle).
    pub(super) async fn stop(self) {
        let Self {
            drivers,
            outbox,
            loops,
            ..
        } = self;
        drop(drivers);
        drop(outbox);
        let mut loops = loops.into_inner().expect("never held across a panic");
        while let Some(ended) = std::future::poll_fn(|cx| loops.poll_join_next(cx)).await {
            ended.expect("a content loop ended cleanly");
        }
    }
}
