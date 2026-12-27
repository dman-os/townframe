//! The hive's iroh half: the adapters and protocol handlers that bind a [`big_hive::ServingNode`]
//! to an iroh endpoint **the embedder owns**.
//!
//! This crate never creates, configures or closes an [`Endpoint`]. The embedder (a node binary, a
//! browser host) builds one iroh endpoint per node, keyed by the node's own key, runs its own
//! [`Router`](iroh::protocol::Router), and hands this crate the endpoint and the
//! [`ServingNode`] of each individual the node serves on it. What the crate adds is exactly the iroh side of the contract the hive
//! already defines: [`ServingNode::connect`] and [`accept`](ServingNode::accept) take a subduction
//! [`Transport`](subduction_core::transport::Transport) over an open byte connection plus a
//! [`PeerRpc`] client for the peer's part store, and answer with a [`big_hive::Connection`].
//! `big_repo` had the same seam as `open_connection_iroh(endpoint, addr, ..)` and
//! `accept_connection_iroh(connection, endpoint, ..)`, with the embedder (`big_node`) owning the
//! endpoint and the router; [`IrohHive::dial`] is the first, [`SubductionHandler`] the second.
//!
//! # What it exposes
//!
//! [`IrohHive::new`] takes an endpoint, and [`IrohHive::add`] each serving node it serves
//! ([`IrohHive::remove`] stops serving one). It then gives:
//!
//! - [`IrohHive::subduction`], a [`ProtocolHandler`](iroh::protocol::ProtocolHandler) for
//!   [`subduction_iroh::ALPN`]: an accepted connection is routed to the serving node its
//!   handshake challenge is for (`route.rs`), its first bi-directional stream framed as a subduction
//!   transport (`subduction_iroh`'s listener and sender tasks) and handed to
//!   [`ServingNode::accept`] with an RPC client dialing back to the remote endpoint;
//! - [`IrohHive::part_store`], a protocol handler for [`IROH_XRPC_HTTP_ALPN`]: each served node's
//!   part-store service protocols (`big_automata`'s replay and sync rpc, ADR 068), hosted by
//!   `big_automata_rpc` over [`ServingNode::part_store`], a request answered as the identity its
//!   headers name while a session of that identity stands over the remote endpoint (`route.rs`);
//! - [`IrohHive::register`], which registers both on the embedder's
//!   [`RouterBuilder`](iroh::protocol::RouterBuilder) under their ALPNs;
//! - [`IrohHive::dial`], which takes the dialing individual, the address of the peer's node and
//!   the peer's identity, and returns an [`IrohConnection`].
//!
//! Ephemeral frames ride the subduction connection and need nothing of their own.
//!
//! # Who owns what
//!
//! | owner | owns |
//! |---|---|
//! | the embedder | the [`Endpoint`], its router, the iroh runtime, every shutdown order; the [`BigHive`](big_hive::BigHive), its [`Embedder`](big_hive::Embedder) and the seeds |
//! | this crate's [`IrohHive`] | a clone of the endpoint handle, an `Arc<ServingNode>` of each node it serves, and their part-store service hosts ([`IrohHive::stop`], [`IrohHive::remove`]) |
//! | `big_hive` | the sessions: [`ServingNode`] makes, ends and closes them on its own loop |
//!
//! Shutdown is the reverse of construction: the embedder shuts its router down (which ends the
//! accepts holding the serving node), calls [`IrohHive::stop`], then unwraps the node out of its
//! `Arc` and calls [`ServingNode::shutdown`], then the hive.
//!
//! # Identity binding
//!
//! One iroh endpoint per node, keyed by the node's own key (kept in the node's secrets, never an
//! individual's), shared by every individual the node serves (operator, 2026-12-02). The endpoint
//! id names the node, not an identity: an identity is established by the subduction handshake,
//! which the individual signs. Individuals served together are therefore linkable by a remote
//! (one QUIC peer stands behind all of them). That was accepted; a node that wants an individual
//! unlinkable serves it on an endpoint of its own, which is another [`IrohHive`] (several per node
//! are fine).
//!
//! How the handshake binds each side (`route.rs` has the mechanics):
//!
//! 1. A dial names the peer's identity apart from its node's address, and the handshake's audience
//!    is that identity, so only it can answer.
//! 2. An accepted connection is routed on the audience its first frame (the dialer's challenge)
//!    names, read unverified and bounded by [`RouteLimits`]; the node it is routed to verifies the
//!    challenge in its own handshake, so the route grants nothing. A connection that cannot be
//!    routed is closed with [`UNROUTED_CODE`], and one whose handshake fails with
//!    [`HANDSHAKE_FAILED_CODE`].
//! 3. A part-store request names who sends it and whom it is for, and is answered only while a
//!    session between those two identities stands over the remote endpoint it came from.
//!
//! # Connection lifecycle and the end signal
//!
//! Connections are keyed by (identity, peer, connection): the identity is the [`ServingNode`] (one
//! of those an [`IrohHive`] serves, [`IrohConnection::ours`]), the peer is [`big_hive::Connection::peer`], and the connection is the
//! QUIC connection of the subduction ALPN, which is what an [`IrohConnection`] carries together
//! with the hive's handle. A peer may have several at once (a redial that lands before the old
//! one is torn down); the hive speaks over the newest and each one ends on its own.
//!
//! [`IrohConnection::ended`] resolves when **that** connection is over, on either of two events:
//! its QUIC connection closed, whichever way (the peer left, the network broke,
//! [`IrohHive::close`] closed it through [`ServingNode::close_connection`], which disconnects the
//! transport and so the QUIC connection, and applies the end to the node before it returns), or the
//! hive's session over it ended for any reason ([`big_hive::Connection::ended`]). The second is
//! the one the QUIC connection cannot report: subduction drops a session (a handler's failure)
//! while the transport stays up, and the hive applies that. The crate then closes the QUIC
//! connection itself, so the transport and the session end together. Closing a superseded
//! connection leaves the newer one standing, and its `ended` stays pending. This is the
//! "connection finished" signal `big_repo`'s `TransportConnect` returned as an end future for the
//! hub to turn into `ConnLost`.
//!
//! The part-store connection has no signal of its own: `IrohHttp` retains it, re-dials it on the
//! first call after it closes, and drops it with the hive's connection. It is opened lazily, by
//! the first part pull, not by [`IrohHive::dial`].
//!
//! # How `big_node` uses it
//!
//! Not yet: `big_node` still runs on `big_repo` (`big_node/peers.rs` owns the endpoint and the
//! ALPN router with the subduction, big_sync RPC, repo sync and blobs protocols, and calls
//! `BigRepo::accept_connection_iroh` and `open_connection_iroh`). The embedder shape here is the
//! one it will take: its router `.accept`s the two handlers from [`IrohHive::register`] beside
//! its own, and its dial path calls [`IrohHive::dial`] and watches [`IrohConnection::ended`]
//! where it watches the end future of `open_connection_iroh` now.
//!
//! # The browser
//!
//! The crate builds for `wasm32-unknown-unknown`, where iroh reaches peers through relays only: the
//! embedder's endpoint builder decides the relay mode and addresses, and every spawn here goes
//! through `n0_future`, which is a browser task there.

// The part-store e2e spawns the driver loop, whose `Send` is decided there (ADR 062 section 7): proving
// it is a cycle of opaque futures (`Driver::run` -> `update_routes` -> `Pool::drive`) deeper than the
// default limit of 128 (rustc `recursion_depth_exceeding_limit`, future-incompatible).
#![cfg_attr(test, recursion_limit = "256")]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;

use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata_rpc::PeerRpcClient;
use big_automata_rpc::serve::ReplayBinding;
use big_automata_rpc::serve::SyncRpcBinding;
use big_automata_rpc::serve::boot;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::replay::CloseSession;
use big_automata_rpc_core::replay::PageSession;
use big_automata_rpc_core::replay::ReplayProtocol;
use big_automata_rpc_core::replay::SessionError;
use big_automata_rpc_core::replay::SessionPage;
use big_automata_rpc_core::replay::SessionUpdated;
use big_automata_rpc_core::replay::UpdateSession;
use big_automata_rpc_core::sync_rpc::SyncRpcProtocol;
use big_automata_rpc_core::sync_rpc::bucket::BucketsError;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsResponse;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsResponse;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesError;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesResponse;
use big_hive::PeerRpc;
use big_hive::ServingNode;
use big_hive::facade::NetError;
use futures::future::BoxFuture;
use iroh::Endpoint;
use iroh::EndpointAddr;
use iroh::endpoint::Connection;
use iroh::endpoint::ConnectionError;
use iroh::endpoint::RecvStream;
use iroh::endpoint::SendStream;
use iroh::protocol::AcceptError;
use iroh::protocol::ProtocolHandler;
use iroh::protocol::RouterBuilder;
use keyhive_crypto::identifier::Identifier;
use method_core::ContextError;

use service_client_iroh_rs::IROH_XRPC_HTTP_ALPN;
use service_client_iroh_rs::IrohHttp;
use service_utils_rs::RequestContext;
use service_utils_rs::ServerBinding;
use service_utils_rs::StopToken;
use service_utils_rs::TransportContext;
use service_utils_rs::xrpc::IrohXrpcProtocolHandler;
use service_utils_rs::xrpc::XrpcRouter;
use service_utils_rs::xrpc::iroh_protocol_handler;
use sqlite_rs::SqliteDb;
use subduction_core::peer::id::PeerId;
use subduction_iroh::error::RunError;
use subduction_iroh::transport::IrohTransport;

mod route;
pub use route::AS_HEADER;
pub use route::RouteLimits;
pub use route::RouteRefused;
pub use route::TO_HEADER;

use route::Routes;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

/// The largest response body a part-store call accepts, which bounds a replay page.
const MAX_RPC_RESPONSE: usize = 16 << 20;
/// How many part-store connections one endpoint serves at once, over all the individuals it
/// hosts. A connection belongs to a pair of individuals, not to a remote node, and a node that
/// hosts a drawer for others holds several per drawer.
const MAX_RPC_CONNECTIONS: usize = 2048;
/// How many calls one of those connections has in flight.
const MAX_RPC_STREAMS: usize = 64;
/// How many calls to one individual run at once.
const MAX_RPC_HANDLERS: usize = 64;
/// How many polls one individual holds at once. Each connected peer holds one or two for as long as
/// it is connected, and one past the limit is refused and retried on a backoff, so this is how
/// many peers follow a drawer live. A held poll is a parked task.
const MAX_RPC_LONG_POLLS: usize = 512;

/// The application code a QUIC connection is closed with when the node is at its accept limit
/// ([`big_hive::AcceptLimits`]): its total, refused before a stream is read, or the peer's own, refused
/// after its handshake named it. The reason bytes say which. Another code than the `0` of a session
/// that ended, so a dialer can tell a node that is full from one that hung up.
pub const ACCEPT_LIMIT_CODE: u32 = 0xACC;

/// The application code a QUIC connection is closed with when the endpoint did not hand it to any
/// node ([`RouteRefused`]): too many connections waiting, a first frame too large, too slow or
/// not a challenge, or a challenge for an identity the endpoint does not host. The reason bytes
/// say which.
pub const UNROUTED_CODE: u32 = 0xA0D;

/// The application code a QUIC connection is closed with when the node it was routed to did not
/// make it a session (its handshake failed, say a challenge its issuer never signed). Without it
/// the connection would stand, open and idle, until the dialer gave up on it.
pub const HANDSHAKE_FAILED_CODE: u32 = 0xA5F;

/// Why a dial did not make a connection.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
    /// The endpoint or the peer did not finish establishing the session in time.
    #[error("outbound handshake timed out")]
    Timeout,
    /// The QUIC connection was not made.
    #[error("the connection to the peer failed: {0}")]
    Connect(#[from] iroh::endpoint::ConnectError),
    /// The connection was made and closed before its stream opened.
    #[error("the connection to the peer closed: {0}")]
    Closed(#[from] ConnectionError),
    /// The connection was made, and the node did not make it a session.
    #[error(transparent)]
    Net(#[from] NetError),
}

/// Wire for additional XRPC services on an existing authenticated relationship.
/// Opening an HTTP stream does not establish the required Hive session.
pub fn session_http(
    endpoint: Endpoint,
    addr: EndpointAddr,
    ours: Identifier,
    theirs: Identifier,
    max_response: usize,
) -> IrohHttp {
    IrohHttp::new(endpoint, addr, max_response).stamped(route::stamp(ours, theirs))
}

/// One connection of an [`IrohHive`] to a peer: the hive's [`big_hive::Connection`] and the QUIC
/// connection of the subduction ALPN underneath it. Either ends it.
#[derive(Debug, Clone)]
pub struct IrohConnection {
    hive: big_hive::Connection,
    quic: Connection,
    /// The individual of ours whose session this is.
    ours: Identifier,
}

impl IrohConnection {
    /// The connection the hive made over `quic`. The QUIC connection is closed when the hive's
    /// session over it ends, so the transport and the session end together: a session the hive
    /// drops while the transport is up (`big_hive::Ended::SessionDropped`) leaves no half-dead
    /// link behind.
    ///
    /// `binding` is the pair's place in the endpoint's sessions, which vouches for the peer's
    /// part-store requests to `ours` while the session stands: it is dropped when the session ends.
    fn bind(&self, mut binding: route::Binding) {
        binding.live();
        let (ended, closing) = (self.hive.clone(), self.quic.clone());
        drop(n0_future::task::spawn(async move {
            ended.ended().await;
            drop(binding);
            // closing a closed connection changes nothing
            closing.close(0u32.into(), b"the hive ended the session");
        }));
    }

    /// The individual of ours whose session this is.
    pub fn ours(&self) -> Identifier {
        self.ours
    }

    /// The peer, which is whoever signed the handshake.
    pub fn peer(&self) -> Identifier {
        self.hive.peer
    }

    /// The endpoint of the remote node this connection runs to, whichever side dialed it.
    pub fn remote(&self) -> iroh::EndpointId {
        self.quic.remote_id()
    }

    /// The hive's handle, which [`ServingNode::close_connection`] takes.
    pub fn hive(&self) -> &big_hive::Connection {
        &self.hive
    }

    /// Resolves when this connection, and not another of the same peer, has ended, with why: the
    /// QUIC connection closed (the peer left, the network broke, a close), or the hive's session
    /// over it ended for any reason ([`big_hive::Connection::ended`]), which includes the hive
    /// dropping the session while the transport stayed up. It resolves at once for a connection
    /// that already has.
    pub async fn ended(&self) -> big_hive::Ended {
        match futures::future::select(Box::pin(self.hive.ended()), Box::pin(self.quic.closed()))
            .await
        {
            futures::future::Either::Left((ended, _)) => ended,
            futures::future::Either::Right((closed, _)) => {
                big_hive::Ended::Transport(closed.to_string())
            }
        }
    }

    /// Whether the connection is over: its QUIC connection closed, or the hive's session ended.
    pub fn is_closed(&self) -> bool {
        self.hive.is_closed() || self.quic.close_reason().is_some()
    }
}

/// Who is told of each connection a peer dialed to us and the hive accepted.
type Accepted = Arc<dyn Fn(IrohConnection) + Send + Sync>;

/// The connections of an [`IrohHive`] that stand, in the order they were made, each with whether
/// this side dialed it: what the one-transport-per-peer policy chooses among (see the crate docs'
/// "Replacement policy").
#[derive(Default)]
struct Standing(Mutex<Vec<(IrohConnection, bool)>>);

impl Standing {
    /// Admit `connection`, which `serving` has made a session, and settle its peer: of the peer's
    /// standing connections one survives, and each of the others is replaced by it
    /// ([`ServingNode::replace`], so the peer has a session throughout), after which the replaced
    /// connection's own watcher closes its QUIC connection.
    ///
    /// The survivor is chosen by a rule both ends compute from what they share: a connection
    /// dialed by the endpoint with the smaller id beats one dialed by the other, and of two dialed
    /// by the same side the newer wins. Two nodes dialing each other at once see the two
    /// connections finish in orders of their own, so "the newer wins" alone would have each close
    /// the connection the other kept and leave the pair with no session; the dialer is the same
    /// fact at both ends, so they keep the same connection.
    async fn admit<D: SqliteDb>(
        &self,
        serving: &ServingNode<D>,
        connection: &IrohConnection,
        dialed: bool,
    ) {
        let us = Identifier::from(serving.individual());
        let peer = connection.peer();
        // a connection dialed by the smaller id outranks the other's; arrival order breaks ties
        let rank = |dialed: bool| u8::from(dialed == (us.to_bytes() < peer.to_bytes()));
        let replacements = {
            let mut standing = self.0.lock().expect("never held across a panic");
            standing.retain(|(held, _)| !held.is_closed());
            standing.push((connection.clone(), dialed));
            let of_peer = || standing.iter().filter(|(held, _)| held.peer() == peer);
            let survivor = of_peer()
                .enumerate()
                .max_by_key(|(arrival, (_, dialed))| (rank(*dialed), *arrival))
                .map(|(_, (held, _))| held.clone())
                .expect("the connection just admitted is of its peer");
            of_peer()
                .filter(|(held, _)| held.hive != survivor.hive)
                .map(|(held, _)| (held.clone(), survivor.clone()))
                .collect::<Vec<_>>()
        };
        for (loser, survivor) in replacements {
            // `Err` is a connection that ended on its own since the choice was made: it is gone
            // already, which is what the replacement was for, and the survivor stands
            if serving.replace(&loser.hive, &survivor.hive).await.is_err() {
                tracing::debug!("a connection ended before its replacement was applied");
            }
        }
    }
}

/// The client of a namespace of a peer's part store ([`IrohHive::part_store_rpc`]): what a sync
/// driver of the embedder's own namespace pulls through.
pub type PartStoreClient = PeerRpcClient<IrohHttp, IrohHttp>;

/// A serving node an [`IrohHive`] hosts, with what its endpoint keeps of it.
struct Hosted<D: SqliteDb> {
    serving: Arc<ServingNode<D>>,
    standing: Arc<Standing>,
    /// Each registration owns a fresh signal, even when the same identity is re-added.
    retired: tokio::sync::watch::Sender<bool>,
    /// The part-store service's host, which outlives the router that serves its bindings.
    rpc_stop: StopToken,
}

/// Subscribed under the routing lock. Fields drop in declaration order, so even a cancelled
/// handler releases its node before the last receiver wakes `remove`.
struct Incoming<D: SqliteDb> {
    serving: Arc<ServingNode<D>>,
    standing: Arc<Standing>,
    retired: tokio::sync::watch::Receiver<bool>,
}

/// What an [`IrohHive`] and its handlers share.
struct Shared<D: SqliteDb> {
    endpoint: Endpoint,
    hosted: Mutex<BTreeMap<[u8; 32], Hosted<D>>>,
    routes: Arc<Routes>,
    accepted: Option<Accepted>,
    limits: RouteLimits,
    /// Connections waiting for their first frame ([`RouteLimits::pending`]).
    waiting: Arc<AtomicUsize>,
    #[cfg(all(test, not(target_arch = "wasm32")))]
    before_publish: Mutex<Option<Arc<tokio::sync::Barrier>>>,
}

impl<D: SqliteDb> Shared<D> {
    fn incoming(&self, individual: Identifier) -> Option<Incoming<D>> {
        let hosted = self.hosted.lock().expect("never held across a panic");
        let node = hosted.get(&individual.to_bytes())?;
        Some(Incoming {
            serving: Arc::clone(&node.serving),
            standing: Arc::clone(&node.standing),
            retired: node.retired.subscribe(),
        })
    }

    /// The serving node of `individual` and its standing connections, if this endpoint hosts it.
    fn node(&self, individual: Identifier) -> Option<(Arc<ServingNode<D>>, Arc<Standing>)> {
        self.hosted
            .lock()
            .expect("never held across a panic")
            .get(&individual.to_bytes())
            .map(|hosted| (Arc::clone(&hosted.serving), Arc::clone(&hosted.standing)))
    }
}

/// The serving nodes of one iroh endpoint, which they share. See the crate docs.
pub struct IrohHive<D: SqliteDb> {
    shared: Arc<Shared<D>>,
}

impl<D: SqliteDb> IrohHive<D> {
    /// Serve on `endpoint`, whose key is the node's own and none of its individuals'. The
    /// individuals it serves are [`add`](Self::add)ed. `accepted` is told of each peer connection
    /// the subduction handler makes a session of (a dial's [`IrohConnection`] is its own return).
    pub fn new(endpoint: Endpoint, accepted: Option<Accepted>, limits: RouteLimits) -> Self {
        let routes = Arc::new(Routes {
            routers: Mutex::default(),
            sessions: Arc::default(),
            limits,
        });
        Self {
            shared: Arc::new(Shared {
                endpoint,
                hosted: Mutex::default(),
                routes,
                accepted,
                limits,
                waiting: Arc::default(),
                #[cfg(all(test, not(target_arch = "wasm32")))]
                before_publish: Mutex::default(),
            }),
        }
    }

    /// Serve `serving`'s individual on this endpoint: dials to it are routed to it, its part store
    /// answers requests for it, and it can [`dial`](Self::dial). Adding an individual twice is an
    /// embedder bug and panics.
    pub fn add(&self, serving: Arc<ServingNode<D>>) {
        self.add_with_services(serving, |_| {});
    }

    /// Mount extra methods on just this principal's router. The same live-pair
    /// dispatch runs before any method, including those installed by the embedder.
    pub fn add_with_services(
        &self,
        serving: Arc<ServingNode<D>>,
        mount: impl FnOnce(&mut XrpcRouter),
    ) {
        let individual = Identifier::from(serving.individual()).to_bytes();
        let (replay, rpc_stop) = boot(serving.part_store(), requester);
        let mut xrpc = XrpcRouter::with_admission_limits(
            MAX_RPC_RESPONSE,
            MAX_RPC_HANDLERS,
            MAX_RPC_LONG_POLLS,
        );
        <ReplayBinding<_> as ServerBinding<ReplayProtocol>>::mount(
            &mut xrpc,
            ReplayBinding::new(Arc::clone(&replay.host)),
        )
        .expect("mount the replay protocol");
        <SyncRpcBinding<_> as ServerBinding<SyncRpcProtocol>>::mount(
            &mut xrpc,
            SyncRpcBinding::new(Arc::clone(&replay.host)),
        )
        .expect("mount the sync rpc protocol");
        mount(&mut xrpc);
        let mut hosted = self
            .shared
            .hosted
            .lock()
            .expect("never held across a panic");
        assert!(
            !hosted.contains_key(&individual),
            "an individual is served once on an endpoint"
        );
        self.shared
            .routes
            .routers
            .lock()
            .expect("never held across a panic")
            .insert(individual, xrpc.into_router());
        hosted.insert(
            individual,
            Hosted {
                serving,
                standing: Arc::default(),
                retired: tokio::sync::watch::Sender::new(false),
                rpc_stop,
            },
        );
    }

    /// Stop serving `individual` here: no dial is routed to it any more and its part-store host
    /// stops. Answers its serving node, for the embedder to close its connections and shut it down.
    /// Drains incoming handshakes, including any acceptance callback already committed to run.
    /// Removing an individual that is not served is an embedder bug and panics.
    pub async fn remove(&self, individual: Identifier) -> Arc<ServingNode<D>> {
        let key = individual.to_bytes();
        let hosted = {
            let mut nodes = self
                .shared
                .hosted
                .lock()
                .expect("never held across a panic");
            let hosted = nodes
                .remove(&key)
                .expect("only a served individual is removed");
            hosted.retired.send_replace(true);
            self.shared
                .routes
                .routers
                .lock()
                .expect("never held across a panic")
                .remove(&key);
            hosted
        };
        hosted.retired.closed().await;
        hosted.rpc_stop.stop().await;
        hosted.serving
    }

    /// The handler of [`subduction_iroh::ALPN`]: register it on the embedder's router.
    pub fn subduction(&self) -> SubductionHandler<D> {
        SubductionHandler {
            shared: Arc::clone(&self.shared),
        }
    }

    /// The handler of [`IROH_XRPC_HTTP_ALPN`]: the part stores of every individual served here,
    /// each request routed by its headers (see `route.rs`). Register it on the embedder's router.
    pub fn part_store(&self) -> IrohXrpcProtocolHandler {
        let router = axum::Router::new()
            .fallback(route::dispatch)
            .with_state(Arc::clone(&self.shared.routes));
        iroh_protocol_handler(router, MAX_RPC_CONNECTIONS, MAX_RPC_STREAMS)
    }

    /// The part store `theirs` serves on its endpoint's XRPC ALPN, at the node `addr` locates,
    /// called as `ours`: the client a sync driver of a namespace the embedder added to the hive's
    /// store ([`BigHive::add_namespace`](big_hive::BigHive::add_namespace)) pulls it through. The
    /// driver names its namespace in each request's body, and the peer's service answers for it
    /// under that namespace's policy, while a session of the pair stands.
    pub fn part_store_rpc(
        &self,
        addr: EndpointAddr,
        ours: Identifier,
        theirs: Identifier,
    ) -> PartStoreClient {
        PeerRpcClient::over_wire(
            IrohHttp::new(self.shared.endpoint.clone(), addr, MAX_RPC_RESPONSE)
                .stamped(route::stamp(ours, theirs)),
        )
    }

    /// Register both handlers on the embedder's router under their ALPNs.
    pub fn register(&self, router: RouterBuilder) -> RouterBuilder {
        router
            .accept(subduction_iroh::ALPN, self.subduction())
            .accept(IROH_XRPC_HTTP_ALPN, self.part_store())
    }

    /// Dial `to` at the node `addr` locates, as `by` (an individual served here): open the
    /// subduction connection, sign the handshake as `by` for the audience `to`, so that only `to`
    /// can answer it, and make it a session of `by`'s node, with `to`'s part store reachable on
    /// the address's XRPC ALPN. The Hub then runs the keyhive round with the peer, which needs its
    /// contact card ([`BigHive::receive_keyhive_contact_card`](big_hive::BigHive::receive_keyhive_contact_card)).
    /// Dialing as an individual not served here is an embedder bug and panics.
    pub async fn dial(
        &self,
        by: Identifier,
        addr: EndpointAddr,
        to: Identifier,
    ) -> Result<IrohConnection, DialError> {
        let (serving, standing) = self
            .shared
            .node(by)
            .expect("a dial is made by an individual served on the endpoint");
        let connection = open(&self.shared, &serving, addr, to).await?;
        standing.admit(&serving, &connection, true).await;
        Ok(connection)
    }

    /// Close one connection and only it: its end is applied to its node before this returns
    /// ([`ServingNode::close_connection`]), and [`IrohConnection::ended`] resolves.
    pub async fn close(&self, connection: &IrohConnection) {
        let (serving, _) = self
            .shared
            .node(connection.ours)
            .expect("a connection's individual is served until it is removed");
        serving.close_connection(&connection.hive).await;
    }

    /// Stop every part-store host. Call it after the embedder's router has shut down.
    pub async fn stop(self) {
        let hosted = std::mem::take(
            &mut *self
                .shared
                .hosted
                .lock()
                .expect("never held across a panic"),
        );
        for (_, hosted) in hosted {
            hosted.rpc_stop.stop().await;
        }
    }
}

/// Open a subduction connection to `to` at `addr` and make it a session of `serving`. The pair is
/// pending in the endpoint's sessions from before the handshake, so a request `to` makes to
/// `serving`'s part store as soon as its own side of the handshake is done waits for this side's,
/// and goes live with the session (see `route.rs`).
async fn open<D: SqliteDb>(
    shared: &Shared<D>,
    serving: &ServingNode<D>,
    addr: EndpointAddr,
    to: Identifier,
) -> Result<IrohConnection, DialError> {
    let ours = Identifier::from(serving.individual());
    let binding = shared
        .routes
        .sessions
        .pending(*addr.id.as_bytes(), to, ours);
    // Bound the physical attempt, not just a caller's wait for the Peers
    // actor. Otherwise a silent endpoint occupies the identity pair forever.
    // Admission runs outside this timer: once the handshake succeeds we must
    // finish installing (or replacing) the session.
    let mut transport = None;
    let establish = async {
        let quic = transport.insert(
            shared
                .endpoint
                .connect(addr.clone(), subduction_iroh::ALPN)
                .await?,
        );
        let (send, recv) = quic.open_bi().await?;
        let wire = wire_up(quic.clone(), send, recv);
        let rpc = IrohRpc::to(&shared.endpoint, addr, ours, to);
        Ok::<_, DialError>(serving.connect(wire, rpc, to).await?)
    };
    let hive = match n0_future::time::timeout(shared.limits.handshake_deadline, establish).await {
        Ok(result) => result?,
        Err(_) => {
            // The framing tasks also hold the transport after wire_up.
            if let Some(quic) = transport {
                quic.close(HANDSHAKE_FAILED_CODE.into(), b"handshake timed out");
            }
            return Err(DialError::Timeout);
        }
    };
    let quic = transport.expect("a handshake requires a connection");
    let connection = IrohConnection { hive, quic, ours };
    connection.bind(binding);
    Ok(connection)
}

/// The handler of [`subduction_iroh::ALPN`]: a peer's connection, routed to the node it is for and
/// made a session of it.
#[derive(Clone)]
pub struct SubductionHandler<D: SqliteDb> {
    shared: Arc<Shared<D>>,
}

impl<D: SqliteDb> std::fmt::Debug for SubductionHandler<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubductionHandler").finish_non_exhaustive()
    }
}

impl<D: SqliteDb> ProtocolHandler for SubductionHandler<D> {
    async fn accept(&self, quic: Connection) -> Result<(), AcceptError> {
        let shared = &self.shared;
        let remote = quic.remote_id();
        // Routing reads from a remote no node has admitted, so it is bounded: a place among the
        // connections waiting for their first frame, then one frame of a challenge's size, in time.
        let Some(waiting) = route::Waiting::enter(&shared.waiting, shared.limits.pending) else {
            return Err(unrouted(&quic, RouteRefused::Pending));
        };
        let (send, recv, frame) = route::first_frame(&quic, shared.limits)
            .await
            .map_err(|refused| unrouted(&quic, refused))?;
        let challenged =
            route::Challenged::read(&frame).map_err(|refused| unrouted(&quic, refused))?;
        let Some(mut incoming) = shared.incoming(challenged.audience) else {
            return Err(unrouted(&quic, RouteRefused::Unhosted));
        };
        drop(waiting);
        let serving = &incoming.serving;
        // The node's own bound, now that it is known which node the connection is for: nothing of
        // the session is made yet, so a node at its total spends only this check on it.
        let admission = match serving.admit() {
            Ok(admission) => admission,
            Err(refused) => return Err(refuse(&quic, refused)),
        };
        let ours = challenged.audience;
        let binding = shared
            .routes
            .sessions
            .pending(*remote.as_bytes(), challenged.issuer, ours);
        let transport = route::Replayed::new(wire_up(quic.clone(), send, recv), frame);
        let rpc = IrohRpc::to(
            &shared.endpoint,
            EndpointAddr::new(remote),
            ours,
            challenged.issuer,
        );
        // A peer need not finish its handshake for removal to make progress. Hive ends
        // an establishment whose waiter was dropped; also close the framing transport.
        let hive = {
            use futures::future::Either;
            let retired = std::pin::pin!(incoming.retired.changed());
            let accept = std::pin::pin!(serving.accept(admission, transport, rpc));
            match futures::future::select(retired, accept).await {
                Either::Left(_) => return Err(unrouted(&quic, RouteRefused::Unhosted)),
                Either::Right((result, _)) => result,
            }
        }
        .map_err(|error| match error {
            // the peer is named by its handshake and holds its limit already
            big_hive::NetError::AcceptLimit(_) => refuse(&quic, error),
            error => {
                quic.close(HANDSHAKE_FAILED_CODE.into(), error.to_string().as_bytes());
                AcceptError::from_err(error)
            }
        })?;
        // the handshake verified the challenge the route was read from, so its signer is the peer
        assert_eq!(
            hive.peer, challenged.issuer,
            "the node accepted the challenge the connection was routed on"
        );
        let connection = IrohConnection { hive, quic, ours };
        incoming.standing.admit(serving, &connection, false).await;
        #[cfg(all(test, not(target_arch = "wasm32")))]
        {
            let pause = shared.before_publish.lock().unwrap().take();
            if let Some(pause) = pause {
                pause.wait().await;
                pause.wait().await;
            }
        }
        // Commit the binding against this registration, not a new one for the same key.
        // Never hold a lock across the embedder callback; the receiver covers it too.
        let published = {
            let retired = incoming.retired.borrow();
            if !*retired {
                connection.bind(binding);
            }
            !*retired
        };
        if !published {
            let error = unrouted(&connection.quic, RouteRefused::Unhosted);
            serving.close_connection(&connection.hive).await;
            return Err(error);
        }
        if let Some(accepted) = &shared.accepted {
            accepted(connection);
        }
        Ok(())
    }
}

/// Turn a connection away before it reached a node: close it with [`UNROUTED_CODE`] and why.
fn unrouted(quic: &Connection, refused: RouteRefused) -> AcceptError {
    quic.close(UNROUTED_CODE.into(), refused.to_string().as_bytes());
    AcceptError::from_err(refused)
}

/// Turn the peer away: close its QUIC connection with [`ACCEPT_LIMIT_CODE`] and the reason, which is
/// what the dialer sees (`ConnectionError::ApplicationClosed`). The connections the peer already has
/// are other QUIC connections and stand.
fn refuse(quic: &Connection, refused: big_hive::NetError) -> AcceptError {
    quic.close(ACCEPT_LIMIT_CODE.into(), refused.to_string().as_bytes());
    AcceptError::from_err(refused)
}

/// Make `connection`'s stream a subduction transport: the framing tasks run, and the transport is
/// what the node's handshake runs over (the node signs it, so this makes no session). The peer id
/// it carries is the remote endpoint's, which names the remote node; the peer's identity is the
/// handshake's.
fn wire_up(connection: Connection, send: SendStream, recv: RecvStream) -> IrohTransport {
    let peer = PeerId::new(*connection.remote_id().as_bytes());
    let (transport, outbound) = IrohTransport::new(peer, connection);
    detach(subduction_iroh::tasks::listener_task(
        transport.clone(),
        recv,
    ));
    detach(subduction_iroh::tasks::sender_task(send, outbound));
    transport
}

/// Run a framing task to its end. Its failure is a connection that broke, which the task has
/// already logged and closed the connection for; the node learns it as a lost session.
fn detach(task: impl Future<Output = Result<(), RunError>> + Send + 'static) {
    drop(n0_future::task::spawn(async move {
        if let Err(error) = task.await {
            tracing::debug!(%error, "an iroh framing task ended on a broken connection");
        }
    }));
}

/// The principal a part-store request acts as: the identity its headers named, which the
/// endpoint's dispatch vouched for (a session of that identity stands over the remote endpoint the
/// request came from, see `route.rs`). What that principal may read is the part store's decision,
/// from the keyhive state it was derived from.
fn requester(_: &RequestContext, transport: &TransportContext) -> Result<PeerKey, ContextError> {
    match transport {
        TransportContext::IrohSession { principal, .. } => Ok(PeerKey::new(principal.as_bytes())),
        _ => Err(ContextError::Unauthenticated),
    }
}

/// A peer's part-store service as the hive calls it ([`PeerRpc`]): `big_automata_rpc`'s client
/// over the peer's XRPC ALPN, which `IrohHttp` dials on the first call and again after the
/// connection closes.
struct IrohRpc(PeerRpcClient<IrohHttp, IrohHttp>);

impl IrohRpc {
    /// The part store of `theirs`, at the node `addr` locates, called as `ours`: each request
    /// names both (see `route.rs`).
    fn to(endpoint: &Endpoint, addr: EndpointAddr, ours: Identifier, theirs: Identifier) -> Self {
        Self(PeerRpcClient::over_wire(
            IrohHttp::new(endpoint.clone(), addr, MAX_RPC_RESPONSE)
                .stamped(route::stamp(ours, theirs)),
        ))
    }
}

impl PeerRpc for IrohRpc {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>> {
        Box::pin(self.0.part_summaries(req))
    }

    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        Box::pin(self.0.update_replay_session(req))
    }

    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        Box::pin(self.0.page_replay_session(req))
    }

    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        Box::pin(self.0.close_replay_session(req))
    }

    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        Box::pin(self.0.get_changed_buckets(req))
    }

    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        Box::pin(self.0.leaf_buckets(req))
    }
}
