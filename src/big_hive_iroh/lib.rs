//! The hive's iroh half: the adapters and protocol handlers that bind a [`big_hive::ServingNode`]
//! to an iroh endpoint **the embedder owns**.
//!
//! This crate never creates, configures or closes an [`Endpoint`]. The embedder (a node binary, a
//! browser host) builds one iroh endpoint per identity it serves, runs its own
//! [`Router`](iroh::protocol::Router), and hands this crate the endpoint and the
//! [`ServingNode`] to serve. What the crate adds is exactly the iroh side of the contract the hive
//! already defines: [`ServingNode::connect`] and [`accept`](ServingNode::accept) take a subduction
//! [`Transport`](subduction_core::transport::Transport) over an open byte connection plus a
//! [`PeerRpc`] client for the peer's part store, and answer with a [`big_hive::Connection`].
//! `big_repo` had the same seam as `open_connection_iroh(endpoint, addr, ..)` and
//! `accept_connection_iroh(connection, endpoint, ..)`, with the embedder (`big_node`) owning the
//! endpoint and the router; [`IrohHive::dial`] is the first, [`SubductionHandler`] the second.
//!
//! # What it exposes
//!
//! [`IrohHive::new`] binds an endpoint and a serving node. It then gives:
//!
//! - [`IrohHive::subduction`], a [`ProtocolHandler`](iroh::protocol::ProtocolHandler) for
//!   [`subduction_iroh::ALPN`]: an accepted connection's first bi-directional stream is framed as a
//!   subduction transport (`subduction_iroh`'s listener and sender tasks) and handed to
//!   [`ServingNode::accept`] with an RPC client dialing back to the remote endpoint;
//! - [`IrohHive::part_store`], a protocol handler for [`IROH_XRPC_HTTP_ALPN`]: the part store's
//!   service protocols (`big_automata`'s replay and sync rpc, ADR 068), hosted by
//!   `big_automata_rpc` over [`ServingNode::part_store`], answering each request as the identity
//!   of the iroh endpoint that made it;
//! - [`IrohHive::register`], which registers both on the embedder's
//!   [`RouterBuilder`](iroh::protocol::RouterBuilder) under their ALPNs;
//! - [`IrohHive::dial`], which takes a peer's [`EndpointAddr`] and returns an [`IrohConnection`].
//!
//! Ephemeral frames ride the subduction connection and need nothing of their own.
//!
//! # Who owns what
//!
//! | owner | owns |
//! |---|---|
//! | the embedder | the [`Endpoint`], its router, the iroh runtime, every shutdown order; the [`BigHive`](big_hive::BigHive), its [`Embedder`](big_hive::Embedder) and the seeds |
//! | this crate's [`IrohHive`] | clones of the endpoint handle and of the `Arc<ServingNode>`, and the part-store service's host ([`IrohHive::stop`]) |
//! | `big_hive` | the sessions: [`ServingNode`] makes, ends and closes them on its own loop |
//!
//! Shutdown is the reverse of construction: the embedder shuts its router down (which ends the
//! accepts holding the serving node), calls [`IrohHive::stop`], then unwraps the node out of its
//! `Arc` and calls [`ServingNode::shutdown`], then the hive.
//!
//! # Identity binding
//!
//! One iroh endpoint serves one identity, and the endpoint's secret key **is** that identity's
//! seed: the endpoint id, the keyhive individual, the Hub's peer id and the key the subduction
//! handshake signs with are the same 32 bytes. The fork's `subduction_iroh` principal for a node
//! needs the handshake signer to be the endpoint's key, and a remote that dialed two identities
//! of one hive through one endpoint would see one QUIC peer behind both and link them. The
//! embedder derives the endpoint's secret key from the seed it already holds for the hive.
//!
//! The binding is enforced in three places:
//!
//! 1. [`IrohHive::new`] refuses an endpoint whose id is not the serving node's individual
//!    ([`IdentityMismatch`]).
//! 2. A dial pins the handshake to the address's endpoint id (the handshake audience), so the peer
//!    that answers must be that identity.
//! 3. An accepted peer must have signed the handshake as the endpoint id its QUIC connection is
//!    authenticated as. A peer that signs as another key is closed through
//!    [`ServingNode::close_connection`] (applied before the handler returns) and refused.
//!
//! # Connection lifecycle and the end signal
//!
//! Connections are keyed by (identity, peer, connection): the identity is the [`ServingNode`] (and
//! so this [`IrohHive`]), the peer is [`big_hive::Connection::peer`], and the connection is the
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

#[cfg(all(test, not(target_arch = "wasm32")))]
mod e2e;

use std::sync::Arc;
use std::sync::Mutex;

use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata_rpc::PeerRpcClient;
use big_automata_rpc::serve::Replay;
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

/// The largest response body a part-store call accepts, which bounds a replay page.
const MAX_RPC_RESPONSE: usize = 16 << 20;
/// How many peers' part-store connections one node serves at once, and streams in flight on
/// each: calls are small, and a peer holds one connection.
const MAX_RPC_CONNECTIONS: usize = 256;
const MAX_RPC_STREAMS: usize = 64;

/// The application code a QUIC connection is closed with when the node is at its accept limit
/// ([`big_hive::AcceptLimits`]): its total, refused before a stream is read, or the peer's own, refused
/// after its handshake named it. The reason bytes say which. Another code than the `0` of a session
/// that ended, so a dialer can tell a node that is full from one that hung up.
pub const ACCEPT_LIMIT_CODE: u32 = 0xACC;

/// Why a dial did not make a connection.
#[derive(Debug, thiserror::Error)]
pub enum DialError {
    /// The address's endpoint id is not a valid identity key, so nobody could have answered as it.
    #[error("the address names no identity: its endpoint id is not a valid key")]
    NotAnIdentity,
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

/// The endpoint handed to [`IrohHive::new`] is not the identity of the serving node it was
/// handed with. That is an embedder bug (it derives the endpoint's key from the node's seed), so
/// it is reported at construction and never at dial.
#[derive(Debug, thiserror::Error)]
#[error("the endpoint's id is not the serving node's individual")]
pub struct IdentityMismatch;

/// One connection of an [`IrohHive`] to a peer: the hive's [`big_hive::Connection`] and the QUIC
/// connection of the subduction ALPN underneath it. Either ends it.
#[derive(Debug, Clone)]
pub struct IrohConnection {
    hive: big_hive::Connection,
    quic: Connection,
}

impl IrohConnection {
    /// The connection the hive made over `quic`. The QUIC connection is closed when the hive's
    /// session over it ends, so the transport and the session end together: a session the hive
    /// drops while the transport is up (`big_hive::Ended::SessionDropped`) leaves no half-dead
    /// link behind.
    fn new(hive: big_hive::Connection, quic: Connection) -> Self {
        let (ended, closing) = (hive.clone(), quic.clone());
        drop(n0_future::task::spawn(async move {
            ended.ended().await;
            // closing a closed connection changes nothing
            closing.close(0u32.into(), b"the hive ended the session");
        }));
        Self { hive, quic }
    }

    /// The peer, which is whoever signed the handshake.
    pub fn peer(&self) -> Identifier {
        self.hive.peer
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

/// A [`ServingNode`] bound to the embedder's iroh endpoint. See the crate docs.
pub struct IrohHive<D: SqliteDb> {
    endpoint: Endpoint,
    serving: Arc<ServingNode<D>>,
    accepted: Option<Accepted>,
    standing: Arc<Standing>,
    replay: Replay<big_hive::HivePartStore<D>>,
    /// The part-store service's host, which outlives the router that serves its bindings.
    rpc_stop: StopToken,
}

impl<D: SqliteDb> IrohHive<D> {
    /// Bind `serving`, an identity's node, to `endpoint`, which must be that identity's: the
    /// endpoint's id is the node's individual. `accepted` is told of each peer connection the
    /// subduction handler makes a session of (a dial's [`IrohConnection`] is its own return).
    pub fn new(
        endpoint: Endpoint,
        serving: Arc<ServingNode<D>>,
        accepted: Option<Accepted>,
    ) -> Result<Self, IdentityMismatch> {
        if Identifier::from(serving.individual()).to_bytes() != *endpoint.id().as_bytes() {
            return Err(IdentityMismatch);
        }
        let (replay, rpc_stop) = boot(serving.part_store(), requester);
        Ok(Self {
            endpoint,
            serving,
            accepted,
            standing: Arc::default(),
            replay,
            rpc_stop,
        })
    }

    /// The handler of [`subduction_iroh::ALPN`]: register it on the embedder's router.
    pub fn subduction(&self) -> SubductionHandler<D> {
        SubductionHandler {
            endpoint: self.endpoint.clone(),
            serving: Arc::clone(&self.serving),
            accepted: self.accepted.clone(),
            standing: Arc::clone(&self.standing),
        }
    }

    /// The handler of [`IROH_XRPC_HTTP_ALPN`]: the part-store service of this node. Register it
    /// on the embedder's router.
    pub fn part_store(&self) -> IrohXrpcProtocolHandler {
        let mut xrpc = XrpcRouter::new(MAX_RPC_RESPONSE);
        <ReplayBinding<_> as ServerBinding<ReplayProtocol>>::mount(
            &mut xrpc,
            ReplayBinding::new(Arc::clone(&self.replay.host)),
        )
        .expect("mount the replay protocol");
        <SyncRpcBinding<_> as ServerBinding<SyncRpcProtocol>>::mount(
            &mut xrpc,
            SyncRpcBinding::new(Arc::clone(&self.replay.host)),
        )
        .expect("mount the sync rpc protocol");
        iroh_protocol_handler(xrpc.into_router(), MAX_RPC_CONNECTIONS, MAX_RPC_STREAMS)
    }

    /// Register both handlers on the embedder's router under their ALPNs.
    pub fn register(&self, router: RouterBuilder) -> RouterBuilder {
        router
            .accept(subduction_iroh::ALPN, self.subduction())
            .accept(IROH_XRPC_HTTP_ALPN, self.part_store())
    }

    /// Dial the node at `addr`, whose endpoint id is the identity that must answer: open the
    /// subduction connection, sign the handshake as this node and make it a session, with the
    /// peer's part store reachable on its XRPC ALPN. The Hub then runs the keyhive round with the
    /// peer, which needs its contact card
    /// ([`BigHive::receive_keyhive_contact_card`](big_hive::BigHive::receive_keyhive_contact_card)).
    pub async fn dial(&self, addr: EndpointAddr) -> Result<IrohConnection, DialError> {
        let connection = open(&self.endpoint, &self.serving, addr).await?;
        self.standing.admit(&self.serving, &connection, true).await;
        Ok(connection)
    }

    /// Close one connection of this node and only it: its end is applied to the node before this
    /// returns ([`ServingNode::close_connection`]), and [`IrohConnection::ended`] resolves.
    pub async fn close(&self, connection: &IrohConnection) {
        self.serving.close_connection(&connection.hive).await;
    }

    /// Stop the part-store service's host. Call it after the embedder's router has shut down.
    pub async fn stop(self) {
        self.rpc_stop.stop().await;
    }
}

/// [`IrohHive::dial`] without the check that `endpoint` is `serving`'s identity, which the tests
/// of the accept side's own check need to get past.
async fn open<D: SqliteDb>(
    endpoint: &Endpoint,
    serving: &ServingNode<D>,
    addr: EndpointAddr,
) -> Result<IrohConnection, DialError> {
    let peer = Identifier::from_bytes(*addr.id.as_bytes()).map_err(|_| DialError::NotAnIdentity)?;
    let quic = endpoint
        .connect(addr.clone(), subduction_iroh::ALPN)
        .await?;
    let (send, recv) = quic.open_bi().await?;
    let transport = wire_up(quic.clone(), send, recv);
    let rpc = IrohRpc::to(endpoint, addr);
    let hive = serving.connect(transport, rpc, peer).await?;
    Ok(IrohConnection::new(hive, quic))
}

/// The handler of [`subduction_iroh::ALPN`]: a peer's connection, made a session of the node.
#[derive(Clone)]
pub struct SubductionHandler<D: SqliteDb> {
    endpoint: Endpoint,
    serving: Arc<ServingNode<D>>,
    accepted: Option<Accepted>,
    standing: Arc<Standing>,
}

impl<D: SqliteDb> std::fmt::Debug for SubductionHandler<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubductionHandler").finish_non_exhaustive()
    }
}

impl<D: SqliteDb> ProtocolHandler for SubductionHandler<D> {
    async fn accept(&self, quic: Connection) -> Result<(), AcceptError> {
        let remote = quic.remote_id();
        // The first point a peer can be refused: nothing of it has been read, no stream accepted
        // and no handshake run, so a node at its total spends only this check on the connection.
        let admission = match self.serving.admit() {
            Ok(admission) => admission,
            Err(refused) => return Err(refuse(&quic, refused)),
        };
        let (send, recv) = quic.accept_bi().await.map_err(AcceptError::from_err)?;
        let transport = wire_up(quic.clone(), send, recv);
        let rpc = IrohRpc::to(&self.endpoint, EndpointAddr::new(remote));
        let hive = self
            .serving
            .accept(admission, transport, rpc)
            .await
            .map_err(|error| match error {
                // the peer is named by its handshake and holds its limit already
                big_hive::NetError::AcceptLimit(_) => refuse(&quic, error),
                error => AcceptError::from_err(error),
            })?;
        if hive.peer.to_bytes() != *remote.as_bytes() {
            // One identity per endpoint: a peer that signed as a key other than its endpoint's
            // is not a peer of this node. Closing the connection ends the session at once.
            self.serving.close_connection(&hive).await;
            return Err(AcceptError::from_err(PeerIsNotItsEndpoint));
        }
        let connection = IrohConnection::new(hive, quic);
        self.standing.admit(&self.serving, &connection, false).await;
        if let Some(accepted) = &self.accepted {
            accepted(connection);
        }
        Ok(())
    }
}

/// Turn the peer away: close its QUIC connection with [`ACCEPT_LIMIT_CODE`] and the reason, which is
/// what the dialer sees (`ConnectionError::ApplicationClosed`). The connections the peer already has
/// are other QUIC connections and stand.
fn refuse(quic: &Connection, refused: big_hive::NetError) -> AcceptError {
    quic.close(ACCEPT_LIMIT_CODE.into(), refused.to_string().as_bytes());
    AcceptError::from_err(refused)
}

#[derive(Debug, thiserror::Error)]
#[error("the peer signed its handshake as a key other than its endpoint's")]
struct PeerIsNotItsEndpoint;

/// Make `connection`'s stream a subduction transport: the framing tasks run, and the transport is
/// what the node's handshake runs over (the node signs it, so this makes no session). The peer id
/// it carries is the remote endpoint's, which is the peer's identity.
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

/// The principal a part-store request acts as: the key of the iroh endpoint that made it, which is
/// the identity of the peer (one identity per endpoint). What that principal may read is the
/// part store's decision, from the keyhive state it was derived from.
fn requester(_: &RequestContext, transport: &TransportContext) -> Result<PeerKey, ContextError> {
    match transport {
        TransportContext::Iroh { endpoint } => Ok(PeerKey::new(endpoint.as_bytes())),
        _ => Err(ContextError::Unauthenticated),
    }
}

/// A peer's part-store service as the hive calls it ([`PeerRpc`]): `big_automata_rpc`'s client
/// over the peer's XRPC ALPN, which `IrohHttp` dials on the first call and again after the
/// connection closes.
struct IrohRpc(PeerRpcClient<IrohHttp, IrohHttp>);

impl IrohRpc {
    fn to(endpoint: &Endpoint, addr: EndpointAddr) -> Self {
        Self(PeerRpcClient::over_wire(IrohHttp::new(
            endpoint.clone(),
            addr,
            MAX_RPC_RESPONSE,
        )))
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
