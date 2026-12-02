//! The two-hive link the tests of every crate that serves a [`BigHive`] over iroh share
//! (feature `test-support`, native only): hives that already exist, each linked to the others over
//! real iroh in process.
//!
//! A [`Peer`] is a hive's one serving individual on an endpoint of its own, with both protocol
//! handlers on a router it owns: direct addressing on the loopback, no relay, so a test exercises
//! this crate and `big_hive` and not iroh's discovery. The fixture takes the hive and its serving
//! node rather than building them, because what makes a hive is the embedder's (a cabinet's actor
//! base, a node's database and keys), and each embedder's tests already have theirs.
//!
//! ```ignore
//! let (a, b) = (Peer::serve(hive_a, node_a, 1).await, Peer::serve(hive_b, node_b, 2).await);
//! let dialed = a.link(&b).await;   // cards and group parts both ways, then a dials b
//! ```
//!
//! [`Peer::link`] is "out of band" introduction plus a dial. A test that wants the introduction
//! apart from the dial (a grant before the first connection, a refused dial) calls
//! [`Peer::introduce`] and [`Peer::dial`] itself. A test then waits on a public condition with
//! [`until`], never by driving a round.

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_hive::BigHive;
use big_hive::ServingNode;
use iroh::Endpoint;
use iroh::EndpointAddr;
use iroh::RelayMode;
use iroh::SecretKey;
use iroh::endpoint::presets;
use iroh::protocol::Router;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::SqliteDb;

use crate::DialError;
use crate::IrohConnection;
use crate::IrohHive;
use crate::RouteLimits;

/// An endpoint keyed by `seed` that dials and is dialed on the loopback only.
pub async fn endpoint(seed: u8) -> Endpoint {
    Endpoint::builder(presets::Minimal)
        .clear_ip_transports()
        .bind_addr((std::net::Ipv4Addr::LOCALHOST, 0))
        .expect("a loopback address binds")
        .relay_mode(RelayMode::Disabled)
        .secret_key(SecretKey::from_bytes(&[seed; 32]))
        .bind()
        .await
        .expect("the endpoint binds")
}

/// Wait, in small steps of real time, for `condition` to hold. The bound is generous: it exists
/// so a test that never converges fails with `what` and not with the runner's timeout.
pub async fn until(what: &str, mut condition: impl AsyncFnMut() -> bool) {
    let waited = n0_future::time::timeout(Duration::from_secs(60), async {
        while !condition().await {
            n0_future::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "never held: {what}");
}

/// One hive's serving individual on an endpoint and router of its own.
pub struct Peer<D: SqliteDb> {
    pub hive: Arc<BigHive<D>>,
    pub node: Arc<ServingNode<D>>,
    pub endpoint: Endpoint,
    pub iroh: IrohHive<D>,
    router: Router,
    accepted: Arc<Mutex<Vec<IrohConnection>>>,
}

impl<D: SqliteDb> Peer<D> {
    /// Serve `node` (from `hive.serve(..)`) on an endpoint keyed by `node_seed`, which is the
    /// node's and names no individual.
    pub async fn serve(hive: Arc<BigHive<D>>, node: ServingNode<D>, node_seed: u8) -> Self {
        Self::serve_routed(hive, node, node_seed, RouteLimits::default()).await
    }

    /// [`serve`](Self::serve) with the endpoint's routing bounds `limits`.
    pub async fn serve_routed(
        hive: Arc<BigHive<D>>,
        node: ServingNode<D>,
        node_seed: u8,
        limits: RouteLimits,
    ) -> Self {
        let node = Arc::new(node);
        let endpoint = endpoint(node_seed).await;
        let accepted = Arc::<Mutex<Vec<IrohConnection>>>::default();
        let sink = Arc::clone(&accepted);
        let iroh = IrohHive::new(
            endpoint.clone(),
            Some(Arc::new(move |connection| {
                sink.lock().unwrap().push(connection);
            })),
            limits,
        );
        iroh.add(Arc::clone(&node));
        let router = iroh.register(Router::builder(endpoint.clone())).spawn();
        Self {
            hive,
            node,
            endpoint,
            iroh,
            router,
            accepted,
        }
    }

    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    /// The individual this peer serves.
    pub fn id(&self) -> Identifier {
        self.node.individual().into()
    }

    /// The connections the subduction handler has made sessions of, oldest first.
    pub fn accepted(&self) -> Vec<IrohConnection> {
        self.accepted.lock().unwrap().clone()
    }

    /// Take `other`'s contact card, which is what lets this side grant it or run a keyhive round
    /// with it, and declare its group part, which the hive serves only once declared and derived.
    /// Out of band in production.
    pub async fn introduce(&self, other: &Self) {
        self.hive
            .receive_keyhive_contact_card(self.node.individual(), other.node.contact_card())
            .await
            .expect("a hive takes a card");
        self.hive.index_group_parts(&[other.id()]).await;
        self.hive.group_parts_ready().await;
    }

    /// Dial `other`'s individual at its node, as this peer's.
    pub async fn dial(&self, other: &Self) -> Result<IrohConnection, DialError> {
        self.iroh.dial(self.id(), other.addr(), other.id()).await
    }

    /// Introduce both ways, dial `other`, and wait until it has accepted: the two hives are linked
    /// when this returns. Returns the dialed side's connection.
    pub async fn link(&self, other: &Self) -> IrohConnection {
        self.introduce(other).await;
        other.introduce(self).await;
        let seen = other.accepted().len();
        let dialed = self.dial(other).await.expect("the dial makes a session");
        until("the dialed peer accepts the connection", async || {
            other.accepted().len() > seen
        })
        .await;
        dialed
    }

    /// Stop serving: the router (which ends the accepts holding the node), the iroh service, then
    /// the node. The hive is the embedder's and is left running.
    pub async fn stop(self) {
        self.router.shutdown().await.expect("the router shuts down");
        drop(self.router);
        self.iroh.stop().await;
        drop(self.accepted);
        Arc::into_inner(self.node)
            .expect("no accept outlives the router that ran it")
            .shutdown()
            .await;
    }
}
