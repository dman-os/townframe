//! Two hives over real iroh, in process: each [`Site`] is a [`BigHive`] opened the production way on
//! its own SQLite, serving one identity on an endpoint the test owns (direct addressing on the
//! loopback, no relay, so a test exercises the crate and not iroh's discovery) with the crate's two
//! handlers registered on the test's own router.
//!
//! What is covered, end to end:
//!
//! - founding a document, a grant, writes on both sides and their convergence;
//! - a redial replacing the first connection, the crate closing its transport, and a simultaneous
//!   dial leaving both sites the same connection;
//! - an identity that is not its endpoint's, refused on both sides of the binding.
//!
//! The part-store service itself (replay and the sync rpc, hosted by `big_automata_rpc`) is
//! exercised over iroh in [`part_store`], with no hive behind it.

mod part_store;

use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use automerge::ROOT;
use automerge::ReadDoc;
use automerge::transaction::Transactable;
use big_hive::BigHive;
use big_hive::Config;
use big_hive::Embedder;
use big_hive::KeyUnavailable;
use big_hive::Seed;
use big_hive::ServingNode;
use futures::FutureExt;
use futures::future::BoxFuture;
use iroh::Endpoint;
use iroh::EndpointAddr;
use iroh::RelayMode;
use iroh::SecretKey;
use iroh::endpoint::ConnectionError;
use iroh::endpoint::presets;
use iroh::protocol::Router;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::Kek;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;

use crate::DialError;
use crate::IdentityMismatch;
use crate::IrohConnection;
use crate::IrohHive;

static SQLITE: std::sync::LazyLock<SqliteRuntime> = std::sync::LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

/// A hive's storage and the seed of its one identity, which a real embedder keeps in a keyring.
struct Storage {
    db: Database,
    who: IndividualId,
    seed: [u8; 32],
}

impl Storage {
    async fn new(seed: u8) -> Arc<Self> {
        let db = SQLITE.ephemeral(&[]).expect("an ephemeral database");
        for (table, migrations) in BigHive::<Database>::migrations() {
            db.apply_migrations(table, migrations).await.unwrap();
        }
        let who = IndividualId::try_from(
            ed25519_dalek::SigningKey::from_bytes(&[seed; 32]).verifying_key(),
        )
        .expect("a signing key is a valid key");
        Arc::new(Self {
            db,
            who,
            seed: [seed; 32],
        })
    }
}

impl Embedder for Storage {
    type Db = Database;
    type Keks = Kek;
    type Rng = rand08::rngs::OsRng;

    fn db(&self) -> Database {
        self.db.clone()
    }

    fn clock(&self) -> big_automata::kit::Clock {
        Arc::new(web_time::Instant::now)
    }

    fn wall(&self) -> big_hive::WallClock {
        big_hive::WallClock::system()
    }

    fn rng(&self) -> Self::Rng {
        rand08::rngs::OsRng
    }

    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>> {
        let found = (who == self.who).then(|| Seed::new(self.seed));
        futures::future::ready(found.ok_or(KeyUnavailable)).boxed()
    }

    fn keks(&self, _: IndividualId) -> BoxFuture<'_, Result<Kek, KeyUnavailable>> {
        futures::future::ready(Ok(Kek::new(1, [7; 32]))).boxed()
    }
}

/// An endpoint keyed by `seed` that dials and is dialed on the loopback only.
async fn endpoint(seed: u8) -> Endpoint {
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

/// Wait, in small steps of real time, for `condition` to hold.
async fn until(what: &str, mut condition: impl AsyncFnMut() -> bool) {
    let waited = tokio::time::timeout(Duration::from_secs(60), async {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "never held: {what}");
}

/// One hive serving its identity: the hive and the node, with no network yet.
struct Core {
    hive: Arc<BigHive<Database>>,
    who: IndividualId,
    node: Arc<ServingNode<Database>>,
}

impl Core {
    async fn open(seed: u8) -> Self {
        Self::open_with(seed, big_hive::AcceptLimits::default()).await
    }

    async fn open_with(seed: u8, accept: big_hive::AcceptLimits) -> Self {
        let storage = Storage::new(seed).await;
        let who = storage.who;
        let config = Config {
            accept,
            backoff: big_hive::Backoff {
                min: Duration::from_millis(20),
                max: Duration::from_millis(200),
            },
            ..Config::default()
        };
        let hive = BigHive::open(storage, config).await;
        hive.register_individual(who)
            .await
            .expect("the embedder holds the seed");
        let node = Arc::new(hive.serve(who).await.expect("the individual serves"));
        Self { hive, who, node }
    }

    async fn shutdown(self) {
        Arc::into_inner(self.node)
            .expect("no accept outlives the router that ran it")
            .shutdown()
            .await;
        self.hive.shutdown().await;
    }
}

/// A hive on an endpoint of the identity's own, with both handlers on a router the site owns.
struct Site {
    core: Core,
    endpoint: Endpoint,
    iroh: IrohHive<Database>,
    router: Router,
    /// What the subduction handler made sessions of.
    accepted: Arc<Mutex<Vec<IrohConnection>>>,
}

impl Site {
    async fn open(seed: u8) -> Self {
        Self::open_with(seed, big_hive::AcceptLimits::default()).await
    }

    async fn open_with(seed: u8, accept: big_hive::AcceptLimits) -> Self {
        let core = Core::open_with(seed, accept).await;
        let endpoint = endpoint(seed).await;
        let accepted = Arc::<Mutex<Vec<IrohConnection>>>::default();
        let sink = Arc::clone(&accepted);
        let iroh = IrohHive::new(
            endpoint.clone(),
            Arc::clone(&core.node),
            Some(Arc::new(move |connection| {
                sink.lock().unwrap().push(connection);
            })),
        )
        .expect("the endpoint is the node's identity");
        let router = iroh.register(Router::builder(endpoint.clone())).spawn();
        Self {
            core,
            endpoint,
            iroh,
            router,
            accepted,
        }
    }

    fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    fn id(&self) -> Identifier {
        self.core.who.into()
    }

    /// Each takes the other's contact card, which is what lets either grant the other or run a
    /// keyhive round with it. Out of band in production.
    async fn introduce(&self, other: &Site) {
        self.core
            .hive
            .receive_keyhive_contact_card(self.core.who, other.core.node.contact_card())
            .await
            .expect("a hive takes a card");
        // A node pulls the part of its own principal from a peer, which serves it only if it
        // declared it, and serves it once the group-part worker has derived it: the embedder
        // declares the peer's part on introducing it (as `big_hive`'s two-hive fixture does).
        self.core.hive.index_group_parts(&[other.id()]).await;
        self.core.hive.group_parts_ready().await;
    }

    async fn shutdown(self) {
        // the router's end ends the accepts holding the node; then the service, node and hive
        self.router.shutdown().await.expect("the router shuts down");
        drop(self.router);
        self.iroh.stop().await;
        drop(self.accepted);
        self.core.shutdown().await;
    }

    async fn create(&self) -> DocumentId {
        self.core
            .hive
            .create_doc(self.core.who, big_hive::NewDoc::default())
            .await
            .expect("founds a document")
    }

    async fn grant(&self, doc: DocumentId, to: Identifier, power: Power) {
        self.core
            .hive
            .grant_doc_access(self.core.who, doc, to, power)
            .await
            .expect("grants");
    }

    async fn write(&self, doc: DocumentId, key: &'static str, value: &'static str) {
        let handle = self
            .core
            .hive
            .get_doc(self.core.who, &doc, big_hive::OpenOptions::default())
            .await
            .expect("the hive is not draining");
        handle
            .edit(big_hive::DocEdit::plain(move |tx| {
                tx.put(ROOT, key, value)?;
                Ok(())
            }))
            .await
            .expect("the hive writes");
    }

    /// The string at `key` of this hive's copy of `doc`, once the document has arrived and its
    /// content decrypts.
    async fn read(&self, doc: DocumentId, key: &'static str) -> String {
        let mut read = None;
        until(key, async || {
            let handle = self
                .core
                .hive
                .get_doc(self.core.who, &doc, big_hive::OpenOptions::default())
                .await
                .expect("the hive is not draining");
            read = handle
                .try_read(move |doc| {
                    doc.get(ROOT, key)
                        .expect("a read of a key")
                        .map(|(value, _)| value.into_string().expect("a string value"))
                })
                .await
                // not yet readable here: its access has not arrived
                .unwrap_or(None);
            read.is_some()
        })
        .await;
        read.expect("held")
    }
}

#[tokio::test]
async fn two_hives_found_grant_write_on_both_sides_and_converge_over_iroh() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;

    let dialed = a
        .iroh
        .dial(b.addr())
        .await
        .expect("the dial makes a session");
    assert_eq!(dialed.peer(), b.id());
    until("b accepts a's connection", async || {
        b.accepted.lock().unwrap().len() == 1
    })
    .await;
    assert_eq!(b.accepted.lock().unwrap()[0].peer(), a.id());

    let doc = a.create().await;
    a.write(doc, "from_a", "before the grant").await;
    a.grant(doc, b.id(), Power::Edit).await;

    // what a wrote before the grant, and b writes back what a then reads
    assert_eq!(b.read(doc, "from_a").await, "before the grant");
    b.write(doc, "from_b", "after the grant").await;
    assert_eq!(a.read(doc, "from_b").await, "after the grant");
    a.write(doc, "later_a", "live").await;
    assert_eq!(b.read(doc, "later_a").await, "live");

    a.shutdown().await;
    b.shutdown().await;
}

/// A redial of a peer supersedes the first connection by the crate's policy: the hive replaces
/// it ([`big_hive::Ended::Replaced`]) and the crate closes its QUIC connection, on the side that
/// replaced it and (by the closing) on the side that was left. The newer one stands and carries a
/// document. [`IrohHive::close`] still closes exactly the connection it names.
#[tokio::test]
async fn a_redial_replaces_the_first_connection_and_the_crate_closes_its_transport() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;

    let first = a.iroh.dial(b.addr()).await.expect("the first dial");
    let second = a.iroh.dial(b.addr()).await.expect("a redial supersedes it");
    assert_eq!(first.peer(), second.peer());
    until("b accepts both", async || {
        b.accepted.lock().unwrap().len() == 2
    })
    .await;

    // the first is over, and the crate, which owns the transport, closed it. Both ends settle the
    // peer's connections by the same rule, so b may close the first's QUIC connection before a's
    // own replacement is applied (a's second dial is still being made while b accepts it): a is
    // then told of the transport's end, which is the same connection ending either way
    assert!(matches!(
        first.ended().await,
        big_hive::Ended::Replaced | big_hive::Ended::Transport(_)
    ));
    first.quic.closed().await;
    assert!(
        second.ended().now_or_never().is_none(),
        "the newer connection of the same peer stands"
    );
    assert_eq!(
        a.core.node.connections(b.id()).await,
        [second.hive().clone()]
    );

    // the newer one carries a document
    let doc = a.create().await;
    a.write(doc, "over_the_newer", "write").await;
    a.grant(doc, b.id(), Power::Edit).await;
    assert_eq!(b.read(doc, "over_the_newer").await, "write");

    // the accepting side sees the closed QUIC connection as its first's end, and only it
    let theirs = b.accepted.lock().unwrap().clone();
    until("one of b's connections ends", async || {
        theirs
            .iter()
            .filter(|connection| connection.ended().now_or_never().is_some())
            .count()
            == 1
    })
    .await;

    a.iroh.close(&second).await;
    assert_eq!(second.ended().await, big_hive::Ended::Closed);
    second.quic.closed().await;

    a.shutdown().await;
    b.shutdown().await;
}

/// Two sites dial each other at once. Each sees the two connections finish in an order of its
/// own, and the policy keeps the one dialed by the smaller endpoint id on both sides, so the pair
/// is left with the same connection and a session over it (a "newer wins" rule would have each
/// close what the other kept).
#[tokio::test]
async fn a_simultaneous_dial_leaves_both_sites_the_same_connection() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;

    let (a_dialed, b_dialed) = tokio::join!(a.iroh.dial(b.addr()), b.iroh.dial(a.addr()));
    let (a_dialed, b_dialed) = (a_dialed.expect("a dials b"), b_dialed.expect("b dials a"));
    until("each accepts the other's dial", async || {
        a.accepted.lock().unwrap().len() == 1 && b.accepted.lock().unwrap().len() == 1
    })
    .await;
    let a_accepted = a.accepted.lock().unwrap()[0].clone();
    let b_accepted = b.accepted.lock().unwrap()[0].clone();

    // the survivor is the connection dialed by the smaller endpoint id, which is the same
    // connection seen from both ends, and the other, dialed by the larger id, is gone at both
    let a_is_smaller = a.id().to_bytes() < b.id().to_bytes();
    let (kept, kept_theirs, lost, lost_theirs) = if a_is_smaller {
        (&a_dialed, &b_accepted, &b_dialed, &a_accepted)
    } else {
        (&b_dialed, &a_accepted, &a_dialed, &b_accepted)
    };
    until(
        "the larger id's dial is replaced on both sides",
        async || lost.is_closed() && lost_theirs.is_closed(),
    )
    .await;
    assert!(!kept.is_closed() && !kept_theirs.is_closed());
    assert_eq!(a.core.node.connections(b.id()).await.len(), 1);
    assert_eq!(b.core.node.connections(a.id()).await.len(), 1);

    // and the pair has a session
    let doc = a.create().await;
    a.write(doc, "after_the_race", "held").await;
    a.grant(doc, b.id(), Power::Edit).await;
    assert_eq!(b.read(doc, "after_the_race").await, "held");

    a.shutdown().await;
    b.shutdown().await;
}

/// The QUIC connection closing ends the connection, on the side that closed it and the side that
/// was left, and `is_closed` follows.
#[tokio::test]
async fn a_closed_quic_connection_ends_the_connection_on_both_sides() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;
    let dialed = a
        .iroh
        .dial(b.addr())
        .await
        .expect("the dial makes a session");
    until("b accepts a's connection", async || {
        b.accepted.lock().unwrap().len() == 1
    })
    .await;
    let accepted = b.accepted.lock().unwrap()[0].clone();
    assert!(!dialed.is_closed() && !accepted.is_closed());

    dialed.quic.close(7u32.into(), b"the test closed it");
    assert!(matches!(
        dialed.ended().await,
        big_hive::Ended::Transport(_)
    ));
    assert!(matches!(
        accepted.ended().await,
        big_hive::Ended::Transport(_)
    ));
    assert!(dialed.is_closed() && accepted.is_closed());

    a.shutdown().await;
    b.shutdown().await;
}

/// The hive dropping its session while the QUIC connection stays up ends the connection too, and
/// the crate then closes the QUIC connection so the two end together. The QUIC connection alone
/// never reports this: it is open when the hive drops the session.
#[tokio::test]
async fn a_session_the_hive_drops_with_the_quic_connection_up_ends_the_connection() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;
    let dialed = a
        .iroh
        .dial(b.addr())
        .await
        .expect("the dial makes a session");
    until("b accepts a's connection", async || {
        b.accepted.lock().unwrap().len() == 1
    })
    .await;
    let accepted = b.accepted.lock().unwrap()[0].clone();
    assert!(dialed.quic.close_reason().is_none(), "the transport is up");
    assert!(dialed.ended().now_or_never().is_none());

    a.core.node.drop_session(b.id()).await;
    assert_eq!(dialed.ended().await, big_hive::Ended::SessionDropped);
    assert!(dialed.is_closed());
    // the transport follows the session, and the peer sees its connection go
    dialed.quic.closed().await;
    assert!(matches!(
        accepted.ended().await,
        big_hive::Ended::Transport(_)
    ));

    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn an_endpoint_that_is_not_the_nodes_identity_is_refused() {
    let core = Core::open(1).await;
    // an endpoint of another key than the node's: the pair never binds
    let stranger = endpoint(9).await;
    assert!(matches!(
        IrohHive::new(stranger.clone(), Arc::clone(&core.node), None),
        Err(IdentityMismatch)
    ));
    stranger.close().await;
    core.shutdown().await;
}

#[tokio::test]
async fn a_peer_that_signs_as_a_key_other_than_its_endpoints_is_refused() {
    let b = Site::open(2).await;
    // a hive of identity 1 dials from an endpoint of key 9, which `IrohHive` would not bind
    let a = Core::open(1).await;
    let stranger = endpoint(9).await;
    a.hive
        .receive_keyhive_contact_card(a.who, b.core.node.contact_card())
        .await
        .expect("a hive takes a card");

    let dialed = crate::open(&stranger, &a.node, b.addr()).await;
    // b's handler saw the handshake signed as 1 on a connection authenticated as 9, and closed
    // the session it had just made; a's dial is whatever the closing left it
    let connection = match dialed {
        Ok(connection) => connection,
        Err(DialError::Net(_) | DialError::Closed(_)) => {
            assert!(b.accepted.lock().unwrap().is_empty());
            stranger.close().await;
            a.shutdown().await;
            b.shutdown().await;
            return;
        }
        Err(other) => panic!("the dial failed unexpectedly: {other}"),
    };
    connection.ended().await;
    assert!(
        b.accepted.lock().unwrap().is_empty(),
        "b never made the stranger a session"
    );
    stranger.close().await;
    a.shutdown().await;
    b.shutdown().await;
}

/// A node at its total turns the next connection away before reading a byte of it, with the
/// application code a dialer can tell from a hang-up, and the connection it holds is untouched.
#[tokio::test]
async fn a_node_at_its_total_closes_the_next_connection_with_the_accept_limit_code() {
    let limits = big_hive::AcceptLimits {
        total: 1,
        per_peer: 1,
    };
    let (a, b, c) = (
        Site::open(1).await,
        Site::open_with(2, limits).await,
        Site::open(3).await,
    );
    a.introduce(&b).await;
    b.introduce(&a).await;
    let held = a.iroh.dial(b.addr()).await.expect("b has a place");

    // c opens only the QUIC connection: b refuses it at the admission, no stream is read
    let quic = c
        .endpoint
        .connect(b.addr(), subduction_iroh::ALPN)
        .await
        .expect("QUIC connects before the handler refuses");
    let ConnectionError::ApplicationClosed(closed) = quic.closed().await else {
        panic!("b closes the connection with an application code");
    };
    assert_eq!(closed.error_code, crate::ACCEPT_LIMIT_CODE.into());
    assert_eq!(b.accepted.lock().unwrap().len(), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(200), held.ended())
            .await
            .is_err(),
        "a's connection stands"
    );

    a.shutdown().await;
    b.shutdown().await;
    c.shutdown().await;
}

/// A peer that holds its per-peer limit and dials again is closed with the same code once its
/// handshake names it (a node cannot know the peer before), and its first connection stands.
#[tokio::test]
async fn a_peer_over_its_limit_is_closed_after_its_handshake_and_its_first_connection_stands() {
    let limits = big_hive::AcceptLimits {
        total: 8,
        per_peer: 1,
    };
    let (a, b) = (Site::open(1).await, Site::open_with(2, limits).await);
    a.introduce(&b).await;
    b.introduce(&a).await;
    let held = a
        .iroh
        .dial(b.addr())
        .await
        .expect("the first is within the limit");

    let refused = a.iroh.dial(b.addr()).await;
    assert!(
        matches!(
            refused,
            Err(DialError::Net(_) | DialError::Closed(_) | DialError::Connect(_))
        ),
        "{refused:?}"
    );
    assert_eq!(b.accepted.lock().unwrap().len(), 1);
    assert_eq!(
        b.core.node.connections(a.id()).await.len(),
        1,
        "b holds the one connection"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), held.ended())
            .await
            .is_err(),
        "the first connection stands"
    );

    a.shutdown().await;
    b.shutdown().await;
}
