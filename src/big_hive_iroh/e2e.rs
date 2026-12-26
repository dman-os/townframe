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
//! - one endpoint keyed by the node and shared by two individuals, each dialed and synced on its
//!   own;
//! - the routing bounds (a first frame too large, too slow, for an identity not hosted, or not
//!   signed by its issuer) and the part store answering only for a pair whose session stands.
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
use crate::IrohConnection;
use crate::IrohHive;
use crate::RouteLimits;
use crate::UNROUTED_CODE;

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
        Self::open_routed(seed, accept, RouteLimits::default()).await
    }

    /// A site whose endpoint is keyed by the node (`seed + 100`), not by its individual: the
    /// endpoint id names nobody a peer dials.
    async fn open_routed(seed: u8, accept: big_hive::AcceptLimits, limits: RouteLimits) -> Self {
        let core = Core::open_with(seed, accept).await;
        let endpoint = endpoint(seed + 100).await;
        let accepted = Arc::<Mutex<Vec<IrohConnection>>>::default();
        let sink = Arc::clone(&accepted);
        let iroh = IrohHive::new(
            endpoint.clone(),
            Some(Arc::new(move |connection| {
                sink.lock().unwrap().push(connection);
            })),
            limits,
        );
        iroh.add(Arc::clone(&core.node));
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

    /// Dial `other`'s individual at its node, as this site's.
    async fn dial(&self, other: &Site) -> Result<IrohConnection, DialError> {
        self.iroh.dial(self.id(), other.addr(), other.id()).await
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
            .get_doc(&doc, big_hive::OpenOptions::default())
            .await
            .expect("the hive is not draining");
        handle
            .edit(
                self.core.who,
                big_hive::DocEdit::plain(move |tx| {
                    tx.put(ROOT, key, value)?;
                    Ok(())
                }),
            )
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
                .get_doc(&doc, big_hive::OpenOptions::default())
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
        .dial(a.id(), b.addr(), b.id())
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

    let first = a
        .iroh
        .dial(a.id(), b.addr(), b.id())
        .await
        .expect("the first dial");
    let second = a
        .iroh
        .dial(a.id(), b.addr(), b.id())
        .await
        .expect("a redial supersedes it");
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

    let (a_dialed, b_dialed) = tokio::join!(
        a.iroh.dial(a.id(), b.addr(), b.id()),
        b.iroh.dial(b.id(), a.addr(), a.id())
    );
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

/// A stale endpoint can still accept QUIC without answering the challenge.
/// Its physical dial must end before the caller can try the next address.
#[tokio::test]
async fn silent_endpoint_releases_the_dial_for_the_next_address() {
    let a = Site::open_routed(
        1,
        Default::default(),
        RouteLimits {
            handshake_deadline: Duration::from_secs(1),
            ..Default::default()
        },
    )
    .await;
    let b = Site::open(2).await;
    a.introduce(&b).await;
    b.introduce(&a).await;
    let stale = endpoint(103).await;
    stale.set_alpns(vec![subduction_iroh::ALPN.to_vec()]);
    let silent = async {
        let conn = stale.accept().await.unwrap().await.unwrap();
        let _stream = conn.accept_bi().await.unwrap();
        conn.closed().await
    };
    let (result, closed) = tokio::join!(a.iroh.dial(a.id(), stale.addr(), b.id()), silent);
    assert!(matches!(result, Err(DialError::Timeout)));
    assert!(matches!(closed, ConnectionError::ApplicationClosed(_)));
    assert!(a.core.node.connections(b.id()).await.is_empty());
    let fresh = a.dial(&b).await.unwrap();
    assert!(!fresh.is_closed());
    stale.close().await;
    a.shutdown().await;
    b.shutdown().await;
}

/// Removal races a real handshake after Hive made the session but before the endpoint
/// published it. It must reclaim the serving reference without stopping the entire router.
#[tokio::test]
async fn remove_drains_an_incoming_handshake_without_publishing_it() {
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;
    let pause = Arc::new(tokio::sync::Barrier::new(2));
    *b.iroh.shared.before_publish.lock().unwrap() = Some(Arc::clone(&pause));
    let (dialed, _) = tokio::join!(a.dial(&b), pause.wait());
    let dialed = dialed.expect("the handshake succeeded");

    {
        let mut removal = std::pin::pin!(b.iroh.remove(b.id()));
        assert!(futures::poll!(&mut removal).is_pending());
        assert!(b.iroh.shared.node(b.id()).is_none(), "no new routes");
        pause.wait().await;
        drop(removal.await);
    }
    assert_eq!(Arc::strong_count(&b.core.node), 1, "the handler drained");
    assert!(b.accepted.lock().unwrap().is_empty());
    assert!(b.core.node.connections(a.id()).await.is_empty());
    dialed.ended().await;

    b.iroh.add(Arc::clone(&b.core.node));
    let fresh = a.dial(&b).await.expect("the replacement accepts normally");
    until("only the new connection is published", async || {
        b.accepted.lock().unwrap().len() == 1
    })
    .await;
    assert!(!fresh.is_closed());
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
        .dial(a.id(), b.addr(), b.id())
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
        .dial(a.id(), b.addr(), b.id())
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

/// A node at its total turns the next connection for it away once the connection's challenge names
/// it, before its handshake, with the application code a dialer can tell from a hang-up, and the
/// connection it holds is untouched.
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
    let held = a.dial(&b).await.expect("b has a place");

    // c sends a challenge for b: the endpoint routes it to b, whose admission refuses it before
    // any handshake
    let closed = raw(&c, &b, |frame| frame.extend(challenge_frame(b.id()))).await;
    assert_eq!(closed, crate::ACCEPT_LIMIT_CODE);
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
        .dial(a.id(), b.addr(), b.id())
        .await
        .expect("the first is within the limit");

    let refused = a.iroh.dial(a.id(), b.addr(), b.id()).await;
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

/// A frame of a challenge for `audience`, sealed by a key of its own, then with a byte of its
/// signature flipped: enough for an endpoint to route on, which never trusts it, and never enough
/// for a node's handshake.
fn challenge_frame(audience: Identifier) -> Vec<u8> {
    use subduction_core::handshake::HandshakeMessage;
    use subduction_core::handshake::audience::Audience;
    use subduction_core::handshake::challenge::Challenge;
    use subduction_core::peer::id::PeerId;
    use subduction_core::timestamp::TimestampSeconds;
    let challenge = Challenge::new(
        Audience::Known(PeerId::new(audience.to_bytes())),
        TimestampSeconds::now(),
        subduction_crypto::nonce::Nonce::from_u128(7),
    );
    let signer = subduction_crypto::signer::memory::MemorySigner::new(
        ed25519_dalek::SigningKey::from_bytes(&[42; 32]),
    );
    let signed = futures::executor::block_on(subduction_crypto::signed::Signed::seal::<
        future_form::Sendable,
        _,
    >(&signer, challenge))
    .into_signed();
    let mut message = HandshakeMessage::SignedChallenge(signed).encode();
    // the signature is the last 64 bytes
    *message.last_mut().expect("a signed message") ^= 1;
    let length = u32::try_from(message.len()).expect("a challenge is small");
    [length.to_be_bytes().as_slice(), &message].concat()
}

/// Open a subduction connection from `from`'s endpoint to `to`'s, write what `write` builds on
/// its stream (nothing opens no stream at all), and answer the application code it is closed with.
async fn raw(from: &Site, to: &Site, write: impl FnOnce(&mut Vec<u8>)) -> u32 {
    let quic = from
        .endpoint
        .connect(to.addr(), subduction_iroh::ALPN)
        .await
        .expect("QUIC connects before the handler decides");
    let mut bytes = Vec::new();
    write(&mut bytes);
    if !bytes.is_empty() {
        let (mut send, _recv) = quic.open_bi().await.expect("a stream opens");
        // the endpoint may close the connection before it reads all of it
        let _sent = send.write_all(&bytes).await;
        let ConnectionError::ApplicationClosed(closed) = quic.closed().await else {
            panic!("the endpoint closes the connection with an application code");
        };
        return u32::try_from(closed.error_code.into_inner()).expect("a u32 code");
    }
    let ConnectionError::ApplicationClosed(closed) = quic.closed().await else {
        panic!("the endpoint closes the connection with an application code");
    };
    u32::try_from(closed.error_code.into_inner()).expect("a u32 code")
}

/// One endpoint, keyed by the node, serves two individuals of two hives: a remote dials each by
/// its identity at the one address, each dial lands on its own node, and the remote syncs a
/// document with each (whose part pulls ride the endpoint's routed part store).
#[tokio::test]
async fn one_endpoint_serves_two_individuals_each_dialed_and_synced_on_its_own() {
    let (x, y) = (Core::open(1).await, Core::open(2).await);
    let shared = endpoint(100).await;
    let iroh = IrohHive::new(shared.clone(), None, RouteLimits::default());
    iroh.add(Arc::clone(&x.node));
    iroh.add(Arc::clone(&y.node));
    let router = iroh.register(Router::builder(shared.clone())).spawn();
    let r = Site::open(3).await;
    for core in [&x, &y] {
        let id: Identifier = core.who.into();
        r.core
            .hive
            .receive_keyhive_contact_card(r.core.who, core.node.contact_card())
            .await
            .expect("r takes the card");
        core.hive
            .receive_keyhive_contact_card(core.who, r.core.node.contact_card())
            .await
            .expect("the core takes r's card");
        r.core.hive.index_group_parts(&[id]).await;
        core.hive.index_group_parts(&[r.id()]).await;
        core.hive.group_parts_ready().await;
    }
    r.core.hive.group_parts_ready().await;

    let doc = r.create().await;
    r.write(doc, "title", "shared").await;
    for core in [&x, &y] {
        let id: Identifier = core.who.into();
        let dialed = r
            .iroh
            .dial(r.id(), shared.addr(), id)
            .await
            .expect("the one address reaches each individual");
        assert_eq!(
            dialed.peer(),
            id,
            "the individual dialed is the one that answers"
        );
        assert_eq!(core.node.connections(r.id()).await.len(), 1);
        r.grant(doc, id, Power::Read).await;
    }
    for core in [&x, &y] {
        until("each individual reads the document", async || {
            core.hive
                .get_doc(&doc, big_hive::OpenOptions::default())
                .await
                .expect("the hive runs")
                .read(|doc| {
                    doc.get(ROOT, "title")
                        .unwrap()
                        .map(|(value, _)| value.to_string())
                })
                .await
                .ok()
                .flatten()
                .is_some()
        })
        .await;
    }

    router.shutdown().await.expect("the router shuts down");
    drop(router);
    iroh.stop().await;
    r.shutdown().await;
    x.shutdown().await;
    y.shutdown().await;
    shared.close().await;
}

/// The endpoint turns away, with [`UNROUTED_CODE`] and before any node admits it, a connection
/// whose first frame is too large, too slow, not a challenge, or a challenge for an identity it
/// does not host; and a challenge it routes on but its issuer never signed makes no session and
/// is closed with [`HANDSHAKE_FAILED_CODE`](crate::HANDSHAKE_FAILED_CODE).
#[tokio::test]
async fn a_connection_the_endpoint_cannot_route_is_closed_before_any_node_admits_it() {
    let limits = RouteLimits {
        first_frame_deadline: Duration::from_millis(300),
        ..RouteLimits::default()
    };
    let b = Site::open_routed(2, big_hive::AcceptLimits::default(), limits).await;
    let a = Site::open(1).await;
    let stranger = Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[77; 32]));

    // a length prefix past a challenge's size: refused from the prefix, the body never read
    let oversized = raw(&a, &b, |frame| frame.extend((1u32 << 20).to_be_bytes())).await;
    // no stream at all, and a stream that never completes its frame
    let silent = raw(&a, &b, |_| {}).await;
    let partial = raw(&a, &b, |frame| frame.extend(64u32.to_be_bytes())).await;
    let garbage = raw(&a, &b, |frame| {
        frame.extend(4u32.to_be_bytes());
        frame.extend([1, 2, 3, 4]);
    })
    .await;
    let unhosted = raw(&a, &b, |frame| frame.extend(challenge_frame(stranger))).await;
    for (what, code) in [
        ("oversized", oversized),
        ("silent", silent),
        ("partial", partial),
        ("garbage", garbage),
        ("unhosted", unhosted),
    ] {
        assert_eq!(code, UNROUTED_CODE, "{what}");
    }
    // a challenge for b that its issuer did not sign: routed to b, refused by b's handshake
    let forged = a
        .endpoint
        .connect(b.addr(), subduction_iroh::ALPN)
        .await
        .expect("QUIC connects");
    let (mut send, _recv) = forged.open_bi().await.expect("a stream opens");
    send.write_all(&challenge_frame(b.id()))
        .await
        .expect("the frame is sent");
    let ConnectionError::ApplicationClosed(closed) = forged.closed().await else {
        panic!("b closes the forged connection with an application code");
    };
    assert_eq!(closed.error_code, crate::HANDSHAKE_FAILED_CODE.into());
    assert!(b.accepted.lock().unwrap().is_empty(), "b made no session");
    assert_eq!(b.core.node.connections(a.id()).await.len(), 0);

    a.shutdown().await;
    b.shutdown().await;
}

/// The part store of a shared endpoint answers a request only for a pair whose session stands
/// over the endpoint it came from: not before the session, not as an identity the remote node
/// never handshook as, and not after the session ends.
#[tokio::test]
async fn a_part_store_request_is_answered_only_while_its_pair_has_a_session() {
    use big_automata::sync::rpc::BigSyncRpcClient as _;
    use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
    let (a, b) = (Site::open(1).await, Site::open(2).await);
    a.introduce(&b).await;
    b.introduce(&a).await;
    let ask = |as_: Identifier| {
        let client = big_automata_rpc::PeerRpcClient::over_wire(
            service_client_iroh_rs::IrohHttp::new(a.endpoint.clone(), b.addr(), 1 << 20)
                .stamped(crate::route::stamp(as_, b.id())),
        );
        async move {
            client
                .part_summaries(PartSummariesRequest {
                    namespace: big_hive::HIVE_DOCS.clone(),
                    parts: Default::default(),
                })
                .await
                .is_ok()
        }
    };
    let never = Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[78; 32]));

    assert!(!ask(a.id()).await, "no session yet");
    let connection = a.dial(&b).await.expect("the dial makes a session");
    assert!(ask(a.id()).await, "the pair's session stands");
    assert!(
        !ask(never).await,
        "an identity a's node never handshook as is refused while a's session stands"
    );
    a.iroh.close(&connection).await;
    connection.ended().await;
    until("the session's end reaches b's endpoint", async || {
        !ask(a.id()).await
    })
    .await;

    a.shutdown().await;
    b.shutdown().await;
}
