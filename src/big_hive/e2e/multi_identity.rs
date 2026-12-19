//! One hive serving the same graph from several perspectives: a host that serves as its own
//! identity and, beside it, as two serving-only identities (R1 and R2), each on an endpoint of
//! its own over the one store. Users U1 and U2 delegate to them, and a prober (a bare subduction
//! node standing for "a third peer with standing", whose own policy is open, so that a refusal
//! can only be the host's) fetches through each endpoint. Driven through the public surface of
//! the hive and its nodes.

use std::sync::Arc;

use automerge::ROOT;
use automerge::transaction::Transactable;
use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::Database;
use subduction_composed::Ignore;
use subduction_composed::Shared;
use subduction_composed::WireHandler;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::handler::sync::SyncHandler;
use subduction_core::handshake;
use subduction_core::handshake::Handshake;
use subduction_core::handshake::audience::Audience;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::policy::open::OpenPolicy;
use subduction_core::storage::memory::MemoryStorage;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::timeout::call::CallTimeout;
use subduction_core::timestamp::TimestampSeconds;
use subduction_core::transport::Transport;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::nonce::Nonce;
use subduction_crypto::signer::memory::MemorySigner;
use subduction_keyhive::KeyhiveMessage;

use super::nodes::Node;
use super::nodes::link;
use super::nodes::until;
use crate::BigHive;
use crate::Config;
use crate::DocLookup;
use big_automata::replay::wire::CloseSession;
use big_automata::replay::wire::PageSession;
use big_automata::replay::wire::SessionError;
use big_automata::replay::wire::SessionPage;
use big_automata::replay::wire::SessionUpdated;
use big_automata::replay::wire::UpdateSession;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::RpcError;
use big_automata::sync::rpc::bucket::BucketsError;
use big_automata::sync::rpc::bucket::GetChangedBucketsRequest;
use big_automata::sync::rpc::bucket::GetChangedBucketsResponse;
use big_automata::sync::rpc::bucket::LeafBucketsRequest;
use big_automata::sync::rpc::bucket::LeafBucketsResponse;
use big_automata::sync::rpc::summary::PartSummariesError;
use big_automata::sync::rpc::summary::PartSummariesRequest;
use big_automata::sync::rpc::summary::PartSummariesResponse;

use crate::PeerRpc;
use crate::ServingNode;
use crate::facade::NodeSpawn;
use crate::keyhive_driver::serving_card;
use crate::sync::Timer;

type ProbeConn = MessageTransport<ChannelTransport>;
type ProbeConfig = subduction_core::effects::config::Config<
    MemoryStorage,
    OpenPolicy,
    MemorySigner,
    Timer,
    NodeSpawn,
>;
type ProbeHandler = WireHandler<
    Shared<SyncHandler<Sendable, ProbeConfig, ProbeConn, CountLeadingZeroBytes>>,
    Ignore<KeyhiveMessage>,
    Ignore<subduction_ephemeral::message::EphemeralMessage>,
>;

/// The part store of a peer that has none (the prober is a bare subduction node): every call is
/// refused, which the content path takes as a peer it cannot pull parts from.
struct NoParts;

impl PeerRpc for NoParts {
    fn part_summaries(
        &self,
        _: PartSummariesRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }

    fn update_replay_session(
        &self,
        _: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }

    fn page_replay_session(
        &self,
        _: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }

    fn close_replay_session(
        &self,
        _: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }

    fn get_changed_buckets(
        &self,
        _: GetChangedBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }

    fn leaf_buckets(
        &self,
        _: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>> {
        async { Err(RpcError::Unauthorized) }.boxed()
    }
}

/// The handshake over a channel transport.
struct Wire(ChannelTransport);

#[derive(Debug, thiserror::Error)]
#[error("the transport failed")]
struct WireError;

impl Handshake<Sendable> for Wire {
    type Error = WireError;

    fn send(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), WireError>> {
        async move { self.0.send_bytes(&bytes).await.map_err(|_| WireError) }.boxed()
    }

    fn recv(&mut self) -> BoxFuture<'_, Result<Vec<u8>, WireError>> {
        async move { self.0.recv_bytes().await.map_err(|_| WireError) }.boxed()
    }
}

/// A peer with a key and nothing else: no hive, no keyhive, an open policy. What the host's
/// endpoints answer it is the host's policy alone.
struct Prober {
    signer: MemorySigner,
    node: Arc<
        Subduction<'static, Sendable, ProbeConfig, ProbeConn, ProbeHandler, CountLeadingZeroBytes>,
    >,
}

impl Prober {
    fn new(seed: [u8; 32]) -> Self {
        let signer = MemorySigner::from_bytes(&seed);
        let (node, listener, manager, ()) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
            .spawner(NodeSpawn)
            .timer(Timer)
            .build_composed::<Sendable, ProbeConn, ProbeHandler, _>(|sync| {
                (
                    Arc::new(WireHandler::new(Shared(sync), Ignore::new(), Ignore::new())),
                    (),
                )
            });
        tokio::spawn(async move { listener.await.expect("the prober's listener runs") });
        tokio::spawn(async move { manager.await.expect("the prober's manager runs") });
        Self { signer, node }
    }

    fn identity(&self) -> Identifier {
        Identifier::from_bytes(*PeerId::from(self.signer.verifying_key()).as_bytes())
            .expect("a key is an identifier")
    }

    /// Dial the endpoint of `relay`, which accepts.
    async fn dial(&self, relay: &ServingNode<Database>) {
        let (ours, theirs) = ChannelTransport::pair();
        let (dialed, accepted) = tokio::join!(
            handshake::initiate::<Sendable, _, _, _, _>(
                Wire(ours),
                |wire, _| (MessageTransport::new(wire.0), ()),
                &self.signer,
                Audience::known(PeerId::new(relay.identity().to_bytes())),
                TimestampSeconds::new(
                    web_time::SystemTime::now()
                        .duration_since(web_time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                ),
                Nonce::random(),
            ),
            relay.accept(theirs, NoParts),
        );
        let (authenticated, ()) = dialed.expect("the prober dials the endpoint");
        assert_eq!(
            accepted.expect("the endpoint accepts"),
            self.identity(),
            "the endpoint knows who dialed"
        );
        self.node
            .add_connection(authenticated)
            .await
            .expect("the prober takes the connection");
    }

    /// Ask `relay` for the sedimentree `tree`: how many commits and fragments it sent, or `None`
    /// if it refused (it answered unauthorized).
    async fn fetch(&self, relay: &ServingNode<Database>, tree: SedimentreeId) -> Option<usize> {
        let session = Session::new(
            PeerId::new(relay.identity().to_bytes()),
            PeerId::from(self.signer.verifying_key()),
        );
        let (served, stats, _) = self
            .node
            .sync_with_peer(&session, tree, false, CallTimeout::Default)
            .await
            .expect("the prober's storage does not fail");
        served.then_some(stats.commits_received + stats.fragments_received)
    }
}

const R1: [u8; 32] = [0x11; 32];
const R2: [u8; 32] = [0x22; 32];

/// U1 owns D1, U2 owns D2; the host holds both as a relay (it never decrypts them) and serves
/// them through R1 and R2 as they were delegated.
struct Scene {
    host: Node,
    r1: ServingNode<Database>,
    r2: ServingNode<Database>,
    u1: Node,
    u2: Node,
    /// Connected to R1 and nowhere else: a hive's peer is on one endpoint of it.
    prober: Prober,
    /// Connected to R2, with the same standing as `prober` has.
    prober2: Prober,
    d1: DocumentId,
    d2: DocumentId,
}

async fn write(owner: &Node, doc: DocumentId, key: &'static str) {
    let handle = owner
        .get_doc(&doc)
        .await
        .unwrap()
        .into_ready(doc)
        .expect("the owner holds it");
    handle
        .with_document(move |tx| {
            tx.put(ROOT, key, "value")?;
            Ok(())
        })
        .await
        .expect("the owner writes");
}

impl Scene {
    /// U1 delegates `Relay` over D1 to the host's own identity, to R1 and to the prober; U2
    /// delegates `Relay` over D2 to the host's own identity, to R1, to R2 and to the prober.
    /// The host learns it all from the users that are linked to it, and holds both documents.
    async fn open() -> Self {
        let host = Node::open(1).await;
        let r1 = host.serve_as(R1).await;
        let r2 = host.serve_as(R2).await;
        let (u1, u2) = (Node::open(2).await, Node::open(3).await);
        let prober = Prober::new([0x33; 32]);
        let prober2 = Prober::new([0x34; 32]);
        let prober_cards = [
            serving_card(&[0x33; 32]).await,
            serving_card(&[0x34; 32]).await,
        ];

        for user in [&u1, &u2] {
            for card in [r1.contact_card(), r2.contact_card()]
                .into_iter()
                .chain(&prober_cards)
            {
                user.receive_keyhive_contact_card(card)
                    .await
                    .expect("a user takes a card");
            }
            link(user, &host).await;
        }
        let relayed = |card: &ContactCard| card.id().into();
        let (d1, d2) = (
            u1.create_doc().await.unwrap(),
            u2.create_doc().await.unwrap(),
        );
        write(&u1, d1, "one").await;
        write(&u2, d2, "two").await;
        for who in [
            host.local_peer_id(),
            relayed(r1.contact_card()),
            prober.identity(),
            prober2.identity(),
        ] {
            u1.grant_doc_access(d1, who, Power::Relay).await.unwrap();
        }
        for who in [
            host.local_peer_id(),
            relayed(r1.contact_card()),
            relayed(r2.contact_card()),
            prober.identity(),
            prober2.identity(),
        ] {
            u2.grant_doc_access(d2, who, Power::Relay).await.unwrap();
        }

        // the host learns the standing, and pulls what it relays
        for (doc, who) in [(d1, r1.identity()), (d2, r2.identity())] {
            until("the host learns the delegation", async || {
                host.agent_access_on(who, doc.into()).await == Some(Power::Relay)
            })
            .await;
        }
        for doc in [d1, d2] {
            until("the host holds the document's tree", async || {
                match host.doc_head_state(&doc).await {
                    Some(state) => state.loose_commits + state.fragments > 0,
                    None => false,
                }
            })
            .await;
        }
        prober.dial(&r1).await;
        prober2.dial(&r2).await;
        Self {
            host,
            r1,
            r2,
            u1,
            u2,
            prober,
            prober2,
            d1,
            d2,
        }
    }

    fn tree(&self, doc: DocumentId) -> SedimentreeId {
        self.host.tree_of(doc)
    }

    async fn close(self) {
        // the probers' connections end with the endpoints
        self.r1.shutdown().await;
        self.r2.shutdown().await;
        self.host.shutdown().await;
        self.u1.shutdown().await;
        self.u2.shutdown().await;
    }
}

#[tokio::test]
async fn a_relay_serves_what_it_was_delegated_and_no_more() {
    let scene = Scene::open().await;
    let (d1, d2) = (scene.tree(scene.d1), scene.tree(scene.d2));

    // D1 was delegated to R1 only: a peer with standing gets it through R1 and is refused
    // through R2, which the same store holds it for
    let through_r1 = scene.prober.fetch(&scene.r1, d1).await;
    assert!(
        through_r1.is_some_and(|sent| sent > 0),
        "R1 serves D1: {through_r1:?}"
    );
    assert_eq!(
        scene.prober2.fetch(&scene.r2, d1).await,
        None,
        "R2 holds no standing over D1, so it serves none of it, to a peer that has standing"
    );
    // D2 was delegated to both
    // (each prober holds nothing of D2 yet, or it would find nothing to send)
    for (prober, relay) in [(&scene.prober, &scene.r1), (&scene.prober2, &scene.r2)] {
        let served = prober.fetch(relay, d2).await;
        assert!(
            served.is_some_and(|sent| sent > 0),
            "D2 is served: {served:?}"
        );
    }
    scene.close().await;
}

#[tokio::test]
async fn a_revocation_stops_a_relay_serving() {
    let scene = Scene::open().await;
    let d1 = scene.tree(scene.d1);
    assert!(scene.prober.fetch(&scene.r1, d1).await.is_some());

    scene
        .u1
        .revoke_doc_access(scene.d1, scene.r1.identity())
        .await
        .expect("U1 revokes R1");
    until("the host learns the revocation", async || {
        scene
            .host
            .agent_access_on(scene.r1.identity(), scene.d1.into())
            .await
            .is_none()
    })
    .await;
    assert_eq!(
        scene.prober.fetch(&scene.r1, d1).await,
        None,
        "R1 no longer serves D1"
    );
    // what U2 delegated is untouched
    assert!(
        scene
            .prober
            .fetch(&scene.r1, scene.tree(scene.d2))
            .await
            .is_some()
    );
    scene.close().await;
}

#[tokio::test]
async fn one_copy_of_each_tree_serves_every_identity() {
    let scene = Scene::open().await;
    let db = scene.host.db();
    let rows = async |sql: &str| -> i64 {
        db.query(sql, ())
            .await
            .expect("the host's database answers")
            .rows[0]
            .get::<i64>("n")
            .expect("a count")
    };
    let trees = rows("SELECT COUNT(*) AS n FROM sedimentree_trees WHERE live = 1").await;
    let commits = rows("SELECT COUNT(*) AS n FROM sedimentree_commits").await;
    assert_eq!(trees, 2, "D1 and D2 are one tree each, whoever serves them");

    // serving D2 through both identities, repeatedly, adds nothing to the store
    for _ in 0..2 {
        for (prober, relay) in [(&scene.prober, &scene.r1), (&scene.prober2, &scene.r2)] {
            prober.fetch(relay, scene.tree(scene.d2)).await;
        }
    }
    assert_eq!(
        rows("SELECT COUNT(*) AS n FROM sedimentree_commits").await,
        commits
    );
    assert_eq!(
        rows("SELECT COUNT(*) AS n FROM sedimentree_trees WHERE live = 1").await,
        2
    );

    // an update the host pulls is visible to every identity at once: R2 serves the new write
    write(&scene.u2, scene.d2, "three").await;
    until("the host pulls the write", async || {
        rows("SELECT COUNT(*) AS n FROM sedimentree_commits").await > commits
    })
    .await;
    let via_r2 = scene.prober2.fetch(&scene.r2, scene.tree(scene.d2)).await;
    assert!(
        via_r2.is_some_and(|sent| sent > 0),
        "R2 sends the write the host pulled, which only the shared store carried to it: {via_r2:?}"
    );
    assert!(
        scene
            .prober
            .fetch(&scene.r1, scene.tree(scene.d2))
            .await
            .is_some()
    );
    scene.close().await;
}

#[tokio::test]
async fn a_hive_opened_without_serving_reads_writes_and_restarts_with_no_network() {
    let embedder = super::hub_keyhive::TestEmbedder::new().await;
    let hive = BigHive::open(&embedder, Config::new([5; 32])).await;
    let doc = hive.create_doc().await.expect("founds a document");
    {
        let handle = hive
            .get_doc(&doc)
            .await
            .unwrap()
            .into_ready(doc)
            .expect("holds it");
        handle
            .with_document(|tx| {
                tx.put(ROOT, "k", "v")?;
                Ok(())
            })
            .await
            .expect("writes with no node");
    }
    hive.shutdown().await;

    let hive = BigHive::open(&embedder, Config::new([5; 32])).await;
    let DocLookup::Ready(handle) = hive.get_doc(&doc).await.unwrap() else {
        panic!("the document survived the restart");
    };
    let read = handle
        .with_document_read(|doc| {
            use automerge::ReadDoc;
            doc.get(ROOT, "k")
                .unwrap()
                .map(|(value, _)| value.into_string().unwrap())
        })
        .await
        .expect("reads with no node");
    assert_eq!(read.as_deref(), Some("v"));
    drop(handle);
    hive.shutdown().await;
}
