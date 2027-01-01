//! One hive serving the same graph from several perspectives: a host with three individuals (its
//! own, and two relays R1 and R2), each served on an endpoint of its own over the one store. A
//! relay is an individual like any other, with keyhive secrets of its own, that users delegate
//! `Relay` to. Users U1 and U2 delegate to them, and a prober (a bare subduction node standing
//! for "a third peer with standing", whose own policy is open, so that a refusal can only be the
//! host's) fetches through each endpoint. Driven through the public surface of the hive and its
//! nodes.

use std::sync::Arc;

use automerge::ROOT;
use automerge::transaction::Transactable;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::RpcError;
use big_automata_rpc_core::replay::CloseSession;
use big_automata_rpc_core::replay::PageSession;
use big_automata_rpc_core::replay::SessionError;
use big_automata_rpc_core::replay::SessionPage;
use big_automata_rpc_core::replay::SessionUpdated;
use big_automata_rpc_core::replay::UpdateSession;
use big_automata_rpc_core::sync_rpc::bucket::BucketsError;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::GetChangedBucketsResponse;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsRequest;
use big_automata_rpc_core::sync_rpc::bucket::LeafBucketsResponse;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesError;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesRequest;
use big_automata_rpc_core::sync_rpc::summary::PartSummariesResponse;
use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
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

use super::hub_keyhive::Db;
use super::nodes::Acting;
use super::nodes::Node;
use super::nodes::link;
use super::nodes::until;
use crate::PeerRpc;
use crate::ServingNode;
use crate::facade::NodeSpawn;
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
            .spawner(NodeSpawn::default())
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
    async fn dial(&self, relay: &ServingNode<Db>) {
        let (ours, theirs) = ChannelTransport::pair();
        let (dialed, accepted) = tokio::join!(
            handshake::initiate::<Sendable, _, _, _, _>(
                Wire(ours),
                |wire, _| (MessageTransport::new(wire.0), ()),
                &self.signer,
                Audience::known(PeerId::new(Identifier::from(relay.individual()).to_bytes())),
                TimestampSeconds::new(
                    web_time::SystemTime::now()
                        .duration_since(web_time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                ),
                Nonce::random(),
            ),
            relay.accept(relay.admit().unwrap(), theirs, NoParts),
        );
        let (authenticated, ()) = dialed.expect("the prober dials the endpoint");
        assert_eq!(
            accepted.expect("the endpoint accepts").peer,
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
    async fn fetch(&self, relay: &ServingNode<Db>, tree: SedimentreeId) -> Option<usize> {
        let session = Session::new(
            PeerId::new(Identifier::from(relay.individual()).to_bytes()),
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

const R1: u8 = 0x11;
const R2: u8 = 0x22;

/// The contact card of a bare key (the prober's): a signed prekey operation nobody holds the
/// secret of, which is what makes a key a known agent to the keyhive that takes it so that it can
/// be delegated to. Only `Relay` is delegated to it, which keyhive does not make a CGKA member.
async fn bare_card(seed: &[u8; 32]) -> ContactCard {
    let signer =
        keyhive_crypto::signer::memory::MemorySigner(ed25519_dalek::SigningKey::from_bytes(seed));
    let share_key =
        keyhive_crypto::share_key::ShareSecretKey::generate(&mut rand08::rngs::OsRng).share_key();
    let op = keyhive_crypto::verified::Verified::sign::<Sendable, _>(
        &keyhive_core::principal::individual::op::add_key::AddKeyOp { share_key },
        &signer,
    )
    .await
    .expect("a memory signer signs");
    ContactCard::from(keyhive_core::principal::individual::op::KeyOp::Add(op))
}

/// U1 owns D1, U2 owns D2; the host holds both as a relay (it never decrypts them) and serves
/// them through R1 and R2 as they were delegated.
struct Scene {
    host: Node,
    r1: ServingNode<Db>,
    r2: ServingNode<Db>,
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
    let handle = owner.get_doc(&doc).await.unwrap();
    handle
        .edit(crate::DocEdit::plain(move |tx| {
            tx.put(ROOT, key, "value")?;
            Ok(())
        }))
        .await
        .expect("the owner writes");
}

impl Scene {
    /// U1 delegates `Relay` over D1 to the host's own identity, to R1 and to the prober; U2
    /// delegates `Relay` over D2 to the host's own identity, to R1, to R2 and to the prober.
    /// The host learns it all from the users that are linked to it, and holds both documents.
    async fn open() -> Self {
        let host = Node::open(1).await;
        let relays = [R1, R2].map(|seed| host.embedder().individual(seed));
        for relay in relays {
            host.register_individual(relay)
                .await
                .expect("the embedder holds the relay's seed");
        }
        let r1 = host.serve(relays[0]).await.expect("R1 serves");
        let r2 = host.serve(relays[1]).await.expect("R2 serves");
        let (u1, u2) = (Node::open(2).await, Node::open(3).await);
        let prober = Prober::new([0x33; 32]);
        let prober2 = Prober::new([0x34; 32]);
        let prober_cards = [bare_card(&[0x33; 32]).await, bare_card(&[0x34; 32]).await];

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
        for (doc, who) in [(d1, r1.individual()), (d2, r2.individual())] {
            until("the host learns the delegation", async || {
                host.agent_access_on(who.into(), doc.into()).await == Some(Power::Relay)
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
    // (each prober holds nothing of D2 yet, or it would find nothing to send). The relay's
    // answer follows its own policy and the prober's session, so a loaded machine asks again
    // until the delegation is served rather than reading one early `None` as a refusal.
    for (prober, relay) in [(&scene.prober, &scene.r1), (&scene.prober2, &scene.r2)] {
        let mut served = 0;
        until("the delegated document is served", async || {
            served = prober.fetch(relay, d2).await.unwrap_or(0);
            served > 0
        })
        .await;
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
        .revoke_doc_access(scene.d1, scene.r1.individual().into())
        .await
        .expect("U1 revokes R1");
    until("the host learns the revocation", async || {
        scene
            .host
            .agent_access_on(scene.r1.individual().into(), scene.d1.into())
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
    let trees = crate::sqlite::queries::live_tree_count(&db)
        .await
        .expect("the host's database answers");
    let commits = crate::sqlite::queries::commit_count(&db)
        .await
        .expect("the host's database answers");
    assert_eq!(trees, 2, "D1 and D2 are one tree each, whoever serves them");

    // serving D2 through both identities, repeatedly, adds nothing to the store
    for _ in 0..2 {
        for (prober, relay) in [(&scene.prober, &scene.r1), (&scene.prober2, &scene.r2)] {
            prober.fetch(relay, scene.tree(scene.d2)).await;
        }
    }
    assert_eq!(
        crate::sqlite::queries::commit_count(&db).await.unwrap(),
        commits
    );
    assert_eq!(
        crate::sqlite::queries::live_tree_count(&db).await.unwrap(),
        2
    );

    // an update the host pulls is visible to every identity at once: R2 serves the new write
    write(&scene.u2, scene.d2, "three").await;
    until("the host pulls the write", async || {
        crate::sqlite::queries::commit_count(&db).await.unwrap() > commits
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
    let hive = Acting::open(&embedder, 5).await;
    let doc = hive.create_doc().await.expect("founds a document");
    {
        let handle = hive.get_doc(&doc).await.unwrap();
        handle
            .edit(crate::DocEdit::plain(|tx| {
                tx.put(ROOT, "k", "v")?;
                Ok(())
            }))
            .await
            .expect("writes with no node");
    }
    hive.shutdown().await;

    let hive = Acting::open(&embedder, 5).await;
    assert_eq!(
        hive.individuals(),
        [hive.me],
        "the individual is loaded, not made again"
    );
    let handle = hive.get_doc(&doc).await.unwrap();
    let read = handle
        .read(|doc| {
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

/// A hive that holds the individuals of `seeds`, each registered, over one database.
pub(super) async fn hive_of(
    seeds: &[u8],
) -> (std::sync::Arc<crate::BigHive<Db>>, Vec<IndividualId>) {
    let (_, hive, who) = hive_on(seeds).await;
    (hive, who)
}

/// [`hive_of`], and the embedder it runs on, which holds the database the hive stores in.
pub(super) async fn hive_on(
    seeds: &[u8],
) -> (
    std::sync::Arc<super::hub_keyhive::TestEmbedder>,
    std::sync::Arc<crate::BigHive<Db>>,
    Vec<IndividualId>,
) {
    let embedder = super::hub_keyhive::TestEmbedder::new().await;
    let hive = crate::BigHive::open(std::sync::Arc::clone(&embedder), Node::config()).await;
    let mut who = Vec::new();
    for seed in seeds {
        let individual = embedder.individual(*seed);
        hive.register_individual(individual)
            .await
            .expect("the embedder holds the seed");
        who.push(individual);
    }
    (embedder, hive, who)
}

/// `by` takes `of`'s card, as a peer would be handed it out of band.
pub(super) async fn introduce(hive: &crate::BigHive<Db>, by: IndividualId, of: IndividualId) {
    hive.receive_keyhive_contact_card(by, &hive.local_keyhive_contact_card(of).await)
        .await
        .expect("an individual takes another's card");
}

/// What the hive reads at `key` of `doc`: a read names no individual, and is authorized when some
/// individual of the hive stands over the document.
pub(super) async fn read(
    hive: &std::sync::Arc<crate::BigHive<Db>>,
    doc: DocumentId,
    key: &'static str,
) -> Option<String> {
    let handle = hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .expect("the hive runs");
    handle
        .read(move |doc| {
            use automerge::ReadDoc;
            doc.get(ROOT, key)
                .unwrap()
                .map(|(value, _)| value.into_string().unwrap())
        })
        .await
        .expect("reads")
}

/// Its keys outlive the unregistration, so registering it again makes none, and still has to list it.
#[tokio::test]
async fn an_individual_registered_again_after_it_was_forgotten_is_listed_in_the_database() {
    let embedder = super::hub_keyhive::TestEmbedder::new().await;
    let hive = Acting::open(&embedder, 5).await;
    let me = hive.me;
    let listed = async || {
        keyhive_sqlite::SqliteKeyhiveStore::<crate::keyhive_driver::Ref, _>::registered_individuals(
            &embedder.database(),
        )
        .await
        .unwrap()
    };
    assert_eq!(listed().await, [me]);
    hive.unregister_individual(me).await;
    assert_eq!(listed().await, []);
    hive.register_individual(me).await.unwrap();
    assert_eq!(listed().await, [me]);
    hive.shutdown().await;
}

/// The hive holds the prekeys of anybody whose card it took, and they are no keys of its own: an
/// individual it knew only by its card still gets some when it is registered.
#[tokio::test]
async fn an_individual_known_by_its_card_is_registered_with_keys_of_its_own() {
    let elsewhere = Acting::open(&super::hub_keyhive::TestEmbedder::new().await, 6).await;
    let embedder = super::hub_keyhive::TestEmbedder::new().await;
    let hive = Acting::open(&embedder, 5).await;
    let card = elsewhere.local_keyhive_contact_card().await;
    hive.receive_keyhive_contact_card(&card).await.unwrap();

    let who = embedder.individual(6);
    assert_eq!(who, elsewhere.me);
    hive.register_individual(who).await.unwrap();
    let db = embedder.database();
    let store = keyhive_sqlite::SqliteKeyhiveStore::<crate::keyhive_driver::Ref, _>::new(
        db.clone(),
        who,
        crate::Embedder::keks(&*embedder, who).await.unwrap(),
    );
    let tx = db.begin_read().await.unwrap();
    assert!(
        !store
            .session(&tx)
            .load_key_pairs()
            .await
            .unwrap()
            .is_empty()
    );
    <sqlite_rs::Database as sqlite_rs::SqliteDb>::end_read(tx)
        .await
        .unwrap();
    hive.shutdown().await;
    elsewhere.shutdown().await;
}

#[tokio::test]
async fn the_hive_lists_its_individuals_and_which_of_them_hold_standing_over_documents() {
    let (hive, who) = hive_of(&[1, 2, 3]).await;
    let [a, b, c] = [who[0], who[1], who[2]];
    assert_eq!(
        hive.individuals().len(),
        3,
        "every registered individual is listed"
    );
    // registering again changes nothing
    hive.register_individual(a).await.unwrap();
    assert_eq!(hive.individuals().len(), 3);

    introduce(&hive, a, b).await;
    let (d1, d2) = (
        hive.create_doc(a, crate::NewDoc::default()).await.unwrap(),
        hive.create_doc(a, crate::NewDoc::default()).await.unwrap(),
    );
    hive.grant_doc_access(a, d1, b.into(), Power::Read)
        .await
        .unwrap();

    // one snapshot answers every document: A holds both, B one, C none
    let with = hive.individuals_with_access(&[d1, d2], Power::Read).await;
    let held = |of: usize| -> Vec<IndividualId> {
        let mut who: Vec<_> = with[of].iter().map(|(who, _)| *who).collect();
        who.sort();
        who
    };
    let mut expected = vec![a, b];
    expected.sort();
    assert_eq!(held(0), expected);
    assert_eq!(held(1), vec![a]);
    assert!(
        !with.iter().flatten().any(|(who, _)| *who == c),
        "an individual with no standing is not listed"
    );
    // the floor filters
    let editors = hive.individuals_with_access(&[d1], Power::Edit).await;
    assert_eq!(
        editors[0].iter().map(|(who, _)| *who).collect::<Vec<_>>(),
        vec![a]
    );
    hive.shutdown().await;
}

/// Two individuals of one hive write one document: there is one machine of it, a read names no
/// individual and sees what either wrote at once (no wait: the descriptor of a drawer is read
/// right after its steward rewrote it), and each change names the actor of its writer.
#[tokio::test]
async fn a_write_by_one_individual_is_read_at_once_by_every_other_individual() {
    let (hive, who) = hive_of(&[1, 2]).await;
    let [a, b] = [who[0], who[1]];
    introduce(&hive, a, b).await;
    let doc = hive.create_doc(a, crate::NewDoc::default()).await.unwrap();
    hive.grant_doc_access(a, doc, b.into(), Power::Edit)
        .await
        .unwrap();

    // A writes, and the document reads it the moment the write is answered
    let handle = hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    handle
        .edit(a, crate::DocEdit::plain(|tx| tx.put(ROOT, "from_a", "1")))
        .await
        .unwrap();
    assert_eq!(read(&hive, doc, "from_a").await.as_deref(), Some("1"));

    // B writes through the same handle, and the read sees it, and A's write, at once
    handle
        .edit(b, crate::DocEdit::plain(|tx| tx.put(ROOT, "from_b", "2")))
        .await
        .unwrap();
    assert_eq!(read(&hive, doc, "from_b").await.as_deref(), Some("2"));
    assert_eq!(read(&hive, doc, "from_a").await.as_deref(), Some("1"));

    // the two individuals are two writers of one document: one actor each
    let actors = handle
        .read(|doc| {
            doc.get_changes(&[])
                .iter()
                .map(|change| change.actor_id().clone())
                .collect::<std::collections::BTreeSet<_>>()
        })
        .await
        .unwrap();
    assert_eq!(actors.len(), 2, "one actor per writer: {actors:?}");
    drop(handle);
    hive.shutdown().await;
}

/// A write names its writer and is judged for that writer alone: one below `Edit` is refused
/// ([`PlanError::Denied`](crate::coordinator::PlanError::Denied)) with no fall-through to a sibling
/// that may edit, and reading stays authorized by the standing of the document's own writers.
#[tokio::test]
async fn a_write_by_an_individual_without_standing_is_denied_while_the_document_reads() {
    let (hive, who) = hive_of(&[1, 2, 3]).await;
    let [a, reader, c] = [who[0], who[1], who[2]];
    introduce(&hive, a, reader).await;
    let doc = hive.create_doc(a, crate::NewDoc::default()).await.unwrap();
    hive.grant_doc_access(a, doc, reader.into(), Power::Read)
        .await
        .unwrap();
    let handle = hive
        .get_doc(&doc, crate::OpenOptions::default())
        .await
        .unwrap();
    handle
        .edit(a, crate::DocEdit::plain(|tx| tx.put(ROOT, "secret", "x")))
        .await
        .unwrap();

    // C holds the hive's copy of the tree and the Keyline, and has no standing; the reader may not
    // edit: neither write is judged as A, who may
    for (by, why) in [
        (c, "C has no standing"),
        (reader, "the reader may only read"),
    ] {
        let refused = handle
            .edit(
                by,
                crate::DocEdit::plain(|tx| tx.put(ROOT, "intrusion", "y")),
            )
            .await;
        assert!(
            matches!(refused, Err(crate::coordinator::PlanError::Denied { .. })),
            "{why}: {refused:?}"
        );
    }
    // the document reads (A stands), and nothing of the refused writes reached it
    assert_eq!(read(&hive, doc, "secret").await.as_deref(), Some("x"));
    assert_eq!(read(&hive, doc, "intrusion").await, None);
    drop(handle);
    hive.shutdown().await;
}

/// What one individual of a hive learns from its peer, a sibling of it passes on to the peers it
/// is connected to: P1 and P2 are individuals of one hive, A is connected to P1 and Q to P2 (and
/// A and Q to nobody else). A founds a document, grants P1, P2 and Q, and writes. Q learns of the
/// grant, and reads, though the keyhive events reached the hive through P1's connection and Q's
/// round with P2 ran before they did. Pinned from sim churn seeds 1, 2 and 9 of the
/// multi-individual generator, where a reader stays unable to read for a minute of virtual time
/// with the events its peer holds for it never sent.
#[tokio::test]
async fn events_a_hive_learned_through_one_individual_reach_the_peer_of_its_sibling() {
    a_peer_of_a_sibling_reads(false).await;
}

/// The same with Q connected to P2 after the events reached the hive, so that Q's round with P2
/// carries them: the control of the test above.
#[tokio::test]
async fn events_a_hive_learned_before_a_peer_of_its_sibling_connected_reach_it() {
    a_peer_of_a_sibling_reads(true).await;
}

async fn a_peer_of_a_sibling_reads(link_late: bool) {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp, hq) = (host(&[1]).await, host(&[2, 3]).await, host(&[4]).await);
    let (a, p1, p2, q) = (ha.seat(0), hp.seat(0), hp.seat(1), hq.seat(0));
    link(&a, &p1).await;
    if !link_late {
        link(&p2, &q).await;
    }
    // the grants name P2 and Q, which A has the cards of
    introduce(&a, &p2).await;
    introduce(&a, &q).await;
    let doc = a.create_doc().await.expect("A founds a document");
    for who in [&p1, &p2, &q] {
        a.grant_doc_access(doc, who.local_peer_id(), Power::Read)
            .await
            .expect("A grants");
    }
    write_as(&a, doc, "k").await;
    if link_late {
        until("P2 reads what A wrote", async || reads(&p2, doc).await).await;
        link(&p2, &q).await;
    }
    until("Q reads what A wrote", async || reads(&q, doc).await).await;
    for host in [ha, hp, hq] {
        host.shutdown().await;
    }
}

/// Whether the individual reads the document's key `k` now.
async fn reads(who: &Acting, doc: DocumentId) -> bool {
    let handle = who.get_doc(&doc).await.unwrap();
    handle
        .try_read(|doc| {
            use automerge::ReadDoc;
            doc.get(ROOT, "k").unwrap().is_some()
        })
        .await
        .unwrap_or(false)
}

async fn write_as(who: &Acting, doc: DocumentId, key: &'static str) {
    let handle = who.get_doc(&doc).await.unwrap();
    handle
        .edit(crate::DocEdit::plain(move |tx| tx.put(ROOT, key, "value")))
        .await
        .expect("writes");
}

/// F1 of the multi-individual audit (lane 142): the replay of a part is two-sided like a tree's.
/// A is connected to P1 and B to P2, two individuals of one hive; B founds D and grants A and P2
/// only. The hive holds D (P2 pulled it) and A has standing over it, so the hive-wide part of A
/// lists D, but P1 has no standing over D: its endpoint must not show A a document it would then
/// refuse to serve (which would also leave A retrying the fetch forever), and showing it is what
/// links P1 to P2 for A.
#[tokio::test]
async fn an_endpoint_lists_a_peer_only_what_it_can_serve_it() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp, hb) = (host(&[1]).await, host(&[2, 3]).await, host(&[4]).await);
    let (a, p1, p2, b) = (ha.seat(0), hp.seat(0), hp.seat(1), hb.seat(0));
    link(&a, &p1).await;
    link(&b, &p2).await;
    introduce(&b, &a).await;
    let doc = b.create_doc().await.expect("B founds a document");
    for who in [&a, &p2] {
        b.grant_doc_access(doc, who.local_peer_id(), Power::Read)
            .await
            .expect("B grants");
    }
    write_as(&b, doc, "k").await;
    until("P2 reads what B wrote", async || reads(&p2, doc).await).await;
    let a_id = a.local_peer_id();
    // the control: the hive lists D to A on the endpoint that has standing over it
    until("P2's endpoint lists D to A", async || {
        p2.listed_to(a_id).await == [doc]
    })
    .await;
    assert_eq!(
        p1.listed_to(a_id).await,
        Vec::<DocumentId>::new(),
        "P1 holds no standing over D, so it does not list D to A"
    );
    for host in [ha, hp, hb] {
        host.shutdown().await;
    }
}

/// **Absent interest** (audit 142, F3): interest in a document the hive does not hold yet becomes
/// `Ready` for every individual with standing once the hive holds it, whichever individual's
/// connection brought it. A is connected to P1 only; P2 takes interest in D while the hive holds
/// nothing, so the interest is named by the keyhive id, which looked only for a view of P2's own,
/// and the only view the arrival makes is P1's.
///
/// Why the models missed it: every model assumed one individual per hive, where "the hive holds
/// the document" and "the individual holds it" are one fact, so an arrival satisfied every
/// interest in it. The stress takes interest only through `get_doc` on a document the individual
/// already has a view of (never an absent one), and `get_doc` registers a view on demand, which
/// the interest handle did not.
#[tokio::test]
async fn an_interest_in_an_absent_document_is_met_by_its_arrival_through_a_sibling() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp) = (host(&[1]).await, host(&[2, 3]).await);
    let (a, p1, p2) = (ha.seat(0), hp.seat(0), hp.seat(1));
    introduce(&a, &p1).await;
    introduce(&a, &p2).await;
    let doc = a.create_doc().await.expect("A founds a document");
    for who in [&p1, &p2] {
        a.grant_doc_access(doc, who.local_peer_id(), Power::Read)
            .await
            .expect("A grants");
    }
    write_as(&a, doc, "k").await;

    let mut interest = hp
        .hive()
        .interest(p2.me, crate::Subject::Document(doc))
        .await
        .expect("the hive runs");
    assert_eq!(
        interest.availability().await,
        crate::hub::Availability::Missing,
        "the hive holds nothing of the document yet"
    );
    link(&a, &p1).await;
    until("P1 reads what A wrote", async || reads(&p1, doc).await).await;
    tokio::time::timeout(std::time::Duration::from_secs(30), interest.ready())
        .await
        .expect("P2's interest is met by what arrived through P1")
        .expect("the hive runs");
    drop(interest);
    for host in [ha, hp] {
        host.shutdown().await;
    }
}

/// A document is readable while some **registered** individual stands over it, and registering one
/// that Keyline already lists as a member makes it readable with no epoch move and no feed row.
/// X pulls a document and is then revoked, so the hive holds a document no registered individual
/// stands over ([`ReadError::Unreadable`](crate::ReadError::Unreadable)); Y, which A granted
/// before the revocation and which the embedder has not yet registered with the hive, is then
/// registered, with the prekeys A granted it by, and the document is readable. Fails closed until
/// then: the readers are a function of the registry, which is why registering re-reads the
/// documents the key stands over.
#[tokio::test]
async fn an_individual_registered_after_its_grant_makes_the_document_readable() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp, hy) = (host(&[1]).await, host(&[2]).await, host(&[3]).await);
    let (a, x) = (ha.seat(0), hp.seat(0));
    // Y is the embedder's (a host of its own made its keys and gives A its card), and not yet this
    // hive's
    let y = hp.embedder().individual(3);
    let keys = hy.hive().export_prekey_bundle(y).await.unwrap();
    introduce(&a, &x).await;
    introduce(&a, &hy.seat(0)).await;
    let doc = a.create_doc().await.expect("A founds a document");
    for who in [x.local_peer_id(), y.into()] {
        a.grant_doc_access(doc, who, Power::Read)
            .await
            .expect("A grants");
    }
    write_as(&a, doc, "k").await;
    link(&a, &x).await;
    until("X reads what A wrote", async || reads(&x, doc).await).await;

    // X is revoked: nothing registered stands over the document, which is unreadable (Y, whom
    // the Keyline lists, is not the hive's yet)
    a.revoke_doc_access(doc, x.local_peer_id())
        .await
        .expect("A revokes X");
    until(
        "the hive learns that no individual of it stands",
        async || {
            matches!(
                x.get_doc(&doc)
                    .await
                    .unwrap()
                    .try_read(|doc| doc.get_heads())
                    .await,
                Err(crate::ReadError::Unreadable)
            )
        },
    )
    .await;

    // registering Y makes it readable
    hp.hive()
        .register_imported_individual(&keys, false)
        .await
        .expect("the embedder holds Y's seed");
    until("the document reads once Y is registered", async || {
        x.get_doc(&doc)
            .await
            .unwrap()
            .try_read(|doc| doc.get_heads())
            .await
            .is_ok()
    })
    .await;
    for host in [ha, hp, hy] {
        host.shutdown().await;
    }
}

/// A read is refused only when **no** local individual stands (fail-closed revocation): with two
/// individuals standing, revoking one leaves the document readable through the other; revoking
/// the second makes it [`ReadError::Unreadable`](crate::ReadError::Unreadable), and a write by a
/// revoked individual is denied throughout.
#[tokio::test]
async fn a_read_is_refused_only_when_no_local_individual_stands() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp) = (host(&[1]).await, host(&[2, 3]).await);
    let (a, x1, x2) = (ha.seat(0), hp.seat(0), hp.seat(1));
    introduce(&a, &x1).await;
    introduce(&a, &x2).await;
    let doc = a.create_doc().await.expect("A founds a document");
    for who in [&x1, &x2] {
        a.grant_doc_access(doc, who.local_peer_id(), Power::Edit)
            .await
            .expect("A grants");
    }
    write_as(&a, doc, "k").await;
    link(&a, &x1).await;
    link(&a, &x2).await;
    until("the hive reads what A wrote", async || {
        reads(&x1, doc).await
    })
    .await;

    let unreadable = async || {
        matches!(
            x1.get_doc(&doc)
                .await
                .unwrap()
                .try_read(|doc| doc.get_heads())
                .await,
            Err(crate::ReadError::Unreadable)
        )
    };
    let denied = async |who: &Acting| {
        matches!(
            who.get_doc(&doc)
                .await
                .unwrap()
                .edit(crate::DocEdit::plain(|tx| tx.put(ROOT, "x", "y")))
                .await,
            Err(crate::coordinator::PlanError::Denied { .. })
        )
    };

    a.revoke_doc_access(doc, x1.local_peer_id())
        .await
        .expect("A revokes X1");
    until("X1's write is denied", async || denied(&x1).await).await;
    assert!(!unreadable().await, "X2 stands, so the document reads");
    assert!(!denied(&x2).await, "X2 still writes");

    a.revoke_doc_access(doc, x2.local_peer_id())
        .await
        .expect("A revokes X2");
    until("no individual stands: unreadable", async || {
        unreadable().await
    })
    .await;
    assert!(denied(&x2).await, "a revoked individual's write is denied");
    for host in [ha, hp] {
        host.shutdown().await;
    }
}

/// Two individuals of one hive interested in one document are two interests: with one `DocId` per
/// document, the Hub's lease, the routes and the sessions eligible to serve it are each an
/// individual's own, so P1's interest (which has no connection at all) does not replace P2's
/// standing for the document, and dropping P1's leaves P2's route in place.
#[tokio::test]
async fn two_individuals_interested_in_one_document_route_independently() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp) = (host(&[1]).await, host(&[2, 3]).await);
    let (a, p1, p2) = (ha.seat(0), hp.seat(0), hp.seat(1));
    introduce(&a, &p1).await;
    introduce(&a, &p2).await;
    let doc = a.create_doc().await.expect("A founds a document");
    for who in [&p1, &p2] {
        a.grant_doc_access(doc, who.local_peer_id(), Power::Read)
            .await
            .expect("A grants");
    }
    write_as(&a, doc, "k").await;

    // both individuals want the absent document; only P2 is connected to anyone
    let first = hp
        .hive()
        .interest(p1.me, crate::Subject::Document(doc))
        .await
        .expect("the hive runs");
    let mut second = hp
        .hive()
        .interest(p2.me, crate::Subject::Document(doc))
        .await
        .expect("the hive runs");
    link(&a, &p2).await;
    tokio::time::timeout(std::time::Duration::from_secs(30), second.ready())
        .await
        .expect("P2's interest is met over P2's own connection, whatever P1's standing says")
        .expect("the hive runs");
    assert!(
        hp.hive()
            .interests(p1.me)
            .borrow()
            .contains(&crate::Subject::Document(doc)),
        "P1 holds its own interest"
    );

    // P1 lets go: P2's route is what a later write of A's travels
    drop(first);
    assert!(
        hp.hive()
            .interests(p2.me)
            .borrow()
            .contains(&crate::Subject::Document(doc)),
        "P2 still holds its interest"
    );
    write_as(&a, doc, "later").await;
    until("P2's route still carries A's later write", async || {
        let handle = p2.get_doc(&doc).await.unwrap();
        handle
            .try_read(|doc| {
                use automerge::ReadDoc;
                doc.get(ROOT, "later").unwrap().is_some()
            })
            .await
            .unwrap_or(false)
    })
    .await;
    drop(second);
    for host in [ha, hp] {
        host.shutdown().await;
    }
}

/// **Listing law** (audit 143b): an endpoint retracts a listing when the individual that serves it
/// loses its standing, and a listing read just before the loss is not a listing the standing does
/// not back. B founds D and grants A and P2; P2's endpoint lists D to A. The listing is read, then
/// B revokes P2 and P2 learns it: a listing of D read before the revocation is stale, the next
/// read does not list D (no row outlives the standing), and `listed_without_standing` accepts the
/// stale listing, which a check of the standing now against that listing would fail.
///
/// Why missed: see the law of the stress (`probe_listing`): it read the listing and the standing
/// as two moments, and neither the simulation (a quiet hive) nor the stress with one individual
/// (listing and standing one store, one task) had a standing move between them.
#[tokio::test]
async fn an_endpoint_retracts_a_listing_once_its_individual_loses_standing() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    use super::nodes::introduce;
    let host =
        async |seeds: &[u8]| Host::open_on(TestEmbedder::new().await, seeds, Node::config()).await;
    let (ha, hp, hb) = (host(&[1]).await, host(&[2]).await, host(&[4]).await);
    let (a, p2, b) = (ha.seat(0), hp.seat(0), hb.seat(0));
    link(&b, &p2).await;
    link(&a, &p2).await;
    introduce(&b, &a).await;
    let doc = b.create_doc().await.expect("B founds a document");
    for who in [&a, &p2] {
        b.grant_doc_access(doc, who.local_peer_id(), Power::Read)
            .await
            .expect("B grants");
    }
    write_as(&b, doc, "k").await;
    until("P2 reads what B wrote", async || reads(&p2, doc).await).await;
    let a_id = a.local_peer_id();
    until("P2's endpoint lists D to A", async || {
        p2.listed_to(a_id).await == [doc]
    })
    .await;
    let stale = p2.listed_to(a_id).await;
    assert!(
        p2.listed_without_standing(a_id, stale.clone())
            .await
            .is_empty(),
        "a listing P2 has standing for is backed"
    );

    b.revoke_doc_access(doc, p2.local_peer_id())
        .await
        .expect("B revokes P2");
    until("P2 learns it holds no standing over D", async || {
        p2.agent_access_on(p2.local_peer_id(), doc.into())
            .await
            .is_none_or(|power| power < Power::Relay)
    })
    .await;
    assert!(
        !p2.listed_to(a_id).await.contains(&doc),
        "the endpoint retracts D once P2 holds no standing over it"
    );
    assert!(
        p2.listed_without_standing(a_id, stale).await.is_empty(),
        "a listing read before the revocation is stale, not unbacked"
    );
    for host in [ha, hp, hb] {
        host.shutdown().await;
    }
}

/// A namespace a consumer adds to the hive ([`crate::BigHive::add_namespace`]) is served from
/// every individual's endpoint under the policy it was registered with: the individual's serving
/// view overrides only [`crate::HIVE_DOCS`]. Holding the name again as it is held returns the
/// handle.
#[tokio::test]
async fn a_namespace_added_to_the_hive_is_served_under_its_own_policy_by_every_individual() {
    use big_automata::part_store::AccessLevel;
    use big_automata::part_store::Holding;
    use big_automata::part_store::PartStoreHost as _;
    use big_automata::part_store::PartStoreServe as _;
    use big_automata::part_store::PartStoreWrite as _;
    use big_automata::part_store::Verdict;
    use big_automata::part_store::laws::MapPolicy;

    let (hive, who) = hive_of(&[1, 2]).await;
    let late = big_automata_rpc_core::Namespace::literal("org.townframe.hive.test.late");
    let part = big_automata_rpc_core::PartKey::new(b"late-part");
    let obj = big_automata_rpc_core::ObjKey::new(b"late-obj");
    let (reader, stranger) = (
        big_automata_rpc_core::PeerKey::new(b"reader"),
        big_automata_rpc_core::PeerKey::new(b"stranger"),
    );
    let policy = MapPolicy::default();
    policy.set(
        part.clone(),
        reader.clone(),
        Verdict::Granted(AccessLevel::Read),
    );

    let handle = hive
        .add_namespace(late.clone(), Holding::served(policy.clone()))
        .await;
    let mut tx = handle.begin().await.unwrap();
    handle
        .set_payloads(&mut tx, vec![(obj.clone(), serde_json::json!(1))])
        .await
        .unwrap();
    handle
        .add_members(&mut tx, &[(obj, part.clone())])
        .await
        .unwrap();
    tx.commit().await.unwrap();

    for individual in &who {
        let node = hive
            .serve(*individual)
            .await
            .expect("the individual serves");
        let served = node.part_store().serve(&late);
        let asked = async |principal: &big_automata_rpc_core::PeerKey| {
            served
                .part_summaries(principal, &[(part.clone(), 0)])
                .await
                .unwrap()
                .remove(0)
        };
        assert!(
            asked(&reader).await.is_some(),
            "the namespace's policy grants its reader at every individual's endpoint"
        );
        assert!(asked(&stranger).await.is_none(), "and refuses the others");
        drop(served);
        node.shutdown().await;
    }

    let again = hive
        .add_namespace(late.clone(), Holding::served(MapPolicy::default()))
        .await;
    assert_eq!(again.namespace_id(), handle.namespace_id());
    drop((again, handle));
    hive.shutdown().await;
}

/// A key nobody has granted anything stands over no document, so registering it asks nothing of
/// the documents the hive holds. A node that hosts drawers registers two for each, and when that
/// had every document read again a new drawer cost a node more the more drawers it already had.
#[tokio::test]
async fn registering_a_new_key_leaves_the_documents_alone() {
    use super::hub_keyhive::TestEmbedder;
    use super::nodes::Host;
    let embedder = TestEmbedder::new().await;
    let host = Host::open_on(std::sync::Arc::clone(&embedder), &[1], Node::config()).await;
    let a = host.seat(0);
    let doc = a.create_doc().await.expect("A founds a document");
    write_as(&a, doc, "k").await;
    let mut moves = host.hive().moves();
    // what the write itself moves is told first
    while tokio::time::timeout(std::time::Duration::from_millis(500), moves.changed())
        .await
        .is_ok()
    {}

    host.hive()
        .register_individual(embedder.individual(2))
        .await
        .expect("the embedder holds the seed");
    // the Hub takes its inputs in order, so its answer is behind whatever the registration asked
    host.hive()
        .availability(embedder.individual(1), &crate::Subject::Document(doc))
        .await;
    assert!(
        !moves.has_changed().expect("the hive outlives its watchers"),
        "the documents were read again"
    );
    host.shutdown().await;
}
