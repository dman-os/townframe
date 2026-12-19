//! The fixture every two-hive e2e test stands on: a [`Node`] is one [`BigHive`] opened the
//! production way on its own SQLite, [`link`] connects two of them with the real handshake over
//! an in-process transport (and the content RPC both ways, and each side holding the other's
//! contact card), and [`Node::restart`] shuts a node down and opens it again on the same
//! database. A test waits for an outcome through a public condition of the hive or the
//! behaviour's own observable ([`until`] polls it), never by driving a round.

use std::sync::Arc;
use std::time::Duration;

pub(super) mod sim;

use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use sqlite_rs::Database;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::transport::Transport;

use big_automata::long_poll::RuntimeTimer;
use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::in_process::InProcessClient;
use big_automata::sync::rpc::in_process::InProcessServer;
use big_automata_rpc_core::PeerKey;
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

use super::hub_keyhive::Db;
use super::hub_keyhive::TestEmbedder;
use crate::BigDocHandle;
use crate::BigHive;
use crate::Config;
use crate::Connection;
use crate::CreateError;
use crate::NewDoc;
use crate::PeerRpc;
use crate::ServingNode;
use crate::hub::Draining;
use crate::keyhive_driver::MembershipError;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;

/// A peer's part-store service, reached in process: what an embedder's iroh client is in
/// production.
pub(super) struct Client(
    InProcessClient<big_automata_sqlite::SqlitePartStore<Db, crate::GroupPartPolicy>, RuntimeTimer>,
);

impl Client {
    /// The service of `served`, called as the hive whose key is `reader`.
    pub(super) fn to(
        served: &ServingNode<Db>,
        reader: keyhive_crypto::identifier::Identifier,
    ) -> Self {
        Self(InProcessClient::new(
            Arc::new(InProcessServer::new(served.part_store(), RuntimeTimer)),
            PeerKey::new(&reader.to_bytes()),
            served.clock(),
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

/// A hive as one of its individuals: the fixture of the tests that have one of them, so a test
/// says what it does and not who does it. It calls the hive's service methods with its
/// individual as the acting one (`by`, `of`) and derefs to the hive for everything that names no
/// individual. A test of several individuals calls the hive itself.
pub(super) struct Acting {
    hive: Arc<BigHive<Db>>,
    pub(super) me: IndividualId,
}

impl Acting {
    /// A hive on `embedder` with the individual of seed `[seed; 32]` registered, acting as it.
    pub(super) async fn open(embedder: &Arc<TestEmbedder>, seed: u8) -> Self {
        Self::open_with(embedder, seed, Node::config()).await
    }

    /// [`open`](Self::open) with `config`.
    pub(super) async fn open_with(embedder: &Arc<TestEmbedder>, seed: u8, config: Config) -> Self {
        let me = embedder.individual(seed);
        let hive = BigHive::open(Arc::clone(embedder), config).await;
        hive.register_individual(me)
            .await
            .expect("the embedder holds the seed");
        Self { hive, me }
    }

    pub(super) async fn shutdown(self) {
        self.hive.shutdown().await;
    }

    /// The individual's id as peers and Keyline name it.
    pub(super) fn local_peer_id(&self) -> Identifier {
        self.me.into()
    }

    pub(super) async fn local_keyhive_contact_card(
        &self,
    ) -> keyhive_core::contact_card::ContactCard {
        self.hive.local_keyhive_contact_card(self.me).await
    }

    pub(super) async fn receive_keyhive_contact_card(
        &self,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Result<(), MembershipError> {
        self.hive.receive_keyhive_contact_card(self.me, card).await
    }

    pub(super) async fn keyhive_events_for(
        &self,
        agent: Identifier,
    ) -> std::collections::BTreeSet<[u8; 32]> {
        self.hive.keyhive_events_for(self.me, agent).await
    }

    pub(super) async fn create_doc(&self) -> Result<DocumentId, CreateError> {
        self.hive.create_doc(self.me, NewDoc::default()).await
    }

    pub(super) async fn create_doc_with_parents(
        &self,
        parents: Vec<Identifier>,
    ) -> Result<DocumentId, CreateError> {
        self.hive
            .create_doc(
                self.me,
                NewDoc {
                    parents,
                    ..NewDoc::default()
                },
            )
            .await
    }

    pub(super) async fn create_doc_from(&self, new: NewDoc<'_>) -> Result<DocumentId, CreateError> {
        self.hive.create_doc(self.me, new).await
    }

    pub(super) async fn get_doc(&self, document_id: &DocumentId) -> Result<ActingHandle, Draining> {
        Ok(ActingHandle {
            handle: self
                .hive
                .get_doc(document_id, crate::OpenOptions::default())
                .await?,
            me: self.me,
        })
    }

    pub(super) async fn grant_doc_access(
        &self,
        doc: DocumentId,
        principal: Identifier,
        access: Power,
    ) -> Result<(), MembershipError> {
        self.hive
            .grant_doc_access(self.me, doc, principal, access)
            .await
    }

    pub(super) async fn revoke_doc_access(
        &self,
        doc: DocumentId,
        principal: Identifier,
    ) -> Result<(), MembershipError> {
        self.hive.revoke_doc_access(self.me, doc, principal).await
    }

    pub(super) async fn create_group_with_parents(
        &self,
        parents: Vec<Identifier>,
    ) -> Result<GroupId, MembershipError> {
        self.hive.create_group_with_parents(self.me, parents).await
    }

    pub(super) async fn add_member_to_group(
        &self,
        member: Identifier,
        group: GroupId,
        access: Power,
    ) -> Result<(), MembershipError> {
        self.hive
            .add_member_to_group(self.me, member, group, access)
            .await
    }

    pub(super) async fn remove_member_from_group(
        &self,
        member: Identifier,
        group: GroupId,
    ) -> Result<(), MembershipError> {
        self.hive
            .remove_member_from_group(self.me, member, group)
            .await
    }
}

impl std::ops::Deref for Acting {
    type Target = Arc<BigHive<Db>>;

    fn deref(&self) -> &Self::Target {
        &self.hive
    }
}

/// A handle on a document, which writes as the individual that opened it through [`Acting`]: a
/// handle is of no individual and a write names its writer, so the fixture of the tests that have
/// one individual says it once. Derefs to the handle for everything that names none.
pub(super) struct ActingHandle {
    handle: BigDocHandle<Db>,
    pub(super) me: IndividualId,
}

impl ActingHandle {
    pub(super) async fn edit<R, E>(
        &self,
        edit: crate::DocEdit<R, E>,
    ) -> Result<crate::Edited<R>, crate::coordinator::PlanError<E, std::convert::Infallible>>
    where
        R: Send + 'static,
        E: Send + 'static,
    {
        self.handle.edit(self.me, edit).await
    }

    pub(super) async fn ingest(
        &self,
        changes: Vec<automerge::Change>,
    ) -> Result<
        crate::Edited<()>,
        crate::coordinator::PlanError<Box<dyn std::any::Any + Send>, std::convert::Infallible>,
    > {
        self.handle.ingest(self.me, changes).await
    }
}

impl std::ops::Deref for ActingHandle {
    type Target = BigDocHandle<Db>;

    fn deref(&self) -> &Self::Target {
        &self.handle
    }
}

/// One hive on its own database, which outlives the hive, with several individuals, each
/// registered and served on an endpoint of its own ([`BigHive::serve`]): what an embedder of
/// per-drawer identities runs. [`restart`](Self::restart) and [`kill`](Self::kill) open a new hive
/// on the database, and one individual alone stops and starts serving
/// ([`stop_serving`](Self::stop_serving), [`serve`](Self::serve)) while the hive and its siblings
/// run on. A [`Node`] is a host of one.
pub(super) struct Host {
    embedder: Arc<TestEmbedder>,
    /// The seed of each individual, in slot order.
    seeds: Vec<u8>,
    /// The hive's configuration, which every restart opens it with again.
    config: Config,
    /// Each individual of the running hive as itself, by slot.
    actings: Vec<Acting>,
    /// The node serving each slot's individual, `None` while it is stopped.
    nodes: Vec<Option<ServingNode<Db>>>,
}

impl Host {
    /// A host of the individuals of `seeds` (their keys are the embedder's, made once and held
    /// across restarts, and each individual is registered once) on `embedder`.
    pub(super) async fn open_on(embedder: Arc<TestEmbedder>, seeds: &[u8], config: Config) -> Self {
        let mut host = Self {
            embedder,
            seeds: seeds.to_vec(),
            config,
            actings: Vec::new(),
            nodes: Vec::new(),
        };
        host.boot().await;
        host
    }

    /// Open the hive, register every individual and serve each.
    async fn boot(&mut self) {
        let hive = BigHive::open(Arc::clone(&self.embedder), self.config.clone()).await;
        for seed in &self.seeds {
            let me = self.embedder.individual(*seed);
            hive.register_individual(me)
                .await
                .expect("the embedder holds the seed");
            self.actings.push(Acting {
                hive: Arc::clone(&hive),
                me,
            });
        }
        for acting in &self.actings {
            self.nodes.push(Some(
                hive.serve(acting.me)
                    .await
                    .expect("the embedder holds the seed"),
            ));
        }
    }

    /// The host's `slot`th individual.
    pub(super) fn seat(&self, slot: usize) -> Seat<'_> {
        Seat { host: self, slot }
    }

    /// The host's database, to look at what the hive stored.
    pub(super) fn db(&self) -> Database {
        self.embedder.database()
    }

    /// The host's embedder, which holds the seed of every individual its tests make.
    pub(super) fn embedder(&self) -> &Arc<TestEmbedder> {
        &self.embedder
    }

    /// The running hive, whoever acts in it.
    pub(super) fn hive(&self) -> &Arc<BigHive<Db>> {
        &self.actings[0].hive
    }

    /// Stop the `slot`th individual's node: its connections end and its endpoint is gone, and the
    /// hive and the other individuals' nodes run on. The individual still reads and writes.
    pub(super) async fn stop_serving(&mut self, slot: usize) {
        self.nodes[slot]
            .take()
            .expect("the node is running")
            .shutdown()
            .await;
    }

    /// Serve the `slot`th individual again, on an endpoint of its own.
    pub(super) async fn serve(&mut self, slot: usize) {
        assert!(self.nodes[slot].is_none(), "the node is stopped");
        let acting = &self.actings[slot];
        self.nodes[slot] = Some(
            acting
                .hive
                .serve(acting.me)
                .await
                .expect("the embedder holds the seed"),
        );
    }

    async fn stop(&mut self) {
        for node in self.nodes.drain(..).flatten() {
            node.shutdown().await;
        }
        // the hive stops when the last reference to it does: every other individual's is dropped
        let mut actings = std::mem::take(&mut self.actings);
        let last = actings.pop().expect("a host holds an individual");
        drop(actings);
        last.shutdown().await;
    }

    /// Shut the hive down and open another on the same database. Its connections are gone: the
    /// peers are linked again by the test.
    pub(super) async fn restart(&mut self) {
        self.stop().await;
        self.boot().await;
    }

    /// Kill the host and open another hive on the same database: no `shutdown`, nothing drained
    /// and no connection disconnected, every task ended where it stood ([`BigHive::crash`],
    /// [`ServingNode::crash`]). What committed is what the new hive finds; the transports the old
    /// one held are dropped with it, and its peers learn they are gone from the network or not at
    /// all. The caller must have ended every task of its own that held a handle on the hive (an
    /// operation it spawned), or this waits for them.
    pub(super) async fn kill(&mut self) {
        for node in self.nodes.drain(..).flatten() {
            node.crash();
        }
        let actings = std::mem::take(&mut self.actings);
        actings[0].hive.crash();
        // the aborted tasks are dropped when the runtime next schedules them, and the hive's
        // last reference goes with the last of them
        let gone = Arc::downgrade(&actings[0].hive);
        drop(actings);
        while gone.strong_count() > 0 {
            tokio::task::yield_now().await;
        }
        // the dead process is gone: the file answers again, and no fault is armed
        self.embedder.faults().recover();
        self.boot().await;
    }

    pub(super) async fn shutdown(mut self) {
        self.stop().await;
    }
}

/// One individual of a [`Host`], as a peer of others: its hive, acting as it, and its node.
#[derive(Clone, Copy)]
pub(super) struct Seat<'a> {
    host: &'a Host,
    slot: usize,
}

impl Seat<'_> {
    /// The individual's node, which must be serving.
    pub(super) fn node(&self) -> &ServingNode<Db> {
        self.host.nodes[self.slot]
            .as_ref()
            .expect("the node is running")
    }

    /// Whether the individual is serving now.
    pub(super) fn serving(&self) -> bool {
        self.host.nodes[self.slot].is_some()
    }

    /// The documents this individual's endpoint lists to `peer` as the members of `peer`'s own
    /// part: all the replay of the part tells `peer`. The node must be serving.
    pub(super) async fn listed_to(&self, peer: Identifier) -> Vec<DocumentId> {
        use big_automata::part_store::AuthorizedPage;
        use big_automata::part_store::LogKey;
        use big_automata::part_store::LogRoutes;
        use big_automata::part_store::PartStoreServe;
        use big_automata::rev::Cursor;
        use big_automata::rev::Limits;
        let parts = big_automata::part_store::PartStoreHost::serve(
            &self.node().part_store(),
            &crate::HIVE_DOCS,
        );
        let head = PartStoreServe::latest_rev(&parts).await.unwrap();
        let mut page = AuthorizedPage::default();
        parts
            .read_authorized(
                &PeerKey::new(&peer.to_bytes()),
                &LogRoutes {
                    parts: [(crate::scope::group_part(peer), Cursor::whole(0))].into(),
                    objects: Default::default(),
                },
                &Cursor::whole(0),
                head,
                Limits {
                    max_entries: std::num::NonZeroUsize::MAX,
                    max_bytes: None,
                },
                &mut page,
            )
            .await
            .unwrap();
        page.rows
            .entries
            .iter()
            .filter(|entry| entry.value.is_some())
            .map(|entry| match &entry.key {
                LogKey::Member { obj, .. } => DocumentId::from(
                    Identifier::from_bytes(obj.as_bytes().try_into().expect("32 bytes"))
                        .expect("a document id"),
                ),
            })
            .collect()
    }

    /// Of the documents `listed` to `peer` by an earlier [`listed_to`](Self::listed_to), those
    /// this individual's endpoint still lists after it was seen to hold no standing over them
    /// that serves (`Relay` or more). A listing is judged when it is read, so a document listed
    /// just before this individual's standing was revoked is retracted by the next read: the law
    /// is that the endpoint stops listing once it holds no standing, not that no read ever
    /// straddles the revocation. A document of `listed` whose standing is gone and that the
    /// endpoint still lists is a listing the standing does not back.
    pub(super) async fn listed_without_standing(
        &self,
        peer: Identifier,
        listed: Vec<DocumentId>,
    ) -> Vec<(DocumentId, Option<Power>)> {
        let mut unbacked = vec![];
        for doc in listed {
            let held = self
                .hive
                .agent_access_on(self.local_peer_id(), doc.into())
                .await;
            if held.is_some_and(|power| power >= Power::Relay) {
                continue;
            }
            if self.listed_to(peer).await.contains(&doc) {
                unbacked.push((doc, held));
            }
        }
        unbacked
    }
}

impl std::ops::Deref for Seat<'_> {
    type Target = Acting;

    fn deref(&self) -> &Self::Target {
        &self.host.actings[self.slot]
    }
}

/// An individual that is served: what two of them need to be introduced and linked.
pub(super) trait Peer {
    fn acting(&self) -> &Acting;
    fn node(&self) -> &ServingNode<Db>;
    /// The fault injector over the database the peer's hive stores in: a simulated network asks
    /// it when the peer's process dies, to drop the peer's links and stop its calls.
    fn faults(&self) -> Db;
}

impl Peer for Seat<'_> {
    fn faults(&self) -> Db {
        self.host.embedder().faults().clone()
    }

    fn acting(&self) -> &Acting {
        self
    }

    fn node(&self) -> &ServingNode<Db> {
        Seat::node(self)
    }
}

impl Peer for Node {
    fn faults(&self) -> Db {
        self.host.embedder().faults().clone()
    }

    fn acting(&self) -> &Acting {
        self
    }

    fn node(&self) -> &ServingNode<Db> {
        Node::node(self)
    }
}

/// A host of one individual: the fixture of the tests that have one of them. Derefs to the
/// running hive as that individual ([`Acting`]), and [`node`](Self::node) is the node that
/// serves it (the hive opened, then served, as production does).
pub(super) struct Node {
    host: Host,
}

impl Node {
    /// A node whose hive has the individual of `seed` (its keys are the embedder's, made once and
    /// held across restarts, and the individual is registered once).
    pub(super) async fn open(seed: u8) -> Self {
        Self::open_with(seed, Self::config()).await
    }

    /// [`open`](Self::open) with `config`, which the hive is opened with again after a restart.
    pub(super) async fn open_with(seed: u8, config: Config) -> Self {
        Self::open_on(TestEmbedder::new().await, seed, config).await
    }

    /// [`open_with`](Self::open_with) on a given embedder: the environment the node runs in
    /// (a simulated world's, say) is the embedder's.
    pub(super) async fn open_on(embedder: Arc<TestEmbedder>, seed: u8, config: Config) -> Self {
        Self {
            host: Host::open_on(embedder, &[seed], config).await,
        }
    }

    pub(super) fn config() -> Config {
        // INSTR: `BIG_HIVE_COSTS_BACKOFF_MS=min,max` runs a census with a deployment's backoff
        let (min, max) = std::env::var("BIG_HIVE_COSTS_BACKOFF_MS") // INSTR
            .ok() // INSTR
            .map_or((20, 200), |value| {
                // INSTR
                let (min, max) = value.split_once(',').expect("min,max"); // INSTR
                (min.parse().expect("ms"), max.parse().expect("ms")) // INSTR
            }); // INSTR
        Config {
            backoff: crate::Backoff {
                min: Duration::from_millis(min),
                max: Duration::from_millis(max),
            },
            ..Config::default()
        }
    }

    /// The node's database, to look at what the hive stored.
    pub(super) fn db(&self) -> Database {
        self.host.db()
    }

    /// The node's embedder, which holds the seed of every individual its tests make.
    pub(super) fn embedder(&self) -> &Arc<TestEmbedder> {
        self.host.embedder()
    }

    pub(super) fn node(&self) -> &ServingNode<Db> {
        self.host.nodes[0].as_ref().expect("the node is running")
    }

    /// Shut the hive down and open another on the same database. Its connections are gone: the
    /// peers are linked again by the test.
    pub(super) async fn restart(&mut self) {
        self.host.restart().await;
    }

    /// [`Host::kill`]: the hive dies where it stands and opens again on the database.
    pub(super) async fn kill(&mut self) {
        self.host.kill().await;
    }

    pub(super) async fn shutdown(self) {
        self.host.shutdown().await;
    }
}

impl std::ops::Deref for Node {
    type Target = Acting;

    fn deref(&self) -> &Self::Target {
        &self.host.actings[0]
    }
}

/// Each node takes the other's contact card, which is what lets either found a document for
/// the other or run a keyhive round with it. Out of band in production; idempotent.
pub(super) async fn introduce(a: &impl Peer, b: &impl Peer) {
    let (a, b) = (a.acting(), b.acting());
    a.receive_keyhive_contact_card(&b.local_keyhive_contact_card().await)
        .await
        .expect("a takes b's card");
    b.receive_keyhive_contact_card(&a.local_keyhive_contact_card().await)
        .await
        .expect("b takes a's card");
    if Arc::ptr_eq(&a.hive, &b.hive) {
        // individuals of one hive are never linked: they share its stores
        return;
    }
    // A node pulls the part of its own principal from a peer, which serves it only if it
    // declared it: the higher layer declares the same parts on both nodes.
    a.index_group_parts(&[b.local_peer_id()]).await;
    b.index_group_parts(&[a.local_peer_id()]).await;
    // a declared part is served once the worker has derived it (it is `Ready`)
    a.group_parts_ready().await;
    b.group_parts_ready().await;
}

/// `a` dials `b` over an in-process channel pair: the handshake is the real one, each side
/// calls the other's part store in process, and the cards are exchanged first.
pub(super) async fn link(a: &impl Peer, b: &impl Peer) {
    let (ours, theirs) = ChannelTransport::pair();
    link_over(a, b, ours, theirs).await;
}

/// [`link`] over transports the test holds on to (to cut them, say). Returns the connection each
/// side made: `a`'s, which dialed, then `b`'s.
pub(super) async fn link_over<T>(
    a: &impl Peer,
    b: &impl Peer,
    ours: T,
    theirs: T,
) -> (Connection, Connection)
where
    T: Transport<Sendable> + Send + Sync + 'static,
{
    try_link_through(a, b, ours, theirs, |client| client, |client| client)
        .await
        .expect("the nodes link")
}

/// [`link_over`] that reports a handshake that failed (a network is allowed to fail one), with
/// each side's content RPC passed through its own wrapper: the dialer's (`a` calling `b`) and the
/// acceptor's (`b` calling `a`), which the simulated network carries over the same link as the
/// transport, each its own way.
pub(super) async fn try_link_through<T, R>(
    a: &impl Peer,
    b: &impl Peer,
    ours: T,
    theirs: T,
    wrap_dialer: impl FnOnce(Client) -> R,
    wrap_acceptor: impl FnOnce(Client) -> R,
) -> Result<(Connection, Connection), crate::facade::NetError>
where
    T: Transport<Sendable> + Send + Sync + 'static,
    R: PeerRpc,
{
    introduce(a, b).await;
    let (dialed, accepted) = tokio::join!(
        a.node().connect(
            ours,
            wrap_dialer(Client::to(b.node(), a.acting().local_peer_id())),
            b.acting().local_peer_id()
        ),
        b.node().accept(
            b.node().admit().unwrap(),
            theirs,
            wrap_acceptor(Client::to(a.node(), b.acting().local_peer_id()))
        )
    );
    let (dialed, accepted) = (dialed?, accepted?);
    assert_eq!(dialed.peer, b.acting().local_peer_id());
    assert_eq!(accepted.peer, a.acting().local_peer_id());
    Ok((dialed, accepted))
}

/// The registrations a test holds: a principal's next connection waits, after Subduction has it and
/// before its keyhive session is registered (the moment a peer's frame can arrive first), until its
/// gate is notified (`facade::net`, `Lifecycle::established`).
static REGISTRATION_GATES: std::sync::Mutex<
    std::collections::BTreeMap<[u8; 32], Arc<tokio::sync::Notify>>,
> = std::sync::Mutex::new(std::collections::BTreeMap::new());

/// Hold the next connection of `principal` before its keyhive session is registered.
pub(crate) fn hold_registration(
    principal: subduction_core::peer::id::PeerId,
) -> Arc<tokio::sync::Notify> {
    let gate = Arc::new(tokio::sync::Notify::new());
    REGISTRATION_GATES
        .lock()
        .expect("never held across a panic")
        .insert(*principal.as_bytes(), Arc::clone(&gate));
    gate
}

/// The gate holding `principal`'s next connection, if a test set one: taken, so it holds one.
pub(crate) fn registration_gate(
    principal: &subduction_core::peer::id::PeerId,
) -> Option<Arc<tokio::sync::Notify>> {
    REGISTRATION_GATES
        .lock()
        .expect("never held across a panic")
        .remove(principal.as_bytes())
}
