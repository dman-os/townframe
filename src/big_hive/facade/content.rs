//! The content path of the hive's peers: what a connection carries besides keyhive rounds. A peer
//! that has granted us a document is pulled from, and its tree arrives in our stores.
//!
//! # Two transports, two jobs
//!
//! The subduction connection ([`ServingNode::connect`]) carries keyhive rounds and the sedimentree
//! pulls. The part store's sync (which objects changed, and their sedimentree heads) is `big_automata`'s
//! service protocol, whose production transport is `big_automata_rpc` on a connection of its own,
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
//!   names one.
//!
//! The same driver fetches what it replays: a replayed tree object is a fetch of that document's
//! sedimentree by a subduction pull ([`SubductionPull`]) over the connection, which the peer's
//! policy answers by Keyline standing and ours accepts by the peer's standing in our Keyline.
//! The part's cursor passes the object only once its fetch finished, so a restart resumes where
//! it was (see the [sync module](crate::sync)).
//!
//! A tree object we are not yet a member of (keyhive has not told us of the grant) is fetched
//! all the same, once our own Keyline recognises the standing the pull needs; until then the
//! fetch fails before pulling and the driver backs off. A pull the peer does not serve (a
//! revocation can land between its replay and our fetch) is its final answer for that object,
//! and the peer's next notification of it brings it back.
//!
//! # Routes
//!
//! A route of the Hub ([`Network::add_route`](crate::hub::driver::Network)) is one of two
//! things on a peer's driver:
//!
//! - a **part route** for an interest in a [`Subject::Part`](crate::hub::Subject), besides the
//!   one every connection starts. A group's route is the part of our own principal, which every
//!   connection has already.
//! - an **object route** for a document ([`Subject::Doc`](crate::hub::Subject) or
//!   [`Absent`](crate::hub::Subject)): the document's tree object, `o:<keyhive id>`, which the
//!   peer's replay answers whether or not an indexed part of the peer holds it (the peer's
//!   policy grants the object to whoever stands at Relay or above over the document, see
//!   `GroupPartPolicy::object_verdict`, and carries it on the object lane). A change of the
//!   object is an event of the route, whose payload is the tree's sedimentree heads, and the
//!   driver records it as a fetch of the tree like a replayed part member: the heads-equality
//!   shortcut, our Keyline's short-circuit and the refusal kinds apply unchanged
//!   (`sync::backend`). This is what old `big_node`'s `wanted.docs` did, `set_peer`'s `objects`.
//!   A peer that does not serve the object (no standing, or the document is not held there) refuses
//!   the route, which keeps its cursor and is asked again on the driver's ladder, so the route
//!   is also the wait for a document nobody has yet.
//!
//! Two Hub subjects can name one object (a document that is `Absent` and then held is a
//! different subject), so a peer's object routes are kept **per subject**, and the driver is asked
//! for the object while any subject holds it. Routes are kept apart from the connections, so a
//! peer that reconnects is asked for them again. (The Hub drops the routes of a session it loses
//! without removing them, and adds them again when it opens: a subject released while its session
//! was down leaves its route here, which is also how `extra` parts are kept.)

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::kit::Clock;
use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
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
use futures::future::BoxFuture;
use n0_future::task::JoinSet;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sqlite_rs::SqliteDb;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;

use super::directory::DocDirectory;
use super::directory::NodeDocs;
use super::net::Node;
use crate::HivePartStore;
use crate::hub::RoundEnd;
use crate::hub::Subject;
use crate::hub::driver::HubHandle;
use crate::keyhive_boundary::SessionId;
use crate::keyhive_driver::Handle;
use crate::sedimentree::SedimentreeStore;
use crate::sync::Documents;
use crate::sync::Entitlement;
use crate::sync::HiveSync;
use crate::sync::Reconcile;
use crate::sync::SubductionPull;
use crate::sync::SyncDocFailure;
use crate::translate::Directory;
use crate::translate::DocNames;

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
/// The embedder implements it over its RPC transport (`big_automata_rpc`'s client, or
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
pub(super) struct Puller<D: SqliteDb> {
    inner: Arc<SubductionPull<Node<D>, SessionOf, SedimentreeStore<D, CountLeadingZeroBytes>>>,
    selection: crate::sync::selection::Selection,
    db: D,
}

impl<D: SqliteDb> crate::sync::Pull for Puller<D> {
    async fn pull(
        &self,
        peer: &PeerKey,
        tree: sedimentree_core::id::SedimentreeId,
    ) -> utils_rs::prelude::Res<()> {
        let pulled = if !self.selection.restricted() {
            self.inner.pull(peer, tree).await
        } else {
            let source = PeerId::new(peer.as_bytes().try_into()?);
            let inner = Arc::clone(&self.inner);
            let peer = peer.clone();
            self.selection
                .round(source, tree, async move { inner.pull(&peer, tree).await })
                .await?
        };
        if pulled.is_ok() {
            let source: [u8; 32] = peer.as_bytes().try_into()?;
            super::sync::record_doc_source(&self.db, *tree.as_bytes(), source).await;
        }
        pulled
    }
    async fn holds(
        &self,
        tree: sedimentree_core::id::SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> bool {
        self.inner.holds(tree, heads).await
    }
}

/// A keyhive round with a peer, through the Hub: what a refused fetch reconciles with before it
/// classifies the refusal (E17).
/// The round is of the session (peer, our principal), as the Hub keys them.
pub(super) struct HubReconcile(HubHandle<super::Output, PeerId, PeerId>, PeerId);

impl Reconcile for HubReconcile {
    async fn reconcile(&self, peer: &PeerKey) -> bool {
        let id: [u8; 32] = peer.as_bytes().try_into().expect("a peer key is 32 bytes");
        self.0.reconcile(PeerId::new(id), self.1).await == RoundEnd::Reconciled
    }
}

/// The registry sync fetches through. **Registering a document here also names it to the keyhive
/// driver**: once the directory knows a document (`doc_of`), anything that holds a tree id may ask
/// the keyhive driver about it (an ephemeral publish asks for its epoch key), and the driver
/// panics on a document it was not told the identity of. The Hub's catalog names a document
/// before it reads its readability, but a fetch registers a peer's document as soon as its tree is
/// notified, which is before any Document of it starts. (Missed before: the outbox's pacing
/// made that window longer than the one test that asks, `tests::ephemeral`'s document-topic case.)
pub(super) struct Naming<D: SqliteDb> {
    docs: NodeDocs<D>,
    keyhive: Handle,
    /// The documents already named, so a steady state costs no round trip to the driver. Shared
    /// because registrations overlap (the content path's fetches, and callers of
    /// `sync_doc_with_peer`), and held for a `contains` or an `insert` only, so a `std` mutex. A
    /// document named twice by two overlapping registrations is harmless (naming is idempotent).
    named: Mutex<BTreeSet<crate::coordinator::DocId>>,
}

impl<D: SqliteDb> Documents for Naming<D> {
    fn by_object(&self, object: &ObjKey) -> Option<DocNames> {
        self.docs.by_object(object)
    }

    async fn entitlement(&self, names: &DocNames, who: &PeerKey) -> Entitlement {
        self.docs.entitlement(names, who).await
    }

    async fn local_state(&self, names: &DocNames, provider: &PeerKey, us: &PeerKey) -> String {
        self.docs.local_state(names, provider, us).await
    }

    async fn register(&self, names: &DocNames) {
        let doc = self.docs.directory.register(names.keyhive).await;
        let known = self
            .named
            .lock()
            .expect("never held across a panic")
            .contains(&doc);
        if !known {
            self.keyhive.name_doc(doc, names.keyhive).await;
            self.named
                .lock()
                .expect("never held across a panic")
                .insert(doc);
        }
    }

    type Lent = super::directory::Asking;

    fn lend(&self, names: &DocNames) -> Self::Lent {
        self.docs.lend(names)
    }
}

type SyncOf<D> = HiveSync<Puller<D>, Naming<D>, HubReconcile>;

/// What the content path holds of one peer: the part-store service of each of its connections
/// (oldest first, the last is the newest), and the driver pulling over one of them, with that
/// connection's id.
#[derive(Default)]
struct PeerLinks {
    rpcs: Vec<(SessionId, Arc<dyn PeerRpc>)>,
    driver: Option<(SessionId, PeerDriver<Rpc>)>,
}

/// The objects wanted from each peer, with the Hub subjects that route each.
type ObjectRoutes = BTreeMap<[u8; 32], BTreeMap<ObjKey, BTreeSet<Subject>>>;

/// The content path of the hive: the sync backend, and a driver per connected peer.
pub(super) struct Content<D: SqliteDb> {
    pub(super) selection: crate::sync::selection::Selection,
    pub(super) db: D,
    sync: SyncOf<D>,
    parts: HivePartStore<D>,
    clock: Clock,
    /// Each driver's entropy.
    rng: big_automata::kit::Rng,
    /// Our own principal; scopes the peer-cursor table alongside each peer.
    us: PeerKey,
    /// The part we pull from every peer: our own principal's.
    ours: PartKey,
    /// Names the objects of the documents the Hub routes.
    directory: DocDirectory<D>,
    /// The objects wanted from each peer (a route of a document interest), each with the Hub
    /// subjects that route it, kept apart from the connections like [`Drivers`]' `extra` so that
    /// a peer that reconnects is asked for them again. Written by the node's loop, which owns the
    /// drivers; shared to be read (a test's), so a `std` mutex held for an update or a read.
    object_routes: Mutex<ObjectRoutes>,
    backoff: Backoff,
    /// What every driver of the node says of each (peer, part): synced to the peer's head or not.
    facts: Facts,
    /// The (peer, part) pairs being confirmed again ([`Drivers::verify`]): whatever the facts
    /// say of them is older than the confirmation, so they are not synced yet. A `std` mutex,
    /// held for an insert, a remove or a lookup.
    verifying: Mutex<BTreeSet<(PeerKey, PartKey)>>,
}

/// The drivers pulling from a node's peers, which the node's own loop owns (the old runtime
/// kept the equivalent in `Mutex`-guarded maps of its connect wiring, `big_repo/runtime2/native.rs:1600-1620`):
/// the loop is the only one that attaches and detaches, so a connection's start and end cannot
/// interleave and nothing here is locked.
pub(super) struct Drivers<D: SqliteDb> {
    content: Arc<Content<D>>,
    peers: BTreeMap<[u8; 32], PeerLinks>,
    /// The parts besides our own that are wanted from each peer (an interest in a
    /// [`Subject::Part`](crate::hub::Subject)), kept apart from the connections so that a peer
    /// that reconnects is asked for them again.
    extra: BTreeMap<[u8; 32], BTreeSet<PartKey>>,
    /// The loops, to be joined at shutdown: a panic in one is reported there.
    loops: JoinSet<()>,
}

impl<D: SqliteDb> Content<D> {
    /// Open the content path over `parts`. No peer is connected yet.
    #[expect(clippy::too_many_arguments, reason = "the pieces of one content path")]
    pub(super) fn start(
        db: D,
        parts: HivePartStore<D>,
        clock: Clock,
        rng: big_automata::kit::Rng,
        docs: NodeDocs<D>,
        node: Arc<Node<D>>,
        trees: SedimentreeStore<D, CountLeadingZeroBytes>,
        us: PeerId,
        ours: PartKey,
        keyhive: Handle,
        hub: HubHandle<super::Output, PeerId, PeerId>,
        selection: crate::sync::selection::Selection,
        backoff: Backoff,
    ) -> Self {
        let sessions: SessionOf = Box::new(move |peer: &PeerKey| {
            let bytes: [u8; 32] = peer.as_bytes().try_into().ok()?;
            Some(Session::new(PeerId::new(bytes), us))
        });
        let directory = docs.directory.clone();
        let us_key = PeerKey::new(us.as_bytes());
        let sync = HiveSync::new(
            Puller {
                inner: Arc::new(SubductionPull::new(node, sessions, trees)),
                selection: selection.clone(),
                db: db.clone(),
            },
            Naming {
                docs,
                keyhive,
                named: Mutex::default(),
            },
            HubReconcile(hub, us),
            us_key.clone(),
        );
        Self {
            selection,
            db,
            sync,
            parts,
            clock,
            rng,
            us: us_key,
            ours,
            directory,
            object_routes: Mutex::default(),
            backoff,
            facts: Facts::new(),
            verifying: Mutex::default(),
        }
    }

    /// The facts of the node's drivers: which (peer, part) pairs are caught up.
    pub(super) fn facts(&self) -> &Facts {
        &self.facts
    }

    /// Whether `part` is caught up with `peer`'s head, by a fact made since the last time it was
    /// asked to be confirmed.
    pub(super) fn synced(&self, peer: &PeerKey, part: &PartKey) -> bool {
        !self
            .verifying
            .lock()
            .expect("never held across a panic")
            .contains(&(peer.clone(), part.clone()))
            && self.facts.synced(peer, part) == Some(true)
    }

    /// Say `part` is being confirmed again with `peer`: it is not synced until [`Drivers::verify`]
    /// has made its driver go through it.
    pub(super) fn verifying(&self, peer: &PeerKey, part: &PartKey) {
        self.verifying
            .lock()
            .expect("never held across a panic")
            .insert((peer.clone(), part.clone()));
    }

    /// Our own principal's part, which every peer is asked for.
    pub(super) fn ours(&self) -> &PartKey {
        &self.ours
    }

    /// The objects wanted from `peer` now.
    pub(super) fn object_routes_of(&self, peer: &PeerId) -> Vec<ObjKey> {
        self.object_routes
            .lock()
            .expect("never held across a panic")
            .get(peer.as_bytes())
            .into_iter()
            .flat_map(|objects| objects.keys().cloned())
            .collect()
    }

    /// The tree object of the document the Hub's view `doc` is of: the object whose payload is the
    /// tree's heads, keyed by the tree's id as every peer names it.
    pub(super) fn object_of(&self, doc: crate::coordinator::DocId) -> ObjKey {
        ObjKey::new(self.directory.names(doc).tree.as_bytes())
    }

    /// Pull the tree of `names` from `provider` on a caller's behalf, registering the document
    /// first ([`HiveSync::sync_doc`]).
    pub(super) async fn sync_doc(
        &self,
        provider: PeerId,
        names: &DocNames,
    ) -> Result<(), SyncDocFailure> {
        self.sync
            .sync_doc(&PeerKey::new(provider.as_bytes()), names)
            .await
    }
}

impl<D: SqliteDb> Drivers<D> {
    /// No peer is connected yet.
    pub(super) fn new(content: Arc<Content<D>>) -> Self {
        Self {
            content,
            peers: BTreeMap::new(),
            extra: BTreeMap::new(),
            loops: JoinSet::new(),
        }
    }

    /// Make `peer`'s driver confirm `part` against the peer's head again: the part is removed and
    /// added in one update (removals apply first), so the driver restarts it from its persisted
    /// cursor, which publishes `Unsynced` and then `Synced` once it has read to the head the peer
    /// has **now**. The update is answered when it is applied, after the `Unsynced` fact, so the
    /// stale `Synced` is gone when the mark ends. A peer with no driver has nothing to confirm.
    pub(super) async fn verify(&self, peer: PeerId, part: PartKey) {
        if let Some((_, driver)) = self
            .peers
            .get(peer.as_bytes())
            .and_then(|links| links.driver.as_ref())
        {
            driver
                .update_routes(RouteUpdate {
                    added_parts: vec![part.clone()],
                    removed_parts: vec![part.clone()],
                    ..RouteUpdate::default()
                })
                .await;
        }
        self.content
            .verifying
            .lock()
            .expect("never held across a panic")
            .remove(&(PeerKey::new(peer.as_bytes()), part));
    }

    /// Ask `peer` for `part` besides our own, or stop asking. Applied to the driver now if the
    /// peer has one, and to each driver the peer gets after.
    pub(super) async fn route(&mut self, peer: PeerId, part: PartKey, wanted: bool) {
        let parts = self.extra.entry(*peer.as_bytes()).or_default();
        let changed = if wanted {
            parts.insert(part.clone())
        } else {
            parts.remove(&part)
        };
        if parts.is_empty() {
            self.extra.remove(peer.as_bytes());
        }
        if !changed {
            return;
        }
        let Some((_, driver)) = self
            .peers
            .get(peer.as_bytes())
            .and_then(|links| links.driver.as_ref())
        else {
            return;
        };
        let (added_parts, removed_parts) = if wanted {
            (vec![part], Vec::new())
        } else {
            (Vec::new(), vec![part])
        };
        driver
            .update_routes(RouteUpdate {
                added_parts,
                removed_parts,
                ..RouteUpdate::default()
            })
            .await;
    }

    /// Ask `peer` for the tree object `obj` on behalf of `subject`, or stop asking. The driver is
    /// told when the first subject holds the object or the last lets go, now if the peer has one
    /// and to each driver the peer gets after. A subject's add is idempotent, as the Hub repeats
    /// the routes of a session that was lost when it opens again.
    pub(super) async fn object_route(
        &mut self,
        peer: PeerId,
        obj: ObjKey,
        subject: Subject,
        wanted: bool,
    ) {
        let changed = {
            let mut routes = self
                .content
                .object_routes
                .lock()
                .expect("never held across a panic");
            let objects = routes.entry(*peer.as_bytes()).or_default();
            let subjects = objects.entry(obj.clone()).or_default();
            let changed = if wanted {
                let first = subjects.is_empty();
                subjects.insert(subject) && first
            } else {
                subjects.remove(&subject) && subjects.is_empty()
            };
            if subjects.is_empty() {
                objects.remove(&obj);
            }
            if objects.is_empty() {
                routes.remove(peer.as_bytes());
            }
            changed
        };
        if !changed {
            return;
        }
        let Some((_, driver)) = self
            .peers
            .get(peer.as_bytes())
            .and_then(|links| links.driver.as_ref())
        else {
            return;
        };
        let (added_objects, removed_objects) = if wanted {
            (vec![obj], Vec::new())
        } else {
            (Vec::new(), vec![obj])
        };
        driver
            .update_routes(RouteUpdate {
                added_objects,
                removed_objects,
                ..RouteUpdate::default()
            })
            .await;
    }

    /// Replace one restricted connection's exact document set. An old connection must not
    /// release (or authorize) its replacement's work. Apply the storage gate before routing.
    pub(super) async fn select(
        &self,
        peer: PeerId,
        id: SessionId,
        docs: BTreeSet<[u8; 32]>,
    ) -> bool {
        let Some((current, driver)) = self
            .peers
            .get(peer.as_bytes())
            .and_then(|links| links.driver.as_ref())
        else {
            return false;
        };
        if *current != id || !self.content.selection.restricted() {
            return false;
        }
        self.route_selection(peer, driver, Some(docs)).await;
        true
    }

    /// The realm's budget can close or reopen without any session change. Reconcile
    /// against the latest state, never a queued snapshot of an old session's grants.
    pub(super) async fn budget_changed(&self) {
        for (key, links) in &self.peers {
            if let Some((_, driver)) = &links.driver {
                self.route_selection(PeerId::new(*key), driver, None).await;
            }
        }
    }

    async fn route_selection(
        &self,
        peer: PeerId,
        driver: &PeerDriver<Rpc>,
        selection: Option<BTreeSet<[u8; 32]>>,
    ) {
        if let Some((old, docs)) = self.content.selection.route(peer, selection) {
            driver
                .update_routes(RouteUpdate {
                    added_objects: docs.difference(&old).map(|doc| ObjKey::new(doc)).collect(),
                    removed_objects: old.difference(&docs).map(|doc| ObjKey::new(doc)).collect(),
                    ..RouteUpdate::default()
                })
                .await;
        }
    }

    /// A driver pulling our part from `peer` over `rpc`. At most one runs per peer: the peer's
    /// cursors are one row per `(local, peer, backend, part)`, and two drivers for the same local
    /// identity would race on it.
    async fn start_driver(&mut self, peer: PeerId, rpc: Arc<dyn PeerRpc>) -> PeerDriver<Rpc> {
        let content = &self.content;
        let key = PeerKey::new(peer.as_bytes());
        let mut config = DriverConfig::new(
            content.us.clone(),
            key.clone(),
            content.parts.namespace().clone(),
            "hive",
            content.rng.clone(),
        );
        config.min_backoff = content.backoff.min;
        config.max_backoff = content.backoff.max;
        let (driver, run) = PeerDriver::start(
            config,
            Arc::clone(&content.clock),
            content.facts.clone(),
            content.sync.peer(key.clone()),
            content.parts.peer_cursors(),
            content.parts.clone(),
        );
        self.loops.spawn(run);
        driver.connect(Rpc(rpc));
        // Every new connection starts closed, including a surviving link promoted after loss.
        if content.selection.restricted() {
            content.selection.clear(peer);
            return driver;
        }
        let mut added_parts = vec![content.ours.clone()];
        added_parts.extend(
            self.extra
                .get(peer.as_bytes())
                .into_iter()
                .flatten()
                .cloned(),
        );
        let added_objects = content.object_routes_of(&peer);
        driver
            .update_routes(RouteUpdate {
                added_parts,
                added_objects,
                ..RouteUpdate::default()
            })
            .await;
        driver
    }

    /// A connection `connection` to `peer` is up, with `rpc` to its part store: pull our part
    /// from it. A peer that already has a connection (a reconnect that lands before the old end
    /// is reported) is **replaced**: the new connection's driver takes over, the old driver ends,
    /// and the old connection's `rpc` is kept so that, if the new one ends first, the old one
    /// is pulled from again (old `native.rs` `close`: "closing the owning connection while
    /// another transport remains, immediately install that transport").
    pub(super) async fn attach(
        &mut self,
        peer: PeerId,
        connection: SessionId,
        rpc: Arc<dyn PeerRpc>,
    ) {
        let driver = self.start_driver(peer, Arc::clone(&rpc)).await;
        let links = self.peers.entry(*peer.as_bytes()).or_default();
        links.rpcs.push((connection, rpc));
        if let Some((_, old)) = links.driver.replace((connection, driver)) {
            old.disconnect();
        }
    }

    /// Pull from `peer` over its standing connection `connection` from now on: its driver starts
    /// before the one it replaces is stopped, so the peer is never without one. The replaced
    /// driver's fetches in flight end with it (cancel-safe; the new driver resumes from the
    /// cursor). A connection that is the peer's driving one already changes nothing.
    pub(super) async fn promote(&mut self, peer: PeerId, connection: SessionId) {
        let links = self
            .peers
            .get(peer.as_bytes())
            .expect("a promoted connection's peer has links");
        if links
            .driver
            .as_ref()
            .is_some_and(|(held, _)| *held == connection)
        {
            return;
        }
        let rpc = links
            .rpcs
            .iter()
            .find(|(held, _)| *held == connection)
            .map(|(_, rpc)| Arc::clone(rpc))
            .expect("a promoted connection stands");
        let driver = self.start_driver(peer, rpc).await;
        let links = self
            .peers
            .get_mut(peer.as_bytes())
            .expect("this loop is the only one that detaches");
        if let Some((_, old)) = links.driver.replace((connection, driver)) {
            old.disconnect();
        }
    }

    /// Connection `connection` to `peer` ended. If its driver was the peer's, it ends, with the
    /// fetches in flight (a cancelled fetch is cancel-safe, and the next replay resumes from the
    /// cursor), and the newest connection that remains, if any, is pulled from. The end of a
    /// connection that was replaced changes nothing.
    pub(super) async fn detach(&mut self, peer: PeerId, connection: SessionId) {
        let Some(links) = self.peers.get_mut(peer.as_bytes()) else {
            return;
        };
        links.rpcs.retain(|(held, _)| *held != connection);
        let driving = links
            .driver
            .as_ref()
            .is_some_and(|(held, _)| *held == connection);
        let ended = driving.then(|| links.driver.take()).flatten();
        let survivor = driving
            .then(|| {
                links
                    .rpcs
                    .last()
                    .map(|(held, rpc)| (*held, Arc::clone(rpc)))
            })
            .flatten();
        if links.rpcs.is_empty() {
            self.peers.remove(peer.as_bytes());
        }
        if let Some((_, driver)) = ended {
            if self.content.selection.restricted() {
                self.content.selection.clear(peer);
            }
            driver.disconnect();
        }
        if let Some((held, rpc)) = survivor {
            let driver = self.start_driver(peer, rpc).await;
            let links = self.peers.get_mut(peer.as_bytes()).expect(
                "the survivor's peer is still held: this loop is the only one that detaches",
            );
            links.driver = Some((held, driver));
        }
    }

    /// End every loop: the drivers, when their handles drop.
    pub(super) async fn stop(self) {
        let Self {
            peers, mut loops, ..
        } = self;
        drop(peers);
        while let Some(ended) = std::future::poll_fn(|cx| loops.poll_join_next(cx)).await {
            ended.expect("a content loop ended cleanly");
        }
    }
}
