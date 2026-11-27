//! The hive's sync backend, end to end: two hives, each a SQLite file, one pulling from the
//! other with `big_automata`'s real `PeerDriver` and `OutboxHandle` and the real subduction pull.
//!
//! Hive A serves its part store through the real responders (called in process, as
//! `big_automata_iroh` binds them) and its sedimentrees through a subduction node; hive B runs a
//! `PeerDriver` against A's responders, an outbox over its wants table, and a subduction node
//! whose `Storage` and `MinimizedTreeStore` are B's own `SedimentreeStore`. The two subduction
//! nodes are connected by subduction's in-process `ChannelTransport`. Membership is B's own: the
//! tests stand in for the group-part worker by adding it.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use big_automata::ObjKey;
use big_automata::PeerKey;
use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::durable_outbox::DriverConfig as OutboxConfig;
use big_automata::durable_outbox::HeldConfig;
use big_automata::durable_outbox::OutboxHandle;
use big_automata::long_poll::RuntimeTimer;
use big_automata::okv::Selector;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::ObjPayload;
use big_automata::part_store::PartStoreWrite;
use big_automata::replay::responder::Responder;
use big_automata::replay::server::ReplayServer;
use big_automata::replay::wire::CloseSession;
use big_automata::replay::wire::PageSession;
use big_automata::replay::wire::SessionError;
use big_automata::replay::wire::SessionPage;
use big_automata::replay::wire::SessionUpdated;
use big_automata::replay::wire::UpdateSession;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::sync::rpc::BigSyncRpcClient;
use big_automata::sync::rpc::BigSyncRpcResult;
use big_automata::sync::rpc::bucket::BucketsError;
use big_automata::sync::rpc::bucket::GetChangedBucketsRequest;
use big_automata::sync::rpc::bucket::GetChangedBucketsResponse;
use big_automata::sync::rpc::bucket::LeafBucketsRequest;
use big_automata::sync::rpc::bucket::LeafBucketsResponse;
use big_automata::sync::rpc::responder::RpcResponder;
use big_automata::sync::rpc::summary::PartSummariesError;
use big_automata::sync::rpc::summary::PartSummariesRequest;
use big_automata::sync::rpc::summary::PartSummariesResponse;
use big_automata_sqlite::SqliteOkv;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePeerCursors;
use future_form::Sendable;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;
use subduction_core::authenticated::Authenticated;
use subduction_core::authenticated::Direction;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::connection::test_utils::InstantTimeout;
use subduction_core::connection::test_utils::TokioSpawn;
use subduction_core::effects::config::Config;
use subduction_core::handler::sync::SyncHandler;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::peer::session::TEST_LOCAL;
use subduction_core::policy::open::OpenPolicy;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::signer::memory::MemorySigner;
use tokio::task::JoinHandle;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use super::Documents;
use super::HiveSync;
use super::Pull;
use super::SubductionPull;
use crate::executor::Frontier;
use crate::executor::suite::doc_key;
use crate::executor::suite::doc_obj;
use crate::executor::suite::file_db;
use crate::executor::suite::frontier_obj;
use crate::executor::suite::group;
use crate::executor::suite::head;
use crate::executor::suite::tree;
use crate::sedimentree::Mutation;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::suite::pooled;
use crate::sedimentree::suite::seal_commit;
use crate::translate::DocNames;

type Store = SedimentreeStore<Database, CountLeadingZeroBytes>;
type Cfg = Config<Store, OpenPolicy, MemorySigner, InstantTimeout, TokioSpawn, Store>;
type Conn = MessageTransport<ChannelTransport>;
type Node = Subduction<
    'static,
    Sendable,
    Cfg,
    Conn,
    SyncHandler<Sendable, Cfg, Conn, CountLeadingZeroBytes>,
    CountLeadingZeroBytes,
>;

/// The peer key of subduction peer `id`: the same 32 bytes, so a `PeerKey` names a session.
fn peer_key(id: PeerId) -> PeerKey {
    PeerKey::new(id.as_bytes())
}

/// The session that reaches `peer`: its subduction identity as remote, our test principal as
/// local.
fn session_of(peer: &PeerKey) -> Option<Session> {
    let id: [u8; 32] = peer.as_bytes().try_into().expect("a peer key is 32 bytes");
    Some(Session::new(PeerId::new(id), TEST_LOCAL))
}

/// The documents both hives know: document `n` has the names the executor suite gives it.
#[derive(Clone)]
struct Docs(Vec<u8>);

fn names(doc: u8) -> DocNames {
    DocNames {
        tree: tree(doc),
        keyhive: doc_key(doc),
        frontier: frontier_obj(doc),
        object: doc_obj(doc),
    }
}

impl Documents for Docs {
    fn by_frontier(&self, frontier: &ObjKey) -> Option<DocNames> {
        self.0
            .iter()
            .map(|doc| names(*doc))
            .find(|names| names.frontier == *frontier)
    }
}

/// The real pull, with what the outbox asked of it written down, and a number of failures to
/// inject first (the provider being down).
#[derive(Clone)]
struct Probe {
    inner: Arc<SubductionPull<Node, SessionOf>>,
    calls: Arc<Mutex<Vec<(PeerKey, SedimentreeId)>>>,
    fail_next: Arc<AtomicUsize>,
}

impl Pull for Probe {
    async fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> Res<()> {
        self.calls.lock().unwrap().push((peer.clone(), tree));
        if self
            .fail_next
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            eyre::bail!("the provider is down");
        }
        self.inner.pull(peer, tree).await
    }
}

/// A hive's serving half, which a peer's driver calls in process.
struct Serving {
    store: SqlitePartStore<Database>,
    rpc: RpcResponder<SqlitePartStore<Database>>,
    server: Mutex<ReplayServer>,
}

/// A driver's connection to a hive: the real responders, called in process, as `reader`.
#[derive(Clone)]
struct Wire {
    serving: Arc<Serving>,
    reader: PeerKey,
}

impl BigSyncRpcClient for Wire {
    async fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>> {
        Ok(self
            .serving
            .rpc
            .part_summaries(&self.reader, req)
            .await
            .expect("store"))
    }

    async fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BigSyncRpcResult<Result<SessionUpdated, SessionError>> {
        let mut responder = Responder::new(self.serving.store.clone(), RuntimeTimer);
        let admits = responder
            .admission(&self.reader, &req)
            .await
            .expect("store");
        Ok(self.serving.server.lock().unwrap().update(
            &self.reader,
            &req,
            web_time::Instant::now(),
            admits,
        ))
    }

    async fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BigSyncRpcResult<Result<SessionPage, SessionError>> {
        let mut responder = Responder::new(self.serving.store.clone(), RuntimeTimer);
        Ok(responder
            .page(&self.reader, |round| {
                self.serving.server.lock().unwrap().resolve_round(
                    &self.reader,
                    &req,
                    web_time::Instant::now(),
                    round,
                )
            })
            .await
            .expect("store")
            .cloned())
    }

    async fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BigSyncRpcResult<Result<(), SessionError>> {
        self.serving
            .server
            .lock()
            .unwrap()
            .close(&self.reader, &req);
        Ok(Ok(()))
    }

    async fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>> {
        Ok(self
            .serving
            .rpc
            .changed_buckets(&self.reader, req)
            .await
            .expect("store"))
    }

    async fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>> {
        Ok(self
            .serving
            .rpc
            .leaf_buckets(&self.reader, req)
            .await
            .expect("store"))
    }
}

type SessionOf = fn(&PeerKey) -> Option<Session>;
type HiveBackend = HiveSync<Database, Probe, Docs>;

/// One hive: a SQLite file holding the sedimentrees, the part store, the wants and the cursors,
/// a subduction node over the same file, and the sync drivers.
struct Hive {
    path: PathBuf,
    peer_id: PeerId,
    key: PeerKey,
    db: Database,
    trees: Store,
    parts: SqlitePartStore<Database>,
    node: Arc<Node>,
    sync: HiveBackend,
    probe: Probe,
    serving: Arc<Serving>,
    outbox: OutboxHandle,
    /// Every loop this hive runs: a finished one is a crash.
    tasks: Vec<JoinHandle<()>>,
    drivers: Vec<PeerDriver<Wire>>,
}

impl Drop for Hive {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

const DOCS: [u8; 5] = [1, 2, 3, 4, 5];

impl Hive {
    /// Open (or reopen) the hive whose file is `path`, as subduction peer `seed`.
    async fn open(path: PathBuf, seed: u8) -> Self {
        let db = file_db(&path).await;
        let trees = SedimentreeStore::new(db.clone(), CountLeadingZeroBytes);
        let parts = SqlitePartStore::open(db.clone(), Arc::new(web_time::Instant::now))
            .await
            .unwrap();
        let signer = MemorySigner::from_bytes(&[seed; 32]);
        let peer_id = PeerId::from(signer.verifying_key());
        let (node, _handler, listener, manager) = SubductionBuilder::new()
            .signer(signer)
            .storage(trees.clone(), Arc::new(OpenPolicy))
            .minimized_tree_store(trees.clone())
            .spawner(TokioSpawn)
            .timer(InstantTimeout)
            .build::<Sendable, Conn>();
        let probe = Probe {
            inner: Arc::new(SubductionPull::new(
                Arc::clone(&node),
                session_of as SessionOf,
            )),
            calls: Arc::default(),
            fail_next: Arc::default(),
        };
        let sync = HiveSync::open(
            parts.clone(),
            probe.clone(),
            Docs(DOCS.to_vec()),
            HeldConfig::default(),
            Arc::new(|| {
                u64::try_from(
                    web_time::SystemTime::now()
                        .duration_since(web_time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis(),
                )
                .unwrap()
            }),
        )
        .await
        .unwrap();
        let mut outbox_config = OutboxConfig::new("hive");
        outbox_config.outbox.min_backoff = Duration::from_millis(10);
        outbox_config.outbox.max_backoff = Duration::from_millis(50);
        let (outbox, outbox_loop) = OutboxHandle::start(
            outbox_config,
            Arc::new(web_time::Instant::now),
            sync.wants_store(),
            sync.clone(),
        );
        let tasks = vec![
            tokio::spawn(async move {
                listener.await.unwrap();
            }),
            tokio::spawn(async move {
                manager.await.unwrap();
            }),
            tokio::spawn(outbox_loop),
        ];
        Self {
            path,
            peer_id,
            key: peer_key(peer_id),
            serving: Arc::new(Serving {
                rpc: RpcResponder::new(parts.clone()),
                store: parts.clone(),
                server: Mutex::default(),
            }),
            db,
            trees,
            parts,
            node,
            sync,
            probe,
            outbox,
            tasks,
            drivers: vec![],
        }
    }

    /// Connect the subduction nodes of two hives, `dialer` having dialed.
    async fn dial(dialer: &Self, target: &Self) {
        let (out, inbound) = ChannelTransport::pair();
        dialer
            .node
            .add_connection(Authenticated::new_for_test(
                MessageTransport::new(out),
                target.peer_id,
                Direction::Dialed,
            ))
            .await
            .unwrap();
        target
            .node
            .add_connection(Authenticated::new_for_test(
                MessageTransport::new(inbound),
                dialer.peer_id,
                Direction::Accepted,
            ))
            .await
            .unwrap();
    }

    /// Run a `PeerDriver` pulling the group part from `source` (whose subduction node this hive
    /// must be [`dial`](Self::dial)ed to), and connect the outbox to it.
    async fn follow(&mut self, source: &Self) {
        let (driver, driver_loop) = PeerDriver::start(
            DriverConfig::new(source.key.clone(), "hive"),
            Arc::new(web_time::Instant::now),
            Facts::new(),
            self.sync.peer(source.key.clone()),
            SqlitePeerCursors::new(self.db.clone()),
            self.parts.clone(),
        );
        self.tasks.push(tokio::spawn(driver_loop));
        driver.connect(Wire {
            serving: Arc::clone(&source.serving),
            reader: self.key.clone(),
        });
        driver
            .update_routes(RouteUpdate {
                added_parts: vec![group()],
                ..RouteUpdate::default()
            })
            .await;
        self.outbox.peer_connected(source.key.clone());
        self.drivers.push(driver);
    }

    /// Commit `doc`'s commits `chain` (a chain of heads, each the parent of the next) to the
    /// tree, then publish the frontier at `chain`'s last head, readable by `reader`.
    async fn publish(&self, doc: u8, chain: &[u8], reader: &PeerKey) {
        let tree_id = tree(doc);
        let mut commits = vec![];
        let mut parent = BTreeSet::new();
        for &n in chain {
            let head = pooled(n);
            commits.push(seal_commit(tree_id, head, parent, n, None).await);
            parent = BTreeSet::from([head]);
        }
        self.trees
            .apply(
                tree_id,
                Mutation::Save {
                    commits,
                    fragments: vec![],
                },
            )
            .await
            .unwrap();
        let frontier = Frontier {
            heads: vec![head(*chain.last().unwrap())],
            rev: self.trees.latest_rev().await.unwrap(),
        };
        self.publish_payload(doc, frontier.to_payload(), reader)
            .await;
    }

    /// Publish `payload` as `doc`'s frontier object, in the group, readable by `reader`. A
    /// payload that is no `Frontier` is what a misbehaving peer would serve.
    async fn publish_payload(&self, doc: u8, payload: ObjPayload, reader: &PeerKey) {
        let mut tx = self.parts.begin().await.unwrap();
        self.parts.ensure_parts(&mut tx, &[group()]).await.unwrap();
        self.parts
            .grant_access(&mut tx, &[(group(), reader.clone(), AccessLevel::Read)])
            .await
            .unwrap();
        self.parts
            .set_payloads(&mut tx, vec![(frontier_obj(doc), payload)])
            .await
            .unwrap();
        self.parts
            .add_members(&mut tx, &[(frontier_obj(doc), group())])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    /// The membership source says `doc`'s object is now in the group: the add and the release of
    /// the want held for it are one transaction.
    async fn member_added(&self, doc: u8) {
        let mut tx = self.parts.begin().await.unwrap();
        self.parts
            .add_members(&mut tx, &[(doc_obj(doc), group())])
            .await
            .unwrap();
        self.sync
            .release_in(&mut tx, &names(doc), &group())
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    /// The commit heads `doc`'s tree holds.
    async fn heads(&self, doc: u8) -> BTreeSet<CommitId> {
        self.trees
            .unseen(tree(doc), &BTreeSet::new(), &BTreeSet::new())
            .await
            .unwrap()
            .commits
            .iter()
            .map(|commit| commit.payload().head())
            .collect()
    }

    /// How many live rows an okv table of this hive holds.
    async fn live(table: &SqliteOkv<Database>) -> usize {
        let latest = table.latest_rev().await.unwrap();
        if latest == 0 {
            return 0;
        }
        let mut page = Page::default();
        let limits = Limits {
            max_entries: NonZeroUsize::MAX,
            max_bytes: None,
        };
        table
            .read(&Selector::All, 0, latest, limits, &mut page)
            .await
            .unwrap();
        page.entries
            .iter()
            .filter(|entry| entry.value.is_some())
            .count()
    }

    async fn wants(&self) -> usize {
        Self::live(&self.sync.wants_store()).await
    }

    async fn held(&self) -> usize {
        Self::live(&self.sync.held_store()).await
    }

    /// Poll until `cond` holds. A loop of the hive that ended is a crash, so it fails the test
    /// instead of leaving it to hang.
    async fn until<F: Future<Output = bool>>(&self, mut cond: impl FnMut() -> F) {
        while !cond().await {
            for task in &self.tasks {
                assert!(!task.is_finished(), "a loop of the hive ended");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn pulls(&self) -> usize {
        self.probe.calls.lock().unwrap().len()
    }
}

/// Two hives on files of `dir`, B dialed to A, and A's own key and B's.
async fn two_hives(dir: &tempfile::TempDir) -> (Hive, Hive) {
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    let b = Hive::open(dir.path().join("b.sqlite"), 2).await;
    Hive::dial(&b, &a).await;
    (a, b)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_frontier_change_on_a_becomes_a_want_on_b_and_a_pull_of_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    // B is a member of the document: the group-part worker has added it.
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(a.heads(1).await.len(), 2);
    assert_eq!(b.held().await, 0);
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(1))],
        "one pull, of the document's tree, from the advertiser"
    );
    // The pull went through the hive's store: the tree has a revision and shows in B's feed.
    assert!(b.trees.latest_rev().await.unwrap() > 0);

    // A newer frontier is a new identity: it is pulled again, and brings only what is new.
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.heads(1).await.len(), 3);
    assert_eq!(b.pulls(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_landed_want_is_not_fetched_again_after_b_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    let path = b.path.clone();
    drop(b);

    let mut b = Hive::open(path, 2).await;
    Hive::dial(&b, &a).await;
    assert_eq!(b.wants().await, 0, "the landing was durable");
    assert_eq!(b.heads(1).await, a.heads(1).await, "and so was the content");
    b.follow(&a).await;
    // A second document is the witness that the restarted hive's outbox is live: it is pulled,
    // and the first is not.
    b.member_added(2).await;
    a.publish(2, &[0], &b.key).await;
    b.until(async || b.heads(2).await == a.heads(2).await && b.wants().await == 0)
        .await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(2))],
        "only the second document was pulled after the restart"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_want_survives_its_provider_being_down_and_is_pulled_when_it_is_up() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.probe.fail_next.store(3, Ordering::SeqCst);
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.pulls(), 4, "three failures, then the pull that landed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notification_of_a_document_b_is_not_a_member_of_is_held_until_membership_arrives() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    // The notification is parked, not fetched and not failed.
    b.until(async || b.held().await == 1).await;
    assert_eq!(b.wants().await, 0);
    assert_eq!(b.pulls(), 0);
    assert!(b.heads(1).await.is_empty());

    // The membership arrives; the want is released in its transaction and fetched from the peer
    // that advertised it.
    b.member_added(1).await;
    assert_eq!(b.held().await, 0);
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(1))]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_want_that_names_no_part_of_the_membership_is_not_released() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;
    b.until(async || b.held().await == 1).await;

    // A membership of another document, or of another part, releases nothing.
    let mut tx = b.parts.begin().await.unwrap();
    assert!(
        !b.sync
            .release_in(&mut tx, &names(2), &group())
            .await
            .unwrap()
    );
    assert!(
        !b.sync
            .release_in(&mut tx, &names(1), &big_automata::PartKey::new(b"other"))
            .await
            .unwrap()
    );
    tx.rollback().await.unwrap();
    assert_eq!(b.held().await, 1);
    assert_eq!(b.pulls(), 0);
}

/// A frontier payload a well-behaved peer never serves, one shape per `n`.
fn malformed_payload(n: usize) -> ObjPayload {
    match n % 4 {
        0 => serde_json::json!({ "rev": 1 }),
        1 => serde_json::json!({ "heads": "not an array" }),
        2 => serde_json::json!({ "heads": [head(1).to_string(), 5] }),
        _ => serde_json::Value::Null,
    }
}

/// `malformed` entries that are not frontiers, in the same replay as one good frontier: the
/// good want is recorded and pulled, the bad ones are settled and counted, and the part's
/// cursor moved past all of them, which a later frontier change shows.
async fn malformed_entries_do_not_wedge_the_part(malformed: usize) {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    // Documents 2.. are the malformed ones: only their frontier rows exist, with no tree.
    for n in 0..malformed {
        a.publish_payload(2 + u8::try_from(n).unwrap(), malformed_payload(n), &b.key)
            .await;
    }
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.sync.rejected_payloads(), malformed as u64);
    assert_eq!(b.held().await, 0, "a rejected entry is not held either");

    // The cursor passed every entry: a later change is replayed and pulled.
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.heads(1).await.len(), 3);
    assert_eq!(
        b.sync.rejected_payloads(),
        malformed as u64,
        "a settled entry is not replayed"
    );
    assert!(
        b.probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .all(|(_, tree_id)| *tree_id == tree(1)),
        "only the good document was pulled"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_malformed_entry_changes_nothing() {
    malformed_entries_do_not_wedge_the_part(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_malformed_entry_does_not_wedge_the_part_or_drop_the_good_entry() {
    malformed_entries_do_not_wedge_the_part(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_malformed_entries_of_every_shape_do_not_wedge_the_part() {
    malformed_entries_do_not_wedge_the_part(4).await;
}
