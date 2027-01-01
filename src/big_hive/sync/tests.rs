//! The hive's sync backend, end to end: two hives, each a SQLite file, one pulling from the
//! other with `big_automata`'s real `PeerDriver` (which schedules the fetches) and the real
//! subduction pull.
//!
//! Hive A serves its part store through the real responders (called in process, as
//! `big_automata_rpc` binds them) and its sedimentrees through a subduction node; hive B runs a
//! `PeerDriver` against A's responders and a subduction node
//! whose `Storage` and `MinimizedTreeStore` are B's own `SedimentreeStore`. The two subduction
//! nodes are connected by subduction's in-process `ChannelTransport`. Membership is B's own: the
//! tests stand in for the group-part worker by adding it.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::ObjJob;
use big_automata::driver::PeerCursors;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata::long_poll::RuntimeTimer;
use big_automata::part_store::PartStoreServe as _;
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::RevSource;
use big_automata::sync::PeerCursor;
use big_automata::sync::rpc::in_process::InProcessClient;
use big_automata::sync::rpc::in_process::InProcessServer;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_rpc_core::part::PartSummary;
use big_automata_sqlite::SqlitePartStore;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::delegation;
use keyline::test_utils::id;
use keyline::test_utils::revocation;
use keyline::test_utils::signed;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::Database;
use subduction_core::authenticated::Authenticated;
use subduction_core::authenticated::Direction;
use subduction_core::connection::test_utils::ChannelTransport;
use subduction_core::connection::test_utils::TokioSpawn;
use subduction_core::effects::config::Config;
use subduction_core::handler::sync::SyncHandler;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::peer::session::TEST_LOCAL;
use subduction_core::policy::storage::StoragePolicy;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::signer::memory::MemorySigner;
use tokio::task::JoinHandle;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use super::Documents;
use super::Entitlement;
use super::HiveSync;
use super::KeylinePolicy;
use super::NotServed;
use super::Pull;
use super::Reconcile;
use super::Refusal;
use super::SubductionPull;
use super::SyncRefusal;
use super::Timer;
use crate::HIVE_DOCS;
use crate::HivePartStore;
use crate::coordinator::DocId;
use crate::declared::PartitionState;
use crate::executor::suite::doc_key;
use crate::executor::suite::doc_obj;
use crate::executor::suite::file_db;
use crate::executor::suite::frontier_obj;
use crate::executor::suite::head;
use crate::executor::suite::tree;
use crate::sedimentree::Mutation;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::suite::pooled;
use crate::sedimentree::suite::seal_commit;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::DocNames;

type Store = SedimentreeStore<Database, CountLeadingZeroBytes>;
type HiveKeyline = SqliteKeyline<(), Database>;
type Cfg = Config<Store, KeylinePolicy<HiveKeyline, Docs>, MemorySigner, Timer, TokioSpawn, Store>;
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
///
/// `.1` is what our own Keyline says of our standing (the node's policy is a test's own, so the
/// cell stands for it), and `.2` counts how often a refusal was classified by it.
#[derive(Clone)]
struct Docs(Vec<u8>, Arc<Mutex<Entitlement>>, Arc<AtomicUsize>);

impl Docs {
    /// Every document of [`DOCS`], with our Keyline granting us access.
    fn open() -> Self {
        Self(
            DOCS.to_vec(),
            Arc::new(Mutex::new(Entitlement::Entitled)),
            Arc::default(),
        )
    }
}

/// Keyhive rounds that complete (or do not), and count themselves.
#[derive(Clone)]
struct Rounds(Arc<AtomicUsize>, Arc<std::sync::atomic::AtomicBool>);

impl Rounds {
    fn completing() -> Self {
        Self(Arc::default(), Arc::new(true.into()))
    }
}

impl Reconcile for Rounds {
    async fn reconcile(&self, _: &PeerKey) -> bool {
        self.0.fetch_add(1, Ordering::SeqCst);
        self.1.load(Ordering::SeqCst)
    }
}

fn names(doc: u8) -> DocNames {
    DocNames {
        tree: tree(doc),
        keyhive: doc_key(doc),
        frontier: frontier_obj(doc),
        object: doc_obj(doc),
    }
}

impl Documents for Docs {
    fn by_object(&self, object: &ObjKey) -> Option<DocNames> {
        self.0
            .iter()
            .map(|doc| names(*doc))
            .find(|names| names.object == *object)
    }

    async fn register(&self, _: &DocNames) {}

    type Lent = ();

    fn lend(&self, _: &DocNames) {}

    async fn entitlement(&self, _: &DocNames, _: &PeerKey) -> Entitlement {
        self.2.fetch_add(1, Ordering::SeqCst);
        *self.1.lock().unwrap()
    }

    async fn local_state(&self, _: &DocNames, _: &PeerKey, _: &PeerKey) -> String {
        self.2.fetch_add(1, Ordering::SeqCst);
        "the fake Keyline".to_owned()
    }
}

impl Directory for Docs {
    fn names(&self, doc: DocId) -> DocNames {
        names(u8::try_from(doc).expect("a test document is a byte"))
    }

    fn document_of(&self, tree_id: SedimentreeId) -> Option<DocumentId> {
        self.0
            .iter()
            .find(|doc| tree(**doc) == tree_id)
            .map(|doc| doc_key(*doc))
    }

    fn doc_of(&self, tree_id: SedimentreeId) -> Option<DocId> {
        self.0
            .iter()
            .find(|doc| tree(**doc) == tree_id)
            .map(|doc| DocId::from(*doc))
    }
}

/// The real pull, with what the driver asked of it written down, and failures to inject (the
/// provider being down): the next `fail_next` pulls, and every pull of `fail_tree`.
#[derive(Clone)]
struct Probe {
    inner: Arc<SubductionPull<Node, SessionOf, Store>>,
    calls: Arc<Mutex<Vec<(PeerKey, SedimentreeId)>>>,
    fail_next: Arc<AtomicUsize>,
    fail_tree: Arc<Mutex<Option<SedimentreeId>>>,
}

impl Pull for Probe {
    async fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> Res<()> {
        self.calls.lock().unwrap().push((peer.clone(), tree));
        if *self.fail_tree.lock().unwrap() == Some(tree) {
            eyre::bail!("the provider is down for this tree");
        }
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

    async fn holds(&self, tree: SedimentreeId, heads: &[CommitId]) -> bool {
        self.inner.holds(tree, heads).await
    }
}

/// A hive's serving half, which a peer's driver calls in process: the real responders over the
/// hive's part store.
type Serving = InProcessServer<SqlitePartStore<Database>, RuntimeTimer>;

/// A driver's connection to a hive's serving half.
type Wire = InProcessClient<SqlitePartStore<Database>, RuntimeTimer>;

type SessionOf = fn(&PeerKey) -> Option<Session>;
type HiveBackend = HiveSync<Probe, Docs, Rounds>;

/// One hive: a SQLite file holding the sedimentrees, the part store and the cursors,
/// a subduction node over the same file, and the sync drivers.
struct Hive {
    path: PathBuf,
    peer_id: PeerId,
    key: PeerKey,
    keyline: HiveKeyline,
    trees: Store,
    parts: HivePartStore<Database>,
    node: Arc<Node>,
    sync: HiveBackend,
    probe: Probe,
    /// What this hive's own Keyline says of its standing ([`Docs`]).
    standing: Arc<Mutex<Entitlement>>,
    /// How often this hive's fetches classified a refusal by it ([`Docs`]).
    asked: Arc<AtomicUsize>,
    /// The keyhive rounds this hive's fetches asked for.
    rounds: Rounds,
    serving: Arc<Serving>,
    /// Every loop this hive runs: a finished one is a crash.
    tasks: Vec<JoinHandle<()>>,
    drivers: Vec<PeerDriver<Wire>>,
    /// What this hive's drivers say of their parts: synced or not.
    facts: Facts,
}

impl Drop for Hive {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

const DOCS: [u8; 5] = [1, 2, 3, 4, 5];

/// What a member holds: enough to read, above the `Relay` that fetching needs.
const POWER: Power = Power::Read;

/// The key that is a document in Keyline: only it can delegate over itself, so it issues every
/// grant. It is `executor::suite::doc_key`, which is `id(doc + 100)`.
fn doc_issuer(doc: u8) -> Identifier {
    id(doc.wrapping_add(100))
}

/// The principal whose part the hives publish their trees in: a declared partition, over which a
/// reader holds standing.
fn group_id() -> Identifier {
    id(200)
}

/// The part of [`group_id`].
fn group() -> PartKey {
    PartKey::new(&group_id().to_bytes())
}

impl Hive {
    /// Open (or reopen) the hive whose file is `path`, as subduction peer `seed`.
    async fn open(path: PathBuf, seed: u8) -> Self {
        let db = file_db(&path).await;
        let trees = SedimentreeStore::new(db.clone(), CountLeadingZeroBytes, |_| None);
        let keyline = HiveKeyline::new(db.clone());
        // a node serves a document only if its own individual holds standing over it
        // ([`KeylinePolicy`]), so every hive reads the documents of the test
        let own = DOCS
            .iter()
            .map(|doc| {
                signed(delegation(
                    doc_issuer(*doc),
                    id(seed),
                    doc_issuer(*doc),
                    POWER,
                ))
            })
            .collect();
        Keyline::<Sendable>::insert(&keyline, own).await.unwrap();
        let parts = crate::declared::open_parts(
            db.clone(),
            Arc::new(web_time::Instant::now),
            big_automata::kit::Rng::os(),
        )
        .await
        .unwrap();
        let signer = MemorySigner::from_bytes(&[seed; 32]);
        let peer_id = PeerId::from(signer.verifying_key());
        let (node, _handler, listener, manager) = SubductionBuilder::new()
            .signer(signer)
            .storage(
                trees.clone(),
                Arc::new(KeylinePolicy::new(keyline.clone(), Docs::open(), id(seed))),
            )
            .minimized_tree_store(trees.clone())
            .spawner(TokioSpawn)
            .timer(Timer)
            .build::<Sendable, Conn>();
        let docs = Docs::open();
        let (standing, asked) = (Arc::clone(&docs.1), Arc::clone(&docs.2));
        let rounds = Rounds::completing();
        let probe = Probe {
            inner: Arc::new(SubductionPull::new(
                Arc::clone(&node),
                session_of as SessionOf,
                trees.clone(),
            )),
            calls: Arc::default(),
            fail_next: Arc::default(),
            fail_tree: Arc::default(),
        };
        let sync = HiveSync::new(
            probe.clone(),
            docs,
            rounds.clone(),
            PeerKey::new(peer_id.as_bytes()),
        );
        let tasks = vec![
            tokio::spawn(async move {
                listener.await.unwrap();
            }),
            tokio::spawn(async move {
                manager.await.unwrap();
            }),
        ];
        Self {
            path,
            peer_id,
            key: peer_key(peer_id),
            serving: Arc::new(Serving::new(parts.store().clone(), RuntimeTimer)),
            keyline,
            trees,
            parts,
            node,
            sync,
            probe,
            standing,
            asked,
            rounds,
            tasks,
            drivers: vec![],
            facts: Facts::new(),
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
    /// must be [`dial`](Self::dial)ed to), fetching what it replays.
    async fn follow(&mut self, source: &Self) {
        let mut config = DriverConfig::new(
            self.key.clone(),
            source.key.clone(),
            HIVE_DOCS.clone(),
            "hive",
            big_automata::kit::Rng::os(),
        );
        config.min_backoff = Duration::from_millis(10);
        config.max_backoff = Duration::from_millis(50);
        let (driver, driver_loop) = PeerDriver::start(
            config,
            Arc::new(web_time::Instant::now),
            self.facts.clone(),
            self.sync.peer(source.key.clone()),
            self.parts.peer_cursors(),
            self.parts.clone(),
        );
        self.tasks.push(tokio::spawn(driver_loop));
        driver.connect(Wire::new(
            Arc::clone(&source.serving),
            self.key.clone(),
            Arc::new(web_time::Instant::now),
        ));
        driver
            .update_routes(RouteUpdate {
                added_parts: vec![group()],
                ..RouteUpdate::default()
            })
            .await;
        self.drivers.push(driver);
    }

    /// Commit `doc`'s commits `chain` (a chain of heads, each the parent of the next) to the
    /// tree, with nothing published about it.
    async fn commit_chain(&self, doc: u8, chain: &[u8]) {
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
    }

    /// [`commit_chain`](Self::commit_chain), then publish the tree's heads (the chain's last
    /// head), readable by `reader`.
    async fn publish(&self, doc: u8, chain: &[u8], reader: &PeerKey) {
        self.commit_chain(doc, chain).await;
        // the commit id the chain's last commit has, as `commit_chain` made it: a payload that
        // named other heads would advertise what the tree does not hold
        let heads = serde_json::json!({ "heads": [pooled(*chain.last().unwrap()).to_string()] });
        self.publish_payload(doc, heads, reader).await;
    }

    /// Publish `payload` as `doc`'s tree object's, in the group, readable by `reader`: what the
    /// sedimentree store writes with a tree (its heads). A payload that is no tree's is what a
    /// misbehaving peer would serve.
    async fn publish_payload(&self, doc: u8, payload: ObjPayload, reader: &PeerKey) {
        // The group is a declared partition, and `reader` holds standing over it in this hive's
        // Keyline: what `GroupPartPolicy` judges a peer's read of the part by. The Keyline writes
        // in a transaction of its own, so before this one holds the writer.
        let reader_id = Identifier::from_bytes(reader.as_bytes().try_into().unwrap()).unwrap();
        Keyline::<Sendable>::insert(
            &self.keyline,
            vec![signed(delegation(group_id(), reader_id, group_id(), POWER))],
        )
        .await
        .unwrap();
        let mut tx = self.parts.begin().await.unwrap();
        self.parts.ensure_parts(&mut tx, &[group()]).await.unwrap();
        queries::declare_principal(
            tx.executor(),
            group_id().to_bytes().to_vec(),
            PartitionState::Ready.to_sql(),
            0,
            0,
        )
        .await
        .unwrap();
        self.parts
            .set_payloads(&mut tx, vec![(doc_obj(doc), payload)])
            .await
            .unwrap();
        self.parts
            .add_members(&mut tx, &[(doc_obj(doc), group())])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }

    /// This hive's Keyline learns that the document's own key delegated `power` over it to the
    /// principal of hive `seed` (a hive's principal is its subduction identity, `id(seed)`).
    async fn grant(&self, doc: u8, seed: u8, power: Power) {
        let cert = signed(delegation(
            doc_issuer(doc),
            id(seed),
            doc_issuer(doc),
            power,
        ));
        Keyline::<Sendable>::insert(&self.keyline, vec![cert])
            .await
            .unwrap();
    }

    /// This hive's Keyline learns that the document's own key revoked the `power` it delegated to
    /// hive `seed`.
    async fn revoke(&self, doc: u8, seed: u8, power: Power) {
        let granted = delegation(doc_issuer(doc), id(seed), doc_issuer(doc), power);
        let cert = signed(revocation::<()>(doc_issuer(doc), granted.digest()));
        Keyline::<Sendable>::insert(&self.keyline, vec![cert])
            .await
            .unwrap();
    }

    /// Pull `doc`'s tree from `source` through the real subduction pull, with no outbox.
    async fn pull(&self, source: &Self, doc: u8) -> Res<()> {
        self.probe.pull(&source.key, tree(doc)).await
    }

    /// The membership source says `doc`'s object is now in the group. Only the membership moves:
    /// a notification is a want whether or not the node is a member yet.
    async fn member_added(&self, doc: u8) {
        let mut tx = self.parts.begin().await.unwrap();
        self.parts
            .add_members(&mut tx, &[(doc_obj(doc), group())])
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

    /// The replay cursor of `source`'s group part: how far this hive's driver has passed it. It
    /// moves past a notification only once the notification's fetch finished.
    async fn cursor(&self, source: &Self) -> Option<Rev> {
        self.parts
            .peer_cursors()
            .read(&self.key, &source.key, "hive", &[group()])
            .await
            .unwrap()
            .remove(0)
            .map(|cursor| cursor.rev)
    }

    /// The whole cursor stored for `source`'s group part: the generation it is a position in,
    /// with the rev.
    async fn stored(&self, source: &Self) -> Option<PeerCursor> {
        self.parts
            .peer_cursors()
            .read(&self.key, &source.key, "hive", &[group()])
            .await
            .unwrap()
            .remove(0)
    }

    /// The summary of this hive's group part that `reader` is served.
    async fn summary(&self, reader: &PeerKey) -> PartSummary {
        let [summary] = self
            .parts
            .part_summaries(reader, &[(group(), 0)])
            .await
            .unwrap()
            .try_into()
            .unwrap();
        summary.expect("the part is served to the reader")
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
    // Members of every document, as each hive's Keyline sees it: they serve and accept each
    // other.
    for hive in [&a, &b] {
        for doc in DOCS {
            hive.grant(doc, 1, POWER).await;
            hive.grant(doc, 2, POWER).await;
        }
    }
    Hive::dial(&b, &a).await;
    (a, b)
}

/// A part that A undeclares and declares again is a new life, which B, that was synced with the old
/// one, restarts: B's route is refused while the part is undeclared, B decides again, finds
/// another generation under the cursor it stored, starts the part from 0 and stores the cursor of
/// the new life, under which it pulls what the new life holds. The document the new life no
/// longer holds is no business of the pull: B's membership is B's own, and a removal of it
/// is its own source's to make.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_part_undeclared_and_declared_again_on_a_is_restarted_by_b_under_its_new_generation() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    b.member_added(2).await;
    a.publish(1, &[0, 1], &b.key).await;
    a.publish(2, &[2], &b.key).await;
    b.follow(&a).await;
    b.until(async || {
        if b.heads(1).await != a.heads(1).await || b.heads(2).await != a.heads(2).await {
            return false;
        }
        let latest = a.summary(&b.key).await.latest_cursor;
        b.stored(&a)
            .await
            .is_some_and(|cursor| cursor.rev == latest)
    })
    .await;
    let old = b.stored(&a).await.expect("synced with the old life");
    assert_eq!(old.generation, a.summary(&b.key).await.generation);

    // A undeclares: B's route is refused, and B asks again, with nobody to answer
    crate::declared::write(&a.parts, &[group_id()], None).await;
    b.until(async || b.facts.synced(&a.key, &group()) == Some(false))
        .await;
    assert_eq!(
        b.stored(&a).await,
        Some(old),
        "an unknown part keeps the cursor"
    );

    // A declares it again, as the retirement ends it (no worker runs here): a new life, in
    // which document 2 is gone and document 3 is new
    crate::declared::write(&a.parts, &[group_id()], Some(PartitionState::Ready)).await;
    a.publish(1, &[0, 1], &b.key).await;
    a.publish(3, &[3], &b.key).await;
    b.member_added(3).await;
    let new = a.summary(&b.key).await;
    assert_ne!(
        new.generation, old.generation,
        "a part declared again is a new life"
    );
    b.until(async || b.heads(3).await == a.heads(3).await).await;
    b.until(async || {
        b.stored(&a).await
            == Some(PeerCursor {
                generation: new.generation,
                rev: new.latest_cursor,
            })
    })
    .await;
    b.until(async || b.facts.synced(&a.key, &group()) == Some(true))
        .await;
    assert_eq!(
        b.heads(2).await,
        a.heads(2).await,
        "what B pulled of the old life stays: it is B's own to remove"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_change_on_a_becomes_a_fetch_on_b_and_a_pull_of_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    // B is a member of the document: the group-part worker has added it.
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(a.heads(1).await.len(), 2);
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(1))],
        "one pull, of the document's tree, from the advertiser"
    );
    // The pull went through the hive's store: the tree has a revision and shows in B's feed.
    assert!(b.trees.latest_rev().await.unwrap() > 0);

    // Newer tree heads are a new identity: pulled again, bringing only what is new.
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(b.heads(1).await.len(), 3);
    assert_eq!(b.pulls(), 2);
}

/// A peer advertises heads its tree does not serve yet (its part is ahead of the tree its
/// responder answers from): a pull of it brings what it has, which is not what it advertised, and
/// the fetch fails, holding the part's cursor, and is asked again on the backoff, not settled
/// and forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_stays_until_the_heads_it_advertised_are_held() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.commit_chain(1, &[0]).await;
    a.publish_payload(
        1,
        serde_json::json!({ "heads": [pooled(1).to_string()] }),
        &b.key,
    )
    .await;
    b.follow(&a).await;
    // pulled and found short, again and again: the cursor does not pass the notification
    b.until(async || b.pulls() >= 3).await;
    assert_eq!(
        b.cursor(&a).await,
        None,
        "the heads were not held, so the cursor stays"
    );

    // the tree catches up with the advert, and the retry settles it
    a.commit_chain(1, &[0, 1]).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.cursor(&a).await.is_some())
        .await;
}

/// Held is a commit the tree stores or a fragment's head: a commit that is only referred to (the
/// parent of a child we hold) is still to be fetched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_is_held_without_its_parent_and_its_parent_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let (_, b) = two_hives(&dir).await;
    let tree_id = tree(1);
    let child = seal_commit(tree_id, pooled(1), BTreeSet::from([pooled(0)]), 1, None).await;
    b.trees
        .apply(
            tree_id,
            Mutation::Save {
                commits: vec![child],
                fragments: vec![],
            },
        )
        .await
        .unwrap();
    assert!(b.trees.holds_heads(tree_id, &[pooled(1)]).await.unwrap());
    assert!(
        !b.trees.holds_heads(tree_id, &[pooled(0)]).await.unwrap(),
        "the parent is referred to, not held"
    );
    assert!(
        !b.trees
            .holds_heads(tree_id, &[pooled(1), pooled(0)])
            .await
            .unwrap(),
        "every head must be held"
    );
    assert!(b.trees.holds_heads(tree_id, &[]).await.unwrap());
}

/// The head-equality shortcut (old `sync_obj`): an advert of heads we already hold is settled
/// without a pull, and does not hold the cursor.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_advert_of_heads_we_hold_is_settled_without_a_pull() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    // B holds commit 0 already; A advertises commit 0 (held) as a replay of what B has
    b.commit_chain(1, &[0]).await;
    a.publish(1, &[0], &b.key).await;
    b.follow(&a).await;
    // witness that the notification was taken and settled: a second document is wanted and pulled
    b.member_added(2).await;
    a.publish(2, &[0], &b.key).await;
    b.until(async || b.heads(2).await == a.heads(2).await).await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(2))],
        "the advert of what B holds was no fetch, so only the second document was pulled"
    );
}

/// Holding the advertised head is not holding its history. A advertises `z` of `x -> y -> z`; B
/// stores `x` and `z` and lacks `y` (a push of `y` was lost, or a round served an older tree), so
/// `z` is held, `y` is only referred to, and B cannot read `z`. A subduction round is a set
/// difference over what each side holds and never infers ancestors from a head, so it would bring
/// `y`; the advert must not be settled as held without it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_advert_of_a_head_held_over_a_missing_middle_is_pulled() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1, 2], &b.key).await;
    let tree_id = tree(1);
    let x = seal_commit(tree_id, pooled(0), BTreeSet::new(), 0, None).await;
    let z = seal_commit(tree_id, pooled(2), BTreeSet::from([pooled(1)]), 2, None).await;
    b.trees
        .apply(
            tree_id,
            Mutation::Save {
                commits: vec![x, z],
                fragments: vec![],
            },
        )
        .await
        .unwrap();
    assert!(
        b.trees.holds_heads(tree_id, &[pooled(2)]).await.unwrap(),
        "the head is held, which is the trap"
    );
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(
        b.pulls(),
        1,
        "the advert of a head whose middle is missing is a pull, not a replay of what B holds"
    );
    assert!(b.trees.holds_heads(tree_id, &[pooled(1)]).await.unwrap());
}

/// A holds `[0, 1, 2]` and S advertises `s_chain` to B after A did; S refuses B (its Keyline
/// has never heard of B), which settles S's notification without a retry. B must end holding
/// A's tree, fetched by A's own driver: one peer's refusal or lag does not stand in the way of
/// another's fetch.
async fn a_peer_that_cannot_serve_advertises_after_the_one_that_can(s_chain: &[u8]) {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    let s = Hive::open(dir.path().join("s.sqlite"), 3).await;
    for doc in DOCS {
        s.grant(doc, 3, POWER).await;
    }
    Hive::dial(&b, &s).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1, 2], &b.key).await;
    s.publish(1, s_chain, &b.key).await;

    // no pull is served until both adverts are in
    b.probe.fail_next.store(usize::MAX, Ordering::SeqCst);
    b.follow(&a).await;
    b.until(async || b.pulls() >= 1).await;
    b.follow(&s).await;
    b.until(async || {
        b.probe
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|(peer, _)| *peer == s.key)
    })
    .await;
    b.probe.fail_next.store(0, Ordering::SeqCst);

    // Waited for as it is: a wedge (A's fetch never run) never lands, which is the nextest
    // timeout's failure, not a count of pulls that a landing still in flight could outrun.
    b.until(async || {
        b.heads(1).await.is_superset(&a.heads(1).await) && b.cursor(&a).await.is_some()
    })
    .await;
}

/// Offline transfer, stress seeds 4, 5, 8: a node behind a carrier ended with nothing, because a
/// provider that was behind advertised after the one that holds everything and replaced it. Each
/// peer's driver fetches its own notifications now, so there is nothing to replace. Here S is
/// stale: its head is in A's history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_peer_that_cannot_serve_does_not_stand_in_the_way_of_the_one_that_can() {
    a_peer_that_cannot_serve_advertises_after_the_one_that_can(&[0]).await;
}

/// S has heads A does not (a divergent branch) and refuses B: B's fetch from S settles without
/// holding them, and A's is unaffected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_with_divergent_heads_that_refuses_does_not_wedge_the_one_that_can() {
    a_peer_that_cannot_serve_advertises_after_the_one_that_can(&[7]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetched_notification_is_not_fetched_again_after_b_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;
    b.until(async || b.heads(1).await == a.heads(1).await).await;
    let path = b.path.clone();
    drop(b);

    let mut b = Hive::open(path, 2).await;
    Hive::dial(&b, &a).await;
    assert_eq!(
        b.heads(1).await,
        a.heads(1).await,
        "the content was durable"
    );
    b.follow(&a).await;
    // A second document is the witness that the restarted hive's driver is live: it is pulled,
    // and the first is not (the cursor resumed, and the head-equality shortcut skips what is
    // held).
    b.member_added(2).await;
    a.publish(2, &[0], &b.key).await;
    b.until(async || b.heads(2).await == a.heads(2).await).await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(2))],
        "only the second document was pulled after the restart"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_survives_its_provider_being_down_and_is_retried_when_it_is_up() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.probe.fail_next.store(3, Ordering::SeqCst);
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(b.pulls(), 4, "three failures, then the pull that landed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_notification_of_a_document_b_is_not_a_member_of_is_fetched_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    // The notification is fetched before B's own membership exists: B's keyhive has not caught
    // up, and nothing waits for it.
    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(1))]
    );

    // The membership arrives later and fetches nothing more: it only moves the membership.
    b.member_added(1).await;
    assert_eq!(b.pulls(), 1);
}

/// The local-Keyline short-circuit is subduction's own policy (old `sync_obj`, "good old failure
/// and backoff"): when OUR Keyline has not yet heard of the standing a pull needs (the race with
/// our keyhive's pull of the grant), the pull is denied locally before it discloses anything,
/// nothing is stored, the fetch fails, holds the cursor, and is retried on the backoff until our
/// Keyline catches up. A local denial is its own refusal kind: it needs no keyhive round and no
/// classification, and it logs what our Keyline holds (old `native.rs:1489`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fetch_our_own_keyline_withholds_stores_nothing_and_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    let mut b = Hive::open(dir.path().join("b.sqlite"), 2).await;
    for doc in DOCS {
        a.grant(doc, 1, POWER).await;
        a.grant(doc, 2, POWER).await;
        // B's Keyline has heard of B and not yet of A's standing over the document
        b.grant(doc, 2, POWER).await;
    }
    b.member_added(1).await;
    Hive::dial(&b, &a).await;
    a.publish(1, &[0, 1], &b.key).await;
    // (it has no delegation to B over the document yet)
    *b.standing.lock().unwrap() = Entitlement::Unknown;
    b.follow(&a).await;

    b.until(async || b.asked.load(Ordering::SeqCst) >= 3).await;
    assert!(b.pulls() >= 3, "each retry pulled");
    assert_eq!(
        b.rounds.0.load(Ordering::SeqCst),
        0,
        "and asked no keyhive round: it was our own policy that denied it"
    );
    // A denied attempt costs our policy's read, not a load of the tree it would have asked
    // about: the retries of a part of many documents (every one of them denied until our Keyline
    // hears of the grant) were over half the leases of a sync while each took four more for the
    // tree (the policy is asked ahead of it now, in subduction's `sync_peer`).
    let (attempts, reads) = (
        b.asked.load(Ordering::SeqCst),
        sqlite_rs::INSTR_SQL[1].load(Ordering::Relaxed),
    );
    b.until(async || b.asked.load(Ordering::SeqCst) >= attempts + 10)
        .await;
    let attempted = b.asked.load(Ordering::SeqCst) - attempts;
    let spent = sqlite_rs::INSTR_SQL[1].load(Ordering::Relaxed) - reads;
    assert!(
        spent <= 4 * attempted as u64,
        "{spent} read leases for {attempted} denied attempts"
    );
    assert_eq!(b.trees.latest_rev().await.unwrap(), 0, "nothing was stored");
    assert_eq!(b.cursor(&a).await, None, "the cursor waits for B's Keyline");
    assert!(b.heads(1).await.is_empty());

    // B's Keyline catches up: the retry is served
    b.grant(1, 1, POWER).await;
    *b.standing.lock().unwrap() = Entitlement::Entitled;
    b.until(async || b.heads(1).await == a.heads(1).await && b.cursor(&a).await.is_some())
        .await;
}

/// A pull that was not served is classified as old `sync_obj` classified a remote `Unauthorized`
/// (`big_repo/backend.rs:168-290`): after a keyhive round with the provider, by what OUR Keyline
/// says of our standing. Only a revocation it processed settles the notification; a grant it has
/// not heard of, or one it holds that the provider does not honour, is a failure to retry, as is
/// a round that did not complete. Classifying only **after** the pull is safe because a grant
/// that lands meanwhile can only move `Unknown` to `Entitled`, which retries too: it was
/// classified before and after the pull in the first design, and a grant landing in between
/// dropped the notification for good (the "never read" failures of that run).
#[tokio::test]
async fn a_refused_fetch_is_classified_by_our_keyline_after_a_keyhive_round() {
    struct Refusing(Arc<AtomicUsize>, SyncRefusal);
    impl Pull for Refusing {
        async fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> Res<()> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Err(NotServed {
                session: session_of(peer).unwrap(),
                tree,
                why: self.1,
            }
            .into())
        }

        async fn holds(&self, _: SedimentreeId, _: &[CommitId]) -> bool {
            true
        }
    }

    let pulls = Arc::new(AtomicUsize::new(0));
    let docs = Docs::open();
    let rounds = Rounds::completing();
    let backend_for = |why| {
        HiveSync::new(
            Refusing(Arc::clone(&pulls), why),
            docs.clone(),
            rounds.clone(),
            PeerKey::new(&[2; 32]),
        )
        .peer(PeerKey::new(&[1; 32]))
    };
    let backend = backend_for(SyncRefusal::RemoteUnauthorized);
    let classify = async |entitlement| {
        *docs.1.lock().unwrap() = entitlement;
        backend.fetch(add_job(1)).await
    };

    let error = classify(Entitlement::Unknown).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref(), Some(Refusal::Unknown { .. })),
        "{error:?}"
    );
    let error = classify(Entitlement::Entitled).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref(), Some(Refusal::Entitled { .. })),
        "{error:?}"
    );
    // a processed revocation: the provider's refusal is final for this notification
    classify(Entitlement::Revoked).await.unwrap();
    // a round that did not complete cannot classify anything
    rounds.1.store(false, Ordering::SeqCst);
    let error = classify(Entitlement::Revoked).await.unwrap_err();
    assert!(
        matches!(error.downcast_ref(), Some(Refusal::Unreconciled { .. })),
        "{error:?}"
    );

    assert_eq!(pulls.load(Ordering::SeqCst), 4);
    assert_eq!(rounds.0.load(Ordering::SeqCst), 4, "one round per refusal");
    assert_eq!(
        docs.2.load(Ordering::SeqCst),
        3,
        "and the Keyline is asked only after a round that completed"
    );

    // The other two refusals are errors whatever our Keyline says, retried, and need no round
    // (old `native.rs:1489`, `backend.rs:299-311` and `:165`): our own policy's denial, with a
    // line of what our Keyline holds; the peer's `NotFound`.
    for entitlement in [Entitlement::Revoked, Entitlement::Unknown] {
        *docs.1.lock().unwrap() = entitlement;
        let before = (
            rounds.0.load(Ordering::SeqCst),
            docs.2.load(Ordering::SeqCst),
        );
        let local = backend_for(SyncRefusal::LocalPolicy)
            .fetch(add_job(1))
            .await
            .unwrap_err();
        let Some(Refusal::LocalPolicy { local_state, .. }) = local.downcast_ref() else {
            panic!("a local denial is a retry: {local:?}");
        };
        assert_eq!(local_state, "the fake Keyline");
        let missing = backend_for(SyncRefusal::RemoteNotFound)
            .fetch(add_job(1))
            .await
            .unwrap_err();
        assert!(
            matches!(missing.downcast_ref(), Some(Refusal::RemoteNotFound { .. })),
            "{missing:?}"
        );
        assert_eq!(
            before.0,
            rounds.0.load(Ordering::SeqCst),
            "neither asks a keyhive round"
        );
        // (the Keyline is read for the local-state line only)
        assert_eq!(before.1 + 1, docs.2.load(Ordering::SeqCst));
    }
}

/// The notification job for `doc`'s tree object, in the group, with no payload (a pull fetches
/// whatever the peer has).
fn add_job(doc: u8) -> ObjJob {
    ObjJob {
        obj: doc_obj(doc),
        add: vec![group()],
        remove: vec![],
        payload: None,
    }
}

/// `record` settles what needs no fetch and asks for a fetch of the rest, and reads no bytes of
/// the peer to decide: a removal is `Done`, a malformed notification is `Done` and counted (it
/// must not hold the part's cursor), an advert of heads we hold is `Done`, anything else is
/// `Fetch`.
#[tokio::test]
async fn record_settles_what_needs_no_fetch_and_fetches_the_rest() {
    struct Holding(bool);
    impl Pull for Holding {
        async fn pull(&self, _: &PeerKey, _: SedimentreeId) -> Res<()> {
            unreachable!("record pulls nothing")
        }

        async fn holds(&self, _: SedimentreeId, _: &[CommitId]) -> bool {
            self.0
        }
    }
    let sync = |holds| {
        HiveSync::new(
            Holding(holds),
            Docs::open(),
            Rounds::completing(),
            PeerKey::new(&[2; 32]),
        )
        .peer(PeerKey::new(&[1; 32]))
    };
    let backend = sync(false);
    let heads = |heads: serde_json::Value| ObjJob {
        payload: Some(heads),
        ..add_job(1)
    };

    let removal = ObjJob {
        add: vec![],
        remove: vec![group()],
        ..add_job(1)
    };
    assert_eq!(backend.record(removal).await.unwrap(), Settle::Done);
    assert_eq!(backend.record(add_job(1)).await.unwrap(), Settle::Fetch);
    let advert = heads(serde_json::json!({ "heads": [pooled(1).to_string()] }));
    assert_eq!(backend.record(advert.clone()).await.unwrap(), Settle::Fetch);
    // an object that is no document's, and a payload that is no tree's
    let stranger = ObjJob {
        obj: doc_obj(99),
        ..add_job(1)
    };
    assert_eq!(backend.record(stranger).await.unwrap(), Settle::Done);
    assert_eq!(
        backend.record(heads(serde_json::json!(5))).await.unwrap(),
        Settle::Done
    );

    // the same advert, of heads the tree holds
    let held = sync(true);
    assert_eq!(held.record(advert).await.unwrap(), Settle::Done);
    // (an advert that names no heads names nothing we could hold: always a fetch)
    assert_eq!(held.record(add_job(1)).await.unwrap(), Settle::Fetch);
}

/// A session whose connection is not up yet is a network failure to retry, not "not served":
/// subduction answers both `false`, and the caller takes "not served" as the provider's final
/// answer (the "never read" failures of restarts, where the part replay is up before the
/// connection is).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_with_no_connection_yet_is_a_failure_to_retry_not_a_refusal() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    let c = Hive::open(dir.path().join("c.sqlite"), 3).await;
    c.grant(1, 1, POWER).await;
    // C never dialed A
    let error = c.pull(&a, 1).await.unwrap_err();
    assert!(
        error.downcast_ref::<NotServed>().is_none(),
        "no connection is not a refusal: {error:?}"
    );
}

/// A provider that does not serve the pull (here A's Keyline revoked B between the replay and
/// the fetch), when B's own Keyline has processed the revocation too, has given its final answer
/// for the notification: it settles without a retry or a backoff. The pull is made once, however
/// long B waits, and A's next notification of the object, once A serves B again, brings it back
/// and is fetched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_that_refuses_a_revoked_reader_is_settled_and_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    a.revoke(1, 2, POWER).await;
    *b.standing.lock().unwrap() = Entitlement::Revoked;
    b.follow(&a).await;

    // fetched once, refused, and settled: the cursor passed it
    b.until(async || b.pulls() == 1 && b.cursor(&a).await.is_some())
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(b.pulls(), 1, "a refusal is not retried");
    assert!(b.heads(1).await.is_empty());

    // A serves B again and notifies again: the provider is back, and the pull succeeds
    // (a new delegation: the revoked one stays revoked)
    *b.standing.lock().unwrap() = Entitlement::Entitled;
    a.grant(1, 2, Power::Edit).await;
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(b.pulls(), 2);
}

/// The driver runs fetches side by side: one that keeps failing holds its own cursor and nothing
/// else's, so a document behind it is fetched, and the failing one is fetched when it recovers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_fetch_does_not_block_the_fetches_behind_it() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    b.member_added(2).await;
    a.publish(1, &[0, 1], &b.key).await;
    a.publish(2, &[0, 1], &b.key).await;
    *b.probe.fail_tree.lock().unwrap() = Some(tree(1));
    b.follow(&a).await;

    b.until(async || b.heads(2).await == a.heads(2).await).await;
    assert!(b.heads(1).await.is_empty());
    assert_eq!(
        b.cursor(&a).await,
        None,
        "the failing item holds the part's cursor, whatever passed behind it"
    );

    *b.probe.fail_tree.lock().unwrap() = None;
    b.until(async || b.heads(1).await == a.heads(1).await && b.cursor(&a).await.is_some())
        .await;
}

/// Overlapping pulls of one tree from one peer (an API pull and the driver's fetch, or two
/// peers' drivers) are safe and need no serialization: subduction's `sync_with_peer` hydrates
/// the tree, sends its own fingerprint summary and ingests through content-addressed batches, so
/// both calls converge on the same tree, and the second write of an item the store holds changes
/// nothing and moves no `rev`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overlapping_pulls_of_one_tree_converge_and_a_repeat_moves_no_revision() {
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hives(&dir).await;
    a.commit_chain(1, &[0, 1, 2, 3, 4]).await;
    let (first, second, third) = tokio::join!(b.pull(&a, 1), b.pull(&a, 1), b.pull(&a, 1));
    first.unwrap();
    second.unwrap();
    third.unwrap();
    assert_eq!(b.heads(1).await, a.heads(1).await);
    let settled = b.trees.latest_rev().await.unwrap();
    b.pull(&a, 1).await.unwrap();
    assert_eq!(
        b.trees.latest_rev().await.unwrap(),
        settled,
        "a pull that brings nothing new moves no revision"
    );
}

/// A tree payload a well-behaved peer never serves, one shape per `n`.
fn malformed_payload(n: usize) -> ObjPayload {
    match n % 4 {
        0 => serde_json::json!({ "rev": 1 }),
        1 => serde_json::json!({ "heads": "not an array" }),
        2 => serde_json::json!({ "heads": [head(1).to_string(), 5] }),
        _ => serde_json::Value::Null,
    }
}

/// `malformed` entries whose payloads are not tree heads, in the same replay as one good tree:
/// the good want is recorded and pulled, the bad ones are settled and counted, and the part's
/// cursor moved past all of them, which a later change shows.
async fn malformed_entries_do_not_wedge_the_part(malformed: usize) {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    // Documents 2.. are the malformed ones: only their objects exist, with no tree.
    for n in 0..malformed {
        a.publish_payload(2 + u8::try_from(n).unwrap(), malformed_payload(n), &b.key)
            .await;
    }
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await).await;
    assert_eq!(b.sync.rejected_payloads(), malformed as u64);

    // The cursor passed every entry: a later change is replayed and pulled.
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await).await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_pulls_a_tree_of_one_commit_or_many() {
    for chain in [&[0u8][..], &[0, 1, 2, 3, 4][..]] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = two_hives(&dir).await;
        a.commit_chain(1, chain).await;
        b.pull(&a, 1).await.unwrap();
        assert_eq!(b.heads(1).await, a.heads(1).await);
        assert_eq!(b.heads(1).await.len(), chain.len());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_is_refused_as_a_refusal_and_lands_nothing() {
    for chain in [&[0u8][..], &[0, 1, 2, 3, 4][..]] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = two_hives(&dir).await;
        // C trusts A (so its own policy lets the request out) but A's Keyline has never heard of C.
        let c = Hive::open(dir.path().join("c.sqlite"), 3).await;
        c.grant(1, 1, POWER).await;
        Hive::dial(&c, &a).await;
        a.commit_chain(1, chain).await;

        let error = c.pull(&a, 1).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<NotServed>(),
                Some(NotServed {
                    why: SyncRefusal::RemoteUnauthorized,
                    ..
                })
            ),
            "a refusal is a refusal (the peer's, not ours), not an empty success: {error:?}"
        );
        assert!(c.heads(1).await.is_empty());
        assert_eq!(c.trees.latest_rev().await.unwrap(), 0, "nothing landed");

        // The same tree, the same node, to a member.
        b.pull(&a, 1).await.unwrap();
        assert_eq!(b.heads(1).await, a.heads(1).await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_peer_the_puller_does_not_trust_is_not_asked() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    // C has the document in its Keyline with no grant to A: its own policy withholds the request.
    let c = Hive::open(dir.path().join("c.sqlite"), 3).await;
    Hive::dial(&c, &a).await;
    a.grant(1, 3, POWER).await;
    a.commit_chain(1, &[0, 1]).await;
    let error = c.pull(&a, 1).await.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<NotServed>(),
            Some(NotServed {
                why: SyncRefusal::LocalPolicy,
                ..
            })
        ),
        "our own policy withheld it, and says so: {error:?}"
    );
    assert!(c.heads(1).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_revoke_the_revoked_peer_gets_nothing_new() {
    for fresh in [&[3u8][..], &[3, 4, 5, 6][..]] {
        let dir = tempfile::tempdir().unwrap();
        let (a, b) = two_hives(&dir).await;
        a.commit_chain(1, &[0, 1]).await;
        b.pull(&a, 1).await.unwrap();
        let before = b.heads(1).await;
        assert_eq!(before, a.heads(1).await);

        // New content, then A's Keyline learns that B's standing was revoked.
        let mut chain = vec![0, 1];
        chain.extend_from_slice(fresh);
        a.commit_chain(1, &chain).await;
        a.revoke(1, 2, POWER).await;

        let error = b.pull(&a, 1).await.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<NotServed>(),
                Some(NotServed {
                    why: SyncRefusal::RemoteUnauthorized,
                    ..
                })
            ),
            "refused by the peer: {error:?}"
        );
        assert_eq!(b.heads(1).await, before, "nothing new landed");
        assert_ne!(a.heads(1).await, before);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_pulling_a_tree_the_peer_holds_nothing_of_is_an_empty_success() {
    // Unlike a refusal: the peer answers, with nothing to send.
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = two_hives(&dir).await;
    b.pull(&a, 1).await.unwrap();
    assert!(b.heads(1).await.is_empty());
}

#[tokio::test]
async fn controlled_realm_filters_by_live_scope_and_both_effective_powers() {
    let dir = tempfile::tempdir().unwrap();
    let host = Hive::open(dir.path().join("host.sqlite"), 1).await;
    let policy = KeylinePolicy::new(host.keyline.clone(), Docs::open(), id(1));
    policy.selection.restrict();
    let peer = PeerId::new(*id(2).as_bytes());
    for doc in [1, 2, 3] {
        host.grant(doc, 2, Power::Relay).await;
    }
    let filter = async || {
        StoragePolicy::<Sendable>::filter_authorized_fetch(
            &policy,
            peer,
            vec![tree(1), tree(2), tree(3)],
        )
        .await
    };
    assert!(filter().await.is_empty());
    let docs = BTreeSet::from([doc_key(1).to_bytes(), doc_key(2).to_bytes()]);
    assert!(
        policy.selection.route(peer, Some(docs)).is_none(),
        "no budget for pulls"
    );
    assert_eq!(filter().await, vec![tree(1), tree(2)]);
    host.revoke(1, 2, Power::Relay).await;
    assert_eq!(filter().await, vec![tree(2)]);
    host.revoke(2, 1, POWER).await;
    assert!(filter().await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_policy_filters_trees_to_those_the_peer_may_read() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    // B reads documents 1 and 2 (3 is known and ungranted, 9 is no document of this hive);
    // C reads nothing.
    for doc in [1, 2] {
        a.grant(doc, 2, POWER).await;
    }
    let policy = KeylinePolicy::new(a.keyline.clone(), Docs::open(), id(1));
    let b = PeerId::new(*id(2).as_bytes());
    let c = PeerId::new(*id(3).as_bytes());
    let every = |trees: &[u8]| trees.iter().map(|doc| tree(*doc)).collect::<Vec<_>>();
    let filter = async |peer, docs: &[u8]| {
        StoragePolicy::<Sendable>::filter_authorized_fetch(&policy, peer, every(docs)).await
    };
    for (docs, allowed) in [
        (&[][..], &[][..]),
        (&[1][..], &[1][..]),
        (&[3][..], &[][..]),
        (&[9][..], &[][..]),
        (&[3, 1, 9, 2, 4][..], &[1, 2][..]),
    ] {
        assert_eq!(filter(b, docs).await, every(allowed), "B, {docs:?}");
        assert_eq!(filter(c, docs).await, vec![], "C, {docs:?}");
    }
}
