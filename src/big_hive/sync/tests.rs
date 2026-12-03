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
use big_automata::durable_outbox::OutboxHandle;
use big_automata::long_poll::RuntimeTimer;
use big_automata::okv::Selector;
use big_automata::part_store::AccessLevel;
use big_automata::part_store::ObjPayload;
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::sync::rpc::in_process::InProcessClient;
use big_automata::sync::rpc::in_process::InProcessServer;
use big_automata_sqlite::SqliteOkv;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePeerCursors;
use future_form::Sendable;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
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
use super::HiveSync;
use super::KeylinePolicy;
use super::NotServed;
use super::Pull;
use super::SubductionPull;
use super::Timer;
use crate::coordinator::DocId;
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
/// `.1` says our own Keyline does not yet know the standing a pull needs of its ends (the node's
/// policy is a test's own, so the flag stands for it).
#[derive(Clone)]
struct Docs(Vec<u8>, Arc<std::sync::atomic::AtomicBool>);

fn names(doc: u8) -> DocNames {
    DocNames {
        individual: IndividualId::from(id(200)),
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

    async fn serving(&self, _: &DocNames, _: &[PeerKey]) -> bool {
        !self.1.load(Ordering::SeqCst)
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

    fn views_of(&self, tree_id: SedimentreeId) -> Vec<DocId> {
        self.0
            .iter()
            .find(|doc| tree(**doc) == tree_id)
            .map(|doc| DocId::from(*doc))
            .into_iter()
            .collect()
    }
}

/// The real pull, with what the outbox asked of it written down, and a number of failures to
/// inject first (the provider being down).
#[derive(Clone)]
struct Probe {
    inner: Arc<SubductionPull<Node, SessionOf, Store>>,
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
type HiveBackend = HiveSync<Database, Probe, Docs>;

/// One hive: a SQLite file holding the sedimentrees, the part store, the wants and the cursors,
/// a subduction node over the same file, and the sync drivers.
struct Hive {
    path: PathBuf,
    peer_id: PeerId,
    key: PeerKey,
    db: Database,
    keyline: HiveKeyline,
    trees: Store,
    parts: SqlitePartStore<Database>,
    node: Arc<Node>,
    sync: HiveBackend,
    probe: Probe,
    /// Set: this hive's own Keyline is behind on the standing a pull needs ([`Docs`]).
    withheld: Arc<std::sync::atomic::AtomicBool>,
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

/// What a member holds: enough to read, above the `Relay` that fetching needs.
const POWER: Power = Power::Read;

/// The key that is a document in Keyline: only it can delegate over itself, so it issues every
/// grant. It is `executor::suite::doc_key`, which is `id(doc + 100)`.
fn doc_issuer(doc: u8) -> Identifier {
    id(doc.wrapping_add(100))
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
        let parts = SqlitePartStore::open(db.clone(), Arc::new(web_time::Instant::now))
            .await
            .unwrap();
        let signer = MemorySigner::from_bytes(&[seed; 32]);
        let peer_id = PeerId::from(signer.verifying_key());
        let (node, _handler, listener, manager) = SubductionBuilder::new()
            .signer(signer)
            .storage(
                trees.clone(),
                Arc::new(KeylinePolicy::new(
                    keyline.clone(),
                    Docs(DOCS.to_vec(), Arc::default()),
                    id(seed),
                )),
            )
            .minimized_tree_store(trees.clone())
            .spawner(TokioSpawn)
            .timer(Timer)
            .build::<Sendable, Conn>();
        let withheld = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let probe = Probe {
            inner: Arc::new(SubductionPull::new(
                Arc::clone(&node),
                session_of as SessionOf,
                trees.clone(),
            )),
            calls: Arc::default(),
            fail_next: Arc::default(),
        };
        let sync = HiveSync::open(
            parts.clone(),
            probe.clone(),
            Docs(DOCS.to_vec(), Arc::clone(&withheld)),
            PeerKey::new(&[seed; 32]),
            Arc::new(|| {
                u64::try_from(
                    web_time::SystemTime::now()
                        .duration_since(web_time::UNIX_EPOCH)
                        .unwrap()
                        .as_millis(),
                )
                .unwrap()
            }),
            "",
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
            serving: Arc::new(Serving::new(parts.clone(), RuntimeTimer)),
            db,
            keyline,
            trees,
            parts,
            node,
            sync,
            probe,
            withheld,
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
        self.outbox.peer_connected(source.key.clone());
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
        let mut tx = self.parts.begin().await.unwrap();
        self.parts.ensure_parts(&mut tx, &[group()]).await.unwrap();
        self.parts
            .grant_access(&mut tx, &[(group(), reader.clone(), AccessLevel::Read)])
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_tree_change_on_a_becomes_a_want_on_b_and_a_pull_of_the_tree() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    // B is a member of the document: the group-part worker has added it.
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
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
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.heads(1).await.len(), 3);
    assert_eq!(b.pulls(), 2);
}

/// A peer advertises heads its tree does not serve yet (its part is ahead of the tree its
/// responder answers from): a pull of it brings what it has, which is not what it advertised, and
/// the want must stay and be asked again, not land and be forgotten.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_want_stays_until_the_heads_it_advertised_are_held() {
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
    // pulled and found short, again and again: the want is not landed
    b.until(async || b.pulls() >= 3).await;
    assert_eq!(
        b.wants().await,
        1,
        "the heads were not held, so the want stays"
    );

    // the tree catches up with the advert
    a.commit_chain(1, &[0, 1]).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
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

/// A relay's advert of what we already hold must not replace a writer's advert that we do not
/// hold yet: the writer's want would be cancelled and never fetched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_advert_of_heads_we_hold_does_not_supersede_a_want_we_do_not() {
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
    b.until(async || b.heads(2).await == a.heads(2).await && b.wants().await == 0)
        .await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(2))],
        "the advert of what B holds was not a want, so only the second document was pulled"
    );
}

/// A holds `[0, 1, 2]` and S advertises `s_chain` to B after A did; S refuses B (its Keyline
/// has never heard of B), so it is dropped from the want. B must end holding A's tree with the
/// want landed from A.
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

    // The want lands from A once S is dropped. Waited for as it is: a wedge (the want naming
    // heads only S had) never lands, which is the nextest timeout's failure, not a count of
    // pulls that a landing still in flight could outrun.
    b.until(async || b.wants().await == 0).await;
    assert!(b.heads(1).await.is_superset(&a.heads(1).await));
}

/// Heads are not a content identity. A provider that is behind (or that cannot serve us: here
/// it refuses B) advertising after the one that holds everything replaced it in the want, and
/// when it refused, the want went with it and B never pulled from the provider that could serve
/// (offline transfer, stress seeds 4, 5, 8: a node behind a carrier ended with nothing). The
/// advert joins the want instead. Missed before because the existing two-peer tests advertise
/// from one provider at a time, and the stress is the first run where a node meets a stale
/// peer and a current one in the same connect. Here S is stale: its head is in A's history.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_peer_that_cannot_serve_does_not_replace_the_one_that_can() {
    a_peer_that_cannot_serve_advertises_after_the_one_that_can(&[0]).await;
}

/// The heads a want names are those of its present providers. S has heads A does not (a
/// divergent branch) and refuses B: once S is dropped, its heads go with it, or the want would
/// name heads no remaining provider can serve and never land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_provider_takes_its_heads_out_of_the_want() {
    a_peer_that_cannot_serve_advertises_after_the_one_that_can(&[7]).await;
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
async fn a_notification_of_a_document_b_is_not_a_member_of_is_fetched_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    a.publish(1, &[0, 1], &b.key).await;
    b.follow(&a).await;

    // The notification is a want and is fetched before B's own membership exists: B's keyhive
    // has not caught up, and nothing waits for it.
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(
        *b.probe.calls.lock().unwrap(),
        vec![(a.key.clone(), tree(1))]
    );

    // The membership arrives later and fetches nothing more: it only moves the membership.
    b.member_added(1).await;
    assert_eq!(b.pulls(), 1);
    assert_eq!(b.wants().await, 0);
}

/// A pull that is not served because OUR Keyline has not yet heard of the standing the pull
/// needs (the race with our keyhive's pull of the grant) is not the provider's answer: the want
/// stays, and is retried, until our Keyline catches up and the pull is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_our_own_keyline_withholds_is_retried_not_dropped() {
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
    b.withheld.store(true, Ordering::SeqCst);
    b.follow(&a).await;

    b.until(async || b.pulls() >= 3).await;
    assert_eq!(b.wants().await, 1, "the want waits for B's Keyline");
    assert!(b.heads(1).await.is_empty());

    // B's Keyline catches up: the retry is served
    // (the grant first: the flag stands for the Keyline, which is asked before each pull)
    b.grant(1, 1, POWER).await;
    b.withheld.store(false, Ordering::SeqCst);
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
}

/// A pull that fails to be served is classified by what OUR Keyline said **before** the pull. It
/// was classified after, and a grant that landed during the pull made our own withholding look
/// like the provider's refusal: the want was dropped for good, with nothing to bring it back
/// (the "never read" failures of the first run of this change). Pinned with a pull that
/// delivers the grant while it runs and is then not served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_grant_that_lands_during_a_pull_does_not_make_our_gap_the_providers_refusal() {
    use big_automata::durable_outbox::Fetched;
    use big_automata::durable_outbox::Job;
    use big_automata::durable_outbox::OutboxBackend;

    /// Not served, after taking the flag down: our Keyline caught up while the pull ran.
    struct GrantDuring(Arc<std::sync::atomic::AtomicBool>);
    impl Pull for GrantDuring {
        async fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> Res<()> {
            self.0.store(false, Ordering::SeqCst);
            Err(NotServed {
                session: session_of(peer).unwrap(),
                tree,
            }
            .into())
        }

        async fn holds(&self, _: SedimentreeId, _: &[CommitId]) -> bool {
            true
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let b = Hive::open(dir.path().join("b.sqlite"), 2).await;
    let withheld = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let sync = HiveSync::open(
        b.parts.clone(),
        GrantDuring(Arc::clone(&withheld)),
        Docs(DOCS.to_vec(), Arc::clone(&withheld)),
        PeerKey::new(&[2; 32]),
        Arc::new(|| 0),
        "/pin",
    )
    .await
    .unwrap();
    let job = Job {
        obj: doc_obj(1),
        version: 1,
        identity: big_automata::ByteKey::new(b""),
        provider: PeerKey::new(&[1; 32]),
    };
    assert!(
        sync.fetch(&job).await.is_err(),
        "our Keyline was behind when the pull began: a retry, not the provider's answer"
    );
    // asked again, with the Keyline already up to date, the same answer is the provider's
    assert!(matches!(sync.fetch(&job).await, Ok(Fetched::Refused)));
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

/// Law 16, as the hive meets it: a provider that does not serve the pull (here A's Keyline
/// revoked B between the replay and the fetch) is dropped from the want without a retry or a
/// backoff. The pull is made once, however long B waits, and A's next notification of the
/// object, once A serves B again, brings it back and is fetched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_provider_that_refuses_the_pull_is_dropped_and_not_retried() {
    let dir = tempfile::tempdir().unwrap();
    let (a, mut b) = two_hives(&dir).await;
    b.member_added(1).await;
    a.publish(1, &[0, 1], &b.key).await;
    a.revoke(1, 2, POWER).await;
    b.follow(&a).await;

    // the want was recorded, fetched once, refused, and dropped with its provider
    b.until(async || b.pulls() == 1 && b.wants().await == 0)
        .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(b.pulls(), 1, "a refusal is not retried");
    assert_eq!(b.wants().await, 0, "and the want is gone with its provider");
    assert!(b.heads(1).await.is_empty());

    // A serves B again and notifies again: the provider is back, and the pull succeeds
    // (a new delegation: the revoked one stays revoked)
    a.grant(1, 2, Power::Edit).await;
    a.publish(1, &[0, 1, 3], &b.key).await;
    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.pulls(), 2);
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

    b.until(async || b.heads(1).await == a.heads(1).await && b.wants().await == 0)
        .await;
    assert_eq!(b.sync.rejected_payloads(), malformed as u64);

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
            error.downcast_ref::<NotServed>().is_some(),
            "a refusal is a refusal, not an empty success: {error:?}"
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
    assert!(error.downcast_ref::<NotServed>().is_some());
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
            error.downcast_ref::<NotServed>().is_some(),
            "refused: {error:?}"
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_policy_filters_trees_to_those_the_peer_may_read() {
    let dir = tempfile::tempdir().unwrap();
    let a = Hive::open(dir.path().join("a.sqlite"), 1).await;
    // B reads documents 1 and 2 (3 is known and ungranted, 9 is no document of this hive);
    // C reads nothing.
    for doc in [1, 2] {
        a.grant(doc, 2, POWER).await;
    }
    let policy = KeylinePolicy::new(a.keyline.clone(), Docs(DOCS.to_vec(), Arc::default()), id(1));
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
