//! The Hub driver, end to end: the real Hub machine, driven by its real driver, starting real
//! Document drivers and a real Write coordinator over the real SQLite stores, with the Keyhive
//! boundary real ([`HubWorld::real`]) or, for a fault real keyhive cannot produce, the
//! [`FakeCipher`] (with a [`TestCatalog`] that says what is readable) and the
//! network edges ([`FakeNetwork`], [`FakeRounds`]) answered by fakes.
//!
//! [`HubWorld`] is to the Hub driver what [`World`] is to the Document driver. It reuses the
//! same backend, cipher and fixtures; what it replaces is the stand-in Hub and the registry of
//! loops, which here are the real ones.

use std::time::Duration;

use big_automata::sessions::interest::Tier;
use keyhive_core::principal::document::id::DocumentId;
use sedimentree_core::id::SedimentreeId;

use super::*;
use crate::document::Work;
use crate::hub::Availability;
use crate::hub::Draining;
use crate::hub::Name;
use crate::hub::RoundEnd;
use crate::hub::Settled;
use crate::hub::Subject;
use crate::hub::driver::Catalog;
use crate::hub::driver::Config;
use crate::hub::driver::HubHandle;
use crate::hub::driver::Network;
use crate::hub::driver::Peering;
use crate::hub::driver::Registry;
use crate::hub::driver::Rounds;
use crate::hub::driver::Spawn;
use crate::keyhive_driver::KeyhiveNotifyClient;
use crate::keyhive_driver::KeyhiveNotifyError;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::forward;

/// The node's peers and principals, as the Hub names them.
type Peer = u8;
type Principal = u8;

/// What this node can read: everything, except what a test takes away. It records which
/// documents readability was asked of.
#[derive(Default)]
pub(crate) struct TestCatalog {
    unreadable: Mutex<BTreeSet<DocId>>,
    /// The documents the node holds less than `Edit` over (a test takes the standing away).
    pub(crate) unwritable: Mutex<BTreeSet<DocId>>,
    /// The (individual, principal) pairs the node holds standing over, for a group's availability.
    standing: Mutex<BTreeSet<(Name, Name)>>,
    asked: Mutex<Vec<Vec<DocId>>>,
}

impl Directory for TestCatalog {
    fn names(&self, doc: DocId) -> DocNames {
        TestDirectory::default().names(doc)
    }

    fn document_of(&self, tree: SedimentreeId) -> Option<DocumentId> {
        TestDirectory::default().document_of(tree)
    }

    fn doc_of(&self, tree: SedimentreeId) -> Option<DocId> {
        TestDirectory::default().doc_of(tree)
    }
}

impl Catalog for TestCatalog {
    async fn readable(&self, docs: &[DocId]) -> Vec<bool> {
        self.asked.lock().unwrap().push(docs.to_vec());
        let unreadable = self.unreadable.lock().unwrap();
        docs.iter().map(|doc| !unreadable.contains(doc)).collect()
    }

    async fn heads(&self, docs: &[DocId]) -> Vec<bool> {
        vec![true; docs.len()]
    }

    async fn writable(&self, asks: &[(DocId, IndividualId)]) -> Vec<bool> {
        let unwritable = self.unwritable.lock().unwrap();
        asks.iter()
            .map(|(doc, _)| !unwritable.contains(doc))
            .collect()
    }

    async fn standing_over(&self, asks: &[(Name, Name)]) -> Vec<bool> {
        let standing = self.standing.lock().unwrap();
        asks.iter().map(|ask| standing.contains(ask)).collect()
    }
}

/// Sessions that always open, the routes the Hub installed, and the (subject, session) pairs a
/// test says are caught up.
struct FakeNetwork {
    routes: watch::Sender<BTreeSet<(Subject, Peer, Principal)>>,
    synced: Mutex<BTreeSet<(Subject, Peer, Principal)>>,
    /// The confirmations the Hub asked for, which a test ends ([`FakeNetwork::confirm`]): until
    /// then the pair is not synced, whatever `synced` says, as the real network's is not.
    verifying: Mutex<BTreeSet<(Subject, Peer, Principal)>>,
    verified: AtomicUsize,
}

impl FakeNetwork {
    fn new(routes: watch::Sender<BTreeSet<(Subject, Peer, Principal)>>) -> Self {
        Self {
            routes,
            synced: Mutex::default(),
            verifying: Mutex::default(),
            verified: AtomicUsize::new(0),
        }
    }

    /// The confirmation of every pair asked for ends.
    fn confirm(&self) {
        self.verifying.lock().unwrap().clear();
    }
}

impl Network<Peer, Principal> for FakeNetwork {
    async fn dial(&self, _: Peer, _: Principal) -> bool {
        true
    }

    fn close(&self, _: Peer, _: Principal) {}

    fn add_route(&self, subject: Subject, peer: Peer, principal: Principal) {
        self.routes.send_modify(|routes| {
            assert!(
                routes.insert((subject, peer, principal)),
                "a route is added once"
            );
        });
    }

    fn remove_route(&self, subject: Subject, peer: Peer, principal: Principal) {
        self.routes.send_modify(|routes| {
            assert!(
                routes.remove(&(subject, peer, principal)),
                "only a route that exists is removed"
            );
        });
    }

    fn synced(&self, subject: &Subject, peer: &Peer, principal: &Principal) -> bool {
        let pair = (*subject, *peer, *principal);
        !self.verifying.lock().unwrap().contains(&pair)
            && self.synced.lock().unwrap().contains(&pair)
    }

    fn verify(&self, subject: &Subject, peer: &Peer, principal: &Principal) {
        self.verified.fetch_add(1, Ordering::SeqCst);
        self.verifying
            .lock()
            .unwrap()
            .insert((*subject, *peer, *principal));
    }
}

/// Rounds that reconcile at once, having covered no admissions, and count themselves: or, while
/// a test holds the gate shut, when it opens it.
#[derive(Default)]
struct FakeRounds {
    started: AtomicUsize,
    /// While `Some`, a round waits for the gate to open (`true`).
    gate: Mutex<Option<tokio::sync::watch::Receiver<bool>>>,
    /// Rounds that fail with a transport fault before one is allowed to succeed.
    failing: AtomicUsize,
}

impl Rounds<Peer, Principal> for FakeRounds {
    async fn round(&self, _: Peer, _: Principal) -> Result<u64, crate::hub::RoundFailure> {
        self.started.fetch_add(1, Ordering::SeqCst);
        if self
            .failing
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(crate::hub::RoundFailure::PeerFailed);
        }
        let gate = self.gate.lock().unwrap().clone();
        if let Some(mut gate) = gate {
            gate.wait_for(|open| *open)
                .await
                .expect("the test holds the gate");
        }
        Ok(0)
    }
}

/// The change feed of [`Faulty`], whose reads take the world's one turn (when a test installed
/// it) and hold it until the test opens the gate: a call of the Hub's pool that holds a
/// connection between two of its statements.
struct TurnTrees {
    inner: <Faulty as Backend>::Trees,
    backend: Arc<Faulty>,
}

impl big_automata::rev::RevSource for TurnTrees {
    type Key = SedimentreeId;
    type Value = ();
    type Selector = ();

    fn latest_rev(&self) -> impl Future<Output = utils_rs::prelude::Res<Rev>> + Send {
        self.inner.latest_rev()
    }

    fn read(
        &self,
        selector: &(),
        after: &big_automata::rev::Cursor<SedimentreeId>,
        until: Rev,
        limits: big_automata::rev::Limits,
        page: &mut big_automata::rev::Page<SedimentreeId, ()>,
    ) -> impl Future<Output = utils_rs::prelude::Res<()>> + Send {
        let turn = self.backend.turn.lock().unwrap().clone();
        let read = self.inner.read(selector, after, until, limits, page);
        async move {
            match turn {
                Some((turn, mut gate)) => {
                    turn.take(async {
                        gate.wait_for(|open| *open)
                            .await
                            .expect("the test holds the gate");
                        read.await
                    })
                    .await
                }
                None => read.await,
            }
        }
    }

    fn watch(&self) -> big_automata::rev::RevWatch {
        self.inner.watch()
    }
}

/// [`Faulty`] whose change feed and frontier reads take the world's turn (see [`TurnTrees`]).
struct Turned(Arc<Faulty>);

impl Backend for Turned {
    type Trees = TurnTrees;

    fn trees(&self) -> Self::Trees {
        TurnTrees {
            inner: self.0.trees(),
            backend: Arc::clone(&self.0),
        }
    }

    async fn frontiers(&self, docs: &[DocId]) -> Vec<crate::executor::Frontier> {
        let turn = self.0.turn.lock().unwrap().clone();
        match turn {
            Some((turn, _)) => turn.take(self.0.frontiers(docs)).await,
            None => self.0.frontiers(docs).await,
        }
    }

    async fn epochs(&self, docs: &[DocId]) -> Vec<crate::document::Epoch> {
        self.0.epochs(docs).await
    }

    async fn tree_rev(&self, doc: DocId) -> Rev {
        self.0.tree_rev(doc).await
    }

    async fn align_heads(&self, docs: &[DocId]) {
        self.0.align_heads(docs).await;
    }

    async fn tree_heads(
        &self,
        doc: DocId,
    ) -> Vec<(sedimentree_core::loose_commit::id::CommitId, Vec<u8>)> {
        self.0.tree_heads(doc).await
    }

    async fn rejudge_covering(&self, docs: &[DocId]) {
        self.0.rejudge_covering(docs).await;
    }

    async fn load_cursor(&self) -> Rev {
        self.0.load_cursor().await
    }

    async fn save_cursor(&self, rev: Rev) {
        self.0.save_cursor(rev).await
    }

    async fn retracted(&self, doc: DocId, seen: Arc<Seen>) -> bool {
        self.0.retracted(doc, seen).await
    }

    async fn read(&self, doc: DocId, seen: Arc<Seen>) -> Read {
        self.0.read(doc, seen).await
    }

    async fn record_content_heads(&self, doc: DocId, heads: Vec<automerge::ChangeHash>) {
        self.0.record_content_heads(doc, heads).await;
    }

    async fn commit(
        &self,
        writes: Vec<Write>,
        rows: Option<crate::executor::Rows>,
    ) -> Result<Verdict, CommitFailed> {
        self.0.commit(writes, rows).await
    }
}

/// Spawns each Document loop onto the test's local set, and keeps its handle so a test can wait
/// for the loop to end (which is how a stop is observed).
#[derive(Clone, Default)]
struct LocalSpawn {
    loops: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Spawn for LocalSpawn {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        self.loops
            .lock()
            .unwrap()
            .push(tokio::task::spawn_local(future));
    }
}

/// The document's own object joins the group its frontier is published in.
async fn enroll(rig: &Rig<Database>, doc: u8) {
    let mut join = plan(vec![]).await;
    join.parts.add = vec![(doc_obj(doc), group())];
    committed(rig.exec.execute(join).await.unwrap());
}

/// One hive with its Hub driver, over a database that outlives a restart. The cipher is the fake
/// one, unless a test brings its own ([`HubWorld::with`]).
pub(crate) struct HubWorld<C = Watched<FakeCipher>, K = TestCatalog> {
    pub(super) db: Database,
    pub(super) rig: Arc<Rig<Database>>,
    pub(crate) backend: Arc<Faulty>,
    pub(super) cipher: Arc<C>,
    pub(super) catalog: Arc<K>,
    network: Arc<FakeNetwork>,
    rounds: Arc<FakeRounds>,
    routes: watch::Receiver<BTreeSet<(Subject, Peer, Principal)>>,
    documents: LocalSpawn,
    pub(crate) hub: HubHandle<Out, Peer, Principal>,
    config: Config,
    loops: Vec<JoinHandle<()>>,
    faults: mpsc::Receiver<Fault>,
    /// The real keyhive under the hive, when the test runs on it, and the task forwarding what
    /// its driver tells the hub to the Hub driver (the composition's one forwarding task).
    keyhive: Option<RealKeyhive>,
}

/// What a hive on the real keyhive holds besides its loops.
struct RealKeyhive {
    keyhive: super::real::Keyhive,
    stop_pump: tokio::sync::oneshot::Sender<()>,
    pump: JoinHandle<async_channel::Receiver<crate::keyhive_driver::Notice>>,
}

impl HubWorld {
    pub(crate) async fn new(config: Config) -> Self {
        let db = fresh_db().await;
        // the node's own commits are signed by the fixture signer, which must be a writer of the
        // documents for the Documents to show them
        let rig = Arc::new(Rig::authored(db.clone()).await);
        Self::on(db, rig, config).await
    }

    /// A hive over `db`, as it is after a restart if `db` has run a hive before.
    async fn on(db: Database, rig: Arc<Rig<Database>>, config: Config) -> Self {
        let cipher = Arc::new(Watched::new(FakeCipher::new(Arc::clone(&rig))));
        Self::with(
            db,
            rig,
            config,
            cipher,
            Arc::new(TestCatalog::default()),
            TestDirectory::default(),
        )
        .await
    }

    /// Drain the Hub and check what every test owes: every loop ended without a panic, no storage
    /// fault was trapped, and every encryption was settled exactly once. Every handle the test
    /// made must be dropped first.
    pub(crate) async fn finish(self) {
        self.finish_loops().await.assert_settled();
    }

    /// Wind the hive down and bring it up again over the same database.
    async fn restart(self) -> Self {
        let (db, rig, config) = (self.db.clone(), Arc::clone(&self.rig), self.config.clone());
        self.finish().await;
        Self::on(db, rig, config).await
    }
}

impl HubWorld<Watched<crate::keyhive_driver::tests::world::Mine>> {
    /// A hive on the real keyhive, whose node has founded the documents `docs` and is told by the
    /// keyhive driver when an epoch moves, as the composition does.
    pub(crate) async fn real(config: Config, docs: &[u8]) -> Self {
        let (mut keyhive, rig, cipher, directory) = super::real::Keyhive::start(docs, false).await;
        let mut world = Self::with(
            keyhive.world.db.clone(),
            rig,
            config,
            cipher,
            Arc::new(TestCatalog::default()),
            directory,
        )
        .await;
        let (stop_pump, mut stopped) = tokio::sync::oneshot::channel::<()>();
        let notices = keyhive.notices.take().expect("nobody took the notices yet");
        let pump = tokio::task::spawn_local({
            let hub = world.hub.clone();
            async move {
                loop {
                    tokio::select! {
                        notice = notices.recv() => match notice.expect("the keyhive driver outlives the pump") {
                            Notice::EpochMoved { docs } => hub.epoch_moved(docs),
                            Notice::Notify { .. } => unreachable!("no session is open"),
                            Notice::Barrier(reply) => reply.send(()).unwrap(),
                        },
                        _ = &mut stopped => break notices,
                    }
                }
            }
        });
        world.keyhive = Some(RealKeyhive {
            keyhive,
            stop_pump,
            pump,
        });
        world
    }

    /// [`HubWorld::finish`] for a hive on the real keyhive. Shutdown runs the other way round from
    /// construction: the pump first, then the Hub, then the keyhive driver.
    pub(crate) async fn finish(mut self) {
        let real = self.keyhive.take().expect("a hive on the real keyhive");
        real.stop_pump.send(()).unwrap();
        let mut real_keyhive = real.keyhive;
        real_keyhive.notices = Some(real.pump.await.unwrap());
        let cipher = self.finish_loops().await;
        cipher.assert_settled();
        drop(cipher);
        real_keyhive.finish().await;
    }
}

impl<C: Cipher + Send + Sync + 'static, K: Catalog + 'static> HubWorld<C, K> {
    /// A hive over `db` whose Documents, Write coordinator and Hub use `cipher`, and whose Hub
    /// asks `catalog` what is readable.
    pub(super) async fn with(
        db: Database,
        rig: Arc<Rig<Database>>,
        config: Config,
        cipher: Arc<C>,
        catalog: Arc<K>,
        directory: TestDirectory,
    ) -> Self {
        let (backend, faults) = Faulty::over(&db, &rig, directory);
        let (routes_tx, routes) = watch::channel(BTreeSet::new());
        let network = Arc::new(FakeNetwork::new(routes_tx));
        let rounds = Arc::new(FakeRounds::default());
        let documents = LocalSpawn::default();
        let registry = Arc::new(Registry::default());
        // the loops run on the test's local set
        let local_backend = Arc::new(Turned(Arc::clone(&backend)));
        let (plans, plans_loop) = CoordinatorHandle::start(
            coordinator::Config::default(),
            clock(),
            Arc::clone(&local_backend),
            Arc::clone(&cipher),
            Arc::clone(&registry),
        );
        let (hub, hub_loop) = HubHandle::start(
            config.clone(),
            clock(),
            big_automata::kit::Rng::os(),
            local_backend,
            Arc::clone(&cipher),
            Arc::clone(&catalog),
            Arc::clone(&network),
            Arc::clone(&rounds),
            documents.clone(),
            DocumentHandle::start,
            plans,
            registry,
        )
        .await;
        Self {
            db,
            rig,
            backend,
            cipher,
            catalog,
            network,
            rounds,
            routes,
            documents,
            hub,
            config,
            loops: vec![
                tokio::task::spawn_local(plans_loop),
                tokio::task::spawn_local(hub_loop),
            ],
            faults,
            keyhive: None,
        }
    }

    /// The document's own object joins the group its frontier is published in, as the hub's
    /// directory would have it before anything starts.
    pub(crate) async fn enroll(&self, doc: u8) {
        enroll(&self.rig, doc).await;
    }

    /// How many Document loops have been started.
    pub(super) fn started(&self) -> usize {
        self.documents.loops.lock().unwrap().len()
    }

    /// Wait for the loop of the `n`th started Document to end: a stop.
    pub(crate) async fn stopped(&self, n: usize) {
        let ended = std::mem::replace(
            &mut self.documents.loops.lock().unwrap()[n],
            tokio::task::spawn_local(async {}),
        );
        ended.await.expect("the document loop ended cleanly");
    }

    /// The revision of the document's tree.
    pub(super) async fn tree_rev_of(&self, doc: u8) -> Rev {
        self.rig.feed().await[&tree(doc)]
    }

    /// The revision the document's published frontier reflects, if it published one.
    pub(super) async fn frontier_rev(&self, doc: u8) -> Option<Rev> {
        self.rig
            .frontier(doc)
            .await
            .map(|(frontier, _)| frontier.rev)
    }

    /// Wait, in small steps of real time, for `condition` to hold.
    pub(super) async fn until(&self, condition: impl AsyncFn() -> bool) {
        while !condition().await {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Wait for the saved cursor to reach `rev`.
    pub(super) async fn cursor_at(&self, rev: Rev) {
        self.backend
            .cursor
            .subscribe()
            .wait_for(|saved| *saved >= rev)
            .await
            .expect("the backend outlives the test");
    }

    /// Drain the Hub, wait for every loop of it to end without a panic, and check that no storage
    /// fault was trapped. Answers the cipher, which the caller checks what it owes of. Every
    /// handle the test made must be dropped first.
    pub(super) async fn finish_loops(mut self) -> Arc<C> {
        self.hub.drain().await;
        drop(self.hub);
        for hub_loop in self.loops {
            hub_loop.await.expect("a loop ended cleanly");
        }
        let documents = std::mem::take(&mut *self.documents.loops.lock().unwrap());
        for document_loop in documents {
            document_loop.await.expect("a document loop ended cleanly");
        }
        assert!(
            self.faults.try_recv().is_err(),
            "a storage fault was trapped"
        );
        self.cipher
    }
}

/// A remote peer's change arrives in document `doc`'s tree: one `key = val` put on a fresh
/// document, encrypted by the hive's cipher and stored as a commit of its own.
async fn remote_put<C: Cipher + 'static>(
    world: &HubWorld<C>,
    doc: u8,
    key: &'static str,
    val: &'static str,
) {
    commit_remote(
        &world.backend,
        &*world.cipher,
        DocId::from(doc),
        &made_change(key, val),
    )
    .await;
}

fn quick_ttl() -> Config {
    let mut config = Config::default();
    config.document.machine.idle_ttl = Duration::from_millis(30);
    config
}

#[test]
fn a_remote_change_reaches_a_running_document_and_a_document_that_is_not_running_reads_it_on_start()
{
    local(async {
        let world = HubWorld::real(Config::default(), &[0, 1]).await;
        world.enroll(0).await;
        world.enroll(1).await;
        // document 1 cannot be read, so the feed does not catch it up: nothing starts it
        world.catalog.unreadable.lock().unwrap().insert(1);

        let held = world.hub.open(0).await.unwrap();
        let running = held.document();
        let handle = running.open().await;
        // no read first: the document may still be hydrating when the change arrives, and law 9
        // tells every handle each move of the heads, hydration included
        let mut notified = running.subscribe();
        remote_put(&world, 0, "remote", "a").await;
        remote_put(&world, 1, "remote", "b").await;

        // the change feed told the running document, which applied it
        notified.recv().await.unwrap();
        assert_eq!(
            running
                .read(handle, get("remote"))
                .await
                .unwrap()
                .as_deref(),
            Some("a")
        );
        assert_eq!(
            world.started(),
            1,
            "the document nobody wants was not started"
        );

        // once it is wanted (and readable) it starts and reads its tree
        world.catalog.unreadable.lock().unwrap().remove(&1);
        let held_one = world.hub.open(1).await.unwrap();
        let one = held_one.document();
        let handle_one = one.open().await;
        assert_eq!(
            one.read(handle_one, get("remote"))
                .await
                .unwrap()
                .as_deref(),
            Some("b")
        );
        assert_eq!(world.started(), 2);

        running.close(handle);
        one.close(handle_one);
        drop((held, held_one));
        world.finish().await;
    });
}

/// Law 9 of the driver skeleton (`big_automata::kit::calls`), for the Hub: an inline await of the
/// loop never starves a call of its pool that holds the turn. The feed's read holds the one turn
/// across polls; a demand arriving meanwhile starts its document, which reads inline. A loop
/// that awaited that read without polling its pool hung here (the Hub did, in a relay that was
/// handed a change and asked for its document at once). Missed because every other test of the
/// Hub reads from a database with two read connections nobody holds across polls.
#[test]
fn law_9_an_inline_read_of_the_loop_does_not_starve_a_call_that_holds_the_turn() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        let (turn, gate) = world.backend.one_turn();
        // the change reaches the feed, whose read takes the turn and holds it until the gate opens
        remote_put(&world, 0, "k", "v").await;
        world.until(async || turn.is_held()).await;
        // the demand starts the document while the pooled read holds the turn, and the gate
        // opens a moment after the demand is made
        let (held, ()) = tokio::time::timeout(Duration::from_secs(10), async {
            futures::join!(world.hub.open(0), async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                gate.send(true).unwrap();
            })
        })
        .await
        .expect("the Hub serves a demand while its feed read holds the turn");
        drop(held.unwrap());
        world.finish().await;
    });
}

#[test]
fn the_cursor_is_saved_only_past_settled_rows() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        let release = world.backend.hold_next_read();
        remote_put(&world, 0, "k", "v").await;
        let rev = world.tree_rev_of(0).await;

        // the row is in and the document is catching up, its hydration held: the cursor waits
        world
            .until(async || world.backend.reads.load(Ordering::SeqCst) >= 1)
            .await;
        assert_eq!(
            *world.backend.cursor.borrow(),
            0,
            "an unsettled row holds the cursor back"
        );
        assert_eq!(world.backend.load_cursor().await, 0);

        release.send(()).unwrap();
        world.cursor_at(rev).await;
        assert_eq!(world.backend.load_cursor().await, rev);
        assert_eq!(
            world.frontier_rev(0).await,
            Some(rev),
            "the document caught up first"
        );
        world.finish().await;
    });
}

#[test]
// Fake cipher: needs a document whose content has no key until a chosen moment (`withheld`), and
// a restart over the same database with the fake's keys arriving.
fn a_restart_resumes_after_the_cursor_and_the_startup_query_catches_up_a_parked_document() {
    local(async {
        let world = HubWorld::new(Config::default()).await;
        world.enroll(2).await;
        world.enroll(3).await;
        // document 2's content has no key yet: it parks, which settles its mark
        world.cipher.withheld.lock().unwrap().insert(2);
        remote_put(&world, 2, "k", "two").await;
        remote_put(&world, 3, "k", "three").await;
        let (rev_two, rev_three) = (world.tree_rev_of(2).await, world.tree_rev_of(3).await);
        world.cursor_at(rev_three).await;
        assert_eq!(world.frontier_rev(3).await, Some(rev_three));
        assert_eq!(
            world.frontier_rev(2).await,
            None,
            "no key, nothing published"
        );

        // restart: the keys have arrived, nothing in memory has
        let world = world.restart().await;
        assert_eq!(world.backend.load_cursor().await, rev_three);
        // the startup query finds the parked document; the settled one is not asked about
        world
            .until(async || world.frontier_rev(2).await == Some(rev_two))
            .await;
        let asked: BTreeSet<DocId> = world
            .catalog
            .asked
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .copied()
            .collect();
        assert_eq!(
            asked,
            BTreeSet::from([2]),
            "the feed did not replay what the cursor settled"
        );

        // and the feed is live after the cursor
        remote_put(&world, 3, "k2", "later").await;
        let rev_later = world.tree_rev_of(3).await;
        world
            .until(async || world.frontier_rev(3).await == Some(rev_later))
            .await;
        world.cursor_at(rev_later).await;
        world.finish().await;
    });
}

#[test]
fn demand_keeps_a_document_running_until_it_is_idle_past_its_ttl_and_a_later_demand_starts_a_new_generation()
 {
    local(async {
        let world = HubWorld::real(quick_ttl(), &[0]).await;
        world.enroll(0).await;

        let held = world.hub.open(0).await.unwrap();
        let first = held.document().open().await;
        // many times its TTL, demanded: still the same machine
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            !world.documents.loops.lock().unwrap()[0].is_finished(),
            "a demanded document runs"
        );

        held.document().close(first);
        drop(held);
        // idle and undemanded, its TTL passes and the Hub stops it
        world.stopped(0).await;

        let held = world.hub.open(0).await.unwrap();
        let second = held.document().open().await;
        assert!(second.generation > first.generation, "a new machine");
        assert_eq!(world.started(), 2);

        held.document().close(second);
        drop(held);
        world.finish().await;
    });
}

#[test]
fn a_plan_across_two_documents_lands_through_the_router() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0, 1]).await;
        world.enroll(0).await;
        world.enroll(1).await;

        let answer = world
            .hub
            .submit(vec![
                entry(0, Work::Op(put("a", "1"))),
                entry(1, Work::Op(put("b", "2"))),
            ])
            .await
            .expect("the Hub is open")
            .expect("the plan commits");
        assert_eq!(
            answer
                .into_iter()
                .map(|(doc, written)| (doc, written.out.flatten()))
                .collect::<Vec<_>>(),
            [(0, Some("1".to_owned())), (1, Some("2".to_owned()))]
        );
        assert_eq!(
            world.started(),
            2,
            "the plan's documents were demanded, so they started"
        );
        let (rev0, rev1) = (world.tree_rev_of(0).await, world.tree_rev_of(1).await);
        assert_eq!(rev0, rev1, "one transaction, one step on the feed");
        world.finish().await;
    });
}

#[test]
fn drain_stops_every_document_and_answers_once_nothing_is_in_flight() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0, 1]).await;
        world.enroll(0).await;
        world.enroll(1).await;
        let (zero, one) = (
            world.hub.open(0).await.unwrap(),
            world.hub.open(1).await.unwrap(),
        );

        // draining waits for the demand to end, then stops each document without waiting for
        // its TTL
        futures::join!(world.hub.drain(), async {
            drop((zero, one));
        });
        for n in 0..world.started() {
            world.stopped(n).await;
        }
        assert!(
            world.hub.open(0).await.is_err(),
            "no new demand once drained"
        );
        assert!(
            world
                .hub
                .lease(Subject::Doc {
                    by: [0; 32],
                    doc: 0
                })
                .await
                .is_err(),
            "and no new interest"
        );
        // a second drain is answered at once
        world.hub.drain().await;
        world.finish().await;
    });
}

/// A caller that polls its `lease` once (the loop took the interest) and leaves before the lease is
/// served holds nothing: the interest and its demand are released, so the Hub drains.
#[test]
fn a_caller_that_leaves_its_interest_lease_still_lets_the_hub_drain() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        {
            let lease = world.hub.lease(Subject::Doc {
                by: [0; 32],
                doc: 0,
            });
            let mut lease = std::pin::pin!(lease);
            assert!(futures::poll!(lease.as_mut()).is_pending());
        }
        world.hub.drain().await;
        world.finish().await;
    });
}

/// A caller that polls its `open` once (the loop took the demand) and leaves before the handle is
/// served holds nothing: the loop releases the demand of the caller that left, so the Hub drains.
#[test]
fn a_caller_that_leaves_its_open_demand_still_lets_the_hub_drain() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        {
            let open = world.hub.open(0);
            let mut open = std::pin::pin!(open);
            assert!(futures::poll!(open.as_mut()).is_pending());
        }
        world.hub.drain().await;
        world.finish().await;
    });
}

/// A caller that polls its `ready` wait once and leaves holds nothing: the wait is forgotten, so the
/// Hub drains.
#[test]
fn a_caller_that_leaves_its_ready_wait_still_lets_the_hub_drain() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        {
            let ready = world.hub.ready(0);
            let mut ready = std::pin::pin!(ready);
            assert!(futures::poll!(ready.as_mut()).is_pending());
        }
        world.hub.drain().await;
        world.finish().await;
    });
}

/// A caller that polls its `settled` wait once and leaves holds nothing: the wait is forgotten, so
/// the Hub drains.
#[test]
fn a_caller_that_leaves_its_settled_wait_still_lets_the_hub_drain() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        {
            let settled = world.hub.settled(0);
            let mut settled = std::pin::pin!(settled);
            assert!(futures::poll!(settled.as_mut()).is_pending());
        }
        world.hub.drain().await;
        world.finish().await;
    });
}

#[test]
fn catch_up_is_bounded_by_the_config() {
    local(async {
        let mut config = Config::default();
        config.hub.catch_up = 2;
        const DOCS: u8 = 6;
        let docs: Vec<u8> = (0..DOCS).collect();
        let world = HubWorld::real(config, &docs).await;
        for doc in 0..DOCS {
            world.enroll(doc).await;
        }
        // reads take long enough for the catch-ups that are allowed to overlap
        world.backend.dawdle(Duration::from_millis(20));
        for doc in 0..DOCS {
            remote_put(&world, doc, "k", "v").await;
        }
        for doc in 0..DOCS {
            let rev = world.tree_rev_of(doc).await;
            world
                .until(async || world.frontier_rev(doc).await == Some(rev))
                .await;
        }
        let most = world.backend.most_reading.load(Ordering::SeqCst);
        assert_eq!(most, 2, "catch-ups ran two at a time, and no more");
        world.finish().await;
    });
}

#[test]
fn rounds_resolve_their_waiters_and_interest_routes_over_a_dialed_session() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;

        assert_eq!(
            world.hub.reconcile(1, 7).await,
            RoundEnd::NotConnected,
            "a peer that is not connected is refused"
        );
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        assert_eq!(
            world.hub.reconcile(1, 7).await,
            RoundEnd::Reconciled,
            "the round reconciled"
        );

        let lease = world
            .hub
            .lease(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await
            .unwrap();
        world.hub.peering(Peering::Standing {
            subject: Subject::Doc {
                by: [0; 32],
                doc: 0,
            },
            eligible: BTreeMap::from([((1, 7), Tier::Default)]),
        });
        world
            .routes
            .clone()
            .wait_for(|routes| {
                routes.contains(&(
                    Subject::Doc {
                        by: [0; 32],
                        doc: 0,
                    },
                    1,
                    7,
                ))
            })
            .await
            .unwrap();

        drop(lease);
        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

/// A part is a subject like a document: leased, routed on the sessions it is eligible on, and
/// read as `Missing` with no route, `Pending` while a routed session is not at the peer's head,
/// `Ready` when every one is. A group is a part that waits for the individual to stand in it
/// first. Releasing the last lease takes the routes away after the grace. The waits wake on
/// [`HubHandle::moves`], which the network's sync facts move ([`Peering::NetworkMoved`]).
#[test]
fn a_part_and_a_group_are_leased_routed_and_read_like_a_document() {
    local(async {
        let mut config = Config::default();
        config.hub.interest_grace = Duration::from_millis(1);
        let world = HubWorld::new(config).await;
        let (by, part, group) = ([7u8; 32], [9u8; 32], [8u8; 32]);
        let part_subject = Subject::Part { by, part };
        let group_subject = Subject::Group { by, group };
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        assert_eq!(
            world.hub.availability(part_subject).await,
            Availability::Missing,
            "nothing is wanted yet"
        );

        let part_lease = world.hub.lease(part_subject).await.unwrap();
        let group_lease = world.hub.lease(group_subject).await.unwrap();
        for subject in [part_subject, group_subject] {
            world.hub.peering(Peering::Standing {
                subject,
                eligible: BTreeMap::from([((1, 7), Tier::Default)]),
            });
        }
        let mut routes = world.routes.clone();
        routes
            .wait_for(|routes| {
                routes.contains(&(part_subject, 1, 7)) && routes.contains(&(group_subject, 1, 7))
            })
            .await
            .unwrap();
        assert_eq!(
            world.hub.availability(part_subject).await,
            Availability::Pending,
            "routed, and the session is not at the peer's head"
        );
        assert_eq!(
            world.hub.availability(group_subject).await,
            Availability::Missing,
            "the individual does not stand in the group yet"
        );

        // Who may serve it, said again with nothing changed, wakes nobody: a node says so on every
        // hint, for every subject it holds.
        let mut moves = world.hub.moves();
        moves.borrow_and_update();
        world.hub.peering(Peering::Standing {
            subject: part_subject,
            eligible: BTreeMap::from([((1, 7), Tier::Default)]),
        });
        world.hub.availability(part_subject).await;
        assert!(!moves.has_changed().unwrap());

        // the part's session reaches the peer's head, and the network says so
        world
            .network
            .synced
            .lock()
            .unwrap()
            .insert((part_subject, 1, 7));
        world.hub.peering(Peering::NetworkMoved);
        moves.changed().await.unwrap();
        assert_eq!(
            world.hub.availability(part_subject).await,
            Availability::Ready
        );

        // Law: a group is ready only on a sync fact made after its standing. The driver reached
        // the peer's head long ago (the fact is there), and the peer's head moved with the
        // individual's grant, which the driver has not heard of: the stale fact must not make
        // the group ready.
        world
            .network
            .synced
            .lock()
            .unwrap()
            .insert((group_subject, 1, 7));
        world.catalog.standing.lock().unwrap().insert((by, group));
        assert_eq!(
            world.hub.availability(group_subject).await,
            Availability::Pending,
            "standing is new and the fact is older: the part is confirmed again first"
        );
        assert_eq!(
            world.network.verified.load(Ordering::SeqCst),
            1,
            "the network was asked to confirm the part once"
        );
        assert_eq!(
            world.hub.availability(group_subject).await,
            Availability::Pending,
            "and is not synced while the confirmation runs, however often it is read"
        );
        assert_eq!(world.network.verified.load(Ordering::SeqCst), 1);
        world.network.confirm();
        world.hub.peering(Peering::NetworkMoved);
        assert_eq!(
            world.hub.availability(group_subject).await,
            Availability::Ready,
            "ready once the part was confirmed after the standing"
        );

        drop(part_lease);
        drop(group_lease);
        routes.wait_for(|routes| routes.is_empty()).await.unwrap();
        assert_eq!(
            world.hub.availability(part_subject).await,
            Availability::Missing,
            "nobody wants it any more"
        );
        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

/// A document the hive holds no view of is leased by its keyhive id: it routes like any subject,
/// reads `Missing`, and starts no Document, because there is no machine to stand behind it.
#[test]
fn an_absent_document_is_leased_without_a_machine() {
    local(async {
        let world = HubWorld::new(Config::default()).await;
        let subject = Subject::Absent {
            by: [7u8; 32],
            doc: [5u8; 32],
        };
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        let lease = world.hub.lease(subject).await.unwrap();
        world.hub.peering(Peering::Standing {
            subject,
            eligible: BTreeMap::from([((1, 7), Tier::Default)]),
        });
        world
            .routes
            .clone()
            .wait_for(|routes| routes.contains(&(subject, 1, 7)))
            .await
            .unwrap();
        assert_eq!(world.hub.availability(subject).await, Availability::Missing);
        assert!(
            world.documents.loops.lock().unwrap().is_empty(),
            "no Document was started for a document nobody holds"
        );
        drop(lease);
        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

/// The wait of `sync_doc_with_peer` (D-2 of the waiters design): after a pull stored content the
/// Document has not applied, `settled` answers `Applied` only once the Document applied it and
/// published its frontier through the tree revision it was registered behind, and answers
/// `Stored` for a document this node cannot read. (Missed before: nothing could wait for the
/// Hub's catch-up; `ready` is only a poll for `Applied`.)
#[test]
fn a_settled_wait_answers_applied_after_the_document_applied_and_stored_when_it_is_unreadable() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0, 1]).await;
        world.enroll(0).await;
        world.enroll(1).await;
        world.catalog.unreadable.lock().unwrap().insert(1);

        remote_put(&world, 0, "remote", "a").await;
        let tree = world.tree_rev_of(0).await;
        assert_eq!(world.hub.settled(0).await, Ok(Settled::Applied));
        assert!(
            world.frontier_rev(0).await.is_some_and(|rev| rev >= tree),
            "applied means the frontier reached the tree the wait was registered behind"
        );

        // a document that is already caught up is applied at once
        assert_eq!(world.hub.settled(0).await, Ok(Settled::Applied));

        // content of a document this node cannot read is stored, and nothing is owed to it
        remote_put(&world, 1, "remote", "b").await;
        assert_eq!(world.hub.settled(1).await, Ok(Settled::Stored));
        assert_eq!(world.started(), 1, "and no Document was started for it");

        world.finish().await;
    });
}

/// D-4 and D-5: a caller that drops its wait changes nothing, and a drain answers every wait that
/// is still out.
#[test]
fn a_dropped_settled_wait_changes_nothing_and_a_drain_answers_the_rest() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        remote_put(&world, 0, "remote", "a").await;
        // a caller that polled its wait once (so the loop took it) and left: nothing is held for
        // it, and the loop's next answer to nobody is skipped
        {
            let dropped = world.hub.settled(0);
            let mut dropped = std::pin::pin!(dropped);
            assert!(futures::poll!(dropped.as_mut()).is_pending());
        }
        // the Hub still serves the document
        assert_eq!(world.hub.settled(0).await, Ok(Settled::Applied));
        world.hub.drain().await;
        // a wait that arrives once the Hub drains is answered `Draining`, not left out
        assert_eq!(world.hub.settled(0).await, Err(Draining));
        world.finish().await;
    });
}

/// Demanding an already-serving document or registering a `ready`/`settled` wait is a caller read,
/// not a state change: `HubHandle::moves` stays still so a `moves()` follower that reads a held
/// document does not wake itself in a tight loop.
#[test]
fn demanding_a_serving_document_or_waiting_on_it_does_not_move_the_hub() {
    local(async {
        let world = HubWorld::real(Config::default(), &[0]).await;
        world.enroll(0).await;
        remote_put(&world, 0, "remote", "a").await;
        assert_eq!(world.hub.settled(0).await, Ok(Settled::Applied));

        let held = world.hub.open(0).await.unwrap();
        let handle = held.document().open().await;
        // settle the initial StartDocument report in the Hub loop before watching moves
        assert_eq!(
            held.document()
                .read(handle, get("remote"))
                .await
                .unwrap()
                .as_deref(),
            Some("a")
        );
        world
            .hub
            .availability(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await;

        let mut moves = world.hub.moves();
        let baseline = *moves.borrow_and_update();

        let held_again = world.hub.open(0).await.unwrap();
        assert_eq!(world.hub.ready(0).await, Ok(()));
        drop(held_again);
        // flush Undemand through the driver by round-tripping an availability query
        world
            .hub
            .availability(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await;
        assert_eq!(
            *moves.borrow(),
            baseline,
            "demands and readiness queries on a serving document do not advance HubHandle::moves"
        );

        // A retained bulletin can be read without a network lease. Keep the
        // demand so this exercises one generation, but drop its last handle:
        // evictable flips twice while the document's contents stay still.
        held.document().close(handle);
        let reopened = held.document().open().await;
        assert_eq!(
            held.document()
                .read(reopened, get("remote"))
                .await
                .unwrap()
                .as_deref(),
            Some("a")
        );
        world
            .hub
            .availability(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await;
        assert_eq!(
            *moves.borrow(),
            baseline,
            "evictability-only status changes must not wake the reader again"
        );
        held.document().close(reopened);
        drop(held);

        // Under an active lease the Document stays running across open/close of its last handle,
        // emitting `Report::Evictable`; that internal lifecycle report must not advance `moves`
        // either, or a `moves()` follower that inspects a leased document spins on itself.
        let lease = world
            .hub
            .lease(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await
            .unwrap();
        world
            .hub
            .availability(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await;
        let baseline = *moves.borrow_and_update();
        let held_leased = world.hub.open(0).await.unwrap();
        let handle_leased = held_leased.document().open().await;
        held_leased.document().close(handle_leased);
        drop(held_leased);
        // flush `Report::Evictable` and `Undemand` through the Hub loop
        world
            .hub
            .availability(Subject::Doc {
                by: [0; 32],
                doc: 0,
            })
            .await;
        assert_eq!(
            *moves.borrow(),
            baseline,
            "opening and closing a handle on a leased document (`Report::Evictable`) does not advance HubHandle::moves"
        );
        drop(lease);

        world.finish().await;
    });
}

/// Hub law 9b through the driver, and the old `KeyhiveSyncWaiterGuard`: a caller that drops its
/// `reconcile` while a round runs is forgotten, so the follow-up round that its queued want asked
/// for does not run. (Missed before: a dropped `reconcile` left its waiter in the Hub, and a round
/// started for nobody.)
#[test]
fn a_reconcile_that_is_dropped_while_a_round_runs_starts_no_follow_up_round() {
    local(async {
        let world = HubWorld::new(Config::default()).await;
        let (open, gate) = tokio::sync::watch::channel(false);
        *world.rounds.gate.lock().unwrap() = Some(gate);
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        // the first caller's round is out, held at the gate
        let first_end = {
            let first = world.hub.reconcile(1, 7);
            let mut first = std::pin::pin!(first);
            assert!(futures::poll!(first.as_mut()).is_pending());
            world
                .until(async || world.rounds.started.load(Ordering::SeqCst) == 1)
                .await;
            // a second caller queues for the next round, and gives up
            {
                let second = world.hub.reconcile(1, 7);
                let mut second = std::pin::pin!(second);
                assert!(futures::poll!(second.as_mut()).is_pending());
            }
            // (the loop takes inputs in order: once it answers this, it has taken the second
            // caller's want and its cancel, which is what the round finishing must find)
            world
                .hub
                .availability(Subject::Doc {
                    by: [0; 32],
                    doc: 0,
                })
                .await;
            open.send(true).unwrap();
            first.await
        };
        assert_eq!(first_end, RoundEnd::Reconciled);

        // a later caller is served by a round of its own, and the count says the abandoned
        // waiter started none before it
        assert_eq!(world.hub.reconcile(1, 7).await, RoundEnd::Reconciled);
        assert_eq!(
            world.rounds.started.load(Ordering::SeqCst),
            2,
            "one round for the first caller, one for the later one, none for the one that left"
        );

        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

#[test]
fn a_notification_from_a_connected_peer_starts_a_round_and_one_from_a_stranger_does_not() {
    local(async {
        let world = HubWorld::real(Config::default(), &[]).await;

        world.hub.keyhive_changed(1, 7);
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        // the inputs are taken in order, so the stranger's notification was dropped before this
        // reconcile's round started
        assert_eq!(world.hub.reconcile(1, 7).await, RoundEnd::Reconciled);
        assert_eq!(
            world.rounds.started.load(Ordering::SeqCst),
            1,
            "only the reconcile's round ran: a notification of a peer that was not connected is stale"
        );

        world.hub.keyhive_changed(1, 7);
        world
            .until(async || world.rounds.started.load(Ordering::SeqCst) == 2)
            .await;

        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

/// A round that failed is run again by the Hub on its own: nobody waits on it and no further
/// notification comes, which is how a grant would otherwise sit unpulled on a connected peer.
#[test]
fn a_failed_round_nobody_waits_on_is_retried_on_its_own() {
    local(async {
        let mut config = Config::default();
        config.hub.sessions.backoff = Duration::from_millis(20);
        config.hub.sessions.max_backoff = Duration::from_millis(40);
        let world = HubWorld::real(config, &[]).await;
        world.rounds.failing.store(2, Ordering::SeqCst);
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        world.hub.keyhive_changed(1, 7);
        // the notification's round fails, and so does the first retry; the second retry runs
        world
            .until(async || world.rounds.started.load(Ordering::SeqCst) == 3)
            .await;
        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        let rounds = Arc::clone(&world.rounds);
        world.finish().await;
        assert_eq!(
            rounds.started.load(Ordering::SeqCst),
            3,
            "a reconciled round is not run again"
        );
    });
}

/// The sending half of a hint, wired straight to the receiving hive's Hub handle: session 9 of
/// the sender is the receiver's peer 1.
struct DirectClient<'a>(&'a HubHandle<Out, Peer, Principal>);

impl KeyhiveNotifyClient for DirectClient<'_> {
    async fn changed(&self, session: u64) -> Result<(), KeyhiveNotifyError> {
        assert_eq!(session, 9);
        self.0.keyhive_changed(1, 7);
        Ok(())
    }
}

#[test]
fn a_notify_notice_forwarded_as_a_hint_starts_a_round_on_the_receiving_hub() {
    local(async {
        let world = HubWorld::real(Config::default(), &[]).await;
        world.hub.peering(Peering::Connected {
            peer: 1,
            default_principal: 7,
            connection: 1,
        });
        let client = DirectClient(&world.hub);

        assert!(!forward(&client, &Notice::EpochMoved { docs: vec![] }).await);
        assert!(
            forward(
                &client,
                &Notice::Notify {
                    session: 9,
                    events: vec![1]
                }
            )
            .await
        );
        world
            .until(async || world.rounds.started.load(Ordering::SeqCst) == 1)
            .await;

        world.hub.peering(Peering::Disconnected {
            peer: 1,
            principal: 7,
            connection: 1,
        });
        world.finish().await;
    });
}

/// Spawns each Document loop with `tokio::spawn`, which needs the loop to be `Send`.
#[derive(Clone, Default)]
struct TokioSpawn {
    loops: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Spawn for TokioSpawn {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        self.loops.lock().unwrap().push(tokio::spawn(future));
    }
}

/// The Hub, the coordinator and every Document run as `tokio::spawn`ed tasks on a multi-thread
/// runtime, so the loops are `Send` and documents really do run in parallel.
// Fake cipher: the real keyhive fixture's driver loop runs on the test's local set, and this
// test is about the hive's own loops being `Send` on a multi-thread runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_hub_runs_on_a_multi_thread_runtime_with_tokio_spawn() {
    let db = fresh_db().await;
    let rig = Arc::new(Rig::on(db.clone()).await);
    let cipher = Arc::new(Watched::new(FakeCipher::new(Arc::clone(&rig))));
    let (backend, mut faults) = Faulty::over(&db, &rig, TestDirectory::default());
    let (routes, _) = watch::channel(BTreeSet::new());
    let routes = FakeNetwork::new(routes);
    let documents = TokioSpawn::default();
    let registry = Arc::new(Registry::default());
    let (plans, plans_loop) = CoordinatorHandle::start(
        coordinator::Config::default(),
        clock(),
        Arc::clone(&backend),
        Arc::clone(&cipher),
        Arc::clone(&registry),
    );
    let (hub, hub_loop) = HubHandle::start(
        Config::default(),
        clock(),
        big_automata::kit::Rng::os(),
        Arc::clone(&backend),
        Arc::clone(&cipher),
        Arc::new(TestCatalog::default()),
        Arc::new(routes),
        Arc::new(FakeRounds::default()),
        documents.clone(),
        DocumentHandle::start,
        plans,
        registry,
    )
    .await;
    let loops = [tokio::spawn(plans_loop), tokio::spawn(hub_loop)];
    for doc in 0..4 {
        enroll(&rig, doc).await;
    }

    // two plans at once, over disjoint documents, each landing through the router
    let plan_over = |a: u8, b: u8| {
        let hub = hub.clone();
        tokio::spawn(async move {
            hub.submit(vec![
                entry(DocId::from(a), Work::Op(put("k", "v"))),
                entry(DocId::from(b), Work::Op(put("k", "w"))),
            ])
            .await
            .expect("the Hub is open")
            .expect("the plan commits")
        })
    };
    let (first, second) = (plan_over(0, 1), plan_over(2, 3));
    for answer in [first.await.unwrap(), second.await.unwrap()] {
        assert_eq!(answer.len(), 2);
    }
    for doc in 0..4 {
        assert!(
            rig.frontier(doc).await.is_some(),
            "document {doc} published"
        );
    }

    hub.drain().await;
    drop(hub);
    for task in loops {
        task.await.expect("a loop ended cleanly");
    }
    let documents = std::mem::take(&mut *documents.loops.lock().unwrap());
    assert_eq!(documents.len(), 4);
    for task in documents {
        task.await.expect("a document loop ended cleanly");
    }
    assert!(faults.try_recv().is_err(), "a storage fault was trapped");
    cipher.assert_settled();
}

/// An entry of a plan on test document `doc`, written by the individual its [`TestDirectory`]
/// documents are views of.
pub(crate) fn entry<O>(doc: DocId, work: crate::document::Work<O>) -> coordinator::Entry<O> {
    coordinator::Entry {
        doc,
        by: fixture_individual(),
        work,
    }
}
