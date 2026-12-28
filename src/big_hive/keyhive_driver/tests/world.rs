//! The fixture: our hive on a database, driven by a loop, and peer keyhives in memory.

use std::sync::Arc;

use crate::HivePartStore;
use future_form::Sendable;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use keyhive_content::store::memory::MemoryCiphertextStore;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::event::Event;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::keyhive::Keyhive;
use keyhive_core::listener::no_listener::NoListener;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::store::memory::MemoryKeyhiveStore;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::memory::MemorySigner;
use keyhive_sqlite::Kek;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use keyline_memory::MemoryKeyline;
use nonempty::nonempty;
use rand08::rngs::OsRng;
use sqlite_rs::SqliteDb;

use crate::cipher::Plain;
use crate::coordinator::DocId;
use crate::keyhive_boundary::Config as BoundaryConfig;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Founded;
use crate::keyhive_driver::Founder;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::Individuals;
use crate::keyhive_driver::KeyUnavailable;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::Partitions;
use crate::keyhive_driver::Ref;
use crate::keyhive_driver::hive::Hive;

pub(crate) type Peer = Keyhive<
    Sendable,
    MemorySigner,
    Ref,
    Vec<u8>,
    MemoryCiphertextStore<Ref, Vec<u8>>,
    NoListener,
    OsRng,
    MemoryKeyline<ContentHeads<Ref>>,
    MemoryKeyhiveStore<Ref>,
>;

/// The name the machines know the test document by.
pub(crate) const DOC: DocId = 1;

/// A founding test world's founder, bound late (`LateFounder`); `None` where nothing founds.
type FounderCell<D> = Option<Arc<std::sync::OnceLock<Arc<dyn Founder<D>>>>>;

pub(crate) fn kek() -> Kek {
    Kek::new(1, [7; 32])
}

pub(crate) fn partitions() -> Partitions {
    Partitions {
        access: crate::access_feed::access_key,
        access_part: crate::access_feed::access_part,
    }
}

pub(crate) async fn peer_with(signer: MemorySigner) -> Peer {
    Keyhive::generate(
        signer,
        MemoryCiphertextStore::new(),
        NoListener,
        MemoryKeyline::new(),
        MemoryKeyhiveStore::default(),
        OsRng,
    )
    .await
    .expect("a peer keyhive generates")
}

pub(crate) async fn peer() -> Peer {
    peer_with(MemorySigner::generate(&mut OsRng)).await
}

/// What `from` would send `to` of everything `to` may see, taken in by `to`.
pub(crate) async fn sync(from: &Peer, to: &Peer) {
    let events = from
        .events_for_agent(to.id())
        .await
        .expect("the peer serves its events");
    let pending = to
        .ingest_unsorted_static_events(events.into_values().map(StaticEvent::from).collect())
        .await;
    assert!(pending.is_empty(), "everything served applies: {pending:?}");
}

/// The events that introduce `peer`: its prekey operations.
pub(crate) async fn introduction(peer: &Peer) -> Vec<StaticEvent<Ref>> {
    peer.identity()
        .await
        .prekey_ops
        .iter()
        .map(|op| StaticEvent::from(Event::from(op.as_ref().clone())))
        .collect()
}

/// What a peer founded: the document, and everything we may see of it.
pub(crate) struct Scene {
    pub founder: Peer,
    pub doc: DocumentId,
    pub events: Vec<StaticEvent<Ref>>,
}

/// The keys of the individuals a test hive acts as: each one's signing key, and the one
/// key-encryption key all of them share (a test needs the isolation the keys of one individual
/// give, which the scoped store gives by identity too).
#[derive(Default)]
pub(crate) struct Keys(
    std::sync::Mutex<std::collections::BTreeMap<IndividualId, MemorySigner>>,
    std::sync::atomic::AtomicBool,
    std::sync::OnceLock<sqlite_rs::Database>,
);

impl Keys {
    /// Require a writer to be able to pass before the embedder answers a key lookup.
    /// A real realm lookup reads the same database and can queue behind such a writer.
    pub(crate) fn writer_before_kek(&self, db: &sqlite_rs::Database) {
        assert!(self.2.set(db.clone()).is_ok());
    }
    /// From now on a key takes a turn of the executor to fetch, as a keyring's does in production
    /// (the default is a key that is ready at once, so no other task runs while it is asked for).
    pub(crate) fn yield_at_signer(&self) {
        self.1.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

impl Individuals<MemorySigner> for Keys {
    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<MemorySigner, KeyUnavailable>> {
        let found = self
            .0
            .lock()
            .expect("never held across a panic")
            .get(&who)
            .cloned();
        let yields = self.1.load(std::sync::atomic::Ordering::SeqCst);
        async move {
            if yields {
                tokio::task::yield_now().await;
            }
            found.ok_or(KeyUnavailable)
        }
        .boxed()
    }

    fn keks(
        &self,
        who: IndividualId,
    ) -> BoxFuture<'_, Result<Arc<dyn keyhive_sqlite::KekSource>, KeyUnavailable>> {
        let known = self
            .0
            .lock()
            .expect("never held across a panic")
            .contains_key(&who);
        async move {
            if let Some(db) = self.2.get() {
                db.begin_write().await.unwrap().rollback().await.unwrap();
            }
            known
                .then(|| Arc::new(kek()) as Arc<dyn keyhive_sqlite::KekSource>)
                .ok_or(KeyUnavailable)
        }
        .boxed()
    }
}

/// Our hive on a database `D`, and what the tests read it with.
pub(crate) struct World<D: SqliteDb> {
    pub db: D,
    /// The first individual, the one whose key the node signs with.
    pub us: IndividualId,
    pub keys: Arc<Keys>,
    pub parts: HivePartStore<D>,
    pub hive: Arc<Hive<D, MemorySigner, OsRng>>,
    /// Where the hive finds its [`Founder`]: `Some` only for a world made by [`World::on_founding`], bound
    /// once the test has built the backend whose stores a founding's writes go through. Every other
    /// world has no founder, as before.
    pub founder: Option<Arc<std::sync::OnceLock<Arc<dyn Founder<D>>>>>,
}

/// A [`Founder`] the test binds after the hive exists: the backend that writes a founding's
/// content is built over the hive's own database, with a directory that names the documents
/// the hive founded, so it cannot exist before it.
pub(crate) struct LateFounder<D: SqliteDb>(pub Arc<std::sync::OnceLock<Arc<dyn Founder<D>>>>);

impl<D: SqliteDb> Founder<D> for LateFounder<D> {
    fn write<'a>(
        &'a self,
        tx: &'a mut big_automata_sqlite::SqlitePartTx<D>,
        writes: Vec<crate::translate::Write>,
        rows: Option<crate::executor::Rows>,
    ) -> BoxFuture<'a, Result<crate::keyhive_driver::Written, crate::executor::Stop>> {
        self.0
            .get()
            .expect("the test binds a founder before a founding writes")
            .write(tx, writes, rows)
    }

    fn committed(
        &self,
        written: crate::keyhive_driver::Written,
        parts_rev: Option<big_automata_rpc_core::Rev>,
    ) -> crate::executor::Executed {
        self.0
            .get()
            .expect("the test binds a founder before a founding writes")
            .committed(written, parts_rev)
    }
}

/// An individual's identity written to `db` as a keyhive that was just generated leaves it
/// (its secrets under its own scope, its prekey operations in the shared copy).
pub(crate) async fn provision<D: SqliteDb>(db: &D, signer: &MemorySigner) -> IndividualId {
    let keyhive = peer_with(signer.clone()).await;
    let identity = keyhive.identity().await;
    let store = SqliteKeyhiveStore::<Ref, D>::new(db.clone(), keyhive.id(), kek());
    let tx = db.begin_write().await.unwrap();
    let session = store.session(&tx);
    session
        .put_key_pairs(&identity.key_pairs.into_iter().collect::<Vec<_>>())
        .await
        .unwrap();
    session
        .append_prekey_ops(keyhive.id(), &identity.prekey_ops)
        .await
        .unwrap();
    session.register_individual().await.unwrap();
    D::commit(tx).await.unwrap();
    keyhive.id()
}

impl<D: SqliteDb> World<D> {
    /// Our identity written to `db` as a keyhive that was just generated leaves it, and a hive
    /// over it (which opens the instance when it is first asked for it).
    pub(crate) async fn on(db: D) -> Self {
        Self::open(db, false).await
    }

    /// [`on`](Self::on), for a test of a plan that founds a document: the hive has a [`Founder`] the
    /// test binds ([`World::founder`]) before the plan runs.
    pub(crate) async fn on_founding(db: D) -> Self {
        Self::open(db, true).await
    }

    async fn open(db: D, founding: bool) -> Self {
        // The hive's identity is the key its node signs sedimentree commits with, as in
        // production, so what a test's Document commits is authored by an identity that founded
        // the documents it writes (and so is an editor of them).
        let signer = MemorySigner(ed25519_dalek::SigningKey::from_bytes(
            &crate::tests::SIGNER_SEED,
        ));
        let us = provision(&db, &signer).await;
        let keys = Arc::new(Keys::default());
        keys.0
            .lock()
            .expect("never held across a panic")
            .insert(us, signer.clone());
        let parts = crate::declared::open_parts(
            db.clone(),
            Arc::new(web_time::Instant::now),
            big_automata::kit::Rng::os(),
        )
        .await
        .unwrap();
        let founder = founding.then(Arc::default);
        Self {
            hive: Self::instance(&db, &parts, &keys, &founder),
            founder,
            db,
            us,
            keys,
            parts,
        }
    }

    /// Whether `who`'s instance is open and holds `doc` loaded.
    pub(crate) async fn holds(&self, who: IndividualId, doc: DocumentId) -> bool {
        match self.hive.open_inst(who) {
            Some(inst) => inst.keyhive.has_document(doc).await,
            None => false,
        }
    }

    /// Another individual of ours: its identity written to the database and its key handed to
    /// the hive, which opens its instance when it is first asked for it.
    pub(crate) async fn add_individual(&self) -> IndividualId {
        self.add_individual_with(MemorySigner::generate(&mut OsRng))
            .await
    }

    pub(crate) async fn add_individual_with(&self, signer: MemorySigner) -> IndividualId {
        let who = provision(&self.db, &signer).await;
        self.keys
            .0
            .lock()
            .expect("never held across a panic")
            .insert(who, signer);
        who
    }

    fn instance(
        db: &D,
        parts: &HivePartStore<D>,
        keys: &Arc<Keys>,
        founder: &FounderCell<D>,
    ) -> Arc<Hive<D, MemorySigner, OsRng>> {
        Arc::new(Hive::open(
            db.clone(),
            parts.clone(),
            crate::keyhive_driver::Embedding {
                individuals: Arc::clone(keys) as Arc<dyn Individuals<MemorySigner>>,
                make_rng: Arc::new(|| OsRng),
                founder: founder
                    .as_ref()
                    .map(|cell| Arc::new(LateFounder(Arc::clone(cell))) as Arc<dyn Founder<D>>),
            },
            partitions(),
            64,
        ))
    }

    /// A new instance over the same database, as after a restart.
    pub(crate) async fn restart(&mut self) {
        self.hive = Self::instance(&self.db, &self.parts, &self.keys, &self.founder);
    }

    /// Our identifier, as a peer names us.
    pub(crate) fn identifier(&self) -> Identifier {
        self.us.into()
    }

    /// `peer` learns our prekeys, so that it can add us to a document.
    pub(crate) async fn introduce_us_to(&self, peer: &Peer) {
        self.introduce_to(self.us, peer).await;
    }

    /// `peer` learns the prekeys of `who`, an individual of ours, so that it can add `who` to a
    /// document.
    pub(crate) async fn introduce_to(&self, who: IndividualId, peer: &Peer) {
        let store = SqliteKeyhiveStore::<Ref, D>::new(self.db.clone(), who, kek());
        let reader = self.db.begin_read().await.unwrap();
        let ours = store.session(&reader).load_prekey_ops(who).await.unwrap();
        D::end_read(reader).await.unwrap();
        for op in &ours {
            peer.receive_prekey_op(op).await.unwrap();
        }
    }

    /// A peer founds a document, knowing us but not having made us a member: nothing of it is
    /// ours to see yet ([`Scene::events`] is empty; [`World::grant`] and [`World::events_for_us`] are what a grant does and sends).
    pub(crate) async fn unshared(&self) -> Scene {
        let founder = peer().await;
        self.introduce_us_to(&founder).await;
        let doc = founder
            .generate_doc(vec![], nonempty![[0; 32]])
            .await
            .expect("the founder founds a document");
        Scene {
            founder,
            doc,
            events: Vec::new(),
        }
    }

    /// The founder makes us a member of its document with `can`.
    pub(crate) async fn grant(&self, scene: &Scene, can: Power) {
        scene
            .founder
            .add_member(self.identifier(), scene.doc, can)
            .await
            .expect("the founder adds us");
    }

    /// Everything the founder would send us of its document now.
    pub(crate) async fn events_for_us(&self, scene: &Scene) -> Vec<StaticEvent<Ref>> {
        self.events_for(self.us, scene).await
    }

    /// Everything the founder would send `who`, an individual of ours, of its document now.
    pub(crate) async fn events_for(
        &self,
        who: IndividualId,
        scene: &Scene,
    ) -> Vec<StaticEvent<Ref>> {
        scene
            .founder
            .events_for_agent(Identifier::from(who))
            .await
            .expect("the founder serves an individual of ours")
            .into_values()
            .map(StaticEvent::from)
            .collect()
    }

    /// A peer founds a document and makes us an admin of it, and says so.
    pub(crate) async fn founded(&self) -> Scene {
        let scene = self.unshared().await;
        self.grant(&scene, Power::Admin).await;
        let events = self.events_for_us(&scene).await;
        Scene { events, ..scene }
    }

    /// [`founded`](Self::founded), and the peer also makes `sibling`, another individual of ours,
    /// an editor of the document. Answers the scene (whose events are what the peer sends us) and
    /// what it sends `sibling`: a peer sends an individual what that individual may see, so the
    /// document's events reach `sibling` too, and a sibling's own session is where it gets them.
    pub(crate) async fn founded_with_sibling(
        &self,
        sibling: IndividualId,
    ) -> (Scene, Vec<StaticEvent<Ref>>) {
        let scene = self.unshared().await;
        self.introduce_to(sibling, &scene.founder).await;
        self.grant(&scene, Power::Admin).await;
        scene
            .founder
            .add_member(Identifier::from(sibling), scene.doc, Power::Edit)
            .await
            .expect("the founder adds the sibling");
        let events = self.events_for_us(&scene).await;
        let for_sibling = self.events_for(sibling, &scene).await;
        (Scene { events, ..scene }, for_sibling)
    }
}

/// A handle on the driver that acts as one of our individuals: the calls that name who acts
/// (naming a view, a membership change, an ingest, a serve, a founding, a card) are made as it,
/// and every other call is the driver's own ([`Deref`](std::ops::Deref) to [`Handle`], also
/// the [`Cipher`], which is what the Document and coordinator loops are given).
#[derive(Clone)]
pub(crate) struct Mine {
    pub handle: Handle,
    pub us: IndividualId,
}

impl std::ops::Deref for Mine {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.handle
    }
}

impl Mine {
    /// The same driver, acting as `who`.
    pub(crate) fn as_(&self, who: IndividualId) -> Mine {
        Mine {
            handle: self.handle.clone(),
            us: who,
        }
    }

    /// Encrypt `plains` for `doc` as the individual this handle acts as, which is the one the
    /// tests name their documents as ([`Mine::name_doc`]).
    pub(crate) async fn prepare_encrypt(
        &self,
        doc: DocId,
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        crate::cipher::Cipher::prepare_encrypt(self, doc, self.us, plains).await
    }

    pub(crate) async fn name_doc(&self, doc: DocId, keyhive_doc: DocumentId) {
        self.handle.name_doc(doc, keyhive_doc).await;
    }

    /// [`Handle::epoch_key`](crate::keyhive_driver::Handle::epoch_key) for the individual this
    /// handle acts as.
    pub(crate) async fn epoch_key(&self, doc: DocId) -> Option<crate::keyhive_driver::EpochKey> {
        self.handle.epoch_key(doc, self.us).await
    }

    /// [`Handle::epoch_key_for`](crate::keyhive_driver::Handle::epoch_key_for) for the individual
    /// this handle acts as.
    pub(crate) async fn epoch_key_for(
        &self,
        doc: DocId,
        epoch: crate::keyhive_driver::EpochId,
    ) -> Option<keyhive_crypto::symmetric_key::SymmetricKey> {
        self.handle.epoch_key_for(doc, self.us, epoch).await
    }

    pub(crate) async fn membership(
        &self,
        change: crate::keyhive_driver::Membership,
    ) -> Result<(), crate::keyhive_driver::MembershipError> {
        self.handle.membership(self.us, change).await
    }

    pub(crate) async fn ingest(
        &self,
        from: crate::keyhive_boundary::SessionId,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), crate::keyhive_driver::MembershipError> {
        // Test sessions are never opened, so there is no peer to name: the batch is taken to come
        // from whoever issued its first event, as a peer's honest round leads with its own.
        let peer = events.first().map_or([0; 32], |event| match event {
            StaticEvent::PrekeysExpanded(signed) => signed.issuer().to_bytes(),
            StaticEvent::PrekeyRotated(signed) => signed.issuer().to_bytes(),
            StaticEvent::CgkaOperation(signed) => signed.issuer().to_bytes(),
            StaticEvent::Delegated(signed) => signed.issuer().to_bytes(),
            StaticEvent::Revoked(signed) => signed.issuer().to_bytes(),
        });
        self.handle.ingest(self.us, from, peer, events).await
    }

    pub(crate) async fn welcome(
        &self,
        group: Identifier,
        device: Identifier,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), crate::keyhive_driver::MembershipError> {
        self.handle.welcome(self.us, group, device, events).await
    }

    pub(crate) async fn serve(
        &self,
        request: crate::keyhive_boundary::ServeRequest,
    ) -> Result<crate::keyhive_boundary::Served, crate::cipher::Refused> {
        self.handle.serve(self.us, request).await
    }

    pub(crate) async fn found_document(
        &self,
        doc: DocId,
        reserved: Option<ed25519_dalek::SigningKey>,
        founding: &Founding,
    ) -> Result<Founded, crate::keyhive_driver::MembershipError> {
        let reserved = reserved.map(crate::cipher::ReservedKey::new);
        self.handle
            .found_document(self.us, doc, reserved.as_ref(), founding, None)
            .await
    }

    pub(crate) async fn found_group(
        &self,
        founding: &Founding,
    ) -> Result<keyhive_core::principal::group::id::GroupId, crate::keyhive_driver::MembershipError>
    {
        self.handle.found_group(self.us, founding).await
    }

    pub(crate) async fn receive_contact_card(
        &self,
        from: crate::keyhive_boundary::SessionId,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Result<(), crate::keyhive_driver::MembershipError> {
        self.handle.receive_contact_card(self.us, from, card).await
    }

    pub(crate) fn session_opened(
        &self,
        session: crate::keyhive_boundary::SessionId,
        principal: Identifier,
    ) {
        self.handle.session_opened(session, principal, self.us);
    }
}

impl crate::cipher::Cipher for Mine {
    async fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> Result<crate::cipher::Prepared, crate::cipher::Refused> {
        self.handle.prepare_encrypt(doc, by, plains).await
    }

    fn settle(&self, token: u64, applied: bool) {
        self.handle.settle(token, applied);
    }

    async fn commit_plan(
        &self,
        op: &crate::cipher::PlanOp,
        entries: crate::cipher::PlanEntries,
        rows: Option<crate::executor::Rows>,
    ) -> Result<crate::executor::Executed, crate::keyhive_driver::PlanStop> {
        self.handle.commit_plan(op, entries, rows).await
    }

    async fn decrypt(
        &self,
        doc: DocId,
        sealed: Vec<crate::cipher::Sealed>,
    ) -> Result<Vec<crate::cipher::Opened>, crate::cipher::Refused> {
        self.handle.decrypt(doc, sealed).await
    }

    async fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(sedimentree_core::loose_commit::id::CommitId, Vec<u8>)>,
    ) -> Result<Option<(IndividualId, Plain)>, crate::cipher::Refused> {
        self.handle.checkpoint(doc, heads).await
    }
}

/// Drive `world`'s hive with a loop beside `body`, which acts as the world's first individual,
/// and return what the body returned and how the loop ends. The loop ends, with
/// [`Exit::Closed`], when the body drops the handle.
pub(crate) async fn driven<D, T, Fut>(
    world: &World<D>,
    config: BoundaryConfig,
    body: impl FnOnce(Mine, async_channel::Receiver<Notice>) -> Fut,
) -> (T, Exit)
where
    D: SqliteDb,
    Fut: Future<Output = T>,
{
    driven_idle(
        world,
        config,
        crate::keyhive_driver::Config::default().idle,
        body,
    )
    .await
}

/// [`driven`], closing an instance idle for `idle`.
pub(crate) async fn driven_idle<D, T, Fut>(
    world: &World<D>,
    config: BoundaryConfig,
    idle: std::time::Duration,
    body: impl FnOnce(Mine, async_channel::Receiver<Notice>) -> Fut,
) -> (T, Exit)
where
    D: SqliteDb,
    Fut: Future<Output = T>,
{
    let (handle, notices, run) = Handle::attach(
        config,
        idle,
        crate::Observer::default(),
        // Use the timer's clock, including when a test pauses Tokio time.
        Arc::new(|| tokio::time::Instant::now().into_std()),
        Arc::clone(&world.hive),
        Arc::default(),
    );
    let mine = Mine {
        handle,
        us: world.us,
    };
    let (exit, out) = futures::join!(run, body(mine, notices));
    (out, exit)
}

/// A boundary configuration whose debounce is short enough for a test to wait through.
pub(crate) fn quick() -> BoundaryConfig {
    BoundaryConfig {
        debounce: std::time::Duration::from_millis(1),
        max_delay: std::time::Duration::from_millis(5),
        ..BoundaryConfig::default()
    }
}

/// An automerge change, and the document it was made on, which makes the next ones.
pub(crate) struct Author(automerge::AutoCommit);

impl Author {
    pub(crate) fn new() -> Self {
        Self(automerge::AutoCommit::new())
    }

    /// The next change, as a commit to encrypt: it sets `key` and depends on the one before, which
    /// are its content reference and its predecessors.
    pub(crate) fn change(&mut self, key: &str) -> Plain {
        use automerge::transaction::Transactable;
        self.0
            .put(automerge::ROOT, key, 1_i64)
            .expect("the author writes");
        self.0.commit();
        let change = self
            .0
            .get_last_local_change()
            .expect("the change just made");
        super::conformance::plain_of(&change)
    }
}

/// Found a document on our hive through the handle, the way a create does, named [`DOC`]: what a
/// peer founding one and our ingesting what it sends stood in for.
pub(crate) async fn found(handle: &Mine) -> DocumentId {
    match handle
        .found_document(DOC, None, &Founding::default())
        .await
        .expect("the founding commits")
    {
        Founded::Document { id, created: true } => id,
        other => panic!("a fresh founding makes a document: {other:?}"),
    }
}

/// Start a driver over `world`'s database through the public [`Handle::start`] (which opens an
/// instance when it first needs one, as a node does), and run `body` beside it. The loop ends, with [`Exit::Closed`],
/// when the body drops the handle.
pub(crate) async fn started<D, T, Fut>(
    world: &World<D>,
    body: impl FnOnce(Mine, async_channel::Receiver<Notice>) -> Fut,
) -> (T, Exit)
where
    D: SqliteDb,
    Fut: Future<Output = T>,
{
    let (handle, notices, run) = Handle::start(
        crate::keyhive_driver::Config {
            boundary: quick(),
            event_memory: 64,
            ..crate::keyhive_driver::Config::default()
        },
        Arc::new(web_time::Instant::now),
        world.db.clone(),
        world.parts.clone(),
        crate::keyhive_driver::Embedding {
            individuals: Arc::clone(&world.keys) as Arc<dyn Individuals<MemorySigner>>,
            make_rng: Arc::new(|| OsRng),
            founder: None,
        },
        partitions(),
        Arc::default(),
    );
    let mine = Mine {
        handle,
        us: world.us,
    };
    let (exit, out) = futures::join!(run, body(mine, notices));
    (out, exit)
}
