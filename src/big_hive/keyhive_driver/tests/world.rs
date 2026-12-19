//! The fixture: our hive on a database, driven by a loop, and peer keyhives in memory.

use std::sync::Arc;

use big_automata::ObjKey;
use big_automata::PartKey;
use big_automata_sqlite::SqlitePartStore;
use future_form::Sendable;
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
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::Handle;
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

pub(crate) fn kek() -> Kek {
    Kek::new(1, [7; 32])
}

pub(crate) fn partitions() -> Partitions {
    Partitions {
        object: |doc| ObjKey::new(&doc.to_bytes()),
        frontier: |doc| ObjKey::new(&[b"frontier/".as_slice(), &doc.to_bytes()].concat()),
        frontier_part: crate::executor::frontier_part,
        part: |who| PartKey::new(&who.to_bytes()),
        peer: |who| big_automata::PeerKey::new(&who.to_bytes()),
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

/// Our hive on a database `D`, and what the tests read it with.
pub(crate) struct World<D: SqliteDb> {
    pub db: D,
    pub signer: MemorySigner,
    pub us: IndividualId,
    pub parts: SqlitePartStore<D>,
    pub hive: Arc<Hive<D, MemorySigner, OsRng>>,
}

impl<D: SqliteDb> World<D> {
    /// Our identity written to `db` as a keyhive that was just generated leaves it, and an
    /// instance opened over it.
    pub(crate) async fn on(db: D) -> Self {
        // The hive's identity is the key its node signs sedimentree commits with, as in
        // production, so what a test's Document commits is authored by an identity that founded
        // the documents it writes (and so is an editor of them).
        let signer = MemorySigner(ed25519_dalek::SigningKey::from_bytes(
            &crate::e2e::SIGNER_SEED,
        ));
        let keyhive = peer_with(signer.clone()).await;
        let identity = keyhive.identity().await;
        let store = SqliteKeyhiveStore::<Ref, D>::new(db.clone(), kek());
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
        D::commit(tx).await.unwrap();
        let parts = SqlitePartStore::open(db.clone(), Arc::new(web_time::Instant::now))
            .await
            .unwrap();
        Self {
            hive: Self::instance(&db, &parts, &signer).await,
            db,
            signer,
            us: keyhive.id(),
            parts,
        }
    }

    async fn instance(
        db: &D,
        parts: &SqlitePartStore<D>,
        signer: &MemorySigner,
    ) -> Arc<Hive<D, MemorySigner, OsRng>> {
        Arc::new(
            Hive::open(
                db.clone(),
                parts.clone(),
                kek(),
                signer.clone(),
                Arc::new(|| OsRng),
                partitions(),
                crate::keyhive_driver::MemberHook::new(),
                64,
            )
            .await
            .expect("the hive opens"),
        )
    }

    /// A new instance over the same database, as after a restart.
    pub(crate) async fn restart(&mut self) {
        self.hive = Self::instance(&self.db, &self.parts, &self.signer).await;
    }

    /// Our identifier, as a peer names us.
    pub(crate) fn identifier(&self) -> Identifier {
        self.us.into()
    }

    /// A peer founds a document, knowing us but not having made us a member: nothing of it is
    /// ours to see yet ([`Scene::events`] is empty; [`World::grant`] and [`World::events_for_us`] are what a grant does and sends).
    pub(crate) async fn unshared(&self) -> Scene {
        let founder = peer().await;
        let store = SqliteKeyhiveStore::<Ref, D>::new(self.db.clone(), kek());
        let reader = self.db.begin_read().await.unwrap();
        let ours = store
            .session(&reader)
            .load_prekey_ops(self.us)
            .await
            .unwrap();
        D::end_read(reader).await.unwrap();
        for op in &ours {
            founder.receive_prekey_op(op).await.unwrap();
        }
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
        scene
            .founder
            .events_for_agent(self.identifier())
            .await
            .expect("the founder serves us")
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
}

/// Drive `world`'s instance with a loop beside `body`, and return what the body returned and how
/// the loop ended. The loop ends, with [`Exit::Closed`], when the body drops the handle.
pub(crate) async fn driven<D, T, Fut>(
    world: &World<D>,
    config: BoundaryConfig,
    body: impl FnOnce(Handle, async_channel::Receiver<Notice>) -> Fut,
) -> (T, Exit)
where
    D: SqliteDb,
    Fut: Future<Output = T>,
{
    let (handle, notices, run) = Handle::attach(
        config,
        Arc::new(web_time::Instant::now),
        Arc::clone(&world.hive),
    );
    let (exit, out) = futures::join!(run, body(handle, notices));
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
pub(crate) async fn found(handle: &Handle) -> DocumentId {
    match handle
        .found_document(DOC, None, &Founding::default())
        .await
        .expect("the founding commits")
    {
        Founded::Document { id, created: true } => id,
        other => panic!("a fresh founding makes a document: {other:?}"),
    }
}

/// Start a driver over `world`'s database through the public [`Handle::start`] (which opens its
/// own instance, as a node does), and run `body` beside it. The loop ends, with [`Exit::Closed`],
/// when the body drops the handle.
pub(crate) async fn started<D, T, Fut>(
    world: &World<D>,
    body: impl FnOnce(Handle, async_channel::Receiver<Notice>) -> Fut,
) -> (T, Exit)
where
    D: SqliteDb,
    Fut: Future<Output = T>,
{
    let (handle, notices, run) = Handle::start(
        crate::keyhive_driver::Config {
            boundary: quick(),
            event_memory: 64,
        },
        Arc::new(web_time::Instant::now),
        world.db.clone(),
        world.parts.clone(),
        kek(),
        world.signer.clone(),
        Arc::new(|| OsRng),
        partitions(),
        crate::keyhive_driver::MemberHook::new(),
    )
    .await;
    let (exit, out) = futures::join!(run, body(handle, notices));
    (out, exit)
}
