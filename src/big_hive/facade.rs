//! The hive's public face: [`BigHive`], the one object an application opens, and
//! [`BigDocHandle`], the handle on one document. It is a port of `big_repo`'s `BigRepo` and
//! `BigDocHandle`, keeping the old names where the meaning carries over, and every other module of
//! this crate is the machinery under it. End-to-end tests drive the hive through this and
//! nothing below it.
//!
//! This is the **document face**: a document is a live automerge object that is hydrated,
//! read and written with closures. (A key-value datum face for the cabinet is a direction under
//! evaluation, not built here.)
//!
//! # Opening
//!
//! [`BigHive::open`] builds and starts everything a node's replicated state needs, in this order,
//! and [`BigHive::shutdown`] stops it in the reverse order, panicking if any loop trapped:
//!
//! 1. the individuals the database holds ([`BigHive::individuals`]), read from its registry: none
//!    is opened yet, and a new one comes from [`BigHive::register_individual`], which writes its
//!    key pairs and prekey operations in one transaction from what the embedder holds for it;
//! 2. the keyhive driver, which owns one keyhive instance per individual, opened when the
//!    individual is first acted as and closed when idle;
//! 3. the notice pump, which forwards what the keyhive driver tells the Hub (a document's key
//!    epoch or readers moved) to [`HubHandle::epoch_moved`](crate::hub::driver::HubHandle::epoch_moved),
//!    and turns a trapped storage fault into a panic;
//! 4. the Write coordinator;
//! 5. the Hub, which starts and stops the Document loops as callers and the change feed want them.
//!
//! Opening starts no network. [`BigHive::serve`] starts the node of an individual, each with its
//! own shutdown (see the `net` module), and every node is shut down before the hive.
//!
//! The Document loops and every other loop are spawned through `n0_future`, so the same code runs
//! natively and in the browser, and every future is plain `Send`.
//!
//! Opening over a database that a hive ran on is a restart: nothing but the database carries over,
//! and the Hub resumes its change feed from its saved cursor.
//!
//! # What the embedder brings
//!
//! The [`Embedder`] gives the database (already migrated, see [`BigHive::migrations`]), the clock,
//! entropy, and per individual the seed and the key-encryption keys. The hive never makes a key
//! and keeps none in its database: keeping them is the embedder's (secret material lives outside
//! the database), and the hive asks whenever it opens an individual.
//!
//! # Individuals and documents
//!
//! The hive is a service over several individuals (keyhive's key-holding agents, one per
//! drawer, say) sharing one database, one Keyline and one copy of everything public. They are
//! perfectly connected: one Document machine per document, whichever of them stand over it. A
//! **write** names its writer (`by`: the signature, the automerge actor and the standing it is
//! judged by), **interest** names the individual that asks peers, and a **read** names none: it is
//! authorized when some registered individual stands at `Read` or more (one Keyline snapshot,
//! recomputed on access moves and when an individual is registered) and refused as unreadable
//! when none does. Nothing is opened as, and no handle stands for, an individual (see
//! [`directory`]).
//!
//! # Documents
//!
//! A document is named to callers by its keyhive [`DocumentId`], as in `big_repo`; the machines'
//! `u64` is private to the hive (see [`directory`]). [`BigHive::get_doc`] answers a handle on a
//! document the hive holds. [`BigHive::create_doc`] founds one.
//!
//! The law of the registry: a number the hive has persisted for a document is one a founding
//! committed or a peer sent. A founding writes its row in its own transaction, so it cannot
//! leave one behind by failing or by a crash, and [`BigHive::doc_ids`] never lists a document
//! whose founding has not committed.
//!
//! # What a write is now
//!
//! `big_repo`'s `with_document` ran the caller's closure on the live document under a synchronous
//! lock: the caller had the document to itself, and remote changes waited. That is not what
//! [`BigDocHandle::edit`] does, and a caller must not assume it does:
//!
//! - The closure runs on the document's own loop, which is single-threaded, so it still sees one
//!   consistent document while it runs, and its transaction is committed on the live document.
//!   Nothing is cloned; the change's bytes are taken from the commit and persisted.
//! - The document is *not* held across the persist for writers' benefit: reads are held while the
//!   local change is not yet durable, but **remote changes may be applied while a local write is in
//!   flight** (automerge merges in any order). Code that read the document, awaited, and then wrote
//!   on the assumption that nothing changed in between must say so in the write: write at the
//!   heads that were read ([`DocEdit::at`]), which is refused if the document does not hold them,
//!   or compare the heads inside the closure.
//! - If the persist fails the document is hydrated again from storage, and the write is
//!   reported failed.
//! - The closure gets a transaction, not the `&mut Automerge` of `big_repo`. It is at the
//!   document's *current* heads unless the write names others ([`DocEdit::at`]), and the commit
//!   takes the options the write names ([`DocEdit::commit_with`]: the message and time that
//!   are part of the change).
//! - A failure of the caller's own is typed: a closure returns it as
//!   [`OpError::Typed`](crate::document::OpError::Typed) and [`BigDocHandle::edit`] hands it back,
//!   as the caller's `E`, in the error ([`Rejected::Aborted`]).
//!   of `big_repo`, so it cannot pin a transaction to older heads.
//! - Writes of several documents at once ([`Plan`], [`BigHive::write_docs`]) commit all or nothing,
//!   over the same path (`HubHandle::submit`) that every single-document write
//!   takes with N = 1. There is no lock on the caller's side: the Write coordinator's admission is
//!   the exclusion, and it cannot deadlock (see [`plan`]'s docs).

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;

use big_automata::kit::Clock;
use big_automata::kit::Rng;
use big_automata::part_store::Holding;
use big_automata::part_store::SharedPolicy;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::Rev;
use future_form::Sendable;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use keyhive_content::store::memory::MemoryCiphertextStore;
use keyhive_core::content::heads::ContentHeads;
use keyhive_core::keyhive::Keyhive;
use keyhive_core::listener::no_listener::NoListener;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::group::id::GroupId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::membered::id::MemberedId;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::memory::MemorySigner as KeyhiveSigner;
use keyhive_sqlite::KekSource;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::power::Power;
use keyline_sqlite::SqliteKeyline;
use n0_future::task::JoinHandle;
use n0_future::task::JoinSet;
use rand08::RngCore as _;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::depth::DepthMetric;
use sqlite_rs::Migration;
use sqlite_rs::SqliteDb;
use subduction_crypto::signer::memory::MemorySigner as SubductionSigner;
use tokio::sync::broadcast;
use tokio::sync::mpsc;

use crate::backend::Backend as _;
use crate::backend::SqliteBackend;
use crate::coordinator;
use crate::coordinator::DocId;
use crate::coordinator::Entry;
use crate::coordinator::PlanError;
use crate::coordinator::driver::CoordinatorHandle;
use crate::declared::HiveNamespaces as _;
use crate::declared::HivePartStore;
use crate::declared::PartitionState;
use crate::document::Epoch;
pub use crate::document::NotYet;
use crate::document::Rejected;
use crate::document::Work;
use crate::document::Written;
use crate::document::driver::DocumentHandle;
pub use crate::document::driver::Notified;
use crate::executor::Executor;
use crate::executor::Fault;
use crate::executor::Trap;
use crate::hub::Availability;
use crate::hub::Draining;
use crate::hub::driver::HubHandle;
use crate::hub::driver::Registry;
use crate::hub::driver::Spawn;
use crate::keyhive_driver::Embedding;
use crate::keyhive_driver::Exit;
use crate::keyhive_driver::Founded;
use crate::keyhive_driver::Founder;
use crate::keyhive_driver::Founding;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::KeyUnavailable;
use crate::keyhive_driver::Membership;
use crate::keyhive_driver::MembershipError;
use crate::keyhive_driver::Notice;
use crate::keyhive_driver::Partitions;
use crate::keyhive_driver::Principal;
use crate::keyhive_driver::Ref;
use crate::keyhive_driver::Roots;
use crate::scope::GroupScope;
use crate::scope::ScopeCell;
use crate::translate::Directory;
use crate::translate::Genesis;
use crate::translate::Translator;

mod admission;
pub use admission::AcceptLimits;
pub use admission::Admission;

pub mod certificates;

mod connection;
pub use connection::Connection;
pub use connection::Ended;

mod content;
pub use content::Backoff;
pub use content::PeerRpc;

pub(crate) mod directory;
use directory::DocDirectory;

mod interest;
pub use interest::Interest;
pub use interest::OpenOptions;
pub use interest::Subject;

mod net;
use net::Connections;
pub use net::NetError;
pub use net::NodeEphemeral;
pub use net::NodeSubscription;
pub use net::ReplaceError;
pub use net::ServingNode;
use net::SlotRounds;

mod plan;
pub use plan::MembershipBatch;
pub use plan::Plan;
pub use plan::PlanOutputs;
pub use plan::Slot;

mod prekey_bundle;
pub use prekey_bundle::PrekeyBundle;
pub use prekey_bundle::PrekeyBundleError;

mod spawn;
#[cfg(test)]
pub(crate) use spawn::NodeSpawn;

mod sync;
pub use sync::SyncDocError;
pub use sync::SyncDocReceipt;
pub use sync::SyncKeyhiveError;

#[cfg(any(test, feature = "test-support"))]
mod test_link;
#[cfg(any(test, feature = "test-support"))]
pub use test_link::connect_in_memory;

mod edit;
pub use edit::DocEdit;
pub use edit::Edited;

/// What a write or a read closure returns, erased: the hive's machines carry one output type, and
/// the typed methods of [`BigDocHandle`] put their own in and take it back out.
type Output = Box<dyn Any + Send>;

/// The Hub's peers and principals are subduction peer ids: a peer is the key it signs handshakes
/// with, and the principal of every session is the node's own.
type Peer = subduction_core::peer::id::PeerId;

/// The 32 bytes an individual's keys derive from: its Ed25519 key, which is its keyhive signer
/// (certificates, CGKA and prekey operations) and its subduction signer (sedimentree commits,
/// fragments and handshakes) at once. The embedder holds it; the hive asks for it
/// ([`Embedder::seed`]) whenever it opens the individual and keeps no copy in its database. It
/// is zeroed when dropped and prints nothing.
pub struct Seed(zeroize::Zeroizing<[u8; 32]>);

impl Seed {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(zeroize::Zeroizing::new(bytes))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl std::fmt::Debug for Seed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Seed(..)")
    }
}

/// What the embedder brings to [`BigHive::open`]. The hive never makes a seed, a key-encryption
/// key or entropy of its own: it asks for them here, whenever it needs one, so the embedder
/// decides where each lives (a keyring natively, the host's own table in a browser) and the
/// database holds none of them. The hive owns the embedder from `open` on, because it asks long
/// after.
///
/// # What production decides, and what has a default
///
/// Every method but one has no default, because each is a decision the hive cannot make for the
/// embedder and a wrong guess loses data or security:
///
/// - **Where the secrets live** ([`seed`](Self::seed), [`keks`](Self::keks)). The seed of an
///   individual is its identity and its signing key; the key-encryption keys wrap the secret
///   columns of the keyhive store. Both must come back the same on every start (a changed seed is
///   another individual, and a lost key-encryption key leaves the stored secrets unreadable for
///   good), and neither is ever written to [`db`](Self::db). A keyring that is locked, or holds
///   nothing for `who`, answers [`KeyUnavailable`], which [`BigHive::register_individual`] and
///   [`BigHive::serve`] pass on: the individual is not registered or served until it can.
/// - **Where the data lives** ([`db`](Self::db)), already migrated to the schemas of
///   [`BigHive::migrations`]: the hive never creates or migrates the database, so the embedder
///   chooses the file (or the browser's origin-private store) and when it is upgraded.
/// - **Entropy** ([`rng`](Self::rng)): a cryptographically secure generator, fresh for each use.
///   Keyhive draws prekeys, leaf keys and every document's key from it. A seeded generator is for
///   a simulation only, where it is what makes a run replay.
/// - **Time** ([`clock`](Self::clock), [`wall`](Self::wall)): the monotonic clock every timer and
///   machine reads (the process's own, in production; a virtual one in a simulation) and the wall
///   clock two nodes compare handshake stamps by, which must be close to the peers'.
///
/// The one default is [`observer`](Self::observer): nobody listens. A simulation overrides it to
/// record a trace; production leaves it unless it wants one.
///
/// What [`Config`] decides is separate and has defaults for every field (`Config::default()`):
/// the Hub's grace periods, the coordinator's, keyhive's idle time, the retry backoff, the
/// group-part worker's chunks, and [`automerge_heads_scope`](Config::automerge_heads_scope)
/// (every document). The one field whose default a production embedder usually replaces is
/// [`actor_base`](Config::actor_base): `None` gives each view an actor unique to the process,
/// which a reader of a change cannot map back to an individual and which is not stable across
/// restarts, so a caller that attributes changes by their actor chooses its own.
pub trait Embedder: Send + Sync + 'static {
    /// The database, with every schema of [`BigHive::migrations`] applied.
    type Db: SqliteDb;
    /// Where the key-encryption keys of an individual's secret columns come from.
    type Keks: KekSource + Clone;
    /// The entropy keyhive draws on (prekeys, leaf keys, a document's key).
    type Rng: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static;

    /// The database the hive runs on, already migrated: see the
    /// [trait docs](Self#what-production-decides-and-what-has-a-default).
    fn db(&self) -> Self::Db;

    /// The injected time every machine and timer reads: monotonic and local to this process.
    fn clock(&self) -> Clock;

    /// The wall clock: seconds since the Unix epoch, which a handshake and an ephemeral message
    /// are stamped with and a peer's stamp is checked against. It is the one clock two nodes
    /// compare, so it is its own method: [`clock`](Self::clock) is monotonic and local.
    fn wall(&self) -> crate::ephemeral::WallClock;

    /// Where the drivers and the handles report what they feed, command and answer
    /// ([`observe`](crate::observe)). Nobody by default: a simulation overrides it to record a
    /// trace.
    fn observer(&self) -> crate::Observer {
        crate::Observer::default()
    }

    /// Fresh randomness, made for each use: cryptographically secure in production.
    fn rng(&self) -> Self::Rng;

    /// The seed of `who`: asked when `who` is registered and each time its keyhive is opened,
    /// and dropped with it. The hive checks that the seed's public key is `who` and panics if it
    /// is not: that is an embedder bug, not a condition of the world. [`KeyUnavailable`] is the
    /// condition: the keyring is locked or holds none.
    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>>;

    /// The key-encryption keys that wrap the data-encryption keys of `who`'s secrets: the same
    /// keys every time for the same individual (a rotation keeps the versions it has not yet
    /// re-wrapped, [`KekSource`]).
    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Self::Keks, KeyUnavailable>>;
}

#[derive(Debug, Clone, Default)]
pub struct Config {
    pub hub: crate::hub::driver::Config,
    pub coordinator: coordinator::Config,
    pub keyhive: crate::keyhive_driver::Config,
    /// How fast the content path retries a part pull or a tree pull that failed.
    pub backoff: Backoff,
    /// How many connections each serving node accepts ([`ServingNode::admit`]).
    pub accept: AcceptLimits,
    /// The automerge actor each view of a document is written under, which the embedder chooses:
    /// big_cabinet uses the individual's key and a tag of the document id, so that its
    /// attribution gate can read the individual back out of a change. It must be the same every
    /// time it is asked for one view and at least [`ACTOR_TAG`](crate::hub::ACTOR_TAG) bytes
    /// long, and no two individuals or nodes may give the same actor to writers of one document,
    /// which naming the individual in it ensures. The hive uses it for every machine of the
    /// view, so a view's actors do not pile up as it is evicted and loaded; after a commit whose
    /// outcome is unknown it derives another from it that keeps all but the last
    /// [`ACTOR_TAG`](crate::hub::ACTOR_TAG) bytes (hub law 12). `None` is an actor unique to this
    /// process.
    pub actor_base: Option<ActorBase>,
    /// Which group parts' documents the hive materializes and publishes heads for, to begin with;
    /// [`BigHive::set_automerge_heads_scope`] changes it while the hive runs. See [`crate::scope`].
    pub automerge_heads_scope: GroupScope,
    /// How the worker that derives indexed group parts' membership chunks its work.
    pub group_parts: crate::group_parts::Config,
}

/// The embedder's choice of base actor for the writes of an individual to a document, by the
/// individual writing and the document's keyhive id ([`Config::actor_base`]).
#[derive(Clone)]
pub struct ActorBase(Arc<dyn Fn(IndividualId, DocumentId) -> automerge::ActorId + Send + Sync>);

impl ActorBase {
    pub fn new(
        base: impl Fn(IndividualId, DocumentId) -> automerge::ActorId + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(base))
    }
}

impl std::fmt::Debug for ActorBase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ActorBase(..)")
    }
}

/// The keys of the individuals the hive has opened, which the machines that act as an individual
/// read without asking the embedder again: the translator signs a write as its view's individual,
/// the executor seals a plan's rows under its key-encryption keys, a node signs handshakes as its
/// individual. An individual is entered when the keyhive driver first opens its instance (every
/// write is encrypted by that instance first), or when a node is started for it, and stays for
/// the life of the hive: the embedder is asked when the individual is opened, and these are the
/// copies the hive made of what it was handed.
#[derive(Default)]
struct Opened {
    /// Written by whichever machine first opens an individual (the keyhive driver's loop, a node
    /// start) and read by the translator, the executor and the nodes, each on its own loop, so
    /// the table is shared. It only grows and every use is one lookup or insert with no await, so
    /// `std` mutexes. (The old runtime held a single identity seed in its `Config`, with no table
    /// to share: `node_identity_seed`, `big_repo/lib.rs:219`.)
    signers: Mutex<BTreeMap<IndividualId, SubductionSigner>>,
    keks: Mutex<BTreeMap<IndividualId, Arc<dyn KekSource>>>,
}

impl Opened {
    fn signer(&self, who: IndividualId) -> SubductionSigner {
        self.signers
            .lock()
            .expect("never held across a panic")
            .get(&who)
            .cloned()
            .expect("an individual is opened before it signs")
    }

    fn keks(&self, who: IndividualId) -> Arc<dyn KekSource> {
        Arc::clone(
            self.keks
                .lock()
                .expect("never held across a panic")
                .get(&who)
                .expect("an individual is opened before it seals"),
        )
    }

    /// `who`'s keyhive store over `db`, sealed by `who`'s key-encryption key.
    fn store<D: SqliteDb>(&self, db: &D, who: IndividualId) -> SqliteKeyhiveStore<Ref, D> {
        SqliteKeyhiveStore::new(db.clone(), who, self.keks(who))
    }
}

/// The embedder as the hive uses it: what the keyhive driver opens an individual with
/// ([`Individuals`](crate::keyhive_driver::Individuals)), and what the facade registers and serves
/// with ([`Keyring`], which is object safe so the hive need not be generic over the embedder).
struct Keys<E: Embedder> {
    embedder: Arc<E>,
    opened: Arc<Opened>,
}

impl<E: Embedder> Keys<E> {
    fn new(embedder: &Arc<E>, opened: &Arc<Opened>) -> Arc<Self> {
        Arc::new(Self {
            embedder: Arc::clone(embedder),
            opened: Arc::clone(opened),
        })
    }

    /// The seed and keyhive signer of `who`, asking the embedder for its seed, and entering the
    /// individual's subduction signer in [`Opened`]. A seed that is not `who`'s is the embedder's
    /// bug.
    async fn open_seed(&self, who: IndividualId) -> Result<(Seed, KeyhiveSigner), KeyUnavailable> {
        let seed = self.embedder.seed(who).await?;
        let signing = ed25519_dalek::SigningKey::from_bytes(&seed.0);
        assert_eq!(
            IndividualId::try_from(signing.verifying_key()).expect("a signing key is a valid key"),
            who,
            "the embedder's seed for an individual is not that individual's"
        );
        self.opened
            .signers
            .lock()
            .expect("never held across a panic")
            .insert(who, SubductionSigner::from_bytes(&seed.0));
        Ok((seed, KeyhiveSigner(signing)))
    }

    /// The keyhive signer of `who`, asking the embedder for its seed, and entering the individual's
    /// subduction signer in [`Opened`]. A seed that is not `who`'s is the embedder's bug.
    async fn open(&self, who: IndividualId) -> Result<KeyhiveSigner, KeyUnavailable> {
        self.open_seed(who).await.map(|(_, signer)| signer)
    }

    async fn key_encryption_keys(
        &self,
        who: IndividualId,
    ) -> Result<Arc<dyn KekSource>, KeyUnavailable> {
        let keks: Arc<dyn KekSource> = Arc::new(self.embedder.keks(who).await?);
        self.opened
            .keks
            .lock()
            .expect("never held across a panic")
            .insert(who, Arc::clone(&keks));
        Ok(keks)
    }
}

impl<E: Embedder> crate::keyhive_driver::Individuals<KeyhiveSigner> for Keys<E> {
    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<KeyhiveSigner, KeyUnavailable>> {
        self.open(who).boxed()
    }

    fn keks(&self, who: IndividualId) -> BoxFuture<'_, Result<Arc<dyn KekSource>, KeyUnavailable>> {
        self.key_encryption_keys(who).boxed()
    }
}

/// What the facade asks of the embedder beyond what the driver opens an individual with.
trait Keyring: Send + Sync {
    /// Make sure the database holds `who`: its keyhive individual's key pairs and prekey
    /// operations (which a freshly generated keyhive has announced to nobody and a later open
    /// needs) and its registry row, written in one transaction, so a crash leaves all of it or
    /// none. Idempotent, and a registered individual is not asked for entropy.
    fn register(&self, who: IndividualId) -> BoxFuture<'_, Result<(), KeyUnavailable>>;

    /// Import `bundle`'s prekey pair(s) and signed prekey operations in one transaction, recording
    /// `who` in `hive_frozen_individual` and `frozen_set` when `frozen` is `true`.
    fn register_imported<'a>(
        &'a self,
        bundle: &'a PrekeyBundle,
        frozen: bool,
        frozen_set: &'a Mutex<BTreeSet<IndividualId>>,
    ) -> BoxFuture<'a, Result<(), KeyUnavailable>>;

    /// Export a [`PrekeyBundle`] from `who`'s seed, stored prekey operations, and only the share
    /// key pairs referenced by those prekey operations.
    fn export_bundle(
        &self,
        who: IndividualId,
    ) -> BoxFuture<'_, Result<PrekeyBundle, KeyUnavailable>>;

    /// The subduction signer of `who`, for a node that serves as it.
    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<SubductionSigner, KeyUnavailable>>;

    /// A fresh signing key's bytes, which name a document being founded.
    fn fresh_key(&self) -> [u8; 32];
}

impl<E: Embedder> Keyring for Keys<E> {
    fn register(&self, who: IndividualId) -> BoxFuture<'_, Result<(), KeyUnavailable>> {
        async move {
            let signer = self.open(who).await?;
            let keks = self.key_encryption_keys(who).await?;
            let db = self.embedder.db();
            let store = SqliteKeyhiveStore::<Ref, E::Db>::new(db.clone(), who, keks);
            let reader = db.begin_read().await.expect("a read begins");
            let session = store.session(&reader);
            let listed = session
                .registered_individuals()
                .await
                .expect("the registered individuals load")
                .contains(&who);
            // The secrets, not the prekey operations: those are public, and a peer that knows `who`
            // (another device of theirs, or whoever granted them something) sends them here.
            let pairs = session.load_key_pairs().await.expect("the key pairs load");
            <E::Db>::end_read(reader).await.expect("a read ends");
            if listed {
                return Ok(());
            }
            // An unregistration drops the row that lists it and leaves its keys, which are used again.
            let fresh = if pairs.is_empty() {
                // generating writes nothing to the store it is given: it announces to its
                // listener (here nobody), and `identity` is what the caller keeps
                let fresh = Keyhive::<
                    Sendable,
                    _,
                    Ref,
                    Vec<u8>,
                    MemoryCiphertextStore<Ref, Vec<u8>>,
                    NoListener,
                    E::Rng,
                    SqliteKeyline<ContentHeads<Ref>, E::Db>,
                    SqliteKeyhiveStore<Ref, E::Db>,
                >::generate(
                    signer,
                    MemoryCiphertextStore::new(),
                    NoListener,
                    SqliteKeyline::new(db.clone()),
                    store.clone(),
                    self.embedder.rng(),
                )
                .await
                .expect("a keyhive generates");
                assert_eq!(fresh.id(), who, "the keyhive is the individual's");
                Some(fresh.identity().await)
            } else {
                None
            };
            let tx = db.begin_write().await.expect("a write begins");
            {
                let session = store.session(&tx);
                if let Some(identity) = fresh {
                    session
                        .put_key_pairs(&identity.key_pairs.into_iter().collect::<Vec<_>>())
                        .await
                        .expect("the key pairs are kept");
                    session
                        .append_prekey_ops(who, &identity.prekey_ops)
                        .await
                        .expect("the prekey operations are kept");
                }
                session
                    .register_individual()
                    .await
                    .expect("the individual is registered");
            }
            <E::Db>::commit(tx).await.expect("the individual commits");
            Ok(())
        }
        .boxed()
    }

    fn register_imported<'a>(
        &'a self,
        bundle: &'a PrekeyBundle,
        frozen: bool,
        frozen_set: &'a Mutex<BTreeSet<IndividualId>>,
    ) -> BoxFuture<'a, Result<(), KeyUnavailable>> {
        async move {
            let who = bundle.individual_id();
            let (seed, _) = self.open_seed(who).await?;
            assert_eq!(
                *seed.as_bytes(),
                bundle.seed_bytes(),
                "the embedder's seed for an imported individual does not match the bundle"
            );
            let keks = self.key_encryption_keys(who).await?;
            let db = self.embedder.db();
            let store = SqliteKeyhiveStore::<Ref, E::Db>::new(db.clone(), who, keks);
            let tx = db.begin_write().await.expect("a write begins");
            {
                let session = store.session(&tx);
                session
                    .put_key_pairs(&bundle.key_pairs_vec())
                    .await
                    .expect("the key pairs are kept");
                session
                    .append_prekey_ops(who, &bundle.prekey_ops_vec())
                    .await
                    .expect("the prekey operations are kept");
                session
                    .register_individual()
                    .await
                    .expect("the individual is registered");
                if frozen {
                    crate::sqlite::queries::freeze_individual(
                        &tx,
                        Identifier::from(who).to_bytes().to_vec(),
                    )
                    .await
                    .expect("the frozen individual is recorded");
                }
            }
            if frozen {
                frozen_set
                    .lock()
                    .expect("never held across a panic")
                    .insert(who);
            }
            <E::Db>::commit(tx)
                .await
                .expect("the imported individual commits");
            Ok(())
        }
        .boxed()
    }

    fn export_bundle(
        &self,
        who: IndividualId,
    ) -> BoxFuture<'_, Result<PrekeyBundle, KeyUnavailable>> {
        async move {
            let (seed, _) = self.open_seed(who).await?;
            let keks = self.key_encryption_keys(who).await?;
            let db = self.embedder.db();
            let store = SqliteKeyhiveStore::<Ref, E::Db>::new(db.clone(), who, keks);
            let reader = db.begin_read().await.expect("a read begins");
            let prekey_ops = store
                .session(&reader)
                .load_prekey_ops(who)
                .await
                .expect("the prekey operations load");
            let all_pairs = store
                .session(&reader)
                .load_key_pairs()
                .await
                .expect("the key pairs load");
            <E::Db>::end_read(reader).await.expect("a read ends");

            let mut referenced = BTreeSet::new();
            for op in &prekey_ops {
                match op.as_ref() {
                    keyhive_core::principal::individual::op::KeyOp::Add(add) => {
                        referenced.insert(add.payload().share_key);
                    }
                    keyhive_core::principal::individual::op::KeyOp::Rotate(rot) => {
                        referenced.insert(rot.payload().old);
                        referenced.insert(rot.payload().new);
                    }
                }
            }
            let key_pairs: BTreeMap<_, _> = all_pairs
                .into_iter()
                .filter(|(pk, _)| referenced.contains(pk))
                .collect();
            let ops = prekey_ops.into_iter().map(|op| (*op).clone());
            Ok(
                PrekeyBundle::from_parts(zeroize::Zeroizing::new(*seed.as_bytes()), key_pairs, ops)
                    .expect("a registered individual's stored prekey state and secrets are valid"),
            )
        }
        .boxed()
    }

    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<SubductionSigner, KeyUnavailable>> {
        async move {
            self.open(who).await?;
            Ok(self.opened.signer(who))
        }
        .boxed()
    }

    fn fresh_key(&self) -> [u8; 32] {
        let mut seed = [0u8; 32];
        self.embedder.rng().fill_bytes(&mut seed);
        seed
    }
}

/// An identity to found a document under, known before the document exists
/// ([`BigHive::reserve_doc`]): the caller can put the identity into the content it founds the
/// document with. It holds the document's signing key, in memory only: nothing durable stands
/// behind it, so dropping it abandons it (nothing was written), and a restart forgets it (its
/// identity is then never founded).
///
/// **Only a commit spends a reservation.** A founding takes it by reference ([`NewDoc::reservation`]):
/// the key is never copied out of it. The keyhive run reads the key's seed to sign the founding
/// under, and the founding that commits (or that finds the document made already) drops the key,
/// wiping it, so nothing signs for the document afterwards whoever still holds the reservation. A
/// founding that fails before it commits (a refusal, a plan whose edit failed, the hive
/// draining before the commit) leaves the key in the reservation, which the caller founds under
/// again: the same identity, nothing copied. A founding whose answer was lost may have
/// committed; founding under the reservation again finds out (the document is held, and the
/// founding changes nothing), as does the next start by the identity. It is not `Clone`.
/// Two foundings under one reservation at the same time are a programming error.
pub struct DocReservation {
    id: DocumentId,
    key: Arc<crate::cipher::ReservedKey>,
}

impl DocReservation {
    /// The identity a document founded under this reservation has.
    pub fn id(&self) -> DocumentId {
        self.id
    }

    #[cfg(test)]
    pub(crate) fn is_spent(&self) -> bool {
        self.key.is_spent()
    }
}

impl std::fmt::Debug for DocReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the key is the document's signing authority: only its identity is shown
        f.debug_struct("DocReservation")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// An identity to found a group under, known before the group exists ([`BigHive::reserve_group`]),
/// for a plan whose own entries name the group it founds ([`MembershipBatch::found_group`]). It
/// holds the group's signing key in memory only, under the rules of a [`DocReservation`]: only
/// a commit spends it, a plan that fails before its commit leaves it for a retry under the same
/// identity, and a restart forgets it. A retry whose earlier plan did commit re-signs the same
/// root edges (Ed25519 is deterministic), which store nothing new. It is not `Clone`.
pub struct GroupReservation {
    id: GroupId,
    key: Arc<crate::cipher::ReservedKey>,
}

impl GroupReservation {
    /// The identity a group founded under this reservation has.
    pub fn id(&self) -> GroupId {
        self.id
    }

    #[cfg(test)]
    pub(crate) fn is_spent(&self) -> bool {
        self.key.is_spent()
    }
}

impl std::fmt::Debug for GroupReservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the key is the group's signing authority: only its identity is shown
        f.debug_struct("GroupReservation")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// What a document is founded with ([`BigHive::create_doc`]).
#[derive(Debug, Default)]
pub struct NewDoc<'a> {
    /// Principals (agents, groups or documents) made admins of the document by root edges signed
    /// in the founding itself, so they hold it without a later grant. A group among them governs
    /// the document: its members reach it.
    pub parents: Vec<Identifier>,
    /// Exactly these `(audience, power)` root edges instead of `parents`, which must then be
    /// empty. The founder is a root only if listed, so a document may be founded with nobody at
    /// `Admin` (its root edges are then irrevocable), say the founder and a role at `Edit`.
    /// The founder must still be able to start the document's history: it must be a root
    /// audience (at any power) or an `Admin` of one, or reach it through a role it administers;
    /// keyhive refuses the founding otherwise, which is [`CreateError::Refused`] (peers would deny
    /// the first CGKA operation the founder signs). A root may name a group a membership batch of
    /// the same plan founds ([`GroupRef`]), which is founded before the document. `None` is `parents` as admins beside the
    /// founder, as every founding was before roots were explicit.
    pub roots: Option<Vec<(Principal, Power)>>,
    /// The document's first history. `None` is an empty document. A given `Automerge` document
    /// is the whole of its history: every change of it becomes a commit of the new document (the
    /// way [`BigDocHandle::ingest`] stores a burst), encrypted under the document's own founding
    /// epoch in the founding's transaction. That makes this the import of an existing document
    /// as well as the creation of one with content, and the same path.
    ///
    /// Every commit is **signed by the founder** (`by`), and that signature is what the Document's
    /// author check judges (ADR 070: the author is the signing key of the sedimentree commit,
    /// and the founder holds `Admin`), so a history made by other automerge actors materializes
    /// as it is. The actors inside the changes are kept as they are.
    pub content: Option<automerge::Automerge>,
    /// The identity to found under; `None` draws a fresh one.
    pub reservation: Option<&'a DocReservation>,
}

/// The acting individual has no live connection to the peer, whether it never had one or lost it
/// while the call waited. The caller reconnects either way, so the two are not told apart.
/// Shared by every call that needs a peer ([`SyncDocError`], [`SyncKeyhiveError`]); a peer's
/// refusal is never this (it is [`SyncDocError::Unauthorized`], [`NetError::Refused`] ...).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("not connected to the peer")]
pub struct Disconnected;

/// Why a document was not founded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CreateError {
    /// Keyhive refused the founding (a parent it does not know, say): nothing of the document
    /// exists.
    #[error("keyhive refused the founding")]
    Refused,
    /// The hive ended before the founding was answered: whether it committed is for the next
    /// start to find out.
    #[error("the hive is draining")]
    Draining,
    /// The content cannot be stored as commits: a change depends on more changes than a commit
    /// can name as parents, or a fragment is larger than the wire format holds. Nothing was done.
    #[error("the content cannot be stored: a change or a fragment exceeds what a commit holds")]
    Unstorable,
}

impl From<MembershipError> for CreateError {
    fn from(error: MembershipError) -> Self {
        match error {
            MembershipError::Refused => Self::Refused,
            MembershipError::Draining => Self::Draining,
            MembershipError::NotAProof => {
                unreachable!("only a welcome proof is refused as no proof")
            }
        }
    }
}

/// What the hive knows an identifier as ([`BigHive::known_as`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Known {
    /// An individual whose card some individual of the hive received.
    Agent,
    /// The Keyline holds delegations about it and the hive holds no CGKA operation of it: a
    /// group, or a document the hive was granted over and holds no content of yet. The two look
    /// the same until the document's first operation arrives, so the hive does not say which.
    Delegated,
    /// A document the hive holds, or one whose CGKA operations it holds.
    Document,
}

/// Whose membership [`BigHive::members_of`] lists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// The audiences the resource's own live delegations name.
    Direct,
    /// Everyone with a live route to the resource, through groups.
    Flattened,
}

/// Why a read of a document that a handle holds did not run. Shared by the reads that do not
/// wait ([`BigDocHandle::try_read`]) and the reads at heads
/// ([`BigDocHandle::read_at`]); each call can answer only the variants its own
/// docs name.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    /// The document is not readable at this moment, and the read was not asked to wait: what it
    /// is doing instead is [`NotYet`] (hydrating, parked waiting for keys, finishing a write).
    /// Only the reads that do not wait answer it.
    #[error("the document is not readable yet: {0:?}")]
    NotYet(NotYet),
    /// The individual may not read the document (it is not a member, or its grant has not
    /// arrived): nothing becomes readable until membership changes.
    #[error("the individual may not read the document")]
    Unreadable,
    /// The handle is absent: the hive holds no such document yet, and the read does not wait for
    /// it. Nothing ran. [`BigDocHandle::ready`] resolves when it has arrived.
    #[error("the hive holds no such document yet")]
    Absent,
    /// The document does not hold these heads, which may arrive later. Only the reads at heads
    /// answer it, and nothing ran.
    #[error("the document does not hold the heads {0:?}")]
    UnknownHeads(Vec<automerge::ChangeHash>),
}

/// Where a document's tree and published automerge heads stand: see [`BigHive::doc_head_state`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocHeadState {
    /// The revision of the document's tree now (0 if it was never written).
    pub tree_rev: Rev,
    /// The tree revision the document's published automerge heads reflect (0 if it never
    /// published).
    pub automerge_heads_rev: Rev,
    /// The key epoch the published automerge heads were materialized at (0 if it never published).
    pub automerge_heads_epoch: Epoch,
    /// The loose commits the tree holds. The tree is stored minimal, so a document of many changes
    /// holds about as many as its history since its last fragment boundary.
    pub loose_commits: usize,
    /// The fragments the tree holds: each stands for a run of changes that would otherwise be one
    /// loose commit each, in storage and in every sync of the document.
    pub fragments: usize,
}

/// Spawns the Document loops the Hub starts, and keeps them to be joined at shutdown, where one
/// that panicked is reported.
#[derive(Clone, Default)]
struct Spawner {
    /// Spawned into by the Hub driver's loop (`Spawn::spawn` takes `&self`) and joined by
    /// shutdown, which is not that loop: two owners across the hive's lifetime. A `std` mutex
    /// held for a reap and a spawn, neither of which awaits. (The old runtime kept its child
    /// tasks in an `AbortableJoinSet` shared the same way, `big_repo/runtime2/native.rs:137`.)
    loops: Arc<Mutex<JoinSet<()>>>,
}

impl Spawn for Spawner {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) {
        let mut loops = self.loops.lock().expect("never held across a panic");
        // a loop that ended is reaped as the next starts, so the set does not grow with every
        // start and stop; one that panicked is reported here, as it is at shutdown
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        while let Poll::Ready(Some(ended)) = loops.poll_join_next(&mut cx) {
            ended.expect("a document loop ended cleanly");
        }
        loops.spawn(future);
    }
}

/// Every loop the hive runs, to be stopped in the reverse of the order they were started.
struct Loops {
    /// The group-part worker, started last and so stopped first.
    stop_group_parts: oneshot::Sender<()>,
    group_parts: JoinHandle<()>,
    stop_pump: oneshot::Sender<()>,
    pump: JoinHandle<Pumped>,
    plans: JoinHandle<()>,
    hub: JoinHandle<()>,
    documents: Spawner,
    keyhive: JoinHandle<()>,
}

/// What the notice pump read from, handed back when it stops so nothing is dropped before the
/// loops that send to them have ended.
struct Pumped {
    notices: async_channel::Receiver<Notice>,
    faults: mpsc::Receiver<Fault>,
}

/// How the hive names its objects and parts in the part store, for the keyhive driver.
const PARTITIONS: Partitions = Partitions {
    access: crate::access_feed::access_key,
    access_part: crate::access_feed::access_part,
};

type Backend<D> = SqliteBackend<D, CountLeadingZeroBytes, (), SubductionSigner, DocDirectory<D>>;

/// A hive on one database: its individuals, their documents, and the loops that keep them.
///
/// See the [module docs](self). Open it with [`BigHive::open`] and stop it with
/// [`BigHive::shutdown`].
pub struct BigHive<D: SqliteDb> {
    hub: HubHandle<Output, Peer, Peer>,
    keyhive: Handle,
    directory: DocDirectory<D>,
    /// The individuals this database holds ([`BigHive::register_individual`]). Every operation
    /// that acts as one is of a member. Public methods of a hive that clones freely
    /// (`register_individual(&self)`, `individuals`, and every operation's membership check), so
    /// callers on any task contend for it; each use is an insert or a `contains` with no await,
    /// so a `std` mutex. Shared with the Hub's catalog, which reads it: a document is readable
    /// while some of these individuals reads it.
    registered: Arc<Mutex<BTreeSet<IndividualId>>>,
    /// Subset of [`registered`](Self::registered) imported as frozen shared-custody individuals
    /// ([`BigHive::register_imported_individual`]), whose boundary lanes run with
    /// `prekey_floor = 0` so no node refills or diverges their prekeys.
    frozen: Arc<Mutex<BTreeSet<IndividualId>>>,
    keyring: Arc<dyn Keyring>,
    /// What a node serving the hive needs of it ([`BigHive::serve`]): the hive opens with none, and
    /// these are the stores a node is built over.
    db: D,
    parts: HivePartStore<D>,
    group_parts: crate::group_parts::GroupParts<D>,
    clock: Clock,
    wall: crate::ephemeral::WallClock,
    rng: Rng,
    /// Told what a handle answered its caller ([`crate::observe`]).
    observer: crate::Observer,
    backoff: Backoff,
    accept: AcceptLimits,
    trees: crate::sedimentree::SedimentreeStore<D, CountLeadingZeroBytes>,
    keyline: SqliteKeyline<(), D>,
    /// The nodes serving the hive's individuals, which the Hub's network and rounds and the
    /// notice pump reach them through.
    slot: Arc<net::Slot<D>>,
    /// What each individual wants from its peers ([`BigHive::interest`]), which the nodes read to
    /// tell the Hub who may serve it.
    interests: Arc<interest::Interests>,
    /// The running Document loops, which [`BigHive::until_evicted`] watches.
    registry: Arc<Registry<Output>>,
    loops: Loops,
    backend: Arc<Backend<D>>,
    /// Which group parts' documents publish heads, which the executor, the keyhive driver and the
    /// Hub's catalog read.
    heads: ScopeCell,
    /// See [`BigHive::write_regardless_of_standing`].
    #[cfg(test)]
    ungated: Arc<std::sync::atomic::AtomicBool>,
    /// Whether [`BigHive::shutdown`] yields to every other task right after taking the hive
    /// apart, which a current-thread test uses to make happen every interleaving another thread
    /// could pick at that point.
    #[cfg(test)]
    settle_before_stop: std::sync::atomic::AtomicBool,
}

impl<D: SqliteDb> BigHive<D> {
    /// The schemas a database must have before a hive opens on it: each store's migration list,
    /// with the table it keeps its history in.
    pub fn migrations() -> [(&'static str, &'static [Migration<'static>]); 4] {
        [
            (keyline_sqlite::MIGRATION_TABLE, keyline_sqlite::MIGRATIONS),
            (keyhive_sqlite::MIGRATION_TABLE, keyhive_sqlite::MIGRATIONS),
            (
                big_automata_sqlite::MIGRATION_TABLE,
                big_automata_sqlite::MIGRATIONS,
            ),
            (crate::MIGRATION_TABLE, crate::MIGRATIONS),
        ]
    }

    /// What the embedder brings besides its database and clock, and the observer put into each
    /// driver's config. The drivers' and the node's draws (session ids, nonces, minted
    /// generations) come from the same entropy as keyhive's, one fresh `rng()` per draw.
    fn environment<E: Embedder<Db = D>>(
        embedder: &Arc<E>,
        config: &mut Config,
    ) -> (crate::ephemeral::WallClock, Rng, crate::Observer) {
        let observer = embedder.observer();
        config.keyhive.observer = observer.clone();
        config.hub.document.observer = observer.clone();
        config.hub.observer = observer.clone();
        let rng = Rng::new({
            let embedder = Arc::clone(embedder);
            move |buf| embedder.rng().fill_bytes(buf)
        });
        (embedder.wall(), rng, observer)
    }

    /// Open the hive on the embedder's database: every loop, as the [module docs](self) list
    /// them. Opening over a database a hive ran on is a restart. It opens no individual: the
    /// individuals the database holds are known ([`individuals`](Self::individuals)) and each
    /// opens when it is first acted as.
    ///
    /// A failure of the database, or a key-encryption key that does not open what is stored, is
    /// a panic: there is no hive to run on it.
    pub async fn open<E: Embedder<Db = D>>(embedder: Arc<E>, mut config: Config) -> Arc<Self> {
        let db = embedder.db();
        let clock = embedder.clock();
        let (wall, rng, observer) = Self::environment(&embedder, &mut config);
        let opened = Arc::new(Opened::default());
        let keys = Keys::new(&embedder, &opened);
        let registered: Arc<Mutex<BTreeSet<IndividualId>>> = Arc::new(Mutex::new(
            SqliteKeyhiveStore::<Ref, D>::registered_individuals(&db)
                .await
                .expect("the registered individuals load")
                .into_iter()
                .collect(),
        ));
        let frozen = prekey_bundle::load_frozen(&db).await;

        let parts = crate::declared::open_parts(db.clone(), Arc::clone(&clock), rng.clone())
            .await
            .expect("the part store opens");
        let directory = DocDirectory::load(db.clone()).await;

        let heads = ScopeCell::new(config.automerge_heads_scope.clone());
        let (trap, faults) = Trap::new();
        // The tree is minimal under automerge's own fragment metric (a hash with a leading zero
        // byte), and the Documents build fragments by the same one. A hive has no other choice: a
        // fragment is automerge's, so any other metric makes the tree treat a fragment as covering
        // history its bundle does not hold. The machine's configurable depth exists only for its
        // store-less simulation, so a hive overrides it here rather than trusting the config.
        config.hub.document.machine.depth = |id| CountLeadingZeroBytes.to_depth(id);
        let (trees, backend) = Self::backend(&db, &parts, &directory, &opened, &heads, trap);
        let (keyhive, notices, keyhive_loop) = Handle::start(
            config.keyhive,
            Arc::clone(&clock),
            db.clone(),
            parts.clone(),
            Embedding {
                individuals: Arc::clone(&keys)
                    as Arc<dyn crate::keyhive_driver::Individuals<KeyhiveSigner>>,
                make_rng: Arc::new(move || embedder.rng()),
                // a founding writes its document's first history through the backend's own
                // stores
                founder: Some(Arc::clone(&backend) as Arc<dyn Founder<D>>),
            },
            PARTITIONS,
            Arc::clone(&frozen),
        );
        let keyhive_loop = n0_future::task::spawn(async move {
            if let Exit::Trapped { during, cause } = keyhive_loop.await {
                panic!("the keyhive driver trapped during {during:?}: {cause:?}")
            }
        });

        let cipher = Arc::new(keyhive.clone());
        let slot = net::Slot::empty();

        let registry = Arc::new(Registry::default());
        let (plans, plans_loop) = CoordinatorHandle::start(
            config.coordinator,
            Arc::clone(&clock),
            Arc::clone(&backend),
            Arc::clone(&cipher),
            Arc::clone(&registry),
        );
        let documents = Spawner::default();
        let catalog = Arc::new(crate::hub::catalog::KeylineCatalog::new(
            directory.clone(),
            SqliteKeyline::new(db.clone()),
            keyhive.clone(),
            parts.clone(),
            heads.watch(),
            Arc::clone(&registered),
        ));
        #[cfg(test)]
        let ungated = catalog.ungate();
        let (hub, hub_loop) = HubHandle::start(
            directory::hub_config(config.hub, config.actor_base, &directory),
            Arc::clone(&clock),
            rng.clone(),
            Arc::clone(&backend),
            cipher,
            catalog,
            Arc::new(Connections(Arc::clone(&slot))),
            Arc::new(SlotRounds(Arc::clone(&slot))),
            documents.clone(),
            DocumentHandle::start,
            plans,
            Arc::clone(&registry),
        )
        .await;

        let (stop_pump, stopped) = oneshot::channel();
        let pump = n0_future::task::spawn(pump(
            hub.clone(),
            Arc::clone(&slot),
            notices,
            faults,
            stopped,
        ));

        // the worker that derives declared parts' membership: started last, so stopped first
        let (group_parts, stop_group_parts, group_parts_loop) = crate::group_parts::start(
            config.group_parts,
            Arc::clone(&clock),
            db.clone(),
            parts.clone(),
            heads.watch(),
        );

        Arc::new(Self {
            hub,
            keyhive,
            directory,
            registered,
            frozen,
            keyring: keys,
            parts,
            group_parts,
            clock: Arc::clone(&clock),
            wall,
            rng,
            observer,
            backoff: config.backoff,
            accept: config.accept,
            trees,
            keyline: SqliteKeyline::new(db.clone()),
            slot,
            interests: Arc::default(),
            db,
            registry,
            loops: Loops {
                stop_group_parts,
                group_parts: n0_future::task::spawn(group_parts_loop),
                stop_pump,
                pump,
                plans: n0_future::task::spawn(plans_loop),
                hub: n0_future::task::spawn(hub_loop),
                documents,
                keyhive: keyhive_loop,
            },
            backend,
            heads,
            #[cfg(test)]
            ungated,
            #[cfg(test)]
            settle_before_stop: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// The tree store and the backend over it: the executor and the translator the backend
    /// serves the Hub through, all on the one database and part store.
    fn backend(
        db: &D,
        parts: &HivePartStore<D>,
        directory: &DocDirectory<D>,
        opened: &Arc<Opened>,
        heads: &ScopeCell,
        trap: Trap,
    ) -> (
        crate::sedimentree::SedimentreeStore<D, CountLeadingZeroBytes>,
        Arc<Backend<D>>,
    ) {
        // A fragment covers only if its author writes the tree's document in the Keyline (the
        // store's law 1); a tree is told to its keyhive document by the registry.
        let writers = directory.clone();
        let trees = crate::sedimentree::SedimentreeStore::new(
            db.clone(),
            CountLeadingZeroBytes,
            move |tree| writers.document_of(tree).map(Into::into),
        )
        // every change of a tree publishes its sedimentree heads, which is what peers replay
        .publishing(parts.clone());
        let executor = Executor::new(
            trees.clone(),
            SqliteKeyline::<(), D>::new(db.clone()),
            {
                let (db, opened) = (db.clone(), Arc::clone(opened));
                Arc::new(move |who| opened.store(&db, who))
            },
            parts.clone(),
        )
        .scoped(heads.watch());
        let backend = Arc::new(SqliteBackend::new(
            db.clone(),
            executor,
            trees.clone(),
            parts.clone(),
            Translator::new(
                {
                    let opened = Arc::clone(opened);
                    Arc::new(move |who| opened.signer(who))
                },
                directory.clone(),
            ),
            trap,
        ));
        (trees, backend)
    }

    /// Change which group parts' documents the hive materializes and publishes heads for
    /// ([`Config::automerge_heads_scope`], and [`crate::scope`] for what a scoped-out document still does).
    /// The work follows at once: a document that entered the scope and is behind is caught up, and
    /// one that left it stops and has its heads retracted, as the Hub driver reads every document
    /// again. The call returns when the change is made, not when the rescan is done.
    pub fn set_automerge_heads_scope(&self, scope: GroupScope) {
        if self.heads.set(scope) {
            self.hub.scope_moved();
        }
    }

    /// The heads scope as it is now.
    pub fn automerge_heads_scope(&self) -> GroupScope {
        self.heads.get()
    }

    /// Test only: have [`BigHive::shutdown`] yield to every other task once it has taken the hive
    /// apart, before it stops the first loop.
    #[cfg(test)]
    pub(crate) fn settle_shutdown_before_stop(&self) {
        self.settle_before_stop
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test only: let the hive's individuals write what their standing refuses, so that a test
    /// can have a reader author a change and see it arrive at another node as a remote one (the
    /// author filter's case, which a refused local write would otherwise never produce).
    #[cfg(test)]
    pub(crate) fn write_regardless_of_standing(&self) {
        self.ungated
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Wait until no document is loaded: every handle is dropped and every machine has gone idle
    /// for its idle TTL (and the Hub's `interest_grace` has passed) and
    /// been stopped. This is how a caller tells that the next read or write of a document
    /// hydrates it again from storage, as a test of eviction needs to, and what quiescence
    /// means for the hive. The Hub does not announce a stop, so this polls the running set.
    pub async fn until_evicted(&self) {
        while self.registry.running() > 0 {
            n0_future::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    }

    /// Hold another [namespace](Namespace) in the hive's part store and return its handle, which
    /// is served over every individual's endpoint from the next request on (the store's registry
    /// is read at request time), and shares transactions with the hive's own namespaces, so a row
    /// of it commits at one rev with a document's. A consumer opens the hive first, builds its
    /// policy from it (a policy that reads the hive's keyhive, say), then registers its namespace
    /// here.
    ///
    /// The policy is the namespace's own under every individual: only [`HIVE_DOCS`] is judged by
    /// the individual's [`GroupPartPolicy`], whoever serves. Holding a name again as it is
    /// already held returns its handle; holding it as the other kind (served, local-only) panics.
    pub async fn add_namespace(
        &self,
        namespace: Namespace,
        holding: Holding<SharedPolicy<D::Read>>,
    ) -> HivePartStore<D> {
        self.parts
            .store()
            .add_namespace(namespace, holding)
            .await
            .expect("the namespace registers: the hive's database is writable")
    }

    /// The part store a local consumer lists **automerge heads** from (`big_repo`'s
    /// `frontier_part_store`): a document's automerge-heads object (the heads of its materialized
    /// copy, with the tree revision they reflect) is a member of the
    /// [`heads::part`](crate::heads::part) of every group part the document's object is in, so
    /// the consumer knows which group parts a document comes from. This is the handle on the
    /// local-only [`HIVE_HEADS`](crate::HIVE_HEADS) namespace, where a row is keyed by the bare
    /// document id ([`heads::key`](crate::heads::key)): the store refuses every remote's request
    /// naming it, so no peer is served or replays an automerge-heads object (executor law 6). Read
    /// it, do not write it.
    pub fn automerge_heads_part_store(&self) -> HivePartStore<D> {
        self.parts.heads()
    }

    /// The part store a local consumer walks the keyhive **access feed** from: one entry per
    /// subject (a document or a group), the whole set of principals that stand over it, written in
    /// the transaction that admitted the change. Walk [`access_part`](Self::access_part) with
    /// [`access_selector`](crate::access_feed::access_selector) and decode payloads with
    /// [`AccessDelta::from_payload`](crate::access_feed::AccessDelta::from_payload); see the
    /// [`access_feed`](crate::access_feed) module. This is the handle on the local-only
    /// [`HIVE_ACCESS`](crate::HIVE_ACCESS) namespace: the store refuses every remote's request naming
    /// it, so no peer is served the feed. Read it, do not write it.
    pub fn access_part_store(&self) -> HivePartStore<D> {
        self.parts.access()
    }

    /// Index and serve the group part of each of these principals: the part keyed by its 32
    /// bytes, whose members are the documents the principal stands over, kept as a durable index
    /// of the Keyline and of the trees this node holds, and served to the peers the Keyline gives
    /// standing over the principal ([`GroupPartPolicy`]) and to no one else. It is the index and
    /// not the want: it asks nothing of peers, which an [`Interest`] in
    /// [`Subject::GroupPart`] does (a runtime fetch that lapses with its lease, where this lasts
    /// until [`unindex_group_parts`](Self::unindex_group_parts)). Idempotent, one transaction. A
    /// failure of the database is a panic.
    ///
    /// A part is served only once it is `Ready`. An index starts `Backfilling`: the group-part
    /// worker ([`crate::group_parts`]) derives its membership from the Keyline and the trees this
    /// node holds in short transactions, and the chunk that reaches the heads the index
    /// saw sets `Ready` and tells the parked polls. [`group_parts_ready`](Self::group_parts_ready)
    /// waits for that.
    pub async fn index_group_parts(&self, principals: &[Identifier]) {
        crate::declared::write(&self.parts, principals, Some(PartitionState::Backfilling)).await;
        self.group_parts.wake();
    }

    /// Wait until every indexed group part is `Ready` and the group-part worker has worked through
    /// everything committed before this call: the membership of the indexed parts is then the
    /// function of the Keyline and the trees this node holds ([`crate::group_parts`]). A caller
    /// that reads or serves a part right after a change waits for this first. It is also what a
    /// caller waits on after a revocation or a [`index_group_parts`](Self::index_group_parts): the worker then
    /// has the revoked members removed, or the indexed part backfilled, when this returns.
    pub async fn group_parts_ready(&self) {
        self.group_parts.ready().await;
    }

    /// Stop indexing these principals' group parts: they are no longer served (a peer's route to one is
    /// refused, and keeps its cursor), and the worker drops them (every row, no tombstone) with
    /// the declaration. A part indexed again is a new generation, which a client that held the
    /// old one restarts from 0 when it decides again. Idempotent, one transaction.
    pub async fn unindex_group_parts(&self, principals: &[Identifier]) {
        crate::declared::write(&self.parts, principals, None).await;
        self.group_parts.wake();
    }

    /// The one part of the access feed, in [`access_part_store`](Self::access_part_store).
    pub fn access_part() -> PartKey {
        crate::access_feed::access_part()
    }

    /// How many Document loops run now: none, for a hive that holds documents it cannot read and
    /// whose handles nobody holds (an unreadable document is never started on the change feed).
    #[cfg(test)]
    pub(crate) fn documents_running(&self) -> usize {
        self.registry.running()
    }

    /// The heads of the document's stored tree (ciphertext included, readable or not), `None` if
    /// the hive holds no such document. Two hives that hold the same history agree on it.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn tree_heads(
        &self,
        document_id: &DocumentId,
    ) -> Option<std::collections::BTreeSet<sedimentree_core::loose_commit::id::CommitId>> {
        let doc = self.directory.lookup(*document_id)?;
        self.backend.tree_head_set(doc).await
    }

    /// The hive is killed: every loop it runs ends where it stands, with nothing drained and
    /// nothing awaited, as a process that dies does. Only what committed is in the database, and
    /// a transaction that was open is rolled back when its task is dropped. The aborted tasks are
    /// dropped the next time the runtime schedules them, so the caller yields before it opens the
    /// database again. For a consumer's tests that fail the hive under a live service.
    #[cfg(any(test, feature = "test-support"))]
    pub fn crash(&self) {
        self.loops.group_parts.abort();
        self.loops.pump.abort();
        self.loops.plans.abort();
        self.loops.hub.abort();
        self.loops.keyhive.abort();
        self.loops
            .documents
            .loops
            .lock()
            .expect("never held across a panic")
            .abort_all();
    }

    /// Stop the hive in the reverse of the order it was started, and wait for every loop to end.
    /// A loop that trapped or panicked, and a storage fault that was never reported, is a panic
    /// here.
    ///
    /// Every [`BigDocHandle`] and every [`ServingNode`] of the hive must have been
    /// dropped or shut down first: a handle keeps its document running and a node keeps the hive's
    /// stores in use, so the hive could not stop under them, and this panics naming the number of
    /// references left instead of waiting for them.
    pub async fn shutdown(self: Arc<Self>) {
        // Every field is named and none is dropped by a `..`: a field a pattern leaves out is
        // dropped at the end of this statement, before any loop is stopped, and the group-part
        // worker panics on a closed wake channel (`group_parts` below), which means the hive
        // dropped its wakers before the stop. Each is dropped where its place in the reverse of
        // construction order is.
        let Self {
            hub,
            keyhive,
            directory,
            registered,
            frozen,
            keyring,
            db,
            parts,
            group_parts,
            clock,
            wall,
            rng,
            observer,
            backoff,
            accept: _,
            trees,
            keyline,
            slot,
            interests,
            registry,
            loops,
            backend,
            heads,
            #[cfg(test)]
            ungated,
            #[cfg(test)]
            settle_before_stop,
        } = Arc::try_unwrap(self).unwrap_or_else(|hive| {
            panic!(
                "the hive shut down with {} other references to it: drop every BigDocHandle and shut down every node first",
                Arc::strong_count(&hive) - 1
            )
        });
        #[cfg(test)]
        if settle_before_stop.load(std::sync::atomic::Ordering::SeqCst) {
            // let every task that could run now run: a loop that was to stop on a signal and not
            // on a closed channel has seen what the hive dropped by here
            for _ in 0..64 {
                tokio::task::yield_now().await;
            }
        }
        // the group-part worker was started last: it stops first
        loops
            .stop_group_parts
            .send(())
            .expect("the group-part worker outlives the hive");
        loops
            .group_parts
            .await
            .expect("the group-part worker ended cleanly");
        // its wakers go after it: it was the last started
        drop(group_parts);
        // the pump holds a Hub handle and reads the keyhive driver's notices: it stops next
        loops
            .stop_pump
            .send(())
            .expect("the pump outlives the hive");
        let Pumped {
            notices,
            mut faults,
        } = loops.pump.await.expect("the pump ended cleanly");
        // draining stops every Document (nothing demands one now), which ends the loops
        hub.drain().await;
        drop(hub);
        loops.hub.await.expect("the hub loop ended cleanly");
        loops
            .plans
            .await
            .expect("the coordinator loop ended cleanly");
        let mut documents =
            std::mem::take(&mut *loops.documents.loops.lock().expect("not poisoned"));
        while let Some(ended) = std::future::poll_fn(|cx| documents.poll_join_next(cx)).await {
            ended.expect("a document loop ended cleanly");
        }
        // what the loops above shared with the hive, in the reverse of the order it was made
        #[cfg(test)]
        drop((ungated, settle_before_stop));
        drop((
            heads, backend, registry, interests, slot, keyline, trees, backoff,
        ));
        drop((
            observer, rng, wall, clock, parts, db, keyring, frozen, registered,
        ));
        // every other holder of the keyhive driver's handle (the cipher, the catalog, the nodes'
        // handlers) went with the loops above, so this is the last, and the driver ends
        drop(keyhive);
        drop(directory);
        loops.keyhive.await.expect("the keyhive loop ended cleanly");
        assert!(
            faults.try_recv().is_err(),
            "a storage fault was trapped and not reported"
        );
        drop(notices);
    }

    /// Make `who` an individual of this hive: its keyhive individual's key pairs and prekey
    /// operations are made (with the embedder's entropy) and written, with a registry row, in one
    /// transaction, from the seed and key-encryption keys the embedder holds for it
    /// ([`Embedder::seed`], [`Embedder::keks`]). Registering a registered individual changes
    /// nothing. The hive never makes the seed: which individuals exist, and what each is for, is
    /// the embedder's to decide, and this is how it tells the hive.
    ///
    /// [`KeyUnavailable`] if the embedder cannot give the keys now; nothing was written.
    ///
    /// A document is readable while some registered individual reads it, so registering one that
    /// Keyline already lists as a member (a grant to its key that arrived before the embedder
    /// registered it) makes the documents it stands over readable with no epoch move: the Hub is
    /// asked to read those again. It opens what was sealed for it only with the secrets its prekeys
    /// were made with, so an individual whose card another device gave out is
    /// [imported](Self::register_imported_individual) with them instead. A new key stands over
    /// nothing, so making one costs the same however many documents the hive holds.
    pub async fn register_individual(&self, who: IndividualId) -> Result<(), KeyUnavailable> {
        self.keyring.register(who).await?;
        // the registry comes first: a grant that lands after the documents are listed is reported
        // as a move of its own, and is judged with `who` registered
        let newly = self
            .registered
            .lock()
            .expect("never held across a panic")
            .insert(who);
        if newly {
            let docs = self.directory.standing_of(&self.keyline, who).await;
            self.hub.readers_moved(docs);
        }
        Ok(())
    }

    /// Forget that this hive holds `who`: its registration row and the in-memory set drop it, so
    /// a hive opened on this database again does not act as it ([`individuals`](Self::individuals)).
    /// The embedder's key material is the caller's to erase, after this.
    pub async fn unregister_individual(&self, who: IndividualId) {
        self.registered
            .lock()
            .expect("never held across a panic")
            .remove(&who);
        SqliteKeyhiveStore::<Ref, D>::forget_individual(&self.db, who)
            .await
            .expect("ending an individual's registration is a store write that succeeds");
    }

    /// The individuals this hive holds, in id order: what survives a restart, and so what an
    /// embedder lists to find the ones it no longer has a use for.
    pub fn individuals(&self) -> Vec<IndividualId> {
        self.registered
            .lock()
            .expect("never held across a panic")
            .iter()
            .copied()
            .collect()
    }

    /// Which of the hive's individuals hold at least `at_least` standing over each of `docs`, in
    /// the order given and with the standing each holds. One snapshot of the Keyline for every
    /// document, whose cost follows the members of the documents and not the individuals the
    /// hive holds: a hive of hundreds of individuals asks no more questions than one of two.
    pub async fn individuals_with_access(
        &self,
        docs: &[DocumentId],
        at_least: Power,
    ) -> Vec<Vec<(IndividualId, Power)>> {
        let subjects: Vec<Identifier> = docs.iter().map(|doc| (*doc).into()).collect();
        let members = self
            .keyline
            .members_of(&subjects)
            .await
            .expect("Keyline answers its members");
        let registered = self.registered.lock().expect("never held across a panic");
        members
            .into_iter()
            .map(|members| {
                members
                    .into_iter()
                    .filter(|(_, power)| *power >= at_least)
                    .map(|(member, power)| (IndividualId::from(member), power))
                    .filter(|(who, _)| registered.contains(who))
                    .collect()
            })
            .collect()
    }

    /// What the hive knows `id` as, if anything: a document it holds, an agent whose card some
    /// individual received (every individual knows a received card, because the prekeys it
    /// carries are public, so no one is named), or one the Keyline holds delegations about and nothing else ([`Known::Delegated`]). The old
    /// `keyhive_agent_for_peer` and `get_group_by_id` answered the same question per kind;
    /// cabinet used them to refuse a forged or unknown principal.
    ///
    /// The negative rule: a subject is never reported as a group. A group and a document the hive
    /// was granted over but holds no content of look the same to the Keyline and to keyhive until
    /// the document's first CGKA operation arrives, so an identifier with delegations and no such operation is
    /// [`Known::Delegated`], and only a document the hive holds, or holds a CGKA operation of, is
    /// [`Known::Document`].
    ///
    /// The agent question is put to the first registered individual (they all know the same
    /// cards), so a hive with no individual knows no agent and answers `None` for one.
    pub async fn known_as(&self, id: Identifier) -> Option<Known> {
        let doc = DocumentId::from(id);
        if self.directory.lookup(doc).is_some()
            || keyhive_sqlite::SqliteKeyhiveStore::<Ref, D>::has_cgka_ops(&self.db, doc)
                .await
                .expect("the store answers whether it holds a CGKA operation")
        {
            return Some(Known::Document);
        }
        let asker = self.individuals().into_iter().next();
        if let Some(asker) = asker {
            let crate::keyhive_boundary::Served::IsKnownIndividual(known) = self
                .keyhive
                .serve(
                    asker,
                    crate::keyhive_boundary::ServeRequest::IsKnownIndividual(id.to_bytes()),
                )
                .await
                .expect("keyhive serves")
            else {
                panic!("IsKnownIndividual answers IsKnownIndividual");
            };
            if known {
                return Some(Known::Agent);
            }
        }
        self.keyline
            .is_subject(id)
            .await
            .expect("Keyline answers whether it holds a subject")
            .then_some(Known::Delegated)
    }

    /// The members of each of `resources` and the power each holds, keyed by resource, from one
    /// snapshot of the Keyline (a resource named twice is answered once). [`Reach::Flattened`] lists everyone with a live route to the
    /// resource, through groups (the read `individuals_with_access` makes); [`Reach::Direct`]
    /// lists only the audiences the resource's own live delegations name, at the power each
    /// conveys, so a group is listed and the members of it are not.
    pub async fn members_of(
        &self,
        resources: &[Identifier],
        reach: Reach,
    ) -> BTreeMap<Identifier, BTreeMap<Identifier, Power>> {
        let members = match reach {
            Reach::Flattened => self
                .keyline
                .members_of(resources)
                .await
                .expect("Keyline answers its members"),
            // the live delegations' audiences, at the most any of them conveys: a revoked one,
            // or one whose issuer lost standing, conveys nothing and is left out
            Reach::Direct => self
                .keyline
                .delegations_about(resources)
                .await
                .expect("Keyline answers its delegations")
                .into_iter()
                .map(|about| {
                    let mut direct = BTreeMap::<Identifier, Power>::new();
                    for delegated in about {
                        let Some(power) = delegated.conveys else {
                            continue;
                        };
                        direct
                            .entry(delegated.audience)
                            .and_modify(|held| *held = (*held).max(power))
                            .or_insert(power);
                    }
                    direct
                })
                .collect(),
        };
        resources.iter().copied().zip(members).collect()
    }

    /// `by`, which acts: an individual of the hive. Acting as one that is not is a programming
    /// error (it was never registered, or the database is another hive's), not a condition.
    fn acting(&self, by: IndividualId) -> IndividualId {
        assert!(
            self.registered
                .lock()
                .expect("never held across a panic")
                .contains(&by),
            "{by} is not an individual of this hive: register it first"
        );
        by
    }

    /// The hashes of the keyhive events `of`'s keyhive would send `agent` (what a round carries
    /// to it). A public observable of keyhive convergence: a peer has learned all that we would
    /// tell it when the events we would send it are among those it would send itself.
    pub async fn keyhive_events_for(
        &self,
        of: IndividualId,
        agent: Identifier,
    ) -> std::collections::BTreeSet<[u8; 32]> {
        match self
            .keyhive
            .serve(
                self.acting(of),
                crate::keyhive_boundary::ServeRequest::EventHashesForAgent(agent.to_bytes()),
            )
            .await
            .expect("keyhive serves")
        {
            crate::keyhive_boundary::Served::EventHashesForAgent(hashes) => hashes,
            other => panic!("EventHashesForAgent answers itself, not {other:?}"),
        }
    }

    /// An identity to found a document under, known now: see [`DocReservation`]. No IO and no
    /// row: the key is drawn from the embedder's randomness and held by the caller.
    pub fn reserve_doc(&self) -> DocReservation {
        let (id, key) = self.reserved_key();
        DocReservation {
            id: DocumentId::from(id),
            key,
        }
    }

    /// An identity to found a group under, known now: see [`GroupReservation`]. No IO and no
    /// row, as [`reserve_doc`](Self::reserve_doc).
    pub fn reserve_group(&self) -> GroupReservation {
        let (id, key) = self.reserved_key();
        GroupReservation {
            id: GroupId::from(id),
            key,
        }
    }

    /// A fresh signing key from the embedder's randomness, in the cell a reservation holds it in,
    /// and the identity it signs for.
    fn reserved_key(&self) -> (Identifier, Arc<crate::cipher::ReservedKey>) {
        let key = ed25519_dalek::SigningKey::from_bytes(&self.keyring.fresh_key());
        (
            Identifier::from(&key),
            Arc::new(crate::cipher::ReservedKey::new(key)),
        )
    }

    /// Found a document as `by`: a fresh keyhive document with `by` as its admin (and `new`'s
    /// parents beside it), holding `new`'s content, registered under the hive's own name for
    /// `by`'s view of it. Returns its identity, which [`get_doc`](Self::get_doc) takes.
    ///
    /// **The document either does not exist, or exists with all of its content.** The
    /// document's signing key is generated here (or taken from `new`'s reservation) and reserved,
    /// so its identity is known before keyhive is asked, and the founding is one atomic
    /// transaction: keyhive's rows, the hive's number for the document (its `hive_document` row,
    /// see the directory's docs), and the content's commits, fragments, keys, tree and first
    /// frontier are written by the same transaction, the content encrypted under the epoch the
    /// document has at its founding. A founding that fails, or a crash in the middle of one,
    /// leaves no row of any of it and [`doc_ids`](Self::doc_ids) does not list it.
    ///
    /// Founding under a reservation whose document this hive already holds is a no-op that
    /// answers the identity: what the first founding stored stays, and `new`'s content is not
    /// applied (see [`DocReservation`]).
    ///
    /// The founding runs to its end even if this future is dropped, so a caller that gives up
    /// cannot leave the directory out of step with a founding that committed anyway.
    pub async fn create_doc(
        &self,
        by: IndividualId,
        new: NewDoc<'_>,
    ) -> Result<DocumentId, CreateError> {
        let NewDoc {
            parents,
            roots,
            content,
            reservation,
        } = new;
        let roots = Roots::of(parents, roots);
        assert!(
            roots.refs().next().is_none(),
            "a root names a group founded in the same plan's batch, which only a plan has"
        );
        let fresh;
        let reservation = match reservation {
            Some(reservation) => reservation,
            None => {
                fresh = self.reserve_doc();
                &fresh
            }
        };
        let (id, reserved) = (reservation.id, Arc::clone(&reservation.key));
        // before anything is reserved, and off the founding's critical section: encoding a
        // large history is the caller's own time, not the exclusive lock's
        let genesis = content
            .map(|history| {
                Genesis::of(&history, |id| CountLeadingZeroBytes.to_depth(id))
                    .ok_or(CreateError::Unstorable)
            })
            .transpose()?;
        self.acting(by);
        let Some(doc) = self.directory.reserve(id) else {
            // the first founding under this key committed: its document stands
            reserved.spend();
            return Ok(id);
        };
        let (keyhive, directory) = (self.keyhive.clone(), self.directory.clone());
        let (answer, founded) = oneshot::channel();
        // in the hive's set of spawned loops and not a task of its own, so that a hive that is
        // stopped waits for the founding and one that is killed ends it with the rest
        self.loops.documents.spawn(async move {
            let result = match keyhive
                .found_document(
                    by,
                    doc,
                    Some(&*reserved),
                    &Founding {
                        roots,
                        members: Vec::new(),
                    },
                    genesis,
                )
                .await
            {
                Ok(Founded::Document { id: made, created }) => {
                    assert_eq!(made, id, "the document's identity is its reserved key's");
                    // committed, or made by an earlier founding: the key has nothing left to sign
                    reserved.spend();
                    if created {
                        directory.settle(doc);
                    } else {
                        // keyhive held the document already (an earlier founding under this key
                        // made it, in a store whose registry the hive did not load): no row was
                        // written for this name
                        directory.release(doc);
                    }
                    Ok(made)
                }
                Ok(Founded::Group { .. }) => panic!("a document founding makes a group"),
                Err(error) => {
                    directory.release(doc);
                    Err(error.into())
                }
            };
            // the caller may have given up, which the founding does not wait for
            answer.send(result).ok();
        });
        founded
            .await
            .expect("the founding ends with its answer unless the hive is killed")
    }

    /// The documents this hive holds: every one registered, founded here or sent by a peer, in
    /// no particular order.
    pub fn doc_ids(&self) -> Vec<DocumentId> {
        self.directory.documents()
    }

    /// A handle on the document `document_id`, running it (hydrating it from storage, decrypting
    /// with the keys of whichever of the hive's individuals stands over it) while the handle is
    /// held. The handle is of no individual: the hive's individuals are perfectly connected, so
    /// there is one machine per document, a read is authorized when some registered individual
    /// reads the document and is [refused](ReadError::Unreadable) when none does, and a write
    /// names the individual that makes it ([`BigDocHandle::edit`], [`BigDocHandle::ingest`]). For
    /// a document the hive does not hold the handle is absent ([`BigDocHandle`]): it holds nothing
    /// yet, answers [`availability`](BigDocHandle::availability) and
    /// [`ready`](BigDocHandle::ready), and holds the document from its arrival. A document that is
    /// held but cannot be read (no individual of the hive is a member) or is parked on keys that
    /// have not arrived is a bound handle, whose reads and writes are refused or wait.
    ///
    /// `options` say what the hold asks of peers: by default nothing ([`OpenOptions`], a
    /// projection's read), or interest in the document, as an individual, for as long as the
    /// handle lives ([`OpenOptions::interested`]), which the handle keeps
    /// ([`BigDocHandle::interest`]).
    pub async fn get_doc(
        self: &Arc<Self>,
        document_id: &DocumentId,
        options: OpenOptions,
    ) -> Result<BigDocHandle<D>, Draining> {
        let interest = match options.interest {
            Some(by) => Some(self.interest(by, Subject::Document(*document_id)).await?),
            None => None,
        };
        let handle = BigDocHandle {
            hive: Arc::clone(self),
            document_id: *document_id,
            bound: tokio::sync::OnceCell::new(),
            interest,
        };
        // the hold starts now if the hive holds the document, as it always did
        handle.bind().await?;
        Ok(handle)
    }

    /// Where the document's tree and its published automerge heads stand, without starting the document.
    /// `None` if the hive holds no such document. This is `big_repo`'s `doc_head_state` with
    /// revisions in place of heads: the heads of a document are what its live automerge object
    /// says, and reading them starts it (see [`BigDocHandle::read`]).
    ///
    /// The automerge heads are read before the tree, so it can only be older than the tree it is compared
    /// with, never ahead of it: `automerge_heads_rev == tree_rev` is the public condition for "the
    /// document has caught up to everything stored" (what `wait_for_quiescence` was used to wait
    /// for), and `0` is a revision never written.
    pub async fn doc_head_state(&self, document_id: &DocumentId) -> Option<DocHeadState> {
        let doc = self.directory.lookup(*document_id)?;
        let published = self.backend.frontiers(&[doc]).await.remove(0);
        let tree_rev = self.backend.tree_rev(doc).await;
        let (loose_commits, fragments) = self.backend.tree_shape(doc).await;
        Some(DocHeadState {
            tree_rev,
            automerge_heads_rev: published.rev,
            automerge_heads_epoch: published.epoch,
            loose_commits,
            fragments,
        })
    }

    /// Give `principal` the power `access` over the document, under keyhive's exclusive lock and
    /// in one transaction. Returns once the change is committed: the Hub is told which documents it
    /// moved by the notice pump afterwards, so a document that was parked or unreadable is
    /// started or woken a moment later, not before this returns. (`big_repo` also waited for
    /// keyhive reconciliation with peers, which needs the transport.)
    pub async fn grant_doc_access(
        &self,
        by: IndividualId,
        doc_id: DocumentId,
        principal: Identifier,
        access: Power,
    ) -> Result<(), MembershipError> {
        self.keyhive
            .membership(
                self.acting(by),
                Membership::Add {
                    who: principal,
                    resource: MemberedId::DocumentId(doc_id),
                    can: access,
                },
            )
            .await
    }

    /// Take `principal`'s access to the document away, re-issuing what they granted to others so
    /// those keep theirs (`big_repo`'s revocation did the same). Committed on return, like
    /// [`grant_doc_access`](Self::grant_doc_access).
    pub async fn revoke_doc_access(
        &self,
        by: IndividualId,
        doc_id: DocumentId,
        principal: Identifier,
    ) -> Result<(), MembershipError> {
        self.keyhive
            .membership(
                self.acting(by),
                Membership::Revoke {
                    who: principal,
                    resource: MemberedId::DocumentId(doc_id),
                    retain_others: true,
                },
            )
            .await
    }

    /// Found a group, with `parents` (principals) made admins of it by root edges signed in the
    /// founding, in one transaction. A group made a member of another group, or a coparent of a
    /// document, passes its members' access on. (`big_repo`'s `create_group_with_parents`.)
    pub async fn create_group_with_parents(
        &self,
        by: IndividualId,
        parents: Vec<Identifier>,
    ) -> Result<GroupId, MembershipError> {
        self.keyhive
            .found_group(
                self.acting(by),
                &Founding {
                    roots: Roots::Admins(parents.into_iter().map(Principal::Id).collect()),
                    members: Vec::new(),
                },
            )
            .await
    }

    /// Make `member` (an agent or another group) a member of `group` with the power `access`.
    /// Committed on return, like [`grant_doc_access`](Self::grant_doc_access). (`big_repo`'s
    /// `add_member_to_group`.)
    pub async fn add_member_to_group(
        &self,
        by: IndividualId,
        member: Identifier,
        group: GroupId,
        access: Power,
    ) -> Result<(), MembershipError> {
        self.keyhive
            .membership(
                self.acting(by),
                Membership::Add {
                    who: member,
                    resource: MemberedId::GroupId(group),
                    can: access,
                },
            )
            .await
    }

    /// Take `member`'s membership of `group` away, re-issuing what it granted to others. A
    /// member the group does not list is an empty update, not an error. (`big_repo`'s
    /// `remove_member_from_group`.)
    pub async fn remove_member_from_group(
        &self,
        by: IndividualId,
        member: Identifier,
        group: GroupId,
    ) -> Result<(), MembershipError> {
        self.keyhive
            .membership(
                self.acting(by),
                Membership::Revoke {
                    who: member,
                    resource: MemberedId::GroupId(group),
                    retain_others: true,
                },
            )
            .await
    }
}

/// Forward what the keyhive driver tells the Hub, and turn a trapped storage fault into a panic.
/// Ends when told to, handing back what it read from so nothing is dropped before the driver ends.
async fn pump<D: SqliteDb>(
    hub: HubHandle<Output, Peer, Peer>,
    slot: Arc<net::Slot<D>>,
    notices: async_channel::Receiver<Notice>,
    mut faults: mpsc::Receiver<Fault>,
    stopped: oneshot::Receiver<()>,
) -> Pumped {
    let mut stopped = stopped.fuse();
    loop {
        // Biased, in the order a pass should serve them: a fault ends the hive, a notice that
        // is already queued goes out before a stop is honored. The unbiased `select!` picks a
        // ready branch by a thread-local counter, which two runs of one input need not agree on.
        futures::select_biased! {
            fault = faults.recv().fuse() => {
                panic!("a storage fault was trapped, the hive is torn down: {fault:?}")
            },
            notice = notices.recv().fuse() => match notice.expect("the keyhive driver outlives the pump") {
                Notice::EpochMoved { docs } => {
                    hub.epoch_moved(docs.clone());
                    slot.tell(net::Event::Reevaluate(docs.clone()));
                    slot.tell(net::Event::Standing(docs));
                }
                Notice::Notify { session, .. } => {
                    // keyhive events were committed: a group or a part an individual wants may
                    // now be served by a peer that stood over it only in what just landed
                    slot.tell(net::Event::Subjects);
                    slot.tell(net::Event::Notified(session));
                }
                // everything before it was handed on above, in order
                Notice::Barrier(reply) => {
                    reply
                        .send(())
                        .expect("the waiter of a barrier outlives the pump");
                }
            },
            stopped = stopped => {
                stopped.expect("the hive outlives the pump");
                return Pumped { notices, faults };
            }
        }
    }
}

/// A handle on one document, which keeps it running while held. Not `Clone`: ask the hive for
/// another ([`BigHive::get_doc`]).
///
/// **A handle is the hold, whether or not the hive holds the document yet.** For one it does not
/// hold, the handle is *absent*: [`availability`](Self::availability) says
/// [`Missing`](crate::hub::Availability::Missing), [`ready`](Self::ready) waits for the document
/// to arrive (through any individual of the hive), and the hold on the Hub starts when it does.
/// The verbs that wait ([`read`](Self::read), [`read_at`](Self::read_at), [`edit`](Self::edit),
/// [`ingest`](Self::ingest), [`subscribe`](Self::subscribe)) wait for that as they wait for a
/// document to hydrate or to get its keys. The arrival binds the handle; it is not the content
/// being here, so a read that must see what the document holds waits for
/// [`ready`](Self::ready) first. The ones that do not wait ([`try_read`](Self::try_read),
/// [`try_read_at`](Self::try_read_at)) answer [`ReadError::Absent`]. An absent handle costs no
/// registry row (see [`Subject`]), and a plan that names one is refused, not made to wait
/// ([`PlanError::Absent`]).
///
/// Read the [module docs](self) on what a write is now before porting a caller of
/// `big_repo`'s `with_document`.
pub struct BigDocHandle<D: SqliteDb> {
    hive: Arc<BigHive<D>>,
    document_id: DocumentId,
    /// The document and its hold on the Hub, once the hive holds it: made when the handle is
    /// opened if it does, and by the first call that finds it does after.
    bound: tokio::sync::OnceCell<Bound>,
    /// The document wanted from peers while the handle lives, if it was opened that way
    /// ([`OpenOptions::interested`]).
    interest: Option<Interest<D>>,
}

/// A handle's hold on a document the hive holds.
struct Bound {
    doc: DocId,
    /// Demands the document from the Hub for as long as the handle lives.
    held: crate::hub::driver::Held<Output, Peer, Peer>,
    handle: crate::document::Handle,
}

impl<D: SqliteDb> Drop for BigDocHandle<D> {
    fn drop(&mut self) {
        // see `Held`: no second panic while unwinding from a loop's
        if !std::thread::panicking()
            && let Some(bound) = self.bound.get()
        {
            bound.held.document().close(bound.handle);
        }
    }
}

impl<D: SqliteDb> BigDocHandle<D> {
    pub fn document_id(&self) -> DocumentId {
        self.document_id
    }

    /// The interest this handle holds in its document, if it was opened with
    /// [`OpenOptions::interested`].
    pub fn interest(&mut self) -> Option<&mut Interest<D>> {
        self.interest.as_mut()
    }

    /// Read the live document, which only ever holds committed state, and is held while a local
    /// change to it is not yet durable. The closure runs on the document's loop, so it is `'static`
    /// and `Send` and returns its result through this call, where `big_repo`'s ran under a lock
    /// on the caller's own task.
    pub async fn read<R, F>(&self, operation: F) -> Result<R, Rejected<Output>>
    where
        R: Send + 'static,
        F: FnOnce(&automerge::Automerge) -> R + Send + 'static,
    {
        let bound = self.wait_bound().await;
        let out = bound
            .held
            .document()
            .read(bound.handle, Box::new(move |doc| Box::new(operation(doc))))
            .await;
        self.hive
            .observer
            .record("handle.read", &(self.document_id, out.is_ok()));
        Ok(*out?.downcast::<R>().expect("the read's own output"))
    }

    /// [`read`](Self::read) that does not wait: if the document is not
    /// readable at this moment the answer is [`ReadError::NotYet`], at once, saying what the
    /// document is doing (hydrating, parked waiting for keys, or finishing a write). Ask again
    /// when that has moved ([`BigDocHandle::subscribe`], or an epoch move for a parked
    /// document); no call waits for it.
    pub async fn try_read<R, F>(&self, operation: F) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&automerge::Automerge) -> R + Send + 'static,
    {
        let Some(bound) = self.bound().await else {
            return Err(ReadError::Absent);
        };
        let out = bound
            .held
            .document()
            .try_read(bound.handle, Box::new(move |doc| Box::new(operation(doc))))
            .await;
        self.read_answered("handle.try_read", out)
    }

    /// Read the document as it was at `heads`, with a transaction automerge scopes to them, and
    /// **commit nothing**: the transaction is rolled back after `operation`, whatever it did, so
    /// nothing it writes to the transaction reaches the live document, its history, its saved
    /// bytes or storage (see [`ReadAtOp`](crate::document::ReadAtOp) on why lending the
    /// live document mutably for it is safe). It needs the standing to read, and not to edit, and
    /// does not go through the write plan.
    ///
    /// This is the read for a caller that reads at heads many times: the `*_at` reads of
    /// [`automerge::Automerge`] rebuild the clock of the heads on every call, which makes a
    /// listing quadratic, and `fork_at` copies the document; the transaction builds the clock
    /// once for all the reads `operation` makes. Waits like
    /// [`read`](Self::read); [`ReadError::UnknownHeads`] if the live
    /// document does not hold the heads (they may arrive later), with nothing run.
    pub async fn read_at<R, F>(
        &self,
        heads: Vec<automerge::ChangeHash>,
        operation: F,
    ) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&mut automerge::transaction::Transaction<'_>) -> R + Send + 'static,
    {
        self.read_at_inner(heads, operation, true).await
    }

    /// [`read_at`](Self::read_at) that does not wait, as
    /// [`try_read`](Self::try_read) does not.
    pub async fn try_read_at<R, F>(
        &self,
        heads: Vec<automerge::ChangeHash>,
        operation: F,
    ) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&mut automerge::transaction::Transaction<'_>) -> R + Send + 'static,
    {
        self.read_at_inner(heads, operation, false).await
    }

    async fn read_at_inner<R, F>(
        &self,
        heads: Vec<automerge::ChangeHash>,
        operation: F,
        wait: bool,
    ) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&mut automerge::transaction::Transaction<'_>) -> R + Send + 'static,
    {
        let bound = if wait {
            self.wait_bound().await
        } else {
            let Some(bound) = self.bound().await else {
                return Err(ReadError::Absent);
            };
            bound
        };
        let out = bound
            .held
            .document()
            .read_at(
                bound.handle,
                heads,
                Box::new(move |transaction| Box::new(operation(transaction))),
                wait,
            )
            .await;
        self.read_answered("handle.read_at", out)
    }

    fn read_answered<R: Send + 'static>(
        &self,
        what: &'static str,
        out: Result<Output, Rejected<Output>>,
    ) -> Result<R, ReadError> {
        self.hive
            .observer
            .record(what, &(self.document_id, out.is_ok()));
        match out {
            Ok(out) => Ok(*out.downcast::<R>().expect("the read's own output")),
            Err(Rejected::NotYet(why)) => Err(ReadError::NotYet(why)),
            Err(Rejected::Unreadable) => Err(ReadError::Unreadable),
            Err(Rejected::UnknownHeads(heads)) => Err(ReadError::UnknownHeads(heads)),
            Err(other) => unreachable!(
                "a read is refused only as not yet, unreadable or at unheld heads: {other:?}"
            ),
        }
    }

    /// The document's bytes, as automerge saves them.
    pub async fn export(&self) -> Result<Vec<u8>, Rejected<Output>> {
        self.read(|doc| doc.save()).await
    }

    /// Make `edit` on the live document and commit it, answered once the change is durable. A
    /// closure that only mutates the document is [`DocEdit::plain`].
    ///
    /// **Not `big_repo`'s `with_document`.** That ran under a synchronous lock the caller held for
    /// the whole call. This does not: the closure runs on the document's loop and sees one
    /// consistent document while it runs, but remote changes may be applied between it and its
    /// persist (see the [module docs](self)), and a refused or failed write is an error value. A
    /// write that needs the document unchanged since an earlier read says so
    /// ([`DocEdit::if_heads`], judged by the document's machine), or is made at those heads
    /// ([`DocEdit::at`]).
    ///
    /// Answers the closure's value with the document's heads after the commit ([`Edited`]).
    /// For a document the hive does not hold the write waits for it, unless it was made with
    /// [`DocEdit::refuse_absent`].
    ///
    /// This goes through the hive's one write path
    /// ([`HubHandle::submit`](crate::hub::driver::HubHandle::submit), with this one document).
    ///
    /// A failure the closure gave as [`OpError::Typed`](crate::document::OpError::Typed) comes back as the caller's own `E`, in
    /// [`PlanError::Refused`] as [`Rejected::Aborted`]. Writing at heads the document does not
    /// hold is [`Rejected::UnknownHeads`], and nothing was changed. Read the
    /// [module docs](self) on what a write is now.
    pub async fn edit<R, E>(
        &self,
        by: IndividualId,
        edit: DocEdit<R, E>,
    ) -> Result<Edited<R>, PlanError<E, Infallible>>
    where
        R: Send + 'static,
        E: Send + 'static,
    {
        let by = self.hive.acting(by);
        let wait = edit.waits();
        let work = Work::Op(edit.erase());
        let bound = if wait {
            self.wait_bound().await
        } else {
            self.bound()
                .await
                .ok_or(PlanError::Absent(self.document_id))?
        };
        let answered = self
            .hive
            .hub
            .submit(vec![Entry {
                doc: bound.doc,
                by,
                work,
            }])
            .await
            .expect("the hive cannot drain while a handle is held");
        self.hive
            .observer
            .record("handle.edit", &(by, self.document_id, answered.is_ok()));
        let mut answer = answered.map_err(|error| {
            error
                .map_aborted(|typed| {
                    *typed
                        .downcast::<E>()
                        .expect("a typed failure is the edit's own")
                })
                .map_rows(|()| unreachable!("a write of one document carries no rows"))
        })?;
        let (doc, Written { out, heads }) =
            answer.pop().expect("a plan answers each of its documents");
        assert_eq!(doc, bound.doc, "the plan was of this document");
        let out = out.expect("a closure's write has an output");
        Ok(Edited {
            value: *out.downcast::<R>().expect("the write's own output"),
            heads,
        })
    }

    /// Commit changes an external author built on a document of their own, as automerge changes
    /// in causal order (as `Automerge::get_changes` gives them). They are one write: applied to
    /// the live document, encrypted as one batch and committed in one transaction (one revision of
    /// the document's tree, a sedimentree commit per change), and answered once that is durable.
    /// A burst is all or nothing: after an error none of it landed. Changes the document already
    /// holds are a no-op, so sending a burst again is safe.
    ///
    /// Answers the document's heads right after the burst was applied, which the commit made
    /// durable: a receipt reads them here, not from the live document afterwards, where a
    /// concurrent remote change could already have moved them.
    pub async fn ingest(
        &self,
        by: IndividualId,
        changes: Vec<automerge::Change>,
    ) -> Result<Edited<()>, PlanError<Output, Infallible>> {
        let by = self.hive.acting(by);
        let bound = self.wait_bound().await;
        let answered = self
            .hive
            .hub
            .submit(vec![Entry {
                doc: bound.doc,
                by,
                work: Work::Changes(changes),
            }])
            .await
            .expect("the hive cannot drain while a handle is held");
        self.hive
            .observer
            .record("handle.ingest", &(by, self.document_id, answered.is_ok()));
        let mut answer = answered.map_err(|error| {
            error.map_rows(|()| unreachable!("a write of one document carries no rows"))
        })?;
        assert_eq!(answer.len(), 1, "a plan answers each of its documents");
        let (doc, Written { heads, .. }) =
            answer.pop().expect("a plan answers each of its documents");
        assert_eq!(doc, bound.doc, "the plan was of this document");
        Ok(Edited { value: (), heads })
    }

    /// Be told when the live document's heads move. Waits for the document if the handle is
    /// absent.
    pub async fn subscribe(&self) -> broadcast::Receiver<Notified> {
        self.wait_bound().await.held.document().subscribe()
    }

    /// Whether the hive holds the document now, which binds an absent handle that its document
    /// has since reached. Not [`availability`](Self::availability): a document the hive holds and
    /// has no content of (just founded, or this individual may not read it) is `Missing` there and
    /// held here.
    pub async fn is_held(&self) -> bool {
        self.bind()
            .await
            .expect("the hive cannot drain while a handle is held")
            .is_some()
    }

    /// Where the document stands now, with nothing started: the one machine's answer, whoever
    /// asks ([`BigHive::availability`] for [`Subject::Document`] is the same), which for a handle
    /// on a document the hive does not hold yet is [`Missing`](Availability::Missing).
    pub async fn availability(&self) -> Availability {
        // asked of the directory and not through [`bound`](Self::bound): reading availability
        // holds nothing, so it does not start the document's machine
        match self.hive.directory.lookup(self.document_id) {
            Some(doc) => self.hive.hub.document_availability(doc).await,
            None => Availability::Missing,
        }
    }

    /// Wait until the document is [`Availability::Ready`], which for an absent handle includes
    /// its arrival. It does not end for a document that stays missing, pending or parked: a
    /// caller that gives up drops the future or waits with its own timeout. `Err` once the hive
    /// drains.
    pub async fn ready(&self) -> Result<(), Draining> {
        let mut moves = self.hive.hub.moves();
        loop {
            if self.availability().await == Availability::Ready {
                return Ok(());
            }
            moves.changed().await.map_err(|_| Draining)?;
        }
    }

    /// The document's view and hold, if the hive holds the document now: the hold starts here
    /// for a handle that was opened before the document arrived.
    async fn bound(&self) -> Option<&Bound> {
        self.bind()
            .await
            .expect("the hive cannot drain while a handle is held")
    }

    /// [`bound`](Self::bound), waiting for the document to arrive. The Hub's moves are subscribed
    /// to before each look, so an arrival between the look and the wait is not missed.
    async fn wait_bound(&self) -> &Bound {
        let mut moves = self.hive.hub.moves();
        loop {
            if let Some(bound) = self.bound().await {
                return bound;
            }
            moves
                .changed()
                .await
                .expect("the hive cannot drain while a handle is held");
        }
    }

    async fn bind(&self) -> Result<Option<&Bound>, Draining> {
        if let Some(bound) = self.bound.get() {
            return Ok(Some(bound));
        }
        let Some(doc) = self.hive.directory.lookup(self.document_id) else {
            return Ok(None);
        };
        let bound = self
            .bound
            .get_or_try_init(|| async {
                let held = self.hive.hub.open(doc).await?;
                let handle = held.document().open().await;
                Ok::<_, Draining>(Bound { doc, held, handle })
            })
            .await?;
        Ok(Some(bound))
    }

    /// The hive's name for the document if this handle is bound to it now, for a plan.
    pub(super) fn bound_doc(&self) -> Option<DocId> {
        self.bound.get().map(|bound| bound.doc)
    }
}
