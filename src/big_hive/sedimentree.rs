//! The hive's sedimentree storage in SQLite: loose commits and fragments, stored as the minimal
//! form of their tree, behind subduction's [`Storage`](subduction_core::storage::traits::Storage)
//! and [`MinimizedTreeStore`](subduction_core::minimized_tree_store::MinimizedTreeStore).
//!
//! # Laws
//!
//! 1. **Storage is the minimized tree.** The rows of a tree are exactly its minimal form under
//!    the store's depth metric: no loose commit a stored fragment covers, no fragment a deeper
//!    one dominates, and one payload per head (the lowest digest, as `Sedimentree` itself
//!    decides). Every mutation minimizes and deletes what the minimization covers *in its own
//!    transaction*, so no reader, in this process or another, sees a tree that is not minimal.
//!    Memory-only minimization would re-send, on every sync, the commits a concurrent fragment
//!    hides until storage pruned them (subduction discussion 284); here nothing is left to
//!    prune later. A commit already covered when it arrives is never stored.
//!    **Only a writer's fragment covers.** A fragment prunes the loose commits under it, and
//!    subduction admits a put from a requestor with `Relay` standing (which cannot decrypt) and
//!    ignores the author, so a relay could sign a fragment with its own key and erase history it
//!    cannot read. A fragment therefore *covers* (deletes the commits it spans, and the covering
//!    fragments it dominates) only if its author held `Edit` or more over the tree's keyhive
//!    document in the Keyline *at the moment it was stored*, asked through the saving
//!    transaction, so the verdict and the pruning commit together. The verdict is persisted
//!    (`sedimentree_fragments.covers`), because every save minimizes again over all stored
//!    rows: a fragment from anyone else stays stored, and covers nothing then too. It is
//!    never re-asked once it is "covers": a writer revoked later does not undo what its fragment
//!    pruned, since the fragment was valid when it was stored (the Keyline's own history decides
//!    who the writers were, and a revocation is not retroactive over the storage it already
//!    shaped). A "does not cover" verdict is asked again, because a grant may arrive after the
//!    fragment: [`Mutation::Rejudge`] (and [`SedimentreeStore::rejudge`], which the Hub driver
//!    calls when the keyhive reports a document's epoch or standing moved) judges the tree's
//!    non-covering rows once more, promotes the ones whose author now holds `Edit`, and
//!    minimizes in the same transaction, so storage ends where it would have had the grant come
//!    first. Both judgements use `effective_power_in`, the standing *now* (not `positive_power`,
//!    which the Document's author filter uses), so a grant revoked before the rejudge promotes
//!    nothing; a verdict only ever goes from "does not cover" to "covers". A
//!    non-covering fragment sharing a head with a covering one is not stored: a head holds one
//!    payload, and the writer's wins; the same fragment arriving later from a writer upgrades
//!    the stored one. A non-covering fragment is a row and nothing else: the tree the node
//!    is handed (to summarize, to diff, to take the heads of) lists the covering fragments only.
//!    A listed fragment is a claim on the range under it: in a reader's summary the writer's
//!    diff skips the commits there, so a reader that held a fragment it was not entitled to
//!    cover with, and not the commits under it, would never be sent them.
//! 2. **A tree's `rev` moves exactly when its rows or its liveness do.** A `rev` is one [`Batch`]:
//!    drawn from one sequence for the hive inside the changing transaction, shared by the trees
//!    the batch changes, never repeating and never going down, deleted trees included. A save that changes nothing (a duplicate, a covered
//!    commit) writes nothing, so it moves nothing.
//! 3. **Every mutation is atomic with the caller's transaction.** [`SedimentreeStore::apply_in`]
//!    writes through a transaction the caller owns and shares with other stores of the
//!    database (keyhive rows, Keyline certificates, part-store rows), and fills a [`Batch`]
//!    for [`SedimentreeStore::committed`] once the transaction commits. A rollback leaves no
//!    row, no `rev` and no stream entry; nothing outside the transaction ever saw them.
//!    [`SedimentreeStore::committed`] only warms the cache and moves the watch: skipping it is
//!    safe, only slower.
//! 4. **Every read is one snapshot.** A tree and its `rev` are read together.
//! 5. **One writer per database.** Writers serialize on `BEGIN IMMEDIATE` (`SqliteDb::begin_write`),
//!    which is what makes "maximum `rev` plus one" a sequence. Other processes only read.
//! 6. **The `MinimizedTreeStore` never holds a tree the database does not.** A hit is read from
//!    the database, or from a cache entry whose `rev` the same snapshot just read (see
//!    [`tree`]).
//! 7. **Nothing a reader needs is in memory.** The trees are a `big_automata` `RevSource`
//!    (`rev.rs`), one entry per tree at its latest `rev`; consumers use `RevStream`.
//!
//! # What a mutation costs
//!
//! One transaction, and the statements it needs: a tree state read, the tree's rows (an
//! existing tree only), the `rev` bump, a delete of what the new item covers (only when it
//! covers something) and a multi-row insert. A duplicate save is the two reads.
//!
//! # Platforms
//!
//! Generic over [`sqlite_rs::SqliteDb`] like `keyline_sqlite` and `big_automata_sqlite`, with no
//! timers or threads of its own.

use std::sync::Arc;

use big_automata_rpc_core::Rev;
use keyhive_crypto::identifier::Identifier;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::codec::error::DecodeError;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use tokio::sync::watch;

use crate::HivePartStore;

mod rev;

mod storage;
pub use storage::Authored;
pub use storage::Skeleton;
pub use storage::Unseen;

mod tree;
pub use tree::Generation;

mod write;
pub use write::Applied;
pub use write::Batch;
pub use write::Mutation;
pub use write::Save;
pub use write::arrival_obj;
pub use write::arrivals_part;
pub use write::object_lane_part;

#[cfg(test)]
pub(crate) mod suite;

/// How many minimized trees the cache keeps. A tree is small by construction (it is minimal),
/// and every entry is validated against the database before it is served.
const CACHE_TREES: usize = 256;

/// A failure of the database, or a stored row that is not what a writer put there.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "the serving principal no longer has a live pull permit or its history quota is exhausted"
    )]
    Admission,
    #[error("sqlite: {0}")]
    Sql(#[from] SqlError),

    /// A row's `signed` bytes do not decode: the file was modified outside this store.
    #[error("a stored row does not decode: {0}")]
    Stored(#[from] DecodeError),

    /// The Keyline could not answer who holds `Edit` over a document.
    #[error("keyline: {0}")]
    Keyline(#[from] keyline_sqlite::Error),

    /// The part store, which a publishing store writes a tree's heads to, failed.
    #[error("part store: {0}")]
    Parts(utils_rs::prelude::eyre::Report),
}

/// The keyhive document whose writers decide which authors' fragments of a tree cover, or `None`
/// for a tree that is no document of this hive.
type KeyhiveOf = Arc<dyn Fn(SedimentreeId) -> Option<Identifier> + Send + Sync>;

/// The sedimentree tables of one hive's database.
///
/// Clones share the database handle, the cache and the watch. Attach to a
/// database registered with [`MIGRATIONS`](crate::MIGRATIONS) under
/// [`MIGRATION_TABLE`](crate::MIGRATION_TABLE) and with `keyline_sqlite`'s own migrations (a save
/// of fragments asks the Keyline who may cover).
pub struct SedimentreeStore<D: SqliteDb, M> {
    db: D,
    shared: Arc<Shared<D, M>>,
    pub(crate) selection: crate::sync::selection::Selection,
}

/// A handle: what is printed names the type, never the rows (subduction's error types need
/// `Debug` of the store they are generic over).
impl<D: SqliteDb, M> std::fmt::Debug for SedimentreeStore<D, M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SedimentreeStore").finish_non_exhaustive()
    }
}

impl<D: SqliteDb, M> Clone for SedimentreeStore<D, M> {
    fn clone(&self) -> Self {
        Self {
            db: self.db.clone(),
            shared: Arc::clone(&self.shared),
            selection: self.selection.clone(),
        }
    }
}

struct Shared<D: SqliteDb, M> {
    /// The depth metric the rows are minimal under. A store opened with another metric over the
    /// same rows would serve trees that are not minimal for it.
    depth: M,
    /// The Keyline of the same database, asked through the saving transaction who may cover.
    keyline: SqliteKeyline<(), D>,
    /// The keyhive document a tree's writers are looked up under, or `None` for a tree of no
    /// document of this hive (nobody holds a standing over it, so nothing covers).
    keyhive_of: KeyhiveOf,
    /// A store of a test that is not about who may cover: every author's fragment covers.
    #[cfg(test)]
    unauthored: bool,
    /// The part store the tree's heads are published to, if this store publishes (see
    /// [`SedimentreeStore::publishing`]).
    parts: Option<HivePartStore<D>>,
    cache: tree::Cache,
    /// The highest `rev` this process has committed, for wakeups. Not a source of truth: a
    /// reader always asks the database what changed.
    committed: Arc<watch::Sender<Rev>>,
}

impl<D: SqliteDb, M: DepthMetric> SedimentreeStore<D, M> {
    /// Attach to `db`, whose trees are minimal under `depth`, and whose Keyline decides which
    /// authors' fragments cover: those holding `Edit` over the keyhive document `keyhive_of`
    /// names for the tree (`None`: a tree of no document of this hive, whose fragments cover
    /// nothing).
    pub fn new(
        db: D,
        depth: M,
        keyhive_of: impl Fn(SedimentreeId) -> Option<Identifier> + Send + Sync + 'static,
    ) -> Self {
        let keyhive_of: KeyhiveOf = Arc::new(keyhive_of);
        Self {
            selection: Default::default(),
            shared: Arc::new(Shared {
                depth,
                keyline: SqliteKeyline::new(db.clone()),
                keyhive_of,
                #[cfg(test)]
                unauthored: false,
                parts: None,
                cache: tree::Cache::new(CACHE_TREES),
                committed: Arc::new(watch::Sender::new(0)),
            }),
            db,
        }
    }

    /// Make the store publish: every change of a tree writes the tree's **sedimentree heads**
    /// as the payload of its object in `parts`, in the transaction that changes the tree
    /// ([`head_payloads`](Self::head_payloads)). That payload is what a peer's replay of a part
    /// names, so any node holding the ciphertext, a relay included, tells its peers a tree
    /// moved. The object is keyed by the tree's own bytes, which is the keyhive document's
    /// (`facade::directory::object_key`). A store that does not publish (the stores of tests that
    /// are not about replication) writes no payload.
    #[must_use]
    pub fn publishing(mut self, parts: HivePartStore<D>) -> Self {
        Arc::get_mut(&mut self.shared)
            .expect("a store is made publishing before it is cloned")
            .parts = Some(parts);
        self
    }

    /// A store whose every fragment covers, for the tests of what a store does with covering
    /// fragments (minimization, `rev`s, the cache) that do not seed a Keyline.
    #[cfg(test)]
    pub(crate) fn unauthored(db: D, depth: M) -> Self {
        let mut store = Self::new(db, depth, |_| None);
        Arc::get_mut(&mut store.shared)
            .expect("a new store is the only holder of its state")
            .unauthored = true;
        store
    }
}
