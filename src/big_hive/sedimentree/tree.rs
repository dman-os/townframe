//! The [`MinimizedTreeStore`] over the tables.
//!
//! Subduction keeps built trees in a store so that serving sync skips a storage read and a
//! minimization pass. Here storage *is* the minimized tree (law 1), so there is nothing to
//! derive and no second copy to keep right: [`MinimizedTreeStore::get`] reads the rows. Reading
//! them is still a decode per item, so a bounded cache keeps recent trees; an entry is served
//! only when the `rev` the same snapshot just read equals the `rev` it was built at, which is
//! the "validate against storage" scheme of subduction's design notes, the one that holds for
//! every node and every process.
//!
//! The rules of the notes' shared-store section, as they land here:
//!
//! 1. *`populate` is a compare-and-set.* The generation is the tree's `rev` and a process-wide
//!    epoch; `populate` compares both and keeps nothing, because `get` already fills the cache
//!    from the rows. A tree handed in by a node is never trusted over the database's.
//! 2. *`merge` and `remove` change the generation, even on a miss.* They advance the epoch,
//!    which every outstanding generation carries.
//! 3. *A generation never repeats.* `rev` is monotone for the hive, tombstones included (see
//!    the migration), and the epoch only grows. A tree never written has `rev` 0, and once
//!    written never has it again.
//! 4. *Operations are serialized per tree.* All four run under the cache's one mutex, which
//!    is never held across an await.
//! 5. *Store calls time out* is moot: no call leaves the process but the database read.
//! 6. *Fail safe.* `merge` and `remove` cannot fail. A hit is always checked against the
//!    database, so a write that this process's node never reported (a failed or dropped
//!    maintenance call, or another process) cannot hide behind a stale entry.
//! 7. *Never write back an entry.* A hit is a clone of the cached tree.
//! 8. *A hit means the tree exists.* A tree is a hit iff its row is live, empty trees included;
//!    a missing or deleted tree is a miss.
//!
//! `merge` ignores its update: the write that produced it already committed the new rows (and,
//! through [`SedimentreeStore::committed`], the new cache entry).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;

use big_automata_rpc_core::Rev;
use future_form::FutureForm;
use future_form::Local;
use future_form::Sendable;
use future_form::future_form;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::fragment::checkpoint::Checkpoint;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::sedimentree::Sedimentree;
use sedimentree_core::sedimentree::minimized::MinimizedSedimentree;
use sqlite_rs::SqliteDb;
use subduction_core::minimized_tree_store::Lookup;
use subduction_core::minimized_tree_store::MinimizedTreeStore;
use subduction_core::minimized_tree_store::Populate;
use subduction_core::minimized_tree_store::SharedMinimizedTreeStore;

use super::Error;
use super::SedimentreeStore;
use super::write::Plant;
use super::write::Stored;
use super::write::planted;
use super::write::rev_from_sql;
use crate::sqlite::queries;

/// A tree's state as a [`MinimizedTreeStore`] miss saw it: its `rev` (0 for a tree never
/// written) and the process epoch. Not `Clone`, as the trait asks: a generation is used once.
#[derive(Debug, PartialEq, Eq)]
pub struct Generation {
    rev: i64,
    epoch: u64,
}

/// Minimized trees by id, each at the `rev` it was built at.
pub(super) struct Cache {
    capacity: usize,
    /// A cache shared by every clone of the store, which concurrent reads and the executor's
    /// commits all consult: a plain LRU-by-insertion map and an epoch, touched for a few
    /// non-await statements, so a `std` mutex. The old runtime's ciphertext cache was the same
    /// kind of thing, a `std::sync::Mutex<HashMap>` (`big_repo/runtime2/native.rs:164`).
    state: Mutex<CacheState>,
}

#[derive(Default)]
struct CacheState {
    /// Bumped by `merge` and `remove`, so a generation from before one cannot populate.
    epoch: u64,
    trees: BTreeMap<SedimentreeId, (i64, Arc<MinimizedSedimentree>)>,
    /// Insertion order, for eviction.
    order: VecDeque<SedimentreeId>,
}

impl Cache {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .expect("the cache mutex is never poisoned")
    }

    fn epoch(&self) -> u64 {
        self.lock().epoch
    }

    /// The tree at exactly `rev`.
    fn at(&self, id: SedimentreeId, rev: i64) -> Option<Arc<MinimizedSedimentree>> {
        self.lock()
            .trees
            .get(&id)
            .filter(|(cached, _)| *cached == rev)
            .map(|(_, tree)| Arc::clone(tree))
    }

    /// The tree at whatever `rev`: what a cache that does not validate would serve.
    fn latest(&self, id: SedimentreeId) -> Option<Arc<MinimizedSedimentree>> {
        self.lock().trees.get(&id).map(|(_, tree)| Arc::clone(tree))
    }

    /// Keep `tree` as of `rev`, unless a newer one is already here.
    pub(super) fn insert(&self, id: SedimentreeId, rev: i64, tree: Arc<MinimizedSedimentree>) {
        let mut state = self.lock();
        match state.trees.get_mut(&id) {
            Some(entry) if entry.0 >= rev => {}
            Some(entry) => *entry = (rev, tree),
            None => {
                state.trees.insert(id, (rev, tree));
                state.order.push_back(id);
                while state.trees.len() > self.capacity {
                    let oldest = state.order.pop_front().expect("a full cache has an order");
                    state.trees.remove(&oldest);
                }
            }
        }
    }

    pub(super) fn evict(&self, id: SedimentreeId) {
        let mut state = self.lock();
        if state.trees.remove(&id).is_some() {
            state.order.retain(|queued| *queued != id);
        }
    }

    /// Advance the epoch, and drop `evicting`'s entry if there is one.
    fn advance(&self, evicting: Option<SedimentreeId>) {
        let mut state = self.lock();
        state.epoch += 1;
        if let Some(id) = evicting
            && state.trees.remove(&id).is_some()
        {
            state.order.retain(|queued| *queued != id);
        }
    }
}

impl<D: SqliteDb, M: DepthMetric> SedimentreeStore<D, M> {
    /// The minimized tree `id`, from the cache if its entry is at the `rev` this snapshot reads,
    /// else from the rows. `None` for a tree that does not exist.
    pub async fn tree(&self, id: SedimentreeId) -> Result<Option<MinimizedSedimentree>, Error> {
        Ok(self.lookup(id).await?.1)
    }

    /// The heads of the tree `id`, or `None` if it does not exist.
    pub async fn heads(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Vec<sedimentree_core::loose_commit::id::CommitId>>, Error> {
        Ok(self
            .tree(id)
            .await?
            .map(|mut tree| tree.heads(&self.shared.depth)))
    }

    /// Whether the tree `id` holds every one of `heads`: each is a loose commit it stores, the
    /// head of a covering fragment it stores, or a commit a covering fragment absorbed
    /// (`Stored::absorbs`). A commit that is only referred to (a parent, a fragment's boundary)
    /// is not held, and neither is anything under a fragment that does not cover.
    ///
    /// One indexed lookup of the primary keys per head, in one snapshot; the fragments are read
    /// only for a head the lookups did not find, which is a head that was folded into a fragment
    /// or one that is missing.
    pub async fn holds_heads(
        &self,
        id: SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> Result<bool, Error> {
        let tx = self.db.begin_read().await?;
        let held = async {
            let mut unfound = Vec::new();
            for head in heads {
                if !queries::holds_head(&tx, id.as_bytes().to_vec(), head.as_bytes().to_vec())
                    .await?
                {
                    unfound.push(*head);
                }
            }
            if unfound.is_empty() {
                return Ok::<_, Error>(true);
            }
            let stored = Stored::read(&tx, id.as_bytes()).await?;
            Ok(unfound.into_iter().all(|head| stored.absorbs(head)))
        }
        .await;
        D::end_read(tx).await?;
        held
    }

    /// Whether the tree `id` holds every one of `heads` ([`holds_heads`](Self::holds_heads)) and
    /// the history under them: every commit reachable from a head through the loose commits'
    /// parents is itself held (a loose commit, or the head or a checkpoint of a covering
    /// fragment, the commits `Stored::absorbs` calls absorbed). A fragment's boundary is
    /// referred to, not held.
    ///
    /// This is exact, with no allowance for a parent inside a fragment's range. Minimization
    /// (`CommitDag::simplify`) drops a commit only when every range it belongs to is covered, and
    /// a loose commit's ranges are carried down to its parents: the parent of a commit that
    /// stays loose (a concurrent branch from the middle of what a fragment later covers) is
    /// itself kept, with everything below it, and a parent that is a depth boundary is covered
    /// only as a fragment's head or checkpoint. So in a minimized tree a parent that is neither
    /// stored nor a fragment's head or checkpoint was never held, and a peer's round sends it.
    ///
    /// A head says nothing of its ancestors: a node that was pushed `z` of `x -> y -> z` and lost
    /// `y` holds `z`, has `y` only as a reference, and cannot read `z`. Subduction's rounds are a
    /// set difference of what each side holds, so a round brings `y`; it is the judgment that a
    /// peer's heads are held that must not skip the round.
    ///
    /// The indexed lookups of the heads answer first, and a missing head costs no more than
    /// before. Only a tree whose heads are all held is walked, from the cached minimized tree.
    pub async fn holds_history(
        &self,
        id: SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> Result<bool, Error> {
        if !self.holds_heads(id, heads).await? {
            return Ok(false);
        }
        if heads.is_empty() {
            return Ok(true);
        }
        let tx = self.db.begin_read().await?;
        let read = self.shared_in(&tx, id).await;
        D::end_read(tx).await?;
        // A tree that vanished between the two reads holds nothing. The cached tree is walked by
        // reference.
        let Some(tree) = read?.1 else {
            return Ok(false);
        };
        // what the fragments hold, in one pass, so each ancestor is a lookup and not a scan of
        // every fragment and its checkpoints
        let fragment_heads: BTreeSet<_> = tree.fragments().map(Fragment::head).collect();
        let checkpoints: BTreeSet<_> = tree
            .fragments()
            .flat_map(|fragment| fragment.checkpoints().iter().copied())
            .collect();
        let roots = heads.iter().copied().collect();
        Ok(tree.ancestors_of(&roots).into_iter().all(|commit| {
            tree.has_loose_commit(commit)
                || fragment_heads.contains(&commit)
                || checkpoints.contains(&Checkpoint::new(commit))
        }))
    }

    fn cached(&self, id: SedimentreeId, rev: i64) -> Option<Arc<MinimizedSedimentree>> {
        if planted(Plant::StaleCache) {
            return self.shared.cache.latest(id);
        }
        self.shared.cache.at(id, rev)
    }

    /// The revision of tree `id`'s latest change (0 if it was never written): the `rev` its
    /// entry in the change feed carries.
    pub async fn rev(&self, id: SedimentreeId) -> Result<Rev, Error> {
        Ok(rev_from_sql(self.rev_of(id).await?))
    }

    /// The tree's `rev`, 0 if never written.
    async fn rev_of(&self, id: SedimentreeId) -> Result<i64, Error> {
        let tx = self.db.begin_read().await?;
        let state = queries::tree_state(&tx, id.as_bytes().to_vec()).await;
        D::end_read(tx).await?;
        Ok(state?.map_or(0, |state| state.rev))
    }

    /// The tree's `rev` (0 if never written) and, if it is live, its tree, from one snapshot.
    async fn lookup(
        &self,
        id: SedimentreeId,
    ) -> Result<(i64, Option<MinimizedSedimentree>), Error> {
        let tx = self.db.begin_read().await?;
        let read = self.lookup_in(&tx, id).await;
        D::end_read(tx).await?;
        read
    }

    async fn lookup_in(
        &self,
        tx: &D::Read,
        id: SedimentreeId,
    ) -> Result<(i64, Option<MinimizedSedimentree>), Error> {
        let (rev, tree) = self.shared_in(tx, id).await?;
        Ok((rev, tree.map(|tree| MinimizedSedimentree::clone(&tree))))
    }

    /// [`lookup_in`](Self::lookup_in) without the copy: the cache's own tree, which a reader that
    /// only looks at it holds by reference (it is immutable, and a newer one replaces the entry,
    /// not the tree).
    async fn shared_in(
        &self,
        tx: &D::Read,
        id: SedimentreeId,
    ) -> Result<(i64, Option<Arc<MinimizedSedimentree>>), Error> {
        let tree_id = id.as_bytes().to_vec();
        let Some(state) = queries::tree_state(tx, tree_id.clone()).await? else {
            return Ok((0, None));
        };
        if !state.live {
            return Ok((state.rev, None));
        }
        if let Some(tree) = self.cached(id, state.rev) {
            return Ok((state.rev, Some(tree)));
        }
        let tree = Arc::new(Stored::read(tx, &tree_id).await?.into_tree());
        self.shared.cache.insert(id, state.rev, Arc::clone(&tree));
        Ok((state.rev, Some(tree)))
    }
}

#[future_form(Sendable, Local)]
impl<F: FutureForm, D: SqliteDb, M: DepthMetric + Send + Sync + 'static> MinimizedTreeStore<F>
    for SedimentreeStore<D, M>
{
    type Error = Error;
    type Generation = Generation;
    type Entry = Box<MinimizedSedimentree>;

    fn get(
        &self,
        id: SedimentreeId,
    ) -> F::Future<'_, Result<Lookup<Self::Entry, Self::Generation>, Error>> {
        F::from_future(async move {
            // The epoch first: a `merge` between this read and the `populate` must show.
            let epoch = self.shared.cache.epoch();
            Ok(match self.lookup(id).await? {
                (_, Some(tree)) => Lookup::Hit(Box::new(tree)),
                (rev, None) => Lookup::Miss(Generation { rev, epoch }),
            })
        })
    }

    fn populate(
        &self,
        id: SedimentreeId,
        _tree: MinimizedSedimentree,
        seen: Generation,
    ) -> F::Future<'_, Result<Populate, Error>> {
        F::from_future(async move {
            let rev = self.rev_of(id).await?;
            // Nothing is kept: `get` fills the cache from the rows, and a tree handed in by a
            // node is never trusted over them. The answer is only whether the miss still holds.
            Ok(
                if rev == seen.rev && self.shared.cache.epoch() == seen.epoch {
                    Populate::Populated
                } else {
                    Populate::Stale
                },
            )
        })
    }

    fn merge(&self, _id: SedimentreeId, _update: Sedimentree) -> F::Future<'_, Result<(), Error>> {
        F::from_future(async move {
            self.shared.cache.advance(None);
            Ok(())
        })
    }

    fn remove(&self, id: SedimentreeId) -> F::Future<'_, Result<(), Error>> {
        F::from_future(async move {
            self.shared.cache.advance(Some(id));
            Ok(())
        })
    }
}

/// Clones share the cache and the epoch, and every operation checks the database, so the store
/// meets the shared-store rules (see the module docs).
impl<D: SqliteDb, M: DepthMetric + Send + Sync + 'static> SharedMinimizedTreeStore<Sendable>
    for SedimentreeStore<D, M>
{
}

impl<D: SqliteDb, M: DepthMetric + Send + Sync + 'static> SharedMinimizedTreeStore<Local>
    for SedimentreeStore<D, M>
{
}

impl<D: SqliteDb, M: DepthMetric> crate::sync::Holds for SedimentreeStore<D, M> {
    async fn holds(
        &self,
        tree: SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> bool {
        self.holds_history(tree, heads)
            .await
            .expect("the sedimentree store reads")
    }
}
