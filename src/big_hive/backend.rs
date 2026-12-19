//! What the Document and Write coordinator drivers run against: the hive's storage, as the
//! machines need it. It is to those drivers what `OutboxBackend` is to the outbox driver, so a
//! simulation or a test can stand in for it (the e2e tests wrap the real one to fail a commit),
//! and the drivers themselves hold no store.
//!
//! - **[`Backend::read`]** reads what a Document lacks of its tree: the tree's `rev`, the
//!   revision its published frontier reflects, and the stored commits and fragments the caller
//!   has not seen. It is the "reads committed commits" half of hydration; opening them is the
//!   [`Cipher`](crate::cipher::Cipher)'s.
//! - **[`Backend::heads`]** is the tree's heads, which are the parents of a new commit.
//! - **[`Backend::commit`]** runs the [`Write`]s of one plan in one transaction: it translates
//!   them (see [`crate::translate`]) and hands the rows to the [executor](crate::executor).
//!
//! - **[`Backend::frontier_revs`]** and **[`Backend::tree_rev`]** are the two revisions the Hub
//!   compares to know that a document is stale (its tree is ahead of its published frontier),
//!   without reading any commit.
//! - **[`Backend::trees`]** is the change feed the Hub follows, and **[`Backend::load_cursor`]** and
//!   **[`Backend::save_cursor`]** are where it keeps its place.
//!
//! [`SqliteBackend`] is the production implementation over the real stores. A storage failure that is not
//! contention is the executor's trap (the commit never answers); one in a read panics the loop,
//! as in the other drivers (a store error is a bug or a dead database, and the embedder's spawn
//! surfaces it).

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::part_store::PartStoreRead;
use big_automata::rev::Rev;
use big_automata::rev::RevSource;
use big_automata_sqlite::SqlitePartStore;
use future_form::FutureForm;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::SqliteDb;
use subduction_crypto::signer::Signer;

use crate::cipher::Kind;
use crate::cipher::Ref;
use crate::cipher::Sealed;
use crate::cipher::SealedId;
use crate::coordinator::DocId;
use crate::executor::CommitPlan;
use crate::executor::Executor;
use crate::executor::Frontier;
use crate::executor::PartRows;
use crate::executor::Trap;
use crate::executor::Verdict;
use crate::sedimentree::SedimentreeStore;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::Translator;
use crate::translate::Write;

/// The backend declined to run a commit and wrote nothing. The real one never does (a fault is
/// the executor's trap); a stand-in uses it to exercise the machines' failed-commit path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the commit failed")]
pub struct CommitFailed;

/// The items of a tree that a Document has been given, by kind. A fragment and the loose commit
/// at its head may share an id, so they are kept apart.
#[derive(Debug, Clone, Default)]
pub struct Seen {
    pub commits: BTreeSet<CommitId>,
    pub fragments: BTreeSet<CommitId>,
}

impl Seen {
    pub fn insert(&mut self, id: SealedId) {
        match id.kind {
            Kind::Commit => self.commits.insert(id.head),
            Kind::Fragment => self.fragments.insert(id.head),
        };
    }
}

impl FromIterator<SealedId> for Seen {
    fn from_iter<I: IntoIterator<Item = SealedId>>(ids: I) -> Self {
        let mut seen = Self::default();
        for id in ids {
            seen.insert(id);
        }
        seen
    }
}

impl Extend<SealedId> for Seen {
    fn extend<I: IntoIterator<Item = SealedId>>(&mut self, ids: I) {
        for id in ids {
            self.insert(id);
        }
    }
}

/// What [`Backend::read`] found.
#[derive(Debug)]
pub struct Read {
    /// The tree's revision, read in the same snapshot as the commits.
    pub rev: Rev,
    /// The revision the document's published frontier reflects. Read before the tree, so it can
    /// only be older than the tree, never ahead of it.
    pub frontier_rev: Rev,
    /// The stored commits and fragments the caller had not seen.
    pub sealed: Vec<Sealed>,
}

/// The hive's storage, as the drivers use it. No `Send` bound on the futures, as for the other
/// drivers' backends.
pub trait Backend {
    /// The change feed over every tree of the hive: one entry per tree at the revision of its
    /// latest change, a tombstone for a deleted one.
    type Trees: RevSource<Key = SedimentreeId, Value = (), Selector = ()>;

    /// The future form the hive runs in: `Sendable` when its futures are `Send` (so its loops can
    /// be `tokio::spawn`ed), `Local` when they are not (the browser's). The Hub driver boxes the
    /// Document loops in it, and asks the embedder's `Spawn` for it.
    type Form: FutureForm;

    /// The change feed. A clone of the store's own, so every stream shares its commit watch.
    fn trees(&self) -> Self::Trees;

    /// The revision each document's published frontier reflects, in the order asked (0 for a
    /// document that never published one). One batched read.
    fn frontier_revs(&self, docs: &[DocId]) -> impl Future<Output = Vec<Rev>>;

    /// The revision of `doc`'s tree now (0 if it was never written).
    fn tree_rev(&self, doc: DocId) -> impl Future<Output = Rev>;

    /// The Hub's saved feed cursor (0 on a hive that never saved one).
    fn load_cursor(&self) -> impl Future<Output = Rev>;

    /// Save the Hub's feed cursor. It never moves down.
    fn save_cursor(&self, rev: Rev) -> impl Future<Output = ()>;

    /// The commits and fragments of `doc`'s tree that are not in `seen`.
    fn read(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = Read>;

    /// Run the writes of one plan in one transaction.
    fn commit(&self, writes: Vec<Write>) -> impl Future<Output = Result<Verdict, CommitFailed>>;
}

/// The stores of a hive's database behind [`Backend`].
pub struct SqliteBackend<D: SqliteDb, M, W, S, N, K> {
    db: D,
    executor: Executor<D, M, Ref, W>,
    trees: SedimentreeStore<D, M>,
    parts: SqlitePartStore<D>,
    translator: Translator<K, S, N>,
    trap: Trap,
}

impl<D: SqliteDb, M, W, S, N, K> SqliteBackend<D, M, W, S, N, K> {
    /// `trees` and `parts` are the stores `executor` writes through (clones of its own).
    pub fn new(
        db: D,
        executor: Executor<D, M, Ref, W>,
        trees: SedimentreeStore<D, M>,
        parts: SqlitePartStore<D>,
        translator: Translator<K, S, N>,
        trap: Trap,
    ) -> Self {
        Self {
            db,
            executor,
            trees,
            parts,
            translator,
            trap,
        }
    }
}

impl<D, M, W, S, N, K> SqliteBackend<D, M, W, S, N, K>
where
    D: SqliteDb,
    M: DepthMetric,
    S: Signer<K>,
    N: Directory,
    K: FutureForm,
{
    /// How many loose commits and how many fragments `doc`'s tree holds now (`(0, 0)` for a tree
    /// never written): the size of what a sync of the document sends, since the rows are the
    /// minimal form.
    pub async fn tree_shape(&self, doc: DocId) -> (usize, usize) {
        self.trees
            .tree(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
            .map_or((0, 0), |tree| {
                (tree.loose_commits().count(), tree.fragments().count())
            })
    }
}

impl<D, M, W, S, N, K> Backend for SqliteBackend<D, M, W, S, N, K>
where
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
    W: Encode + Decode,
    K: FutureForm,
    S: Signer<K>,
    N: Directory,
{
    type Trees = SedimentreeStore<D, M>;
    type Form = K;

    fn trees(&self) -> Self::Trees {
        self.trees.clone()
    }

    async fn frontier_revs(&self, docs: &[DocId]) -> Vec<Rev> {
        let frontiers: Vec<_> = docs
            .iter()
            .map(|doc| self.translator.names(*doc).frontier)
            .collect();
        self.parts
            .obj_states(&frontiers)
            .await
            .expect("the part store failed a read")
            .into_iter()
            .map(|state| {
                state
                    .and_then(|state| state.content)
                    .map_or(0, |(payload, _)| Frontier::from_payload(&payload).rev)
            })
            .collect()
    }

    async fn tree_rev(&self, doc: DocId) -> Rev {
        self.trees
            .rev(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
    }

    async fn load_cursor(&self) -> Rev {
        let tx = self.db.begin_read().await.expect("a read begins");
        let rev = queries::feed_cursor(&tx).await;
        D::end_read(tx).await.expect("a read ends");
        Rev::try_from(rev.expect("the cursor reads")).expect("a saved cursor is not negative")
    }

    async fn save_cursor(&self, rev: Rev) {
        let rev = i64::try_from(rev).expect("a rev fits i64");
        self.db
            .write(|tx| Box::pin(async move { queries::save_feed_cursor(tx, rev).await }))
            .await
            .map(drop)
            .expect("the cursor saves");
    }

    async fn read(&self, doc: DocId, seen: Arc<Seen>) -> Read {
        let names = self.translator.names(doc);
        let frontier_rev = self.frontier_revs(&[doc]).await.remove(0);
        let unseen = self
            .trees
            .unseen(names.tree, &seen.commits, &seen.fragments)
            .await
            .expect("the sedimentree store failed a read");
        let commits = unseen.commits.into_iter().map(|commit| Sealed {
            kind: Kind::Commit,
            head: commit.payload().head(),
            parents: commit.payload().parents().clone(),
            blob: commit.blob().as_slice().to_vec(),
        });
        let fragments = unseen.fragments.into_iter().map(|fragment| Sealed {
            kind: Kind::Fragment,
            head: fragment.payload().head(),
            parents: fragment.payload().boundary().clone(),
            blob: fragment.blob().as_slice().to_vec(),
        });
        Read {
            rev: unseen.rev,
            frontier_rev,
            sealed: commits.chain(fragments).collect(),
        }
    }

    async fn commit(&self, writes: Vec<Write>) -> Result<Verdict, CommitFailed> {
        let (docs, keyhive) = self.translator.plan(writes).await;
        let plan = CommitPlan {
            docs,
            certificates: Vec::new(),
            keyhive,
            parts: PartRows::default(),
        };
        Ok(self.executor.run_or_trap(plan, &self.trap).await)
    }
}
