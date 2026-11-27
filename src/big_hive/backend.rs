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
//! [`Hive`] is the production implementation over the real stores. A storage failure that is not
//! contention is the executor's trap (the commit never answers); one in a read panics the loop,
//! as in the other drivers (a store error is a bug or a dead database, and the embedder's spawn
//! surfaces it).

use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::part_store::PartStoreRead;
use big_automata::rev::Rev;
use big_automata_sqlite::SqlitePartStore;
use future_form::Local;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use sedimentree_core::depth::DepthMetric;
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
    /// The commits and fragments of `doc`'s tree that are not in `seen`.
    fn read(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = Read>;

    /// The heads of `doc`'s tree: empty for a tree that does not exist yet.
    fn heads(&self, doc: DocId) -> impl Future<Output = BTreeSet<CommitId>>;

    /// Run the writes of one plan in one transaction.
    fn commit(&self, writes: Vec<Write>) -> impl Future<Output = Result<Verdict, CommitFailed>>;
}

/// The stores of a hive's database behind [`Backend`].
pub struct Hive<D: SqliteDb, M, W, S, N> {
    executor: Executor<D, M, Ref, W>,
    trees: SedimentreeStore<D, M>,
    parts: SqlitePartStore<D>,
    translator: Translator<S, N>,
    trap: Trap,
}

impl<D: SqliteDb, M, W, S, N> Hive<D, M, W, S, N> {
    /// `trees` and `parts` are the stores `executor` writes through (clones of its own).
    pub fn new(
        executor: Executor<D, M, Ref, W>,
        trees: SedimentreeStore<D, M>,
        parts: SqlitePartStore<D>,
        translator: Translator<S, N>,
        trap: Trap,
    ) -> Self {
        Self {
            executor,
            trees,
            parts,
            translator,
            trap,
        }
    }
}

impl<D, M, W, S, N> Backend for Hive<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric,
    W: Encode + Decode,
    S: Signer<Local>,
    N: Directory,
{
    async fn read(&self, doc: DocId, seen: Arc<Seen>) -> Read {
        let names = self.translator.names(doc);
        let frontier_rev = self
            .parts
            .obj_states(std::slice::from_ref(&names.frontier))
            .await
            .expect("the part store failed a read")
            .remove(0)
            .and_then(|state| state.content)
            .map_or(0, |(payload, _)| Frontier::from_payload(&payload).rev);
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

    async fn heads(&self, doc: DocId) -> BTreeSet<CommitId> {
        self.trees
            .heads(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
            .into_iter()
            .flatten()
            .collect()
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
