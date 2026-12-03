//! The commit-plan executor: the storage side of the drivers. It takes the rows of a plan, as the
//! [Document](crate::document) machine and the [Write coordinator](crate::coordinator) ask for
//! them, writes every one in a single SQLite write transaction, commits it, and reports what each
//! document's tree did. It decides nothing: it checks what the plan says to check, writes what
//! the plan says to write, and answers.
//!
//! # What a plan carries
//!
//! The machines' plans name rows by kind ([`Plan`](crate::document::Plan),
//! [`DocRows`](crate::coordinator::DocRows)): an opaque ciphertext and a frontier row. A storage
//! transaction needs more than that: the signed sedimentree commit and its blob, the tree it
//! belongs to, the keyhive rows that go with it, the part store's keys. Resolving the one into the
//! other is the driver's job (it holds the signer, the Keyhive boundary's output and the
//! document's keys), so the executor's input is the resolved form, [`CommitPlan`]:
//!
//! - one [`DocCommit`] per document: the sedimentree rows to save in its tree, the frontier row
//!   to publish, and the key epoch its content was encrypted under;
//! - the plan-wide rows: Keyline certificates, [`KeyhiveRows`] (content keys, CGKA operations and
//!   the secrets of a rotation, prekey operations, pending events) and [`PartRows`] (group-part
//!   membership).
//!
//! A plan with no sedimentree rows for a document, only a frontier row, is how the frontier of
//! remote content is published (the machine's `PublishFrontier`). A plan with no documents is a
//! membership or ingest transaction.
//!
//! A plan can also be written into a transaction somebody else owns ([`Executor::write_into`]):
//! that is how a locked keyhive run adds writes to its own transaction: a founded document's first
//! history (so the document and its content are one commit) and the writes of the plan the
//! founding is part of. The owner commits, then calls [`Executor::committed`] for the stores'
//! observers. Epochs are validated as in any plan; a founded document has none to validate (it
//! did not exist when its content was encrypted), and its frontier is written against the tree's
//! revision 0.
//!
//! # What an execution does
//!
//! 1. Opens **one** write transaction: the part store's, which is `BEGIN IMMEDIATE` on the
//!    database. Every other store writes through that same transaction (their `_in` entry
//!    points), so all the rows commit together or not at all.
//! 2. **Validates** the plan's key epochs before writing anything (below).
//! 3. Writes the rows: certificates, keyhive rows, then each document's tree and last the part
//!    store (the frontier payloads and the trees' heads, then membership).
//! 4. Commits, then tells each store it committed, which warms the caches and moves the change
//!    feed (the sedimentree watch, the part store's long polls and watch).
//! 5. Answers with a [`Verdict`]: [`Executed`] (a [`Landed`] per document, the machine's own
//!    type) or [`Verdict::Stale`].
//!
//! # Optimistic validation
//!
//! Encryption happens before the commit, outside any transaction, so a membership change can
//! land in between and make the ciphertext be under a key the document no longer uses. Each
//! document's [`DocCommit::if_epoch`] carries the epoch it was encrypted under (`keyhive_sqlite`'s per-document
//! key epoch, which every CGKA operation of the document bumps). The executor reads each plan
//! document's current epoch **first thing inside the transaction**, and if any differs, rolls
//! back and answers [`Verdict::Stale`] naming the first such document in plan order. Only the
//! plan's own documents are read, so a change to any other document can never fail a plan. A
//! stale plan wrote nothing; the caller re-encrypts and tries again.
//!
//! # Frontier compare-and-set
//!
//! A document's [`FrontierWrite`] carries `if_prior_rev`, the tree revision the heads were
//! computed against. The frontier is written only if the tree's revision **before this plan's
//! batch** is still that revision, that is, the revision [`Landed::prior_rev`] reports. If remote
//! content landed in the tree meanwhile, the row is skipped ([`FrontierOutcome::Stale`]) and the
//! rest of the plan still commits: the row would have claimed a revision that contains content
//! the heads do not. (The task statement for this executor says "`frontier_rev` equals
//! `if_prior_rev`"; the machine's own contract, in its module docs, is the tree's revision, which
//! is what is implemented. The stored frontier carries its revision, see [`Frontier`].)
//!
//! The payload written is a [`Frontier`]: the heads and the revision the row reflects, which is
//! the revision of this plan's batch if the document's tree changed in it, and the tree's current
//! one if not.
//!
//! # Revisions
//!
//! Every tree the plan changes takes the same revision, one batch of the sedimentree store, so a
//! multi-document plan is one step on the change feed. [`Landed::rev`] is that revision.
//! A document whose tree the plan did not change (a duplicate or covered commit, or a
//! frontier-only plan) reports `rev == prior_rev`: the tree is still where it was.
//!
//! # Failures
//!
//! - **Contention** (`SQLITE_BUSY` surviving the busy timeout) is a panic. With one writer
//!   process it means a second writer exists, which breaks an invariant.
//! - **Any other storage error** is a [`Fault`]: the transaction is rolled back, nothing of the
//!   plan is visible, and [`Executor::run_or_trap`] hands the fault to the supervisor through a
//!   [`Trap`] and never answers (the `big_sync/trap.rs` pattern), so the hive is torn down.
//!   [`Executor::execute`] returns it instead, for tests and for drivers that trap themselves.
//! - A plan that breaks the coordinator's invariants (a document or tree named twice) panics.
//!
//! The executor never answers `Failed`: a fault is not recoverable for the instance, so there is
//! nobody to answer. The machines' `Outcome::Failed` path stays for a driver that decides
//! differently.
//!
//! # Laws
//!
//! 1. **Atomic.** After a fault, a stale verdict, a dropped future or a crash, none of a plan's
//!    rows is visible in any store, and no revision was drawn.
//! 2. **One revision per plan** for the trees it changes, and it is the next one: what
//!    [`Landed::rev`] reports is what the change feed shows.
//! 3. **Validation reads only the plan's documents** and happens before any write.
//! 4. **Frontier compare-and-set**: the row is written exactly when the tree's prior revision
//!    equals `if_prior_rev`.
//! 5. **Observers move after the commit**, never before: a store's `committed` is called only
//!    once the transaction is durable.
//! 6. **A frontier is local, and follows its document's parts there.** A frontier object lives in the
//!    local-only heads namespace ([`HIVE_HEADS`](crate::HIVE_HEADS)) and is a member of exactly the
//!    frontier-scope parts ([`frontier_part`]) of the parts its document's object is in **that the
//!    heads scope admits** ([`GroupScope`]). Nobody is granted these parts, and that is structural:
//!    the namespace is local-only, so the part store refuses every remote's request naming it
//!    before any policy runs, so a peer is never served or replayed one.
//!    What peers replay is each changed tree's object, whose payload is the tree's sedimentree
//!    heads, written in the same transaction as the tree
//!    ([`SedimentreeStore::head_payloads`](crate::sedimentree::SedimentreeStore::head_payloads)).
//! 7. **No heads for a document out of the scope.** A frontier row of a document none of whose
//!    parts the heads scope admits is not written ([`FrontierOutcome::OutOfScope`]), the scope
//!    being read in the transaction, which holds the writer. A publication in flight when the
//!    scope narrows therefore cannot land after [`Executor::align_heads`] retracted what the
//!    document had published.
//! 8. **A tree is never without its arrival marker.** A tree that lives is a member of the local
//!    arrivals part ([`arrivals_part`](crate::sedimentree::arrivals_part)) through its marker
//!    object, written in the same transaction as the tree, here and in
//!    [`SedimentreeStore::apply`](crate::sedimentree::SedimentreeStore::apply) (a remote ingest);
//!    a retired tree's marker leaves with it. So a crash leaves no tree without its marker and no
//!    marker without its tree. Nobody is granted the part.
//!
//! # Platforms
//!
//! Generic over [`SqliteDb`], like the stores it drives; no timers or threads of its own.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::error::Error;
use std::sync::Arc;

use crate::HiveNamespaces as _;
use crate::HivePartStore;
use automerge::ChangeHash;
use beekem::operation::CgkaOperation;
use big_automata::part_store::PartStoreWrite;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::ObjPayload;
use big_automata_sqlite::SqlitePartTx;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_content::reference::ContentRef;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::principal::individual::op::KeyOp;
use keyhive_crypto::digest::Digest;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyhive_crypto::verified::Verified;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::VerifiedCertificate;
use keyline_sqlite::SqliteKeyline;
use keyline_sqlite::Staged;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use tokio::sync::mpsc;

use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::document::Landed;
use crate::scope::GroupScope;
use crate::scope::ScopeWatch;
use crate::sedimentree::Batch;
use crate::sedimentree::Mutation;
use crate::sedimentree::Save;
use crate::sedimentree::SedimentreeStore;
use crate::sqlite::queries;

#[cfg(test)]
pub(crate) mod suite;

/// The part of the heads namespace ([`HIVE_HEADS`](crate::HIVE_HEADS)) that stands for the group
/// part `group` in the frontier scope: a frontier object is a member of `frontier_part(g)` for
/// each group part `g` its document's object is in. The part is `group` itself, since the
/// namespace holds no other family of parts. The namespace is local-only, so the store refuses
/// every remote's request naming it before any policy runs: no peer is served or replayed a
/// frontier. Local consumers list frontiers by group part (or all of them,
/// [`frontier_all_part`]) through
/// [`BigHive::automerge_heads_part_store`](crate::BigHive::automerge_heads_part_store).
pub fn frontier_part(group: &PartKey) -> PartKey {
    group.clone()
}

/// The one part of the heads namespace every frontier the heads scope admits is a member of,
/// whatever parts its document is in: how a consumer that wants all frontiers (blobs, the
/// cabinet's index) follows them, and the only part that lists the frontier of a document in no
/// group part (one that arrived by interest alone is a member of the object lane, which no
/// frontier follows a tree into, and one no grant has put in a part is a member of nothing). The
/// key cannot be a [`frontier_part`]: those are group parts' keys, 32-byte principals, and this
/// one is not.
pub fn frontier_all_part() -> PartKey {
    PartKey::new(b"all")
}

/// A document's frontier row: `heads` (the automerge heads of the materialized document) published
/// as the payload of `obj`, which is made a member of the frontier-scope part
/// ([`frontier_part`]) of every part `like` (the document's own object) is a member of, so a
/// local consumer knows which group parts a document comes from. The parts are read **inside the
/// transaction, after the plan's own membership rows are written**, so a membership change that
/// landed between building the plan and running it (or that is part of it) is what the frontier
/// follows. The caller names the two objects; the executor does not derive them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierWrite {
    pub obj: ObjKey,
    /// The object whose parts the frontier joins, in the frontier scope.
    pub like: ObjKey,
    pub heads: Vec<ChangeHash>,
    /// Written only if the tree's revision before this plan is this one.
    pub if_prior_rev: Rev,
    /// The key epoch the document was materialized at, stored in the payload as the caller
    /// states it: the executor does not read the document's epoch for it, because the heads were
    /// read under the caller's epoch, not under whatever the epoch is when the plan runs.
    pub epoch: Epoch,
}

/// One document's rows of a plan.
pub struct DocCommit {
    /// The coordinator's name for the document; [`Landed`] is reported under it.
    pub doc: DocId,
    pub tree: SedimentreeId,
    pub commits: Vec<Save<LooseCommit>>,
    pub fragments: Vec<Save<Fragment>>,
    pub frontier: Option<FrontierWrite>,
    /// The keyhive document whose key epoch [`DocCommit::if_epoch`] is checked against.
    pub keyhive_doc: DocumentId,

    /// The key epoch the content was encrypted under (the coordinator's
    /// [`DocRows::if_epoch`](crate::coordinator::DocRows::if_epoch)), if the plan expects one.
    pub if_epoch: Option<Epoch>,
}

/// Group-part membership: `(object, part)` pairs. Additions are written before removals.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartRows {
    pub add: Vec<(ObjKey, PartKey)>,
    pub remove: Vec<(ObjKey, PartKey)>,
}

/// The keyhive rows of a plan, written through `keyhive_sqlite`'s session.
#[derive(Clone)]
pub struct KeyhiveRows<T: ContentRef> {
    /// The leaf secrets of a rotation.
    pub key_pairs: Vec<(ShareKey, ShareSecretKey)>,
    pub prekey_ops: Vec<(IndividualId, Vec<Arc<KeyOp>>)>,
    pub cgka_ops: Vec<(DocumentId, Vec<Arc<Verified<CgkaOperation>>>)>,
    pub content_heads: Vec<(DocumentId, Vec<T>)>,
    pub content_keys: Vec<(DocumentId, T, SymmetricKey)>,
    pub pending_put: Vec<StaticEvent<T>>,
    pub pending_drop: Vec<Digest<StaticEvent<T>>>,
}

impl<T: ContentRef> Default for KeyhiveRows<T> {
    fn default() -> Self {
        Self {
            key_pairs: Vec::new(),
            prekey_ops: Vec::new(),
            cgka_ops: Vec::new(),
            content_heads: Vec::new(),
            content_keys: Vec::new(),
            pending_put: Vec::new(),
            pending_drop: Vec::new(),
        }
    }
}

/// Rows of the caller's own tables, written in a plan's own commit transaction (see
/// [`Plan::with_rows`](crate::Plan::with_rows)): erased over the database, which only the
/// executor that runs it knows. It runs after every check and every row of the plan, before the
/// commit, so its writes commit with the plan or go with its rollback. It answers `Err` to abort
/// the plan, whatever the caller's own reason was (the caller keeps that).
#[derive(Clone)]
pub struct Rows(Arc<dyn std::any::Any + Send + Sync>);

type RowsFn<D> = Arc<
    dyn for<'a> Fn(&'a <D as SqliteDb>::Write) -> futures::future::BoxFuture<'a, Result<(), ()>>
        + Send
        + Sync,
>;

impl Rows {
    pub fn new<D: SqliteDb>(
        run: impl for<'a> Fn(&'a D::Write) -> futures::future::BoxFuture<'a, Result<(), ()>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self(Arc::new(Arc::new(run) as RowsFn<D>))
    }

    async fn run<D: SqliteDb>(&self, tx: &D::Write) -> Result<(), ()> {
        let run = self
            .0
            .downcast_ref::<RowsFn<D>>()
            .expect("the rows are of the database the executor runs on");
        run(tx).await
    }
}

impl std::fmt::Debug for Rows {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Rows")
    }
}

/// Everything one transaction writes.
pub struct CommitPlan<T: ContentRef, W> {
    pub docs: Vec<DocCommit>,
    pub certificates: Vec<VerifiedCertificate<W>>,
    /// The sealed keyhive rows (key pairs, content keys, waiting events) by the individual of ours
    /// they belong to, each written under that individual's key-encryption keys. A plan may carry
    /// writes by several individuals (a write of several documents, each by its own writer), so
    /// the rows are kept apart: a row sealed under one individual's keys is never written through
    /// another's store.
    pub keyhive: BTreeMap<IndividualId, KeyhiveRows<T>>,
    /// The content heads each frontier of the plan publishes: one copy every individual shares
    /// (`kh_content_heads`), so no individual's rows and no individual's store.
    pub content_heads: Vec<(DocumentId, Vec<T>)>,
    pub parts: PartRows,
    /// The caller's own rows, written last, in this transaction ([`Rows`]).
    pub rows: Option<Rows>,
}

impl<T: ContentRef, W> CommitPlan<T, W> {
    /// A plan that writes nothing yet.
    pub fn new() -> Self {
        Self {
            docs: Vec::new(),
            certificates: Vec::new(),
            keyhive: BTreeMap::new(),
            content_heads: Vec::new(),
            parts: PartRows::default(),
            rows: None,
        }
    }

    /// The keyhive rows of `who`, to add to.
    pub fn keyhive_of(&mut self, who: IndividualId) -> &mut KeyhiveRows<T> {
        self.keyhive.entry(who).or_default()
    }
}

impl<T: ContentRef, W> Default for CommitPlan<T, W> {
    fn default() -> Self {
        Self::new()
    }
}
/// The payload of a frontier object in the part store: the heads, the tree revision they
/// reflect (`frontier_rev`), and the key epoch the document was materialized at. A row whose
/// epoch differs is a different payload, so an epoch move with unchanged heads still draws a new
/// revision of the frontier object for a consumer following it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frontier {
    pub heads: Vec<ChangeHash>,
    pub rev: Rev,
    pub epoch: Epoch,
}

impl Frontier {
    pub fn to_payload(&self) -> ObjPayload {
        serde_json::json!({
            "heads": self.heads.iter().map(ToString::to_string).collect::<Vec<_>>(),
            "rev": self.rev,
            "epoch": self.epoch,
        })
    }

    /// Read a payload this executor wrote. Any other shape is a broken invariant and panics.
    pub fn from_payload(payload: &ObjPayload) -> Self {
        let heads = payload["heads"]
            .as_array()
            .expect("a frontier payload has heads")
            .iter()
            .map(|head| {
                head.as_str()
                    .and_then(|head| head.parse().ok())
                    .expect("a frontier head is a change hash")
            })
            .collect();
        Self {
            heads,
            rev: payload["rev"]
                .as_u64()
                .expect("a frontier payload has a revision"),
            epoch: payload["epoch"]
                .as_u64()
                .expect("a frontier payload has an epoch"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontierOutcome {
    /// The document had no frontier row.
    Absent,
    Written,
    /// The tree was no longer at `if_prior_rev`: the row was skipped.
    Stale,
    /// The heads scope admits none of the document's parts: the row was skipped (law 7).
    OutOfScope,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocReport {
    pub doc: DocId,
    pub landed: Landed,
    pub frontier: FrontierOutcome,
}

/// What a committed plan did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Executed {
    /// Per document, in the plan's order.
    pub docs: Vec<DocReport>,
    /// The revision the plan's batch drew, if it changed any tree.
    pub tree_rev: Option<Rev>,
    /// The part store's revision, if the plan changed one of its log rows.
    pub parts_rev: Option<Rev>,
}

impl Executed {
    /// What the Write coordinator's `committed` takes.
    pub fn landed(&self) -> Vec<(DocId, Landed)> {
        self.docs
            .iter()
            .map(|report| (report.doc, report.landed))
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Committed(Executed),
    /// The caller's rows ([`Rows`]) refused: nothing was written.
    RowsAborted,
    /// A document's key epoch moved since its content was encrypted; nothing was written.
    Stale {
        doc: DocId,
    },
}

/// Where in an execution a fault happened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Begin,
    Epoch,
    Certificates,
    Keyhive,
    Tree,
    Frontier,
    Membership,
    Commit,
    Rollback,
}

/// A storage failure that is not contention. The plan was rolled back.
#[derive(Debug, thiserror::Error)]
#[error("storage fault while {stage:?}: {source}")]
pub struct Fault {
    pub stage: Stage,
    #[source]
    source: Box<dyn Error + Send + Sync>,
}

impl Fault {
    /// Contention is a panic, not a fault: see the module docs.
    fn new(stage: Stage, source: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        let source = source.into();
        let mut link: Option<&(dyn Error + 'static)> = Some(&*source);
        while let Some(error) = link {
            assert!(
                !matches!(error.downcast_ref::<SqlError>(), Some(SqlError::Busy(_))),
                "write contention at {stage:?}: a second writer exists on the hive's database: {error}"
            );
            link = error.source();
        }
        Self { stage, source }
    }
}

fn at<E: Into<Box<dyn Error + Send + Sync>>>(stage: Stage) -> impl FnOnce(E) -> Fault {
    move |source| Fault::new(stage, source)
}

/// What stops an execution before its commit.
pub enum Stop {
    Stale(DocId),
    /// The caller's rows ([`Rows`]) refused.
    Rows,
    Fault(Fault),
}

impl From<Fault> for Stop {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

/// Where a fault goes: the supervisor, which tears the hive down (the `big_sync/trap.rs`
/// pattern).
#[derive(Clone)]
pub struct Trap {
    faults: mpsc::Sender<Fault>,
}

impl Trap {
    pub fn new() -> (Self, mpsc::Receiver<Fault>) {
        let (faults, rx) = mpsc::channel(1);
        (Self { faults }, rx)
    }
}

/// The keyhive store of an individual of ours, over the hive's database: how a plan's sealed rows
/// are written as the individual the plan is of. An individual whose keys the hive has not opened
/// has none, and asking for it is a programming error: a plan carries keyhive rows of an
/// individual only after its keyhive made them.
pub type Stores<T, D> = Arc<dyn Fn(IndividualId) -> SqliteKeyhiveStore<T, D> + Send + Sync>;

/// The four stores of a hive's database, over one [`SqliteDb`] handle.
pub struct Executor<D: SqliteDb, M, T, W> {
    trees: SedimentreeStore<D, M>,
    keyline: SqliteKeyline<W, D>,
    stores: Stores<T, D>,
    parts: HivePartStore<D>,
    /// The local-only heads namespace ([`HIVE_HEADS`](crate::HIVE_HEADS)): the frontier objects and
    /// the frontier-scope parts that list them.
    frontiers: HivePartStore<D>,
    /// Which group parts' documents publish heads. [`GroupScope::All`] until the hive gives it
    /// its own ([`Executor::scoped`]).
    heads: ScopeWatch,
}

/// What a transaction staged, for the stores' `committed` once it is durable.
pub struct Written<W> {
    batch: Batch,
    certificates: Option<Staged<W>>,
    docs: Vec<DocReport>,
}

impl<D, M, T, W> Executor<D, M, T, W>
where
    D: SqliteDb,
    M: DepthMetric,
    T: ContentRef,
    W: Encode + Decode,
{
    /// The stores must be attached to the same database.
    pub fn new(
        trees: SedimentreeStore<D, M>,
        keyline: SqliteKeyline<W, D>,
        stores: Stores<T, D>,
        parts: HivePartStore<D>,
    ) -> Self {
        Self {
            trees,
            keyline,
            stores,
            frontiers: parts.heads(),
            parts,
            heads: ScopeWatch::fixed(GroupScope::All),
        }
    }

    /// The executor, publishing heads only for the documents `heads` admits.
    pub fn scoped(mut self, heads: ScopeWatch) -> Self {
        self.heads = heads;
        self
    }

    /// [`align_heads`](Self::align_heads), with a fault sent to the supervisor as for
    /// [`run_or_trap`](Self::run_or_trap).
    pub async fn align_or_trap(&self, docs: &[(ObjKey, ObjKey)], trap: &Trap) {
        if let Err(fault) = self.align_heads(docs).await {
            trap.faults
                .send(fault)
                .await
                .expect("the supervisor outlives the executor");
            std::future::pending().await
        }
    }

    /// Make the heads published for each of `docs` (its tree object, and its frontier object)
    /// what the scope admits now, in one transaction: the frontier object is a member of the
    /// frontier-scope part of exactly the parts of the tree object that the scope admits, and a
    /// frontier that is left with none is dropped altogether. A document with no frontier is
    /// left alone, and what the scope admits is only what publishes again: the catch-up of a
    /// document that entered the scope is the Hub's.
    pub async fn align_heads(&self, docs: &[(ObjKey, ObjKey)]) -> Result<(), Fault> {
        if docs.is_empty() {
            return Ok(());
        }
        let mut tx = self.parts.begin().await.map_err(at(Stage::Begin))?;
        match self.align_in(&mut tx, docs).await {
            Ok(()) => tx.commit().await.map(drop).map_err(at(Stage::Commit)),
            Err(fault) => {
                tx.rollback().await.map_err(at(Stage::Rollback))?;
                Err(fault)
            }
        }
    }

    async fn align_in(
        &self,
        tx: &mut SqlitePartTx<D>,
        docs: &[(ObjKey, ObjKey)],
    ) -> Result<(), Fault> {
        let objects: Vec<_> = docs.iter().map(|(object, _)| object.clone()).collect();
        let frontiers: Vec<_> = docs.iter().map(|(_, frontier)| frontier.clone()).collect();
        let of = self
            .parts
            .obj_states_in(tx, &objects)
            .await
            .map_err(at(Stage::Membership))?;
        let held = self
            .frontiers
            .obj_states_in(tx, &frontiers)
            .await
            .map_err(at(Stage::Membership))?;
        let (mut add, mut remove, mut dropped) = (Vec::new(), Vec::new(), Vec::new());
        for (((_, frontier), of), held) in docs.iter().zip(of).zip(held) {
            let Some(held) = held else { continue };
            let parts = of.map(|state| state.parts).unwrap_or_default();
            let in_scope = self.heads.admits(&parts);
            let mut desired: BTreeSet<PartKey> = parts
                .iter()
                .filter(|part| self.heads.admits_part(part))
                .map(frontier_part)
                .collect();
            if in_scope {
                desired.insert(frontier_all_part());
            }
            add.extend(
                desired
                    .difference(&held.parts)
                    .map(|part| (frontier.clone(), part.clone())),
            );
            remove.extend(
                held.parts
                    .difference(&desired)
                    .map(|part| (frontier.clone(), part.clone())),
            );
            if !in_scope && held.content.is_some() {
                dropped.push(frontier.clone());
            }
        }
        if !add.is_empty() {
            self.frontiers
                .add_members(tx, &add)
                .await
                .map_err(at(Stage::Membership))?;
        }
        if !remove.is_empty() {
            self.frontiers
                .remove_members(tx, &remove)
                .await
                .map_err(at(Stage::Membership))?;
        }
        if !dropped.is_empty() {
            self.frontiers
                .drop_payloads(tx, &dropped)
                .await
                .map_err(at(Stage::Frontier))?;
        }
        Ok(())
    }

    /// [`execute`](Self::execute), with a fault sent to the supervisor: the future then never
    /// completes, so nothing is answered for a plan whose fate the hive cannot continue from.
    pub async fn run_or_trap(&self, plan: CommitPlan<T, W>, trap: &Trap) -> Verdict {
        match self.execute(plan).await {
            Ok(verdict) => verdict,
            Err(fault) => {
                trap.faults
                    .send(fault)
                    .await
                    .expect("the supervisor outlives the executor");
                std::future::pending().await
            }
        }
    }

    /// Run `plan` in one write transaction.
    ///
    /// # Panics
    ///
    /// On write contention, and if the plan names a document or a tree twice.
    pub async fn execute(&self, plan: CommitPlan<T, W>) -> Result<Verdict, Fault> {
        let docs: BTreeSet<_> = plan.docs.iter().map(|doc| doc.doc).collect();
        let trees: BTreeSet<_> = plan.docs.iter().map(|doc| doc.tree).collect();
        assert!(
            docs.len() == plan.docs.len() && trees.len() == plan.docs.len(),
            "a plan names each document and tree once"
        );

        let instr_start = web_time::Instant::now(); // INSTR
        let mut tx = self.parts.begin().await.map_err(at(Stage::Begin))?;
        let instr_begin = instr_start.elapsed(); // INSTR
        let written = match self.write(&mut tx, plan).await {
            Ok(written) => written,
            Err(stop) => {
                // Dropping the transaction would roll it back too; doing it here makes a failed
                // rollback visible.
                if let Err(error) = tx.rollback().await {
                    let cause = match &stop {
                        Stop::Fault(fault) => fault.to_string(),
                        Stop::Stale(doc) => format!("document {doc} was stale"),
                        Stop::Rows => "the caller's rows refused".to_owned(),
                    };
                    return Err(Fault::new(
                        Stage::Rollback,
                        format!("{error}; the plan had stopped on: {cause}"),
                    ));
                }
                return match stop {
                    Stop::Stale(doc) => Ok(Verdict::Stale { doc }),
                    Stop::Rows => Ok(Verdict::RowsAborted),
                    Stop::Fault(fault) => Err(fault),
                };
            }
        };
        let instr_written = instr_start.elapsed(); // INSTR
        let parts_rev = tx.commit().await.map_err(at(Stage::Commit))?;
        tracing::info!(?instr_begin, instr_write = ?(instr_written - instr_begin), instr_commit = ?(instr_start.elapsed() - instr_written), total = ?instr_start.elapsed(), "INSTR executor execute timing"); // INSTR
        Ok(Verdict::Committed(self.committed(written, parts_rev)))
    }

    /// Write `plan` into `tx`, a write transaction the caller owns, and leave it open: the rows
    /// commit or roll back with whatever else the caller has written in it. This is how a locked
    /// keyhive run adds writes to the transaction that carries its own rows: a founding's first
    /// history (so the document and its content are one commit), and the writes of the plan the
    /// founding is part of. The caller commits `tx`, and only then calls
    /// [`committed`](Self::committed) with what this returned.
    ///
    /// A document of the plan whose epoch moved since its content was encrypted stops the write
    /// ([`Stop::Stale`]), as in [`execute`](Self::execute); the caller rolls its transaction back.
    pub(crate) async fn write_into(
        &self,
        tx: &mut SqlitePartTx<D>,
        plan: CommitPlan<T, W>,
    ) -> Result<Written<W>, Stop> {
        self.write(tx, plan).await
    }

    /// The transaction `written` was written in is durable: now the observers may move.
    pub(crate) fn committed(&self, written: Written<W>, parts_rev: Option<Rev>) -> Executed {
        let Written {
            batch,
            certificates,
            docs,
        } = written;
        let tree_rev = batch.rev();
        self.trees.committed(batch);
        if let Some(staged) = certificates {
            self.keyline.committed(staged);
        }
        Executed {
            docs,
            tree_rev,
            parts_rev,
        }
    }

    async fn write(
        &self,
        tx: &mut SqlitePartTx<D>,
        plan: CommitPlan<T, W>,
    ) -> Result<Written<W>, Stop> {
        let CommitPlan {
            docs,
            certificates,
            keyhive,
            content_heads,
            mut parts,
            rows,
        } = plan;
        let x = tx.executor();

        // Validation first, over the plan's own documents only.
        self.check_epochs(x, &docs).await?;

        let staged_certificates = if certificates.is_empty() {
            None
        } else {
            Some(
                self.keyline
                    .insert_in(x, certificates)
                    .await
                    .map_err(at(Stage::Certificates))?,
            )
        };

        Self::put_heads(x, &content_heads).await?;
        for (individual, keyhive) in &keyhive {
            let store = (self.stores)(*individual);
            let session = store.session(x);
            session
                .put_key_pairs(&keyhive.key_pairs)
                .await
                .map_err(at(Stage::Keyhive))?;
            for (who, ops) in &keyhive.prekey_ops {
                session
                    .append_prekey_ops(*who, ops)
                    .await
                    .map_err(at(Stage::Keyhive))?;
            }
            for (doc, ops) in &keyhive.cgka_ops {
                session
                    .append_cgka_ops(*doc, ops)
                    .await
                    .map_err(at(Stage::Keyhive))?;
            }
            for (doc, heads) in &keyhive.content_heads {
                session
                    .put_content_heads(*doc, heads)
                    .await
                    .map_err(at(Stage::Keyhive))?;
            }
            for (doc, content_ref, key) in &keyhive.content_keys {
                session
                    .cache_content_key(*doc, content_ref, key)
                    .await
                    .map_err(at(Stage::Keyhive))?;
            }
            session
                .drop_pending_events(&keyhive.pending_drop)
                .await
                .map_err(at(Stage::Keyhive))?;
            session
                .put_pending_events(&keyhive.pending_put)
                .await
                .map_err(at(Stage::Keyhive))?;
        }

        // The trees, all in one batch: one revision for the plan.
        let mut batch = self.trees.batch();
        let mut reports = Vec::with_capacity(docs.len());
        let mut payloads = Vec::new();
        // the frontiers to write: the report each is of, the frontier object, the object whose
        // parts it joins, and its payload
        let mut heads = Vec::new();
        for doc in docs {
            let tree_id = doc.tree.as_bytes().to_vec();
            let prior = queries::tree_state(x, tree_id)
                .await
                .map_err(at(Stage::Tree))?
                .map_or(0, |state| rev_of(state.rev));
            let changed = if doc.commits.is_empty() && doc.fragments.is_empty() {
                false
            } else {
                self.trees
                    .apply_in(
                        x,
                        &mut batch,
                        doc.tree,
                        Mutation::Save {
                            commits: doc.commits,
                            fragments: doc.fragments,
                        },
                    )
                    .await
                    .map_err(at(Stage::Tree))?
                    .changed
            };
            // The batch's revision is fixed by its first change, so it is this document's if the
            // document changed in it; a document the plan left alone is still where it was.
            let landed = Landed {
                rev: if changed {
                    batch
                        .rev()
                        .expect("a changed tree took the batch's revision")
                } else {
                    prior
                },
                prior_rev: prior,
            };
            let frontier = match doc.frontier {
                None => FrontierOutcome::Absent,
                Some(row) if row.if_prior_rev != prior => FrontierOutcome::Stale,
                Some(row) => {
                    let frontier = Frontier {
                        heads: row.heads,
                        rev: landed.rev,
                        epoch: row.epoch,
                    };
                    heads.push((reports.len(), row.obj, row.like, frontier.to_payload()));
                    FrontierOutcome::Written
                }
            };
            reports.push(DocReport {
                doc: doc.doc,
                landed,
                frontier,
            });
        }

        // the heads of every tree the plan changed, which peers replay (the store publishes
        // nothing for a store that was not made to)
        payloads.extend(
            self.trees
                .head_payloads(x, &batch)
                .await
                .map_err(at(Stage::Tree))?,
        );
        // each changed tree's local arrival marker, in this transaction like the heads above (law
        // 8): additions join the plan's own, so the marker is a member before its payload lands
        self.add_arrivals(x, &batch, &mut parts, &mut payloads)
            .await?;
        for refused in self.write_parts(tx, parts, payloads, heads).await? {
            reports[refused].frontier = FrontierOutcome::OutOfScope;
        }
        // last: the caller's rows see the plan's own as written, and nothing of the plan's checks
        // follows them
        if let Some(rows) = rows {
            rows.run::<D>(tx.executor())
                .await
                .map_err(|()| Stop::Rows)?;
        }

        Ok(Written {
            batch,
            certificates: staged_certificates,
            docs: reports,
        })
    }

    /// The content heads the plan's frontiers publish, one copy for every individual.
    async fn put_heads(x: &D::Write, content_heads: &[(DocumentId, Vec<T>)]) -> Result<(), Stop> {
        for (doc, heads) in content_heads {
            SqliteKeyhiveStore::<T, D>::put_content_heads_in(x, *doc, heads)
                .await
                .map_err(at(Stage::Keyhive))?;
        }
        Ok(())
    }

    /// A document whose epoch is not the one its content was encrypted under stops the write.
    async fn check_epochs(&self, x: &D::Write, docs: &[DocCommit]) -> Result<(), Stop> {
        for doc in docs {
            let Some(if_epoch) = doc.if_epoch else {
                continue;
            };
            // the epoch table is the replica's, read as no particular individual
            let now = SqliteKeyhiveStore::<T, D>::doc_epoch_in(x, doc.keyhive_doc)
                .await
                .map_err(at(Stage::Epoch))?;
            if now != if_epoch {
                return Err(Stop::Stale(doc.doc));
            }
        }
        Ok(())
    }

    /// Each changed tree's local arrival marker (law 8), joined to the plan's own part rows: the
    /// additions make the marker a member before its payload lands in the same transaction.
    async fn add_arrivals(
        &self,
        x: &impl sqlite_rs::Executor,
        batch: &crate::sedimentree::Batch,
        parts: &mut PartRows,
        payloads: &mut Vec<(ObjKey, ObjPayload)>,
    ) -> Result<(), Fault> {
        let arrivals = self
            .trees
            .arrival_rows(x, batch)
            .await
            .map_err(at(Stage::Tree))?;
        parts.add.extend(arrivals.add);
        parts.remove.extend(arrivals.remove);
        payloads.extend(arrivals.payloads);
        Ok(())
    }

    /// The part store's rows of a plan: its own membership first (additions before removals), so
    /// that the parts the frontiers join are read after them, in this transaction; then the
    /// payloads (the frontiers', and the trees' heads); then each frontier's membership, which is
    /// that of the object it is `like` that the heads scope admits, in the frontier scope
    /// ([`frontier_part`]). A frontier none of whose parts the scope admits is not written (law
    /// 7): the indexes into the plan's reports of those are what this answers.
    async fn write_parts(
        &self,
        tx: &mut SqlitePartTx<D>,
        parts: PartRows,
        payloads: Vec<(ObjKey, ObjPayload)>,
        heads: Vec<(usize, ObjKey, ObjKey, ObjPayload)>,
    ) -> Result<Vec<usize>, Fault> {
        if !parts.add.is_empty() {
            self.parts
                .add_members(tx, &parts.add)
                .await
                .map_err(at(Stage::Membership))?;
        }
        if !parts.remove.is_empty() {
            self.parts
                .remove_members(tx, &parts.remove)
                .await
                .map_err(at(Stage::Membership))?;
        }
        let likes: Vec<_> = heads.iter().map(|(_, _, like, _)| like.clone()).collect();
        let states = if likes.is_empty() {
            Vec::new()
        } else {
            self.parts
                .obj_states_in(tx, &likes)
                .await
                .map_err(at(Stage::Membership))?
        };
        let (mut refused, mut members, mut frontiers) = (Vec::new(), Vec::new(), Vec::new());
        for ((report, obj, _, payload), state) in heads.into_iter().zip(states) {
            let like = state.map(|state| state.parts).unwrap_or_default();
            if !self.heads.admits(&like) {
                refused.push(report);
                continue;
            }
            members.extend(
                like.iter()
                    .filter(|part| self.heads.admits_part(part))
                    .map(|part| (obj.clone(), frontier_part(part))),
            );
            members.push((obj.clone(), frontier_all_part()));
            frontiers.push((obj, payload));
        }
        if !payloads.is_empty() {
            self.parts
                .set_payloads(tx, payloads)
                .await
                .map_err(at(Stage::Frontier))?;
        }
        if !frontiers.is_empty() {
            self.frontiers
                .set_payloads(tx, frontiers)
                .await
                .map_err(at(Stage::Frontier))?;
        }
        if !members.is_empty() {
            self.frontiers
                .add_members(tx, &members)
                .await
                .map_err(at(Stage::Membership))?;
        }
        Ok(refused)
    }
}

fn rev_of(rev: i64) -> Rev {
    Rev::try_from(rev).expect("a stored rev is not negative")
}
