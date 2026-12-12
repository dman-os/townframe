//! What the Document and Write coordinator drivers run against: the hive's storage, as the
//! machines need it. It is to those drivers what `OutboxBackend` is to the outbox driver, so a
//! simulation or a test can stand in for it (the e2e tests wrap the real one to fail a commit),
//! and the drivers themselves hold no store.
//!
//! - **[`Backend::read`]** reads what a Document lacks of its tree: the tree's `rev`, the
//!   revision its published frontier reflects, and the stored commits and fragments the caller
//!   has not seen. It is the "reads committed commits" half of hydration; opening them is the
//!   [`Cipher`](crate::cipher::Cipher)'s.
//!   **Who may write what a Document shows.** Every item is stored, served and relayed as
//!   committed (an author's standing is not checked on receive: that would make acceptance depend
//!   on the order revocations arrive in, and replicas would diverge). The check is at
//!   materialization: a read leaves out every commit and fragment whose author has never held
//!   `Edit` or more over the document's keyhive document, by Keyline's monotone
//!   `positive_power` (which a revocation never lowers, so the answer only grows as
//!   certificates arrive, in any order), and reports how many in [`Read::withheld`]. The Document
//!   applies what it was given; automerge queues the descendants of a change it never received
//!   (their dependencies are missing), so a never-editor's change and everything built on it stay
//!   out. Withheld items are not marked seen, so a later read finds them again: the Document
//!   reads again whenever the keyhive epoch moves, which the keyhive driver reports for a grant,
//!   including an upgrade of an existing reader (the powers of the readers are part of what it
//!   diffs). Only "is an editor" is cached per (document, author): that answer never flips, while
//!   "not yet" is asked again. Nothing is rechecked per change, only per distinct unseen author.
//!   **The watermark.** An author that held `Edit` and holds it no more (positive power of at
//!   least `Edit`, effective power below it) is *revoked*, and only the changes it made before
//!   the revocation count. Keyline's `retain` watermark says which: each revocation records, for
//!   the document, the content heads its signer had applied (the heads the executor records with
//!   every commit that applies content, or with the publication that first names a hydration's
//!   heads, are handed to keyhive before it signs one), and a revoked
//!   author's change applies only if
//!   it is an ancestor of (or equal to) those heads. A change that is not came after the
//!   revocation as far as the revoker could see, whether it truly did or was backdated or only
//!   arrived late: keyhive cannot tell them apart (`threat_model.md`, T5), so **the whiteout is
//!   Keyline's semantics, not a choice of big_hive's**. A change outside the watermark is
//!   withheld like a never-editor's (stored, relayed, not applied, not marked seen), so a later
//!   grant or re-issued delegation (the author is an editor again) applies it at the next read.
//!   The rules, all of them functions of the certificate set and the stored tree, so every
//!   replica that holds the same sets reaches the same verdict in whatever order they arrived:
//!   - *Whose revocation:* the revocations of delegations that conveyed `Edit` or more to the
//!     author or to a node the author is a positive member of, that no re-issued delegation
//!     cites (a citing delegation is the re-grant that supersedes it).
//!   - *Concurrent revocations combine by intersection:* the change must precede the heads of
//!     every one of them, the fail-closed choice (Keyline leaves the combination to the content
//!     layer, `implementation.md`, "retain").
//!   - *A document the watermark does not name,* and an author cut off with no revocation of
//!     its own (a cascade: its issuer was revoked), **fail closed: none of that author's changes
//!     on the document apply**, those from before the revocation included. Whoever may revoke an
//!     admin stands at or above them, and a revocation that names no heads for a document has
//!     nothing to say the changes are before it, so it is the stale-write case applied across
//!     documents; an empty watermark (heads named, none) retains nothing in the same way.
//!   - *A late revocation:* a keyhive move makes the Document's driver ask
//!     [`Backend::retracted`]; if some change the Document already applied is no longer
//!     admissible, the Document throws the live document away and hydrates again from storage,
//!     and the hydration leaves those changes out. A revocation is rare, and the cost is one
//!     closure read per live document on every keyhive move, plus, when someone *is* revoked,
//!     one scan of the tree's item rows (metadata, no blobs) and a full re-hydration.
//!
//!   Holes that remain are in known problem P2 (a watermark head that a fragment has absorbed is
//!   resolved to the fragment's boundary, so the verdict depends on how a replica fragmented the
//!   tree; a re-granted author's earlier revocation counts unless the re-issue cites it).
//! - **[`Backend::heads`]** is the tree's heads, which are the parents of a new commit.
//! - **[`Backend::commit`]** runs the [`Write`]s of one plan in one transaction: it translates
//!   them (see [`crate::translate`]) and hands the rows to the [executor](crate::executor).
//!
//! - **[`Backend::frontiers`]**, **[`Backend::epochs`]** and **[`Backend::tree_rev`]** are what the Hub
//!   compares to know that a document is stale (its tree is ahead of its published frontier, or
//!   its key epoch is ahead of the epoch the frontier was materialized at), without reading any
//!   commit.
//! - **[`Backend::trees`]** is the change feed the Hub follows, and **[`Backend::load_cursor`]** and
//!   **[`Backend::save_cursor`]** are where it keeps its place.
//!
//! [`SqliteBackend`] is the production implementation over the real stores. A storage failure that is not
//! contention is the executor's trap (the commit never answers); one in a read panics the loop,
//! as in the other drivers (a store error is a bug or a dead database, and the embedder's spawn
//! surfaces it).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::HiveNamespaces as _;
use crate::HivePartStore;
use big_automata::part_store::PartStoreRead;
use big_automata::rev::RevSource;
use big_automata_rpc_core::Rev;
use big_automata_sqlite::SqlitePartTx;
use future_form::Sendable;
use futures::future::BoxFuture;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_core::content::heads::ContentHeads;
use keyhive_crypto::identifier::Identifier;
use keyhive_sqlite::SqliteKeyhiveStore;
use keyline::certificate::Certificate;
use keyline::delegation::Delegation;
use keyline::power::Power;
use keyline::revocation::Revocation;
use keyline_sqlite::SqliteKeyline;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::fragment::checkpoint::Checkpoint;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::SqliteDb;
use subduction_crypto::signer::Signer;

use crate::cipher::Kind;
use crate::cipher::Ref;
use crate::cipher::Sealed;
use crate::cipher::SealedId;
use crate::coordinator::DocId;
use crate::document::Epoch;
use crate::executor::CommitPlan;
use crate::executor::Executed;
use crate::executor::Executor;
use crate::executor::Frontier;
use crate::executor::PartRows;
use crate::executor::Rows;
use crate::executor::Stop;
use crate::executor::Trap;
use crate::executor::Verdict;
use crate::keyhive_driver::Founder;
use crate::keyhive_driver::Written;
use crate::sedimentree::SedimentreeStore;
use crate::sedimentree::Skeleton;
use crate::sqlite::queries;
use crate::translate::Directory;
use crate::translate::Planned;
use crate::translate::Translator;
use crate::translate::Write;

/// How many documents' heads one transaction of [`Backend::align_heads`] aligns.
const ALIGN_BATCH: usize = 512;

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

/// What a document's published frontier reflects ([`Backend::frontiers`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Published {
    pub rev: Rev,
    pub epoch: Epoch,
}

/// What [`Backend::read`] found.
#[derive(Debug)]
pub struct Read {
    /// The tree's revision, read in the same snapshot as the commits.
    pub rev: Rev,
    /// The revision the document's published frontier reflects. Read before the tree, so it can
    /// only be older than the tree, never ahead of it.
    pub frontier_rev: Rev,
    /// The key epoch the published frontier reflects, read with `frontier_rev`.
    pub frontier_epoch: Epoch,
    /// The stored commits and fragments the caller had not seen, and may materialize: those
    /// whose author holds `Edit`, or held it and made them before its revocation's watermark.
    pub sealed: Vec<Sealed>,
    /// How many unseen items were left out because their author may not write them (never held
    /// `Edit`, or was revoked and the item is outside the watermark). They are not in `sealed`,
    /// so the caller has not seen them and a later read finds them again; the caller asks again
    /// when the Keyline moves.
    pub withheld: usize,
}

/// How the Keyline judges one author of a document, at the set it holds now.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Standing {
    /// Holds `Edit` or more now: everything it wrote applies.
    Editor,
    /// Never held `Edit`: nothing it wrote applies.
    Never,
    /// Held `Edit` and holds it no more, and no revocation names a watermark for the document
    /// (or none covers it): nothing it wrote applies.
    Unnamed,
    /// Held `Edit` and holds it no more: a change applies only if it is an ancestor of, or one
    /// of, every one of these watermarks' heads (one per revocation, intersected).
    Cut(Vec<Vec<CommitId>>),
}

/// Where a watermark head lands on the stored tree. A head the tree cannot place is not a
/// verdict about the author: it says the revoker recorded content this replica has not seen, and
/// the walk below then retains only the head itself, not what precedes it. That distinction is
/// invisible in the verdict, so it is recorded here for measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadResolution {
    /// A loose commit the tree holds.
    Commit,
    /// A fragment's own head.
    FragmentHead,
    /// A fragment's boundary: a node the fragment depends on but does not contain.
    Boundary,
    /// A commit a fragment absorbed; its ancestors inside that fragment are not nodes of the
    /// tree, so the walk below cannot reach them.
    Checkpoint,
    /// Nothing the tree holds: the head was recorded against content this replica lacks.
    Unknown,
}

/// The verdicts on a document's authors, with what a watermark needs to be read against.
struct Admission {
    standings: BTreeMap<[u8; 32], Standing>,
    /// For each author `Cut` by watermarks, the commits that precede each of them.
    reach: BTreeMap<[u8; 32], Vec<BTreeSet<CommitId>>>,
    /// For each author `Cut` by watermarks, how each of their watermark heads landed on the
    /// tree, in the same shape as `reach`.
    resolutions: BTreeMap<[u8; 32], Vec<Vec<HeadResolution>>>,
}

impl Admission {
    fn needs_skeleton(&self) -> bool {
        self.standings
            .values()
            .any(|standing| matches!(standing, Standing::Cut(_)))
    }

    fn any_revoked(&self) -> bool {
        self.standings.keys().any(|author| self.revoked(author))
    }

    fn revoked(&self, author: &[u8; 32]) -> bool {
        matches!(
            self.standings.get(author),
            Some(Standing::Unnamed | Standing::Cut(_))
        )
    }

    /// Resolve every watermark against the tree's causal skeleton.
    fn resolve(&mut self, skeleton: &Skeleton) {
        let commits: BTreeMap<_, _> = skeleton
            .commits
            .iter()
            .map(|item| (item.head, item))
            .collect();
        let fragments: BTreeMap<_, _> = skeleton
            .fragments
            .iter()
            .map(|item| (item.head, item))
            .collect();
        let mut absorbed: BTreeMap<Checkpoint, Vec<&crate::sedimentree::Authored>> =
            BTreeMap::new();
        for fragment in &skeleton.fragments {
            for checkpoint in &fragment.checkpoints {
                absorbed.entry(*checkpoint).or_default().push(fragment);
            }
        }
        let boundaries: BTreeSet<CommitId> = skeleton
            .fragments
            .iter()
            .flat_map(|fragment| fragment.parents.iter().copied())
            .collect();
        let classify = |id: CommitId| {
            if commits.contains_key(&id) {
                HeadResolution::Commit
            } else if fragments.contains_key(&id) {
                HeadResolution::FragmentHead
            } else if boundaries.contains(&id) {
                HeadResolution::Boundary
            } else if absorbed.contains_key(&Checkpoint::new(id)) {
                HeadResolution::Checkpoint
            } else {
                HeadResolution::Unknown
            }
        };
        for (author, standing) in &self.standings {
            let Standing::Cut(cuts) = standing else {
                continue;
            };
            let reach = cuts
                .iter()
                .map(|heads| {
                    // Walk back from the heads. A commit inside a fragment is not a node of
                    // the tree: the fragment's boundary stands for what it depends on (over
                    // the true ancestors, by whatever the fragment's other commits depend on;
                    // known problem P2), and the fragment's own head is not reached by it.
                    let mut reached = BTreeSet::new();
                    let mut queue = heads.clone();
                    while let Some(id) = queue.pop() {
                        if !reached.insert(id) {
                            continue;
                        }
                        if let Some(commit) = commits.get(&id) {
                            queue.extend(commit.parents.iter().copied());
                        }
                        if let Some(fragment) = fragments.get(&id) {
                            queue.extend(fragment.parents.iter().copied());
                        }
                        for fragment in absorbed.get(&Checkpoint::new(id)).into_iter().flatten() {
                            queue.extend(fragment.parents.iter().copied());
                        }
                    }
                    reached
                })
                .collect();
            let resolutions = cuts
                .iter()
                .map(|heads| heads.iter().copied().map(classify).collect())
                .collect();
            self.reach.insert(*author, reach);
            self.resolutions.insert(*author, resolutions);
        }
    }

    /// Whether the item `head` signed by `author` may be applied.
    fn admits(&self, author: &[u8; 32], head: CommitId) -> bool {
        match self.standings.get(author) {
            Some(Standing::Editor) => true,
            None | Some(Standing::Never | Standing::Unnamed) => false,
            Some(Standing::Cut(_)) => self
                .reach
                .get(author)
                .expect("a cut author was resolved against the tree")
                .iter()
                .all(|precedes| precedes.contains(&head)),
        }
    }
}

/// The hive's storage, as the drivers use it. No `Send` bound on the futures, as for the other
/// drivers' backends.
pub trait Backend {
    /// The change feed over every tree of the hive: one entry per tree at the revision of its
    /// latest change, a tombstone for a deleted one.
    type Trees: RevSource<Key = SedimentreeId, Value = (), Selector = ()>;

    /// The change feed. A clone of the store's own, so every stream shares its commit watch.
    fn trees(&self) -> Self::Trees;

    /// The revision and key epoch each document's published frontier reflects, in the order
    /// asked (both 0 for a document that never published one). One batched read.
    fn frontiers(&self, docs: &[DocId]) -> impl Future<Output = Vec<Published>>;

    /// The key epoch of each document now, in the order asked (0 for a document keyhive holds no
    /// CGKA operation of). Read **after** [`frontiers`](Self::frontiers) when the two are
    /// compared: the epoch only grows, so a frontier read first is never ahead of it.
    fn epochs(&self, docs: &[DocId]) -> impl Future<Output = Vec<Epoch>>;

    /// The revision of `doc`'s tree now (0 if it was never written).
    fn tree_rev(&self, doc: DocId) -> impl Future<Output = Rev>;

    /// The heads of `doc`'s tree with their ciphertexts (see
    /// [`SedimentreeStore::heads_with_blobs`]): what [`Cipher::checkpoint`] is asked about.
    fn tree_heads(&self, doc: DocId) -> impl Future<Output = Vec<(CommitId, Vec<u8>)>>;

    /// Judge again which stored fragments of `docs` may cover, after the local Keyline's standing
    /// over them moved: a fragment stored before its author's grant arrived is promoted now, and
    /// what it covers is pruned (the sedimentree store's law 1). Moves a tree's revision only if
    /// a fragment was promoted, so call it before reading the revisions that follow the move.
    fn rejudge_covering(&self, docs: &[DocId]) -> impl Future<Output = ()>;

    /// Make the heads published for `docs` what the heads scope admits now ([`crate::scope`]):
    /// retract the frontier of a document that left it, and move the frontier of one that kept
    /// only some of its parts to those. It publishes nothing; catching a document that entered
    /// the scope up is the Hub's.
    fn align_heads(&self, docs: &[DocId]) -> impl Future<Output = ()>;

    /// The Hub's saved feed cursor (0 on a hive that never saved one).
    fn load_cursor(&self) -> impl Future<Output = Rev>;

    /// Save the Hub's feed cursor. It never moves down.
    fn save_cursor(&self, rev: Rev) -> impl Future<Output = ()>;

    /// The commits and fragments of `doc`'s tree that are not in `seen`, less those whose author
    /// may not write them ([`Read::withheld`]).
    fn read(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = Read>;

    /// Whether an item in `seen` (one the caller has applied) is no longer admissible: its
    /// author was revoked and the item is outside the revocation's watermark. The caller asks
    /// after the local Keyline moved, and rebuilds from storage if so. Costs one closure read of
    /// the document's Keyline, and only if someone is revoked, one scan of the tree's rows.
    fn retracted(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = bool>;

    /// Run the writes of one plan in one transaction, and the caller's own `rows` in it after
    /// them ([`Rows`]).
    fn commit(
        &self,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> impl Future<Output = Result<Verdict, CommitFailed>>;
}

/// The stores of a hive's database behind [`Backend`].
pub struct SqliteBackend<D: SqliteDb, M, W, S, N> {
    db: D,
    executor: Executor<D, M, Ref, W>,
    trees: SedimentreeStore<D, M>,
    parts: HivePartStore<D>,
    translator: Translator<S, N>,
    trap: Trap,
    /// The Keyline of the same database, asked who may write a document and what its
    /// revocations retained. Nothing of it is cached: every verdict is a function of the
    /// certificates as they are now, and the backend is used through `&self` by concurrent
    /// readers, each of which reads its own snapshots.
    keyline: SqliteKeyline<ContentHeads<Ref>, D>,
    /// A planted bug (see the laws in `e2e/authors.rs`): every author is an editor.
    #[cfg(test)]
    pub(crate) everyone_edits: std::sync::atomic::AtomicBool,
    /// A planted bug: a revoked author is an editor (the watermark is not enforced).
    #[cfg(test)]
    pub(crate) ignore_watermark: std::sync::atomic::AtomicBool,
}

impl<D: SqliteDb, M, W, S, N> SqliteBackend<D, M, W, S, N> {
    /// `trees` and `parts` are the stores `executor` writes through (clones of its own).
    pub fn new(
        db: D,
        executor: Executor<D, M, Ref, W>,
        trees: SedimentreeStore<D, M>,
        parts: HivePartStore<D>,
        translator: Translator<S, N>,
        trap: Trap,
    ) -> Self {
        Self {
            keyline: SqliteKeyline::new(db.clone()),
            #[cfg(test)]
            everyone_edits: std::sync::atomic::AtomicBool::new(false),
            #[cfg(test)]
            ignore_watermark: std::sync::atomic::AtomicBool::new(false),
            db,
            executor,
            trees,
            parts,
            translator,
            trap,
        }
    }

    /// Judge `authors` over the keyhive document `document` against the Keyline's certificates
    /// as this replica holds them (see the module docs for the rules). Per author: one
    /// effective-power lookup, and only for one that is not an editor now, one
    /// positive-power lookup. The closure of the document (every delegation and revocation about
    /// it) is read only if someone is revoked, or with `audit`, which also judges every
    /// audience the closure names so that the caller can find what it already applied.
    ///
    /// A key that is no identifier holds no standing over anything.
    async fn admission(
        &self,
        document: Identifier,
        mut authors: BTreeSet<[u8; 32]>,
        audit: bool,
    ) -> Admission {
        #[cfg(test)]
        if self
            .everyone_edits
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Admission {
                standings: authors
                    .into_iter()
                    .map(|author| (author, Standing::Editor))
                    .collect(),
                reach: BTreeMap::new(),
                resolutions: BTreeMap::new(),
            };
        }
        let mut closure = None;
        if audit {
            let read = self.closure(document).await;
            authors.extend(
                read.0
                    .values()
                    .map(|delegation| delegation.audience.to_bytes()),
            );
            closure = Some(read);
        }
        let identifiers: Vec<_> = authors
            .iter()
            .filter_map(|author| Identifier::from_bytes(*author).ok().map(|id| (*author, id)))
            .collect();
        let asks: Vec<_> = identifiers.iter().map(|(_, id)| (*id, document)).collect();
        let effective = self
            .keyline
            .effective_powers(&asks)
            .await
            .expect("the keyline failed a read");
        let mut standings: BTreeMap<[u8; 32], Standing> = authors
            .into_iter()
            .map(|author| (author, Standing::Never))
            .collect();
        let mut revoked = Vec::new();
        {
            let tx = self.db.begin_read().await.expect("a read begins");
            for ((author, id), power) in identifiers.iter().zip(effective) {
                if power.is_some_and(Power::is_editor) {
                    standings.insert(*author, Standing::Editor);
                    continue;
                }
                // Positive power is monotone: held once, held in every later set.
                let ever = self
                    .keyline
                    .positive_power_in(&tx, document, *id)
                    .await
                    .expect("the keyline failed a read");
                if ever.is_some_and(Power::is_editor) {
                    revoked.push((*author, *id));
                }
            }
            D::end_read(tx).await.expect("a read ends");
        }
        if !revoked.is_empty() {
            let (delegations, revocations) = match closure {
                Some(closure) => closure,
                None => self.closure(document).await,
            };
            standings.extend(
                self.revoked_standings(document, revoked, &delegations, &revocations)
                    .await,
            );
        }
        #[cfg(test)]
        if self
            .ignore_watermark
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            for standing in standings.values_mut() {
                if matches!(standing, Standing::Unnamed | Standing::Cut(_)) {
                    *standing = Standing::Editor;
                }
            }
        }
        Admission {
            standings,
            reach: BTreeMap::new(),
            resolutions: BTreeMap::new(),
        }
    }

    /// The standing of each author in `revoked`: which revocations reach them, and the watermark
    /// each cut reads. A revocation whose `retain` names the document keeps what is at or before
    /// those heads; one that names nothing (or a cascade with no revocation of its own) cuts
    /// everything the author wrote.
    ///
    /// Kept apart from [`Self::admission`] because it is a different question over the same
    /// closure: `admission` decides *who* is cut (positive power ever held, effective power now
    /// lost), this decides *how much*.
    async fn revoked_standings(
        &self,
        document: Identifier,
        revoked: Vec<([u8; 32], Identifier)>,
        delegations: &BTreeMap<keyhive_crypto::digest::Digest<Delegation>, Delegation>,
        revocations: &[(
            keyhive_crypto::digest::Digest<keyline::revocation::RevocationId>,
            Revocation<ContentHeads<Ref>>,
        )],
    ) -> BTreeMap<[u8; 32], Standing> {
        // Keyline README, "The `citation` Field", rule 3: "When several revocations name the
        // same delegation, any of them serves." A delegation citing a revocation R heals the
        // delegation D that R revokes, so every revocation of D is answered, not just R:
        // `Keyhive::add_member` signs one delegation (`implementation.md:580`) and
        // `revoke_member` revokes every `delegations_to` the member, live or not (`:581`,
        // `:253`/`:570`), so the second revocation of the first delegation is never the one
        // a heal cites. The (revoked delegation, audience) pair keeps the earlier
        // restriction: a delegation to another audience citing a revocation of D heals
        // nobody here (the `citation` carries no semantics, so anyone may cite anything)
        // and must not exempt D's revocations for D's audience.
        //
        // Still fail-closed, by design: a re-grant that is not a heal (another granter or
        // another power makes a different delegation, so no delegation cites the revoked
        // one), and an Admin revocation through two delegations where only one is healed (the
        // other's revocations stay uncited). The author's later writes are then judged by
        // the older watermark and withheld, not lost: a later heal of each cut delegation
        // answers its revocations and re-admits them.
        let by_id: BTreeMap<_, _> = revocations
            .iter()
            .map(|(id, revocation)| (*id, revocation))
            .collect();
        let healed: BTreeSet<_> = delegations
            .values()
            .filter_map(|delegation| {
                let revocation = by_id.get(&delegation.citation?)?;
                Some((revocation.revoke, delegation.audience))
            })
            .collect();
        let tx = self.db.begin_read().await.expect("a read begins");
        let mut standings = BTreeMap::new();
        for (author, id) in revoked {
            let mut cuts = Vec::new();
            // A revocation of an `Edit` delegation reaches the author when the delegation
            // was to it, or to a node it is a member of.
            let mut covered = false;
            let mut unnamed = false;
            for (_, revocation) in revocations {
                let Some(delegation) = delegations.get(&revocation.revoke) else {
                    continue;
                };
                if healed.contains(&(revocation.revoke, delegation.audience)) {
                    continue;
                }
                if !delegation.power.is_editor() {
                    continue;
                }
                let reaches = delegation.audience == id
                    || self
                        .keyline
                        .positive_power_in(&tx, delegation.audience, id)
                        .await
                        .expect("the keyline failed a read")
                        .is_some();
                if !reaches {
                    continue;
                }
                covered = true;
                tracing::debug!(target: "canary_history", ?document, author = ?id,
                    subject = ?delegation.subject, delegation = ?revocation.revoke,
                    heads = ?revocation.retain.get(&document), "signed cut");
                match revocation.retain.get(&document) {
                    Some(heads) => cuts.push(
                        heads
                            .as_slice()
                            .iter()
                            .copied()
                            .map(CommitId::new)
                            .collect::<Vec<_>>(),
                    ),
                    None => unnamed = true,
                }
            }
            standings.insert(
                author,
                // A cascade (no revocation of its own) fails closed like an unnamed one.
                if !covered || unnamed {
                    Standing::Unnamed
                } else {
                    Standing::Cut(cuts)
                },
            );
        }
        D::end_read(tx).await.expect("a read ends");
        standings
    }

    /// Every delegation (by digest) and revocation (by id) about `document` and the nodes with
    /// standing over it, as this replica holds them.
    async fn closure(
        &self,
        document: Identifier,
    ) -> (
        BTreeMap<keyhive_crypto::digest::Digest<Delegation>, Delegation>,
        Vec<(
            keyhive_crypto::digest::Digest<keyline::revocation::RevocationId>,
            Revocation<ContentHeads<Ref>>,
        )>,
    ) {
        let mut delegations = BTreeMap::new();
        let mut revocations = Vec::new();
        let tx = self.db.begin_read().await.expect("a read begins");
        let closure = SqliteKeyline::<ContentHeads<Ref>, D>::closure_in(&tx, document)
            .await
            .expect("the keyline failed a read");
        D::end_read(tx).await.expect("a read ends");
        for certificate in closure {
            match certificate {
                Certificate::Delegation(signed) => {
                    delegations.insert(
                        signed.digest(),
                        signed
                            .encoded()
                            .decode()
                            .expect("a stored delegation decodes"),
                    );
                }
                Certificate::Revocation(signed) => revocations.push((
                    signed.digest().coerce(),
                    signed
                        .encoded()
                        .decode()
                        .expect("a stored revocation decodes"),
                )),
            }
        }
        (delegations, revocations)
    }
}

impl<D, M, W, S, N> SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric,
    S: Signer<Sendable>,
    N: Directory,
{
    /// The heads of `doc`'s tree, or `None` for a tree never written: what two nodes that hold the
    /// same history agree on whatever its loose/fragment layout.
    #[cfg(test)]
    pub(crate) async fn tree_head_set(
        &self,
        doc: DocId,
    ) -> Option<std::collections::BTreeSet<sedimentree_core::loose_commit::id::CommitId>> {
        self.trees
            .heads(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
            .map(|heads| heads.into_iter().collect())
    }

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

impl<D, M, W, S, N> Backend for SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
    W: Encode + Decode,
    S: Signer<Sendable>,
    N: Directory,
{
    type Trees = SedimentreeStore<D, M>;

    fn trees(&self) -> Self::Trees {
        self.trees.clone()
    }

    async fn epochs(&self, docs: &[DocId]) -> Vec<Epoch> {
        let keyhive: Vec<_> = docs
            .iter()
            .map(|doc| self.translator.names(*doc).keyhive)
            .collect();
        // (no individual's store: the epoch table is the replica's, and the Hub reads it for a
        // document of an individual that has not opened yet)
        SqliteKeyhiveStore::<Ref, D>::doc_epochs(&self.db, &keyhive)
            .await
            .expect("the keyhive store failed a read")
    }

    async fn frontiers(&self, docs: &[DocId]) -> Vec<Published> {
        let frontiers: Vec<_> = docs
            .iter()
            .map(|doc| self.translator.names(*doc).frontier)
            .collect();
        self.parts
            .heads()
            .obj_states(&frontiers)
            .await
            .expect("the part store failed a read")
            .into_iter()
            .map(|state| {
                state.and_then(|state| state.content).map_or_else(
                    Published::default,
                    |(payload, _)| {
                        let frontier = Frontier::from_payload(&payload);
                        Published {
                            rev: frontier.rev,
                            epoch: frontier.epoch,
                        }
                    },
                )
            })
            .collect()
    }

    async fn tree_rev(&self, doc: DocId) -> Rev {
        self.trees
            .rev(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
    }

    async fn align_heads(&self, docs: &[DocId]) {
        // the views of a document share its objects: once each
        let objects: BTreeSet<_> = docs
            .iter()
            .map(|doc| {
                let names = self.translator.names(*doc);
                (names.object, names.frontier)
            })
            .collect();
        let objects: Vec<_> = objects.into_iter().collect();
        for batch in objects.chunks(ALIGN_BATCH) {
            self.executor.align_or_trap(batch, &self.trap).await;
        }
    }

    async fn tree_heads(&self, doc: DocId) -> Vec<(CommitId, Vec<u8>)> {
        self.trees
            .heads_with_blobs(self.translator.names(doc).tree)
            .await
            .expect("the sedimentree store failed a read")
    }

    async fn rejudge_covering(&self, docs: &[DocId]) {
        for doc in docs {
            self.trees
                .rejudge(self.translator.names(*doc).tree)
                .await
                .expect("the sedimentree store failed a rejudge");
        }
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

    async fn retracted(&self, doc: DocId, seen: Arc<Seen>) -> bool {
        let names = self.translator.names(doc);
        let mut admission = self
            .admission(names.keyhive.into(), BTreeSet::new(), true)
            .await;
        if !admission.any_revoked() {
            return false;
        }
        let skeleton = self
            .trees
            .authored(names.tree)
            .await
            .expect("the sedimentree store failed a read");
        admission.resolve(&skeleton);
        // an item the caller has seen, by a revoked author, now outside the watermark
        skeleton
            .commits
            .iter()
            .filter(|item| seen.commits.contains(&item.head))
            .chain(
                skeleton
                    .fragments
                    .iter()
                    .filter(|item| seen.fragments.contains(&item.head)),
            )
            .any(|item| {
                admission.revoked(&item.author) && !admission.admits(&item.author, item.head)
            })
    }

    async fn read(&self, doc: DocId, seen: Arc<Seen>) -> Read {
        let names = self.translator.names(doc);
        let Published {
            rev: frontier_rev,
            epoch: frontier_epoch,
        } = self.frontiers(&[doc]).await.remove(0);
        let unseen = self
            .trees
            .unseen(names.tree, &seen.commits, &seen.fragments)
            .await
            .expect("the sedimentree store failed a read");
        let commits = unseen.commits.into_iter().map(|commit| {
            let author = *commit.verified_author().verifying_key().as_bytes();
            let sealed = Sealed {
                kind: Kind::Commit,
                head: commit.payload().head(),
                parents: commit.payload().parents().clone(),
                blob: commit.blob().as_slice().to_vec(),
            };
            (author, sealed)
        });
        let fragments = unseen.fragments.into_iter().map(|fragment| {
            let author = *fragment.verified_author().verifying_key().as_bytes();
            let sealed = Sealed {
                kind: Kind::Fragment,
                head: fragment.payload().head(),
                parents: fragment.payload().boundary().clone(),
                blob: fragment.blob().as_slice().to_vec(),
            };
            (author, sealed)
        });
        let items: Vec<_> = commits.chain(fragments).collect();
        let mut admission = self
            .admission(
                names.keyhive.into(),
                items.iter().map(|(author, _)| *author).collect(),
                false,
            )
            .await;
        // A watermark is read against the tree's causal graph: one scan, only when an author is
        // cut by one. (The tree may have grown since `unseen` read it; a later tree only adds
        // commits to what a watermark reaches, so a verdict never turns against an item.)
        if admission.needs_skeleton() {
            let skeleton = self
                .trees
                .authored(names.tree)
                .await
                .expect("the sedimentree store failed a read");
            admission.resolve(&skeleton);
        }
        let total = items.len();
        // INSTR: a direct rejection. A served change can also be absent from Automerge
        // because a dependency was not served; correlate these heads with the draft graph.
        if tracing::enabled!(target: "canary_history", tracing::Level::DEBUG)
            && items
                .iter()
                .any(|(author, sealed)| !admission.admits(author, sealed.head))
        {
            let verdicts: Vec<String> = items
                .iter()
                .map(|(author, sealed)| {
                    let key: String = author
                        .iter()
                        .take(8)
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    format!(
                        "{key} {} {:?} {:?} {}",
                        sealed.head,
                        sealed.kind,
                        admission.standings.get(author),
                        if admission.admits(author, sealed.head) {
                            "served"
                        } else {
                            "WITHHELD"
                        }
                    )
                })
                .collect();
            // Which of those verdicts rest on a watermark the tree cannot place. A head that
            // resolves as `Checkpoint` reaches only the covering fragment's boundary, and an
            // `Unknown` one reaches nothing before itself, so both withhold content the signer
            // recorded; a `Cut` verdict with every head on a commit or fragment head is a plain
            // application of the policy. Without this the two look identical in `verdicts`.
            let resolved: Vec<String> = admission
                .resolutions
                .iter()
                .map(|(author, resolutions)| {
                    let key: String = author
                        .iter()
                        .take(8)
                        .map(|byte| format!("{byte:02x}"))
                        .collect();
                    format!("{key} {resolutions:?}")
                })
                .collect();
            tracing::debug!(target: "canary_history", ?doc, document = ?names.keyhive, rev = ?unseen.rev,
                "INSTR stored items a reader is not served: {verdicts:?}"
            );
            tracing::debug!(target: "canary_history", ?doc, document = ?names.keyhive, rev = ?unseen.rev,
                "INSTR how each cut author's watermark heads landed on the tree: {resolved:?}"
            );
        }
        let sealed: Vec<_> = items
            .into_iter()
            .filter(|(author, sealed)| admission.admits(author, sealed.head))
            .map(|(_, sealed)| sealed)
            .collect();
        Read {
            rev: unseen.rev,
            frontier_rev,
            frontier_epoch,
            withheld: total - sealed.len(),
            sealed,
        }
    }

    async fn commit(
        &self,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> Result<Verdict, CommitFailed> {
        // a plan may carry writes by several individuals: each one's sealed keyhive rows are
        // written under its own keys (the translator keeps them apart)
        let Planned {
            docs,
            keyhive,
            content_heads,
        } = self.translator.plan(writes).await;
        let plan = CommitPlan {
            docs,
            certificates: Vec::new(),
            keyhive,
            content_heads,
            parts: PartRows::default(),
            rows,
        };
        Ok(self.executor.run_or_trap(plan, &self.trap).await)
    }
}

/// The founding's own transaction writes a document's first history through the same translator
/// and executor as every other write, so the rows of a founded document are the rows a write of
/// the same changes makes, whichever way it came to be.
impl<D, M, W, S, N> Founder<D> for SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
    W: Encode + Decode + Send + Sync + 'static,
    S: Signer<Sendable> + Send + Sync + 'static,
    N: Directory + Send + Sync + 'static,
{
    fn write<'a>(
        &'a self,
        tx: &'a mut SqlitePartTx<D>,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> BoxFuture<'a, Result<Written, Stop>> {
        Box::pin(async move {
            let Planned {
                docs,
                keyhive,
                content_heads,
            } = self.translator.plan(writes).await;
            let plan = CommitPlan {
                docs,
                certificates: Vec::new(),
                keyhive,
                content_heads,
                parts: PartRows::default(),
                rows,
            };
            let written = self.executor.write_into(tx, plan).await?;
            Ok(Box::new(written) as Written)
        })
    }

    fn committed(&self, written: Written, parts_rev: Option<Rev>) -> Executed {
        let written = written
            .downcast()
            .expect("what this founder wrote is what it is told committed");
        self.executor.committed(*written, parts_rev)
    }
}

#[cfg(test)]
mod tests;
