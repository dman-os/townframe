//! Mutations: what one transaction does to one tree.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sedimentree_core::blob::has_meta::HasBlobMeta;
use sedimentree_core::codec::decode::DecodeFields;
use sedimentree_core::codec::encode::Encode;
use sedimentree_core::codec::encode::EncodeFields;
use sedimentree_core::codec::schema::Schema;
use sedimentree_core::crypto::digest::Digest;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::fragment::Fragment;
use sedimentree_core::id::SedimentreeId;
use sedimentree_core::loose_commit::LooseCommit;
use sedimentree_core::loose_commit::id::CommitId;
use sedimentree_core::sedimentree::Sedimentree;
use sedimentree_core::sedimentree::minimized::MinimizedSedimentree;
use sqlite_rs::Executor;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb;
use subduction_crypto::signed::Signed;
use subduction_crypto::verified_meta::VerifiedMeta;

use big_automata::part_store::PartStoreWrite as _;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::Rev;
use big_automata_rpc_core::part::ObjPayload;

use super::Error;
use super::SedimentreeStore;
use crate::sqlite::queries;

/// Bugs the tests plant on purpose, to see the differential catch each (see
/// `suite/differential.rs`). Nothing plants one outside a test.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Plant {
    /// A save leaves the rows it covers in place.
    KeepCovered,
    /// A save stores an item it just found covered.
    StoreCovered,
    /// A delete that removes rows does not move the `rev`.
    SilentDelete,
    /// Every fragment covers, whoever authored it.
    EveryoneCovers,
    /// A hit is served from the cache without checking its `rev` against the database.
    StaleCache,
    /// A rejudge finds nothing to promote: a verdict is made once, at store time.
    NeverRejudge,
}

#[cfg(test)]
thread_local! {
    /// The futures run on the test's own thread (`block_on`), so a plant is per test.
    pub(super) static PLANT: std::cell::Cell<Option<Plant>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
pub(super) fn planted(plant: Plant) -> bool {
    PLANT.with(|slot| slot.get() == Some(plant))
}

#[cfg(not(test))]
pub(super) const fn planted(_: Plant) -> bool {
    false
}

/// Headroom under SQLite's default `SQLITE_MAX_VARIABLE_NUMBER` of 32766.
const MAX_PARAMS: usize = 30_000;

/// A row of the item tables as the planner tells them apart: head, digest, and whether the
/// item covers (a commit always does).
type Key = (CommitId, [u8; 32], bool);

/// An item to store, and what its writer knows about its ciphertext.
#[derive(Clone)]
pub struct Save<T: Schema + EncodeFields + DecodeFields> {
    pub verified: VerifiedMeta<T>,
    /// The hash of the PCS update the blob was encrypted under, or `None` for a plaintext item.
    /// Stored in its own column (see [`SedimentreeStore::commit_blobs_under`]); nothing decodes
    /// the blob to learn it.
    pub pcs_update_hash: Option<[u8; 32]>,
}

impl<T: Schema + EncodeFields + DecodeFields> From<VerifiedMeta<T>> for Save<T> {
    fn from(verified: VerifiedMeta<T>) -> Self {
        Self {
            verified,
            pcs_update_hash: None,
        }
    }
}

/// What a transaction does to one tree. Every variant registers or retires the tree and moves
/// its `rev` only if it changed something.
pub enum Mutation {
    /// Make the tree exist, empty if it was not.
    Register,
    /// Delete the tree: every row, and the registration. The tree id keeps a tombstone row.
    Retire,
    /// Store items, then minimize: what the tree already holds and what the new items cover is
    /// deleted, and an item that is covered on arrival is not stored. Registers the tree.
    Save {
        commits: Vec<Save<LooseCommit>>,
        fragments: Vec<Save<Fragment>>,
    },
    DeleteCommit(CommitId),
    DeleteCommits,
    DeleteFragment(CommitId),
    DeleteFragments,
    /// Judge the tree's non-covering fragments again against the Keyline as the transaction sees
    /// it, promote the ones whose author now holds `Edit`, and minimize: what a newly covering
    /// fragment covers is deleted. Moves the `rev` only if a fragment was promoted. The Keyline
    /// grant that makes it happen may arrive after the fragment; this is how storage catches up.
    Rejudge,
}

/// What the rows of a tree should be: the surviving keys of each table, and the tree they make.
struct Minimal {
    commits: BTreeSet<Key>,
    fragments: BTreeSet<Key>,
    served: MinimizedSedimentree,
}

/// One atomic revision of the hive under construction: every tree its mutations change gets the
/// same `rev` (the next one, taken at the first change), and the mutations join the caller's
/// transaction. Several batches may share a transaction; each is its own revision.
///
/// Hand it to [`SedimentreeStore::committed`] after the transaction commits. Drop it after a
/// rollback: nothing outside the transaction ever saw the change.
#[must_use = "pass it to `SedimentreeStore::committed` once the transaction commits, or drop it after a rollback"]
#[derive(Default)]
pub struct Batch {
    rev: Option<i64>,
    staged: Vec<Staged>,
}

impl Batch {
    /// The revision, once a mutation of the batch changed something.
    pub fn rev(&self) -> Option<Rev> {
        self.rev.map(rev_from_sql)
    }
}

/// What one mutation of a batch did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    /// Whether the tree changed (and so took the batch's `rev`).
    pub changed: bool,
    /// How many rows a save inserted: the new items that were not covered on arrival.
    pub saved: usize,
}

pub(super) fn rev_from_sql(rev: i64) -> Rev {
    Rev::try_from(rev).expect("a stored rev is positive")
}

/// The local part of the trees this hive holds, equivalent to old `big_repo`'s `/seds`: one marker
/// object ([`arrival_obj`]) per tree, written in the transaction that first writes the tree. A
/// worker tails it to learn of arrivals and removals. It lives in the local-only
/// [`HIVE_ARRIVALS`](crate::HIVE_ARRIVALS) namespace, so no peer is served it.
pub fn arrivals_part() -> PartKey {
    PartKey::new(b"trees")
}

/// The part every live tree's own object is a member of, so that an object route has rows to
/// carry for a document that is in no declared part: the part store stamps a change of an
/// object's payload on the object's member rows, and a part-less object has none. The lane is
/// in the served docs namespace, but no peer is granted the lane as a part. What a peer may
/// read of an object through it is the object's own verdict (`GroupPartPolicy::object_verdict`:
/// the peer's standing over the document), under which the object's rows in every part ride its
/// object route.
pub fn object_lane_part() -> PartKey {
    PartKey::new(b"local-scope/objects")
}

/// The marker of `tree` in [`arrivals_part`].
pub fn arrival_obj(tree: &SedimentreeId) -> ObjKey {
    ObjKey::new(tree.as_bytes())
}

/// One changed tree of a batch, for the cache once the transaction commits.
pub(super) struct Staged {
    tree_id: SedimentreeId,
    /// The tree after a save, which the cache can carry forward.
    tree: Option<MinimizedSedimentree>,
    saved: usize,
    /// A change in presence, not in content: only these mutations publish arrival rows.
    presence: Option<Presence>,
    /// The `rev` the tree took, if it changed.
    rev: Option<i64>,
}

enum Presence {
    Arrived,
    Retired,
}

impl Staged {
    fn unchanged(tree_id: SedimentreeId) -> Self {
        Self {
            tree_id,
            tree: None,
            saved: 0,
            presence: None,
            rev: None,
        }
    }

    fn changed(tree_id: SedimentreeId, rev: i64, presence: Option<Presence>) -> Self {
        Self {
            tree_id,
            tree: None,
            saved: 0,
            presence,
            rev: Some(rev),
        }
    }
}

/// The two item tables, which differ in a name and a column.
trait Kind: Schema + EncodeFields + DecodeFields + HasBlobMeta + Encode + Clone {
    /// The statement up to and including `VALUES `.
    fn insert() -> Sql;
    /// The statement up to the tree id it is bound to.
    fn delete() -> Sql;
    /// The column of the head in the table's primary key.
    const HEAD_COLUMN: &'static str;
    /// Variables one row of the table binds.
    const ROW_WIDTH: usize;
    fn head(&self) -> CommitId;
    /// Bind `fresh`'s row, in the column order of [`insert`](Self::insert).
    fn bind_row(fresh: Fresh<Self>, tree_id: &[u8], sql: &mut Sql);
}

impl Kind for LooseCommit {
    fn insert() -> Sql {
        Sql::new(
            "INSERT INTO sedimentree_commits\n     ( tree_id\n     , commit_id\n     , digest\n     , pcs_update_hash\n     , signed\n     , blob\n     )\nVALUES ",
        )
    }
    fn delete() -> Sql {
        Sql::new("DELETE FROM sedimentree_commits\n WHERE tree_id = ")
    }
    const HEAD_COLUMN: &'static str = "commit_id";
    const ROW_WIDTH: usize = 6;
    fn head(&self) -> CommitId {
        LooseCommit::head(self)
    }
    fn bind_row(fresh: Fresh<Self>, tree_id: &[u8], sql: &mut Sql) {
        sqlite_rs::BindTuple::bind_tuple(
            (
                tree_id.to_vec(),
                fresh.held.head.as_bytes().to_vec(),
                fresh.held.digest.to_vec(),
                fresh.pcs_update_hash.map(|hash| hash.to_vec()),
                fresh.signed,
                fresh.blob,
            ),
            sql,
        );
    }
}

impl Kind for Fragment {
    fn insert() -> Sql {
        Sql::new(
            "INSERT INTO sedimentree_fragments\n     ( tree_id\n     , fragment_head\n     , digest\n     , pcs_update_hash\n     , signed\n     , blob\n     , covers\n     )\nVALUES ",
        )
    }
    fn delete() -> Sql {
        Sql::new("DELETE FROM sedimentree_fragments\n WHERE tree_id = ")
    }
    const HEAD_COLUMN: &'static str = "fragment_head";
    const ROW_WIDTH: usize = 7;
    fn head(&self) -> CommitId {
        Fragment::head(self)
    }
    fn bind_row(fresh: Fresh<Self>, tree_id: &[u8], sql: &mut Sql) {
        sqlite_rs::BindTuple::bind_tuple(
            (
                tree_id.to_vec(),
                fresh.held.head.as_bytes().to_vec(),
                fresh.held.digest.to_vec(),
                fresh.pcs_update_hash.map(|hash| hash.to_vec()),
                fresh.signed,
                fresh.blob,
                i64::from(fresh.held.covers),
            ),
            sql,
        );
    }
}

/// An item of the tree, by the key its row has.
struct Held<T> {
    head: CommitId,
    digest: [u8; 32],
    /// Whether the item may cover: always for a commit, and for a fragment the verdict made when
    /// it was stored (see the module docs, law 1).
    covers: bool,
    payload: T,
}

impl<T: Kind> Held<T> {
    fn of(payload: T, covers: bool) -> Self {
        Self {
            head: payload.head(),
            digest: Digest::hash(&payload).into_bytes(),
            covers,
            payload,
        }
    }

    fn key(&self) -> Key {
        (self.head, self.digest, self.covers)
    }
}

/// A new item with its row.
struct Fresh<T> {
    held: Held<T>,
    signed: Vec<u8>,
    blob: Vec<u8>,
    pcs_update_hash: Option<[u8; 32]>,
}

impl<T: Kind> Fresh<T> {
    fn of(save: Save<T>, covers: bool) -> Self {
        let (signed, payload, blob) = save.verified.into_full_parts();
        Self {
            held: Held::of(payload, covers),
            signed: signed.as_bytes().to_vec(),
            blob: blob.into_contents(),
            pcs_update_hash: save.pcs_update_hash,
        }
    }
}

/// The rows of a tree, decoded.
#[derive(Default)]
pub(super) struct Stored {
    commits: Vec<Held<LooseCommit>>,
    fragments: Vec<Held<Fragment>>,
}

impl Stored {
    /// Whether a **covering** fragment of these rows spans `head`: it is the fragment's head or
    /// one of its checkpoints, the commits the fragment absorbed. A boundary is the fragment's
    /// dependency, not part of it, and a fragment that does not cover (see law 1) absorbed
    /// nothing.
    pub(super) fn absorbs(&self, head: CommitId) -> bool {
        self.fragments.iter().any(|held| {
            held.covers
                && (held.payload.head() == head
                    || held.payload.checkpoints().contains(
                        &sedimentree_core::fragment::checkpoint::Checkpoint::new(head),
                    ))
        })
    }

    pub(super) async fn read(
        tx: &impl sqlite_rs::QueryExecutor,
        tree_id: &[u8],
    ) -> Result<Self, Error> {
        let mut stored = Self::default();
        for row in queries::tree_items(tx, 0, tree_id.to_vec()).await? {
            let digest = digest_of(row.digest);
            if row.kind == 0 {
                stored.commits.push(Held {
                    head: commit_id_of(&row.head),
                    digest,
                    covers: true,
                    payload: Signed::<LooseCommit>::try_decode(&row.signed)?
                        .try_decode_trusted_payload()?,
                });
            } else {
                stored.fragments.push(Held {
                    head: commit_id_of(&row.head),
                    digest,
                    covers: row.covers != 0,
                    payload: Signed::<Fragment>::try_decode(&row.signed)?
                        .try_decode_trusted_payload()?,
                });
            }
        }
        Ok(stored)
    }

    /// The tree these rows are. Stored trees are minimal, so it needs no minimizing.
    pub(super) fn into_tree(self) -> MinimizedSedimentree {
        MinimizedSedimentree::already_minimal(Sedimentree::new(
            self.fragments
                .into_iter()
                .filter(|held| held.covers)
                .map(|held| held.payload)
                .collect(),
            self.commits.into_iter().map(|held| held.payload).collect(),
        ))
    }
}

pub(super) fn commit_id_of(bytes: &[u8]) -> CommitId {
    CommitId::new(bytes.try_into().expect("a stored head is 32 bytes (CHECK)"))
}

fn digest_of(bytes: Vec<u8>) -> [u8; 32] {
    bytes
        .try_into()
        .expect("a stored digest is 32 bytes (CHECK)")
}

/// What a save does to the rows of one table.
struct Plan<T> {
    /// Heads whose rows go: covered by the new minimization, or replaced by a lower digest.
    delete: Vec<CommitId>,
    insert: Vec<Fresh<T>>,
}

/// Compare the rows of a table with the minimized tree, and the new items with the rows.
fn plan<T: Kind>(stored: &[Held<T>], incoming: Vec<Fresh<T>>, kept: &BTreeSet<Key>) -> Plan<T> {
    let delete = stored
        .iter()
        .filter(|held| !planted(Plant::KeepCovered) && !kept.contains(&held.key()))
        .map(|held| held.head)
        .collect();
    let present: BTreeSet<_> = stored.iter().map(Held::key).collect();
    let mut seen = BTreeSet::new();
    let insert = incoming
        .into_iter()
        .filter(|fresh| {
            let key = fresh.held.key();
            (kept.contains(&key) || planted(Plant::StoreCovered))
                && !present.contains(&key)
                && seen.insert(key)
        })
        .collect();
    Plan { delete, insert }
}

impl<T: Kind> Plan<T> {
    fn is_empty(&self) -> bool {
        self.delete.is_empty() && self.insert.is_empty()
    }

    /// Delete before insert: a head whose payload is replaced by a lower digest is in both.
    async fn execute(self, tx: &impl Executor, tree_id: &[u8]) -> Result<usize, Error> {
        for chunk in self.delete.chunks(MAX_PARAMS - 1) {
            let mut sql = T::delete();
            sql.bind(tree_id.to_vec());
            sql.push("\n   AND ");
            sql.push(T::HEAD_COLUMN);
            sql.push(" IN ");
            sql.bind_list(chunk.iter().map(|head| head.as_bytes().to_vec()));
            sql.execute(tx).await?;
        }
        let inserted = self.insert.len();
        let mut rows = self.insert.into_iter();
        loop {
            let chunk: Vec<_> = rows.by_ref().take(MAX_PARAMS / T::ROW_WIDTH).collect();
            if chunk.is_empty() {
                return Ok(inserted);
            }
            let mut sql = T::insert();
            for (index, fresh) in chunk.into_iter().enumerate() {
                if index != 0 {
                    sql.push(", ");
                }
                T::bind_row(fresh, tree_id, &mut sql);
            }
            sql.execute(tx).await?;
        }
    }
}

impl<D: SqliteDb, M: DepthMetric> SedimentreeStore<D, M> {
    /// A batch with nothing in it yet.
    pub fn batch(&self) -> Batch {
        Batch::default()
    }

    /// Do `mutation` to the tree `id` as part of `batch`, through `tx`, a write transaction the
    /// caller owns and may share with other stores of the same database: the change joins that
    /// transaction's commit or rollback.
    ///
    /// The rows are in the tables, and the tree has the batch's `rev`, for whoever reads through
    /// `tx`, and for everyone else only once `tx` commits. After a commit, pass the batch to
    /// [`committed`](Self::committed); after a rollback, drop it.
    ///
    /// # Errors
    ///
    /// On an error the transaction may hold part of the mutation: roll it back.
    pub async fn apply_in(
        &self,
        tx: &impl Executor,
        batch: &mut Batch,
        id: SedimentreeId,
        mutation: Mutation,
    ) -> Result<Applied, Error> {
        let staged = self.stage(tx, batch.rev, id, mutation).await?;
        let applied = Applied {
            changed: staged.rev.is_some(),
            saved: staged.saved,
        };
        if staged.rev.is_some() {
            batch.rev = staged.rev;
            batch.staged.push(staged);
        }
        Ok(applied)
    }

    async fn stage(
        &self,
        tx: &impl Executor,
        rev: Option<i64>,
        id: SedimentreeId,
        mutation: Mutation,
    ) -> Result<Staged, Error> {
        let tree_id = id.as_bytes().to_vec();
        match mutation {
            Mutation::Register => {
                let moved = queries::register_tree(tx, tree_id, rev).await?;
                Ok(moved.map_or_else(
                    || Staged::unchanged(id),
                    |rev| Staged::changed(id, rev, Some(Presence::Arrived)),
                ))
            }
            Mutation::Retire => {
                let Some(rev) = queries::retire_tree(tx, rev, tree_id.clone()).await? else {
                    return Ok(Staged::unchanged(id));
                };
                queries::delete_commits(tx, tree_id.clone()).await?;
                queries::delete_fragments(tx, tree_id).await?;
                Ok(Staged::changed(id, rev, Some(Presence::Retired)))
            }
            Mutation::Save { commits, fragments } => {
                self.save_in(tx, rev, id, tree_id, commits, fragments).await
            }
            Mutation::DeleteCommit(head) => {
                let deleted =
                    queries::delete_commit(tx, tree_id.clone(), head.as_bytes().to_vec()).await?;
                Self::touched(tx, rev, id, tree_id, deleted.rows_affected).await
            }
            Mutation::DeleteCommits => {
                let deleted = queries::delete_commits(tx, tree_id.clone()).await?;
                Self::touched(tx, rev, id, tree_id, deleted.rows_affected).await
            }
            Mutation::DeleteFragment(head) => {
                let deleted =
                    queries::delete_fragment(tx, tree_id.clone(), head.as_bytes().to_vec()).await?;
                Self::touched(tx, rev, id, tree_id, deleted.rows_affected).await
            }
            Mutation::Rejudge => self.rejudge_in(tx, rev, id, tree_id).await,
            Mutation::DeleteFragments => {
                let deleted = queries::delete_fragments(tx, tree_id.clone()).await?;
                Self::touched(tx, rev, id, tree_id, deleted.rows_affected).await
            }
        }
    }

    /// A delete moves the `rev` if it deleted a row. The rows of a tree are a subset of its
    /// minimal form after it, so no minimizing follows.
    async fn touched(
        tx: &impl Executor,
        rev: Option<i64>,
        id: SedimentreeId,
        tree_id: Vec<u8>,
        deleted: u64,
    ) -> Result<Staged, Error> {
        if deleted == 0 || planted(Plant::SilentDelete) {
            return Ok(Staged::unchanged(id));
        }
        Ok(Staged::changed(
            id,
            queries::touch_tree(tx, tree_id, rev).await?,
            None,
        ))
    }

    async fn save_in(
        &self,
        tx: &impl Executor,
        rev: Option<i64>,
        id: SedimentreeId,
        tree_id: Vec<u8>,
        commits: Vec<Save<LooseCommit>>,
        fragments: Vec<Save<Fragment>>,
    ) -> Result<Staged, Error> {
        let live = queries::tree_state(tx, tree_id.clone())
            .await?
            .is_some_and(|state| state.live);
        // A tombstoned or new tree has no rows (a retire deleted them), so there is nothing to
        // read.
        let stored = if live {
            Stored::read(tx, &tree_id).await?
        } else {
            Stored::default()
        };
        let covering = self.covering(tx, id, &fragments).await?;
        let commits: Vec<_> = commits
            .into_iter()
            .map(|save| Fresh::of(save, true))
            .collect();
        let fragments: Vec<_> = fragments
            .into_iter()
            .zip(covering)
            .map(|(save, covers)| Fresh::of(save, covers))
            .collect();

        let kept = self.minimal(&stored, &commits, &fragments);
        let commit_plan = plan(&stored.commits, commits, &kept.commits);
        let fragment_plan = plan(&stored.fragments, fragments, &kept.fragments);
        if live && commit_plan.is_empty() && fragment_plan.is_empty() {
            return Ok(Staged::unchanged(id));
        }
        let rev = queries::touch_tree(tx, tree_id.clone(), rev).await?;
        let saved =
            commit_plan.execute(tx, &tree_id).await? + fragment_plan.execute(tx, &tree_id).await?;
        Ok(Staged {
            tree_id: id,
            tree: Some(kept.served),
            saved,
            presence: (!live).then_some(Presence::Arrived),
            rev: Some(rev),
        })
    }

    /// The tree as it would be with the new items, minimized: what survives is what the rows
    /// should be. `Sedimentree` breaks a tie between payloads of one head by lowest digest.
    fn minimal(
        &self,
        stored: &Stored,
        commits: &[Fresh<LooseCommit>],
        fragments: &[Fresh<Fragment>],
    ) -> Minimal {
        // Only covering fragments take part: a fragment that does not cover must not delete
        // anything, now or on any later save, so it is kept out of the minimization and
        // re-admitted below.
        let mut tree = Sedimentree::new(
            stored
                .fragments
                .iter()
                .filter(|held| held.covers)
                .map(|held| &held.payload)
                .chain(
                    fragments
                        .iter()
                        .filter(|fresh| fresh.held.covers)
                        .map(|fresh| &fresh.held.payload),
                )
                .cloned()
                .collect(),
            stored
                .commits
                .iter()
                .map(|held| &held.payload)
                .chain(commits.iter().map(|fresh| &fresh.held.payload))
                .cloned()
                .collect(),
        );
        tree.minimize_in_place(&self.shared.depth);
        let kept_commits: BTreeSet<Key> = tree
            .loose_commits()
            .map(|commit| (commit.head(), Digest::hash(commit).into_bytes(), true))
            .collect();
        let mut kept_fragments: BTreeSet<Key> = tree
            .fragments()
            .map(|fragment| (fragment.head(), Digest::hash(fragment).into_bytes(), true))
            .collect();

        // A fragment that does not cover is a row like any other, except that a head holds one
        // payload and a covering fragment's wins it; among the others the lowest digest does,
        // as `Sedimentree` decides for the covering ones.
        let covering_heads: BTreeSet<CommitId> =
            kept_fragments.iter().map(|(head, ..)| *head).collect();
        let mut inert: BTreeMap<CommitId, &Held<Fragment>> = BTreeMap::new();
        for held in stored
            .fragments
            .iter()
            .chain(fragments.iter().map(|fresh| &fresh.held))
            .filter(|held| !held.covers && !covering_heads.contains(&held.head))
        {
            inert
                .entry(held.head)
                .and_modify(|lowest| {
                    if held.digest < lowest.digest {
                        *lowest = held;
                    }
                })
                .or_insert(held);
        }
        kept_fragments.extend(inert.values().map(|held| held.key()));
        // What the node is handed (to summarize, to diff, to take the heads of) has the covering
        // fragments only: a fragment that covers nothing, in a summary, claims the range under
        // it, and the peer's diff skips the commits there, so the commits under it never come.
        let served = MinimizedSedimentree::already_minimal(Sedimentree::new(
            tree.fragments().cloned().collect(),
            tree.loose_commits().cloned().collect(),
        ));
        Minimal {
            commits: kept_commits,
            fragments: kept_fragments,
            served,
        }
    }

    /// Judge the fragments a tree holds that do not cover again, against the Keyline as `tx`
    /// sees it now, and promote the ones whose author now holds `Edit`: then minimize, which
    /// deletes what the newly covering fragments cover, under the same rules a save follows.
    ///
    /// Only the tree's non-covering rows are read at first (an index prefix on the tree), and
    /// the whole tree only when one is promoted. A covering fragment is never judged again: a
    /// verdict goes from "does not cover" to "covers" and never back (law 1).
    async fn rejudge_in(
        &self,
        tx: &impl Executor,
        rev: Option<i64>,
        id: SedimentreeId,
        tree_id: Vec<u8>,
    ) -> Result<Staged, Error> {
        if planted(Plant::NeverRejudge) {
            return Ok(Staged::unchanged(id));
        }
        let inert = queries::inert_fragments(tx, tree_id.clone()).await?;
        if inert.is_empty() {
            return Ok(Staged::unchanged(id));
        }
        let mut authors = Vec::with_capacity(inert.len());
        for row in &inert {
            authors.push(
                *Signed::<Fragment>::try_decode(&row.signed)?
                    .issuer()
                    .as_bytes(),
            );
        }
        let verdicts = self.judge(tx, id, &authors).await?;
        let promoted: BTreeSet<(Vec<u8>, Vec<u8>)> = inert
            .into_iter()
            .zip(verdicts)
            .filter(|(_, covers)| *covers)
            .map(|(row, _)| (row.head, row.digest))
            .collect();
        if promoted.is_empty() {
            return Ok(Staged::unchanged(id));
        }
        let mut stored = Stored::read(tx, &tree_id).await?;
        for held in &mut stored.fragments {
            if promoted.contains(&(held.head.as_bytes().to_vec(), held.digest.to_vec())) {
                held.covers = true;
                queries::promote_fragment(
                    tx,
                    tree_id.clone(),
                    held.head.as_bytes().to_vec(),
                    held.digest.to_vec(),
                )
                .await?;
            }
        }
        let kept = self.minimal(&stored, &[], &[]);
        let commit_plan = plan(&stored.commits, Vec::new(), &kept.commits);
        let fragment_plan = plan(&stored.fragments, Vec::new(), &kept.fragments);
        let rev = queries::touch_tree(tx, tree_id.clone(), rev).await?;
        commit_plan.execute(tx, &tree_id).await?;
        fragment_plan.execute(tx, &tree_id).await?;
        Ok(Staged {
            tree_id: id,
            tree: Some(kept.served),
            saved: 0,
            presence: None,
            rev: Some(rev),
        })
    }

    /// Whether each of `fragments` covers: its author holds `Edit` or more over the tree's
    /// keyhive document, as `tx` sees the Keyline now, so the verdict is of the same snapshot
    /// the save writes into.
    async fn covering(
        &self,
        tx: &impl Executor,
        id: SedimentreeId,
        fragments: &[Save<Fragment>],
    ) -> Result<Vec<bool>, Error> {
        let authors: Vec<[u8; 32]> = fragments
            .iter()
            .map(|save| *save.verified.verified_author().verifying_key().as_bytes())
            .collect();
        self.judge(tx, id, &authors).await
    }

    /// Whether each of `authors` holds `Edit` or more over the tree's keyhive document in the
    /// Keyline `tx` sees: `effective_power_in`, the standing **now**, so a revoked writer's
    /// verdict is "no". One Keyline read per distinct author.
    async fn judge(
        &self,
        tx: &impl Executor,
        id: SedimentreeId,
        authors: &[[u8; 32]],
    ) -> Result<Vec<bool>, Error> {
        let n = authors.len();
        #[cfg(test)]
        if self.shared.unauthored {
            return Ok(vec![true; n]);
        }
        if planted(Plant::EveryoneCovers) {
            return Ok(vec![true; n]);
        }
        if n == 0 {
            return Ok(Vec::new());
        }
        let Some(document) = (self.shared.keyhive_of)(id) else {
            return Ok(vec![false; n]);
        };
        let mut asked: BTreeMap<[u8; 32], bool> = BTreeMap::new();
        let mut verdicts = Vec::with_capacity(n);
        for &author in authors {
            let covers = match asked.get(&author) {
                Some(covers) => *covers,
                None => {
                    // A key that is no identifier holds no standing over anything.
                    let covers = match Identifier::from_bytes(author) {
                        Ok(author) => self
                            .shared
                            .keyline
                            .effective_power_in(tx, document, author)
                            .await?
                            .is_some_and(Power::is_editor),
                        Err(_) => false,
                    };
                    asked.insert(author, covers);
                    covers
                }
            };
            verdicts.push(covers);
        }
        Ok(verdicts)
    }

    /// The commit half of [`apply_in`](Self::apply_in): bring the cache up to the transaction's
    /// result and move the [`RevSource`](big_automata::rev::RevSource) watch to the batch's rev.
    /// It is only a cache and a wakeup: a store that is never told still answers correctly, by
    /// rebuilding from the tables on the next read, and a stream that is not woken finds the
    /// change when it next reads `latest_rev` (which is how another process learns).
    pub fn committed(&self, batch: Batch) {
        let Some(rev) = batch.rev else {
            return;
        };
        for staged in batch.staged {
            let rev = staged.rev.expect("a staged tree changed");
            match staged.tree {
                Some(tree) => self
                    .shared
                    .cache
                    .insert(staged.tree_id, rev, Arc::new(tree)),
                None => self.shared.cache.evict(staged.tree_id),
            }
        }
        self.shared
            .committed
            .send_modify(|latest| *latest = (*latest).max(rev_from_sql(rev)));
    }

    /// The part-store payload of each tree `batch` changed: its **sedimentree heads**, under the
    /// tree's object (the object whose membership of the principals' parts is what a peer's
    /// replay names, so a peer learns the tree moved). The caller writes them
    /// (`PartStoreWrite::set_payloads`) in the transaction it applied the batch in, so a tree's
    /// rows and the heads a peer is told of commit together. The heads are those of the stored
    /// ciphertext's commit graph: nothing here decrypts, so a node that only relays publishes
    /// exactly what a reader does. Empty for a store that publishes nothing
    /// ([`publishing`](Self::publishing)).
    ///
    /// Reads `tx`, which must be the transaction of the batch.
    pub async fn head_payloads(
        &self,
        tx: &impl Executor,
        batch: &Batch,
    ) -> Result<Vec<(ObjKey, ObjPayload)>, Error> {
        if self.shared.parts.is_none() {
            return Ok(Vec::new());
        }
        let mut payloads = Vec::with_capacity(batch.staged.len());
        for staged in &batch.staged {
            let heads = match &staged.tree {
                // a save carries the minimized tree it wrote
                Some(tree) => tree.tree().heads_assuming_minimal(),
                // a delete or a retire: what is left, as the rows hold it
                None => Stored::read(tx, staged.tree_id.as_bytes())
                    .await?
                    .into_tree()
                    .tree()
                    .heads_assuming_minimal(),
            };
            let mut heads: Vec<String> = heads
                .iter()
                .map(|head| {
                    head.as_bytes()
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect()
                })
                .collect();
            heads.sort();
            payloads.push((
                ObjKey::new(staged.tree_id.as_bytes()),
                serde_json::json!({ "heads": heads }),
            ));
        }
        Ok(payloads)
    }

    /// A live tree joins two parts at the same revision: its local marker has a constant payload,
    /// while its served object carries changing heads. A content-only update is not an arrival.
    /// Both a local plan and a remote ingest call this before committing their tree transaction.
    pub(crate) async fn publish_arrivals(
        &self,
        tx: &mut big_automata_sqlite::SqlitePartTx<D>,
        docs: &crate::HivePartStore<D>,
        batch: &Batch,
    ) -> Result<(), Error> {
        use crate::HiveNamespaces as _;

        if self.shared.parts.is_none() || !batch.staged.iter().any(|s| s.presence.is_some()) {
            return Ok(());
        }
        let markers = docs.arrivals();
        let (mut added, mut removed, mut payloads) = (Vec::new(), Vec::new(), Vec::new());
        for staged in &batch.staged {
            let Some(presence) = &staged.presence else {
                continue;
            };
            let key = arrival_obj(&staged.tree_id);
            match presence {
                Presence::Arrived => {
                    payloads.push((key.clone(), serde_json::json!({})));
                    added.push((key, arrivals_part()));
                }
                Presence::Retired => removed.push((key, arrivals_part())),
            }
        }
        // In the two namespaces the object key is the same bare tree ID. Reuse the batch
        // for the served membership, never its payload: only the local marker holds `{}`.
        if !added.is_empty() {
            markers
                .add_members(tx, &added)
                .await
                .map_err(Error::Parts)?;
            markers
                .set_payloads(tx, payloads)
                .await
                .map_err(Error::Parts)?;
            for (_, part) in &mut added {
                *part = object_lane_part();
            }
            docs.add_members(tx, &added).await.map_err(Error::Parts)?;
        }
        if !removed.is_empty() {
            markers
                .remove_members(tx, &removed)
                .await
                .map_err(Error::Parts)?;
            for (_, part) in &mut removed {
                *part = object_lane_part();
            }
            docs.remove_members(tx, &removed)
                .await
                .map_err(Error::Parts)?;
        }
        Ok(())
    }

    /// Promote the fragments of `id` whose authors have become writers since they were stored,
    /// and minimize ([`Mutation::Rejudge`]), in one transaction of its own. Call it when the
    /// Keyline's standing over the tree's document moved. Whether anything was promoted.
    ///
    /// A tree with no non-covering fragment (nearly all of them) costs one indexed read and no
    /// write transaction.
    pub async fn rejudge(&self, id: SedimentreeId) -> Result<bool, Error> {
        let tx = self.db.begin_read().await?;
        let inert = queries::inert_fragments(&tx, id.as_bytes().to_vec()).await;
        D::end_read(tx).await?;
        if inert?.is_empty() {
            return Ok(false);
        }
        let mut batch = self.batch();
        let applied = self.apply_batch(&mut batch, id, Mutation::Rejudge).await?;
        self.committed(batch);
        Ok(applied.changed)
    }

    /// Do `mutation` in a transaction of its own and commit it. Returns the number of rows a
    /// save inserted. A store that [`publishes`](Self::publishing) writes the tree's heads in the
    /// same transaction.
    pub async fn apply(&self, id: SedimentreeId, mutation: Mutation) -> Result<usize, Error> {
        let mut batch = self.batch();
        let applied = self.apply_batch(&mut batch, id, mutation).await?;
        self.committed(batch);
        Ok(applied.saved)
    }

    /// [`apply`](Self::apply) up to the commit: `batch` is for [`committed`](Self::committed).
    async fn apply_batch(
        &self,
        batch: &mut Batch,
        id: SedimentreeId,
        mutation: Mutation,
    ) -> Result<Applied, Error> {
        if let Some(parts) = &self.shared.parts {
            // An error drops `tx`, which rolls it back.
            let mut tx = parts.begin().await.map_err(Error::Parts)?;
            let received = match &mutation {
                Mutation::Save { commits, fragments } if self.selection.restricted() => {
                    let commits = commits.iter().map(|item| {
                        item.verified.signed().as_bytes().len()
                            + item.verified.blob().contents().len()
                    });
                    let fragments = fragments.iter().map(|item| {
                        item.verified.signed().as_bytes().len()
                            + item.verified.blob().contents().len()
                    });
                    Some(commits.chain(fragments).map(|n| n as u64).sum())
                }
                _ => None,
            };
            let applied = self.apply_in(tx.executor(), batch, id, mutation).await?;
            if let Some(bytes) = received {
                self.selection.admit(tx.executor(), id, bytes).await?;
            }
            let payloads = self.head_payloads(tx.executor(), batch).await?;
            self.publish_arrivals(&mut tx, parts, batch).await?;
            if !payloads.is_empty() {
                parts
                    .set_payloads(&mut tx, payloads)
                    .await
                    .map_err(Error::Parts)?;
            }
            tx.commit().await.map_err(Error::Parts)?;
            Ok(applied)
        } else {
            let tx = self.db.begin_write().await?;
            let applied = self.apply_in(&tx, batch, id, mutation).await?;
            D::commit(tx).await?;
            Ok(applied)
        }
    }
}
