//! Declared parts: which principals' parts the hive serves peers, and who may read them.
//!
//! A **partition** is a principal the higher layer declares ([`BigHive::declare`](crate::BigHive::declare));
//! its part is the one keyed by the principal's 32 bytes. The part store asks [`GroupPartPolicy`]
//! for every verdict on a peer's read, in the snapshot of the page it guards (ADR 071, decision 6):
//!
//! - `UnknownPart` when the part is not a declared principal's, or is declared and not `Ready`.
//!   A refusal never confirms a part exists, and a route to it keeps its cursor, so the peer reads
//!   the backlog when the part is declared and ready.
//! - `Granted` when the peer's **effective** Keyline standing over the principal is at least the
//!   serving floor ([`serves`]): revocations and disputes count, so a revocation takes effect on
//!   the next read, never from raw positive reach.
//! - `Denied` otherwise.
//!
//! The heads, frontier-scope, access-feed and arrival families live in local-only namespaces
//! ([`HIVE_HEADS`], [`HIVE_ACCESS`], [`HIVE_ARRIVALS`]). The store refuses those to every
//! remote before any policy runs, so this policy is never asked about them.
//!
//! **An object route is judged on the object, not its parts**
//! ([`object_verdict`](AccessPolicy::object_verdict)): a peer may read the tree object of a
//! document when its effective standing over the document is at least the serving floor, whether
//! or not any declared part holds it. This is what lets a document outside every declared part
//! reach a peer that takes interest in it (the object route of a document interest, `facade`'s
//! content path). The rows an object route carries are those of the object in the object lane
//! ([`object_lane_part`](crate::sedimentree::object_lane_part)), which nobody is granted as a
//! part. The floor is the one that the subduction pull applies to the fetch that follows, so a
//! stale listing leaks the object's sedimentree heads at most, as part replay does.

use big_automata::part_store::AccessLevel;
use big_automata::part_store::AccessPolicy;
use big_automata::part_store::Holding;
use big_automata::part_store::PartStoreWrite;
use big_automata::part_store::PolicyChange;
use big_automata::part_store::Verdict;
use big_automata_rpc_core::Namespace;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use big_automata_sqlite::NamespacedStore;
use big_automata_sqlite::SqlitePartStore;
use keyhive_crypto::identifier::Identifier;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;

use crate::executor::frontier_part;
use crate::scope::group_part;
use crate::sqlite::queries;
use crate::sync::serves;

/// The hive's served namespace: document objects and their memberships in group parts and the
/// object lane. Local arrival markers are separate objects in [`HIVE_ARRIVALS`].
pub static HIVE_DOCS: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.hive.docs"));

/// The local-only namespace of the automerge heads: one object per document (keyed by the
/// document's id, [`heads::key`](crate::heads::key)) whose payload is the heads of its
/// materialized copy, and the parts that list them (the frontier scope:
/// [`heads::part`](crate::heads::part) of each group part, and
/// [`heads::all_part`](crate::heads::all_part)). Objects and the parts that list them share a
/// namespace because membership is per namespace: a consumer lists a part to learn which
/// documents moved and reads their rows in the same snapshot.
pub static HIVE_HEADS: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.hive.heads"));

/// The local-only namespace of the keyhive access feed ([`crate::access_feed`]): one part, one
/// object per subject.
pub static HIVE_ACCESS: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.hive.access"));

/// The local worker's log of tree arrivals and retirements. Its marker and the served document
/// object have the same tree key, but independent payloads and memberships.
pub static HIVE_ARRIVALS: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.hive.arrivals"));

/// The hive's part store as the hive reads and writes it: one namespace's handle, asked by
/// [`GroupPartPolicy`] when the namespace is served. The store a peer is served from is the
/// [`SqlitePartStore`] under it ([`NamespacedStore::store`]).
pub type HivePartStore<D> = NamespacedStore<D>;

/// The handles of the hive's namespaces, from the handle of any one of them: the same store, so
/// one transaction is passed to several handles and commits them at one rev.
pub trait HiveNamespaces<D: SqliteDb> {
    /// The handle on [`HIVE_DOCS`].
    fn docs(&self) -> HivePartStore<D>;
    /// The handle on [`HIVE_HEADS`], which the store refuses to every remote.
    fn heads(&self) -> HivePartStore<D>;
    /// The handle on [`HIVE_ACCESS`], which the store refuses to every remote.
    fn access(&self) -> HivePartStore<D>;
    /// The handle on the worker's local-only [`HIVE_ARRIVALS`].
    fn arrivals(&self) -> HivePartStore<D>;
}

impl<D: SqliteDb> HiveNamespaces<D> for HivePartStore<D> {
    fn docs(&self) -> HivePartStore<D> {
        self.store().ns(&HIVE_DOCS)
    }

    fn heads(&self) -> HivePartStore<D> {
        self.store().ns(&HIVE_HEADS)
    }

    fn access(&self) -> HivePartStore<D> {
        self.store().ns(&HIVE_ACCESS)
    }

    fn arrivals(&self) -> HivePartStore<D> {
        self.store().ns(&HIVE_ARRIVALS)
    }
}

/// Open `db`'s part store with [`HIVE_DOCS`] served under the hive's policy and the worker
/// feeds ([`HIVE_HEADS`], [`HIVE_ACCESS`], [`HIVE_ARRIVALS`]) local-only. Return the docs handle.
pub async fn open_parts<D: SqliteDb>(
    db: D,
    clock: big_automata::kit::Clock,
    rng: big_automata::kit::Rng,
) -> Res<HivePartStore<D>> {
    let store = SqlitePartStore::open(
        db,
        clock,
        rng,
        [
            (
                HIVE_DOCS.clone(),
                Holding::served(GroupPartPolicy::default()),
            ),
            (HIVE_HEADS.clone(), Holding::LocalOnly),
            (HIVE_ACCESS.clone(), Holding::LocalOnly),
            (HIVE_ARRIVALS.clone(), Holding::LocalOnly),
        ],
    )
    .await?;
    Ok(store.ns(&HIVE_DOCS))
}

/// How far the upkeep of a declared part has got. Only [`Ready`](Self::Ready) is served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionState {
    /// Just declared: the worker derives membership from position 0 on both its sources
    /// ([`crate::group_parts`]).
    Backfilling,
    /// Hit by a large change: the worker is deriving the affected membership again, and the part
    /// is not served meanwhile, so no stale membership of a large revocation is.
    Rescanning,
    Ready,
    /// Undeclared: the worker drops the part and its frontier family, and deletes the
    /// declaration, in one transaction. Declaring it again meanwhile drops it there and then
    /// ([`write`]) and starts a new life.
    Retiring,
}

impl PartitionState {
    pub(crate) fn to_sql(self) -> i64 {
        match self {
            Self::Backfilling => 0,
            Self::Rescanning => 1,
            Self::Ready => 2,
            Self::Retiring => 3,
        }
    }

    pub(crate) fn from_sql(state: i64) -> Self {
        match state {
            0 => Self::Backfilling,
            1 => Self::Rescanning,
            2 => Self::Ready,
            3 => Self::Retiring,
            other => unreachable!("stored partition state {other}"),
        }
    }
}

/// The hive's access policy: declared parts, judged over the Keyline.
///
/// Part membership is the hive's: every individual's endpoint reads the same rows. What differs per
/// endpoint is what it may *show*, and that is two-sided like a tree's
/// (`KeylinePolicy`, `sync/policy.rs`): a peer is listed a document only when the
/// individual that serves the read has [`serves`]-level standing over it as well as the peer. A
/// policy that [`serving`](Self::serving) nobody (the hive's own reads) lists everything the part
/// holds.
#[derive(Debug, Clone, Copy, Default)]
pub struct GroupPartPolicy {
    serving: Option<Identifier>,
}

impl GroupPartPolicy {
    /// The policy of the endpoint of `individual`.
    pub(crate) fn serving(individual: Identifier) -> Self {
        Self {
            serving: Some(individual),
        }
    }

    /// Whether the individual that serves the read, if any, holds standing over `document`
    /// that serves.
    async fn serves_document<X: QueryExecutor>(&self, tx: &X, document: Identifier) -> Res<bool> {
        let Some(local) = self.serving else {
            return Ok(true);
        };
        Ok(serves(
            keyline_sqlite::effective_power(tx, document, local).await?,
        ))
    }
}

/// The identifier a 32-byte key names, if it is one.
fn identifier(bytes: &[u8]) -> Option<Identifier> {
    Identifier::from_bytes(bytes.try_into().ok()?).ok()
}

impl<X: QueryExecutor> AccessPolicy<X> for GroupPartPolicy {
    async fn verdict(&self, tx: &X, part: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        // A part key that is no 32-byte identifier is no declared principal's.
        let Some(subject) = identifier(part.as_bytes()) else {
            return Ok(Verdict::UnknownPart);
        };
        let state = queries::declared_state(tx, subject.to_bytes().to_vec()).await?;
        if state.map(PartitionState::from_sql) != Some(PartitionState::Ready) {
            return Ok(Verdict::UnknownPart);
        }
        // A key that is no identifier holds no standing over anything.
        let Some(audience) = identifier(principal.as_bytes()) else {
            return Ok(Verdict::Denied);
        };
        let power = keyline_sqlite::effective_power(tx, subject, audience).await?;
        Ok(if serves(power) {
            Verdict::Granted(AccessLevel::Read)
        } else {
            Verdict::Denied
        })
    }

    async fn object_verdict(&self, tx: &X, obj: &ObjKey, principal: &PeerKey) -> Res<Verdict> {
        // An object key that is not a document ID has no document route. A peer key that
        // is not an identifier holds no standing.
        let (Some(document), Some(audience)) =
            (identifier(obj.as_bytes()), identifier(principal.as_bytes()))
        else {
            return Ok(Verdict::Denied);
        };
        let power = keyline_sqlite::effective_power(tx, document, audience).await?;
        if !self.serves_document(tx, document).await? {
            return Ok(Verdict::Denied);
        }
        Ok(if serves(power) {
            Verdict::Granted(AccessLevel::Read)
        } else {
            Verdict::Denied
        })
    }

    async fn lists(&self, tx: &X, obj: &ObjKey, _: &PeerKey) -> Res<bool> {
        // The hive's local reads list everything; only a serving view filters by identity.
        if self.serving.is_none() {
            return Ok(true);
        }
        // A row of an object that is no document's is listed nowhere by an endpoint.
        let Some(document) = identifier(obj.as_bytes()) else {
            return Ok(false);
        };
        self.serves_document(tx, document).await
    }
}

/// Write `state` as each principal's declaration (none retires it) in one part-store
/// transaction, and tell the polls over their parts once it commits: they re-judge, since a part
/// that turned served (or stopped being) moves the verdicts of every peer's route to it. A failure
/// of the database is a panic.
///
/// A declaration starts at position 0 on both sources the worker walks, with the heads they have
/// in this transaction, so a `Backfilling` part is `Ready` once its positions reach them. The
/// facade declares `Backfilling`; a test that needs a part that is served at once declares
/// `Ready`. Undeclaring retires the part: it is unserved at once, and the worker drops it
/// (every row, no tombstone) with the declaration.
///
/// Declaring makes the part exist in the part store, minting its
/// [`Generation`](big_automata_rpc_core::part::Generation). A part declared again while it was
/// still retiring is dropped here, in the same transaction, before the new life: its rows of the
/// old life would otherwise carry over, and a client that held the old life would never be told
/// that they are gone.
pub(crate) async fn write<D: SqliteDb>(
    parts: &HivePartStore<D>,
    principals: &[Identifier],
    state: Option<PartitionState>,
) {
    let mut tx = parts.begin().await.expect("the part store begins");
    let keyline_head = keyline_sqlite::SqliteKeyline::<(), D>::head_in(tx.executor())
        .await
        .expect("the keyline head reads");
    let trees_head =
        crate::group_parts::arrivals_head(tx.executor(), parts.arrivals().namespace_id()).await;
    for principal in principals {
        let bytes = principal.to_bytes().to_vec();
        let part = group_part(*principal);
        match state {
            Some(state) => {
                let retiring = queries::declared_state(tx.executor(), bytes.clone())
                    .await
                    .expect("the declaration reads")
                    .map(PartitionState::from_sql)
                    == Some(PartitionState::Retiring);
                if retiring {
                    parts
                        .drop_part(&mut tx, &part)
                        .await
                        .expect("the retiring part is dropped");
                    parts
                        .heads()
                        .drop_part(&mut tx, &frontier_part(&part))
                        .await
                        .expect("the retiring frontier family is dropped");
                }
                parts
                    .ensure_parts(&mut tx, std::slice::from_ref(&part))
                    .await
                    .expect("the declared part exists");
                queries::declare_principal(
                    tx.executor(),
                    bytes,
                    state.to_sql(),
                    i64::try_from(keyline_head).expect("a head fits"),
                    i64::try_from(trees_head).expect("a head fits"),
                )
                .await
            }
            None => queries::undeclare_principal(tx.executor(), bytes).await,
        }
        .expect("the declaration is written");
    }
    tx.policy_changed(
        parts.namespace(),
        PolicyChange::Parts(
            principals
                .iter()
                .map(|principal| group_part(*principal))
                .collect(),
        ),
    );
    tx.commit().await.expect("the declaration commits");
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod plans;
