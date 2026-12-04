//! The blob parts: blobs' own part store, and who may read a part of it.
//!
//! An inventory is a part (`workers::inventory_part`), its objects are the blobs its pins name,
//! and a peer that reads the part learns which digests it may fetch from this node. The store is
//! a [`SqlitePartStore`] of blobs' own on a database the embedder gives it, **not** the hive's:
//! the hive's part store is one namespace whose group-part worker derives a declared part's
//! membership as the documents the node holds (so it would remove blob objects as non-members),
//! and its policy answers `UnknownPart` for any part it does not declare. The part store's tables
//! are named by the migrations, so a second store needs a database of its own.
//!
//! **Membership is a verdict, not rows.** The old part store kept a membership row per peer,
//! seeded from the keyhive's agents of the inventory document and refreshed by walking the access
//! delta stream. [`BlobPolicy`] answers the same question when a peer reads: a peer reads an
//! inventory's part iff its effective Keyline standing over the inventory document is at least
//! `Read` (the floor the seeding applied: a relay, which cannot decrypt, was not a member). The
//! access feed still matters, but only as a wake-up for blobs' own derived state
//! ([`crate::permissions`]).

use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::Rng;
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
use big_cabinet::hive::Hive;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use utils_rs::prelude::Res;

/// Who may read an inventory's part: see the [module docs](self).
#[derive(Clone)]
pub struct BlobPolicy {
    hive: Arc<Hive>,
    /// The node's database, where the inventory a part belongs to is recorded.
    sql: Database,
}

impl BlobPolicy {
    pub(crate) fn new(hive: Arc<Hive>, sql: Database) -> Self {
        Self { hive, sql }
    }
}

impl<Tx: ?Sized + Sync> AccessPolicy<Tx> for BlobPolicy {
    async fn verdict(&self, _tx: &Tx, part: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        let Some(inventory) = crate::admission::sqlite::queries::inventory_for_part(
            &self.sql,
            part.as_bytes().to_vec(),
        )
        .await?
        .into_iter()
        .next() else {
            return Ok(Verdict::UnknownPart);
        };
        let inventory: big_cabinet_core::DocId = inventory.parse()?;
        let agent = Identifier::from_bytes(principal.as_bytes().try_into()?)?;
        let resource = Identifier::from_bytes(inventory.to_bytes32()?)?;
        Ok(match self.hive.agent_access_on(agent, resource).await {
            Some(power) if power >= Power::Read => Verdict::Granted(AccessLevel::Read),
            _ => Verdict::Denied,
        })
    }

    /// Blobs are only ever read through a part.
    async fn object_verdict(&self, _tx: &Tx, _obj: &ObjKey, _principal: &PeerKey) -> Res<Verdict> {
        Ok(Verdict::Denied)
    }
}

/// The one namespace of the blob part store: every inventory part is in it, and it is served to
/// peers under [`BlobPolicy`].
pub static BLOBS_NAMESPACE: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.blobs"));

/// The part store the blob workers write inventories into and peers read them from.
pub type BlobPartStore = SqlitePartStore<Database, BlobPolicy>;

/// A handle on the blob part store with the writes blobs makes, one transaction each.
#[derive(Clone)]
pub struct Parts {
    store: BlobPartStore,
    /// The blobs namespace of `store`: what its writes and reads go through.
    ns: NamespacedStore<Database, BlobPolicy>,
}

impl Parts {
    /// Opens the store on `db` (applying the part store's migrations to it), asking `hive` who
    /// stands over an inventory. `sql` is the node's database, which records the inventories.
    pub async fn open(
        db: Database,
        sql: Database,
        hive: Arc<Hive>,
        clock: Clock,
        rng: Rng,
    ) -> Res<Self> {
        db.apply_migrations(
            big_automata_sqlite::MIGRATION_TABLE,
            big_automata_sqlite::MIGRATIONS,
        )
        .await?;
        let store = SqlitePartStore::open(
            db,
            clock,
            rng,
            [(BLOBS_NAMESPACE.clone(), Holding::Served(BlobPolicy::new(hive, sql)))],
        )
        .await?;
        let ns = store.ns(&BLOBS_NAMESPACE);
        Ok(Self { store, ns })
    }

    /// The store itself: what the embedder serves to peers and reads the log of.
    pub fn store(&self) -> &BlobPartStore {
        &self.store
    }

    /// The blobs namespace of the store: what a sync driver pulls into (it reads and writes parts).
    pub fn namespace(&self) -> &NamespacedStore<Database, BlobPolicy> {
        &self.ns
    }

    /// Tells the parked reads of the namespace that who may read some parts changed.
    pub(crate) fn policy_changed(&self, change: PolicyChange) {
        use big_automata::part_store::PartStoreServe as _;
        self.ns.policy_changed(change);
    }

    /// Makes `obj` a member of `part` carrying `payload`, creating the part if need be.
    pub(crate) async fn publish(
        &self,
        obj: ObjKey,
        payload: serde_json::Value,
        part: PartKey,
    ) -> Res<()> {
        let mut tx = self.store.begin().await?;
        self.ns
            .ensure_parts(&mut tx, std::slice::from_ref(&part))
            .await?;
        self.ns
            .set_payloads(&mut tx, vec![(obj.clone(), payload)])
            .await?;
        self.ns.add_members(&mut tx, &[(obj, part)]).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn withdraw(&self, obj: ObjKey, part: PartKey) -> Res<()> {
        let mut tx = self.store.begin().await?;
        self.ns.remove_members(&mut tx, &[(obj, part)]).await?;
        tx.commit().await?;
        Ok(())
    }
}

#[cfg(test)]
impl Parts {
    /// The parts `obj` is a member of (live, or pending without a payload).
    pub(crate) async fn obj_parts(&self, obj: ObjKey) -> Res<Vec<PartKey>> {
        use big_automata::part_store::PartStoreRead as _;
        Ok(self
            .ns
            .obj_states(&[obj])
            .await?
            .remove(0)
            .map(|state| state.parts.into_iter().collect())
            .unwrap_or_default())
    }

    pub(crate) async fn obj_payload(&self, obj: ObjKey) -> Res<Option<serde_json::Value>> {
        use big_automata::part_store::PartStoreRead as _;
        Ok(self
            .ns
            .obj_states(&[obj])
            .await?
            .remove(0)
            .and_then(|state| state.content)
            .map(|(payload, _)| payload))
    }

    pub(crate) async fn member_count(&self, part: &PartKey) -> Res<u64> {
        use big_automata::part_store::PartStoreRead as _;
        self.ns.member_count(part).await
    }

    /// Resolves once the store commits past `after`, with the revision it reached.
    pub(crate) async fn wait_past(&self, after: u64) -> u64 {
        use big_automata::rev::RevSource as _;
        self.ns.watch().wait_past(after).await
    }
}
