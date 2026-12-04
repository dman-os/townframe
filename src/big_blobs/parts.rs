//! The blob parts: the `org.townframe.blobs` namespace of the hive's part store, and who may read
//! a part of it.
//!
//! An inventory is a part (`workers::inventory_part`), its objects are the blobs its pins name,
//! and a peer that reads the part learns which digests it may fetch from this node. The namespace
//! is held by the hive's own part store ([`Hive::add_namespace`]) and served on the hive's own
//! endpoint, so blobs' tables (the inventory registry, byte ownership, admission pairs), the
//! Keyline and the parts are one database: a part row and the ownership row it stands on commit
//! in one transaction at one rev ([`crate::ownership::OwnershipPublication::transaction`]), and
//! [`BlobPolicy`] judges a read inside the snapshot of the page it guards. The hive's group-part
//! worker and policy never see the namespace: a namespace is a hard partition of the store.
//!
//! **Membership is a verdict, not rows.** The old part store kept a membership row per peer,
//! seeded from the keyhive's agents of the inventory document and refreshed by walking the access
//! delta stream. [`BlobPolicy`] answers the same question when a peer reads: a peer reads an
//! inventory's part iff its effective Keyline standing over the inventory document is at least
//! `Read` (the floor the seeding applied: a relay, which cannot decrypt, was not a member). The
//! access feed still matters, but only as a wake-up for blobs' own derived state
//! ([`crate::permissions`]).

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
use big_automata_sqlite::SqlitePartTx;
use big_cabinet::hive::Hive;
use big_hive::HivePartStore;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sqlite_rs::Database;
use sqlite_rs::QueryExecutor;
use utils_rs::prelude::Res;

/// Who may read an inventory's part: see the [module docs](self).
///
/// Both of its reads, the inventory a part belongs to (blobs' registry) and the peer's standing
/// over that inventory (the Keyline), go through the snapshot it is handed and never through a
/// database handle. That makes the verdict one version of the database with the page it guards,
/// and it is what a database with one connection needs: there, a second snapshot opened while a
/// writer waits behind the first never begins.
#[derive(Debug, Clone, Copy)]
pub struct BlobPolicy;

impl<X: QueryExecutor> AccessPolicy<X> for BlobPolicy {
    async fn verdict(&self, tx: &X, part: &PartKey, principal: &PeerKey) -> Res<Verdict> {
        let Some(inventory) =
            crate::admission::sqlite::queries::inventory_for_part(tx, part.as_bytes().to_vec())
                .await?
        else {
            return Ok(Verdict::UnknownPart);
        };
        let inventory: big_cabinet_core::DocId = inventory.parse()?;
        let agent = Identifier::from_bytes(principal.as_bytes().try_into()?)?;
        let resource = Identifier::from_bytes(inventory.to_bytes32()?)?;
        let power = keyline_sqlite::effective_power(tx, resource, agent).await?;
        tracing::info!(target: "instr", %inventory, ?agent, ?power, "INSTR blob part verdict for a peer"); // INSTR
        Ok(match power {
            Some(power) if power >= Power::Read => Verdict::Granted(AccessLevel::Read),
            _ => Verdict::Denied,
        })
    }

    /// Blobs are only ever read through a part.
    async fn object_verdict(&self, _tx: &X, _obj: &ObjKey, _principal: &PeerKey) -> Res<Verdict> {
        Ok(Verdict::Denied)
    }
}

/// The namespace of the hive's part store the inventory parts are in, served to peers under
/// [`BlobPolicy`].
pub static BLOBS_NAMESPACE: std::sync::LazyLock<Namespace> =
    std::sync::LazyLock::new(|| Namespace::literal("org.townframe.blobs"));

/// The blobs namespace of the hive's part store, with the writes blobs makes.
#[derive(Clone)]
pub struct Parts {
    /// The blobs namespace: what its writes and reads go through. Its store is the hive's, so a
    /// transaction of it is one the hive's namespaces and blobs' tables write too.
    ns: HivePartStore<Database>,
}

impl Parts {
    /// Holds the blobs namespace in `hive`'s part store, judged by [`BlobPolicy`], which the hive
    /// serves on its own endpoint from then on. Blobs' tables must be in the hive's database:
    /// the policy reads the inventory registry through the part store's snapshots.
    pub async fn open(hive: &Hive) -> Self {
        let ns = hive
            .add_namespace(BLOBS_NAMESPACE.clone(), Holding::served(BlobPolicy))
            .await;
        Self { ns }
    }

    /// The blobs namespace of the hive's store: what a sync driver filters a peer's listings
    /// against, and where its cursors are kept.
    pub fn namespace(&self) -> &HivePartStore<Database> {
        &self.ns
    }

    /// Starts a write transaction of the hive's store, which [`publish`](Self::publish) and
    /// [`withdraw`](Self::withdraw) write in and the caller commits. It holds the node database's
    /// writer: blobs' own rows go in it through its executor.
    pub(crate) async fn begin(&self) -> Res<SqlitePartTx<Database>> {
        self.ns.begin().await
    }

    /// Tells the parked reads of the namespace that who may read some parts changed.
    pub(crate) fn policy_changed(&self, change: PolicyChange) {
        use big_automata::part_store::PartStoreServe as _;
        self.ns.policy_changed(change);
    }

    /// Makes `obj` a member of `part` carrying `payload` in `tx`, creating the part if need be.
    pub(crate) async fn publish(
        &self,
        tx: &mut SqlitePartTx<Database>,
        obj: ObjKey,
        payload: serde_json::Value,
        part: PartKey,
    ) -> Res<()> {
        self.ns
            .ensure_parts(tx, std::slice::from_ref(&part))
            .await?;
        self.ns
            .set_payloads(tx, vec![(obj.clone(), payload)])
            .await?;
        self.ns.add_members(tx, &[(obj, part)]).await?;
        Ok(())
    }

    /// Ends `obj`'s membership of `part` in `tx`.
    pub(crate) async fn withdraw(
        &self,
        tx: &mut SqlitePartTx<Database>,
        obj: ObjKey,
        part: PartKey,
    ) -> Res<()> {
        self.ns.remove_members(tx, &[(obj, part)]).await?;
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
