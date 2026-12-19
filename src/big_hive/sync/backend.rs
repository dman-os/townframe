//! [`HiveSync`]: the wants and held tables over the hive's part store, and the two backends
//! built on them. The mechanism is in the [module docs](super).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::ByteKey;
use big_automata::ObjKey;
use big_automata::PartKey;
use big_automata::PeerKey;
use big_automata::driver::ObjJob;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata::durable_outbox::Advert;
use big_automata::durable_outbox::Fetched;
use big_automata::durable_outbox::HeldConfig;
use big_automata::durable_outbox::HeldTable;
use big_automata::durable_outbox::Job;
use big_automata::durable_outbox::OutboxBackend;
use big_automata::durable_outbox::Version;
use big_automata::durable_outbox::WantsTable;
use big_automata::part_store::ObjPayload;
use big_automata::part_store::PartStoreRead;
use big_automata_sqlite::SqliteOkv;
use big_automata_sqlite::SqlitePartStore;
use big_automata_sqlite::SqlitePartTx;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use super::Pull;
use crate::translate::DocNames;

/// The hive's registry of documents, as sync needs it: which document a tree object
/// belongs to. Implemented by whatever owns the registry (the Hub).
pub trait Documents {
    /// The names of the document whose tree object is `object`, or `None` if this hive knows no
    /// such document (yet): a notification of it is held as one of an object we are not a member
    /// of.
    fn by_object(&self, object: &ObjKey) -> Option<DocNames>;

    /// The document `names` is the hive's from now on, before a tree of it is pulled: the
    /// node's storage policy knows a tree only by the documents the hive holds, so a pull of an
    /// unregistered one would be refused as no access. Idempotent.
    fn register(&self, names: &DocNames) -> impl Future<Output = ()> + Send;
}

/// The writer's clock in milliseconds since the Unix epoch: a want's age, and a held want's TTL,
/// which both outlive a process.
pub type NowMs = Arc<dyn Fn() -> u64 + Send + Sync>;

struct Inner<D: SqliteDb, P, N> {
    parts: SqlitePartStore<D>,
    wants: WantsTable<SqliteOkv<D>>,
    held: HeldTable<SqliteOkv<D>>,
    pull: P,
    docs: N,
    now_ms: NowMs,
    /// Notifications rejected for a malformed payload, over the hive's life.
    rejected: AtomicU64,
}

/// The hive's sync backend, shared by every peer connection: the outbox's [`OutboxBackend`], and
/// [`peer`](Self::peer) for each connection's `SyncBackend`. Clones share it.
pub struct HiveSync<D: SqliteDb, P, N> {
    inner: Arc<Inner<D, P, N>>,
}

impl<D: SqliteDb, P, N> Clone for HiveSync<D, P, N> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// What a tree object's payload says to fetch, as a want's identity: the sorted **sedimentree**
/// heads the advertiser's tree has. A notification with no payload is the empty identity (a pull
/// fetches whatever the peer has).
///
/// A payload whose `heads` is not an array of strings is a peer's malformed input, not ours to
/// retry: the `Err` names what is wrong with it, and [`PeerBackend`] rejects the notification
/// at the edge (settles it, so the part's cursor passes it, and counts it).
pub fn identity_of(payload: Option<&ObjPayload>) -> Result<ByteKey, &'static str> {
    let Some(payload) = payload else {
        return Ok(ByteKey::new(&[]));
    };
    let heads = payload
        .get("heads")
        .and_then(|heads| heads.as_array())
        .ok_or("a tree payload has no heads array")?;
    let heads = heads
        .iter()
        .map(|head| head.as_str().ok_or("a tree head is not a string"))
        .collect::<Result<BTreeSet<_>, _>>()?;
    Ok(ByteKey::new(
        heads.into_iter().collect::<Vec<_>>().join(",").as_bytes(),
    ))
}

impl<D, P, N> HiveSync<D, P, N>
where
    D: SqliteDb,
    P: Pull,
    N: Documents,
{
    /// The hive's sync backend over `parts`' database: opens (or reopens) the `wants` and `held`
    /// okv tables there, so a want and the membership that releases it share transactions.
    /// `scope` is appended to the tables' names: the empty scope is the hive's own identity's,
    /// and a node serving another identity of the hive keeps tables of its own.
    pub async fn open(
        parts: SqlitePartStore<D>,
        pull: P,
        docs: N,
        held: HeldConfig,
        now_ms: NowMs,
        scope: &str,
    ) -> Res<Self> {
        let wants = WantsTable::new(SqliteOkv::open(&parts, &format!("wants{scope}")).await?);
        let held = HeldTable::new(
            SqliteOkv::open(&parts, &format!("held{scope}")).await?,
            held,
        );
        Ok(Self {
            inner: Arc::new(Inner {
                parts,
                wants,
                held,
                pull,
                docs,
                now_ms,
                rejected: AtomicU64::new(0),
            }),
        })
    }

    /// The held table: wants parked until their membership arrives.
    pub fn held_store(&self) -> SqliteOkv<D> {
        self.inner.held.store().clone()
    }

    /// The wants table the outbox follows: hand it to `OutboxHandle::start`.
    pub fn wants_store(&self) -> SqliteOkv<D> {
        self.inner.wants.store().clone()
    }

    /// How many peer notifications were rejected for a malformed frontier payload since this
    /// hive's sync opened: each was settled (its part's cursor passed it) and recorded nowhere.
    pub fn rejected_payloads(&self) -> u64 {
        self.inner.rejected.load(Ordering::Relaxed)
    }

    /// The `SyncBackend` of the driver that pulls from `peer`.
    pub fn peer(&self, peer: PeerKey) -> PeerBackend<D, P, N> {
        PeerBackend {
            sync: self.clone(),
            peer,
        }
    }

    /// The membership source's hook (held wants, law 19): call it in the transaction that adds
    /// `names.object` to `part`. Releases the want held for the document's tree object, if a
    /// notification named `part`, into the wants table, advertised by every peer that held it,
    /// so a crash keeps both the membership and the want or neither. Whether a want was
    /// released.
    pub async fn release_in(
        &self,
        tx: &mut SqlitePartTx<D>,
        names: &DocNames,
        part: &PartKey,
    ) -> Res<bool> {
        let inner = &self.inner;
        let Some(want) = inner.held.release(tx, &names.object, part).await? else {
            return Ok(false);
        };
        let now_ms = (inner.now_ms)();
        for provider in want.providers {
            let advert = Advert::new(provider, want.priority, want.identity.clone());
            inner
                .wants
                .record(tx, &names.object, advert, now_ms)
                .await?;
        }
        Ok(true)
    }

    /// The first of `parts` that the document's own object is a member of, pending memberships
    /// included.
    async fn member_part(&self, names: &DocNames, parts: &[PartKey]) -> Res<Option<PartKey>> {
        let state = self
            .inner
            .parts
            .obj_states(std::slice::from_ref(&names.object))
            .await?
            .remove(0);
        Ok(state.and_then(|state| {
            parts
                .iter()
                .find(|part| state.parts.contains(*part))
                .cloned()
        }))
    }
}

impl<D, P, N> OutboxBackend for HiveSync<D, P, N>
where
    D: SqliteDb,
    P: Pull,
    N: Documents,
{
    async fn fetch(&self, job: &Job) -> Res<Fetched> {
        // A document the registry has forgotten since the want was recorded is a failed fetch,
        // not a bug: the want is withdrawn or released again with the registry.
        let names = self
            .inner
            .docs
            .by_object(&job.obj)
            .ok_or_else(|| eyre::eyre!("no document for the tree object {}", job.obj))?;
        self.inner.docs.register(&names).await;
        self.inner.pull.pull(&job.provider, names.tree).await?;
        Ok(Fetched::Durable)
    }

    async fn land(&self, obj: &ObjKey, version: Version) -> Res<bool> {
        let inner = &self.inner;
        let mut tx = inner.parts.begin().await?;
        let deleted = inner.wants.land(&mut tx, obj, version).await?;
        tx.commit().await?;
        Ok(deleted)
    }
}

/// The `SyncBackend` of one peer's driver: a peer's notifications become wants or held wants of
/// the hive (see the [module docs](super)).
pub struct PeerBackend<D: SqliteDb, P, N> {
    sync: HiveSync<D, P, N>,
    peer: PeerKey,
}

impl<D, P, N> SyncBackend for PeerBackend<D, P, N>
where
    D: SqliteDb,
    P: Pull,
    N: Documents,
{
    async fn record(&self, job: ObjJob) -> Res<Settle> {
        if job.add.is_empty() {
            // A removal moves nothing, and a membership is not ours to change.
            if job.remove.is_empty() {
                unimplemented!("content jobs: the hive opens no object routes yet");
            }
            return Ok(Settle::Done);
        }
        let inner = &self.sync.inner;
        // The payload is a peer's input: a malformed one is settled here, not failed, because a
        // failed `record` holds the part's cursor and the peer's next replay would send the same
        // entry again, wedging every entry behind it.
        let identity = match identity_of(job.payload.as_ref()) {
            Ok(identity) => identity,
            Err(reason) => {
                inner.rejected.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    peer = ?self.peer,
                    obj = ?job.obj,
                    parts = ?job.add,
                    reason,
                    "rejected a peer's malformed tree payload"
                );
                return Ok(Settle::Done);
            }
        };
        if let Some(names) = inner.docs.by_object(&job.obj)
            && self.sync.member_part(&names, &job.add).await?.is_some()
        {
            let advert = Advert::new(self.peer.clone(), 0, identity);
            let mut tx = inner.parts.begin().await?;
            inner
                .wants
                .record(&mut tx, &job.obj, advert, (inner.now_ms)())
                .await?;
            tx.commit().await?;
            return Ok(Settle::Done);
        }

        // Not a member (or not a known document): hold it, under one identity for every advert
        // of the object so that the providers union; what a held want is for is the object's
        // current content, whichever peer holds it.
        let advert = Advert::new(self.peer.clone(), 0, ByteKey::new(&[])).naming(job.add.clone());
        let mut tx = inner.parts.begin().await?;
        let held = inner
            .held
            .hold(&mut tx, &job.obj, advert, (inner.now_ms)())
            .await?;
        tx.commit().await?;
        if !held.dropped.is_empty() {
            tracing::debug!(dropped = ?held.dropped, "held wants were dropped");
        }

        // The membership source may have added the object between the check and the hold, and
        // its hook found nothing to release: look again, now that the want is visible to it.
        if let Some(names) = inner.docs.by_object(&job.obj)
            && let Some(part) = self.sync.member_part(&names, &job.add).await?
        {
            let mut tx = inner.parts.begin().await?;
            self.sync.release_in(&mut tx, &names, &part).await?;
            tx.commit().await?;
        }
        Ok(Settle::Done)
    }

    async fn fetch(&self, _job: ObjJob) -> Res<()> {
        unreachable!("record always answers Done: the outbox does the fetching");
    }
}
