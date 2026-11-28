//! [`HiveSync`]: the wants table over the hive's part store, and the two backends built on it.
//! The mechanism is in the [module docs](super).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::ByteKey;
use big_automata::ObjKey;
use big_automata::PeerKey;
use big_automata::driver::ObjJob;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata::durable_outbox::Advert;
use big_automata::durable_outbox::Fetched;
use big_automata::durable_outbox::Job;
use big_automata::durable_outbox::OutboxBackend;
use big_automata::durable_outbox::Version;
use big_automata::durable_outbox::WantsTable;
use big_automata::part_store::ObjPayload;
use big_automata_sqlite::SqliteOkv;
use big_automata_sqlite::SqlitePartStore;
use sedimentree_core::loose_commit::id::CommitId;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use super::NotServed;
use super::Pull;
use crate::translate::DocNames;

/// The hive's registry of documents, as sync needs it: which document a tree object
/// belongs to. Implemented by whatever owns the registry (the Hub).
pub trait Documents {
    /// The names of the document whose tree object is `object`, or `None` if `object` names no
    /// document: a notification of it is a peer's malformed input.
    fn by_object(&self, object: &ObjKey) -> Option<DocNames>;

    /// Whether every one of `ends` holds [`serves`](crate::sync::serves)-level standing over the
    /// document in **our** Keyline: what our own policy asks of both ends of a pull before it
    /// exchanges a tree. A pull that is not served while this is false was withheld by us, not
    /// refused by the provider.
    fn serving(&self, names: &DocNames, ends: &[PeerKey]) -> impl Future<Output = bool> + Send;

    /// The document `names` is the hive's from now on, before a tree of it is pulled: the
    /// node's storage policy knows a tree only by the documents the hive holds, so a pull of an
    /// unregistered one would be refused as no access. Idempotent.
    fn register(&self, names: &DocNames) -> impl Future<Output = ()> + Send;
}

/// The writer's clock in milliseconds since the Unix epoch: a want's age, which outlives a
/// process.
pub type NowMs = Arc<dyn Fn() -> u64 + Send + Sync>;

struct Inner<D: SqliteDb, P, N> {
    parts: SqlitePartStore<D>,
    wants: WantsTable<SqliteOkv<D>>,
    pull: P,
    docs: N,
    /// The identity the node serves as, if it is not the hive's own: our policy asks standing of
    /// it too.
    local: Option<PeerKey>,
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
        .map(|head| {
            head.as_str()
                .ok_or("a tree head is not a string")
                .and_then(|head| {
                    (head.len() == 64 && head.bytes().all(|byte| byte.is_ascii_hexdigit()))
                        .then_some(head)
                        .ok_or("a tree head is not a commit id")
                })
        })
        .collect::<Result<BTreeSet<_>, _>>()?;
    Ok(ByteKey::new(
        heads.into_iter().collect::<Vec<_>>().join(",").as_bytes(),
    ))
}

/// A want's identity as the hive records it: each advertising peer with the heads **it**
/// advertised, `peer=heads;peer=heads` (heads as [`identity_of`] makes them, the peers sorted).
/// Heads are not a content identity: two peers advertising different heads of one tree (a writer
/// and a relay behind it, or a peer that was revoked and holds what it held then) do not obsolete
/// each other, so the want names what each present provider advertised, and dropping a provider
/// takes its heads with it.
fn compose(heads: &BTreeMap<String, String>) -> ByteKey {
    let entries: Vec<String> = heads
        .iter()
        .map(|(peer, heads)| format!("{peer}={heads}"))
        .collect();
    ByteKey::new(entries.join(";").as_bytes())
}

/// The per-peer heads of a want's identity, see [`compose`].
fn parse(identity: &ByteKey) -> BTreeMap<String, String> {
    std::str::from_utf8(identity.as_bytes())
        .expect("an identity is utf-8")
        .split(';')
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            let (peer, heads) = entry
                .split_once('=')
                .expect("an identity entry is peer=heads");
            (peer.to_owned(), heads.to_owned())
        })
        .collect()
}

impl<D, P, N> HiveSync<D, P, N>
where
    D: SqliteDb,
    P: Pull,
    N: Documents,
{
    /// The hive's sync backend over `parts`' database: opens (or reopens) the `wants` okv table
    /// there, so a want and the rows it is recorded beside share transactions. `scope` is
    /// appended to the table's name: the empty scope is the hive's own identity's, and a node
    /// serving another identity of the hive keeps a table of its own. `local` is that identity
    /// (`None` for the hive's own), whose standing our policy asks beside the provider's.
    pub async fn open(
        parts: SqlitePartStore<D>,
        pull: P,
        docs: N,
        local: Option<PeerKey>,
        now_ms: NowMs,
        scope: &str,
    ) -> Res<Self> {
        let wants = WantsTable::new(SqliteOkv::open(&parts, &format!("wants{scope}")).await?);
        Ok(Self {
            inner: Arc::new(Inner {
                parts,
                wants,
                pull,
                docs,
                local,
                now_ms,
                rejected: AtomicU64::new(0),
            }),
        })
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

    /// Whether the local tree already holds the heads a want's `identity` names (see
    /// [`identity_of`]): an advert of heads we hold has nothing to fetch, and a fetch is not done
    /// until we hold them.
    async fn holds<'a>(&self, names: &DocNames, heads: impl Iterator<Item = &'a str>) -> bool {
        let heads: Vec<CommitId> = heads
            .flat_map(|heads| heads.split(','))
            .filter(|head| !head.is_empty())
            .map(|head| {
                let mut bytes = [0u8; 32];
                assert_eq!(head.len(), 64, "a head is 32 bytes of hex");
                for (at, byte) in bytes.iter_mut().enumerate() {
                    *byte =
                        u8::from_str_radix(&head[at * 2..at * 2 + 2], 16).expect("a head is hex");
                }
                CommitId::new(bytes)
            })
            .collect();
        self.inner.pull.holds(names.tree, &heads).await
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
        // Not served is ambiguous: the provider refused (a revocation can land between its replay
        // and our fetch), or our own policy withheld the exchange because our Keyline has not
        // yet heard of the standing it asks of both ends, the race with our keyhive's pull of the
        // grant. Only the first is the provider's answer: it is final for that provider (law 16),
        // and its next notification of the object brings it back. The second is a gap of ours,
        // so it is a retry (the outbox's next provider, then its backoff), which the keyhive
        // pull closes. Our Keyline is asked **before** the pull: asked after, a grant that landed
        // meanwhile would make our own refusal look like the provider's.
        let mut ends = vec![job.provider.clone()];
        ends.extend(self.inner.local.clone());
        let serving = self.inner.docs.serving(&names, &ends).await;
        let pulled = self.inner.pull.pull(&job.provider, names.tree).await;
        tracing::debug!(
            obj = %job.obj,
            provider = %job.provider,
            local = ?self.inner.local,
            serving,
            pulled = ?pulled.as_ref().map_err(|error| format!("{error}")),
            "INSTR hive fetch pulled"
        );
        match pulled {
            Ok(()) => {
                // The provider advertised heads, and a want settles only once we hold them: a
                // pull that served less (its tree lagged its advert) is a failed fetch, retried
                // after a backoff, never a landing that drops the want and with it the only
                // record that the heads exist.
                let advertised = parse(&job.identity);
                eyre::ensure!(
                    self.holds(&names, advertised.values().map(String::as_str))
                        .await,
                    "{} advertised heads of {} that its pull did not bring",
                    job.provider,
                    job.obj
                );
                Ok(Fetched::Durable)
            }
            Err(error) if error.downcast_ref::<NotServed>().is_some() => {
                if serving {
                    tracing::debug!(%error, "a provider refused a want; dropping it for the object");
                    Ok(Fetched::Refused)
                } else {
                    Err(error)
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn refuse(&self, obj: &ObjKey, version: Version, provider: &PeerKey) -> Res<bool> {
        let inner = &self.inner;
        let mut tx = inner.parts.begin().await?;
        let Some(old) = inner.wants.get(&mut tx, obj).await? else {
            return Ok(false);
        };
        if old.version != version || !old.providers.contains(provider) {
            return Ok(false);
        }
        // The provider's heads go with it: a want that still named heads only the refused
        // provider had could never land from the others. That is a new identity, so a new
        // version (no fetch of the object is running: the refused one has just ended), and the
        // last provider's drop is a withdrawal as before.
        let mut heads = parse(&old.identity);
        heads.remove(&provider.to_string());
        if heads.is_empty() {
            inner
                .wants
                .drop_provider(&mut tx, obj, version, provider)
                .await?;
        } else {
            let identity = compose(&heads);
            for remaining in old.providers.iter().filter(|peer| *peer != provider) {
                let advert = Advert::new(remaining.clone(), old.priority, identity.clone());
                inner
                    .wants
                    .record(&mut tx, obj, advert, (inner.now_ms)())
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn land(&self, obj: &ObjKey, version: Version) -> Res<bool> {
        let inner = &self.inner;
        let mut tx = inner.parts.begin().await?;
        let deleted = inner.wants.land(&mut tx, obj, version).await?;
        tx.commit().await?;
        Ok(deleted)
    }
}

/// The `SyncBackend` of one peer's driver: a peer's notifications become wants of the hive (see
/// the [module docs](super)).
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
        // A key that names no document is a peer's malformed input too.
        let Some(names) = inner.docs.by_object(&job.obj) else {
            inner.rejected.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                peer = ?self.peer,
                obj = ?job.obj,
                "rejected a peer's notification of an object that is no document's"
            );
            return Ok(Settle::Done);
        };
        // An advert of heads we hold says nothing new, and recording it would replace (and
        // cancel the fetch of) a want of another peer whose heads we do not hold yet: a relay
        // echoing what it learned from us must not supersede a writer's advert. (A notification
        // with no heads names nothing we could hold: it is always a pull.)
        let heads = String::from_utf8(identity.as_bytes().to_vec()).expect("heads are hex");
        if !heads.is_empty()
            && self
                .sync
                .holds(&names, std::iter::once(heads.as_str()))
                .await
        {
            return Ok(Settle::Done);
        }
        // Every notification is a want, whether or not our own keyhive has made us a member yet:
        // the peer replayed the part to us because, by its Keyline, we may read it, and the pull
        // is authorized by that same Keyline, so a fetch that succeeds proves the grant. Waiting
        // for our own group-part worker adds nothing, and what lands for a document we never
        // read costs disk only (no Document starts on an unreadable one).
        let now_ms = (inner.now_ms)();
        let mut tx = inner.parts.begin().await?;
        // The advert joins the want under its own entry (see [`compose`]) instead of replacing
        // the others', which outbox law 2 would do for any change of identity: the later
        // provider would be the want's only one, and if it cannot serve us the earlier one, who
        // has everything, is never asked. The advertiser's own earlier heads are replaced, so a
        // writer's superseded heads do not pile up. Every present provider is re-recorded under
        // the composed identity: the first record of a changed identity supersedes the row (a
        // new version), the rest union into it, and an unchanged identity writes nothing.
        let old = inner.wants.get(&mut tx, &job.obj).await?;
        let mut advertised = old
            .as_ref()
            .map(|old| parse(&old.identity))
            .unwrap_or_default();
        advertised.insert(self.peer.to_string(), heads);
        let composed = compose(&advertised);
        let (priority, others) = old
            .map(|old| (old.priority, old.providers))
            .unwrap_or_default();
        for provider in others.into_iter().filter(|peer| *peer != self.peer) {
            let advert = Advert::new(provider, priority, composed.clone());
            inner
                .wants
                .record(&mut tx, &job.obj, advert, now_ms)
                .await?;
        }
        let advert = Advert::new(self.peer.clone(), priority, composed);
        inner
            .wants
            .record(&mut tx, &job.obj, advert, now_ms)
            .await?;
        tx.commit().await?;
        Ok(Settle::Done)
    }

    async fn fetch(&self, _job: ObjJob) -> Res<()> {
        unreachable!("record always answers Done: the outbox does the fetching");
    }
}
