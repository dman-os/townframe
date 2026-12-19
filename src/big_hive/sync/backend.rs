//! [`HiveSync`]: the hive's sync backend, and the [`PeerBackend`] each peer connection's driver
//! runs. The mechanism is in the [module docs](super).

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::ObjKey;
use big_automata::PeerKey;
use big_automata::driver::ObjJob;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata::part_store::ObjPayload;
use sedimentree_core::loose_commit::id::CommitId;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use super::NotServed;
use super::Pull;
use super::SyncRefusal;
use crate::translate::DocNames;

/// The hive's registry of documents, as sync needs it: which document a tree object
/// belongs to. Implemented by whatever owns the registry (the Hub).
pub trait Documents {
    /// The names of the document whose tree object is `object`, or `None` if `object` names no
    /// document: a notification of it is a peer's malformed input.
    fn by_object(&self, object: &ObjKey) -> Option<DocNames>;

    /// What **our** Keyline says of `who`'s standing over the document: the state a fetch
    /// classifies a refusal by (old `sync_obj`, `big_repo/backend.rs:168`, which asked our
    /// keyhive the same of the local peer).
    fn entitlement(
        &self,
        names: &DocNames,
        who: &PeerKey,
    ) -> impl Future<Output = Entitlement> + Send;

    /// What our Keyline holds of the document, for the log line of a pull our own policy denied
    /// (old `describe_local_policy_state`, `big_repo/backend.rs:22-82`: "did the defining event
    /// never arrive, or was it received and not applied"): the standing of the provider and of
    /// us, and how many delegations over the document each was ever given.
    fn local_state(
        &self,
        names: &DocNames,
        provider: &PeerKey,
        us: &PeerKey,
    ) -> impl Future<Output = String> + Send;

    /// The document `names` is the hive's from now on, before a tree of it is pulled: the
    /// node's storage policy knows a tree only by the documents the hive holds, so a pull of an
    /// unregistered one would be refused as no access. Idempotent.
    fn register(&self, names: &DocNames) -> impl Future<Output = ()> + Send;

    /// What [`lend`](Self::lend) holds until it is dropped.
    type Lent: Send;

    /// The document `names` is known to the node's storage policy, for one caller's pull of it,
    /// without being the hive's: it is not registered, so a pull that is refused leaves no
    /// trace. A caller's pull ([`HiveSync::sync_doc`]) lends the document for the pull and
    /// [registers](Self::register) it once the pull stored something.
    fn lend(&self, names: &DocNames) -> Self::Lent;
}

/// What our Keyline says of an identity's standing over a document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entitlement {
    /// No delegation to the identity over the document has ever reached our Keyline: the grant
    /// may still be in flight (the race with our keyhive's pull).
    Unknown,
    /// It holds [`serves`](crate::sync::serves)-level standing now.
    Entitled,
    /// It was delegated standing, and holds none now: a processed revocation.
    Revoked,
}

/// Our keyhive's pull of a peer, asked for when a refusal needs the membership view reconciled
/// before it can be classified (old `sync_obj` called `sync_keyhive_with_peer`, `backend.rs:222`).
pub trait Reconcile {
    /// Run a keyhive round with `peer` that began after this call and wait for it; `false` if it
    /// did not complete (the peer is not connected, the round failed).
    fn reconcile(&self, peer: &PeerKey) -> impl Future<Output = bool>;
}

/// A fetch that was not served and that our own state does not call final: it holds the part's
/// cursor and is retried on the driver's backoff ("good old failure and backoff"; old
/// `runtime2` failed the task and `big_sync` rescheduled it).
///
/// Subduction answers three different things as "not served", and says which
/// (`SyncStats::refusal`, restored on the fork's `keyline/refusal-kinds`): **our own policy**
/// denying the request before it discloses anything (our Keyline does not yet give the provider
/// the standing), the peer's `NotFound`, and the peer's `Unauthorized`. Each is mapped as old
/// `native.rs:1480-1500` and `sync_obj` did: the first two are errors, retried, and only the
/// third is classified by our Keyline after a keyhive round.
#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    /// **Our own policy** denied the pull before it disclosed anything: our Keyline does not give
    /// the provider (or our identity) the standing it asks. The race with our keyhive's pull of
    /// the grant; `local_state` says what our Keyline held at the time (the old
    /// `describe_local_policy_state`: which side of the keyhive pipeline is behind).
    #[error("our own policy denied the pull of {obj} from {provider}: {local_state}")]
    LocalPolicy {
        obj: ObjKey,
        provider: PeerKey,
        local_state: String,
    },
    /// The provider does not hold the tree (yet): its part names it before its tree has it.
    #[error("{provider} does not hold {obj}")]
    RemoteNotFound { obj: ObjKey, provider: PeerKey },
    /// Our Keyline has never heard of a delegation to us over the document: admission lag, or
    /// a broken admission pipeline, and not proof of a revocation.
    #[error("{provider} did not serve {obj}, and our Keyline holds no delegation to us yet")]
    Unknown { obj: ObjKey, provider: PeerKey },
    /// Our Keyline grants us access and the pull was not served all the same: a peer that is
    /// behind on our grant, or our policy waiting on the provider's standing. An inconsistency
    /// that a later retry resolves, and that stays visible.
    #[error("{provider} did not serve {obj} though our Keyline grants us access")]
    Entitled { obj: ObjKey, provider: PeerKey },
    /// The reconciliation with the provider did not complete.
    #[error("keyhive reconciliation with {provider} after it did not serve {obj} failed")]
    Unreconciled { obj: ObjKey, provider: PeerKey },
}

/// Why a caller's pull of a document ([`HiveSync::sync_doc`]) did not bring it.
#[derive(Debug)]
pub enum SyncDocFailure {
    /// The peer does not hold the tree.
    NotFound,
    /// The peer refused us.
    Unauthorized,
    /// Our own policy denied the pull before it disclosed anything: our Keyline does not give the
    /// provider the standing. `local_state` is what it holds ([`Documents::local_state`]).
    LocalPolicy { local_state: String },
    /// There is no connection to the peer.
    NotConnected,
    /// The transport failed, or the call timed out.
    Failed(eyre::Report),
}

struct Inner<P, N, R> {
    pull: P,
    docs: N,
    reconcile: R,
    /// The identity the node serves as: whose entitlement a refusal is classified by.
    us: PeerKey,
    /// Notifications rejected for a malformed payload, over the hive's life.
    rejected: AtomicU64,
}

/// The hive's sync backend, shared by every peer connection of a node: [`peer`](Self::peer) is
/// the `SyncBackend` of each connection's driver. Clones share it.
pub struct HiveSync<P, N, R> {
    inner: Arc<Inner<P, N, R>>,
}

impl<P, N, R> Clone for HiveSync<P, N, R> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// What a tree object's payload says to fetch: the sorted **sedimentree** heads the advertiser's
/// tree has, as commit ids. A notification with no payload names none (a pull fetches whatever
/// the peer has).
///
/// A payload whose `heads` is not an array of commit ids is a peer's malformed input, not ours to
/// retry: the `Err` names what is wrong with it, and [`PeerBackend`] rejects the notification
/// at the edge (settles it, so the part's cursor passes it, and counts it).
pub fn heads_of(payload: Option<&ObjPayload>) -> Result<Vec<CommitId>, &'static str> {
    let Some(payload) = payload else {
        return Ok(vec![]);
    };
    let heads = payload
        .get("heads")
        .and_then(|heads| heads.as_array())
        .ok_or("a tree payload has no heads array")?;
    let mut ids = heads
        .iter()
        .map(|head| {
            let head = head.as_str().ok_or("a tree head is not a string")?;
            if head.len() != 64 || !head.is_ascii() {
                return Err("a tree head is not a commit id");
            }
            let mut bytes = [0u8; 32];
            for (at, byte) in bytes.iter_mut().enumerate() {
                *byte = u8::from_str_radix(&head[at * 2..at * 2 + 2], 16)
                    .map_err(|_| "a tree head is not a commit id")?;
            }
            Ok(CommitId::new(bytes))
        })
        .collect::<Result<Vec<_>, _>>()?;
    ids.sort();
    ids.dedup();
    Ok(ids)
}

impl<P, N, R> HiveSync<P, N, R>
where
    P: Pull,
    N: Documents,
    R: Reconcile,
{
    /// The hive's sync backend of the node that serves as `us`, whose entitlement a refusal is
    /// classified by.
    pub fn new(pull: P, docs: N, reconcile: R, us: PeerKey) -> Self {
        Self {
            inner: Arc::new(Inner {
                pull,
                docs,
                reconcile,
                us,
                rejected: AtomicU64::new(0),
            }),
        }
    }

    /// How many peer notifications were rejected for a malformed payload since this hive's sync
    /// opened: each was settled (its part's cursor passed it) and fetched nowhere.
    pub fn rejected_payloads(&self) -> u64 {
        self.inner.rejected.load(Ordering::Relaxed)
    }

    /// Pull the tree of `names` from `provider` on a caller's behalf (the API's pull, which
    /// shares the pull of a fetch, not a pipeline) and say why it did not bring it. No head is
    /// checked: a caller asked for whatever the provider holds. The refusal kinds are the old
    /// `SyncDocError`'s (`runtime2/handle.rs:399`, `hub.rs:1741-1779`): our own policy's denial,
    /// the peer's `NotFound` and the peer's `Unauthorized`, with no keyhive round and no
    /// classification: the caller decides what to do with them.
    ///
    /// Overlap with a driver's fetch of the same tree from the same peer is safe, and is not
    /// serialized: see the [module docs](super), "Concurrent pulls of one tree".
    pub async fn sync_doc(
        &self,
        provider: &PeerKey,
        names: &DocNames,
    ) -> Result<(), SyncDocFailure> {
        let inner = &self.inner;
        // The pull stores the tree through a policy that knows a tree only by the documents the
        // hive holds, so the document is lent to it for the pull and registered after: a pull
        // that is refused (a stranger's ask, whether the document exists or not) leaves no row.
        // A registry that missed the tree as it arrived is caught up by the caller's wait on the
        // Document (`Hub::settled` reads where the tree stands).
        let lent = inner.docs.lend(names);
        let pulled = inner.pull.pull(provider, names.tree).await;
        let error = match pulled {
            Ok(()) => {
                inner.docs.register(names).await;
                return Ok(());
            }
            Err(error) => error,
        };
        drop(lent);
        if let Some(not_served) = error.downcast_ref::<NotServed>() {
            return Err(match not_served.why {
                SyncRefusal::RemoteNotFound => SyncDocFailure::NotFound,
                SyncRefusal::RemoteUnauthorized => SyncDocFailure::Unauthorized,
                SyncRefusal::LocalPolicy => SyncDocFailure::LocalPolicy {
                    local_state: inner.docs.local_state(names, provider, &inner.us).await,
                },
            });
        }
        if error.downcast_ref::<super::NoConnection>().is_some() {
            return Err(SyncDocFailure::NotConnected);
        }
        Err(SyncDocFailure::Failed(error))
    }

    /// The `SyncBackend` of the driver that pulls from `peer`.
    pub fn peer(&self, peer: PeerKey) -> PeerBackend<P, N, R> {
        PeerBackend {
            sync: self.clone(),
            peer,
        }
    }
}

/// The `SyncBackend` of one peer's driver: a peer's notifications of a tree object are fetches of
/// its tree (see the [module docs](super)).
pub struct PeerBackend<P, N, R> {
    sync: HiveSync<P, N, R>,
    peer: PeerKey,
}

impl<P, N, R> PeerBackend<P, N, R>
where
    P: Pull,
    N: Documents,
    R: Reconcile,
{
    /// What `job` asks to fetch, or `None` after rejecting it: a payload that is not a tree's
    /// heads, or an object that is no document's, is the peer's malformed input (counted, and
    /// logged with the peer and the object).
    fn parse(&self, job: &ObjJob) -> Option<(DocNames, Vec<CommitId>)> {
        let inner = &self.sync.inner;
        let reject = |reason: &str| {
            inner.rejected.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                peer = ?self.peer,
                obj = ?job.obj,
                parts = ?job.add,
                reason,
                "rejected a peer's malformed tree notification"
            );
        };
        let heads = match heads_of(job.payload.as_ref()) {
            Ok(heads) => heads,
            Err(reason) => {
                reject(reason);
                return None;
            }
        };
        let Some(names) = inner.docs.by_object(&job.obj) else {
            reject("an object that is no document's");
            return None;
        };
        Some((names, heads))
    }
}

impl<P, N, R> SyncBackend for PeerBackend<P, N, R>
where
    P: Pull,
    N: Documents,
    R: Reconcile,
{
    /// Short, and reads no bytes of the peer: `Done` for what needs no fetch, `Fetch` for the
    /// rest, so the part's cursor passes a notification only once its fetch has finished (old
    /// `sync_obj`'s place in `big_sync`, `big_repo/backend.rs:99`).
    async fn record(&self, job: ObjJob) -> Res<Settle> {
        if job.add.is_empty() {
            // A removal moves nothing, and a membership is not ours to change.
            if job.remove.is_empty() {
                // A job with neither adds nor removes is a *route-only* job: the machine builds
                // one only from an object route of ours (`ObjectJobs::build` yields a job when a
                // want of a part or the object's content route exists, and every part want is an
                // add or a remove). A content want is made by `ObjectJobs::want_content`, which
                // `PeerDriver::apply_round` calls only for an event whose target id resolves, in
                // *our own* route table, to a `Route::Object`. The hive adds parts only
                // (`Content::attach` sends `RouteUpdate { added_parts }`, and `Network::add_route`
                // is a no-op), so no such route exists, and the peer cannot make one: it names
                // targets by ids we registered, and an id of ours that is a part route is a part
                // event. A payload-only change, a re-stamp (same payload, new revision) and a
                // malformed replay all arrive as `Changed` events on the part route, hence as
                // an add (a payload that is malformed is rejected below). So this is an
                // invariant of the hive, not a peer's input; the day the hive opens object
                // routes, this is where their content wants are handled.
                unimplemented!("content jobs: the hive opens no object routes yet");
            }
            return Ok(Settle::Done);
        }
        // A malformed notification is settled here, not failed, because a failed call holds the
        // part's cursor and the peer's next replay would send the same entry again, wedging
        // every entry behind it.
        let Some((names, heads)) = self.parse(&job) else {
            return Ok(Settle::Done);
        };
        // The head-equality shortcut (old `sync_obj`, `backend.rs:121`): an advert of heads we
        // already hold says nothing new. Held means stored (an indexed lookup of the commits and
        // fragment heads, where a reference is not a hold): applying what is stored is the Hub's
        // catch-up, which is durable, so it is not part of "fetched". An advert with no heads
        // names nothing we could hold: it is always a pull.
        //
        // No materialization condition. Old `sync_obj` skipped only when the document was also
        // `MaterializationState::Materialized` (`big_repo/backend.rs:125-140`, with a comment
        // that equal heads "only prove logical convergence"), but that state is about
        // *decryption* (`runtime2/mod.rs:177-188`: Pending is "not decryptable",
        // PartiallyMaterialized "some branches undecryptable"), not about missing blobs. Heads
        // are computed from the stored graph (commits and fragments, with their blobs), so equal
        // sedimentree heads that we hold are the same minimized tree: minimization only ever
        // makes heads unequal. The gate was a workaround, because re-running the sync made the
        // old doc worker reconsider its blocked refs; here a parked Document wakes on a tree
        // change or an epoch move instead (Hub law 4).
        if !heads.is_empty() && self.sync.inner.pull.holds(names.tree, &heads).await {
            return Ok(Settle::Done);
        }
        Ok(Settle::Fetch)
    }

    /// Pull the tree from the peer, and fail if it did not bring what the peer advertised. An
    /// `Err` holds the notification's cursor and is retried on the driver's backoff; `Ok`
    /// settles it. May be long; cancel-safe (the pull is) and idempotent.
    ///
    /// 1. **The pull.** Subduction checks the node's own policy (our Keyline's standing of the
    ///    provider) *before* it sends the document id or its inventory, so a pull that our own
    ///    Keyline is not ready for discloses and fetches nothing: that is the short-circuit, and
    ///    it is not a second gate of the hive's. It answers "not served" for that, for the
    ///    peer's `NotFound` and for the peer's `Unauthorized` alike, and says which
    ///    (`SyncStats::refusal`): our own policy's denial is a [`Refusal::LocalPolicy`] error
    ///    (retry, with a log line of what our Keyline holds), `NotFound` is a
    ///    [`Refusal::RemoteNotFound`] error (retry).
    /// 2. **The peer's `Unauthorized`** is classified as old `sync_obj` classified it
    ///    (`big_repo/backend.rs:168-290`): reconcile keyhive with the provider
    ///    ([`Reconcile`]; our grant may be in its admission log, or its grant of the provider in
    ///    ours), then ask our Keyline of our own standing: [`Entitlement::Revoked`] is a
    ///    revocation we processed, and the refusal is final for this notification (the provider's
    ///    next notification of the object brings the fetch back), so it settles; anything else
    ///    ([`Refusal`]) fails and is retried on the backoff, by which time the race has resolved
    ///    and the delegation has landed ("good old failure and backoff").
    /// 3. **A transport error or a timeout** is an `Err`, retried.
    /// 4. A pull that served less than the advert named (its tree lagged its part) is a failed
    ///    fetch: settling it would drop the only record that the heads exist.
    async fn fetch(&self, job: ObjJob) -> Res<()> {
        let inner = &self.sync.inner;
        // (a notification `record` accepted: the same payload, and a registry that has not
        // forgotten the document since; a registry that did is the peer's malformed input too)
        let Some((names, heads)) = self.parse(&job) else {
            return Ok(());
        };
        inner.docs.register(&names).await;
        match inner.pull.pull(&self.peer, names.tree).await {
            Ok(()) => {
                eyre::ensure!(
                    heads.is_empty() || inner.pull.holds(names.tree, &heads).await,
                    "{} advertised heads of {} that its pull did not bring",
                    self.peer,
                    job.obj
                );
                Ok(())
            }
            Err(error) => {
                let Some(not_served) = error.downcast_ref::<NotServed>() else {
                    return Err(error);
                };
                let obj = job.obj;
                let provider = self.peer.clone();
                match not_served.why {
                    SyncRefusal::LocalPolicy => {
                        let local_state =
                            inner.docs.local_state(&names, &self.peer, &inner.us).await;
                        tracing::warn!(
                            %provider, %obj, %local_state,
                            "our own policy denied a pull; retrying"
                        );
                        return Err(Refusal::LocalPolicy {
                            obj,
                            provider,
                            local_state,
                        }
                        .into());
                    }
                    SyncRefusal::RemoteNotFound => {
                        return Err(Refusal::RemoteNotFound { obj, provider }.into());
                    }
                    SyncRefusal::RemoteUnauthorized => {}
                }
                if !inner.reconcile.reconcile(&self.peer).await {
                    return Err(Refusal::Unreconciled { obj, provider }.into());
                }
                match inner.docs.entitlement(&names, &inner.us).await {
                    Entitlement::Revoked => {
                        tracing::debug!(%error, "a provider refused a fetch we are revoked from; settling it");
                        Ok(())
                    }
                    Entitlement::Unknown => Err(Refusal::Unknown { obj, provider }.into()),
                    Entitlement::Entitled => Err(Refusal::Entitled { obj, provider }.into()),
                }
            }
        }
    }
}
