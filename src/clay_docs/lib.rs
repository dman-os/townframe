//! The document data layer (ADR 015 §4). Three layers with different runtime shapes:
//! [`DocumentService`] is the shared host service (sparse cache, refresh deduplication,
//! retention, optimistic transactions, permissioned delivery); [`DocumentAccess`] is a
//! context's authorized mirror entry point; `Facet<T>` is the typed authoring surface.
//! Contribution collections (Settings sections, root mounts) are a deliberately separate
//! mechanism in `clay_host`: they share the reactive-read shape but have registration and
//! disposal semantics instead of optimistic persistence or source cursors.
//!
//! Source cursors and cache policy remain host-owned. Native wrappers use these data values
//! and handles; the WIT resources in `clay_guest_session` map the same watch/selection/mutation
//! protocol without transporting callbacks or renderer state.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use clay_collection::Change;
use clay_collection::Ledger;
use clay_collection::OperationId;
use clay_collection::Overlay;
use clay_collection::OverlayWait;
use clay_collection::Replica;
use clay_collection::RowEvidence;
use clay_collection::Version;
use clay_collection::WriteOutcome;
use clay_host::AccessError;
use clay_host::Host;
use clay_host::Instance;
use clay_store::BatchOp;
use clay_store::OrderedStore;
use clay_store::StoreError;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::sync::watch;

// ── Types: wire vocabulary, public handles, then private state records ───────

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FacetRoute {
    pub document: String,
    pub branch: String,
    pub tag: String,
    pub key_id: String,
}

impl FacetRoute {
    /// The durable source key: the four fields in declaration order, each as a big-endian
    /// `u32` byte length followed by its UTF-8 bytes. Length-prefixing is unambiguous for any
    /// field content (no separator byte can occur inside a field) and deterministic, unlike a
    /// self-describing format whose encoding could drift between versions; the byte order also
    /// groups a document's routes contiguously.
    fn encode(&self) -> Vec<u8> {
        let fields = [&self.document, &self.branch, &self.tag, &self.key_id];
        let mut key = Vec::with_capacity(fields.iter().map(|field| 4 + field.len()).sum());
        for field in fields {
            let length = u32::try_from(field.len()).expect("a route field fits in u32");
            key.extend_from_slice(&length.to_be_bytes());
            key.extend_from_slice(field.as_bytes());
        }
        key
    }

    /// Inverse of [`Self::encode`]. Only this service writes the store, so a malformed key is
    /// corruption, not input.
    fn decode(mut key: &[u8]) -> Self {
        let mut field = || {
            let (length, rest) = key.split_first_chunk::<4>().expect("truncated route key");
            let length = u32::from_be_bytes(*length) as usize;
            let (field, rest) = rest.split_at_checked(length).expect("truncated route key");
            key = rest;
            String::from_utf8(field.to_vec()).expect("route fields are UTF-8")
        };
        let route = Self {
            document: field(),
            branch: field(),
            tag: field(),
            key_id: field(),
        };
        assert!(key.is_empty(), "trailing bytes in route key");
        route
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FacetSelection {
    Tags(BTreeSet<String>),
    Keys(BTreeSet<(String, String)>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchSelection {
    pub documents: BTreeSet<String>,
    pub branch: String,
    pub facets: FacetSelection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FacetValue<T = Value> {
    /// Not yet hydrated locally. Distinct from `Absent` so an uncached facet is never mistaken
    /// for a nonexistent one (transcript:322).
    Loading,
    /// Known absent after a successful read.
    Absent,
    Present(T),
}

/// Freshness evidence for a facet value (ADR 014 §4). A pending refresh never hides an existing
/// local value; `Refreshing` is evidence, not a loading state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Freshness {
    /// Served from the retained local projection with no refresh in flight.
    Cached,
    /// A targeted refresh for this watch's current selection is in flight.
    Refreshing,
    /// The projection matches the last authoritative read.
    Current,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentSnapshot {
    pub revision: u64,
    pub facets: BTreeMap<FacetRoute, FacetValue>,
    pub pending: BTreeSet<u64>,
    pub freshness: Freshness,
    pub revoked: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FacetMutation {
    Write(Value),
    Create(Value),
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum OperationError {
    #[error("operation rejected: {message}")]
    Rejected { message: String },
    #[error("transport failure (outcome unknown: {outcome_unknown}): {message}")]
    Transport {
        message: String,
        outcome_unknown: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationStatus {
    LocallyApplied,
    Accepted,
    RolledBack(OperationError),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationReceipt {
    pub id: u64,
    pub revision: u64,
    pub status: OperationStatus,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DocumentError {
    #[error(transparent)]
    Access(#[from] AccessError),
    #[error("subscription continuation is invalid; reread the current snapshot")]
    SubscriptionLagged,
}

/// One facet access right inside a [`DocumentGrant`]. `tag` is the facet's datum NSID; when
/// `key_id` is set the right covers that tag+id only, otherwise any facet with the tag. It never
/// names the plug or document that holds the facet: the grant already fixes the document, and
/// configuration picks which one that is (ADR 028 §4).
#[derive(Clone, Debug, Default)]
pub struct FacetAccess {
    pub tag: String,
    pub key_id: Option<String>,
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub delete: bool,
}

/// Resolved, host-approved document grants. Owner configuration resolution precedes issuance;
/// normal document predicate evaluation will likewise precede issuance in the core adapter.
pub struct DocumentGrant {
    pub document: String,
    pub branch: String,
    pub facets: Vec<FacetAccess>,
}

#[derive(Clone)]
pub struct DocumentService {
    inner: Arc<Mutex<State>>,
}

#[derive(Clone)]
pub struct DocumentAccess {
    service: DocumentService,
    host: Host,
    instance: Instance,
    authority: Arc<Authority>,
}

/// A document binding can be delivered through another granted service; knowing an ID alone
/// does not construct it. This convenience uses the same multi-document watch protocol.
#[derive(Clone)]
pub struct DocumentRef {
    access: DocumentAccess,
    document: String,
    branch: String,
}

#[derive(Clone)]
pub struct DocumentWatch {
    lease: Arc<WatchLease>,
}

#[derive(Clone)]
pub struct Facet<T> {
    pub watch: DocumentWatch,
    access: DocumentAccess,
    route: FacetRoute,
    marker: std::marker::PhantomData<T>,
}

#[derive(Clone)]
pub struct Operation {
    service: DocumentService,
    updates: watch::Receiver<OperationReceipt>,
}

/// Privileged mock controls are deliberately absent from MicroContext and DocumentAccess.
#[derive(Clone)]
pub struct MockDocuments {
    service: DocumentService,
}

struct Authority {
    documents: BTreeMap<(String, String), Vec<FacetAccess>>,
    revoked: AtomicBool,
}

struct WatchLease {
    service: DocumentService,
    id: u64,
    access: DocumentAccess,
}

struct State {
    next: u64,
    clock: u64,
    capacity: usize,
    source: BTreeMap<FacetRoute, Value>,
    /// Set by [`DocumentService::durable`]: every change to `source` is queued here, in order,
    /// for the persist future to apply to the store.
    persist: Persistence,
    /// How many source changes have been queued for persistence so far.
    queued: u64,
    /// How many of them the persist future has applied to the store; `None` when volatile.
    applied: Option<watch::Receiver<u64>>,
    // Mock FacetSet lookup: selected document/tag routes, including removal tombstones.
    membership: BTreeMap<(String, String, String), BTreeSet<String>>,
    /// Which `(document, branch)` configuration picked for each config binding name.
    config_documents: BTreeMap<String, (String, String)>,
    cache: BTreeMap<FacetRoute, CacheEntry>,
    replica: Replica<FacetRoute, Value>,
    ledger: Ledger<FacetRoute, Value>,
    watches: BTreeMap<u64, WatchRecord>,
    pending: BTreeMap<u64, PendingMutation>,
    reads: Vec<FacetRoute>,
    hold_refresh: bool,
    requests: BTreeMap<FacetRoute, BTreeMap<u64, u64>>,
}

enum Persistence {
    /// [`DocumentService::new`]: the source lives in memory only.
    Volatile,
    Open(mpsc::UnboundedSender<(FacetRoute, Option<Value>)>),
    /// The sender is dropped, so the persist future ends once it has drained the queue. A source
    /// write after this point would be silently lost, so it panics instead.
    Closed,
}

struct CacheEntry {
    touched: u64,
}

struct WatchRecord {
    authority: Arc<Authority>,
    selection: WatchSelection,
    generation: u64,
    minimum_revision: u64,
    updates: watch::Sender<DocumentSnapshot>,
}

struct PendingMutation {
    route: FacetRoute,
    mutation: FacetMutation,
    /// Set for a mutation of a [`DocumentService::durable`] service: the source already holds
    /// its value, queued as this source change, and the persist future completes the operation
    /// once the store has applied that many changes. `None` while volatile, where only
    /// [`MockDocuments::complete`]/[`MockDocuments::settle`] complete an operation.
    stored_at: Option<u64>,
    updates: watch::Sender<OperationReceipt>,
}

#[derive(Clone, Copy)]
enum Right {
    Read,
    Write,
    Create,
    Delete,
}

// ── Public API: the document protocol surfaces ───────────────────────────────

impl DocumentService {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(State {
                next: 0,
                clock: 0,
                capacity,
                source: BTreeMap::new(),
                persist: Persistence::Volatile,
                queued: 0,
                applied: None,
                membership: BTreeMap::new(),
                config_documents: BTreeMap::new(),
                cache: BTreeMap::new(),
                replica: Replica::new(1),
                ledger: Ledger::new(),
                watches: BTreeMap::new(),
                pending: BTreeMap::new(),
                reads: Vec::new(),
                hold_refresh: false,
                requests: BTreeMap::new(),
            })),
        }
    }

    /// A service whose mock source is backed by `store`: the stored documents are loaded now,
    /// and every later source change is written back by the returned future, which the caller
    /// must drive (alongside the rest of the composition) for as long as the service lives.
    ///
    /// Changes are queued in the order the source applied them and the future applies whatever
    /// has queued up as one atomic batch, so the store never reflects a prefix of a pair of
    /// changes that happened under one lock hold. Only the source is persisted; cache, watches,
    /// pending operations, membership routes' bindings and config owners are rebuilt per boot.
    /// There is no remote to accept or reject a write here, so a mutation's operation stays
    /// pending exactly until its change has been applied to the store, and then completes
    /// accepted: local persistence is acceptance. (A volatile service leaves operations to
    /// [`MockDocuments::settle`]/[`MockDocuments::complete`].)
    /// A store failure while writing panics: the source is a stand-in for the node, and a
    /// silently dropped write would only surface later as lost documents. Failures to read the
    /// store at construction are returned.
    pub async fn durable<St: OrderedStore + 'static>(
        store: Arc<St>,
        capacity: usize,
    ) -> Result<(Self, impl Future<Output = ()> + use<St>), StoreError> {
        let service = Self::new(capacity);
        let (sender, mut queue) = mpsc::unbounded_channel::<(FacetRoute, Option<Value>)>();
        let (applied_sender, applied) = watch::channel(0_u64);
        let stored = store.scan_prefix(b"").await?;
        {
            let mut state = service.inner.lock().unwrap();
            for (key, bytes) in stored {
                let route = FacetRoute::decode(&key);
                let value = serde_json::from_slice(&bytes)
                    .expect("the document store holds only JSON values this service wrote");
                // Routes feed the mock FacetSet lookup, so a loaded route must be noted
                // exactly as `seed` and `external_change` note theirs.
                state.note_route(&route);
                state.source.insert(route, value);
            }
            state.persist = Persistence::Open(sender);
            state.applied = Some(applied);
        }
        // Weak: the persist future must not keep the state (and so the queue's sender) alive.
        let state = Arc::downgrade(&service.inner);
        let persist = async move {
            let mut applied_count = 0_u64;
            while let Some(first) = queue.recv().await {
                let mut batch = Vec::new();
                let mut next = Some(first);
                while let Some((route, value)) = next {
                    let key = route.encode();
                    batch.push(match value {
                        Some(value) => BatchOp::Put(
                            key,
                            serde_json::to_vec(&value).expect("a JSON value serializes"),
                        ),
                        None => BatchOp::Delete(key),
                    });
                    next = queue.try_recv().ok();
                    applied_count += 1;
                }
                store
                    .apply(batch)
                    .await
                    .unwrap_or_else(|error| panic!("persisting the mock document source: {error}"));
                // Complete the operations the batch made durable before waking `persisted()`
                // waiters, so whoever it releases already sees them settled.
                if let Some(state) = state.upgrade() {
                    state.lock().unwrap().complete_stored(applied_count);
                }
                applied_sender.send_replace(applied_count);
            }
        };
        Ok((service, persist))
    }

    /// Resolves once every source change made before this call has been applied to the store
    /// (immediately for a volatile service). Orderly shutdown drains the queue by itself, but a
    /// browser page reload never runs it, so a caller whose write must survive a reload awaits
    /// this before it lets the user proceed. The future needs the persist future to be driven.
    pub fn persisted(&self) -> impl Future<Output = ()> + use<> {
        let (target, applied) = {
            let state = self.inner.lock().unwrap();
            (state.queued, state.applied.clone())
        };
        async move {
            if let Some(mut applied) = applied {
                applied
                    .wait_for(|count| *count >= target)
                    .await
                    .expect("the persist future drains the queue before it ends");
            }
        }
    }

    /// Ends persistence for a [`Self::durable`] service: the persist future writes everything
    /// already queued and then completes. Every later source change panics, so call this only
    /// once nothing can change documents anymore (after every micro has closed). A no-op on a
    /// volatile service.
    pub fn close_persistence(&self) {
        let mut state = self.inner.lock().unwrap();
        if matches!(state.persist, Persistence::Open(_)) {
            state.persist = Persistence::Closed;
        }
    }

    /// Grants the configuration document that configuration picked for `binding`, with the
    /// manifest's facet ACL. A manifest request names facets by tag and never the plug or
    /// document that holds them (ADR 028 §4), so no ACL entry may carry an owner: the one
    /// document is whatever `binding` was bound to. The composition root supplies
    /// already-approved ACLs; tag validation remains the loader's responsibility, not a second
    /// ACL model.
    pub fn grant_config(
        &self,
        host: &Host,
        instance: &Instance,
        binding: &str,
        acl: Vec<FacetAccess>,
    ) -> Result<DocumentRef, AccessError> {
        host.check(instance)?;
        let (document, branch) = self
            .inner
            .lock()
            .unwrap()
            .config_documents
            .get(binding)
            .cloned()
            .expect("approved config binding has no document");
        let access = self.grant_documents(
            host,
            instance,
            vec![DocumentGrant {
                document: document.clone(),
                branch: branch.clone(),
                facets: acl,
            }],
        )?;
        access.document(document, branch)
    }

    pub fn mock_documents(&self) -> MockDocuments {
        MockDocuments {
            service: self.clone(),
        }
    }
    pub fn grant_documents(
        &self,
        host: &Host,
        instance: &Instance,
        grants: Vec<DocumentGrant>,
    ) -> Result<DocumentAccess, AccessError> {
        host.check(instance)?;
        let mut documents: BTreeMap<_, Vec<_>> = BTreeMap::new();
        for grant in grants {
            documents
                .entry((grant.document, grant.branch))
                .or_default()
                .extend(grant.facets);
        }
        let authority = Arc::new(Authority {
            documents,
            revoked: AtomicBool::new(false),
        });
        let weak = Arc::downgrade(&self.inner);
        let cleanup = Arc::clone(&authority);
        host.own(
            instance,
            Box::new(move || {
                cleanup.revoked.store(true, Ordering::Release);
                if let Some(service) = weak.upgrade() {
                    let mut state = service.lock().unwrap();
                    let ids = state
                        .watches
                        .iter()
                        .filter(|(_, record)| Arc::ptr_eq(&record.authority, &cleanup))
                        .map(|(id, _)| *id)
                        .collect::<Vec<_>>();
                    for id in ids {
                        state.release_watch(id, /*revoked*/ true);
                    }
                }
            }),
        )?;
        Ok(DocumentAccess {
            service: self.clone(),
            host: host.clone(),
            instance: instance.clone(),
            authority,
        })
    }
}

impl DocumentAccess {
    fn check(&self) -> Result<(), AccessError> {
        self.host.check(&self.instance)?;
        if self.authority.revoked.load(Ordering::Acquire) {
            Err(AccessError::Revoked)
        } else {
            Ok(())
        }
    }

    pub fn watch(&self, selection: WatchSelection) -> Result<DocumentWatch, AccessError> {
        self.check()?;
        self.authority.validate(&selection)?;
        let mut state = self.service.inner.lock().unwrap();
        self.check()?;
        state.next += 1;
        let id = state.next;
        let (updates, _) = watch::channel(DocumentSnapshot {
            revision: 0,
            facets: BTreeMap::new(),
            pending: BTreeSet::new(),
            freshness: Freshness::Cached,
            revoked: false,
        });
        assert!(
            state
                .watches
                .insert(
                    id,
                    WatchRecord {
                        authority: Arc::clone(&self.authority),
                        selection,
                        generation: 0,
                        minimum_revision: 0,
                        updates
                    }
                )
                .is_none()
        );
        state.refresh_watch(id);
        Ok(DocumentWatch {
            lease: Arc::new(WatchLease {
                service: self.service.clone(),
                id,
                access: self.clone(),
            }),
        })
    }

    pub fn mutate(
        &self,
        route: FacetRoute,
        mutation: FacetMutation,
    ) -> Result<Operation, AccessError> {
        self.check()?;
        let right = match &mutation {
            FacetMutation::Write(_) => Right::Write,
            FacetMutation::Create(_) => Right::Create,
            FacetMutation::Delete => Right::Delete,
        };
        if !self.authority.allows(&route, right) {
            return Err(AccessError::Denied);
        }
        let mut state = self.service.inner.lock().unwrap();
        self.check()?;
        // Seed this route's base before overlaying a write. Never hydrate unrelated facets.
        if !state.cache.contains_key(&route) {
            state.hydrate(&route);
        }
        state.next += 1;
        let id = state.next;
        let value = match &mutation {
            FacetMutation::Write(value) | FacetMutation::Create(value) => Some(value.clone()),
            FacetMutation::Delete => None,
        };
        // A durable service has no remote to accept or reject a write, so reaching the local
        // store is acceptance: the change goes into the source (and the persist queue) now,
        // the overlay stays until the persist future has applied it, and that same point
        // completes the operation with `Ok` (see `complete_stored`). A volatile service leaves
        // the operation pending for a test to settle.
        let stored_at = if matches!(state.persist, Persistence::Volatile) {
            None
        } else {
            state.write_source(route.clone(), value.clone());
            Some(state.queued)
        };
        assert!(
            state.ledger.get(OperationId(id)).is_none(),
            "duplicate operation"
        );
        state.ledger.put(Overlay {
            id: OperationId(id),
            key: route.clone(),
            value,
            writer: self.instance.scope_id(),
            wait: OverlayWait::Outcome,
        });
        state.note_route(&route);
        let (updates, receipt) = watch::channel(OperationReceipt {
            id,
            revision: 0,
            status: OperationStatus::LocallyApplied,
        });
        assert!(
            state
                .pending
                .insert(
                    id,
                    PendingMutation {
                        route,
                        mutation,
                        stored_at,
                        updates
                    }
                )
                .is_none()
        );
        state.publish();
        Ok(Operation {
            service: self.service.clone(),
            updates: receipt,
        })
    }

    pub fn document(&self, document: String, branch: String) -> Result<DocumentRef, AccessError> {
        self.check()?;
        if !self
            .authority
            .documents
            .contains_key(&(document.clone(), branch.clone()))
        {
            return Err(AccessError::Denied);
        }
        Ok(DocumentRef {
            access: self.clone(),
            document,
            branch,
        })
    }
}

impl DocumentRef {
    pub fn document_id(&self) -> &str {
        &self.document
    }

    pub fn branch(&self) -> &str {
        &self.branch
    }

    pub fn access(&self) -> DocumentAccess {
        self.access.clone()
    }

    pub fn mutate(
        &self,
        tag: String,
        key_id: String,
        mutation: FacetMutation,
    ) -> Result<Operation, AccessError> {
        self.access.mutate(
            FacetRoute {
                document: self.document.clone(),
                branch: self.branch.clone(),
                tag,
                key_id,
            },
            mutation,
        )
    }
    pub fn facet<T: serde::de::DeserializeOwned + serde::Serialize>(
        &self,
        tag: String,
        key_id: String,
    ) -> Result<Facet<T>, AccessError> {
        let route = FacetRoute {
            document: self.document.clone(),
            branch: self.branch.clone(),
            tag,
            key_id,
        };
        let watch = self.access.watch(WatchSelection {
            documents: [route.document.clone()].into(),
            branch: route.branch.clone(),
            facets: FacetSelection::Keys([(route.tag.clone(), route.key_id.clone())].into()),
        })?;
        Ok(Facet {
            watch,
            access: self.access.clone(),
            route,
            marker: std::marker::PhantomData,
        })
    }
}

impl<T: serde::de::DeserializeOwned + serde::Serialize> Facet<T> {
    /// Decoded availability state of this facet in `snapshot`: distinguishes `Loading`
    /// (not yet hydrated locally) from `Absent` (known absent after hydration) and
    /// `Present(T)` (ADR 015 §4, §Boundary correction).
    pub fn state(&self, snapshot: &DocumentSnapshot) -> FacetValue<T> {
        match snapshot.facets.get(&self.route) {
            Some(FacetValue::Present(value)) => FacetValue::Present(
                serde_json::from_value(value.clone())
                    .expect("configuration facet violates its declared value shape"),
            ),
            Some(FacetValue::Absent) => FacetValue::Absent,
            Some(FacetValue::Loading) | None => FacetValue::Loading,
        }
    }

    pub fn value(&self, snapshot: &DocumentSnapshot) -> Option<T> {
        match self.state(snapshot) {
            FacetValue::Present(value) => Some(value),
            FacetValue::Loading | FacetValue::Absent => None,
        }
    }
    pub fn write(&self, value: T) -> Result<Operation, AccessError> {
        self.access.mutate(
            self.route.clone(),
            FacetMutation::Write(
                serde_json::to_value(value).expect("facet value must serialize to JSON"),
            ),
        )
    }
}

impl DocumentWatch {
    pub fn current(&self) -> Result<DocumentSnapshot, AccessError> {
        self.lease.access.check()?;
        let state = self.lease.service.inner.lock().unwrap();
        self.lease.access.check()?;
        let record = state
            .watches
            .get(&self.lease.id)
            .ok_or(AccessError::Revoked)?;
        Ok(record.updates.borrow().clone())
    }
    pub async fn next(&self, after_revision: u64) -> Result<DocumentSnapshot, DocumentError> {
        let mut updates = self.subscribe()?;
        loop {
            {
                let state = self.lease.service.inner.lock().unwrap();
                self.lease.access.check()?;
                let record = state
                    .watches
                    .get(&self.lease.id)
                    .ok_or(AccessError::Revoked)?;
                let snapshot = record.updates.borrow();
                if after_revision < record.minimum_revision || after_revision > snapshot.revision {
                    return Err(DocumentError::SubscriptionLagged);
                }
                if snapshot.revision > after_revision {
                    return Ok(snapshot.clone());
                }
            }
            updates.changed().await.map_err(|_| AccessError::Revoked)?;
        }
    }

    pub fn subscribe(&self) -> Result<watch::Receiver<DocumentSnapshot>, AccessError> {
        self.lease.access.check()?;
        let state = self.lease.service.inner.lock().unwrap();
        self.lease.access.check()?;
        Ok(state
            .watches
            .get(&self.lease.id)
            .ok_or(AccessError::Revoked)?
            .updates
            .subscribe())
    }
    /// Targeted read of one authorized route through this watch's mirror: hydrates exactly that
    /// route (never a whole-map clone) and returns the mirror's current view of it.
    pub fn read(&self, route: &FacetRoute) -> Result<FacetValue, AccessError> {
        self.lease.access.check()?;
        let mut state = self.lease.service.inner.lock().unwrap();
        self.lease.access.check()?;
        let record = state
            .watches
            .get(&self.lease.id)
            .ok_or(AccessError::Revoked)?;
        if !record.contains(route) {
            return Err(AccessError::Denied);
        }
        if !state.cache.contains_key(route) {
            state.hydrate(route);
            state.publish();
        }
        Ok(state
            .watches
            .get(&self.lease.id)
            .and_then(|record| record.updates.borrow().facets.get(route).cloned())
            .unwrap_or(FacetValue::Absent))
    }
    /// Request a targeted refresh of this watch's retained selection. The returned snapshot is
    /// the post-request view; a pending refresh shows up as `Freshness::Refreshing`, never as a
    /// missing value (ADR 014 §4).
    pub fn refresh(&self) -> Result<DocumentSnapshot, AccessError> {
        self.lease.access.check()?;
        let mut state = self.lease.service.inner.lock().unwrap();
        self.lease.access.check()?;
        if !state.watches.contains_key(&self.lease.id) {
            return Err(AccessError::Revoked);
        }
        state.refresh_watch(self.lease.id);
        Ok(state
            .watches
            .get(&self.lease.id)
            .ok_or(AccessError::Revoked)?
            .updates
            .borrow()
            .clone())
    }
    pub fn select(&self, selection: WatchSelection) -> Result<(), AccessError> {
        self.lease.access.check()?;
        self.lease.access.authority.validate(&selection)?;
        let mut state = self.lease.service.inner.lock().unwrap();
        self.lease.access.check()?;
        let record = state
            .watches
            .get_mut(&self.lease.id)
            .ok_or(AccessError::Revoked)?;
        record.generation += 1;
        record.minimum_revision = record.updates.borrow().revision + 1;
        record.selection = selection;
        state.refresh_watch(self.lease.id);
        state.evict();
        Ok(())
    }
    pub fn close(&self) {
        self.lease
            .service
            .inner
            .lock()
            .unwrap()
            .release_watch(self.lease.id, /*revoked*/ false);
    }
}

impl Operation {
    pub fn id(&self) -> u64 {
        self.updates.borrow().id
    }

    pub fn current(&self) -> OperationReceipt {
        let _state = self.service.inner.lock().unwrap();
        self.updates.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<OperationReceipt> {
        self.updates.clone()
    }

    pub async fn next(
        &self,
        after_revision: u64,
    ) -> Result<Option<OperationReceipt>, DocumentError> {
        let mut updates = self.subscribe();
        loop {
            let receipt = {
                let _state = self.service.inner.lock().unwrap();
                updates.borrow_and_update().clone()
            };
            if after_revision > receipt.revision {
                return Err(DocumentError::SubscriptionLagged);
            }
            if receipt.revision > after_revision {
                return Ok(Some(receipt));
            }
            if receipt.status != OperationStatus::LocallyApplied {
                return Ok(None);
            }
            updates
                .changed()
                .await
                .expect("pending operation lost its completion owner");
        }
    }
}

impl MockDocuments {
    pub fn bind_config(&self, binding: String, document: String, branch: String) {
        assert!(
            self.service
                .inner
                .lock()
                .unwrap()
                .config_documents
                .insert(binding, (document, branch))
                .is_none(),
            "config binding already bound"
        );
    }
    /// The source's current value, for the host-side writer that must decide before writing.
    pub fn get(&self, route: &FacetRoute) -> Option<Value> {
        self.service
            .inner
            .lock()
            .unwrap()
            .source
            .get(route)
            .cloned()
    }
    pub fn seed(&self, route: FacetRoute, value: Value) {
        let mut state = self.service.inner.lock().unwrap();
        state.note_route(&route);
        // A persisted value wins over the seed, so only a seed that lands is written.
        if !state.source.contains_key(&route) {
            state.write_source(route, Some(value));
        }
    }
    pub fn complete(&self, id: u64, outcome: Result<(), OperationError>) {
        self.service.inner.lock().unwrap().complete(id, outcome);
    }

    pub fn settle(&self, accept: bool) {
        let mut state = self.service.inner.lock().unwrap();
        let ids = state.pending.keys().copied().collect::<Vec<_>>();
        for id in ids {
            let outcome = if accept {
                Ok(())
            } else {
                Err(OperationError::Rejected {
                    message: "mock source rejected operation".into(),
                })
            };
            state.complete(id, outcome);
        }
    }
    pub fn external_change(&self, route: FacetRoute, value: Option<Value>) {
        let mut state = self.service.inner.lock().unwrap();
        state.note_route(&route);
        state.write_source(route.clone(), value);
        if state.watches.values().any(|record| record.contains(&route))
            || state.pending.values().any(|pending| pending.route == route)
        {
            state.hydrate(&route);
        }
        // An unretained cached value is invalidated rather than silently served as current later.
        else {
            state.cache.remove(&route);
            state.apply_base(&route, None);
        }
        state.publish();
    }
    pub fn hold_refreshes(&self, hold: bool) {
        self.service.inner.lock().unwrap().hold_refresh = hold;
    }
    pub fn complete_refreshes(&self) {
        let mut state = self.service.inner.lock().unwrap();
        let requests = std::mem::take(&mut state.requests);
        for (route, waiters) in requests {
            if waiters.iter().any(|(id, generation)| {
                state.watches.get(id).is_some_and(|record| {
                    record.generation == *generation && record.contains(&route)
                })
            }) {
                state.hydrate(&route);
            }
        }
        state.publish();
    }
    pub fn reads(&self) -> Vec<FacetRoute> {
        self.service.inner.lock().unwrap().reads.clone()
    }
    pub fn cached_routes(&self) -> BTreeSet<FacetRoute> {
        self.service
            .inner
            .lock()
            .unwrap()
            .cache
            .keys()
            .cloned()
            .collect()
    }
    pub fn pending_refreshes(&self) -> usize {
        self.service.inner.lock().unwrap().requests.len()
    }
}

impl std::fmt::Debug for Operation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_tuple("Operation")
            .field(&self.current())
            .finish()
    }
}

impl<T> PartialEq for Facet<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.watch.lease, &other.watch.lease)
    }
}

// ── Internals: authority checks, watch records, and service state machine ────

impl Authority {
    fn allows(&self, route: &FacetRoute, right: Right) -> bool {
        !self.revoked.load(Ordering::Acquire)
            && self
                .documents
                .get(&(route.document.clone(), route.branch.clone()))
                .is_some_and(|acl| {
                    acl.iter().any(|access| {
                        access.tag == route.tag
                            && access
                                .key_id
                                .as_ref()
                                .is_none_or(|key| key == &route.key_id)
                            && match right {
                                Right::Read => access.read,
                                Right::Write => access.write,
                                Right::Create => access.create,
                                Right::Delete => access.delete,
                            }
                    })
                })
    }
    fn validate(&self, selection: &WatchSelection) -> Result<(), AccessError> {
        for document in &selection.documents {
            let acl = self
                .documents
                .get(&(document.clone(), selection.branch.clone()))
                .ok_or(AccessError::Denied)?;
            match &selection.facets {
                FacetSelection::Tags(tags) => {
                    for tag in tags {
                        if !acl.iter().any(|access| access.read && access.tag == *tag) {
                            return Err(AccessError::Denied);
                        }
                    }
                }
                FacetSelection::Keys(keys) => {
                    for (tag, key_id) in keys {
                        let route = FacetRoute {
                            document: document.clone(),
                            branch: selection.branch.clone(),
                            tag: tag.clone(),
                            key_id: key_id.clone(),
                        };
                        if !self.allows(&route, Right::Read) {
                            return Err(AccessError::Denied);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

impl WatchRecord {
    fn contains(&self, route: &FacetRoute) -> bool {
        self.selection.documents.contains(&route.document)
            && self.selection.branch == route.branch
            && match &self.selection.facets {
                FacetSelection::Tags(tags) => tags.contains(&route.tag),
                FacetSelection::Keys(keys) => {
                    keys.contains(&(route.tag.clone(), route.key_id.clone()))
                }
            }
            && self.authority.allows(route, Right::Read)
    }
}

impl State {
    fn routes_for(&self, record: &WatchRecord) -> BTreeSet<FacetRoute> {
        let mut routes = BTreeSet::new();
        for document in &record.selection.documents {
            let keys = match &record.selection.facets {
                FacetSelection::Keys(keys) => keys.clone(),
                FacetSelection::Tags(tags) => {
                    let mut keys = BTreeSet::new();
                    for tag in tags {
                        if let Some(ids) = self.membership.get(&(
                            document.clone(),
                            record.selection.branch.clone(),
                            tag.clone(),
                        )) {
                            keys.extend(ids.iter().map(|id| (tag.clone(), id.clone())));
                        }
                        // An explicitly authorized key can be observed even before it exists.
                        for acl in &record.authority.documents
                            [&(document.clone(), record.selection.branch.clone())]
                        {
                            if acl.read
                                && acl.tag == *tag
                                && let Some(id) = &acl.key_id
                            {
                                keys.insert((tag.clone(), id.clone()));
                            }
                        }
                    }
                    keys
                }
            };
            for (tag, key_id) in keys {
                let route = FacetRoute {
                    document: document.clone(),
                    branch: record.selection.branch.clone(),
                    tag,
                    key_id,
                };
                if record.contains(&route) {
                    routes.insert(route);
                }
            }
        }
        routes
    }

    /// The one place the source changes: applies the change and queues it for persistence.
    fn write_source(&mut self, route: FacetRoute, value: Option<Value>) {
        match &value {
            Some(value) => self.source.insert(route.clone(), value.clone()),
            None => self.source.remove(&route),
        };
        match &self.persist {
            Persistence::Volatile => {}
            Persistence::Open(persist) => {
                persist
                    .send((route, value))
                    .expect("the persist future outlives the document service");
                self.queued += 1;
            }
            Persistence::Closed => {
                panic!("document source changed after the composition shut down")
            }
        }
    }

    fn note_route(&mut self, route: &FacetRoute) {
        self.membership
            .entry((
                route.document.clone(),
                route.branch.clone(),
                route.tag.clone(),
            ))
            .or_default()
            .insert(route.key_id.clone());
    }

    fn visible(&self, route: &FacetRoute) -> Option<Value> {
        match self.ledger.pending(route) {
            Some(pending) => pending.cloned(),
            None => self.replica.get(route).map(|entry| entry.value.clone()),
        }
    }

    fn apply_base(&mut self, route: &FacetRoute, value: Option<Value>) -> Version {
        self.clock += 1;
        let version = Version::new(self.replica.incarnation(), self.clock);
        let delta = match value {
            Some(value) => Change::Upsert {
                key: route.clone(),
                row_version: version,
                value,
                evidence: RowEvidence::Authoritative,
                write_context: None,
            },
            None => Change::Remove {
                key: route.clone(),
                row_version: version,
            },
        };
        self.replica.apply(&[delta]);
        version
    }

    fn hydrate(&mut self, route: &FacetRoute) {
        self.reads.push(route.clone());
        let value = self.source.get(route).cloned();
        let version = self.apply_base(route, value);
        self.cache.insert(
            route.clone(),
            CacheEntry {
                touched: version.seq,
            },
        );
    }

    fn refresh_watch(&mut self, id: u64) {
        let record = &self.watches[&id];
        let generation = record.generation;
        let routes = self.routes_for(record);
        for route in routes {
            if self.hold_refresh {
                self.requests
                    .entry(route)
                    .or_default()
                    .insert(id, generation);
            } else {
                self.hydrate(&route);
            }
        }
        self.publish();
    }

    fn snapshot(&self, id: u64, record: &WatchRecord) -> DocumentSnapshot {
        let mut facets = BTreeMap::new();
        let mut pending = BTreeSet::new();
        for route in self.routes_for(record) {
            let value = if self.cache.contains_key(&route) {
                self.visible(&route)
                    .map_or(FacetValue::Absent, FacetValue::Present)
            } else {
                FacetValue::Loading
            };
            for (id, mutation) in &self.pending {
                if mutation.route == route {
                    pending.insert(*id);
                }
            }
            facets.insert(route, value);
        }
        DocumentSnapshot {
            revision: record.updates.borrow().revision,
            facets,
            pending,
            freshness: if self
                .requests
                .values()
                .any(|waiters| waiters.get(&id) == Some(&record.generation))
            {
                Freshness::Refreshing
            } else {
                Freshness::Current
            },
            revoked: false,
        }
    }

    fn publish(&mut self) {
        // Each mirror advances only for its own permitted changes, not for unrelated source work.
        for (id, record) in &self.watches {
            let mut snapshot = self.snapshot(*id, record);
            if snapshot != *record.updates.borrow() || snapshot.revision < record.minimum_revision {
                snapshot.revision += 1;
                record.updates.send_replace(snapshot);
            }
        }
        self.evict();
    }

    fn release_watch(&mut self, id: u64, revoked: bool) {
        if let Some(record) = self.watches.remove(&id) {
            let revision = record.updates.borrow().revision + 1;
            record.updates.send_replace(DocumentSnapshot {
                revision,
                facets: BTreeMap::new(),
                pending: BTreeSet::new(),
                freshness: Freshness::Cached,
                revoked,
            });
        }
        self.requests.retain(|_, waiters| {
            waiters.remove(&id);
            !waiters.is_empty()
        });
        self.evict();
    }

    /// Accepts every durable operation whose source change is among the first `applied` ones
    /// the store has applied.
    fn complete_stored(&mut self, applied: u64) {
        let ids = self
            .pending
            .iter()
            .filter(|(_, pending)| pending.stored_at.is_some_and(|at| at <= applied))
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();
        for id in ids {
            self.complete(id, Ok(()));
        }
    }

    fn complete(&mut self, id: u64, outcome: Result<(), OperationError>) {
        let pending = self.pending.remove(&id).expect("operation is not pending");
        let op_id = OperationId(id);
        let status = match outcome {
            Ok(()) => {
                let value = match pending.mutation {
                    FacetMutation::Write(value) | FacetMutation::Create(value) => Some(value),
                    FacetMutation::Delete => None,
                };
                // A durable operation's change was written to the source when it was made.
                if pending.stored_at.is_none() {
                    self.write_source(pending.route.clone(), value.clone());
                }
                let version = self.apply_base(&pending.route, value);
                self.ledger.settle(op_id, WriteOutcome::Durable { version });
                let retired = self
                    .ledger
                    .retire_satisfied(std::iter::once(&pending.route), |_| Some(version));
                assert_eq!(retired, vec![op_id], "operation overlay disappeared");
                OperationStatus::Accepted
            }
            Err(error) => {
                assert!(
                    pending.stored_at.is_none(),
                    "a durable operation is already in the source: nothing remote can reject it"
                );
                assert!(
                    self.ledger.settle(op_id, WriteOutcome::Rejected).is_some(),
                    "operation overlay disappeared"
                );
                OperationStatus::RolledBack(error)
            }
        };
        self.publish();
        pending.updates.send_replace(OperationReceipt {
            id,
            revision: 1,
            status,
        });
    }

    fn evict(&mut self) {
        let pinned = self
            .watches
            .values()
            .flat_map(|record| self.routes_for(record))
            .chain(self.pending.values().map(|pending| pending.route.clone()))
            .collect::<BTreeSet<_>>();
        let mut unretained = self
            .cache
            .iter()
            .filter(|(route, _)| !pinned.contains(*route))
            .map(|(route, entry)| (entry.touched, route.clone()))
            .collect::<Vec<_>>();
        unretained.sort();
        let excess = unretained.len().saturating_sub(self.capacity);
        for (_, route) in unretained.into_iter().take(excess) {
            self.cache.remove(&route);
            self.apply_base(&route, None);
        }
    }
}

impl Drop for WatchLease {
    fn drop(&mut self) {
        self.service
            .inner
            .lock()
            .unwrap()
            .release_watch(self.id, /*revoked*/ false);
    }
}

#[cfg(test)]
mod tests;
