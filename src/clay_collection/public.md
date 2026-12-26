# Public API of `clay_collection`

Written by `cargo x guardrails api --package clay_collection --bless`.

External crates in signatures: none.

## clay_collection

```rust
pub use datum_core::InvalidNsid;
pub use datum_core::LexRef;
pub use datum_core::Nsid;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AcquireError {
    ResetRequired,
    SourceUnavailable,
    Revoked,
    InvalidSelector,
    UnauthorizedSelector,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Change<K, V> {
    Upsert {
        key: K,
        row_version: Version,
        value: V,
        evidence: RowEvidence,
        write_context: Option<Vec<u8>>,
    },
    Remove { key: K, row_version: Version },
}
impl<K, V> Change<K, V> {
    pub fn key(&self) -> &K;
    pub fn row_version(&self) -> Version;
}

#[derive(
    Clone,
    Debug,
    Eq,
    Hash,
    Ord,
    PartialEq,
    PartialOrd,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct CollectionId(_);
impl CollectionId {
    pub fn minted_for(contract: &crate::LexRef) -> Self;
    pub fn as_str(&self) -> &str;
}
impl std::fmt::Display for CollectionId;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Cursor(pub Vec<u8>);

pub struct DurableCodec<K, V> {
    pub encode_key: fn(&K) -> Vec<u8>,
    pub decode_key: fn(&[u8]) -> K,
    pub encode_value: fn(&V) -> Vec<u8>,
    pub decode_value: fn(&[u8]) -> V,
}
impl<K, V> Clone for DurableCodec<K, V>;
impl<K, V> Copy for DurableCodec<K, V>;

#[derive(Clone, Debug, PartialEq)]
pub struct Entry<V> {
    pub version: Version,
    pub value: V,
    pub evidence: RowEvidence,
    pub write_context: Option<Vec<u8>>,
}

#[derive(Debug)]
pub enum InstalledWriteError {
    Mutation(MutationError),
    Store(StoreError),
}
impl From<StoreError> for InstalledWriteError;

pub struct InstalledWriter<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>> = (),
> { /* private fields */ }
impl<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>>,
> InstalledWriter<K, V, S> {
    pub async fn put(
        &self,
        key: K,
        basis: WriteBasis,
        value: V,
    ) -> Result<RegistrationDispatch<K, V, S, Stamp>, InstalledWriteError>;
    pub async fn delete(
        &self,
        key: K,
        basis: WriteBasis,
    ) -> Result<RegistrationDispatch<K, V, S, Stamp>, InstalledWriteError>;
}

#[derive(Debug)]
pub struct Ledger<K, V> { /* private fields */ }
impl<K: Ord + Clone, V: Clone> Ledger<K, V> {
    pub fn new() -> Self;
    pub fn keys(&self) -> impl Iterator<Item = &K>;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn get(&self, id: OperationId) -> Option<&Overlay<K, V>>;
    pub fn pending(&self, key: &K) -> Option<Option<&V>>;
    pub fn put(&mut self, overlay: Overlay<K, V>);
    pub fn remove(&mut self, id: OperationId) -> Option<Overlay<K, V>>;
    pub fn clear(&mut self);
    pub fn settle(
        &mut self,
        id: OperationId,
        outcome: WriteOutcome,
    ) -> Option<Overlay<K, V>>;
    pub fn retire_satisfied<'a>(
        &mut self,
        touched: impl IntoIterator<Item = &'a K>,
        base_version: impl Fn(&K) -> Option<Version>,
    ) -> Vec<OperationId>
    where
        K: 'a;
    pub fn ids_for_scope(&self, scope: ScopeId) -> Vec<OperationId>;
}
impl<K: Ord + Clone, V: Clone> Default for Ledger<K, V>;

#[derive(Debug)]
pub struct Mirror<K, V> { /* private fields */ }
impl<K, V> Mirror<K, V> {
    pub fn empty() -> Self;
    pub fn begin_lease(&mut self, resume: Option<&Cursor>);
    pub fn begin_read(&mut self) -> ReadTicket;
    pub fn cancel_read(&mut self, ticket: &ReadTicket) -> bool;
    pub fn clear(&mut self);
    pub fn cursor(&self) -> Option<&Cursor>;
    pub fn committed(&self) -> Option<&Cursor>;
    pub fn bootstrap_complete(&self) -> bool;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}
impl<K: Ord + Clone, V: Clone> Mirror<K, Stamped<Option<V>>> {
    pub fn live(&self, key: &K) -> Option<&V>;
    pub fn live_rows(&self) -> Vec<(K, V)>;
    pub fn write_basis(&self, key: &K) -> WriteBasis;
}
impl<K: Ord + Clone, V: Clone> Mirror<K, V> {
    pub fn apply(&mut self, ticket: &ReadTicket, page: &Page<K, V>) -> bool;
    pub fn rows(&self) -> Vec<(K, V)>;
    pub fn row(&self, key: &K) -> Option<&Entry<V>>;
}
impl<K, V> Default for Mirror<K, V>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MutationError {
    Conflict { current: Option<Stamp> },
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OperationId(pub u64);

#[derive(Clone, Debug, PartialEq)]
pub struct Overlay<K, V> {
    pub id: OperationId,
    pub key: K,
    pub value: Option<V>,
    pub writer: ScopeId,
    pub wait: OverlayWait,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OverlayWait {
    Outcome,
    Base { incarnation: u64, seq: u64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Page<K, V> {
    pub transactions: Vec<Transaction<K, V>>,
    pub through: Cursor,
    pub bootstrap_complete: bool,
}

#[derive(Debug, Default)]
pub struct PendingNotifications(_);
impl PendingNotifications {
    pub fn dispatch(self);
}

#[derive(Debug)]
pub struct Projection<K, V, S: Source<K, V> = ()> { /* private fields */ }
impl<K, V, S: Source<K, V>> Projection<K, V, S> {
    pub fn with_source(
        source: S,
        replay_capacity: NonZeroUsize,
        runtime_epoch: [u64; 2],
    ) -> Self;
    pub fn mark_source_unavailable(&self);
    pub fn mark_live(&self);
    pub fn reset(&self);
    pub fn revoke(&self);
}
impl<K, V> Projection<K, V> {
    pub fn new(runtime_epoch: [u64; 2]) -> Self;
}
impl<K: Ord + Clone, V: Clone, S: Source<K, V>> Projection<K, V, S> {
    pub fn publish(&self, changes: Vec<Change<K, V>>);
    pub fn acquire(
        &self,
        selector: S::Selector,
        resume: Option<Cursor>,
    ) -> Result<ProjectionLease<K, V, S>, AcquireError>;
}
impl<K, V, S: Source<K, V>> Clone for Projection<K, V, S>;

#[derive(Debug)]
pub struct ProjectionLease<K, V, S: Source<K, V> = ()> { /* private fields */ }
impl<K, V, S: Source<K, V>> ProjectionLease<K, V, S> {
    pub fn read(
        &mut self,
        committed: Option<Cursor>,
        limits: ReadLimits,
    ) -> ProjectionRead<'_, K, V, S>;
}
impl<K, V, S: Source<K, V>> Drop for ProjectionLease<K, V, S>;

pub struct ProjectionRead<'a, K, V, S: Source<K, V> = ()> { /* private fields */ }
impl<K, V, S: Source<K, V>> ProjectionRead<'_, K, V, S> {
    pub fn complete_timeout(mut self) -> Result<Page<K, V>, ReadError>;
}
impl<K, V, S: Source<K, V>> Drop for ProjectionRead<'_, K, V, S>;
impl<K: Clone, V: Clone, S: Source<K, V>> Future for ProjectionRead<'_, K, V, S>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadError {
    ResetRequired,
    SourceUnavailable,
    Revoked,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadLimits {
    pub max_transactions: Option<u32>,
    pub max_changes: Option<u32>,
}

#[derive(Clone, Debug)]
pub struct ReadTicket { /* private fields */ }
impl ReadTicket {
    pub fn committed(&self) -> Option<&Cursor>;
    pub fn base(&self) -> Option<&Cursor>;
}

pub struct RegistrationCollection<K, V, S: Source<K, Stamped<Option<V>>> = ()> { /* private fields */ }
impl<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>>,
> RegistrationCollection<K, V, S> {
    pub fn with_source(
        source: S,
        replay_capacity: NonZeroUsize,
        runtime_epoch: [u64; 2],
    ) -> Self;
    pub fn create_scope(&self, writer: WriterId) -> RegistrationScope<K, V, S>;
    pub fn create_staged_scope(&self, writer: WriterId) -> RegistrationScope<K, V, S>;
    pub fn commit_scopes(
        &self,
        scopes: &[&RegistrationScope<K, V, S>],
    ) -> RegistrationDispatch<K, V, S>;
    pub fn close_scopes(
        &self,
        scopes: &[&RegistrationScope<K, V, S>],
    ) -> RegistrationDispatch<K, V, S>;
    pub fn projection(&self) -> Projection<K, Stamped<Option<V>>, S>;
    pub fn get(&self, key: &K) -> Option<Stamped<Option<V>>>;
    pub fn snapshot(&self) -> BTreeMap<K, Stamped<Option<V>>>;
    pub fn reset(&self) -> RegistrationDispatch<K, V, S>;
    pub async fn with_durable_source<St: OrderedStore + Send + Sync + 'static>(
        store: Arc<St>,
        collection_id: Vec<u8>,
        codec: DurableCodec<K, V>,
        source: S,
        replay_capacity: NonZeroUsize,
        runtime_epoch: [u64; 2],
    ) -> Result<Self, StoreError>;
    pub async fn install(
        &self,
        scope_key: &[u8],
        retention: Retention,
        writer: WriterId,
        rows: BTreeMap<K, Option<V>>,
    ) -> Result<RegistrationDispatch<K, V, S>, StoreError>;
    pub fn installed_scope_keys(&self) -> Vec<Vec<u8>>;
    pub async fn uninstall(
        &self,
        scope_key: &[u8],
    ) -> Result<RegistrationDispatch<K, V, S>, StoreError>;
    pub fn installed_writer(
        &self,
        scope_key: &[u8],
    ) -> Result<InstalledWriter<K, V, S>, MutationError>;
}
impl<K: Ord + Clone, V: Clone> RegistrationCollection<K, V> {
    pub fn new(runtime_epoch: [u64; 2]) -> Self;
    pub async fn new_durable<St: OrderedStore + Send + Sync + 'static>(
        store: Arc<St>,
        collection_id: Vec<u8>,
        codec: DurableCodec<K, V>,
        runtime_epoch: [u64; 2],
    ) -> Result<Self, StoreError>;
}
impl<K, V, S: Source<K, Stamped<Option<V>>>> Clone for RegistrationCollection<K, V, S>;
impl<K, V, S: Source<K, Stamped<Option<V>>>> Eq for RegistrationCollection<K, V, S>;
impl<K, V, S: Source<K, Stamped<Option<V>>>> PartialEq
for RegistrationCollection<K, V, S>;
impl<K, V, S: Source<K, Stamped<Option<V>>>> std::fmt::Debug
for RegistrationCollection<K, V, S>;

pub struct RegistrationDispatch<K, V, S: Source<K, Stamped<Option<V>>> = (), T = ()> { /* private fields */ }
impl<K, V, S: Source<K, Stamped<Option<V>>>, T> RegistrationDispatch<K, V, S, T> {
    pub fn output(&self) -> &T;
    pub fn dispatch(self) -> T;
}
impl<K, V, S: Source<K, Stamped<Option<V>>>, T> std::fmt::Debug
for RegistrationDispatch<K, V, S, T>;

pub struct RegistrationScope<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>> = (),
> { /* private fields */ }
impl<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>>,
> RegistrationScope<K, V, S> {
    pub fn id(&self) -> RegistrationScopeId;
    pub fn writer(&self) -> Result<RegistrationWriter<K, V, S>, MutationError>;
    pub fn close(&self) -> RegistrationDispatch<K, V, S>;
}
impl<K: Ord + Clone, V: Clone, S: Source<K, Stamped<Option<V>>>> Drop
for RegistrationScope<K, V, S>;

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RegistrationScopeId(_);
impl RegistrationScopeId {
    pub fn get(self) -> u64;
}

pub struct RegistrationWriter<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>> = (),
> { /* private fields */ }
impl<
    K: Ord + Clone,
    V: Clone,
    S: Source<K, Stamped<Option<V>>>,
> RegistrationWriter<K, V, S> {
    pub fn scope_id(&self) -> RegistrationScopeId;
    pub fn holds(&self, key: &K) -> bool;
    pub fn held_keys(&self) -> usize;
    pub fn put(
        &self,
        key: K,
        basis: WriteBasis,
        value: V,
    ) -> Result<RegistrationDispatch<K, V, S, Stamp>, MutationError>;
    pub fn delete(
        &self,
        key: K,
        basis: WriteBasis,
    ) -> Result<RegistrationDispatch<K, V, S, Stamp>, MutationError>;
}
impl<K: Ord + Clone, V: Clone, S: Source<K, Stamped<Option<V>>>> std::fmt::Debug
for RegistrationWriter<K, V, S>;

#[derive(Clone, Debug, PartialEq)]
pub struct Replica<K, V> { /* private fields */ }
impl<K: Ord + Clone, V: Clone> Replica<K, V> {
    pub fn new(incarnation: u64) -> Self;
    pub fn incarnation(&self) -> u64;
    pub fn rows(&self) -> impl Iterator<Item = (&K, &Entry<V>)>;
    pub fn get(&self, key: &K) -> Option<&Entry<V>>;
    pub fn version(&self, key: &K) -> Option<Version>;
    pub fn contains_key(&self, key: &K) -> bool;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn reset(&mut self, incarnation: u64);
    pub fn apply(&mut self, changes: &[Change<K, V>]);
    pub fn plan_put(
        &mut self,
        key: &K,
        owner: Option<ScopeId>,
        value: V,
    ) -> Change<K, V>;
    pub fn plan_remove(&mut self, key: &K) -> Change<K, V>;
    pub fn plan_remove_owner(&mut self, owner: ScopeId) -> Vec<Change<K, V>>;
    pub fn version_now(&self) -> Version;
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ReplicaId(_);
impl ReplicaId {
    pub const LEN: usize = 16;
    pub const fn from_bytes(bytes: [u8; Self::LEN]) -> Self;
    pub fn as_bytes(&self) -> &[u8; Self::LEN];
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Retention {
    Installation,
    Permanent,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RowEvidence {
    Authoritative,
    Pending,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ScopeId(pub u64);

pub trait Source<K, V> {
    type Selector: Clone + Eq;
    type Interest;
    fn acquire(
        &self,
        selector: Self::Selector,
    ) -> Result<(Self::Selector, Self::Interest), AcquireError>;
    fn matches(&self, selector: &Self::Selector, key: &K, value: &V) -> bool;
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Stamp {
    pub lamport: u64,
    pub writer: WriterId,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stamped<V> {
    pub stamp: Stamp,
    pub value: V,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Transaction<K, V> {
    pub changes: Vec<Change<K, V>>,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Version {
    pub incarnation: u64,
    pub seq: u64,
}
impl Version {
    pub const fn new(incarnation: u64, seq: u64) -> Self;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WriteBasis {
    Concurrent,
    Observed(Stamp),
    CompareAndSet(Option<Stamp>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum WriteOutcome {
    Durable { version: Version },
    Rejected,
    Unknown,
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct WriterId(_);
impl WriterId {
    pub fn new(replica: &ReplicaId, micro: &str) -> Self;
    pub fn from_encoded(bytes: impl AsRef<[u8]>) -> Self;
    pub fn as_bytes(&self) -> &[u8];
}
```
