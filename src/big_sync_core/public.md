# Public API of `big_sync_core`

Written by `cargo x guardrails api --package big_sync_core --bless`.

External crates in signatures: none.

## big_sync_core

```rust
pub use ids::ObjKey;
pub use ids::PartKey;
pub use ids::PeerKey;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteKey(_);
impl ByteKey {
    pub fn new(bytes: impl Into<Vec<u8>>) -> Self;
    pub fn random() -> Self;
    pub fn as_bytes(&self) -> &[u8];
    pub fn into_bytes(self) -> Vec<u8>;
    pub fn to_bytes32(&self) -> Res<[u8; 32]>;
}
#[cfg(feature = "automerge")]
impl autosurgeon::Hydrate for ByteKey;
#[cfg(feature = "automerge")]
impl autosurgeon::Reconcile for ByteKey;
impl Serialize for ByteKey;
impl std::fmt::Debug for ByteKey;
impl std::fmt::Display for ByteKey;
impl std::str::FromStr for ByteKey;
impl<'de> serde::Deserialize<'de> for ByteKey;
```

## big_sync_core::keyed_frontier

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierEntry<K, V> {
    pub key: K,
    pub revision: FrontierRevision,
    pub value: Option<V>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontierMutation<K, V> {
    Put { key: K, value: V },
    Delete { key: K },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FrontierRead<K, V> {
    Entries { entries: Vec<FrontierEntry<K, V>>, through: FrontierRevision },
    ReplayComplete { through: FrontierRevision },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrontierReadLimits {
    pub max_entries: NonZeroUsize,
}
impl Default for FrontierReadLimits;

pub type FrontierRevision = u64;

pub trait KeyedFrontier<K, V>: Send + Sync
where
    K: Send + Sync,
    V: Send + Sync,
{
    type Selector: Send + Sync + 'static;
    type Context<'a>: Send where Self: 'a;
    type Transaction<'a>: KeyedFrontierTransaction<K, V, Context = Self::Context<'a>>
        + 'a
    where
        Self: 'a;
    async fn begin<'a>(&'a self) -> KeyedFrontierResult<Self::Transaction<'a>>;
    async fn begin_with_context<'a>(
        &'a self,
        context: Self::Context<'a>,
    ) -> KeyedFrontierResult<Self::Transaction<'a>>;
    async fn open(
        &self,
        selector: Self::Selector,
    ) -> KeyedFrontierResult<Box<dyn KeyedFrontierReader<K, V> + '_>>;
}

#[derive(Debug, thiserror::Error)]
pub enum KeyedFrontierError {
    NonAdvancingRevision { current: FrontierRevision, next: FrontierRevision },
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

pub trait KeyedFrontierReader<K, V>: Send
where
    K: Send + Sync,
    V: Send + Sync,
{
    async fn next(
        &mut self,
        limits: FrontierReadLimits,
    ) -> KeyedFrontierResult<FrontierRead<K, V>>;
}

pub type KeyedFrontierResult<T> = Result<T, KeyedFrontierError>;

pub trait KeyedFrontierTransaction<K, V>: Send
where
    K: Send + Sync,
    V: Send + Sync,
{
    type Context: Send;
    fn context_mut(&mut self) -> &mut Self::Context;
    async fn revision(&mut self) -> KeyedFrontierResult<FrontierRevision>;
    fn isolation(&self) -> TransactionIsolation;
    async fn get(&mut self, key: &K) -> KeyedFrontierResult<Option<V>>;
    async fn put(&mut self, key: K, value: V) -> KeyedFrontierResult<()>;
    async fn delete(&mut self, key: K) -> KeyedFrontierResult<()>;
    async fn commit(self) -> KeyedFrontierResult<FrontierRevision>;
    async fn rollback(self) -> KeyedFrontierResult<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionIsolation {
    ReadCommitted,
    Serializable,
}
```

## big_sync_core::live_revision_watch

```rust
pub struct LiveRevisionWatch<'a, S>
where
    S: RevisionedStore + 'a,
{ /* private fields */ }
impl<'a, S> LiveRevisionWatch<'a, S>
where
    S: RevisionedStore + 'a,
{
    pub async fn open<F, Fut>(source: &'a S, open_reader: F) -> Result<Self, S::Error>
    where
        F: FnOnce(S::Revision) -> Fut,
        Fut: Future<Output = Result<S::Reader<'a>, S::Error>>;
    pub async fn next(
        &mut self,
        limits: RevisionReadLimits,
    ) -> Result<RevisionRead<S::Revision, S::Entry>, S::Error>;
}
```

## big_sync_core::revisioned_store

```rust
pub struct KeyedFrontierRevisionReader<'a, K, V> { /* private fields */ }
impl<'a, K, V> KeyedFrontierRevisionReader<'a, K, V> {
    pub fn new(inner: Box<dyn KeyedFrontierReader<K, V> + 'a>) -> Self;
}
impl<
    K,
    V,
> RevisionedStoreReader<FrontierRevision, FrontierEntry<K, V>, KeyedFrontierError>
for KeyedFrontierRevisionReader<'_, K, V>
where
    K: Send + Sync,
    V: Send + Sync;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevisionRead<R, E> {
    Entries { revision: R, entries: Vec<E> },
    ReplayComplete { through: R },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevisionReadLimits {
    pub max_entries: NonZeroUsize,
}
impl Default for RevisionReadLimits;

pub trait RevisionedStore: Send + Sync {
    type Revision: Ord + Clone + Send + Sync + 'static;
    type Entry: Send + Sync + 'static;
    type Selector: Send + Sync + 'static;
    type Error: Send + Sync + 'static;
    type Reader<'a>: RevisionedStoreReader<Self::Revision, Self::Entry, Self::Error>
        + 'a
    where
        Self: 'a;
    async fn latest_revision(&self) -> Result<Self::Revision, Self::Error>;
    async fn open<'a>(
        &'a self,
        selector: Self::Selector,
        after: Self::Revision,
    ) -> Result<Self::Reader<'a>, Self::Error>;
}

pub trait RevisionedStoreReader<R, E, Error>: Send
where
    R: Send + Sync,
    E: Send + Sync,
    Error: Send + Sync,
{
    async fn next(
        &mut self,
        limits: RevisionReadLimits,
    ) -> Result<RevisionRead<R, E>, Error>;
}
```

## big_sync_core::revisioned_store::contract

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub trait RevisionedStoreContractHarness: Sync
where
    <Self::Store as RevisionedStore>::Entry: Clone + PartialEq + std::fmt::Debug,
    <Self::Store as RevisionedStore>::Error: std::fmt::Debug,
{
    type Store: RevisionedStore<Revision = u64> + Sync;
    fn store(&self) -> &Self::Store;
    async fn commit(
        &self,
        entry: <Self::Store as RevisionedStore>::Entry,
    ) -> Result<u64, <Self::Store as RevisionedStore>::Error>;
    fn entry(&self, index: u64) -> <Self::Store as RevisionedStore>::Entry;
    fn entries_match(
        &self,
        expected: &<Self::Store as RevisionedStore>::Entry,
        actual: &<Self::Store as RevisionedStore>::Entry,
    ) -> bool { .. }
    fn all_selector(&self, after: u64) -> <Self::Store as RevisionedStore>::Selector;
}

pub async fn assert_revisioned_store_contract<H>(harness: &H)
where
    H: RevisionedStoreContractHarness;
```
