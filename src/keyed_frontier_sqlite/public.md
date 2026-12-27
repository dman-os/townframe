# Public API of `keyed_frontier_sqlite`

Written by `cargo x guardrails api --package keyed_frontier_sqlite --bless`.

External crates in signatures: `tokio`.

## keyed_frontier_sqlite

```rust
#[derive(Debug, Clone)]
pub enum MemoryKeySelector<K> {
    All { after: FrontierRevision },
    Keys(BTreeMap<K, FrontierRevision>),
}
impl<K> MemoryKeyedFrontierSelector<K> for MemoryKeySelector<K>
where
    K: Ord + Send + Sync + 'static;

#[derive(Debug, Clone)]
pub struct MemoryKeyedFrontier<K, V> { /* private fields */ }
impl<K, V> Default for MemoryKeyedFrontier<K, V>;
impl<K, V> KeyedFrontier<K, V> for MemoryKeyedFrontier<K, V>
where
    K: Ord + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static;

pub trait MemoryKeyedFrontierSelector<K>: Send + Sync + 'static {
    fn lower_bound(&self, key: &K) -> Option<FrontierRevision>;
    fn initial_after(&self) -> FrontierRevision { .. }
    fn emit_empty_progress(&self) -> bool { .. }
}

pub trait MemoryKeyedFrontierSource<K, V>: Send + Sync
where
    K: Send + Sync,
    V: Send + Sync,
{
    async fn view(&self) -> KeyedFrontierResult<MemoryKeyedFrontierView<K, V>>;
}

#[derive(Debug)]
pub struct MemoryKeyedFrontierTable<K, V> { /* private fields */ }
impl<K, V> MemoryKeyedFrontierTable<K, V>
where
    K: Ord + Clone,
    V: Clone,
{
    pub fn revision(&self) -> FrontierRevision;
    pub fn get(&self, key: &K) -> Option<&FrontierEntry<K, V>>;
    pub fn view(&self) -> MemoryKeyedFrontierView<K, V>;
    pub fn apply_at(
        &mut self,
        revision: FrontierRevision,
        mutations: impl IntoIterator<Item = FrontierMutation<K, V>>,
    ) -> KeyedFrontierResult<()>;
}
impl<K, V> Default for MemoryKeyedFrontierTable<K, V>;

pub struct MemoryKeyedFrontierTxn<K, V> { /* private fields */ }
impl<K, V> KeyedFrontierTransaction<K, V> for MemoryKeyedFrontierTxn<K, V>
where
    K: Ord + Clone + Send + Sync,
    V: Clone + Send + Sync;

pub struct MemoryKeyedFrontierView<K, V> { /* private fields */ }

pub trait SqliteFrontierCodec: Clone + Send + Sync + 'static {
    type Key: Ord + Clone + Send + Sync + 'static;
    type Value: Clone + Send + Sync + 'static;
    fn encode_key(&self, key: &Self::Key) -> Vec<u8>;
    fn decode_key(
        &self,
        bytes: &[u8],
    ) -> Result<Self::Key, Box<dyn std::error::Error + Send + Sync>>;
    fn encode_value(&self, value: &Self::Value) -> Vec<u8>;
    fn decode_value(
        &self,
        bytes: &[u8],
    ) -> Result<Self::Value, Box<dyn std::error::Error + Send + Sync>>;
    fn namespace(&self, _key: &Self::Key) -> Option<Vec<u8>> { .. }
}

#[derive(Debug, Clone)]
pub enum SqliteFrontierSelector<K> {
    All { after: FrontierRevision },
    Keys(BTreeMap<K, FrontierRevision>),
    Namespaces(BTreeMap<Vec<u8>, FrontierRevision>),
}

#[derive(Clone)]
pub struct SqliteKeyedFrontier<C: SqliteFrontierCodec> { /* private fields */ }
impl<C: SqliteFrontierCodec> SqliteKeyedFrontier<C> {
    pub async fn new(
        database: Database,
        frontier_id: impl Into<Arc<str>>,
        codec: C,
        changed: Arc<Notify>,
    ) -> KeyedFrontierResult<Self>;
    pub async fn begin(&self) -> KeyedFrontierResult<SqliteKeyedFrontierTransaction<C>>;
    pub async fn latest_revision(&self) -> KeyedFrontierResult<FrontierRevision>;
    pub fn begin_with_context(
        &self,
        transaction: Tx,
    ) -> SqliteKeyedFrontierTransaction<C>;
    pub async fn apply_in_context(
        &self,
        tx: &mut Tx,
        mutations: impl IntoIterator<Item = (C::Key, Option<C::Value>)>,
    ) -> KeyedFrontierResult<FrontierRevision>;
    pub fn notify_changed(&self);
}
impl<C: SqliteFrontierCodec> KeyedFrontier<C::Key, C::Value> for SqliteKeyedFrontier<C>;

pub struct SqliteKeyedFrontierTransaction<C: SqliteFrontierCodec> { /* private fields */ }
impl<C: SqliteFrontierCodec> KeyedFrontierTransaction<C::Key, C::Value>
for SqliteKeyedFrontierTransaction<C>;

pub async fn open_memory_keyed_frontier<K, V, S>(
    source: Arc<dyn MemoryKeyedFrontierSource<K, V>>,
    selector: S,
) -> KeyedFrontierResult<Box<dyn KeyedFrontierReader<K, V>>>
where
    K: Ord + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    S: MemoryKeyedFrontierSelector<K>;
```

## keyed_frontier_sqlite::contract

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub trait KeyedFrontierContractHarness: Sync {
    type Key: Ord + Clone + std::fmt::Debug + Send + Sync + 'static;
    type Value: Clone + std::fmt::Debug + PartialEq + Send + Sync + 'static;
    type Frontier: KeyedFrontier<Self::Key, Self::Value> + Sync;
    fn frontier(&self) -> &Self::Frontier;
    fn key(&self, index: u64) -> Self::Key;
    fn value(&self, index: u64) -> Self::Value;
    fn values_match(&self, expected: &Self::Value, actual: &Self::Value) -> bool { .. }
    fn all_selector(
        &self,
        after: FrontierRevision,
    ) -> <Self::Frontier as KeyedFrontier<Self::Key, Self::Value>>::Selector;
    fn keys_selector(
        &self,
        bounds: BTreeMap<Self::Key, FrontierRevision>,
    ) -> <Self::Frontier as KeyedFrontier<Self::Key, Self::Value>>::Selector;
}

pub async fn assert_keyed_frontier_contract<H>(harness: &H)
where
    H: KeyedFrontierContractHarness;
```
