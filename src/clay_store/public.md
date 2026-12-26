# Public API of `clay_store`

Written by `cargo x guardrails api --package clay_store --bless`.

External crates in signatures: none.

## clay_store

```rust
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchOp {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    DeletePrefix(Vec<u8>),
}

pub struct IndexedDbStore { /* private fields */ }
impl IndexedDbStore {
    pub async fn open(name: &str) -> Result<Self, StoreError>;
}
#[cfg(not(target_feature = "atomics"))]
unsafe impl Send for IndexedDbStore;
#[cfg(not(target_feature = "atomics"))]
unsafe impl Sync for IndexedDbStore;
impl OrderedStore for IndexedDbStore;

#[derive(Default)]
pub struct MemoryStore { /* private fields */ }
impl MemoryStore {
    pub fn new() -> Self;
}
impl OrderedStore for MemoryStore;

pub trait OrderedStore {
    async fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, StoreError>;
    async fn scan_prefix(
        &self,
        prefix: &[u8],
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, StoreError>;
    async fn apply(&self, batch: Vec<BatchOp>) -> Result<(), StoreError>;
    fn subspace(self: Arc<Self>, name: &str) -> Subspace<Self>
    where
        Self: Sized { .. }
}

#[derive(Clone)]
pub struct SqliteStore { /* private fields */ }
impl SqliteStore {
    pub async fn open(db: Database) -> Result<Self, StoreError>;
}
impl OrderedStore for SqliteStore;

#[derive(Debug, thiserror::Error)]
pub struct StoreError(_);
impl StoreError {
    pub fn backend(message: impl std::fmt::Display) -> Self;
}

pub struct Subspace<St> { /* private fields */ }
impl<St: OrderedStore> OrderedStore for Subspace<St>;
```
