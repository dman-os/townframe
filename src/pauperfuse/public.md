# Public API of `pauperfuse`

Written by `cargo x guardrails api --package pauperfuse --bless`.

External crates in signatures: none.

## pauperfuse

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendDelta {
    Upsert(ObjectSnapshot),
    Remove(ObjectRef),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BackendStateId(pub u64);

#[derive(Debug, Clone)]
pub struct Config {
    pub root_path: PathBuf,
}

#[derive(Debug, Clone)]
pub struct Ctx {
    pub config: Config,
    /* private fields */
}
impl Ctx {
    pub fn new(config: Config) -> Self;
    pub fn ingest_provider_delta(&mut self, provider_delta: ProviderDelta) -> Res<()>;
    pub fn ingest_backend_delta(&mut self, backend_delta: BackendDelta) -> Res<()>;
    pub fn reconcile(&mut self) -> Res<ReconcileReport>;
    pub fn effects(&mut self) -> Vec<Effect>;
    pub fn main_state_id(&self) -> MainStateId;
    pub fn provider_state_id(&self) -> ProviderStateId;
    pub fn backend_state_id(&self) -> BackendStateId;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    ProviderObserveUpsert(ObjectSnapshot),
    ProviderObserveRemove(ObjectRef),
    BackendWriteFile(ObjectSnapshot),
    BackendRemoveFile(ObjectRef),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MainStateId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectId(pub String);
impl<T> From<T> for ObjectId
where
    T: Into<String>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRef {
    pub object_id: ObjectId,
    pub relative_path: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectSnapshot {
    pub object_id: ObjectId,
    pub relative_path: PathBuf,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderDelta {
    Upsert(ObjectSnapshot),
    Remove(ObjectRef),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProviderStateId(pub u64);

#[derive(Debug, Clone, Default)]
pub struct ReconcileReport {
    pub backend_delta_count: usize,
    pub provider_delta_count: usize,
    pub emitted_effect_count: usize,
}
```

## pauperfuse::store

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedObjectState {
    pub relative_path: PathBuf,
    pub provider_hash: Option<String>,
    pub backend_hash: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedState {
    pub provider_state_id: u64,
    pub backend_state_id: u64,
    pub objects: BTreeMap<String, PersistedObjectState>,
}

pub trait StateStore: Send + Sync {
    async fn load_state(&self) -> Res<PersistedState>;
    async fn save_state(&self, state: &PersistedState) -> Res<()>;
}

pub fn build_persisted_state(
    provider_state_id: u64,
    backend_state_id: u64,
    provider_snapshot: &BTreeMap<String, Vec<u8>>,
    backend_snapshot: &BTreeMap<String, Vec<u8>>,
) -> PersistedState;
pub fn count_changed_docs(
    previous_state: &PersistedState,
    current_state: &PersistedState,
) -> usize;
```

## pauperfuse::store::sqlite

```rust
pub struct SqliteStateStore { /* private fields */ }
impl SqliteStateStore {
    pub async fn open(runtime: Arc<SqliteRuntime>, path: &Path) -> Res<Self>;
    pub async fn load_state(&self) -> Res<PersistedState>;
    pub async fn save_state(&self, state: &PersistedState) -> Res<()>;
}
impl StateStore for SqliteStateStore;
```
