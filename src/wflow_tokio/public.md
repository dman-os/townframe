# Public API of `wflow_tokio`

Written by `cargo x guardrails api --package wflow_tokio --bless`.

External crates in signatures: `async_channel`, `tokio`, `tokio_util`.

## wflow_tokio

```rust
pub use wflow_core::snapstore::PartitionSnapshot;
pub use wflow_core::snapstore::SnapStore;
```

## wflow_tokio::local_native_host

```rust
pub struct LocalNativeHost {}
impl service::WflowServiceHost for LocalNativeHost;
```

## wflow_tokio::partition

```rust
pub type DirectEffectRx = async_channel::Receiver<effects::EffectId>;

pub type DirectEffectTx = async_channel::Sender<effects::EffectId>;

pub type EffectCancelTokens = Arc<Mutex<HashMap<effects::EffectId, CancellationToken>>>;

pub type JobToEffectId = Arc<Mutex<HashMap<Arc<str>, effects::EffectId>>>;

#[derive(Clone)]
pub struct PartitionCtx {
    pub id: PartitionId,
    pub metadata: Arc<dyn metastore::MetdataStore>,
    pub processed_entries_offset: u64,
    pub log: Arc<dyn wflow_core::log::LogStore>,
    pub local_wasmcloud_host: Arc<
        dyn self::service::WflowServiceHost<
            ExtraArgs = metastore::WasmcloudWflowServiceMeta,
        > + Sync + Send,
    >,
    pub local_native_host: Arc<
        dyn self::service::WflowServiceHost<ExtraArgs = ()> + Sync + Send,
    >,
}
impl PartitionCtx {
    pub fn new(
        id: PartitionId,
        metadata: Arc<dyn metastore::MetdataStore>,
        log: Arc<dyn log::LogStore>,
        processed_entries_offset: u64,
        local_wasmcloud_host: Arc<
            dyn self::service::WflowServiceHost<
                ExtraArgs = metastore::WasmcloudWflowServiceMeta,
            > + Sync + Send,
        >,
        local_native_host: Arc<
            dyn self::service::WflowServiceHost<ExtraArgs = ()> + Sync + Send,
        >,
    ) -> Self;
    pub fn log_ref(&self) -> PartitionLogRef;
}

pub struct PartitionLogRef { /* private fields */ }
impl PartitionLogRef {
    pub fn new(log: Arc<dyn wflow_core::log::LogStore>) -> Self;
    pub async fn append(&mut self, entry: &PartitionLogEntry) -> Res<u64>;
    pub fn tail(
        &'_ self,
        offset: u64,
    ) -> futures::stream::BoxStream<'_, Res<(u64, Option<PartitionLogEntry>)>>;
}
impl Clone for PartitionLogRef;

pub struct TokioPartitionWorkerHandle { /* private fields */ }
impl TokioPartitionWorkerHandle {
    pub async fn stop(mut self) -> Res<()>;
}
impl Drop for TokioPartitionWorkerHandle;

pub type WorkerEffectSenders = Arc<HashMap<WorkerId, DirectEffectTx>>;

pub type WorkerId = Arc<str>;

pub async fn start_tokio_worker(
    pcx: PartitionCtx,
    working_state: Arc<state::PartitionWorkingState>,
    snap_store: Arc<dyn SnapStore<Snapshot = Arc<[u8]>>>,
) -> TokioPartitionWorkerHandle;
```

## wflow_tokio::partition::reducer

```rust
pub struct TokioPartitionReducerHandle { /* private fields */ }
impl TokioPartitionReducerHandle {
    pub async fn stop(mut self) -> Res<()>;
}
impl Drop for TokioPartitionReducerHandle;

pub fn start_tokio_partition_reducer(
    pcx: PartitionCtx,
    state: Arc<PartitionWorkingState>,
    effect_cancel_tokens: EffectCancelTokens,
    effect_tx: async_channel::Sender<effects::EffectId>,
    worker_effect_senders: WorkerEffectSenders,
    cancel_token: CancellationToken,
    snap_store: Arc<dyn SnapStore<Snapshot = Arc<[u8]>>>,
) -> TokioPartitionReducerHandle;
```

## wflow_tokio::partition::service

```rust
#[derive(Debug, Clone)]
pub struct RunJobCtx {
    pub effect_id: effects::EffectId,
    pub run_id: u64,
    pub worker_id: Arc<str>,
}

pub struct RunJobReply {
    pub result: Result<job_events::JobRunResult, job_events::JobRunResult>,
    pub session: Option<Box<dyn WflowServiceSession>>,
}

pub trait WflowServiceHost {
    type ExtraArgs;
    async fn run(
        &self,
        ctx: &RunJobCtx,
        job_id: Arc<str>,
        journal: state::JobState,
        session: Option<Box<dyn WflowServiceSession>>,
        cancel_token: CancellationToken,
        args: &Self::ExtraArgs,
    ) -> RunJobReply;
    fn drop_session(&self, _session: Box<dyn WflowServiceSession>) { .. }
}

pub trait WflowServiceSession: Send {
    fn as_any_mut(&mut self) -> &mut dyn Any;
}
```

## wflow_tokio::partition::state

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobCounts {
    pub active: usize,
    pub archive: usize,
}

#[derive(Debug)]
pub struct PartitionWorkingState {
    pub last_applied_entry_id: AtomicU64,
    /* private fields */
}
impl PartitionWorkingState {
    pub fn new(
        initial_entry_id: u64,
        initial_jobs: PartitionJobsState,
        initial_effects: HashMap<effects::EffectId, effects::PartitionEffect>,
    ) -> Self;
    pub async fn read_jobs(
        &self,
    ) -> tokio::sync::RwLockReadGuard<'_, PartitionJobsState>;
    pub async fn write_jobs(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, PartitionJobsState>;
    pub async fn get_job_counts(&self) -> JobCounts;
    pub fn notify_counts_changed(&self, counts: JobCounts);
    pub fn change_receiver(&self) -> tokio::sync::watch::Receiver<JobCounts>;
    pub async fn read_effects(
        &self,
    ) -> tokio::sync::RwLockReadGuard<
        '_,
        HashMap<effects::EffectId, effects::PartitionEffect>,
    >;
    pub async fn write_effects(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<
        '_,
        HashMap<effects::EffectId, effects::PartitionEffect>,
    >;
}
impl Default for PartitionWorkingState;
```
