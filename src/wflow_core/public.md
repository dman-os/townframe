# Public API of `wflow_core`

Written by `cargo x guardrails api --package wflow_core --bless`.

External crates in signatures: `futures`.

## wflow_core::gen::metastore

```rust
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PartitionsMeta {
    pub version: String,
    pub partition_count: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WasmcloudWflowServiceMeta {
    pub workload_id: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WflowMeta {
    pub key: String,
    pub service: WflowServiceMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum WflowServiceMeta {
    Wasmcloud(WasmcloudWflowServiceMeta),
    LocalNative,
}
```

## wflow_core::gen::types

```rust
pub type JobId = String;

pub type PartitionId = u64;
```

## wflow_core::kvstore

```rust
#[derive(Debug)]
pub enum CasError {
    StoreError(eyre::Report),
    CasFailed(CasGuard),
}
impl From<eyre::Report> for CasError;
impl std::error::Error for CasError;
impl std::fmt::Display for CasError;

pub struct CasGuard { /* private fields */ }
impl CasGuard {
    pub fn new(
        current_cb: impl Fn() -> Option<Arc<[u8]>> + Send + Sync + 'static,
        swap_cb: impl Fn(
            Arc<[u8]>,
        ) -> futures::future::BoxFuture<
                'static,
                Res<Result<(), CasError>>,
            > + Send + Sync + 'static,
    ) -> Self;
    pub fn current(&self) -> Option<Arc<[u8]>>;
    pub async fn swap(self, value: Arc<[u8]>) -> Res<Result<(), CasError>>;
}
impl std::fmt::Debug for CasGuard;

pub trait KvStore {
    async fn get(&self, key: &[u8]) -> Res<Option<Arc<[u8]>>>;
    async fn set(&self, key: Arc<[u8]>, value: Arc<[u8]>) -> Res<Option<Arc<[u8]>>>;
    async fn del(&self, key: &[u8]) -> Res<Option<Arc<[u8]>>>;
    async fn increment(&self, key: &[u8], delta: i64) -> Res<i64>;
    async fn new_cas(&self, key: &[u8]) -> Res<CasGuard>;
}

impl KvStore for Arc<utils_rs::DHashMap<Arc<[u8]>, Arc<[u8]>>>;
```

## wflow_core::kvstore::log

```rust
pub struct KvStoreLog { /* private fields */ }
impl KvStoreLog {
    pub async fn new(kv_store: Arc<dyn KvStore + Send + Sync>) -> Res<Self>;
}
impl LogStore for KvStoreLog;
```

## wflow_core::kvstore::metastore

```rust
pub struct KvStoreMetadtaStore { /* private fields */ }
impl KvStoreMetadtaStore {
    pub async fn new(
        kv_store: Arc<dyn KvStore + Send + Sync>,
        default_partitions: PartitionsMeta,
    ) -> Res<Self>;
}
impl MetdataStore for KvStoreMetadtaStore;
```

## wflow_core::kvstore::snapstore

```rust
pub struct KvSnapStore { /* private fields */ }
impl KvSnapStore {
    pub fn new(kv_store: Arc<dyn KvStore + Send + Sync>) -> Self;
}
impl crate::snapstore::SnapStore for KvSnapStore;
```

## wflow_core::kvstore::tests

`#[cfg(any(test, feature = "test-harness"))]`

```rust
pub async fn test_kv_store_concurrency(
    store: Arc<dyn KvStore + Send + Sync>,
) -> Res<()>;
pub async fn test_kv_store_impl(store: Arc<dyn KvStore + Send + Sync>) -> Res<()>;
```

## wflow_core::log

```rust
pub trait LogStore: Send + Sync {
    async fn append(&self, entry: &[u8]) -> Res<u64>;
    fn tail(&'_ self, offset: u64) -> BoxStream<'_, Res<TailLogEntry>>;
    async fn latest_idx(&self) -> Res<u64>;
}

pub struct TailLogEntry {
    pub idx: u64,
    pub val: Option<Arc<[u8]>>,
}
```

## wflow_core::metastore

```rust
pub use crate::r#gen::metastore::*;

pub trait MetdataStore: Send + Sync {
    async fn get_wflow(&self, key: &str) -> Res<Option<WflowMeta>>;
    async fn set_wflow(&self, key: &str, meta: &WflowMeta) -> Res<Option<WflowMeta>>;
    async fn get_partitions(&self) -> Res<PartitionsMeta>;
    async fn set_partitions(&self, meta: PartitionsMeta) -> Res<()>;
}
```

## wflow_core::partition

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RetryPolicy {
    Immediate,
}
```

## wflow_core::partition::effects

```rust
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct CancelWaitDeets {
    pub wait_id: u64,
    pub reason: Arc<str>,
}

pub enum EffectCommand {
    Schedule(PartitionEffect),
}

#[derive(
    Debug,
    Serialize,
    Deserialize,
    std::hash::Hash,
    PartialEq,
    PartialOrd,
    Eq,
    Clone
)]
pub struct EffectId {
    pub entry_id: u64,
    pub effect_idx: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PartitionEffect {
    pub job_id: Arc<str>,
    pub deets: PartitionEffectDeets,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub enum PartitionEffectDeets {
    RunJob(RunJobAttemptDeets),
    AbortRun { reason: Arc<str> },
    WaitTimer(WaitTimerDeets),
    WaitMessage(WaitMessageDeets),
    CancelWait(CancelWaitDeets),
}
impl From<RunJobAttemptDeets> for PartitionEffectDeets;

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RunJobAttemptDeets {
    pub run_id: u64,
    pub preferred_worker_id: Option<Arc<str>>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct WaitMessageDeets {
    pub wait_id: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct WaitTimerDeets {
    pub wait_id: u64,
    pub fire_at: Timestamp,
    pub step_id: u64,
    pub attempt_id: u64,
}
```

## wflow_core::partition::job_events

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobCancelEvent {
    pub job_id: Arc<str>,
    pub timestamp: Timestamp,
    pub reason: Arc<str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobEffectResult {
    pub step_id: u64,
    pub attempt_id: u64,
    pub start_at: Timestamp,
    pub end_at: Timestamp,
    pub deets: JobEffectResultDeets,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobEffectResultDeets {
    Success { value_json: Arc<str> },
    EffectErr(JobError),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobError {
    Transient { error_json: Arc<str>, retry_policy: Option<RetryPolicy> },
    Terminal { error_json: Arc<str> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobInitEvent {
    pub job_id: Arc<str>,
    pub timestamp: Timestamp,
    pub args_json: Arc<str>,
    pub override_wflow_retry_policy: Option<RetryPolicy>,
    pub wflow: WflowMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobMessageEvent {
    pub job_id: Arc<str>,
    pub message_id: Arc<str>,
    pub timestamp: Timestamp,
    pub payload_json: Arc<str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobRunEvent {
    pub job_id: Arc<str>,
    pub timestamp: Timestamp,
    pub effect_id: crate::partition::effects::EffectId,
    pub run_id: u64,
    pub worker_id: Option<Arc<str>>,
    pub start_at: Timestamp,
    pub end_at: Timestamp,
    pub result: JobRunResult,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobRunResult {
    Success { value_json: Arc<str> },
    StepEffect(JobEffectResult),
    StepWait(JobWaitResult),
    WorkerErr(JobRunWorkerError),
    WflowErr(JobError),
    Aborted,
}
impl From<JobError> for JobRunResult;
impl From<eyre::Report> for JobRunResult;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobRunWorkerError {
    WflowNotFound,
    JobNotFound,
    Other { msg: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobTimerFiredEvent {
    pub job_id: Arc<str>,
    pub wait_id: u64,
    pub timestamp: Timestamp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobWaitResult {
    pub step_id: u64,
    pub attempt_id: u64,
    pub start_at: Timestamp,
    pub deets: JobWaitResultDeets,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobWaitResultDeets {
    Timer { wait_id: u64, fire_at: Timestamp },
    Message { wait_id: u64 },
}
```

## wflow_core::partition::log

```rust
#[derive(Debug, Serialize, Deserialize)]
pub struct JobPartitionEffectsLogEntry {
    pub source_entry_id: u64,
    pub effects: Vec<effects::PartitionEffect>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum PartitionLogEntry {
    JobInit(job_events::JobInitEvent),
    JobEffectResult(job_events::JobRunEvent),
    JobCancel(job_events::JobCancelEvent),
    JobMessage(job_events::JobMessageEvent),
    JobTimerFired(job_events::JobTimerFiredEvent),
    JobPartitionEffects(JobPartitionEffectsLogEntry),
}
```

## wflow_core::partition::reduce

```rust
pub fn reduce_job_cancel_event(
    state: &mut state::PartitionJobsState,
    effects: &mut Vec<PartitionEffect>,
    event: job_events::JobCancelEvent,
);
pub fn reduce_job_init_event(
    state: &mut state::PartitionJobsState,
    effects: &mut Vec<PartitionEffect>,
    event: job_events::JobInitEvent,
);
pub fn reduce_job_message_event(
    state: &mut state::PartitionJobsState,
    effects: &mut Vec<PartitionEffect>,
    event: job_events::JobMessageEvent,
);
pub fn reduce_job_run_event(
    state: &mut state::PartitionJobsState,
    effects: &mut Vec<PartitionEffect>,
    event: job_events::JobRunEvent,
);
pub fn reduce_job_timer_fired_event(
    state: &mut state::PartitionJobsState,
    effects: &mut Vec<PartitionEffect>,
    event: job_events::JobTimerFiredEvent,
);
```

## wflow_core::partition::state

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobInboxMessage {
    pub message_id: Arc<str>,
    pub timestamp: Timestamp,
    pub payload_json: Arc<str>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobState {
    pub init_args_json: Arc<str>,
    pub wflow: WflowMeta,
    pub override_wflow_retry_policy: Option<RetryPolicy>,
    pub cancelling: bool,
    pub runs: Vec<JobRunEvent>,
    pub steps: Vec<JobStepState>,
    pub pending_messages: VecDeque<JobInboxMessage>,
    pub active_wait: Option<JobWaitState>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JobStepState {
    Effect { attempts: Vec<JobEffectResult> },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobWaitState {
    pub wait_id: u64,
    pub run_id: u64,
    pub preferred_worker_id: Option<Arc<str>>,
    pub step_id: u64,
    pub attempt_id: u64,
    pub start_at: Timestamp,
    pub deets: crate::partition::job_events::JobWaitResultDeets,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct PartitionJobsState {
    pub active: HashMap<Arc<str>, JobState>,
    pub archive: HashMap<Arc<str>, JobState>,
}
```

## wflow_core::snapstore

```rust
#[derive(Debug, Clone, Deserialize)]
pub struct PartitionSnapshot {
    pub jobs: PartitionJobsState,
    pub effects: HashMap<EffectId, PartitionEffect>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PartitionSnapshotRef<'a, 'b> {
    pub jobs: &'a PartitionJobsState,
    pub effects: &'b HashMap<EffectId, PartitionEffect>,
}

pub trait SnapStore: Send + Sync {
    type Snapshot;
    fn prepare_snapshot(
        &self,
        partition_id: u64,
        entry_id: u64,
        snapshot: PartitionSnapshotRef,
    ) -> Res<Self::Snapshot>;
    async fn save_snapshot(
        &self,
        partition_id: u64,
        entry_id: u64,
        snapshot: Self::Snapshot,
    ) -> Res<()>;
    async fn load_latest_snapshot(
        &self,
        partition_id: u64,
    ) -> Res<Option<(u64, PartitionSnapshot)>>;
}
```
