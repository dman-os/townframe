# Public API of `wflow`

Written by `cargo x guardrails api --package wflow --bless`.

External crates in signatures: `tempfile`, `wash_runtime`.

## wflow

```rust
pub use ingress::PartitionLogIngress;
pub use ingress::WflowIngress;
pub use kvstore::SqliteKvFactory;
pub use kvstore::SqliteKvStore;
pub use test::InitialWorkload;
pub use test::WflowTestContext;
pub use test::WflowTestContextBuilder;
pub use wash_plugin_wflow;
pub use wflow_core;
pub use wflow_tokio;

#[derive(Clone)]
pub struct Ctx {
    pub metastore: Arc<dyn wflow_core::metastore::MetdataStore>,
    pub logstore: Arc<dyn wflow_core::log::LogStore>,
    pub snapstore: Arc<dyn wflow_core::snapstore::SnapStore<Snapshot = Arc<[u8]>>>,
    pub factory: Option<SqliteKvFactory>,
}
impl Ctx {
    pub async fn init(db: Database) -> Res<Self>;
}

pub async fn build_wash_host(
    plugins: Vec<Arc<dyn plugin::HostPlugin>>,
) -> Res<wash_runtime::host::Host>;
pub async fn start_partition_worker(
    wcx: &Ctx,
    wflow_plugin: Arc<wash_plugin_wflow::WflowPlugin>,
    partition_id: PartitionId,
) -> Res<
    (
        wflow_tokio::partition::TokioPartitionWorkerHandle,
        Arc<wflow_tokio::partition::state::PartitionWorkingState>,
    ),
>;
```

## wflow::ingress

```rust
pub struct PartitionLogIngress { /* private fields */ }
impl PartitionLogIngress {
    pub fn new(
        log: PartitionLogRef,
        metastore: Arc<dyn metastore::MetdataStore>,
    ) -> Self;
}
impl WflowIngress for PartitionLogIngress;

pub trait WflowIngress: Send + Sync {
    async fn add_job(
        &self,
        job_id: Arc<str>,
        wflow_key: &str,
        args_json: String,
        retry_policy: Option<wflow_core::partition::RetryPolicy>,
    ) -> Res<u64>;
    async fn cancel_job(&self, job_id: Arc<str>, reason: String) -> Res<u64>;
    async fn send_message(
        &self,
        job_id: Arc<str>,
        message_id: Arc<str>,
        payload_json: String,
    ) -> Res<u64>;
}
```

## wflow::kvstore

```rust
#[derive(Clone)]
pub struct SqliteKvFactory { /* private fields */ }
impl SqliteKvFactory {
    pub async fn boot(sql: Database) -> Res<Self>;
    pub async fn open_store(&self, table_name: &'static str) -> Res<SqliteKvStore>;
}

#[derive(Clone)]
pub struct SqliteKvStore { /* private fields */ }
impl Drop for SqliteKvStore;
impl KvStore for SqliteKvStore;
```

## wflow::test

`#[cfg(any(test, feature = "test-harness"))]`

```rust
pub struct InitialWorkload {
    pub wasm_path: String,
    pub wflow_keys: Vec<String>,
}

pub struct WflowTestContext {
    pub temp_dir: tempfile::TempDir,
    pub metastore: Arc<dyn metastore::MetdataStore>,
    pub logstore: Arc<dyn wflow_core::log::LogStore>,
    pub snapstore: Arc<dyn SnapStore<Snapshot = Arc<[u8]>>>,
    pub partition_log: wflow_tokio::partition::PartitionLogRef,
    pub ingress: Arc<crate::ingress::PartitionLogIngress>,
    pub keyvalue_plugin: Arc<keyvalue_plugin::WasiKeyvalue>,
    /* private fields */
}
impl WflowTestContext {
    pub fn is_started(&self) -> bool;
    pub async fn start(mut self) -> Res<Self>;
    pub fn builder() -> WflowTestContextBuilder;
    pub async fn register_workload(
        &self,
        wasm_path: &str,
        wflow_keys: Vec<String>,
    ) -> Res<()>;
    pub async fn schedule_job(
        &self,
        job_id: Arc<str>,
        wflow_key: &str,
        args_json: String,
    ) -> Res<u64>;
    pub async fn cancel_job(&self, job_id: Arc<str>, reason: String) -> Res<u64>;
    pub async fn send_job_message(
        &self,
        job_id: Arc<str>,
        message_id: Arc<str>,
        payload_json: String,
    ) -> Res<u64>;
    pub async fn wait_until_no_active_jobs(&self, timeout_secs: u64) -> Res<()>;
    pub async fn wait_until_entry<F>(
        &self,
        start_entry_id: u64,
        timeout_secs: u64,
        mut condition: F,
    ) -> Res<(u64, wflow_core::partition::log::PartitionLogEntry)>
    where
        F: FnMut(u64, &wflow_core::partition::log::PartitionLogEntry) -> bool;
    pub async fn get_partition_log_snapshot(
        &self,
    ) -> Res<Vec<(u64, wflow_core::partition::log::PartitionLogEntry)>>;
    pub async fn assert_partition_log_snapshot(&self, snapshot_name: &str) -> Res<()>;
    pub async fn set_keyvalue(
        &self,
        bucket: &str,
        key: &str,
        value: Vec<u8>,
    ) -> Res<()>;
    pub async fn stop(self) -> Res<()>;
}

pub struct WflowTestContextBuilder { /* private fields */ }
impl WflowTestContextBuilder {
    pub fn new() -> Self;
    pub fn with_metastore(
        mut self,
        metastore: Arc<dyn metastore::MetdataStore>,
    ) -> Self;
    pub fn with_logstore(
        mut self,
        logstore: Arc<dyn wflow_core::log::LogStore>,
    ) -> Self;
    pub fn with_snapstore(
        mut self,
        snap_store: Arc<dyn SnapStore<Snapshot = Arc<[u8]>>>,
    ) -> Self;
    pub fn with_keyvalue_plugin(
        mut self,
        keyvalue_plugin: Arc<keyvalue_plugin::WasiKeyvalue>,
    ) -> Self;
    pub fn add_initial_workload(mut self, workload: InitialWorkload) -> Self;
    pub fn initial_workloads<I>(mut self, workloads: I) -> Self
    where
        I: IntoIterator<Item = InitialWorkload>;
    pub fn with_plugin(mut self, plugin: Arc<dyn plugin::HostPlugin>) -> Self;
    pub async fn build(mut self) -> Res<WflowTestContext>;
}
impl Default for WflowTestContextBuilder;
```
