#[cfg(test)]
mod cancel_job;
#[cfg(test)]
mod effect_chain_perf;
#[cfg(test)]
mod fails_once;
#[cfg(test)]
mod fails_until_told;
#[cfg(test)]
mod host_parity;
#[cfg(any(test, feature = "test-harness"))]
#[expect(
    unused,
    reason = "re-exported test plugin for external integration suites"
)]
pub mod keyvalue_plugin;
#[cfg(test)]
mod recover_from_log;
#[cfg(test)]
mod recv_message;
#[cfg(test)]
mod recv_message_then_effect;
#[cfg(test)]
mod sleep_then_effect;
#[cfg(test)]
mod sleep_then_succeed;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use color_eyre::eyre;
use color_eyre::eyre::WrapErr;
use sqlite_rs::Database;
use sqlite_rs::RuntimeConfig;
use sqlite_rs::SqliteRuntime;
use wash_plugin_wflow::WflowPlugin;
use wash_runtime::engine;
use wash_runtime::host;
use wash_runtime::host::HostApi;
use wash_runtime::plugin;
use wash_runtime::types;
use wash_runtime::wit::WitInterface;
use wflow_core::partition::Lsn;
use wflow_core::partition::PromiseOutcome;
use wflow_core::partition::Receipt;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::store::LogStore;
use wflow_core::store::MaterializedStore;
use wflow_driver::driver::CancelAck;
use wflow_driver::driver::DriverConfig;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::PauseAck;
use wflow_driver::driver::PromiseAck;
use wflow_driver::driver::ResumeAck;
use wflow_driver::driver::SignalAck;
use wflow_driver::driver::SubmitAck;
use wflow_sqlite::MIGRATION_TABLE;
use wflow_sqlite::MIGRATIONS;
use wflow_sqlite::SqliteWflowStore;
use wflow_wdk::Json;

use crate::WflowPartition;
use crate::default_driver_config;
use crate::system_mono_clock;

const DEFAULT_WORKLOAD_ID: &str = "workload_123";
const DEFAULT_RETENTION_MS: u64 = 60_000;

static SQLITE_RUNTIME: LazyLock<SqliteRuntime> = LazyLock::new(|| {
    SqliteRuntime::new(RuntimeConfig {
        workers: 2,
        ..RuntimeConfig::default()
    })
});

/// Build an isolated wash runtime host with the provided plugins.
pub async fn build_wash_host(
    plugins: Vec<Arc<dyn plugin::HostPlugin>>,
) -> eyre::Result<wash_runtime::host::Host> {
    let engine = engine::Engine::builder()
        .build()
        .map_err(|err| eyre::eyre!("{err:#}"))?;
    let mut host = host::HostBuilder::new().with_engine(engine);
    for plugin in plugins {
        host = host
            .with_plugin(plugin)
            .map_err(|err| eyre::eyre!("{err:#}"))?;
    }
    host.build().map_err(|err| eyre::eyre!("{err:#}"))
}

/// Workload to register on the wash host before starting the partition driver.
pub struct InitialWorkload {
    pub wasm_path: String,
    pub wflow_keys: Vec<String>,
}

/// Builder used to configure [`WflowTestContext`].
pub struct WflowTestContextBuilder {
    temp_dir: tempfile::TempDir,
    store: Option<SqliteWflowStore<Database>>,
    driver_config: DriverConfig,
    keyvalue_plugin: Option<Arc<keyvalue_plugin::WasiKeyvalue>>,
    initial_workloads: Vec<InitialWorkload>,
    plugins: Vec<Arc<dyn plugin::HostPlugin>>,
}

impl Default for WflowTestContextBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl WflowTestContextBuilder {
    pub fn new() -> Self {
        Self {
            temp_dir: tempfile::tempdir().expect("create tempdir"),
            store: None,
            driver_config: default_driver_config(1),
            keyvalue_plugin: None,
            initial_workloads: Vec::new(),
            plugins: Vec::new(),
        }
    }

    pub fn with_store(mut self, store: SqliteWflowStore<Database>) -> Self {
        self.store = Some(store);
        self
    }

    pub fn with_driver_config(mut self, config: DriverConfig) -> Self {
        self.driver_config = config;
        self
    }

    pub fn with_keyvalue_plugin(
        mut self,
        keyvalue_plugin: Arc<keyvalue_plugin::WasiKeyvalue>,
    ) -> Self {
        self.keyvalue_plugin = Some(keyvalue_plugin);
        self
    }

    pub fn add_initial_workload(mut self, workload: InitialWorkload) -> Self {
        self.initial_workloads.push(workload);
        self
    }

    pub fn initial_workloads<I>(mut self, workloads: I) -> Self
    where
        I: IntoIterator<Item = InitialWorkload>,
    {
        self.initial_workloads.extend(workloads);
        self
    }

    pub fn with_plugin(mut self, plugin: Arc<dyn plugin::HostPlugin>) -> Self {
        self.plugins.push(plugin);
        self
    }

    pub async fn build(mut self) -> eyre::Result<WflowTestContext> {
        let store = match self.store {
            Some(store) => store,
            None => {
                let db_path = self.temp_dir.path().join("wflow_test.sqlite");
                let db = SQLITE_RUNTIME.database(&db_path, MIGRATIONS, MIGRATION_TABLE);
                SqliteWflowStore::open(db)
                    .await
                    .map_err(|err| eyre::eyre!("open sqlite wflow store: {err}"))?
            }
        };

        let keyvalue_plugin = self
            .keyvalue_plugin
            .unwrap_or_else(|| Arc::new(keyvalue_plugin::WasiKeyvalue::new()));

        let wflow_plugin = Arc::new(WflowPlugin::new(system_mono_clock()));
        let runtime_config_plugin = plugin::wasi_config::DynamicConfig::default();

        self.plugins.extend_from_slice(&[
            Arc::clone(&wflow_plugin) as _,
            Arc::new(runtime_config_plugin),
            Arc::clone(&keyvalue_plugin) as _,
        ]);

        let host = build_wash_host(self.plugins).await?;
        Ok(WflowTestContext {
            temp_dir: self.temp_dir,
            store,
            driver_config: self.driver_config,
            keyvalue_plugin,
            initial_workloads: self.initial_workloads,
            pending_host: Some(host),
            host: None,
            wflow_plugin,
            partition: None,
        })
    }
}

/// Test context for Wasm + SQLite wflow integration tests.
pub struct WflowTestContext {
    pub temp_dir: tempfile::TempDir,
    pub store: SqliteWflowStore<Database>,
    pub driver_config: DriverConfig,
    pub keyvalue_plugin: Arc<keyvalue_plugin::WasiKeyvalue>,
    pub wflow_plugin: Arc<WflowPlugin>,
    initial_workloads: Vec<InitialWorkload>,
    pending_host: Option<wash_runtime::host::Host>,
    host: Option<Arc<wash_runtime::host::Host>>,
    partition: Option<WflowPartition>,
}

impl WflowTestContext {
    pub fn builder() -> WflowTestContextBuilder {
        WflowTestContextBuilder::new()
    }

    pub fn is_started(&self) -> bool {
        self.host.is_some()
    }

    /// Start the wash host, register any initial workloads, and spawn the partition driver.
    pub async fn start(mut self) -> eyre::Result<Self> {
        if self.is_started() {
            return Ok(self);
        }

        let host = self
            .pending_host
            .take()
            .expect("builder populates pending_host")
            .start()
            .await
            .map_err(|err| eyre::eyre!("{err:#}"))?;

        for workload in &self.initial_workloads {
            register_workload_on_host(
                DEFAULT_WORKLOAD_ID.to_owned(),
                &host,
                workload.wasm_path.as_str(),
                workload.wflow_keys.clone(),
            )
            .await?;
        }

        self.host = Some(host);
        let partition = WflowPartition::start_sqlite_wasm(
            &self.store,
            Arc::clone(&self.wflow_plugin),
            self.driver_config.clone(),
        );
        self.partition = Some(partition);
        Ok(self)
    }

    fn host(&self) -> eyre::Result<&Arc<wash_runtime::host::Host>> {
        self.host
            .as_ref()
            .ok_or_else(|| eyre::eyre!("wflow test context not started. call start().await?"))
    }

    fn partition(&self) -> eyre::Result<&WflowPartition> {
        self.partition
            .as_ref()
            .ok_or_else(|| eyre::eyre!("wflow test context not started. call start().await?"))
    }

    /// Register a workload from a `.wasm` component file.
    pub async fn register_workload(
        &self,
        wasm_path: &str,
        wflow_keys: Vec<String>,
    ) -> eyre::Result<()> {
        let host = self.host()?;
        register_workload_on_host(
            DEFAULT_WORKLOAD_ID.to_owned(),
            host.as_ref(),
            wasm_path,
            wflow_keys,
        )
        .await
    }

    /// Submit a job under `key` running `wflow_key` with JSON arguments.
    pub async fn submit(
        &self,
        key: &str,
        wflow_key: &str,
        args_json: Json,
    ) -> eyre::Result<SubmitAck> {
        Ok(self
            .partition()?
            .handle()
            .submit(
                key,
                WflowTarget::unpinned(wflow_key),
                args_json,
                0,
                None,
                DEFAULT_RETENTION_MS,
            )
            .await)
    }

    /// Send a named signal to a job.
    pub async fn signal(
        &self,
        key: &str,
        signal: &str,
        message_id: &str,
        payload_json: Json,
    ) -> eyre::Result<SignalAck> {
        Ok(self
            .partition()?
            .handle()
            .signal(key, signal, message_id, payload_json)
            .await)
    }

    /// Resolve or reject a named promise on a job.
    pub async fn resolve_promise(
        &self,
        key: &str,
        name: &str,
        outcome: PromiseOutcome,
    ) -> eyre::Result<PromiseAck> {
        Ok(self
            .partition()?
            .handle()
            .resolve_promise(key, name, outcome)
            .await)
    }

    /// Pause a job.
    pub async fn pause(&self, key: &str, reason: &str) -> eyre::Result<PauseAck> {
        Ok(self.partition()?.handle().pause(key, reason).await)
    }

    /// Resume a paused job.
    pub async fn resume(&self, key: &str, repin: Option<WflowTarget>) -> eyre::Result<ResumeAck> {
        Ok(self.partition()?.handle().resume(key, repin).await)
    }

    /// Request cooperative cancellation of a job.
    pub async fn cancel(&self, key: &str, reason: &str) -> eyre::Result<CancelAck> {
        Ok(self.partition()?.handle().cancel(key, reason).await)
    }

    /// Set a value directly in the in-memory keyvalue plugin storage.
    pub async fn set_keyvalue(&self, bucket: &str, key: &str, value: Vec<u8>) -> eyre::Result<()> {
        self.keyvalue_plugin
            .set_value(DEFAULT_WORKLOAD_ID, bucket, key, value)
            .await
            .map_err(|err| eyre::eyre!("{err:#}"))
    }

    /// Wait until `key` settles into a durable receipt in the materialized store.
    pub async fn wait_until_settled(&self, key: &str) -> eyre::Result<Receipt> {
        let mat = self.store.materialized();
        let inc = self.driver_config.partition_incarnation;
        loop {
            if let Some(receipt) = mat
                .get_receipt(inc, key)
                .await
                .map_err(|err| eyre::eyre!("get_receipt: {err:?}"))?
            {
                return Ok(receipt);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Scan all committed transitions currently in the partition log.
    pub async fn scan_log(&self) -> eyre::Result<Vec<(Lsn, Transition)>> {
        let log = self.store.log();
        let inc = self.driver_config.partition_incarnation;
        let mut cursor = 1u64;
        let mut out = Vec::new();
        loop {
            let page = log
                .read_range(inc, cursor, 128)
                .await
                .map_err(|err| eyre::eyre!("read_range: {err:?}"))?;
            for entry in page.entries {
                let transition: Transition =
                    serde_json::from_slice(&entry.bytes).wrap_err("decode log transition")?;
                out.push((entry.lsn, transition));
            }
            match page.next_lsn {
                Some(next) => cursor = next,
                None => break,
            }
        }
        Ok(out)
    }

    /// Wait until the partition log contains a transition matching `predicate`.
    pub async fn wait_until_log_entry<F>(&self, mut predicate: F) -> eyre::Result<(Lsn, Transition)>
    where
        F: FnMut(Lsn, &Transition) -> bool,
    {
        let log = self.store.log();
        let inc = self.driver_config.partition_incarnation;
        let mut cursor = 1u64;
        loop {
            let page = log
                .read_range(inc, cursor, 128)
                .await
                .map_err(|err| eyre::eyre!("read_range: {err:?}"))?;
            for entry in page.entries {
                cursor = entry.lsn.saturating_add(1);
                let transition: Transition =
                    serde_json::from_slice(&entry.bytes).wrap_err("decode log transition")?;
                if predicate(entry.lsn, &transition) {
                    return Ok((entry.lsn, transition));
                }
            }
            if let Some(next) = page.next_lsn {
                cursor = next;
            } else {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    /// Gracefully stop the partition driver (triggers final snapshot) and return its exit status.
    pub async fn stop(mut self) -> eyre::Result<DriverExit> {
        let exit = match self.partition.take() {
            Some(partition) => partition.stop().await,
            None => DriverExit::Stopped,
        };
        Ok(exit)
    }

    /// Abort the partition driver without graceful shutdown (no final snapshot or log trim).
    pub async fn crash(mut self) {
        if let Some(partition) = self.partition.take() {
            partition.abort().await;
        }
    }
}

async fn register_workload_on_host(
    workload_id: String,
    host: &wash_runtime::host::Host,
    wasm_path: &str,
    wflow_keys: Vec<String>,
) -> eyre::Result<()> {
    let wasm_bytes = tokio::fs::read(wasm_path)
        .await
        .wrap_err_with(|| format!("read wasm component {wasm_path}"))?;

    let req = types::WorkloadStartRequest {
        workload_id,
        workload: types::Workload {
            namespace: "test".to_owned(),
            name: format!("test-wflows-{}", wflow_keys.join("-")),
            annotations: HashMap::new(),
            service: None,
            components: vec![types::Component {
                bytes: wasm_bytes.into(),
                ..Default::default()
            }],
            host_interfaces: vec![
                WitInterface {
                    config: [("wflow_keys".to_owned(), wflow_keys.join(","))].into(),
                    ..WitInterface::from("townframe:wflow/bundle")
                },
                WitInterface {
                    ..WitInterface::from("wasi:keyvalue/store")
                },
            ],
            volumes: vec![],
        },
    };

    host.workload_start(req)
        .await
        .map_err(|err| eyre::eyre!("{err:#}"))?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn test_wflows_wasm_path() -> eyre::Result<String> {
    use std::path::PathBuf;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo_root.join("src/wasm_utils_rs/target"));
    let path = target_dir.join("wasm32-wasip3/release/test_wflows.wasm");
    eyre::ensure!(
        path.is_file(),
        "{} not found; build with `cargo build --locked --manifest-path src/wasm_utils_rs/Cargo.toml --release --target wasm32-wasip3 -p test_wflows`",
        path.display()
    );
    Ok(path.to_string_lossy().to_string())
}
