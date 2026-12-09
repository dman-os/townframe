//! Native `wflow` runtime facade.
//!
//! Composes [`wflow_driver`] over [`wflow_sqlite`] (backed by [`sqlite_rs::Database`]) and
//! [`wash_plugin_wflow`] (Wasmtime/wash execution host) or [`wflow_driver::host::NativeHost`].
//! Every crate in the stack is re-exported so native embedders have one entry point.

pub use wash_plugin_wflow;
pub use wflow_core;
pub use wflow_driver;
pub use wflow_sqlite;
pub use wflow_wdk;

#[cfg(any(test, feature = "test-harness"))]
pub mod test;

#[cfg(any(test, feature = "test-harness"))]
pub use test::InitialWorkload;
#[cfg(any(test, feature = "test-harness"))]
pub use test::WflowTestContext;
#[cfg(any(test, feature = "test-harness"))]
pub use test::WflowTestContextBuilder;

use std::future::Future;
use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use big_automata::kit::Clock;
use big_automata::kit::Instant;
use sqlite_rs::Database;
use wash_plugin_wflow::WflowPlugin;
use wflow_core::activation::ActivationConfig;
use wflow_core::compactor::CompactorConfig;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::scheduler::SchedulerConfig;
use wflow_driver::driver::DriverConfig;
use wflow_driver::driver::DriverExit;
use wflow_driver::driver::PartitionHandle;
use wflow_driver::driver::WallClock;
use wflow_sqlite::SqliteWflowStore;

/// Real monotonic clock for native partitions.
pub fn system_mono_clock() -> Clock {
    Arc::new(Instant::now)
}

/// Real wall clock (milliseconds since the Unix epoch) for native partitions.
pub fn system_wall_clock() -> WallClock {
    Arc::new(|| {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)
    })
}

/// Sensible bounded defaults for a native partition driver.
pub fn default_driver_config(partition_incarnation: u64) -> DriverConfig {
    DriverConfig {
        partition_incarnation,
        default_policy: InvocationRetryPolicy::bounded_default(),
        scheduler: SchedulerConfig::bounded_default(),
        activation: ActivationConfig::bounded_default(),
        log_page_size: 256,
        compactor: CompactorConfig::bounded_default(),
    }
}

/// A running native partition driver spawned on the current Tokio runtime.
pub struct WflowPartition {
    handle: PartitionHandle,
    task: tokio::task::JoinHandle<DriverExit>,
}

impl WflowPartition {
    /// Spawn a partition driver future produced by [`wflow_driver::driver::start`] on Tokio.
    pub fn from_parts<F>(handle: PartitionHandle, driver_fut: F) -> Self
    where
        F: Future<Output = DriverExit> + Send + 'static,
    {
        let task = tokio::spawn(driver_fut);
        Self { handle, task }
    }

    /// Start a partition driver over a migrated [`SqliteWflowStore<Database>`] and a Wasm
    /// [`WflowPlugin`] using real system clocks.
    pub fn start_sqlite_wasm(
        store: &SqliteWflowStore<Database>,
        plugin: Arc<WflowPlugin>,
        config: DriverConfig,
    ) -> Self {
        let (handle, fut) = wflow_driver::driver::start(
            store.log(),
            store.snap(),
            store.materialized(),
            plugin,
            system_mono_clock(),
            system_wall_clock(),
            config,
        );
        Self::from_parts(handle, fut)
    }

    /// The command handle for submitting jobs, signals, promises, pauses, resumes, and cancels.
    pub fn handle(&self) -> &PartitionHandle {
        &self.handle
    }

    /// Drop the partition handle so the driver drains cleanly and takes its final snapshot,
    /// returning its exit status.
    pub async fn stop(self) -> DriverExit {
        drop(self.handle);
        self.task.await.expect("wflow driver task panicked")
    }

    /// Abort the driver task immediately without taking a final snapshot or trimming the log.
    /// Useful in tests simulating an ungraceful process crash.
    pub async fn abort(self) {
        self.task.abort();
        drop(self.handle);
        drop(self.task.await);
    }
}
