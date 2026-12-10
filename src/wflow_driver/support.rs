//! What the tests of this crate share: the tuning they start from, and a read model with a hook
//! around each apply.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::Instant;
use wflow_core::activation::ActivationConfig;
use wflow_core::compactor::CompactorConfig;
use wflow_core::partition::Job;
use wflow_core::partition::Lsn;
use wflow_core::partition::PartitionStateSnapshot;
use wflow_core::partition::Receipt;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::scheduler::DurableDeadline;
use wflow_core::scheduler::SchedulerConfig;
use wflow_core::store::MaterializedError;
use wflow_core::store::MaterializedStore;
use wflow_core::store::WatchPage;
use wflow_core::store::memory::MemoryMaterializedStore;

use crate::driver::DriverConfig;
use crate::driver::WallClock;
use wflow_core::partition::InvocationRetryPolicy;

/// The tuning every test starts from: a small log page, so paging is exercised early.
pub(crate) fn config() -> DriverConfig {
    DriverConfig {
        partition_incarnation: 1,
        default_policy: InvocationRetryPolicy::bounded_default(),
        scheduler: SchedulerConfig::bounded_default(),
        activation: ActivationConfig::bounded_default(),
        log_page_size: 64,
        compactor: CompactorConfig::bounded_default(),
    }
}

/// A monotonic clock that reads the real one.
pub(crate) fn mono() -> Clock {
    Arc::new(Instant::now)
}

/// A wall clock frozen at one second.
pub(crate) fn wall() -> WallClock {
    Arc::new(|| 1_000)
}

/// A read model around a memory one that awaits `around` before each apply. A test uses it to
/// stop the loop between the log append and the materialize (the crash test of
/// [`super::driver`]), or to make an apply wait on a turn a pooled call holds (the law 9 test).
pub(crate) struct Around<F> {
    pub(crate) inner: MemoryMaterializedStore,
    pub(crate) around: F,
}

impl<F, Fut> MaterializedStore for Around<F>
where
    F: Fn(Lsn, &Transition) -> Fut,
    Fut: Future<Output = ()>,
{
    async fn applied_lsn(&self, inc: u64) -> Result<Lsn, MaterializedError> {
        self.inner.applied_lsn(inc).await
    }

    async fn apply(
        &self,
        inc: u64,
        lsn: Lsn,
        transition: &Transition,
    ) -> Result<u64, MaterializedError> {
        (self.around)(lsn, transition).await;
        self.inner.apply(inc, lsn, transition).await
    }

    async fn reset_from_snapshot(
        &self,
        inc: u64,
        snapshot: &PartitionStateSnapshot,
    ) -> Result<u64, MaterializedError> {
        self.inner.reset_from_snapshot(inc, snapshot).await
    }

    async fn get_job(&self, inc: u64, key: &str) -> Result<Option<Job>, MaterializedError> {
        self.inner.get_job(inc, key).await
    }

    async fn get_receipt(&self, inc: u64, key: &str) -> Result<Option<Receipt>, MaterializedError> {
        self.inner.get_receipt(inc, key).await
    }

    async fn load_active_jobs(&self, inc: u64) -> Result<Vec<(String, Job)>, MaterializedError> {
        self.inner.load_active_jobs(inc).await
    }

    async fn due_deadlines(
        &self,
        inc: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, DurableDeadline)>, MaterializedError> {
        self.inner.due_deadlines(inc, now_ms, limit).await
    }

    async fn expired_receipts(
        &self,
        inc: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, String)>, MaterializedError> {
        self.inner.expired_receipts(inc, now_ms, limit).await
    }

    async fn live_pins(&self, inc: u64) -> Result<BTreeMap<WflowTarget, usize>, MaterializedError> {
        self.inner.live_pins(inc).await
    }

    async fn watch_since(
        &self,
        inc: u64,
        after_rev: u64,
        limit: usize,
    ) -> Result<WatchPage, MaterializedError> {
        self.inner.watch_since(inc, after_rev, limit).await
    }
}
