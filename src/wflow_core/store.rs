//! Domain storage traits for a `wflow` partition:
//!
//! - [`LogStore`]: append-only durable ground truth (simple & scalable for SQLite, NATS, KV).
//! - [`SnapStore`]: decoupled point-in-time snapshot blobs + monotonic CAS pointer.
//! - [`MaterializedStore`]: rebuildable indexed read model (active jobs, deadlines, expired
//!   receipts, live handler pins, and revisioned observation stream for long-poll / watches).
//!
//! Trait methods use RPITIT futures with **no `+ Send` bounds**, so native Tokio backends remain
//! `Send` by auto-trait leakage while `!Send` browser / OPFS / JS backends implement the same
//! traits without shims.

use std::collections::BTreeMap;
use std::future::Future;

use crate::partition::InvocationRetryPolicy;
use crate::partition::Job;
use crate::partition::Lsn;
use crate::partition::PartitionMachine;
use crate::partition::PartitionStateSnapshot;
use crate::partition::Receipt;
use crate::partition::Transition;
use crate::partition::WflowTarget;
use crate::scheduler::DurableDeadline;

#[cfg(any(test, feature = "test-harness"))]
pub mod laws;
pub mod memory;
#[cfg(test)]
mod tests;

/// Header returned when opening a partition log, bumping `authority_epoch` to fence prior writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogHeader {
    pub partition_incarnation: u64,
    pub authority_epoch: u64,
    pub frontier_lsn: Lsn,
    pub archived_lsn: Lsn,
    pub trimmed_lsn: Lsn,
}

/// One durable log entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub lsn: Lsn,
    pub bytes: Vec<u8>,
}

/// A bounded page of log entries returned by [`LogStore::read_range`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogPage {
    pub entries: Vec<LogEntry>,
    /// Next LSN to pass to `read_range` if more entries exist up to `frontier_lsn`.
    pub next_lsn: Option<Lsn>,
    pub frontier_lsn: Lsn,
}

/// Progress returned by one bounded [`LogStore::trim_through`] page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrimProgress {
    pub trimmed_lsn: Lsn,
    pub trimmed_count: usize,
    pub more_remaining: bool,
}

/// Errors returned by [`LogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogError {
    /// Another writer opened the partition at a higher `authority_epoch`.
    Fenced {
        expected_epoch: u64,
        actual_epoch: u64,
    },
    /// `expected_lsn` did not match `frontier_lsn + 1`.
    SequenceMismatch {
        expected_lsn: Lsn,
        actual_frontier: Lsn,
    },
    /// Transient failure where the entry definitely did NOT commit (safe to retry).
    NotCommitted { message: String },
    /// Commit outcome is unknown; the driver must halt/re-open and re-read ground truth.
    Ambiguous { message: String },
    /// Storage corruption or invalid persisted data.
    Corrupt { message: String },
}

/// Append-only ground-truth partition log.
pub trait LogStore {
    /// Open `partition_incarnation`, atomically incrementing `authority_epoch` to fence older
    /// writers.
    fn open(&self, partition_incarnation: u64)
    -> impl Future<Output = Result<LogHeader, LogError>>;

    /// Append one entry at `expected_lsn == frontier_lsn + 1` under `authority_epoch`.
    fn append(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        expected_lsn: Lsn,
        entry_bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Lsn, LogError>>;

    /// Read up to `limit` entries starting at `from_lsn` in strictly ascending LSN order.
    fn read_range(
        &self,
        partition_incarnation: u64,
        from_lsn: Lsn,
        limit: usize,
    ) -> impl Future<Output = Result<LogPage, LogError>>;

    /// Delete up to `page_size` log entries with `lsn <= archived_lsn`, fenced by
    /// `authority_epoch`. Never deletes entries above `archived_lsn` or `frontier_lsn`.
    fn trim_through(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        archived_lsn: Lsn,
        page_size: usize,
    ) -> impl Future<Output = Result<TrimProgress, LogError>>;
}

/// Committed snapshot pointer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapPointer {
    pub cut_lsn: Lsn,
    pub snap_ref: String,
}

/// Snapshot payload loaded via [`SnapStore::load_latest`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedSnapshot {
    pub cut_lsn: Lsn,
    pub snap_ref: String,
    pub bytes: Vec<u8>,
}

/// Errors returned by [`SnapStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapError {
    /// Attempted to commit a pointer at or below the current committed `cut_lsn`.
    StaleCut {
        requested_lsn: Lsn,
        current_lsn: Lsn,
    },
    /// Referenced snapshot blob does not exist.
    NotFound { snap_ref: String },
    /// Transient storage unavailability.
    Unavailable { message: String },
    /// Snapshot data corruption.
    Corrupt { message: String },
}

/// Decoupled snapshot blob store with monotonic pointer CAS.
pub trait SnapStore {
    /// Upload snapshot bytes for `cut_lsn` without advancing the latest pointer.
    fn put_snapshot(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<String, SnapError>>;

    /// Monotonically advance the partition's latest pointer to `(cut_lsn, snap_ref)`.
    fn commit_pointer(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        snap_ref: &str,
    ) -> impl Future<Output = Result<SnapPointer, SnapError>>;

    /// Load the latest committed snapshot (never an uncommitted upload).
    fn load_latest(
        &self,
        partition_incarnation: u64,
    ) -> impl Future<Output = Result<Option<LoadedSnapshot>, SnapError>>;

    /// Delete snapshot blobs strictly older than `keep_from_lsn`, never deleting the currently
    /// committed snapshot. Returns the count of deleted blobs.
    fn gc_older_than(
        &self,
        partition_incarnation: u64,
        keep_from_lsn: Lsn,
    ) -> impl Future<Output = Result<usize, SnapError>>;
}

/// Classification of a materialized observation change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchChangeKind {
    JobUpdated,
    ReceiptSettled,
    ReceiptPruned,
    SnapshotReset,
}

/// One entry in the monotonic observation stream returned by [`MaterializedStore::watch_since`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchChange {
    pub rev: u64,
    pub lsn: Lsn,
    pub key: String,
    pub kind: WatchChangeKind,
}

/// Result of [`MaterializedStore::watch_since`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchPage {
    pub rev: u64,
    pub changes: Vec<WatchChange>,
}

/// Errors returned by [`MaterializedStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MaterializedError {
    /// `lsn` skipped ahead of `applied_lsn + 1`.
    SequenceMismatch { expected_lsn: Lsn, actual_lsn: Lsn },
    /// Transient storage unavailability.
    Unavailable { message: String },
    /// Storage corruption.
    Corrupt { message: String },
}

/// Rebuildable indexed read model derived from [`SnapStore`] + [`LogStore`].
pub trait MaterializedStore {
    fn applied_lsn(
        &self,
        partition_incarnation: u64,
    ) -> impl Future<Output = Result<Lsn, MaterializedError>>;

    /// Apply `transition` at `lsn == applied_lsn + 1` (idempotent if `lsn <= applied_lsn`).
    /// Returns the new monotonic observation revision `rev`.
    fn apply(
        &self,
        partition_incarnation: u64,
        lsn: Lsn,
        transition: &Transition,
    ) -> impl Future<Output = Result<u64, MaterializedError>>;

    /// Replace the partition's entire materialized state from a snapshot at `snapshot.cut_lsn`.
    fn reset_from_snapshot(
        &self,
        partition_incarnation: u64,
        snapshot: &PartitionStateSnapshot,
    ) -> impl Future<Output = Result<u64, MaterializedError>>;

    fn get_job(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> impl Future<Output = Result<Option<Job>, MaterializedError>>;

    fn get_receipt(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> impl Future<Output = Result<Option<Receipt>, MaterializedError>>;

    fn load_active_jobs(
        &self,
        partition_incarnation: u64,
    ) -> impl Future<Output = Result<Vec<(String, Job)>, MaterializedError>>;

    /// Return up to `limit` due `Timer` and `Retry` deadlines (`fire_at_ms <= now_ms`) ordered by
    /// `(fire_at_ms, deadline)`.
    fn due_deadlines(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(u64, DurableDeadline)>, MaterializedError>>;

    /// Return up to `limit` expired receipts (`retained_until_ms <= now_ms`) ordered by
    /// `(retained_until_ms, key)`.
    fn expired_receipts(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(u64, String)>, MaterializedError>>;

    /// Counts of live jobs pinned to each [`WflowTarget`], excluding settled receipts.
    fn live_pins(
        &self,
        partition_incarnation: u64,
    ) -> impl Future<Output = Result<BTreeMap<WflowTarget, usize>, MaterializedError>>;

    /// Return up to `limit` observation changes with `rev > after_rev`.
    fn watch_since(
        &self,
        partition_incarnation: u64,
        after_rev: u64,
        limit: usize,
    ) -> impl Future<Output = Result<WatchPage, MaterializedError>>;
}

/// Errors returned by [`rebuild_from_stores`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebuildError {
    Log(LogError),
    Snap(SnapError),
    Materialized(MaterializedError),
    Decode { message: String },
}

/// Rebuild both [`PartitionMachine`] and `materialized` from `snap` + `log` suffix.
pub async fn rebuild_from_stores<L, S, M>(
    partition_incarnation: u64,
    authority_epoch: u64,
    default_policy: InvocationRetryPolicy,
    log: &L,
    snap: &S,
    materialized: &M,
    page_size: usize,
) -> Result<PartitionMachine, RebuildError>
where
    L: LogStore,
    S: SnapStore,
    M: MaterializedStore,
{
    let page_size = page_size.max(1);
    let loaded = snap
        .load_latest(partition_incarnation)
        .await
        .map_err(RebuildError::Snap)?;

    let mut machine = match loaded {
        Some(snapshot_blob) => {
            let parsed: PartitionStateSnapshot = serde_json::from_slice(&snapshot_blob.bytes)
                .map_err(|err| RebuildError::Decode {
                    message: err.to_string(),
                })?;
            materialized
                .reset_from_snapshot(partition_incarnation, &parsed)
                .await
                .map_err(RebuildError::Materialized)?;
            PartitionMachine::from_snapshot(parsed, authority_epoch, default_policy)
        }
        None => {
            let empty = PartitionStateSnapshot {
                partition_incarnation,
                cut_lsn: 0,
                next_incarnation: 1,
                jobs: BTreeMap::new(),
                receipts: BTreeMap::new(),
            };
            materialized
                .reset_from_snapshot(partition_incarnation, &empty)
                .await
                .map_err(RebuildError::Materialized)?;
            PartitionMachine::new(partition_incarnation, authority_epoch, default_policy)
        }
    };

    let mut cursor = machine.last_lsn().saturating_add(1);
    loop {
        let page = log
            .read_range(partition_incarnation, cursor, page_size)
            .await
            .map_err(RebuildError::Log)?;
        for entry in &page.entries {
            let transition: Transition =
                serde_json::from_slice(&entry.bytes).map_err(|err| RebuildError::Decode {
                    message: err.to_string(),
                })?;
            machine.apply(entry.lsn, transition.clone());
            materialized
                .apply(partition_incarnation, entry.lsn, &transition)
                .await
                .map_err(RebuildError::Materialized)?;
        }
        match page.next_lsn {
            Some(next) => cursor = next,
            None => break,
        }
    }

    Ok(machine)
}
