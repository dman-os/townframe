//! Integer and enum-tag conversions for SQLite storage.

use wflow_core::store::WatchChangeKind;

pub const DEADLINE_KIND_TIMER: i64 = 0;
pub const DEADLINE_KIND_RETRY: i64 = 1;

pub const WATCH_KIND_JOB_UPDATED: i64 = 0;
pub const WATCH_KIND_RECEIPT_SETTLED: i64 = 1;
pub const WATCH_KIND_RECEIPT_PRUNED: i64 = 2;
pub const WATCH_KIND_SNAPSHOT_RESET: i64 = 3;

pub fn u64_to_i64(value: u64, field: &str) -> Result<i64, String> {
    i64::try_from(value).map_err(|_| format!("{field} value {value} overflows sqlite i64"))
}

pub fn i64_to_u64(value: i64, field: &str) -> Result<u64, String> {
    u64::try_from(value).map_err(|_| format!("negative {field} in sqlite: {value}"))
}

pub fn i64_to_usize(value: i64, field: &str) -> Result<usize, String> {
    usize::try_from(value).map_err(|_| format!("out-of-range {field} in sqlite: {value}"))
}

/// Clamp upper-bound query filters (`now_ms`, `keep_from_lsn`, `archived_lsn`, `limit`) to
/// `i64::MAX` so callers passing `u64::MAX` match every valid stored integer instead of failing.
pub fn clamp_u64_to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

pub fn clamp_usize_to_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

pub fn watch_kind_to_i64(kind: WatchChangeKind) -> i64 {
    match kind {
        WatchChangeKind::JobUpdated => WATCH_KIND_JOB_UPDATED,
        WatchChangeKind::ReceiptSettled => WATCH_KIND_RECEIPT_SETTLED,
        WatchChangeKind::ReceiptPruned => WATCH_KIND_RECEIPT_PRUNED,
        WatchChangeKind::SnapshotReset => WATCH_KIND_SNAPSHOT_RESET,
    }
}

pub fn i64_to_watch_kind(value: i64) -> Result<WatchChangeKind, String> {
    match value {
        WATCH_KIND_JOB_UPDATED => Ok(WatchChangeKind::JobUpdated),
        WATCH_KIND_RECEIPT_SETTLED => Ok(WatchChangeKind::ReceiptSettled),
        WATCH_KIND_RECEIPT_PRUNED => Ok(WatchChangeKind::ReceiptPruned),
        WATCH_KIND_SNAPSHOT_RESET => Ok(WatchChangeKind::SnapshotReset),
        other => Err(format!("unknown watch change kind in sqlite: {other}")),
    }
}

pub fn finish_read<T, E, M>(
    res: Result<T, E>,
    end: sqlite_rs::SqlResult<()>,
    map_err: M,
) -> Result<T, E>
where
    M: FnOnce(sqlite_rs::SqlError) -> E,
{
    match res {
        Ok(val) => {
            end.map_err(map_err)?;
            Ok(val)
        }
        Err(err) => {
            drop(end);
            Err(err)
        }
    }
}
