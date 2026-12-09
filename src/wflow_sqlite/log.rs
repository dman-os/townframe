//! SQLite implementation of [`LogStore`].
//!
//! Pre-commit SQL failures map to [`LogError::NotCommitted`] (the write definitely did not land);
//! commit failures map to [`LogError::Ambiguous`] (the caller must re-read ground truth before
//! writing again).

use sqlite_rs::Executor;
use sqlite_rs::SqliteDb;
use wflow_core::partition::Lsn;
use wflow_core::store::LogEntry;
use wflow_core::store::LogError;
use wflow_core::store::LogHeader;
use wflow_core::store::LogPage;
use wflow_core::store::LogStore;
use wflow_core::store::TrimProgress;

use crate::conv::clamp_u64_to_i64;
use crate::conv::clamp_usize_to_i64;
use crate::conv::i64_to_u64;
use crate::conv::u64_to_i64;
use crate::sqlite::queries;

/// Append-only partition log backed by any [`SqliteDb`].
#[derive(Debug, Clone)]
pub struct SqliteLogStore<D> {
    db: D,
}

impl<D> SqliteLogStore<D> {
    pub fn new(db: D) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &D {
        &self.db
    }
}

fn not_committed(err: impl std::fmt::Display) -> LogError {
    LogError::NotCommitted {
        message: err.to_string(),
    }
}

fn ambiguous(err: impl std::fmt::Display) -> LogError {
    LogError::Ambiguous {
        message: err.to_string(),
    }
}

struct LogMeta {
    authority_epoch: u64,
    frontier_lsn: Lsn,
    archived_lsn: Lsn,
    trimmed_lsn: Lsn,
}

async fn load_meta(
    db: &impl sqlite_rs::QueryExecutor,
    partition_i64: i64,
) -> Result<LogMeta, LogError> {
    let row = queries::log_meta_get(db, partition_i64)
        .await
        .map_err(not_committed)?;
    match row {
        Some(row) => Ok(LogMeta {
            authority_epoch: i64_to_u64(row.authority_epoch, "authority_epoch")
                .map_err(not_committed)?,
            frontier_lsn: i64_to_u64(row.frontier_lsn, "frontier_lsn").map_err(not_committed)?,
            archived_lsn: i64_to_u64(row.archived_lsn, "archived_lsn").map_err(not_committed)?,
            trimmed_lsn: i64_to_u64(row.trimmed_lsn, "trimmed_lsn").map_err(not_committed)?,
        }),
        None => Ok(LogMeta {
            authority_epoch: 0,
            frontier_lsn: 0,
            archived_lsn: 0,
            trimmed_lsn: 0,
        }),
    }
}

async fn store_meta(
    tx: &impl Executor,
    partition_i64: i64,
    meta: &LogMeta,
) -> Result<(), LogError> {
    queries::log_meta_upsert(
        tx,
        partition_i64,
        u64_to_i64(meta.authority_epoch, "authority_epoch").map_err(not_committed)?,
        u64_to_i64(meta.frontier_lsn, "frontier_lsn").map_err(not_committed)?,
        u64_to_i64(meta.archived_lsn, "archived_lsn").map_err(not_committed)?,
        u64_to_i64(meta.trimmed_lsn, "trimmed_lsn").map_err(not_committed)?,
    )
    .await
    .map_err(not_committed)?;
    Ok(())
}

/// Append one log entry inside an existing write transaction.
///
/// Used both by [`SqliteLogStore::append`] and by [`crate::SqliteWflowStore::commit_transition_atomic`].
pub async fn append_in<W: Executor>(
    tx: &W,
    partition_incarnation: u64,
    authority_epoch: u64,
    expected_lsn: Lsn,
    entry_bytes: Vec<u8>,
) -> Result<Lsn, LogError> {
    let partition_i64 = u64_to_i64(partition_incarnation, "partition_incarnation")
        .map_err(not_committed)?;
    let mut meta = load_meta(tx, partition_i64).await?;
    if meta.authority_epoch != authority_epoch {
        return Err(LogError::Fenced {
            expected_epoch: authority_epoch,
            actual_epoch: meta.authority_epoch,
        });
    }
    let next = meta.frontier_lsn.saturating_add(1);
    if expected_lsn != next {
        return Err(LogError::SequenceMismatch {
            expected_lsn,
            actual_frontier: meta.frontier_lsn,
        });
    }
    let lsn_i64 = u64_to_i64(expected_lsn, "lsn").map_err(not_committed)?;
    queries::log_entry_insert(tx, partition_i64, lsn_i64, entry_bytes)
        .await
        .map_err(not_committed)?;
    meta.frontier_lsn = expected_lsn;
    store_meta(tx, partition_i64, &meta).await?;
    Ok(expected_lsn)
}

impl<D: SqliteDb> LogStore for SqliteLogStore<D> {
    async fn open(&self, partition_incarnation: u64) -> Result<LogHeader, LogError> {
        let partition_i64 = u64_to_i64(partition_incarnation, "partition_incarnation")
            .map_err(not_committed)?;
        let tx = self.db.begin_write().await.map_err(not_committed)?;
        let result = async {
            let mut meta = load_meta(&tx, partition_i64).await?;
            meta.authority_epoch = meta.authority_epoch.saturating_add(1);
            store_meta(&tx, partition_i64, &meta).await?;
            Ok(LogHeader {
                partition_incarnation,
                authority_epoch: meta.authority_epoch,
                frontier_lsn: meta.frontier_lsn,
                archived_lsn: meta.archived_lsn,
                trimmed_lsn: meta.trimmed_lsn,
            })
        }
        .await;
        match result {
            Ok(header) => {
                D::commit(tx).await.map_err(ambiguous)?;
                Ok(header)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn append(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        expected_lsn: Lsn,
        entry_bytes: Vec<u8>,
    ) -> Result<Lsn, LogError> {
        let tx = self.db.begin_write().await.map_err(not_committed)?;
        match append_in(
            &tx,
            partition_incarnation,
            authority_epoch,
            expected_lsn,
            entry_bytes,
        )
        .await
        {
            Ok(lsn) => {
                D::commit(tx).await.map_err(ambiguous)?;
                Ok(lsn)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn read_range(
        &self,
        partition_incarnation: u64,
        from_lsn: Lsn,
        limit: usize,
    ) -> Result<LogPage, LogError> {
        let partition_i64 = u64_to_i64(partition_incarnation, "partition_incarnation")
            .map_err(not_committed)?;
        let read = self.db.begin_read().await.map_err(not_committed)?;
        let result = async {
            let meta = load_meta(&read, partition_i64).await?;
            let fetch_limit = clamp_usize_to_i64(limit.saturating_add(1));
            let rows = queries::log_entries_range(
                &read,
                partition_i64,
                clamp_u64_to_i64(from_lsn),
                fetch_limit,
            )
            .await
            .map_err(not_committed)?;

            let mut entries = Vec::with_capacity(rows.len().min(limit));
            let mut next_lsn = None;
            for (idx, row) in rows.into_iter().enumerate() {
                let lsn = i64_to_u64(row.lsn, "lsn").map_err(not_committed)?;
                if idx < limit {
                    entries.push(LogEntry {
                        lsn,
                        bytes: row.bytes,
                    });
                } else {
                    next_lsn = Some(lsn);
                    break;
                }
            }
            Ok(LogPage {
                entries,
                next_lsn,
                frontier_lsn: meta.frontier_lsn,
            })
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, not_committed)
    }

    async fn trim_through(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        archived_lsn: Lsn,
        page_size: usize,
    ) -> Result<TrimProgress, LogError> {
        let partition_i64 = u64_to_i64(partition_incarnation, "partition_incarnation")
            .map_err(not_committed)?;
        let tx = self.db.begin_write().await.map_err(not_committed)?;
        let result = async {
            let mut meta = load_meta(&tx, partition_i64).await?;
            if meta.authority_epoch != authority_epoch {
                return Err(LogError::Fenced {
                    expected_epoch: authority_epoch,
                    actual_epoch: meta.authority_epoch,
                });
            }
            let target = archived_lsn.min(meta.frontier_lsn);
            if target > meta.archived_lsn {
                meta.archived_lsn = target;
            }
            let target_i64 = clamp_u64_to_i64(target);
            let lsns = queries::log_entries_trim_lsns(
                &tx,
                partition_i64,
                target_i64,
                clamp_usize_to_i64(page_size),
            )
            .await
            .map_err(not_committed)?;
            let trimmed_count = lsns.len();
            if let Some(&max_lsn_i64) = lsns.last() {
                queries::log_entries_delete_through(&tx, partition_i64, max_lsn_i64)
                    .await
                    .map_err(not_committed)?;
                let max_lsn = i64_to_u64(max_lsn_i64, "lsn").map_err(not_committed)?;
                if max_lsn > meta.trimmed_lsn {
                    meta.trimmed_lsn = max_lsn;
                }
            }
            let more_remaining = queries::log_entries_has_through(&tx, partition_i64, target_i64)
                .await
                .map_err(not_committed)?
                .is_some();
            if !more_remaining && target > meta.trimmed_lsn {
                meta.trimmed_lsn = target;
            }
            store_meta(&tx, partition_i64, &meta).await?;
            Ok(TrimProgress {
                trimmed_lsn: meta.trimmed_lsn,
                trimmed_count,
                more_remaining,
            })
        }
        .await;
        match result {
            Ok(progress) => {
                D::commit(tx).await.map_err(ambiguous)?;
                Ok(progress)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }
}
