//! SQLite implementation of [`MaterializedStore`].
//!
//! Every [`Transition`] touches at most one job key, so [`apply_in`] loads only that key's job and
//! receipt rows, delegates state reduction to a single-key [`PartitionMachine`], and writes back
//! only the touched rows and indexes (O(1) SQL per transition, zero duplicated reducer logic).

use std::collections::BTreeMap;

use sqlite_rs::Executor;
use sqlite_rs::SqliteDb;
use wflow_core::partition::InvocationRetryPolicy;
use wflow_core::partition::Job;
use wflow_core::partition::JobPhase;
use wflow_core::partition::Lsn;
use wflow_core::partition::PartitionMachine;
use wflow_core::partition::PartitionStateSnapshot;
use wflow_core::partition::Receipt;
use wflow_core::partition::Transition;
use wflow_core::partition::WflowTarget;
use wflow_core::scheduler::DurableDeadline;
use wflow_core::store::MaterializedError;
use wflow_core::store::MaterializedStore;
use wflow_core::store::WatchChange;
use wflow_core::store::WatchChangeKind;
use wflow_core::store::WatchPage;

use crate::conv::DEADLINE_KIND_RETRY;
use crate::conv::DEADLINE_KIND_TIMER;
use crate::conv::clamp_u64_to_i64;
use crate::conv::clamp_usize_to_i64;
use crate::conv::i64_to_u64;
use crate::conv::i64_to_usize;
use crate::conv::i64_to_watch_kind;
use crate::conv::u64_to_i64;
use crate::conv::watch_kind_to_i64;
use crate::sqlite::queries;

/// Rebuildable indexed read model backed by any [`SqliteDb`].
#[derive(Debug, Clone)]
pub struct SqliteMaterializedStore<D> {
    db: D,
}

impl<D> SqliteMaterializedStore<D> {
    pub fn new(db: D) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &D {
        &self.db
    }
}

fn storage_err(err: impl std::fmt::Display) -> MaterializedError {
    MaterializedError::Unavailable {
        message: err.to_string(),
    }
}

struct MatMeta {
    applied_lsn: Lsn,
    next_incarnation: u64,
    rev: u64,
}

async fn load_meta(
    db: &impl sqlite_rs::QueryExecutor,
    partition_i64: i64,
) -> Result<MatMeta, MaterializedError> {
    let row = queries::mat_meta_get(db, partition_i64)
        .await
        .map_err(storage_err)?;
    match row {
        Some(row) => Ok(MatMeta {
            applied_lsn: i64_to_u64(row.applied_lsn, "applied_lsn").map_err(storage_err)?,
            next_incarnation: i64_to_u64(row.next_incarnation, "next_incarnation")
                .map_err(storage_err)?,
            rev: i64_to_u64(row.rev, "rev").map_err(storage_err)?,
        }),
        None => Ok(MatMeta {
            applied_lsn: 0,
            next_incarnation: 1,
            rev: 0,
        }),
    }
}

async fn store_meta(
    tx: &impl Executor,
    partition_i64: i64,
    meta: &MatMeta,
) -> Result<(), MaterializedError> {
    queries::mat_meta_upsert(
        tx,
        partition_i64,
        u64_to_i64(meta.applied_lsn, "applied_lsn").map_err(storage_err)?,
        u64_to_i64(meta.next_incarnation, "next_incarnation").map_err(storage_err)?,
        u64_to_i64(meta.rev, "rev").map_err(storage_err)?,
    )
    .await
    .map_err(storage_err)?;
    Ok(())
}

async fn write_job_and_deadline(
    tx: &impl Executor,
    partition_i64: i64,
    key: &str,
    job: &Job,
) -> Result<(), MaterializedError> {
    let job_json = serde_json::to_string(job).map_err(storage_err)?;
    queries::mat_job_upsert(
        tx,
        partition_i64,
        key.to_owned(),
        job.target.wflow_key.clone(),
        job.target.pin.clone(),
        job_json,
    )
    .await
    .map_err(storage_err)?;

    match &job.phase {
        JobPhase::Waiting { wait, .. } if wait.deadline_ms.is_some() => {
            let fire_at = wait.deadline_ms.expect("checked is_some");
            queries::mat_deadline_upsert(
                tx,
                partition_i64,
                key.to_owned(),
                DEADLINE_KIND_TIMER,
                u64_to_i64(wait.step, "step_index").map_err(storage_err)?,
                u64_to_i64(fire_at, "fire_at_ms").map_err(storage_err)?,
            )
            .await
            .map_err(storage_err)?;
        }
        JobPhase::RetryBackoff { fire_at_ms, .. } => {
            queries::mat_deadline_upsert(
                tx,
                partition_i64,
                key.to_owned(),
                DEADLINE_KIND_RETRY,
                0,
                u64_to_i64(*fire_at_ms, "fire_at_ms").map_err(storage_err)?,
            )
            .await
            .map_err(storage_err)?;
        }
        _ => {
            queries::mat_deadline_delete(tx, partition_i64, key.to_owned())
                .await
                .map_err(storage_err)?;
        }
    }
    Ok(())
}

async fn write_receipt(
    tx: &impl Executor,
    partition_i64: i64,
    key: &str,
    receipt: &Receipt,
) -> Result<(), MaterializedError> {
    let receipt_json = serde_json::to_string(receipt).map_err(storage_err)?;
    queries::mat_receipt_upsert(
        tx,
        partition_i64,
        key.to_owned(),
        u64_to_i64(receipt.retained_until_ms, "retained_until_ms").map_err(storage_err)?,
        receipt_json,
    )
    .await
    .map_err(storage_err)?;
    Ok(())
}

/// Apply one committed transition to the materialized tables inside an existing write transaction.
///
/// Used both by [`SqliteMaterializedStore::apply`] and by
/// [`crate::SqliteWflowStore::commit_transition_atomic`].
pub async fn apply_in<W: Executor>(
    tx: &W,
    partition_incarnation: u64,
    lsn: Lsn,
    transition: &Transition,
) -> Result<u64, MaterializedError> {
    let partition_i64 =
        u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
    let mut meta = load_meta(tx, partition_i64).await?;
    if lsn <= meta.applied_lsn {
        return Ok(meta.rev);
    }
    let expected = meta.applied_lsn.saturating_add(1);
    if lsn != expected {
        return Err(MaterializedError::SequenceMismatch {
            expected_lsn: expected,
            actual_lsn: lsn,
        });
    }

    let key = transition.key().to_owned();
    let mut jobs = BTreeMap::new();
    if let Some(job_json) = queries::mat_job_get(tx, partition_i64, key.clone())
        .await
        .map_err(storage_err)?
    {
        let job: Job = serde_json::from_str(&job_json).map_err(storage_err)?;
        jobs.insert(key.clone(), job);
    }
    let mut receipts = BTreeMap::new();
    if let Some(receipt_json) = queries::mat_receipt_get(tx, partition_i64, key.clone())
        .await
        .map_err(storage_err)?
    {
        let receipt: Receipt = serde_json::from_str(&receipt_json).map_err(storage_err)?;
        receipts.insert(key.clone(), receipt);
    }

    let mut machine = PartitionMachine::from_snapshot(
        PartitionStateSnapshot {
            partition_incarnation,
            cut_lsn: meta.applied_lsn,
            next_incarnation: meta.next_incarnation,
            jobs,
            receipts,
        },
        0,
        InvocationRetryPolicy::bounded_default(),
    );
    machine.apply(lsn, transition.clone());

    if let Some(job) = machine.job(&key) {
        write_job_and_deadline(tx, partition_i64, &key, job).await?;
    } else {
        queries::mat_job_delete(tx, partition_i64, key.clone())
            .await
            .map_err(storage_err)?;
        queries::mat_deadline_delete(tx, partition_i64, key.clone())
            .await
            .map_err(storage_err)?;
    }

    if let Some(receipt) = machine.receipt(&key) {
        write_receipt(tx, partition_i64, &key, receipt).await?;
    } else {
        queries::mat_receipt_delete(tx, partition_i64, key.clone())
            .await
            .map_err(storage_err)?;
    }

    meta.applied_lsn = lsn;
    meta.next_incarnation = machine.next_incarnation();
    meta.rev = meta.rev.saturating_add(1);
    store_meta(tx, partition_i64, &meta).await?;

    let watch_kind = match transition {
        Transition::Settled { .. } => WatchChangeKind::ReceiptSettled,
        Transition::Pruned { .. } => WatchChangeKind::ReceiptPruned,
        _ => WatchChangeKind::JobUpdated,
    };
    queries::mat_watch_insert(
        tx,
        partition_i64,
        u64_to_i64(meta.rev, "rev").map_err(storage_err)?,
        u64_to_i64(lsn, "lsn").map_err(storage_err)?,
        key,
        watch_kind_to_i64(watch_kind),
    )
    .await
    .map_err(storage_err)?;

    Ok(meta.rev)
}

impl<D: SqliteDb> MaterializedStore for SqliteMaterializedStore<D> {
    async fn applied_lsn(&self, partition_incarnation: u64) -> Result<Lsn, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let res = load_meta(&read, partition_i64).await.map(|m| m.applied_lsn);
        let end = D::end_read(read).await;
        crate::conv::finish_read(res, end, storage_err)
    }

    async fn apply(
        &self,
        partition_incarnation: u64,
        lsn: Lsn,
        transition: &Transition,
    ) -> Result<u64, MaterializedError> {
        let tx = self.db.begin_write().await.map_err(storage_err)?;
        match apply_in(&tx, partition_incarnation, lsn, transition).await {
            Ok(rev) => {
                D::commit(tx).await.map_err(storage_err)?;
                Ok(rev)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn reset_from_snapshot(
        &self,
        partition_incarnation: u64,
        snapshot: &PartitionStateSnapshot,
    ) -> Result<u64, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let tx = self.db.begin_write().await.map_err(storage_err)?;
        let result = async {
            let cur_meta = load_meta(&tx, partition_i64).await?;
            queries::mat_jobs_clear(&tx, partition_i64)
                .await
                .map_err(storage_err)?;
            queries::mat_receipts_clear(&tx, partition_i64)
                .await
                .map_err(storage_err)?;
            queries::mat_deadlines_clear(&tx, partition_i64)
                .await
                .map_err(storage_err)?;

            for (key, job) in &snapshot.jobs {
                write_job_and_deadline(&tx, partition_i64, key, job).await?;
            }
            for (key, receipt) in &snapshot.receipts {
                write_receipt(&tx, partition_i64, key, receipt).await?;
            }

            let new_rev = cur_meta.rev.saturating_add(1);
            let meta = MatMeta {
                applied_lsn: snapshot.cut_lsn,
                next_incarnation: snapshot.next_incarnation,
                rev: new_rev,
            };
            store_meta(&tx, partition_i64, &meta).await?;
            queries::mat_watch_insert(
                &tx,
                partition_i64,
                u64_to_i64(new_rev, "rev").map_err(storage_err)?,
                u64_to_i64(snapshot.cut_lsn, "cut_lsn").map_err(storage_err)?,
                String::new(),
                watch_kind_to_i64(WatchChangeKind::SnapshotReset),
            )
            .await
            .map_err(storage_err)?;
            Ok(new_rev)
        }
        .await;
        match result {
            Ok(rev) => {
                D::commit(tx).await.map_err(storage_err)?;
                Ok(rev)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn get_job(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> Result<Option<Job>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let row = queries::mat_job_get(&read, partition_i64, key.to_owned())
                .await
                .map_err(storage_err)?;
            row.map(|json| serde_json::from_str(&json).map_err(storage_err))
                .transpose()
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn get_receipt(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> Result<Option<Receipt>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let row = queries::mat_receipt_get(&read, partition_i64, key.to_owned())
                .await
                .map_err(storage_err)?;
            row.map(|json| serde_json::from_str(&json).map_err(storage_err))
                .transpose()
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn load_active_jobs(
        &self,
        partition_incarnation: u64,
    ) -> Result<Vec<(String, Job)>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let rows = queries::mat_jobs_all(&read, partition_i64)
                .await
                .map_err(storage_err)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let job: Job = serde_json::from_str(&row.job_json).map_err(storage_err)?;
                out.push((row.job_key, job));
            }
            Ok(out)
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn due_deadlines(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, DurableDeadline)>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let rows = queries::mat_deadlines_due(
                &read,
                partition_i64,
                clamp_u64_to_i64(now_ms),
                clamp_usize_to_i64(limit),
            )
            .await
            .map_err(storage_err)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let fire_at = i64_to_u64(row.fire_at_ms, "fire_at_ms").map_err(storage_err)?;
                let deadline = match row.kind {
                    DEADLINE_KIND_TIMER => DurableDeadline::Timer {
                        key: row.job_key,
                        step: i64_to_u64(row.step_index, "step_index").map_err(storage_err)?,
                    },
                    DEADLINE_KIND_RETRY => DurableDeadline::Retry { key: row.job_key },
                    other => {
                        return Err(storage_err(format!("unknown deadline kind: {other}")));
                    }
                };
                out.push((fire_at, deadline));
            }
            Ok(out)
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn expired_receipts(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, String)>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let rows = queries::mat_receipts_expired(
                &read,
                partition_i64,
                clamp_u64_to_i64(now_ms),
                clamp_usize_to_i64(limit),
            )
            .await
            .map_err(storage_err)?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let retained = i64_to_u64(row.retained_until_ms, "retained_until_ms")
                    .map_err(storage_err)?;
                out.push((retained, row.job_key));
            }
            Ok(out)
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn live_pins(
        &self,
        partition_incarnation: u64,
    ) -> Result<BTreeMap<WflowTarget, usize>, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let rows = queries::mat_live_pins(&read, partition_i64)
                .await
                .map_err(storage_err)?;
            let mut out = BTreeMap::new();
            for row in rows {
                let count = i64_to_usize(row.cnt, "pin count").map_err(storage_err)?;
                out.insert(
                    WflowTarget {
                        wflow_key: row.wflow_key,
                        pin: row.target_pin,
                    },
                    count,
                );
            }
            Ok(out)
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn watch_since(
        &self,
        partition_incarnation: u64,
        after_rev: u64,
        limit: usize,
    ) -> Result<WatchPage, MaterializedError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let meta = load_meta(&read, partition_i64).await?;
            let rows = queries::mat_watch_since(
                &read,
                partition_i64,
                clamp_u64_to_i64(after_rev),
                clamp_usize_to_i64(limit),
            )
            .await
            .map_err(storage_err)?;
            let mut changes = Vec::with_capacity(rows.len());
            for row in rows {
                changes.push(WatchChange {
                    rev: i64_to_u64(row.rev, "rev").map_err(storage_err)?,
                    lsn: i64_to_u64(row.lsn, "lsn").map_err(storage_err)?,
                    key: row.job_key,
                    kind: i64_to_watch_kind(row.kind).map_err(storage_err)?,
                });
            }
            Ok(WatchPage {
                rev: meta.rev,
                changes,
            })
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }
}
