//! SQLite implementation of [`SnapStore`].

use sqlite_rs::SqliteDb;
use wflow_core::partition::Lsn;
use wflow_core::store::LoadedSnapshot;
use wflow_core::store::SnapError;
use wflow_core::store::SnapPointer;
use wflow_core::store::SnapStore;

use crate::conv::clamp_u64_to_i64;
use crate::conv::i64_to_u64;
use crate::conv::u64_to_i64;
use crate::sqlite::queries;

/// Decoupled snapshot blob + monotonic pointer store backed by any [`SqliteDb`].
#[derive(Debug, Clone)]
pub struct SqliteSnapStore<D> {
    db: D,
}

impl<D> SqliteSnapStore<D> {
    pub fn new(db: D) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &D {
        &self.db
    }
}

fn storage_err(err: impl std::fmt::Display) -> SnapError {
    SnapError::Unavailable {
        message: err.to_string(),
    }
}

impl<D: SqliteDb> SnapStore for SqliteSnapStore<D> {
    async fn put_snapshot(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        bytes: Vec<u8>,
    ) -> Result<String, SnapError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let cut_i64 = u64_to_i64(cut_lsn, "cut_lsn").map_err(storage_err)?;
        let tx = self.db.begin_write().await.map_err(storage_err)?;
        let result = async {
            let cur_id = queries::snap_meta_get(&tx, partition_i64)
                .await
                .map_err(storage_err)?
                .map(|v| i64_to_u64(v, "next_id"))
                .transpose()
                .map_err(storage_err)?
                .unwrap_or(0);
            let next_id = cur_id.saturating_add(1);
            let next_id_i64 = u64_to_i64(next_id, "next_id").map_err(storage_err)?;
            queries::snap_meta_upsert(&tx, partition_i64, next_id_i64)
                .await
                .map_err(storage_err)?;
            let snap_ref = format!("snap-{partition_incarnation}-{cut_lsn}-{next_id}");
            queries::snap_blob_insert(&tx, partition_i64, snap_ref.clone(), cut_i64, bytes)
                .await
                .map_err(storage_err)?;
            Ok(snap_ref)
        }
        .await;
        match result {
            Ok(snap_ref) => {
                D::commit(tx).await.map_err(storage_err)?;
                Ok(snap_ref)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn commit_pointer(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        snap_ref: &str,
    ) -> Result<SnapPointer, SnapError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let cut_i64 = u64_to_i64(cut_lsn, "cut_lsn").map_err(storage_err)?;
        let tx = self.db.begin_write().await.map_err(storage_err)?;
        let result = async {
            let Some(blob) = queries::snap_blob_get(&tx, partition_i64, snap_ref.to_owned())
                .await
                .map_err(storage_err)?
            else {
                return Err(SnapError::NotFound {
                    snap_ref: snap_ref.to_owned(),
                });
            };
            let blob_lsn = i64_to_u64(blob.cut_lsn, "cut_lsn").map_err(storage_err)?;
            if blob_lsn != cut_lsn {
                return Err(SnapError::Corrupt {
                    message: format!(
                        "snap_ref {snap_ref} recorded at lsn {blob_lsn}, cannot commit at {cut_lsn}"
                    ),
                });
            }
            if let Some(cur) = queries::snap_pointer_get(&tx, partition_i64)
                .await
                .map_err(storage_err)?
            {
                let cur_lsn = i64_to_u64(cur.cut_lsn, "cut_lsn").map_err(storage_err)?;
                if cur_lsn == cut_lsn && cur.snap_ref == snap_ref {
                    return Ok(SnapPointer {
                        cut_lsn: cur_lsn,
                        snap_ref: cur.snap_ref,
                    });
                }
                if cut_lsn <= cur_lsn {
                    return Err(SnapError::StaleCut {
                        requested_lsn: cut_lsn,
                        current_lsn: cur_lsn,
                    });
                }
            }
            queries::snap_pointer_upsert(&tx, partition_i64, cut_i64, snap_ref.to_owned())
                .await
                .map_err(storage_err)?;
            Ok(SnapPointer {
                cut_lsn,
                snap_ref: snap_ref.to_owned(),
            })
        }
        .await;
        match result {
            Ok(pointer) => {
                D::commit(tx).await.map_err(storage_err)?;
                Ok(pointer)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }

    async fn load_latest(
        &self,
        partition_incarnation: u64,
    ) -> Result<Option<LoadedSnapshot>, SnapError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let read = self.db.begin_read().await.map_err(storage_err)?;
        let result = async {
            let Some(ptr) = queries::snap_pointer_get(&read, partition_i64)
                .await
                .map_err(storage_err)?
            else {
                return Ok(None);
            };
            let cut_lsn = i64_to_u64(ptr.cut_lsn, "cut_lsn").map_err(storage_err)?;
            let Some(blob) = queries::snap_blob_get(&read, partition_i64, ptr.snap_ref.clone())
                .await
                .map_err(storage_err)?
            else {
                return Err(SnapError::Corrupt {
                    message: format!("committed pointer {} missing blob", ptr.snap_ref),
                });
            };
            Ok(Some(LoadedSnapshot {
                cut_lsn,
                snap_ref: ptr.snap_ref,
                bytes: blob.bytes,
            }))
        }
        .await;
        let end = D::end_read(read).await;
        crate::conv::finish_read(result, end, storage_err)
    }

    async fn gc_older_than(
        &self,
        partition_incarnation: u64,
        keep_from_lsn: Lsn,
    ) -> Result<usize, SnapError> {
        let partition_i64 =
            u64_to_i64(partition_incarnation, "partition_incarnation").map_err(storage_err)?;
        let tx = self.db.begin_write().await.map_err(storage_err)?;
        let result = async {
            let ptr = queries::snap_pointer_get(&tx, partition_i64)
                .await
                .map_err(storage_err)?;
            let (cutoff, active_ref) = match ptr {
                Some(ptr) => {
                    let cur_lsn = i64_to_u64(ptr.cut_lsn, "cut_lsn").map_err(storage_err)?;
                    (keep_from_lsn.min(cur_lsn), Some(ptr.snap_ref))
                }
                None => (keep_from_lsn, None),
            };
            let res = queries::snap_gc_delete(
                &tx,
                partition_i64,
                clamp_u64_to_i64(cutoff),
                active_ref,
            )
            .await
            .map_err(storage_err)?;
            Ok(usize::try_from(res.rows_affected).unwrap_or(usize::MAX))
        }
        .await;
        match result {
            Ok(deleted) => {
                D::commit(tx).await.map_err(storage_err)?;
                Ok(deleted)
            }
            Err(err) => {
                drop(D::rollback(tx).await);
                Err(err)
            }
        }
    }
}
