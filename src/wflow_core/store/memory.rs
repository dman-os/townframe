//! In-memory reference implementations of [`LogStore`], [`SnapStore`], and [`MaterializedStore`].
//!
//! Portable across native and `wasm32-unknown-unknown`. Backed by `Arc<std::sync::Mutex<_>>` so
//! they are `Clone + Send + Sync` on native while exercising the exact same trait contracts.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use crate::partition::InvocationRetryPolicy;
use crate::partition::Job;
use crate::partition::JobPhase;
use crate::partition::Lsn;
use crate::partition::PartitionMachine;
use crate::partition::PartitionStateSnapshot;
use crate::partition::Receipt;
use crate::partition::Transition;
use crate::partition::WflowTarget;
use crate::scheduler::DurableDeadline;

use super::LoadedSnapshot;
use super::LogEntry;
use super::LogError;
use super::LogHeader;
use super::LogPage;
use super::LogStore;
use super::MaterializedError;
use super::MaterializedStore;
use super::SnapError;
use super::SnapPointer;
use super::SnapStore;
use super::TrimProgress;
use super::WatchChange;
use super::WatchChangeKind;
use super::WatchPage;

#[derive(Debug, Default)]
struct LogPartition {
    authority_epoch: u64,
    frontier_lsn: Lsn,
    archived_lsn: Lsn,
    trimmed_lsn: Lsn,
    entries: BTreeMap<Lsn, Vec<u8>>,
}

/// In-memory reference [`LogStore`].
#[derive(Debug, Clone, Default)]
pub struct MemoryLogStore {
    inner: Arc<Mutex<BTreeMap<u64, LogPartition>>>,
}

impl MemoryLogStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl LogStore for MemoryLogStore {
    async fn open(&self, partition_incarnation: u64) -> Result<LogHeader, LogError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard.entry(partition_incarnation).or_default();
        part.authority_epoch = part.authority_epoch.saturating_add(1);
        Ok(LogHeader {
            partition_incarnation,
            authority_epoch: part.authority_epoch,
            frontier_lsn: part.frontier_lsn,
            archived_lsn: part.archived_lsn,
            trimmed_lsn: part.trimmed_lsn,
        })
    }

    async fn append(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        expected_lsn: Lsn,
        entry_bytes: Vec<u8>,
    ) -> Result<Lsn, LogError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard.entry(partition_incarnation).or_default();
        if part.authority_epoch != authority_epoch {
            return Err(LogError::Fenced {
                expected_epoch: authority_epoch,
                actual_epoch: part.authority_epoch,
            });
        }
        let next = part.frontier_lsn.saturating_add(1);
        if expected_lsn != next {
            return Err(LogError::SequenceMismatch {
                expected_lsn,
                actual_frontier: part.frontier_lsn,
            });
        }
        part.entries.insert(expected_lsn, entry_bytes);
        part.frontier_lsn = expected_lsn;
        Ok(expected_lsn)
    }

    async fn read_range(
        &self,
        partition_incarnation: u64,
        from_lsn: Lsn,
        limit: usize,
    ) -> Result<LogPage, LogError> {
        let guard = self.inner.lock().unwrap();
        let Some(part) = guard.get(&partition_incarnation) else {
            return Ok(LogPage {
                entries: Vec::new(),
                next_lsn: None,
                frontier_lsn: 0,
            });
        };
        let mut entries = Vec::new();
        let mut iter = part.entries.range(from_lsn..);
        for _ in 0..limit {
            let Some((lsn, bytes)) = iter.next() else {
                break;
            };
            entries.push(LogEntry {
                lsn: *lsn,
                bytes: bytes.clone(),
            });
        }
        let next_lsn = iter.next().map(|(lsn, _)| *lsn);
        Ok(LogPage {
            entries,
            next_lsn,
            frontier_lsn: part.frontier_lsn,
        })
    }

    async fn trim_through(
        &self,
        partition_incarnation: u64,
        authority_epoch: u64,
        archived_lsn: Lsn,
        page_size: usize,
    ) -> Result<TrimProgress, LogError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard.entry(partition_incarnation).or_default();
        if part.authority_epoch != authority_epoch {
            return Err(LogError::Fenced {
                expected_epoch: authority_epoch,
                actual_epoch: part.authority_epoch,
            });
        }
        let target = archived_lsn.min(part.frontier_lsn);
        if target > part.archived_lsn {
            part.archived_lsn = target;
        }
        let keys: Vec<Lsn> = part
            .entries
            .range(..=target)
            .take(page_size)
            .map(|(lsn, _)| *lsn)
            .collect();
        let trimmed_count = keys.len();
        for lsn in &keys {
            part.entries.remove(lsn);
            if *lsn > part.trimmed_lsn {
                part.trimmed_lsn = *lsn;
            }
        }
        let more_remaining = part.entries.range(..=target).next().is_some();
        if !more_remaining && target > part.trimmed_lsn {
            part.trimmed_lsn = target;
        }
        Ok(TrimProgress {
            trimmed_lsn: part.trimmed_lsn,
            trimmed_count,
            more_remaining,
        })
    }
}

#[derive(Debug, Default)]
struct SnapPartition {
    next_id: u64,
    pointer: Option<SnapPointer>,
    blobs: BTreeMap<String, (Lsn, Vec<u8>)>,
}

/// In-memory reference [`SnapStore`].
#[derive(Debug, Clone, Default)]
pub struct MemorySnapStore {
    inner: Arc<Mutex<BTreeMap<u64, SnapPartition>>>,
}

impl MemorySnapStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl SnapStore for MemorySnapStore {
    async fn put_snapshot(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        bytes: Vec<u8>,
    ) -> Result<String, SnapError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard.entry(partition_incarnation).or_default();
        part.next_id = part.next_id.saturating_add(1);
        let snap_ref = format!("snap-{partition_incarnation}-{cut_lsn}-{}", part.next_id);
        part.blobs.insert(snap_ref.clone(), (cut_lsn, bytes));
        Ok(snap_ref)
    }

    async fn commit_pointer(
        &self,
        partition_incarnation: u64,
        cut_lsn: Lsn,
        snap_ref: &str,
    ) -> Result<SnapPointer, SnapError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard.entry(partition_incarnation).or_default();
        let Some((blob_lsn, _)) = part.blobs.get(snap_ref) else {
            return Err(SnapError::NotFound {
                snap_ref: snap_ref.to_owned(),
            });
        };
        if *blob_lsn != cut_lsn {
            return Err(SnapError::Corrupt {
                message: format!(
                    "snap_ref {snap_ref} recorded at lsn {blob_lsn}, cannot commit at {cut_lsn}"
                ),
            });
        }
        if let Some(cur) = &part.pointer {
            if cur.cut_lsn == cut_lsn && cur.snap_ref == snap_ref {
                return Ok(cur.clone());
            }
            if cut_lsn <= cur.cut_lsn {
                return Err(SnapError::StaleCut {
                    requested_lsn: cut_lsn,
                    current_lsn: cur.cut_lsn,
                });
            }
        }
        let pointer = SnapPointer {
            cut_lsn,
            snap_ref: snap_ref.to_owned(),
        };
        part.pointer = Some(pointer.clone());
        Ok(pointer)
    }

    async fn load_latest(
        &self,
        partition_incarnation: u64,
    ) -> Result<Option<LoadedSnapshot>, SnapError> {
        let guard = self.inner.lock().unwrap();
        let Some(part) = guard.get(&partition_incarnation) else {
            return Ok(None);
        };
        let Some(ptr) = &part.pointer else {
            return Ok(None);
        };
        let Some((_, bytes)) = part.blobs.get(&ptr.snap_ref) else {
            return Err(SnapError::Corrupt {
                message: format!("committed pointer {} missing blob", ptr.snap_ref),
            });
        };
        Ok(Some(LoadedSnapshot {
            cut_lsn: ptr.cut_lsn,
            snap_ref: ptr.snap_ref.clone(),
            bytes: bytes.clone(),
        }))
    }

    async fn gc_older_than(
        &self,
        partition_incarnation: u64,
        keep_from_lsn: Lsn,
    ) -> Result<usize, SnapError> {
        let mut guard = self.inner.lock().unwrap();
        let Some(part) = guard.get_mut(&partition_incarnation) else {
            return Ok(0);
        };
        let active_ref = part.pointer.as_ref().map(|p| p.snap_ref.clone());
        let cutoff = match &part.pointer {
            Some(p) => keep_from_lsn.min(p.cut_lsn),
            None => keep_from_lsn,
        };
        let before = part.blobs.len();
        part.blobs.retain(|snap_ref, (lsn, _)| {
            if active_ref.as_deref() == Some(snap_ref.as_str()) {
                return true;
            }
            *lsn >= cutoff
        });
        Ok(before - part.blobs.len())
    }
}

#[derive(Debug)]
struct MaterializedPartition {
    machine: PartitionMachine,
    rev: u64,
    changes: Vec<WatchChange>,
}

impl MaterializedPartition {
    fn new(partition_incarnation: u64) -> Self {
        Self {
            machine: PartitionMachine::new(
                partition_incarnation,
                0,
                InvocationRetryPolicy::bounded_default(),
            ),
            rev: 0,
            changes: Vec::new(),
        }
    }
}

/// In-memory reference [`MaterializedStore`].
#[derive(Debug, Clone, Default)]
pub struct MemoryMaterializedStore {
    inner: Arc<Mutex<BTreeMap<u64, MaterializedPartition>>>,
}

impl MemoryMaterializedStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl MaterializedStore for MemoryMaterializedStore {
    async fn applied_lsn(&self, partition_incarnation: u64) -> Result<Lsn, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .get(&partition_incarnation)
            .map_or(0, |p| p.machine.last_lsn()))
    }

    async fn apply(
        &self,
        partition_incarnation: u64,
        lsn: Lsn,
        transition: &Transition,
    ) -> Result<u64, MaterializedError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard
            .entry(partition_incarnation)
            .or_insert_with(|| MaterializedPartition::new(partition_incarnation));
        let current = part.machine.last_lsn();
        if lsn <= current {
            return Ok(part.rev);
        }
        let expected = current.saturating_add(1);
        if lsn != expected {
            return Err(MaterializedError::SequenceMismatch {
                expected_lsn: expected,
                actual_lsn: lsn,
            });
        }
        part.machine.apply(lsn, transition.clone());
        part.rev = part.rev.saturating_add(1);
        let kind = match transition {
            Transition::Settled { .. } => WatchChangeKind::ReceiptSettled,
            Transition::Pruned { .. } => WatchChangeKind::ReceiptPruned,
            _ => WatchChangeKind::JobUpdated,
        };
        part.changes.push(WatchChange {
            rev: part.rev,
            lsn,
            key: transition.key().to_owned(),
            kind,
        });
        Ok(part.rev)
    }

    async fn reset_from_snapshot(
        &self,
        partition_incarnation: u64,
        snapshot: &PartitionStateSnapshot,
    ) -> Result<u64, MaterializedError> {
        let mut guard = self.inner.lock().unwrap();
        let part = guard
            .entry(partition_incarnation)
            .or_insert_with(|| MaterializedPartition::new(partition_incarnation));
        part.machine = PartitionMachine::from_snapshot(
            snapshot.clone(),
            0,
            InvocationRetryPolicy::bounded_default(),
        );
        part.rev = part.rev.saturating_add(1);
        part.changes.push(WatchChange {
            rev: part.rev,
            lsn: snapshot.cut_lsn,
            key: String::new(),
            kind: WatchChangeKind::SnapshotReset,
        });
        Ok(part.rev)
    }

    async fn get_job(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> Result<Option<Job>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .get(&partition_incarnation)
            .and_then(|p| p.machine.job(key).cloned()))
    }

    async fn get_receipt(
        &self,
        partition_incarnation: u64,
        key: &str,
    ) -> Result<Option<Receipt>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .get(&partition_incarnation)
            .and_then(|p| p.machine.receipt(key).cloned()))
    }

    async fn load_active_jobs(
        &self,
        partition_incarnation: u64,
    ) -> Result<Vec<(String, Job)>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .get(&partition_incarnation)
            .map(|p| {
                p.machine
                    .jobs()
                    .iter()
                    .map(|(k, j)| (k.clone(), j.clone()))
                    .collect()
            })
            .unwrap_or_default())
    }

    async fn due_deadlines(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, DurableDeadline)>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        let Some(part) = guard.get(&partition_incarnation) else {
            return Ok(Vec::new());
        };
        let mut due = Vec::new();
        for (key, job) in part.machine.jobs() {
            match &job.phase {
                JobPhase::Waiting { wait, .. } => {
                    if let Some(fire_at) = wait.deadline_ms
                        && fire_at <= now_ms
                    {
                        due.push((
                            fire_at,
                            DurableDeadline::Timer {
                                key: key.clone(),
                                step: wait.step,
                            },
                        ));
                    }
                }
                JobPhase::RetryBackoff { fire_at_ms, .. } if *fire_at_ms <= now_ms => {
                    due.push((*fire_at_ms, DurableDeadline::Retry { key: key.clone() }));
                }
                _ => {}
            }
        }
        due.sort();
        due.truncate(limit);
        Ok(due)
    }

    async fn expired_receipts(
        &self,
        partition_incarnation: u64,
        now_ms: u64,
        limit: usize,
    ) -> Result<Vec<(u64, String)>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        let Some(part) = guard.get(&partition_incarnation) else {
            return Ok(Vec::new());
        };
        let mut expired: Vec<(u64, String)> = part
            .machine
            .receipts()
            .iter()
            .filter(|(_, r)| r.retained_until_ms <= now_ms)
            .map(|(k, r)| (r.retained_until_ms, k.clone()))
            .collect();
        expired.sort();
        expired.truncate(limit);
        Ok(expired)
    }

    async fn live_pins(
        &self,
        partition_incarnation: u64,
    ) -> Result<BTreeMap<WflowTarget, usize>, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        Ok(guard
            .get(&partition_incarnation)
            .map(|p| p.machine.live_pins())
            .unwrap_or_default())
    }

    async fn watch_since(
        &self,
        partition_incarnation: u64,
        after_rev: u64,
        limit: usize,
    ) -> Result<WatchPage, MaterializedError> {
        let guard = self.inner.lock().unwrap();
        let Some(part) = guard.get(&partition_incarnation) else {
            return Ok(WatchPage {
                rev: 0,
                changes: Vec::new(),
            });
        };
        let changes: Vec<WatchChange> = part
            .changes
            .iter()
            .filter(|c| c.rev > after_rev)
            .take(limit)
            .cloned()
            .collect();
        Ok(WatchPage {
            rev: part.rev,
            changes,
        })
    }
}
