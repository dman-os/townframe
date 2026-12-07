//! Point-in-time snapshot of [`PartitionMachine`], independent of the partition log.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use super::job::Job;
use super::machine::PartitionMachine;
use super::types::InvocationRetryPolicy;
use super::types::Lsn;
use super::types::Receipt;

/// Complete durable state of a partition at `cut_lsn`.
///
/// Restoring a snapshot sets the new `authority_epoch` (from `LogStore::open`) while preserving
/// exact state at `cut_lsn` so subsequent log entries `cut_lsn + 1..` replay deterministically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionStateSnapshot {
    pub partition_incarnation: u64,
    pub cut_lsn: Lsn,
    pub next_incarnation: u64,
    pub jobs: BTreeMap<String, Job>,
    pub receipts: BTreeMap<String, Receipt>,
}

impl PartitionMachine {
    /// Capture a point-in-time snapshot at [`Self::last_lsn`].
    pub fn to_snapshot(&self) -> PartitionStateSnapshot {
        PartitionStateSnapshot {
            partition_incarnation: self.partition_incarnation,
            cut_lsn: self.last_lsn,
            next_incarnation: self.next_incarnation,
            jobs: self.jobs.clone(),
            receipts: self.receipts.clone(),
        }
    }

    /// Restore a machine from `snapshot` under a newly opened `authority_epoch`.
    pub fn from_snapshot(
        snapshot: PartitionStateSnapshot,
        authority_epoch: u64,
        default_policy: InvocationRetryPolicy,
    ) -> Self {
        Self {
            partition_incarnation: snapshot.partition_incarnation,
            authority_epoch,
            default_policy,
            last_lsn: snapshot.cut_lsn,
            next_incarnation: snapshot.next_incarnation,
            jobs: snapshot.jobs,
            receipts: snapshot.receipts,
        }
    }
}
