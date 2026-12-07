//! Live job state inside [`PartitionMachine`](super::machine::PartitionMachine).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use serde::Deserialize;
use serde::Serialize;

use wflow_wdk::Json;

use crate::protocol::EntryRetryInfo;
use crate::protocol::JournalEntry;
use crate::protocol::Start;

use super::types::ActiveWait;
use super::types::InvocationRetryPolicy;
use super::types::JobPhase;
use super::types::Lease;
use super::types::Lsn;
use super::types::PromiseOutcome;
use super::types::WflowTarget;

/// One queued message waiting on a named signal.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignalEntry {
    pub message_id: String,
    pub payload_json: Json,
}

/// Complete durable state of a live (unsettled) job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub incarnation: u64,
    pub admitted_lsn: Lsn,
    pub target: WflowTarget,
    pub args_json: Json,
    pub priority: i32,
    pub policy: InvocationRetryPolicy,
    pub retention_ms: u64,
    pub phase: JobPhase,
    pub last_generation: u64,
    pub steps: Vec<JournalEntry>,
    pub retry_count: u32,
    pub retry_loop_started_ms: Option<u64>,
    pub signals: BTreeMap<String, VecDeque<SignalEntry>>,
    pub seen_signals: BTreeMap<String, BTreeSet<String>>,
    pub promises: BTreeMap<String, PromiseOutcome>,
}

impl Job {
    /// Active lease held by the job, if any (`Running`, `Waiting` with a parked session, or
    /// `Cancelling`).
    pub fn current_lease(&self) -> Option<Lease> {
        match &self.phase {
            JobPhase::Running { lease } | JobPhase::Cancelling { lease, .. } => Some(*lease),
            JobPhase::Waiting { lease, .. } => *lease,
            JobPhase::Runnable | JobPhase::RetryBackoff { .. } | JobPhase::Paused { .. } => None,
        }
    }

    /// Durable wait currently registered, if the job is in [`JobPhase::Waiting`].
    pub fn active_wait(&self) -> Option<&ActiveWait> {
        match &self.phase {
            JobPhase::Waiting { wait, .. } => Some(wait),
            _ => None,
        }
    }

    /// Retry counters for a host starting an attempt at `now_ms`.
    pub fn entry_retry_info(&self, now_ms: u64) -> EntryRetryInfo {
        let retry_loop_ms = if self.retry_count == 0 {
            0
        } else {
            now_ms.saturating_sub(self.retry_loop_started_ms.unwrap_or(now_ms))
        };
        EntryRetryInfo {
            retry_count: self.retry_count,
            retry_loop_ms,
        }
    }

    /// Build the [`Start`] payload the driver sends to the execution host for a newly granted
    /// attempt.
    pub fn to_start(&self, job_key: &str, now_ms: u64) -> Start {
        Start {
            job_id: job_key.to_owned(),
            wflow_key: self.target.wflow_key.clone(),
            args_json: self.args_json.clone(),
            journal: self.steps.clone(),
            retry_info: self.entry_retry_info(now_ms),
        }
    }

    pub(super) fn reset_retry(&mut self) {
        self.retry_count = 0;
        self.retry_loop_started_ms = None;
    }

    pub(super) fn has_seen_signal(&self, signal: &str, message_id: &str) -> bool {
        self.seen_signals
            .get(signal)
            .is_some_and(|seen| seen.contains(message_id))
    }

    pub(super) fn record_seen_signal(&mut self, signal: String, message_id: String) {
        self.seen_signals
            .entry(signal)
            .or_default()
            .insert(message_id);
    }
}
