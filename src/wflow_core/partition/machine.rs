//! The durable partition state machine, sans-IO.
//!
//! `PartitionMachine` is the single authority over a partition's jobs and terminal receipts. It
//! never reads a clock and never performs I/O: the caller asks [`PartitionMachine::prepare`] for
//! a [`Decision`], persists any [`Decision::Commit`] to the partition log, and feeds the
//! committed `(lsn, transition)` back through [`PartitionMachine::apply`].
//!
//! # Laws
//!
//! 1. **Key-only idempotency.** Submitting a key that already has a live job or a retained
//!    receipt is a no-op (`NoopReason::AlreadyExists`). Once a receipt is pruned, a fresh
//!    submission creates a new job with a strictly greater `incarnation`.
//! 2. **Strict LSN monotonicity.** `apply` requires `lsn == last_lsn + 1` and updates `last_lsn`
//!    to `lsn`. Replaying a log from a snapshot yields bit-identical state.
//! 3. **Epoch & incarnation fencing.** Every lease granted carries `(partition_incarnation,
//!    authority_epoch, job_incarnation, generation)`. Any attempt command whose lease does not
//!    match the job's active lease AND the partition's current `authority_epoch` is rejected with
//!    `RejectReason::StaleLease`.
//! 4. **Sequential journal steps.** `RecordStep` and `RegisterWait` require `step == steps.len()`.
//!    Every committed step or resolved wait appends one entry at `steps.len()` and resets the
//!    job's retry loop (`retry_count = 0`, `retry_loop_started_ms = None`).
//! 5. **Durable waits survive lease revocation.** Revoking a lease while `Waiting` clears the
//!    lease (`Waiting { lease: None, wait }`) without losing the wait; resolving it while parked
//!    returns to `Running { lease }`, and resolving it without a lease returns to `Runnable`.
//! 6. **Immediate wait resolution.** Registering a signal wait with a queued signal, or a promise
//!    wait for an already-resolved promise, resolves in the same transition without parking.
//! 7. **Signal deduplication & FIFO per topic.** `(signal, message_id)` is deduplicated forever
//!    for the life of the job; distinct messages on one signal name are delivered in FIFO order
//!    and never cross wires with another signal name.
//! 8. **One-shot promises.** A named promise resolves or rejects once; duplicate resolutions are
//!    no-ops, and multiple reads in the same job receive the same outcome.
//! 9. **Crash is not a failure.** `RevokeLease` or `RecoverStaleLease` on a `Running` job returns
//!    it to `Runnable` without incrementing `retry_count`.
//! 10. **Bounded retry & pause/kill policy.** `AttemptFailed` increments `retry_count` and
//!     stamps `retry_loop_started_ms` on the first failure. Reaching `max_attempts` either pauses
//!     (`OnMaxAttempts::Pause`) or settles with `RetriesExhausted` (`OnMaxAttempts::Kill`).
//! 11. **Handler-pinning pauses instead of burning retries.** `HandlerUnavailable` and
//!     `AttemptFaulted` transition directly to `Paused` without charging retries. `Resume` is the
//!     only command that leaves `Paused`, resets retries, and may explicitly re-pin `target`.
//! 12. **Cooperative cancellation ("stopped before replaced").** `Cancel` settles immediately if
//!     no lease is held; if a lease is held it enters `Cancelling { lease, reason }`, rejecting
//!     further progress until `RevokeLease` or `RecoverStaleLease` confirms the lease stopped and
//!     settles the job as `Cancelled`.
//! 13. **Compact receipts & frozen retention.** Settling drops the live job (journal, signals,
//!     promises, args) into a `Receipt` with `retained_until_ms = now_ms + retention_ms`. `Prune`
//!     removes the receipt only once `now_ms >= retained_until_ms`.
//! 14. **Live handler pins exclude settled receipts.** `live_pins()` reports exactly the
//!     `WflowTarget`s pinned by live jobs, never receipts.

use std::collections::BTreeMap;
use std::collections::VecDeque;

use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::protocol::JournalEntry;
use crate::protocol::StepIndex;

use super::job::Job;
use super::job::SignalEntry;
use super::types::ActiveWait;
use super::types::Command;
use super::types::Decision;
use super::types::InvocationRetryPolicy;
use super::types::JobOutcome;
use super::types::JobPhase;
use super::types::Lease;
use super::types::Lsn;
use super::types::NoopReason;
use super::types::OnMaxAttempts;
use super::types::PauseReason;
use super::types::PromiseOutcome;
use super::types::Receipt;
use super::types::RejectReason;
use super::types::Transition;
use super::types::WaitResolution;
use super::types::WflowTarget;
use super::types::bounded_text;

/// Sans-IO partition authority state machine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionMachine {
    pub(super) partition_incarnation: u64,
    pub(super) authority_epoch: u64,
    pub(super) default_policy: InvocationRetryPolicy,
    pub(super) last_lsn: Lsn,
    pub(super) next_incarnation: u64,
    pub(super) jobs: BTreeMap<String, Job>,
    pub(super) receipts: BTreeMap<String, Receipt>,
}

impl PartitionMachine {
    pub fn new(
        partition_incarnation: u64,
        authority_epoch: u64,
        default_policy: InvocationRetryPolicy,
    ) -> Self {
        Self {
            partition_incarnation,
            authority_epoch,
            default_policy,
            last_lsn: 0,
            next_incarnation: 1,
            jobs: BTreeMap::new(),
            receipts: BTreeMap::new(),
        }
    }

    pub fn partition_incarnation(&self) -> u64 {
        self.partition_incarnation
    }

    pub fn authority_epoch(&self) -> u64 {
        self.authority_epoch
    }

    pub fn last_lsn(&self) -> Lsn {
        self.last_lsn
    }

    pub fn next_incarnation(&self) -> u64 {
        self.next_incarnation
    }

    pub fn job(&self, key: &str) -> Option<&Job> {
        self.jobs.get(key)
    }

    pub fn receipt(&self, key: &str) -> Option<&Receipt> {
        self.receipts.get(key)
    }

    pub fn jobs(&self) -> &BTreeMap<String, Job> {
        &self.jobs
    }

    pub fn receipts(&self) -> &BTreeMap<String, Receipt> {
        &self.receipts
    }

    /// Every pinned handler target currently referenced by at least one live job, with its count.
    /// Settled receipts are excluded so layers above core know when a pinned handler version is
    /// fully drained.
    pub fn live_pins(&self) -> BTreeMap<WflowTarget, usize> {
        let mut counts = BTreeMap::new();
        for job in self.jobs.values() {
            if job.target.pin.is_some() {
                *counts.entry(job.target.clone()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Evaluate `command` purely against current state without mutating `self`.
    pub fn prepare(&self, command: Command) -> Decision {
        match command {
            Command::Submit {
                key,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                now_ms,
            } => self.prepare_submit(
                key,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                now_ms,
            ),
            Command::GrantLease { key, now_ms } => self.prepare_grant(&key, now_ms),
            Command::RecordStep {
                key,
                lease,
                step,
                meta,
                outcome,
                now_ms,
            } => self.prepare_record_step(key, lease, step, meta, outcome, now_ms),
            Command::RegisterWait {
                key,
                lease,
                step,
                meta,
                wait,
                now_ms,
            } => self.prepare_register_wait(key, lease, step, meta, wait, now_ms),
            Command::FireDeadline { key, step, now_ms } => {
                self.prepare_fire_deadline(&key, step, now_ms)
            }
            Command::SendSignal {
                key,
                signal,
                message_id,
                payload_json,
                now_ms,
            } => self.prepare_send_signal(key, signal, message_id, payload_json, now_ms),
            Command::ResolvePromise {
                key,
                name,
                outcome,
                now_ms,
            } => self.prepare_resolve_promise(key, name, outcome, now_ms),
            Command::AttemptFailed {
                key,
                lease,
                error,
                retry_after_ms,
                now_ms,
            } => self.prepare_attempt_failed(key, lease, error, retry_after_ms, now_ms),
            Command::FireRetry { key, now_ms } => self.prepare_fire_retry(&key, now_ms),
            Command::AttemptFinished {
                key,
                lease,
                steps,
                result,
                now_ms,
            } => self.prepare_attempt_finished(key, lease, steps, result, now_ms),
            Command::AttemptFaulted {
                key, lease, fault, ..
            } => self.prepare_attempt_faulted(key, lease, fault),
            Command::HandlerUnavailable {
                key,
                lease,
                message,
                ..
            } => self.prepare_handler_unavailable(key, lease, message),
            Command::RevokeLease { key, lease, now_ms } => {
                self.prepare_revoke_lease(key, lease, now_ms)
            }
            Command::RecoverStaleLease { key, now_ms } => {
                self.prepare_recover_stale_lease(key, now_ms)
            }
            Command::Cancel {
                key,
                reason,
                now_ms,
            } => self.prepare_cancel(key, reason, now_ms),
            Command::Pause { key, reason, .. } => self.prepare_pause(key, reason),
            Command::Resume { key, repin, .. } => self.prepare_resume(key, repin),
            Command::Prune { key, now_ms } => self.prepare_prune(key, now_ms),
        }
    }

    /// Apply a committed log entry at `lsn`. Panics if `lsn != last_lsn + 1` or if the log
    /// violates machine invariants (corrupt log / broken caller).
    pub fn apply(&mut self, lsn: Lsn, transition: Transition) {
        assert_eq!(
            lsn,
            self.last_lsn + 1,
            "log entries must be applied in strict LSN order (expected {}, got {lsn})",
            self.last_lsn + 1
        );
        self.last_lsn = lsn;
        match transition {
            Transition::Admitted {
                key,
                incarnation,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                ..
            } => self.apply_admitted(
                lsn,
                key,
                incarnation,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
            ),
            Transition::LeaseGranted { key, lease, .. } => {
                let job = self.job_mut(&key);
                job.last_generation = lease.generation;
                job.phase = JobPhase::Running { lease };
            }
            Transition::StepRecorded {
                key,
                step,
                meta,
                outcome,
                ..
            } => {
                let job = self.job_mut(&key);
                assert_eq!(step as usize, job.steps.len(), "step index mismatch");
                job.steps.push(JournalEntry { meta, outcome });
                job.reset_retry();
            }
            Transition::WaitRegistered { key, wait, .. } => {
                let job = self.job_mut(&key);
                let JobPhase::Running { lease } = job.phase else {
                    panic!("WaitRegistered applied outside Running");
                };
                job.phase = JobPhase::Waiting {
                    lease: Some(lease),
                    wait,
                };
            }
            Transition::WaitResolved {
                key,
                step,
                meta,
                outcome,
                resolution,
                ..
            } => self.apply_wait_resolved(&key, step, meta, outcome, resolution),
            Transition::SignalQueued {
                key,
                signal,
                message_id,
                payload_json,
            } => {
                let job = self.job_mut(&key);
                job.record_seen_signal(signal.clone(), message_id.clone());
                job.signals
                    .entry(signal)
                    .or_default()
                    .push_back(SignalEntry {
                        message_id,
                        payload_json,
                    });
            }
            Transition::PromiseRecorded { key, name, outcome } => {
                let job = self.job_mut(&key);
                let prev = job.promises.insert(name, outcome);
                assert!(prev.is_none(), "PromiseRecorded overwrote existing promise");
            }
            Transition::RetryScheduled {
                key,
                fire_at_ms,
                error,
                now_ms,
            } => {
                let job = self.job_mut(&key);
                if job.retry_count == 0 {
                    job.retry_loop_started_ms = Some(now_ms);
                }
                job.retry_count = job.retry_count.saturating_add(1);
                job.phase = JobPhase::RetryBackoff {
                    fire_at_ms,
                    last_error: error,
                };
            }
            Transition::RetryFired { key } => {
                let job = self.job_mut(&key);
                job.phase = JobPhase::Runnable;
            }
            Transition::Paused { key, reason } => {
                let job = self.job_mut(&key);
                if let PauseReason::MaxAttemptsExhausted { attempts, .. } = &reason {
                    job.retry_count = *attempts;
                }
                job.phase = JobPhase::Paused { reason };
            }
            Transition::Resumed { key, repin } => {
                let job = self.job_mut(&key);
                if let Some(target) = repin {
                    job.target = target;
                }
                job.reset_retry();
                job.phase = JobPhase::Runnable;
            }
            Transition::LeaseRevoked { key } => {
                let job = self.job_mut(&key);
                job.phase = match std::mem::replace(&mut job.phase, JobPhase::Runnable) {
                    JobPhase::Running { .. } => JobPhase::Runnable,
                    JobPhase::Waiting { wait, .. } => JobPhase::Waiting { lease: None, wait },
                    other => panic!("LeaseRevoked applied in invalid phase {other:?}"),
                };
            }
            Transition::CancelRequested { key, reason } => {
                let job = self.job_mut(&key);
                let lease = job
                    .current_lease()
                    .expect("CancelRequested requires an active lease");
                job.phase = JobPhase::Cancelling { lease, reason };
            }
            Transition::Settled {
                key,
                outcome,
                retained_until_ms,
            } => self.apply_settled(lsn, key, outcome, retained_until_ms),
            Transition::Pruned { key } => {
                let removed = self.receipts.remove(&key);
                assert!(removed.is_some(), "Pruned requires an existing receipt");
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors Transition::Admitted fields directly"
    )]
    fn apply_admitted(
        &mut self,
        lsn: Lsn,
        key: String,
        incarnation: u64,
        target: WflowTarget,
        args_json: String,
        priority: i32,
        policy: InvocationRetryPolicy,
        retention_ms: u64,
    ) {
        self.next_incarnation = self.next_incarnation.max(incarnation + 1);
        let prev = self.jobs.insert(
            key,
            Job {
                incarnation,
                admitted_lsn: lsn,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                phase: JobPhase::Runnable,
                last_generation: 0,
                steps: Vec::new(),
                retry_count: 0,
                retry_loop_started_ms: None,
                signals: BTreeMap::new(),
                seen_signals: BTreeMap::new(),
                promises: BTreeMap::new(),
            },
        );
        assert!(prev.is_none(), "Admitted overwrote an existing live job");
    }

    fn apply_wait_resolved(
        &mut self,
        key: &str,
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
        resolution: WaitResolution,
    ) {
        let job = self.job_mut(key);
        assert_eq!(step as usize, job.steps.len(), "wait step index mismatch");
        job.steps.push(JournalEntry { meta, outcome });
        job.reset_retry();
        apply_wait_resolution(job, resolution);
        job.phase = match &job.phase {
            JobPhase::Running { lease } => JobPhase::Running { lease: *lease },
            JobPhase::Waiting {
                lease: Some(lease), ..
            } => JobPhase::Running { lease: *lease },
            JobPhase::Waiting { lease: None, .. } => JobPhase::Runnable,
            other => panic!("WaitResolved applied in invalid phase {other:?}"),
        };
    }

    fn apply_settled(
        &mut self,
        lsn: Lsn,
        key: String,
        outcome: JobOutcome,
        retained_until_ms: u64,
    ) {
        let job = self.jobs.remove(&key).expect("Settled requires a live job");
        self.receipts.insert(
            key,
            Receipt {
                incarnation: job.incarnation,
                target: job.target,
                admitted_lsn: job.admitted_lsn,
                settled_lsn: lsn,
                steps: job.steps.len() as StepIndex,
                outcome,
                retained_until_ms,
            },
        );
    }

    fn job_mut(&mut self, key: &str) -> &mut Job {
        self.jobs
            .get_mut(key)
            .unwrap_or_else(|| panic!("transition references unknown live job '{key}'"))
    }

    fn check_active_lease(&self, job: &Job, lease: Lease) -> Result<(), RejectReason> {
        if lease.authority_epoch != self.authority_epoch
            || lease.partition_incarnation != self.partition_incarnation
        {
            return Err(RejectReason::StaleLease);
        }
        match job.current_lease() {
            Some(active) if active == lease => Ok(()),
            _ => Err(RejectReason::StaleLease),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors Command::Submit fields directly without an intermediate wrapper"
    )]
    fn prepare_submit(
        &self,
        key: String,
        target: WflowTarget,
        args_json: String,
        priority: i32,
        policy: Option<InvocationRetryPolicy>,
        retention_ms: u64,
        now_ms: u64,
    ) -> Decision {
        if self.jobs.contains_key(&key) || self.receipts.contains_key(&key) {
            return Decision::Noop(NoopReason::AlreadyExists);
        }
        Decision::Commit(Transition::Admitted {
            key,
            incarnation: self.next_incarnation,
            target,
            args_json,
            priority,
            policy: policy.unwrap_or(self.default_policy),
            retention_ms,
            now_ms,
        })
    }

    fn prepare_grant(&self, key: &str, now_ms: u64) -> Decision {
        let Some(job) = self.jobs.get(key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if !matches!(job.phase, JobPhase::Runnable) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        let lease = Lease {
            partition_incarnation: self.partition_incarnation,
            authority_epoch: self.authority_epoch,
            job_incarnation: job.incarnation,
            generation: job.last_generation + 1,
        };
        Decision::Commit(Transition::LeaseGranted {
            key: key.to_owned(),
            lease,
            now_ms,
        })
    }

    fn prepare_record_step(
        &self,
        key: String,
        lease: Lease,
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if step as usize != job.steps.len() {
            return Decision::Reject(RejectReason::StepOutOfOrder);
        }
        Decision::Commit(Transition::StepRecorded {
            key,
            step,
            meta,
            outcome,
            now_ms,
        })
    }

    fn prepare_register_wait(
        &self,
        key: String,
        lease: Lease,
        step: StepIndex,
        meta: StepMeta,
        wait: Wait,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if wait.kind() != meta.kind {
            return Decision::Reject(RejectReason::InvalidWaitMeta);
        }
        if matches!(wait, Wait::Signal { .. } | Wait::Promise { .. }) && meta.name.is_none() {
            return Decision::Reject(RejectReason::InvalidWaitMeta);
        }
        if let JobPhase::Waiting { wait: current, .. } = &job.phase {
            if current.step == step && current.meta == meta {
                return Decision::Noop(NoopReason::WaitAlreadyRegistered);
            }
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if step as usize != job.steps.len() {
            return Decision::Reject(RejectReason::StepOutOfOrder);
        }
        match wait {
            Wait::Signal { timeout_ms } => {
                let signal = meta.name.clone().expect("validated above");
                if let Some(entry) = job.signals.get(&signal).and_then(VecDeque::front) {
                    return Decision::Commit(Transition::WaitResolved {
                        key,
                        step,
                        meta,
                        outcome: StepOutcome::Value(entry.payload_json.clone()),
                        resolution: WaitResolution::SignalDequeued { signal },
                        now_ms,
                    });
                }
                Decision::Commit(Transition::WaitRegistered {
                    key,
                    wait: ActiveWait {
                        step,
                        meta,
                        wait,
                        deadline_ms: timeout_ms.map(|ms| now_ms.saturating_add(ms)),
                    },
                    now_ms,
                })
            }
            Wait::Promise { timeout_ms } => {
                let name = meta.name.clone().expect("validated above");
                if let Some(outcome) = job.promises.get(&name) {
                    return Decision::Commit(Transition::WaitResolved {
                        key,
                        step,
                        meta,
                        outcome: outcome.to_step_outcome(),
                        resolution: WaitResolution::PromiseRead { name },
                        now_ms,
                    });
                }
                Decision::Commit(Transition::WaitRegistered {
                    key,
                    wait: ActiveWait {
                        step,
                        meta,
                        wait,
                        deadline_ms: timeout_ms.map(|ms| now_ms.saturating_add(ms)),
                    },
                    now_ms,
                })
            }
            Wait::Timer { duration_ms } => Decision::Commit(Transition::WaitRegistered {
                key,
                wait: ActiveWait {
                    step,
                    meta,
                    wait,
                    deadline_ms: Some(now_ms.saturating_add(duration_ms)),
                },
                now_ms,
            }),
        }
    }

    fn prepare_fire_deadline(&self, key: &str, step: StepIndex, now_ms: u64) -> Decision {
        let Some(job) = self.jobs.get(key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        let JobPhase::Waiting { wait, .. } = &job.phase else {
            return Decision::Reject(RejectReason::InvalidPhase);
        };
        if wait.step != step {
            return Decision::Reject(RejectReason::StepOutOfOrder);
        }
        let Some(deadline_ms) = wait.deadline_ms else {
            return Decision::Reject(RejectReason::DeadlineNotDue);
        };
        if now_ms < deadline_ms {
            return Decision::Reject(RejectReason::DeadlineNotDue);
        }
        let (outcome, resolution) = match wait.wait {
            Wait::Timer { .. } => (StepOutcome::Value("null".into()), WaitResolution::Timer),
            Wait::Signal { .. } | Wait::Promise { .. } => {
                (StepOutcome::TimedOut, WaitResolution::Timeout)
            }
        };
        Decision::Commit(Transition::WaitResolved {
            key: key.to_owned(),
            step: wait.step,
            meta: wait.meta.clone(),
            outcome,
            resolution,
            now_ms,
        })
    }

    fn prepare_send_signal(
        &self,
        key: String,
        signal: String,
        message_id: String,
        payload_json: String,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if matches!(job.phase, JobPhase::Cancelling { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if job.has_seen_signal(&signal, &message_id) {
            return Decision::Noop(NoopReason::DuplicateSignal);
        }
        if let JobPhase::Waiting { wait, .. } = &job.phase
            && wait.meta.kind == StepKind::Signal
            && wait.meta.name.as_deref() == Some(signal.as_str())
        {
            return Decision::Commit(Transition::WaitResolved {
                key,
                step: wait.step,
                meta: wait.meta.clone(),
                outcome: StepOutcome::Value(payload_json),
                resolution: WaitResolution::SignalDelivered { signal, message_id },
                now_ms,
            });
        }
        Decision::Commit(Transition::SignalQueued {
            key,
            signal,
            message_id,
            payload_json,
        })
    }

    fn prepare_resolve_promise(
        &self,
        key: String,
        name: String,
        outcome: PromiseOutcome,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if matches!(job.phase, JobPhase::Cancelling { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if job.promises.contains_key(&name) {
            return Decision::Noop(NoopReason::PromiseAlreadyResolved);
        }
        if let JobPhase::Waiting { wait, .. } = &job.phase
            && wait.meta.kind == StepKind::Promise
            && wait.meta.name.as_deref() == Some(name.as_str())
        {
            return Decision::Commit(Transition::WaitResolved {
                key,
                step: wait.step,
                meta: wait.meta.clone(),
                outcome: outcome.to_step_outcome(),
                resolution: WaitResolution::PromiseDelivered { name, outcome },
                now_ms,
            });
        }
        Decision::Commit(Transition::PromiseRecorded { key, name, outcome })
    }

    fn prepare_attempt_failed(
        &self,
        key: String,
        lease: Lease,
        error: String,
        retry_after_ms: Option<u64>,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        let error = bounded_text(error);
        let attempts = job.retry_count.saturating_add(1);
        let exhausted = job.policy.max_attempts.is_some_and(|max| attempts >= max);
        if exhausted {
            return match job.policy.on_max_attempts {
                OnMaxAttempts::Pause => Decision::Commit(Transition::Paused {
                    key,
                    reason: PauseReason::MaxAttemptsExhausted {
                        attempts,
                        last_error: error,
                    },
                }),
                OnMaxAttempts::Kill => Decision::Commit(Transition::Settled {
                    key,
                    outcome: JobOutcome::RetriesExhausted {
                        attempts,
                        last_error: error,
                    },
                    retained_until_ms: now_ms.saturating_add(job.retention_ms),
                }),
            };
        }
        let delay = retry_after_ms.unwrap_or_else(|| job.policy.delay_ms(attempts));
        Decision::Commit(Transition::RetryScheduled {
            key,
            fire_at_ms: now_ms.saturating_add(delay),
            error,
            now_ms,
        })
    }

    fn prepare_fire_retry(&self, key: &str, now_ms: u64) -> Decision {
        let Some(job) = self.jobs.get(key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        let JobPhase::RetryBackoff { fire_at_ms, .. } = job.phase else {
            return Decision::Reject(RejectReason::InvalidPhase);
        };
        if now_ms < fire_at_ms {
            return Decision::Reject(RejectReason::DeadlineNotDue);
        }
        Decision::Commit(Transition::RetryFired {
            key: key.to_owned(),
        })
    }

    fn prepare_attempt_finished(
        &self,
        key: String,
        lease: Lease,
        steps: StepIndex,
        result: Result<String, wflow_wdk::TerminalError>,
        now_ms: u64,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if steps as usize != job.steps.len() {
            return Decision::Reject(RejectReason::StepOutOfOrder);
        }
        let outcome = match result {
            Ok(json) => JobOutcome::Completed(json),
            Err(err) => {
                JobOutcome::TerminalErr(wflow_wdk::TerminalError::new(bounded_text(err.message)))
            }
        };
        Decision::Commit(Transition::Settled {
            key,
            outcome,
            retained_until_ms: now_ms.saturating_add(job.retention_ms),
        })
    }

    fn prepare_attempt_faulted(
        &self,
        key: String,
        lease: Lease,
        fault: crate::protocol::Fault,
    ) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        Decision::Commit(Transition::Paused {
            key,
            reason: PauseReason::Faulted(fault),
        })
    }

    fn prepare_handler_unavailable(&self, key: String, lease: Lease, message: String) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        Decision::Commit(Transition::Paused {
            key,
            reason: PauseReason::HandlerUnavailable {
                target: job.target.clone(),
                message: bounded_text(message),
            },
        })
    }

    fn prepare_revoke_lease(&self, key: String, lease: Lease, now_ms: u64) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if let Err(reason) = self.check_active_lease(job, lease) {
            return Decision::Reject(reason);
        }
        match &job.phase {
            JobPhase::Running { .. } | JobPhase::Waiting { lease: Some(_), .. } => {
                Decision::Commit(Transition::LeaseRevoked { key })
            }
            JobPhase::Cancelling { reason, .. } => Decision::Commit(Transition::Settled {
                key,
                outcome: JobOutcome::Cancelled {
                    reason: reason.clone(),
                },
                retained_until_ms: now_ms.saturating_add(job.retention_ms),
            }),
            _ => Decision::Reject(RejectReason::InvalidPhase),
        }
    }

    fn prepare_recover_stale_lease(&self, key: String, now_ms: u64) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        let Some(lease) = job.current_lease() else {
            return Decision::Reject(RejectReason::InvalidPhase);
        };
        if lease.authority_epoch == self.authority_epoch
            && lease.partition_incarnation == self.partition_incarnation
        {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        match &job.phase {
            JobPhase::Running { .. } | JobPhase::Waiting { lease: Some(_), .. } => {
                Decision::Commit(Transition::LeaseRevoked { key })
            }
            JobPhase::Cancelling { reason, .. } => Decision::Commit(Transition::Settled {
                key,
                outcome: JobOutcome::Cancelled {
                    reason: reason.clone(),
                },
                retained_until_ms: now_ms.saturating_add(job.retention_ms),
            }),
            _ => Decision::Reject(RejectReason::InvalidPhase),
        }
    }

    fn prepare_cancel(&self, key: String, reason: String, now_ms: u64) -> Decision {
        if self.receipts.contains_key(&key) {
            return Decision::Noop(NoopReason::AlreadySettled);
        }
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        let reason = bounded_text(reason);
        match &job.phase {
            JobPhase::Cancelling { .. } => Decision::Noop(NoopReason::AlreadyCancelling),
            JobPhase::Running { .. } | JobPhase::Waiting { lease: Some(_), .. } => {
                Decision::Commit(Transition::CancelRequested { key, reason })
            }
            JobPhase::Runnable
            | JobPhase::Waiting { lease: None, .. }
            | JobPhase::RetryBackoff { .. }
            | JobPhase::Paused { .. } => Decision::Commit(Transition::Settled {
                key,
                outcome: JobOutcome::Cancelled { reason },
                retained_until_ms: now_ms.saturating_add(job.retention_ms),
            }),
        }
    }

    fn prepare_pause(&self, key: String, reason: String) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        match job.phase {
            JobPhase::Paused { .. } => Decision::Noop(NoopReason::AlreadyPaused),
            JobPhase::Runnable | JobPhase::Running { .. } | JobPhase::RetryBackoff { .. } => {
                Decision::Commit(Transition::Paused {
                    key,
                    reason: PauseReason::Operator {
                        reason: bounded_text(reason),
                    },
                })
            }
            JobPhase::Waiting { .. } | JobPhase::Cancelling { .. } => {
                Decision::Reject(RejectReason::InvalidPhase)
            }
        }
    }

    fn prepare_resume(&self, key: String, repin: Option<WflowTarget>) -> Decision {
        let Some(job) = self.jobs.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if !matches!(job.phase, JobPhase::Paused { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        Decision::Commit(Transition::Resumed { key, repin })
    }

    fn prepare_prune(&self, key: String, now_ms: u64) -> Decision {
        let Some(receipt) = self.receipts.get(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if now_ms < receipt.retained_until_ms {
            return Decision::Reject(RejectReason::RetentionNotExpired);
        }
        Decision::Commit(Transition::Pruned { key })
    }
}

fn apply_wait_resolution(job: &mut Job, resolution: WaitResolution) {
    match resolution {
        WaitResolution::Timer | WaitResolution::Timeout | WaitResolution::PromiseRead { .. } => {}
        WaitResolution::SignalDequeued { signal } => {
            let queue = job
                .signals
                .get_mut(&signal)
                .expect("SignalDequeued requires queued signal");
            queue
                .pop_front()
                .expect("SignalDequeued requires non-empty queue");
            if queue.is_empty() {
                job.signals.remove(&signal);
            }
        }
        WaitResolution::SignalDelivered { signal, message_id } => {
            job.record_seen_signal(signal, message_id);
        }
        WaitResolution::PromiseDelivered { name, outcome } => {
            let prev = job.promises.insert(name, outcome);
            assert!(
                prev.is_none(),
                "PromiseDelivered overwrote existing promise"
            );
        }
    }
}
