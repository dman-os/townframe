//! Naive reference oracle for [`PartitionMachine`].
//!
//! Stores only the raw append-only log of `(Lsn, Transition)` entries and reconstructs a key's
//! state by scanning the whole log from entry 1 on every query. No incremental maps, no
//! snapshot state, no cached counters.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;

use wflow_wdk::port::StepKind;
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
use super::types::Receipt;
use super::types::RejectReason;
use super::types::Transition;
use super::types::WaitResolution;
use super::types::WflowTarget;
use super::types::bounded_text;

#[derive(Debug, Clone)]
pub(super) struct Oracle {
    partition_incarnation: u64,
    authority_epoch: u64,
    default_policy: InvocationRetryPolicy,
    log: Vec<(Lsn, Transition)>,
}

enum KeyState {
    Absent,
    Live(Box<Job>),
    Settled(Receipt),
}

impl Oracle {
    pub(super) fn new(
        partition_incarnation: u64,
        authority_epoch: u64,
        default_policy: InvocationRetryPolicy,
    ) -> Self {
        Self {
            partition_incarnation,
            authority_epoch,
            default_policy,
            log: Vec::new(),
        }
    }

    pub(super) fn bump_epoch(&mut self, new_epoch: u64) {
        self.authority_epoch = new_epoch;
    }

    pub(super) fn apply(&mut self, lsn: Lsn, transition: Transition) {
        assert_eq!(lsn, self.log.len() as Lsn + 1);
        self.log.push((lsn, transition));
    }

    fn next_incarnation(&self) -> u64 {
        self.log
            .iter()
            .filter_map(|(_, tr)| match tr {
                Transition::Admitted { incarnation, .. } => Some(incarnation + 1),
                _ => None,
            })
            .max()
            .unwrap_or(1)
    }

    fn state_of(&self, target_key: &str) -> KeyState {
        let mut state = KeyState::Absent;
        for (lsn, tr) in &self.log {
            if tr.key() != target_key {
                continue;
            }
            state = Self::fold_transition(state, *lsn, tr);
        }
        state
    }

    fn fold_transition(state: KeyState, lsn: Lsn, tr: &Transition) -> KeyState {
        match tr {
            Transition::Admitted {
                incarnation,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                ..
            } => KeyState::Live(Box::new(Job {
                incarnation: *incarnation,
                admitted_lsn: lsn,
                target: target.clone(),
                args_json: args_json.clone(),
                priority: *priority,
                policy: *policy,
                retention_ms: *retention_ms,
                phase: JobPhase::Runnable,
                last_generation: 0,
                steps: Vec::new(),
                retry_count: 0,
                retry_loop_started_ms: None,
                signals: BTreeMap::new(),
                seen_signals: BTreeMap::new(),
                promises: BTreeMap::new(),
            })),
            Transition::Settled {
                outcome,
                retained_until_ms,
                ..
            } => {
                let KeyState::Live(job) = state else {
                    panic!("oracle: Settled without live job");
                };
                KeyState::Settled(Receipt {
                    incarnation: job.incarnation,
                    target: job.target,
                    admitted_lsn: job.admitted_lsn,
                    settled_lsn: lsn,
                    steps: job.steps.len() as StepIndex,
                    outcome: outcome.clone(),
                    retained_until_ms: *retained_until_ms,
                })
            }
            Transition::Pruned { .. } => KeyState::Absent,
            other => {
                let KeyState::Live(mut job) = state else {
                    panic!("oracle: {other:?} without live job");
                };
                Self::fold_live_transition(&mut job, other);
                KeyState::Live(job)
            }
        }
    }

    fn fold_live_transition(job: &mut Job, tr: &Transition) {
        match tr {
            Transition::LeaseGranted { lease, .. } => {
                job.last_generation = lease.generation;
                job.phase = JobPhase::Running { lease: *lease };
            }
            Transition::StepRecorded { meta, outcome, .. } => {
                job.steps.push(JournalEntry {
                    meta: meta.clone(),
                    outcome: outcome.clone(),
                });
                job.retry_count = 0;
                job.retry_loop_started_ms = None;
            }
            Transition::WaitRegistered { wait, .. } => {
                let JobPhase::Running { lease } = job.phase else {
                    panic!("oracle: WaitRegistered outside Running");
                };
                job.phase = JobPhase::Waiting {
                    lease: Some(lease),
                    wait: wait.clone(),
                };
            }
            Transition::WaitResolved {
                meta,
                outcome,
                resolution,
                ..
            } => Self::fold_wait_resolved(job, meta, outcome, resolution),
            Transition::SignalQueued {
                signal,
                message_id,
                payload_json,
                ..
            } => {
                job.seen_signals
                    .entry(signal.clone())
                    .or_default()
                    .insert(message_id.clone());
                job.signals
                    .entry(signal.clone())
                    .or_default()
                    .push_back(SignalEntry {
                        message_id: message_id.clone(),
                        payload_json: payload_json.clone(),
                    });
            }
            Transition::PromiseRecorded { name, outcome, .. } => {
                job.promises.insert(name.clone(), outcome.clone());
            }
            Transition::RetryScheduled {
                fire_at_ms,
                error,
                now_ms,
                ..
            } => {
                if job.retry_count == 0 {
                    job.retry_loop_started_ms = Some(*now_ms);
                }
                job.retry_count = job.retry_count.saturating_add(1);
                job.phase = JobPhase::RetryBackoff {
                    fire_at_ms: *fire_at_ms,
                    last_error: error.clone(),
                };
            }
            Transition::RetryFired { .. } => {
                job.phase = JobPhase::Runnable;
            }
            Transition::Paused { reason, .. } => {
                if let PauseReason::MaxAttemptsExhausted { attempts, .. } = reason {
                    job.retry_count = *attempts;
                }
                job.phase = JobPhase::Paused {
                    reason: reason.clone(),
                };
            }
            Transition::Resumed { repin, .. } => {
                if let Some(target) = repin {
                    job.target = target.clone();
                }
                job.retry_count = 0;
                job.retry_loop_started_ms = None;
                job.phase = JobPhase::Runnable;
            }
            Transition::LeaseRevoked { .. } => {
                job.phase = match &job.phase {
                    JobPhase::Running { .. } => JobPhase::Runnable,
                    JobPhase::Waiting { wait, .. } => JobPhase::Waiting {
                        lease: None,
                        wait: wait.clone(),
                    },
                    other => panic!("oracle: LeaseRevoked in {other:?}"),
                };
            }
            Transition::CancelRequested { reason, .. } => {
                let lease = job.current_lease().unwrap();
                job.phase = JobPhase::Cancelling {
                    lease,
                    reason: reason.clone(),
                };
            }
            Transition::Admitted { .. }
            | Transition::Settled { .. }
            | Transition::Pruned { .. } => {
                unreachable!("handled in fold_transition")
            }
        }
    }

    fn fold_wait_resolved(
        job: &mut Job,
        meta: &wflow_wdk::port::StepMeta,
        outcome: &StepOutcome,
        resolution: &WaitResolution,
    ) {
        job.steps.push(JournalEntry {
            meta: meta.clone(),
            outcome: outcome.clone(),
        });
        job.retry_count = 0;
        job.retry_loop_started_ms = None;
        match resolution {
            WaitResolution::Timer
            | WaitResolution::Timeout
            | WaitResolution::PromiseRead { .. } => {}
            WaitResolution::SignalDequeued { signal } => {
                let q = job.signals.get_mut(signal).unwrap();
                q.pop_front().unwrap();
                if q.is_empty() {
                    job.signals.remove(signal);
                }
            }
            WaitResolution::SignalDelivered { signal, message_id } => {
                job.seen_signals
                    .entry(signal.clone())
                    .or_default()
                    .insert(message_id.clone());
            }
            WaitResolution::PromiseDelivered { name, outcome } => {
                job.promises.insert(name.clone(), outcome.clone());
            }
        }
        job.phase = match &job.phase {
            JobPhase::Running { lease } => JobPhase::Running { lease: *lease },
            JobPhase::Waiting {
                lease: Some(lease), ..
            } => JobPhase::Running { lease: *lease },
            JobPhase::Waiting { lease: None, .. } => JobPhase::Runnable,
            other => panic!("oracle: WaitResolved in {other:?}"),
        };
    }

    pub(super) fn all_state(&self) -> (BTreeMap<String, Job>, BTreeMap<String, Receipt>) {
        let keys: BTreeSet<String> = self.log.iter().map(|(_, tr)| tr.key().to_owned()).collect();
        let mut jobs = BTreeMap::new();
        let mut receipts = BTreeMap::new();
        for key in keys {
            match self.state_of(&key) {
                KeyState::Absent => {}
                KeyState::Live(job) => {
                    jobs.insert(key, *job);
                }
                KeyState::Settled(receipt) => {
                    receipts.insert(key, receipt);
                }
            }
        }
        (jobs, receipts)
    }

    pub(super) fn live_pins(&self) -> BTreeMap<WflowTarget, usize> {
        let (jobs, _) = self.all_state();
        let mut pins = BTreeMap::new();
        for job in jobs.values() {
            if job.target.pin.is_some() {
                *pins.entry(job.target.clone()).or_insert(0) += 1;
            }
        }
        pins
    }

    fn lease_matches(&self, job: &Job, lease: Lease) -> bool {
        lease.partition_incarnation == self.partition_incarnation
            && lease.authority_epoch == self.authority_epoch
            && job.current_lease() == Some(lease)
    }

    pub(super) fn prepare(&self, command: Command) -> Decision {
        match command {
            Command::Submit { .. } | Command::GrantLease { .. } | Command::RecordStep { .. } => {
                self.prepare_admission_and_step(command)
            }
            Command::RegisterWait { .. }
            | Command::FireDeadline { .. }
            | Command::SendSignal { .. }
            | Command::ResolvePromise { .. } => self.prepare_wait_and_events(command),
            Command::AttemptFailed { .. }
            | Command::FireRetry { .. }
            | Command::AttemptFinished { .. }
            | Command::AttemptFaulted { .. }
            | Command::HandlerUnavailable { .. } => self.prepare_attempt_outcomes(command),
            Command::RevokeLease { .. }
            | Command::RecoverStaleLease { .. }
            | Command::Cancel { .. }
            | Command::Pause { .. }
            | Command::Resume { .. }
            | Command::Prune { .. } => self.prepare_lifecycle(command),
        }
    }

    fn prepare_admission_and_step(&self, command: Command) -> Decision {
        match command {
            Command::Submit {
                key,
                target,
                args_json,
                priority,
                policy,
                retention_ms,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Absent => Decision::Commit(Transition::Admitted {
                    key,
                    incarnation: self.next_incarnation(),
                    target,
                    args_json,
                    priority,
                    policy: policy.unwrap_or(self.default_policy),
                    retention_ms,
                    now_ms,
                }),
                KeyState::Live(_) | KeyState::Settled(_) => {
                    Decision::Noop(NoopReason::AlreadyExists)
                }
            },
            Command::GrantLease { key, now_ms } => match self.state_of(&key) {
                KeyState::Live(job) if matches!(job.phase, JobPhase::Runnable) => {
                    Decision::Commit(Transition::LeaseGranted {
                        key,
                        lease: Lease {
                            partition_incarnation: self.partition_incarnation,
                            authority_epoch: self.authority_epoch,
                            job_incarnation: job.incarnation,
                            generation: job.last_generation + 1,
                        },
                        now_ms,
                    })
                }
                KeyState::Live(_) => Decision::Reject(RejectReason::InvalidPhase),
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::RecordStep {
                key,
                lease,
                step,
                meta,
                outcome,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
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
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            _ => unreachable!("dispatched by prepare"),
        }
    }

    fn prepare_wait_and_events(&self, command: Command) -> Decision {
        match command {
            Command::RegisterWait {
                key,
                lease,
                step,
                meta,
                wait,
                now_ms,
            } => self.prepare_register_wait(key, lease, step, meta, wait, now_ms),
            Command::FireDeadline { key, step, now_ms } => match self.state_of(&key) {
                KeyState::Live(job) => match &job.phase {
                    JobPhase::Waiting { wait, .. } => {
                        if wait.step != step {
                            return Decision::Reject(RejectReason::StepOutOfOrder);
                        }
                        let Some(d) = wait.deadline_ms else {
                            return Decision::Reject(RejectReason::DeadlineNotDue);
                        };
                        if now_ms < d {
                            return Decision::Reject(RejectReason::DeadlineNotDue);
                        }
                        let (outcome, resolution) = match wait.wait {
                            Wait::Timer { .. } => {
                                (StepOutcome::Value("null".into()), WaitResolution::Timer)
                            }
                            _ => (StepOutcome::TimedOut, WaitResolution::Timeout),
                        };
                        Decision::Commit(Transition::WaitResolved {
                            key,
                            step: wait.step,
                            meta: wait.meta.clone(),
                            outcome,
                            resolution,
                            now_ms,
                        })
                    }
                    _ => Decision::Reject(RejectReason::InvalidPhase),
                },
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::SendSignal {
                key,
                signal,
                message_id,
                payload_json,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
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
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::ResolvePromise {
                key,
                name,
                outcome,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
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
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            _ => unreachable!("dispatched by prepare"),
        }
    }

    fn prepare_register_wait(
        &self,
        key: String,
        lease: Lease,
        step: StepIndex,
        meta: wflow_wdk::port::StepMeta,
        wait: Wait,
        now_ms: u64,
    ) -> Decision {
        let KeyState::Live(job) = self.state_of(&key) else {
            return Decision::Reject(RejectReason::UnknownJob);
        };
        if !self.lease_matches(&job, lease) {
            return Decision::Reject(RejectReason::StaleLease);
        }
        if wait.kind() != meta.kind
            || (matches!(wait, Wait::Signal { .. } | Wait::Promise { .. }) && meta.name.is_none())
        {
            return Decision::Reject(RejectReason::InvalidWaitMeta);
        }
        if let JobPhase::Waiting { wait: current, .. } = &job.phase {
            return if current.step == step && current.meta == meta {
                Decision::Noop(NoopReason::WaitAlreadyRegistered)
            } else {
                Decision::Reject(RejectReason::InvalidPhase)
            };
        }
        if !matches!(job.phase, JobPhase::Running { .. }) {
            return Decision::Reject(RejectReason::InvalidPhase);
        }
        if step as usize != job.steps.len() {
            return Decision::Reject(RejectReason::StepOutOfOrder);
        }
        match wait {
            Wait::Signal { timeout_ms } => {
                let signal = meta.name.clone().unwrap();
                if let Some(e) = job.signals.get(&signal).and_then(VecDeque::front) {
                    Decision::Commit(Transition::WaitResolved {
                        key,
                        step,
                        meta,
                        outcome: StepOutcome::Value(e.payload_json.clone()),
                        resolution: WaitResolution::SignalDequeued { signal },
                        now_ms,
                    })
                } else {
                    Decision::Commit(Transition::WaitRegistered {
                        key,
                        wait: ActiveWait {
                            step,
                            meta,
                            wait,
                            deadline_ms: timeout_ms.map(|d| now_ms.saturating_add(d)),
                        },
                        now_ms,
                    })
                }
            }
            Wait::Promise { timeout_ms } => {
                let name = meta.name.clone().unwrap();
                if let Some(p) = job.promises.get(&name) {
                    Decision::Commit(Transition::WaitResolved {
                        key,
                        step,
                        meta,
                        outcome: p.to_step_outcome(),
                        resolution: WaitResolution::PromiseRead { name },
                        now_ms,
                    })
                } else {
                    Decision::Commit(Transition::WaitRegistered {
                        key,
                        wait: ActiveWait {
                            step,
                            meta,
                            wait,
                            deadline_ms: timeout_ms.map(|d| now_ms.saturating_add(d)),
                        },
                        now_ms,
                    })
                }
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

    fn prepare_attempt_outcomes(&self, command: Command) -> Decision {
        match command {
            Command::AttemptFailed {
                key,
                lease,
                error,
                retry_after_ms,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
                    }
                    if !matches!(job.phase, JobPhase::Running { .. }) {
                        return Decision::Reject(RejectReason::InvalidPhase);
                    }
                    let error = bounded_text(error);
                    let attempts = job.retry_count.saturating_add(1);
                    if job.policy.max_attempts.is_some_and(|m| attempts >= m) {
                        match job.policy.on_max_attempts {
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
                        }
                    } else {
                        let delay = retry_after_ms.unwrap_or_else(|| job.policy.delay_ms(attempts));
                        Decision::Commit(Transition::RetryScheduled {
                            key,
                            fire_at_ms: now_ms.saturating_add(delay),
                            error,
                            now_ms,
                        })
                    }
                }
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::FireRetry { key, now_ms } => match self.state_of(&key) {
                KeyState::Live(job) => match job.phase {
                    JobPhase::RetryBackoff { fire_at_ms, .. } if now_ms >= fire_at_ms => {
                        Decision::Commit(Transition::RetryFired { key })
                    }
                    JobPhase::RetryBackoff { .. } => Decision::Reject(RejectReason::DeadlineNotDue),
                    _ => Decision::Reject(RejectReason::InvalidPhase),
                },
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::AttemptFinished {
                key,
                lease,
                steps,
                result,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
                    }
                    if !matches!(job.phase, JobPhase::Running { .. }) {
                        return Decision::Reject(RejectReason::InvalidPhase);
                    }
                    if steps as usize != job.steps.len() {
                        return Decision::Reject(RejectReason::StepOutOfOrder);
                    }
                    let outcome = match result {
                        Ok(json) => JobOutcome::Completed(json),
                        Err(e) => JobOutcome::TerminalErr(wflow_wdk::TerminalError::new(
                            bounded_text(e.message),
                        )),
                    };
                    Decision::Commit(Transition::Settled {
                        key,
                        outcome,
                        retained_until_ms: now_ms.saturating_add(job.retention_ms),
                    })
                }
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::AttemptFaulted {
                key, lease, fault, ..
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
                    }
                    if !matches!(job.phase, JobPhase::Running { .. }) {
                        return Decision::Reject(RejectReason::InvalidPhase);
                    }
                    Decision::Commit(Transition::Paused {
                        key,
                        reason: PauseReason::Faulted(fault),
                    })
                }
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::HandlerUnavailable {
                key,
                lease,
                message,
                ..
            } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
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
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            _ => unreachable!("dispatched by prepare"),
        }
    }

    fn prepare_lifecycle(&self, command: Command) -> Decision {
        match command {
            Command::RevokeLease { key, lease, now_ms } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    if !self.lease_matches(&job, lease) {
                        return Decision::Reject(RejectReason::StaleLease);
                    }
                    Self::revoke_phase(key, &job, now_ms)
                }
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::RecoverStaleLease { key, now_ms } => match self.state_of(&key) {
                KeyState::Live(job) => {
                    let Some(lease) = job.current_lease() else {
                        return Decision::Reject(RejectReason::InvalidPhase);
                    };
                    if lease.authority_epoch == self.authority_epoch
                        && lease.partition_incarnation == self.partition_incarnation
                    {
                        return Decision::Reject(RejectReason::InvalidPhase);
                    }
                    Self::revoke_phase(key, &job, now_ms)
                }
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::Cancel {
                key,
                reason,
                now_ms,
            } => match self.state_of(&key) {
                KeyState::Settled(_) => Decision::Noop(NoopReason::AlreadySettled),
                KeyState::Absent => Decision::Reject(RejectReason::UnknownJob),
                KeyState::Live(job) => {
                    let reason = bounded_text(reason);
                    match &job.phase {
                        JobPhase::Cancelling { .. } => {
                            Decision::Noop(NoopReason::AlreadyCancelling)
                        }
                        JobPhase::Running { .. } | JobPhase::Waiting { lease: Some(_), .. } => {
                            Decision::Commit(Transition::CancelRequested { key, reason })
                        }
                        _ => Decision::Commit(Transition::Settled {
                            key,
                            outcome: JobOutcome::Cancelled { reason },
                            retained_until_ms: now_ms.saturating_add(job.retention_ms),
                        }),
                    }
                }
            },
            Command::Pause { key, reason, .. } => match self.state_of(&key) {
                KeyState::Live(job) => match job.phase {
                    JobPhase::Paused { .. } => Decision::Noop(NoopReason::AlreadyPaused),
                    JobPhase::Runnable
                    | JobPhase::Running { .. }
                    | JobPhase::RetryBackoff { .. } => Decision::Commit(Transition::Paused {
                        key,
                        reason: PauseReason::Operator {
                            reason: bounded_text(reason),
                        },
                    }),
                    JobPhase::Waiting { .. } | JobPhase::Cancelling { .. } => {
                        Decision::Reject(RejectReason::InvalidPhase)
                    }
                },
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::Resume { key, repin, .. } => match self.state_of(&key) {
                KeyState::Live(job) if matches!(job.phase, JobPhase::Paused { .. }) => {
                    Decision::Commit(Transition::Resumed { key, repin })
                }
                KeyState::Live(_) => Decision::Reject(RejectReason::InvalidPhase),
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            Command::Prune { key, now_ms } => match self.state_of(&key) {
                KeyState::Settled(r) if now_ms >= r.retained_until_ms => {
                    Decision::Commit(Transition::Pruned { key })
                }
                KeyState::Settled(_) => Decision::Reject(RejectReason::RetentionNotExpired),
                _ => Decision::Reject(RejectReason::UnknownJob),
            },
            _ => unreachable!("dispatched by prepare"),
        }
    }

    fn revoke_phase(key: String, job: &Job, now_ms: u64) -> Decision {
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
}
