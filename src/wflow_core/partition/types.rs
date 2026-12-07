//! Durable vocabulary for [`PartitionMachine`](super::machine::PartitionMachine): targets, leases,
//! retry policies, phases, commands, transitions and receipts.

use serde::Deserialize;
use serde::Serialize;

use wflow_wdk::Json;
use wflow_wdk::TerminalError;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::protocol::Fault;
use crate::protocol::StepIndex;

/// Position in the partition's append-only log (`0` means no entry applied yet).
pub type Lsn = u64;

/// Maximum UTF-8 byte length stored for durable free-text failure/cancel messages.
pub const MAX_FAULT_TEXT_BYTES: usize = 4096;

/// Truncate free text on a UTF-8 boundary so no durable transition or receipt stores unbounded
/// error strings.
pub fn bounded_text(mut text: String) -> String {
    if text.len() <= MAX_FAULT_TEXT_BYTES {
        return text;
    }
    let mut end = MAX_FAULT_TEXT_BYTES;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text
}

/// Which handler runs a job, and which version of that handler the job is pinned to.
///
/// The partition pins the **handler** (`wflow_key` plus an optional opaque `pin` such as a nodule
/// manifest revision or artifact digest), not a runner instance. Retaining or caching artifacts for
/// active pins lives in a host-specific layer above core.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WflowTarget {
    pub wflow_key: String,
    pub pin: Option<String>,
}

impl WflowTarget {
    pub fn unpinned(wflow_key: impl Into<String>) -> Self {
        Self {
            wflow_key: wflow_key.into(),
            pin: None,
        }
    }

    pub fn pinned(wflow_key: impl Into<String>, pin: impl Into<String>) -> Self {
        Self {
            wflow_key: wflow_key.into(),
            pin: Some(pin.into()),
        }
    }
}

/// Epoch- and incarnation-fenced token identifying one attempt granted by the partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Lease {
    pub partition_incarnation: u64,
    pub authority_epoch: u64,
    pub job_incarnation: u64,
    pub generation: u64,
}

/// Fixed-point backoff multiplier in thousandths (`1000` = 1.0x, `2000` = 2.0x), keeping retry
/// policies `Eq + Hash` and deterministic across platforms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct BackoffFactor(pub u32);

impl BackoffFactor {
    pub const ONE: Self = Self(1000);
    pub const TWO: Self = Self(2000);
}

/// What the partition does when a job exhausts `InvocationRetryPolicy::max_attempts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OnMaxAttempts {
    /// Hold the job in [`JobPhase::Paused`] until an operator or controller resumes or cancels it.
    Pause,
    /// Settle the job with [`JobOutcome::RetriesExhausted`].
    Kill,
}

/// Partition-level retry policy for transient attempt failures (Restate invocation retry policy).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct InvocationRetryPolicy {
    pub initial_delay_ms: u64,
    pub factor: BackoffFactor,
    pub max_delay_ms: u64,
    /// Total failures allowed since the last recorded step before `on_max_attempts` fires.
    /// `None` opts in to unbounded retries.
    pub max_attempts: Option<u32>,
    pub on_max_attempts: OnMaxAttempts,
}

impl InvocationRetryPolicy {
    /// Bounded partition default (never unbounded by accident).
    pub const fn bounded_default() -> Self {
        Self {
            initial_delay_ms: 100,
            factor: BackoffFactor::TWO,
            max_delay_ms: 30_000,
            max_attempts: Some(10),
            on_max_attempts: OnMaxAttempts::Pause,
        }
    }

    /// Delay in milliseconds after `failure_count` consecutive failures (1-based).
    pub fn delay_ms(&self, failure_count: u32) -> u64 {
        if self.initial_delay_ms == 0 || self.max_delay_ms == 0 {
            return 0;
        }
        let mut delay = u128::from(self.initial_delay_ms).min(u128::from(self.max_delay_ms));
        let factor = u128::from(self.factor.0);
        let cap = u128::from(self.max_delay_ms);
        let steps = failure_count.saturating_sub(1);
        for _ in 0..steps {
            if factor == 0 {
                return 0;
            }
            let next = delay.saturating_mul(factor) / 1000;
            if next >= cap {
                return self.max_delay_ms;
            }
            if next == delay {
                break;
            }
            delay = next;
        }
        u64::try_from(delay.min(cap)).unwrap_or(self.max_delay_ms)
    }
}

/// A durable wait registered at `step`. Survives lease revocation and restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveWait {
    pub step: StepIndex,
    pub meta: StepMeta,
    pub wait: Wait,
    /// Absolute wall-clock deadline in ms (always `Some` for timers; optional for signal/promise).
    pub deadline_ms: Option<u64>,
}

/// Why a live job is parked in [`JobPhase::Paused`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PauseReason {
    MaxAttemptsExhausted {
        attempts: u32,
        last_error: String,
    },
    HandlerUnavailable {
        target: WflowTarget,
        message: String,
    },
    Faulted(Fault),
    Operator {
        reason: String,
    },
}

/// Lifecycle phase of a live job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobPhase {
    Runnable,
    Running {
        lease: Lease,
    },
    Waiting {
        lease: Option<Lease>,
        wait: ActiveWait,
    },
    RetryBackoff {
        fire_at_ms: u64,
        last_error: String,
    },
    Paused {
        reason: PauseReason,
    },
    Cancelling {
        lease: Lease,
        reason: String,
    },
}

/// Terminal outcome recorded in a [`Receipt`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JobOutcome {
    Completed(Json),
    TerminalErr(TerminalError),
    RetriesExhausted { attempts: u32, last_error: String },
    Cancelled { reason: String },
}

/// Compact terminal record kept until `retained_until_ms` for key-only idempotency and result
/// lookup. Live journal entries, signals and promises are dropped upon settlement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub incarnation: u64,
    pub target: WflowTarget,
    pub admitted_lsn: Lsn,
    pub settled_lsn: Lsn,
    pub steps: StepIndex,
    pub outcome: JobOutcome,
    pub retained_until_ms: u64,
}

/// Resolution of a one-shot named workflow promise.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PromiseOutcome {
    Resolved(Json),
    Rejected(TerminalError),
}

impl PromiseOutcome {
    pub fn to_step_outcome(&self) -> StepOutcome {
        match self {
            Self::Resolved(json) => StepOutcome::Value(json.clone()),
            Self::Rejected(err) => StepOutcome::TerminalErr(err.clone()),
        }
    }
}

/// How an active wait was resolved, so log replay reproduces inbox/promise state exactly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WaitResolution {
    Timer,
    Timeout,
    SignalDequeued {
        signal: String,
    },
    SignalDelivered {
        signal: String,
        message_id: String,
    },
    PromiseRead {
        name: String,
    },
    PromiseDelivered {
        name: String,
        outcome: PromiseOutcome,
    },
}

/// Inputs evaluated by [`PartitionMachine::prepare`](super::machine::PartitionMachine::prepare).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    Submit {
        key: String,
        target: WflowTarget,
        args_json: Json,
        priority: i32,
        policy: Option<InvocationRetryPolicy>,
        retention_ms: u64,
        now_ms: u64,
    },
    GrantLease {
        key: String,
        now_ms: u64,
    },
    RecordStep {
        key: String,
        lease: Lease,
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
        now_ms: u64,
    },
    RegisterWait {
        key: String,
        lease: Lease,
        step: StepIndex,
        meta: StepMeta,
        wait: Wait,
        now_ms: u64,
    },
    FireDeadline {
        key: String,
        step: StepIndex,
        now_ms: u64,
    },
    SendSignal {
        key: String,
        signal: String,
        message_id: String,
        payload_json: Json,
        now_ms: u64,
    },
    ResolvePromise {
        key: String,
        name: String,
        outcome: PromiseOutcome,
        now_ms: u64,
    },
    AttemptFailed {
        key: String,
        lease: Lease,
        error: String,
        retry_after_ms: Option<u64>,
        now_ms: u64,
    },
    FireRetry {
        key: String,
        now_ms: u64,
    },
    AttemptFinished {
        key: String,
        lease: Lease,
        steps: StepIndex,
        result: Result<Json, TerminalError>,
        now_ms: u64,
    },
    AttemptFaulted {
        key: String,
        lease: Lease,
        fault: Fault,
        now_ms: u64,
    },
    HandlerUnavailable {
        key: String,
        lease: Lease,
        message: String,
        now_ms: u64,
    },
    RevokeLease {
        key: String,
        lease: Lease,
        now_ms: u64,
    },
    RecoverStaleLease {
        key: String,
        now_ms: u64,
    },
    Cancel {
        key: String,
        reason: String,
        now_ms: u64,
    },
    Pause {
        key: String,
        reason: String,
        now_ms: u64,
    },
    Resume {
        key: String,
        repin: Option<WflowTarget>,
        now_ms: u64,
    },
    Prune {
        key: String,
        now_ms: u64,
    },
}

/// Durable state-machine delta persisted to the partition log and replayed by
/// [`PartitionMachine::apply`](super::machine::PartitionMachine::apply).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Transition {
    Admitted {
        key: String,
        incarnation: u64,
        target: WflowTarget,
        args_json: Json,
        priority: i32,
        policy: InvocationRetryPolicy,
        retention_ms: u64,
        now_ms: u64,
    },
    LeaseGranted {
        key: String,
        lease: Lease,
        now_ms: u64,
    },
    StepRecorded {
        key: String,
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
        now_ms: u64,
    },
    WaitRegistered {
        key: String,
        wait: ActiveWait,
        now_ms: u64,
    },
    WaitResolved {
        key: String,
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
        resolution: WaitResolution,
        now_ms: u64,
    },
    SignalQueued {
        key: String,
        signal: String,
        message_id: String,
        payload_json: Json,
    },
    PromiseRecorded {
        key: String,
        name: String,
        outcome: PromiseOutcome,
    },
    RetryScheduled {
        key: String,
        fire_at_ms: u64,
        error: String,
        now_ms: u64,
    },
    RetryFired {
        key: String,
    },
    Paused {
        key: String,
        reason: PauseReason,
    },
    Resumed {
        key: String,
        repin: Option<WflowTarget>,
    },
    LeaseRevoked {
        key: String,
    },
    CancelRequested {
        key: String,
        reason: String,
    },
    Settled {
        key: String,
        outcome: JobOutcome,
        retained_until_ms: u64,
    },
    Pruned {
        key: String,
    },
}

impl Transition {
    /// The job key affected by this transition.
    pub fn key(&self) -> &str {
        match self {
            Self::Admitted { key, .. }
            | Self::LeaseGranted { key, .. }
            | Self::StepRecorded { key, .. }
            | Self::WaitRegistered { key, .. }
            | Self::WaitResolved { key, .. }
            | Self::SignalQueued { key, .. }
            | Self::PromiseRecorded { key, .. }
            | Self::RetryScheduled { key, .. }
            | Self::RetryFired { key }
            | Self::Paused { key, .. }
            | Self::Resumed { key, .. }
            | Self::LeaseRevoked { key }
            | Self::CancelRequested { key, .. }
            | Self::Settled { key, .. }
            | Self::Pruned { key } => key,
        }
    }
}

/// Idempotent no-op outcome from `prepare`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoopReason {
    AlreadyExists,
    DuplicateSignal,
    PromiseAlreadyResolved,
    WaitAlreadyRegistered,
    AlreadyCancelling,
    AlreadySettled,
    AlreadyPaused,
}

/// Rejection outcome from `prepare`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    UnknownJob,
    StaleLease,
    InvalidPhase,
    StepOutOfOrder,
    DeadlineNotDue,
    RetentionNotExpired,
    InvalidWaitMeta,
}

/// Pure result of [`PartitionMachine::prepare`](super::machine::PartitionMachine::prepare).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    Commit(Transition),
    Noop(NoopReason),
    Reject(RejectReason),
}
