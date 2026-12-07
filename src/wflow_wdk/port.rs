//! Per-step operations between a handler and its execution host. No job journal or partition
//! protocol crosses this boundary.

use crate::Json;
use crate::RunRetryPolicy;
use serde::Deserialize;
use serde::Serialize;
use std::task::Context;
use std::task::Poll;

/// Which durable boundary a step is. Part of a step's identity at replay (see [`StepMeta`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepKind {
    /// A closure whose outcome is recorded: side effects and nondeterminism go here.
    Run,
    /// A durable timer.
    Sleep,
    /// The next value sent to one of the job's named signals.
    Signal,
    /// The resolution of one of the job's named promises.
    Promise,
}

/// A step's identity. A replay that reaches a recorded step with another kind or name has
/// diverged from the code that recorded it, and is refused rather than handed a foreign value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StepMeta {
    pub kind: StepKind,
    /// A run's label, or the signal or promise a wait is addressed to. `None` for an unnamed
    /// sleep.
    pub name: Option<String>,
}

/// A failure that retrying cannot fix. It is durable: as a step's outcome it replays like a
/// value, so the wflow that catches it compensates the same way on every attempt, and as a
/// job's result it is final.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalError {
    pub message: String,
}

impl TerminalError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for TerminalError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for TerminalError {}

/// How a step ended, as the journal records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StepOutcome {
    /// A run's result, a signal's or promise's value, or `null` for a sleep that fired.
    Value(Json),
    /// A run that failed for good (by its own word or its retry policy's), or a rejected promise.
    TerminalErr(TerminalError),
    /// A signal or promise wait whose deadline passed first.
    TimedOut,
}

/// What a step that parks the job waits for. The signal's or promise's name is the step's
/// [`StepMeta::name`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Wait {
    /// Resolved with `null` once `duration_ms` has passed since the partition recorded the wait.
    Timer { duration_ms: u64 },
    /// Resolved with the next value sent to the signal, or [`StepOutcome::TimedOut`] if
    /// `timeout_ms` passes first.
    Signal { timeout_ms: Option<u64> },
    /// Resolved when the promise is: with its value, its rejection as a
    /// [`StepOutcome::TerminalErr`], or [`StepOutcome::TimedOut`] if `timeout_ms` passes first.
    Promise { timeout_ms: Option<u64> },
}

impl Wait {
    /// The kind of step that issues this wait.
    pub fn kind(&self) -> StepKind {
        match self {
            Self::Timer { .. } => StepKind::Sleep,
            Self::Signal { .. } => StepKind::Signal,
            Self::Promise { .. } => StepKind::Promise,
        }
    }
}

/// One handler's channel to its local execution host. Only the host has the replay cursor.
/// `enter` is answered locally; fresh work is proposed once and then polled until durable.
/// Implementations must not expose a settlement on retry or divergence: the host ends the
/// attempt and drops the handler instead. A Wasm adapter maps these operations to imports;
/// polling and its Rust waker stay local to the adapter, not on the wire.
pub trait StepPort {
    fn enter(&self, meta: StepMeta) -> Entered;
    fn ran(&self, outcome: StepOutcome);
    fn run_failed(&self, error: String, policy: Option<RunRetryPolicy>);
    fn wait(&self, wait: Wait);
    /// If pending, arrange a wake for this task on settlement. Hand over each settlement once.
    fn poll_settled(&self, task: &mut Context<'_>) -> Poll<Settled>;
}

/// Native handlers can move between executor threads; a browser import handle can be local.
#[cfg(not(target_family = "wasm"))]
pub type StepHandle = dyn StepPort + Send + Sync;
#[cfg(target_family = "wasm")]
pub type StepHandle = dyn StepPort;

/// What [`StepPort::enter`] answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entered {
    /// The step is recorded: this is its outcome, and the wflow goes on.
    Replayed(StepOutcome),
    /// The step is new: the wflow does its work and reports it.
    Fresh,
    /// The attempt is over: the wflow must not go on.
    Ended,
}

/// How a fresh step was settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    /// The outcome the run proposed is recorded.
    Committed,
    /// The wait resolved with this outcome.
    Resolved(StepOutcome),
}
