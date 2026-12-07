//! The session protocol: what one attempt at a job and the partition that granted it say to each
//! other. The partition opens a session with a [`Start`]; the session answers with [`Yield`]s and
//! the partition answers the ones that ask for it with a [`Resume`].
//!
//! Every message names the step it is about by its index in the job's journal, so the messages
//! correlate without relying on their order. Today a job's steps are sequential and a session
//! has at most one yield unanswered; concurrent steps would change the machines, not this
//! vocabulary.
//!
//! The types are plain data (strings, integers, flat enums) so that they cross a Wasm component
//! boundary or a `wasm-bindgen` one as they are.

use serde::Deserialize;
use serde::Serialize;

/// A JSON document, as text. Every durable value (arguments, step outcomes, results) is one.
pub type Json = String;

/// A step's position in its job's journal: the first durable boundary a wflow enters is step 0.
pub type StepIndex = u64;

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

/// One recorded step: what replay answers instead of running the step again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JournalEntry {
    pub meta: StepMeta,
    pub outcome: StepOutcome,
}

/// How long the job has been failing without progress, as the partition counts it. Progress is a
/// step added to the journal.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryRetryInfo {
    /// Attempts that failed since the last progress.
    pub retry_count: u32,
    /// Time since the first of those failures began: zero when `retry_count` is.
    pub retry_loop_ms: u64,
}

/// What the partition hands a host to begin one attempt at a job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Start {
    pub job_id: String,
    pub wflow_key: String,
    pub args_json: Json,
    /// Every step the job has recorded, in order. The attempt replays them and continues.
    pub journal: Vec<JournalEntry>,
    pub retry_info: EntryRetryInfo,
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

/// Why an attempt was stopped by the kit itself. None of these is the wflow's own result, and
/// none is fixed by running the same code again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fault {
    /// The wflow entered step `step` as `found` where the journal records `expected`: the code
    /// is not the code that recorded the journal, or it is not deterministic.
    Diverged {
        step: StepIndex,
        expected: StepMeta,
        found: StepMeta,
    },
    /// The wflow returned after `steps` steps where the journal records `recorded`.
    Truncated {
        steps: StepIndex,
        recorded: StepIndex,
    },
    /// The wflow dropped step `step` before it settled and went on. Steps are sequential: one
    /// cannot be cancelled by dropping its future (racing it against a timer, say).
    Abandoned { step: StepIndex },
}

/// What a session tells the partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Yield {
    /// A run finished with `outcome`. The session goes on once the partition has recorded it
    /// and says [`Resume::Committed`].
    Completed {
        step: StepIndex,
        meta: StepMeta,
        outcome: StepOutcome,
    },
    /// The job parks on `wait`. The session goes on once the partition says
    /// [`Resume::Resolved`]; the partition may also drop the session and start another when the
    /// wait resolves.
    Wait {
        step: StepIndex,
        meta: StepMeta,
        wait: Wait,
    },
    /// The attempt failed at step `at` and another may succeed. `retry_after_ms` is the delay
    /// the failing run's own retry policy asks for; `None` leaves it to the partition's.
    /// Ends the session.
    Failed {
        at: StepIndex,
        error: String,
        retry_after_ms: Option<u64>,
    },
    /// The wflow returned `result` after `steps` steps. Ends the session.
    Finished {
        steps: StepIndex,
        result: Result<Json, TerminalError>,
    },
    /// The kit stopped the attempt. Ends the session.
    Faulted(Fault),
}

impl Yield {
    /// Whether the session is over: it yields nothing more and takes no resume.
    pub fn ends_session(&self) -> bool {
        match self {
            Self::Completed { .. } | Self::Wait { .. } => false,
            Self::Failed { .. } | Self::Finished { .. } | Self::Faulted(_) => true,
        }
    }
}

/// What the partition answers a yield with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Resume {
    /// The outcome of [`Yield::Completed`] for `step` is in the journal.
    Committed { step: StepIndex },
    /// The wait of [`Yield::Wait`] for `step` resolved with `outcome`, which is in the journal.
    Resolved {
        step: StepIndex,
        outcome: StepOutcome,
    },
}
