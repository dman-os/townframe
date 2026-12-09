//! The session protocol: what one attempt at a job and the partition that granted it say to each
//! other. The partition opens a session with a [`Start`]; the session answers with [`Yield`]s and
//! the partition answers the ones that ask for it with a [`Resume`].
//!
//! Every message names the step it is about by its index in the job's journal, so the messages
//! correlate without relying on their order. Today a job's steps are sequential and a session
//! has at most one yield unanswered; concurrent steps would change the machines, not this
//! vocabulary.
//!
//! The session protocol ends at the execution host. A Wasm guest sees only individual steps
//! through its imports; `Start` is not the argument to a guest entry point.

use serde::Deserialize;
use serde::Serialize;

use wflow_wdk::Json;
use wflow_wdk::TerminalError;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

/// A step's position in its job's journal: the first durable boundary a wflow enters is step 0.
pub type StepIndex = u64;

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

/// Why the host stopped an attempt during replay. None of these is the wflow's own result, and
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
    /// A Wasm guest trapped or violated the host step-port import contract.
    Panicked { message: String },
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
