//! The kit end to end: real wflows over the real [`WflowCtx`] and [`Session`], run by a fake
//! partition that keeps the journal, counts failures and answers yields the way the protocol
//! says a partition does.
//!
//! `sim` runs generated wflows through crashes, lost acknowledgements and retries and checks
//! what must hold on every path; `scenarios` pins the behaviours an author relies on, one test
//! each.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use futures::FutureExt;

use super::*;
use crate::protocol::EntryRetryInfo;
use crate::protocol::JournalEntry;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;

mod scenarios;
mod sim;

/// What the tests' wflows and their partition share: the time, and what the wflows did to the
/// world outside the journal.
#[derive(Default)]
pub(super) struct World {
    state: Mutex<WorldState>,
}

#[derive(Default)]
struct WorldState {
    now_ms: u64,
    /// How many steps the journal records.
    recorded: usize,
    /// How many times each run's closure was executed, by the run's step.
    executions: BTreeMap<usize, u32>,
}

impl World {
    pub(super) fn now_ms(&self) -> u64 {
        self.state.lock().unwrap().now_ms
    }

    pub(super) fn advance(&self, ms: u64) {
        self.state.lock().unwrap().now_ms += ms;
    }

    /// The closure of the run at `step` executes, taking `takes_ms`. Answers how many times it
    /// has now. The closure of a recorded step must never run again: that is the whole point.
    pub(super) fn execute(&self, step: usize, takes_ms: u64) -> u32 {
        let mut state = self.state.lock().unwrap();
        assert!(
            step >= state.recorded,
            "the run at step {step} ran again with {} steps recorded",
            state.recorded
        );
        state.now_ms += takes_ms;
        let executions = state.executions.entry(step).or_default();
        *executions += 1;
        *executions
    }

    pub(super) fn executions(&self, step: usize) -> u32 {
        let state = self.state.lock().unwrap();
        state.executions.get(&step).copied().unwrap_or(0)
    }

    pub(super) fn total_executions(&self) -> u32 {
        self.state.lock().unwrap().executions.values().sum()
    }

    /// A clock that reads this world's time.
    pub(super) fn clock(self: &Arc<Self>) -> Clock {
        static ORIGIN: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);
        let world = Arc::clone(self);
        Arc::new(move || *ORIGIN + Duration::from_millis(world.now_ms()))
    }
}

/// The partition's side of one job: its journal and its count of failures since progress.
pub(super) struct Partition {
    pub(super) world: Arc<World>,
    pub(super) journal: Vec<JournalEntry>,
    pub(super) attempts: u32,
    /// Failures since the last step was recorded.
    pub(super) failures: u32,
    /// When the first of those failures' tries began.
    loop_started_ms: u64,
    attempt_started_ms: u64,
    last_progress_ms: u64,
}

impl Partition {
    pub(super) fn new() -> Self {
        Self::with_journal(vec![])
    }

    /// A job that already recorded `journal`.
    pub(super) fn with_journal(journal: Vec<JournalEntry>) -> Self {
        let world = Arc::new(World::default());
        world.state.lock().unwrap().recorded = journal.len();
        Self {
            world,
            journal,
            attempts: 0,
            failures: 0,
            loop_started_ms: 0,
            attempt_started_ms: 0,
            last_progress_ms: 0,
        }
    }

    /// When the try that is running now began: at the attempt's start, or at the step recorded
    /// in it last.
    fn try_started_ms(&self) -> u64 {
        self.attempt_started_ms.max(self.last_progress_ms)
    }

    /// The retry loop as of a failure now, that failure counted: what a run's policy is asked
    /// with, computed the partition's way.
    pub(super) fn failing(&self) -> EntryRetryInfo {
        let loop_started_ms = if self.failures == 0 {
            self.try_started_ms()
        } else {
            self.loop_started_ms
        };
        EntryRetryInfo {
            retry_count: self.failures + 1,
            retry_loop_ms: self.world.now_ms() - loop_started_ms,
        }
    }

    /// Begin an attempt at the wflow `key` with the journal as it stands.
    pub(super) fn start<F>(
        &mut self,
        key: &str,
        args_json: &str,
        route: impl FnOnce(&str, WflowCtx, Json) -> Option<F>,
    ) -> Option<Session<F>>
    where
        F: Future<Output = Result<Json, WflowError>>,
    {
        self.attempts += 1;
        self.attempt_started_ms = self.world.now_ms();
        let retry_loop_ms = if self.failures == 0 {
            0
        } else {
            self.world.now_ms() - self.loop_started_ms
        };
        let start = Start {
            job_id: "job-1".into(),
            wflow_key: key.into(),
            args_json: args_json.into(),
            journal: self.journal.clone(),
            retry_info: EntryRetryInfo {
                retry_count: self.failures,
                retry_loop_ms,
            },
        };
        Session::start(start, self.world.clock(), route)
    }

    /// A step is recorded: that is progress.
    pub(super) fn record(&mut self, entry: JournalEntry) {
        self.journal.push(entry);
        self.world.state.lock().unwrap().recorded = self.journal.len();
        self.failures = 0;
        self.last_progress_ms = self.world.now_ms();
    }

    /// The attempt failed; the next one starts `backoff_ms` later.
    pub(super) fn fail(&mut self, backoff_ms: u64) {
        if self.failures == 0 {
            self.loop_started_ms = self.try_started_ms();
        }
        self.failures += 1;
        self.world.advance(backoff_ms);
    }

    /// Record what `yielded` asks for and resume the session: a completion with its outcome, a
    /// wait with `resolution`.
    pub(super) fn answer<F>(
        &mut self,
        session: &mut Session<F>,
        yielded: Yield,
        resolution: StepOutcome,
    ) where
        F: Future<Output = Result<Json, WflowError>>,
    {
        match yielded {
            Yield::Completed {
                step,
                meta,
                outcome,
            } => {
                assert_eq!(step as usize, self.journal.len());
                self.record(JournalEntry { meta, outcome });
                session.resume(Resume::Committed { step });
            }
            Yield::Wait { step, meta, .. } => {
                assert_eq!(step as usize, self.journal.len());
                self.record(JournalEntry {
                    meta,
                    outcome: resolution.clone(),
                });
                session.resume(Resume::Resolved {
                    step,
                    outcome: resolution,
                });
            }
            ended => panic!("{ended:?} takes no answer"),
        }
    }
}

/// The session's next yield, which the tests' wflows always reach without waiting on anything
/// outside the session.
pub(super) fn next<F>(session: &mut Session<F>) -> Yield
where
    F: Future<Output = Result<Json, WflowError>>,
{
    session
        .next_yield()
        .now_or_never()
        .expect("the wflow parked without yielding")
}

pub(super) fn value(json: &str) -> StepOutcome {
    StepOutcome::Value(json.to_owned())
}

pub(super) fn meta(kind: StepKind, name: Option<&str>) -> StepMeta {
    StepMeta {
        kind,
        name: name.map(str::to_owned),
    }
}
