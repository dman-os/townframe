//! The execution host's replay machine for one attempt, sans-IO.
//!
//! A job is run by running its wflow from the top, again and again: after a crash, a failure or
//! a long wait, a new attempt starts with the journal of the steps recorded so far. The machine
//! is what turns that journal back into the wflow's progress. Each step the wflow enters is
//! answered from the journal while the journal lasts (replay), and after it each step is
//! proposed to the partition and settled by its answer, so the wflow never acts on an outcome
//! that is not recorded.
//!
//! It is one value with no I/O, clock or async. The execution host feeds it the handler's step
//! requests and the partition's replies. [`Session`](crate::session::Session) does this directly
//! for a Rust handler. A component host can do the same behind imports: only the requested
//! outcome crosses into guest memory, and replay costs no round trips to the partition.
//!
//! # Inputs
//!
//! | From | Input | Meaning |
//! | --- | --- | --- |
//! | wflow | [`enter`](ReplayMachine::enter) | the wflow reached a durable boundary |
//! | wflow | [`ran`](ReplayMachine::ran) | the run's closure ended with an outcome to record |
//! | wflow | [`run_failed`](ReplayMachine::run_failed) | the run's closure failed and may be retried |
//! | wflow | [`wait`](ReplayMachine::wait) | the step parks the job |
//! | wflow | [`take_settled`](ReplayMachine::take_settled) | the wflow asks whether its step is settled |
//! | wflow | [`returned`](ReplayMachine::returned), [`failed`](ReplayMachine::failed) | the wflow function ended |
//! | partition | [`resumed`](ReplayMachine::resumed) | the answer to the yield in flight |
//!
//! # Laws
//!
//! 1. **Replay answers from the journal.** While recorded steps remain, `enter` with the meta
//!    recorded at the cursor answers [`Entered::Replayed`] with the recorded outcome and
//!    advances the cursor. It yields nothing: a replayed step costs the partition no message.
//! 2. **A fork ends the attempt.** `enter` with another kind or name than the one recorded at
//!    the cursor answers [`Entered::Ended`] and yields [`Fault::Diverged`] with the step, the
//!    recorded meta and the offered one. The wflow is never handed a value recorded for
//!    different code.
//! 3. **Fresh steps are numbered by the journal.** Past the journal `enter` answers
//!    [`Entered::Fresh`], and the step's index is the cursor: the count of steps recorded
//!    before the attempt plus those settled in it. Its [`Yield::Completed`] or [`Yield::Wait`]
//!    carries that index and the entered meta, so one attempt's yields number the journal's
//!    next entries in order, without a gap or a repeat.
//! 4. **Durability before visibility.** A fresh step is settled only by the partition's answer
//!    to its yield: [`Resume::Committed`] for a `Completed`, [`Resume::Resolved`] for a `Wait`,
//!    naming the same step. `take_settled` is `None` until then, and hands the settlement over
//!    once. A resume that answers nothing in flight (another step, the other kind, a yield the
//!    driver has not taken) is a driver bug and panics.
//! 5. **Without a policy a failed run is the partition's to retry.** `run_failed` with no
//!    policy yields [`Yield::Failed`] with no `retry_after_ms` and ends the attempt.
//! 6. **A policy decides from the failures since progress.** `run_failed` with a policy asks
//!    it with a retry count of the failures the partition counted at the start plus this one,
//!    and a loop duration of the partition's plus the time since the attempt started. If the
//!    policy retries, the attempt ends with `Failed` carrying its delay. If it gives up, the
//!    error becomes the step's outcome: a `Completed` with a [`StepOutcome::TerminalErr`], which
//!    settles like any other, so the wflow hears of the failure only once it is recorded.
//! 7. **Progress resets the retry loop.** A resume is progress: the failures counted before it
//!    are forgotten and the loop's clock restarts at the resume. A run failing after it is on
//!    its first failure.
//! 8. **The wflow's return is checked against the journal.** `returned` with the whole journal
//!    replayed yields [`Yield::Finished`] with the cursor as `steps`. With recorded steps left
//!    it yields [`Fault::Truncated`]: a wflow that stops short of what it recorded has forked.
//!    `failed` yields `Failed` at the cursor wherever that is, since a failure says nothing of
//!    the steps not reached.
//! 9. **Steps are sequential.** `enter` or `returned` while a fresh step is in flight (entered
//!    and not yet taken as settled) yields [`Fault::Abandoned`] for that step: its future was
//!    dropped. `failed` then is still a plain failure.
//! 10. **One end.** `Failed`, `Finished` and `Faulted` end the attempt. The first to happen is
//!     the one yielded: it replaces a yield nobody took, and afterwards `enter` answers
//!     `Ended`, `returned` and `failed` do nothing and nothing more is yielded.
//! 11. **One yield at a time.** At most one yield is pending, and `take_yield` hands each
//!     over once.
//! 12. **Time.** The machine reads no clock. A `now` behind the last one it was given counts
//!     as no time passed.
//!
//! # Testing
//!
//! Each law has a `law_N_...` test. `oracle` is a naive machine that keeps the whole history of
//! the attempt and recomputes every answer from it; a differential proptest drives both with
//! the same inputs and compares every answer. The whole kit (this machine under the real
//! [`WflowCtx`](wflow_wdk::WflowCtx) and [`Session`](crate::session::Session)) is simulated against a fake
//! partition in `session/tests/sim.rs`, through crashes, lost acknowledgements and retries.
//!
//! There is no model-checked spec of this machine alone: it is one actor fed one input at a
//! time, so it has no interleavings of its own to explore. Those are between sessions and the
//! partition, and are modelled with the partition.

use std::collections::VecDeque;
use wflow_wdk::port::Entered;
use wflow_wdk::port::Settled;

use crate::protocol::EntryRetryInfo;
use crate::protocol::Fault;
use crate::protocol::JournalEntry;
use crate::protocol::Resume;
use crate::protocol::StepIndex;
use crate::protocol::Yield;
use crate::retry::NextRetry;
use big_automata::kit::Instant;
use wflow_wdk::Json;
use wflow_wdk::RunRetryPolicy;
use wflow_wdk::TerminalError;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;

/// What [`ReplayMachine::run_failed`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunFailed {
    /// The attempt is over, to be retried: the wflow must not go on.
    Ended,
    /// The run's policy gave up. The error is being recorded as the step's outcome, and the
    /// step settles when it is.
    GaveUp,
}

#[derive(Debug)]
enum Phase {
    /// Between steps.
    Idle,
    /// A fresh step was entered and has not reported.
    Active(StepMeta),
    /// A run's outcome is with the partition.
    Committing,
    /// A wait is with the partition.
    Waiting,
    /// The partition answered and the wflow has not taken it.
    Settled(Settled),
    Ended,
}

/// One attempt's replay state. See the [module](self) docs for the laws.
#[derive(Debug)]
pub struct ReplayMachine {
    /// The recorded steps not replayed yet, oldest first.
    recorded: VecDeque<JournalEntry>,
    /// The index of the step in flight, or of the next one between steps: how many steps were
    /// replayed or settled and taken.
    cursor: StepIndex,
    phase: Phase,
    /// The yield nobody took yet.
    outbox: Option<Yield>,
    /// Failures since the last progress, as the partition counted them at the start; zero
    /// after a resume.
    failures: u32,
    /// How long those failures had taken when `since` was set.
    loop_ms: u64,
    /// When the attempt started, or its last resume.
    since: Instant,
}

impl ReplayMachine {
    /// An attempt that starts at `now` with `journal` recorded.
    pub fn new(now: Instant, journal: Vec<JournalEntry>, retry_info: EntryRetryInfo) -> Self {
        Self {
            recorded: journal.into(),
            cursor: 0,
            phase: Phase::Idle,
            outbox: None,
            failures: retry_info.retry_count,
            loop_ms: retry_info.retry_loop_ms,
            since: now,
        }
    }

    /// The index of the step in flight, or of the next one between steps.
    pub fn cursor(&self) -> StepIndex {
        self.cursor
    }

    /// Whether the attempt is over.
    pub fn is_ended(&self) -> bool {
        matches!(self.phase, Phase::Ended)
    }

    /// The kind of the fresh step currently awaiting a proposal (`ran`, `run_failed`, or `wait`),
    /// if any. Host boundaries (such as a Wasm WIT plugin) check this before forwarding untrusted
    /// guest import calls so a protocol violation faults the attempt instead of panicking the host.
    pub fn active_step_kind(&self) -> Option<StepKind> {
        match &self.phase {
            Phase::Active(meta) => Some(meta.kind),
            _ => None,
        }
    }

    /// The pending yield, handed over once.
    pub fn take_yield(&mut self) -> Option<Yield> {
        self.outbox.take()
    }

    fn end(&mut self, terminal: Yield) {
        self.phase = Phase::Ended;
        self.outbox = Some(terminal);
    }

    /// The wflow reached a durable boundary.
    pub fn enter(&mut self, meta: StepMeta) -> Entered {
        match self.phase {
            Phase::Idle => {}
            Phase::Ended => return Entered::Ended,
            Phase::Active(_) | Phase::Committing | Phase::Waiting | Phase::Settled(_) => {
                self.end(Yield::Faulted(Fault::Abandoned { step: self.cursor }));
                return Entered::Ended;
            }
        }
        let Some(recorded) = self.recorded.front() else {
            self.phase = Phase::Active(meta);
            return Entered::Fresh;
        };
        if recorded.meta != meta {
            let fault = Fault::Diverged {
                step: self.cursor,
                expected: recorded.meta.clone(),
                found: meta,
            };
            self.end(Yield::Faulted(fault));
            return Entered::Ended;
        }
        let entry = self.recorded.pop_front().expect("the front was just read");
        self.cursor += 1;
        Entered::Replayed(entry.outcome)
    }

    /// The fresh run's closure ended with an outcome to record: its value, or the terminal error
    /// it returned. The step settles on [`Resume::Committed`].
    ///
    /// Panics unless a fresh run step is active.
    pub fn ran(&mut self, outcome: StepOutcome) {
        let meta = self.take_active(StepKind::Run);
        self.phase = Phase::Committing;
        self.outbox = Some(Yield::Completed {
            step: self.cursor,
            meta,
            outcome,
        });
    }

    /// The fresh run's closure failed at `now` with an error another try may not meet.
    ///
    /// Panics unless a fresh run step is active.
    pub fn run_failed(
        &mut self,
        now: Instant,
        error: String,
        policy: Option<&RunRetryPolicy>,
    ) -> RunFailed {
        assert!(
            matches!(&self.phase, Phase::Active(meta) if meta.kind == StepKind::Run),
            "no run step is active: {:?}",
            self.phase
        );
        let retry_after_ms = match policy.map(|policy| self.failing(now).next_retry(policy)) {
            None => None,
            Some(NextRetry::After(delay)) => {
                Some(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX))
            }
            Some(NextRetry::GiveUp) => {
                self.ran(StepOutcome::TerminalErr(TerminalError { message: error }));
                return RunFailed::GaveUp;
            }
        };
        self.end(Yield::Failed {
            at: self.cursor,
            error,
            retry_after_ms,
        });
        RunFailed::Ended
    }

    /// The fresh step parks the job on `wait`. The step settles on [`Resume::Resolved`].
    ///
    /// Panics unless a fresh step of `wait`'s kind is active.
    pub fn wait(&mut self, wait: Wait) {
        let meta = self.take_active(wait.kind());
        self.phase = Phase::Waiting;
        self.outbox = Some(Yield::Wait {
            step: self.cursor,
            meta,
            wait,
        });
    }

    /// The partition's answer, at `now`, to the yield in flight.
    ///
    /// Panics if `resume` does not answer it (law 4).
    pub fn resumed(&mut self, now: Instant, resume: Resume) {
        assert!(
            self.outbox.is_none(),
            "a resume answers a yield the driver took, and {:?} is still pending",
            self.outbox
        );
        let settled = match (&self.phase, resume) {
            (Phase::Committing, Resume::Committed { step }) if step == self.cursor => {
                Settled::Committed
            }
            (Phase::Waiting, Resume::Resolved { step, outcome }) if step == self.cursor => {
                Settled::Resolved(outcome)
            }
            (phase, resume) => panic!(
                "{resume:?} does not answer the yield in flight (step {}, {phase:?})",
                self.cursor
            ),
        };
        self.phase = Phase::Settled(settled);
        self.failures = 0;
        self.loop_ms = 0;
        self.since = now;
    }

    /// How the step in flight was settled, once the partition has answered. Handed over once:
    /// the step is done and the cursor moves past it.
    pub fn take_settled(&mut self) -> Option<Settled> {
        if !matches!(self.phase, Phase::Settled(_)) {
            return None;
        }
        let Phase::Settled(settled) = std::mem::replace(&mut self.phase, Phase::Idle) else {
            unreachable!("the phase was just matched")
        };
        self.cursor += 1;
        Some(settled)
    }

    /// The wflow function returned its result: a value, or a failure no retry fixes.
    pub fn returned(&mut self, result: Result<Json, TerminalError>) {
        let terminal = match self.phase {
            Phase::Ended => return,
            Phase::Idle if self.recorded.is_empty() => Yield::Finished {
                steps: self.cursor,
                result,
            },
            Phase::Idle => Yield::Faulted(Fault::Truncated {
                steps: self.cursor,
                recorded: self.cursor + self.recorded.len() as StepIndex,
            }),
            Phase::Active(_) | Phase::Committing | Phase::Waiting | Phase::Settled(_) => {
                Yield::Faulted(Fault::Abandoned { step: self.cursor })
            }
        };
        self.end(terminal);
    }

    /// The wflow function failed with an error another attempt may not meet.
    pub fn failed(&mut self, error: String) {
        if self.is_ended() {
            return;
        }
        self.end(Yield::Failed {
            at: self.cursor,
            error,
            retry_after_ms: None,
        });
    }

    /// A Wasm guest trapped or broke the host step-port import contract.
    /// Like [`failed`](Self::failed), ignored once the attempt has already ended so the first
    /// terminal yield stands (law 10).
    pub fn panicked(&mut self, message: String) {
        if self.is_ended() {
            return;
        }
        self.end(Yield::Faulted(Fault::Panicked { message }));
    }

    /// The fresh step that is active, which must be of `kind`.
    fn take_active(&mut self, kind: StepKind) -> StepMeta {
        match std::mem::replace(&mut self.phase, Phase::Idle) {
            Phase::Active(meta) if meta.kind == kind => meta,
            phase => panic!("no {kind:?} step is active: {phase:?}"),
        }
    }

    /// The retry loop as of a failure at `now`, that failure counted.
    fn failing(&self, now: Instant) -> EntryRetryInfo {
        let elapsed = now.saturating_duration_since(self.since).as_millis();
        EntryRetryInfo {
            retry_count: self.failures.saturating_add(1),
            retry_loop_ms: self
                .loop_ms
                .saturating_add(u64::try_from(elapsed).unwrap_or(u64::MAX)),
        }
    }
}
