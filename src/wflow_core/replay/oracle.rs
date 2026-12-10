//! The naive replay machine: no phase and no counters. It keeps what happened in the attempt as
//! a list and answers every input by reading the list again: the cursor is a count over it, the
//! step in flight is whatever follows the last finished step, and the retry loop starts at the
//! last resume found in it. The differential test holds
//! [`ReplayMachine`](super::ReplayMachine) to it.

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

use super::Entered;
use super::RunFailed;
use super::Settled;

#[derive(Debug, Clone)]
enum Event {
    /// A step was answered from the journal.
    Replayed,
    /// A step was entered past the journal.
    Fresh(StepMeta),
    /// The fresh step's outcome went to the partition.
    Proposed,
    /// The fresh step's wait went to the partition.
    Parked,
    /// The partition answered.
    Resumed(Instant, Settled),
    /// The wflow took the answer: the fresh step is done.
    Taken,
    /// The attempt ended.
    Ended,
}

pub(super) struct Oracle {
    started: Instant,
    journal: Vec<JournalEntry>,
    retry_info: EntryRetryInfo,
    history: Vec<Event>,
    /// The last yield made, until it is taken.
    outbox: Option<Yield>,
}

impl Oracle {
    pub(super) fn new(
        now: Instant,
        journal: Vec<JournalEntry>,
        retry_info: EntryRetryInfo,
    ) -> Self {
        Self {
            started: now,
            journal,
            retry_info,
            history: vec![],
            outbox: None,
        }
    }

    pub(super) fn is_ended(&self) -> bool {
        self.history
            .iter()
            .any(|event| matches!(event, Event::Ended))
    }

    pub(super) fn cursor(&self) -> StepIndex {
        self.history
            .iter()
            .filter(|event| matches!(event, Event::Replayed | Event::Taken))
            .count() as StepIndex
    }

    /// What happened to the step in flight: everything since the wflow last finished a step.
    fn in_flight(&self) -> &[Event] {
        let from = self
            .history
            .iter()
            .rposition(|event| matches!(event, Event::Replayed | Event::Taken))
            .map_or(0, |last| last + 1);
        &self.history[from..]
    }

    /// The kind of the fresh step that was entered and has not reported, if there is one: what
    /// `ran`, `run_failed` and `wait` need.
    pub(super) fn active(&self) -> Option<StepKind> {
        match self.in_flight() {
            [Event::Fresh(meta)] => Some(meta.kind),
            _ => None,
        }
    }

    /// Whether `resume` answers the yield in flight, the yield having been taken.
    pub(super) fn answers(&self, resume: &Resume) -> bool {
        if self.outbox.is_some() {
            return false;
        }
        match (self.in_flight(), resume) {
            ([Event::Fresh(_), Event::Proposed], Resume::Committed { step }) => {
                *step == self.cursor()
            }
            ([Event::Fresh(_), Event::Parked], Resume::Resolved { step, .. }) => {
                *step == self.cursor()
            }
            _ => false,
        }
    }

    pub(super) fn take_yield(&mut self) -> Option<Yield> {
        self.outbox.take()
    }

    fn end(&mut self, terminal: Yield) {
        self.history.push(Event::Ended);
        self.outbox = Some(terminal);
    }

    pub(super) fn enter(&mut self, meta: StepMeta) -> Entered {
        if self.is_ended() {
            return Entered::Ended;
        }
        let step = self.cursor();
        if !self.in_flight().is_empty() {
            self.end(Yield::Faulted(Fault::Abandoned { step }));
            return Entered::Ended;
        }
        let Some(recorded) = self.journal.get(step as usize).cloned() else {
            self.history.push(Event::Fresh(meta));
            return Entered::Fresh;
        };
        if recorded.meta == meta {
            self.history.push(Event::Replayed);
            return Entered::Replayed(recorded.outcome);
        }
        self.end(Yield::Faulted(Fault::Diverged {
            step,
            expected: recorded.meta,
            found: meta,
        }));
        Entered::Ended
    }

    fn fresh_meta(&self) -> StepMeta {
        match self.in_flight() {
            [Event::Fresh(meta)] => meta.clone(),
            other => panic!("no fresh step is active: {other:?}"),
        }
    }

    pub(super) fn ran(&mut self, outcome: StepOutcome) {
        let meta = self.fresh_meta();
        self.outbox = Some(Yield::Completed {
            step: self.cursor(),
            meta,
            outcome,
        });
        self.history.push(Event::Proposed);
    }

    pub(super) fn wait(&mut self, wait: Wait) {
        let meta = self.fresh_meta();
        self.outbox = Some(Yield::Wait {
            step: self.cursor(),
            meta,
            wait,
        });
        self.history.push(Event::Parked);
    }

    /// The failures since progress, the one at `now` counted: the partition's count and loop
    /// if nothing was resumed in this attempt, and one failure since the last resume otherwise.
    fn failing(&self, now: Instant) -> EntryRetryInfo {
        let ms_since = |then: Instant| {
            u64::try_from(now.saturating_duration_since(then).as_millis()).unwrap_or(u64::MAX)
        };
        let last_resume = self.history.iter().rev().find_map(|event| match event {
            Event::Resumed(at, _) => Some(*at),
            _ => None,
        });
        match last_resume {
            Some(at) => EntryRetryInfo {
                retry_count: 1,
                retry_loop_ms: ms_since(at),
            },
            None => EntryRetryInfo {
                retry_count: self.retry_info.retry_count.saturating_add(1),
                retry_loop_ms: self
                    .retry_info
                    .retry_loop_ms
                    .saturating_add(ms_since(self.started)),
            },
        }
    }

    pub(super) fn run_failed(
        &mut self,
        now: Instant,
        error: String,
        policy: Option<&RunRetryPolicy>,
    ) -> RunFailed {
        let decision = policy.map(|policy| self.failing(now).next_retry(policy));
        if decision == Some(NextRetry::GiveUp) {
            self.ran(StepOutcome::TerminalErr(TerminalError { message: error }));
            return RunFailed::GaveUp;
        }
        let retry_after_ms = decision.map(|decision| match decision {
            NextRetry::After(delay) => u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
            NextRetry::GiveUp => unreachable!("handled above"),
        });
        self.end(Yield::Failed {
            at: self.cursor(),
            error,
            retry_after_ms,
        });
        RunFailed::Ended
    }

    pub(super) fn resumed(&mut self, now: Instant, resume: Resume) {
        let settled = match resume {
            Resume::Committed { .. } => Settled::Committed,
            Resume::Resolved { outcome, .. } => Settled::Resolved(outcome),
        };
        self.history.push(Event::Resumed(now, settled));
    }

    pub(super) fn take_settled(&mut self) -> Option<Settled> {
        if self.is_ended() {
            return None;
        }
        let Some(Event::Resumed(_, settled)) = self.in_flight().last().cloned() else {
            return None;
        };
        self.history.push(Event::Taken);
        Some(settled)
    }

    pub(super) fn returned(&mut self, result: Result<Json, TerminalError>) {
        if self.is_ended() {
            return;
        }
        let steps = self.cursor();
        let recorded = self.journal.len() as StepIndex;
        let terminal = if !self.in_flight().is_empty() {
            Yield::Faulted(Fault::Abandoned { step: steps })
        } else if steps < recorded {
            Yield::Faulted(Fault::Truncated { steps, recorded })
        } else {
            Yield::Finished { steps, result }
        };
        self.end(terminal);
    }

    pub(super) fn failed(&mut self, error: String) {
        if self.is_ended() {
            return;
        }
        self.end(Yield::Failed {
            at: self.cursor(),
            error,
            retry_after_ms: None,
        });
    }

    #[expect(
        dead_code,
        reason = "mirrors ReplayMachine::panicked for law/oracle parity"
    )]
    pub(super) fn panicked(&mut self, message: String) {
        if self.is_ended() {
            return;
        }
        self.end(Yield::Faulted(Fault::Panicked { message }));
    }
}
