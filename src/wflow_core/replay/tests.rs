//! The replay machine's tests: a `law_N_...` per law of the [parent module](super), and the
//! machine against its naive oracle.

use std::sync::LazyLock;
use std::time::Duration;

use super::*;

mod differential;
mod laws;

static T0: LazyLock<Instant> = LazyLock::new(Instant::now);

/// `ms` milliseconds after the tests' origin.
pub(super) fn at(ms: u64) -> Instant {
    *T0 + Duration::from_millis(ms)
}

pub(super) fn meta(kind: StepKind, name: Option<&str>) -> StepMeta {
    StepMeta {
        kind,
        name: name.map(str::to_owned),
    }
}

pub(super) fn run(name: &str) -> StepMeta {
    meta(StepKind::Run, Some(name))
}

pub(super) fn sleep() -> StepMeta {
    meta(StepKind::Sleep, None)
}

pub(super) fn signal(name: &str) -> StepMeta {
    meta(StepKind::Signal, Some(name))
}

pub(super) fn promise(name: &str) -> StepMeta {
    meta(StepKind::Promise, Some(name))
}

pub(super) fn value(json: &str) -> StepOutcome {
    StepOutcome::Value(json.to_owned())
}

pub(super) fn terminal(message: &str) -> StepOutcome {
    StepOutcome::TerminalErr(TerminalError::new(message))
}

pub(super) fn entry(meta: StepMeta, outcome: StepOutcome) -> JournalEntry {
    JournalEntry { meta, outcome }
}

pub(super) fn failures(retry_count: u32, retry_loop_ms: u64) -> EntryRetryInfo {
    EntryRetryInfo {
        retry_count,
        retry_loop_ms,
    }
}

/// A policy that doubles from 100ms up to 10s, bounded as given.
pub(super) fn policy(max_attempts: Option<u32>, max_duration_ms: Option<u64>) -> RunRetryPolicy {
    RunRetryPolicy {
        initial_delay: Duration::from_millis(100),
        factor: 2.0,
        max_delay: Duration::from_secs(10),
        max_attempts,
        max_duration: max_duration_ms.map(Duration::from_millis),
    }
}

/// An attempt that starts at the tests' origin with no failures behind it.
pub(super) fn attempt(journal: Vec<JournalEntry>) -> ReplayMachine {
    ReplayMachine::new(at(0), journal, EntryRetryInfo::default())
}

/// Take the pending yield and answer it as the partition would, at `now_ms`: a completion is
/// committed, a wait is resolved with `resolution`. Returns the yield.
pub(super) fn answer(machine: &mut ReplayMachine, now_ms: u64, resolution: StepOutcome) -> Yield {
    let yielded = machine.take_yield().expect("a yield is pending");
    let resume = match &yielded {
        Yield::Completed { step, .. } => Resume::Committed { step: *step },
        Yield::Wait { step, .. } => Resume::Resolved {
            step: *step,
            outcome: resolution,
        },
        ended => panic!("{ended:?} takes no answer"),
    };
    machine.resumed(at(now_ms), resume);
    yielded
}

/// Enter a fresh run, report `outcome`, have it committed at `now_ms` and take the settlement:
/// one whole step of progress.
pub(super) fn commit_run(
    machine: &mut ReplayMachine,
    name: &str,
    outcome: StepOutcome,
    now_ms: u64,
) {
    assert_eq!(machine.enter(run(name)), Entered::Fresh);
    machine.ran(outcome);
    answer(machine, now_ms, value("null"));
    assert_eq!(machine.take_settled(), Some(Settled::Committed));
}
