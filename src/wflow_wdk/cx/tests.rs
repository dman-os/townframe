use super::*;
use crate::port::Entered;
use crate::port::Settled;
use crate::port::StepPort;
use futures::FutureExt;
use std::task::Context;
use std::task::Poll;

/// Like the guest half of an import: a handle that can ask for a single answer.
/// It neither receives a journal at construction nor has a cursor to advance.
struct RecordedRun;

impl StepPort for RecordedRun {
    fn enter(&self, meta: StepMeta) -> Entered {
        assert_eq!(meta, named(StepKind::Run, "ticket"));
        Entered::Replayed(StepOutcome::Value("42".into()))
    }

    fn ran(&self, _: StepOutcome) {
        unreachable!("replay must not propose a write")
    }

    fn run_failed(&self, _: String, _: Option<RunRetryPolicy>) {
        unreachable!("replay must not propose a retry")
    }

    fn wait(&self, _: Wait) {
        unreachable!("this workflow only calls run")
    }

    fn poll_settled(&self, _: &mut Context<'_>) -> Poll<Settled> {
        unreachable!("a recorded run needs no new acknowledgement")
    }
}

#[test]
fn a_handler_replays_via_a_step_port_without_a_journal() {
    let mut cx = WflowCtx::new("job-a".into(), Arc::new(RecordedRun));
    let ticket = cx.run::<u32, _>("ticket", || async { panic!("already recorded") });
    assert_eq!(ticket.now_or_never(), Some(Ok(42)));
}
