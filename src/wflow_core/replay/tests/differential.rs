//! The machine against its naive oracle: the same inputs, every answer compared after every
//! step. Step identities come from a domain of a few kinds and names, so a drawn step often
//! matches what the journal records and often forks from it; time is drawn at random, so it
//! goes back as often as forward; and the wflow's inputs arrive in any order, so steps are
//! abandoned, ended twice and returned from early.
//!
//! Inputs that are a driver's bug (law 4, and reporting on a step that is not active) panic the
//! machine, and are skipped here on the oracle's word: the law tests pin each of them.

use proptest::prelude::*;

use super::*;
use crate::replay::oracle::Oracle;

#[derive(Debug, Clone)]
enum Op {
    /// Whatever moves the attempt forward from where it is, one input of it: report on the
    /// active step, take the yield, answer it, take the settlement, or enter the next step as
    /// [`Op::EnterRecorded`] does. Drawn often, so that attempts get somewhere between the
    /// inputs that derail them.
    Next {
        outcome: StepOutcome,
        timeout_ms: Option<u64>,
        else_meta: StepMeta,
    },
    /// Enter the step the journal records at the cursor, or `else_meta` past the journal.
    EnterRecorded {
        else_meta: StepMeta,
    },
    Enter(StepMeta),
    Ran(StepOutcome),
    RunFailed(Option<RunRetryPolicy>),
    Wait {
        timeout_ms: Option<u64>,
    },
    /// Answer the yield in flight: commit a completion, resolve a wait with this.
    Resume(StepOutcome),
    TakeSettled,
    TakeYield,
    Returned(Result<Json, TerminalError>),
    Failed,
}

fn any_meta() -> impl Strategy<Value = StepMeta> {
    let kind = prop_oneof![
        3 => Just(StepKind::Run),
        1 => Just(StepKind::Sleep),
        1 => Just(StepKind::Signal),
        1 => Just(StepKind::Promise),
    ];
    let name = prop_oneof![Just(None), Just(Some("a")), Just(Some("b"))];
    (kind, name).prop_map(|(kind, name)| meta(kind, name))
}

fn any_outcome() -> impl Strategy<Value = StepOutcome> {
    prop_oneof![
        3 => Just(value("1")),
        1 => Just(value("2")),
        1 => Just(terminal("no")),
        1 => Just(StepOutcome::TimedOut),
    ]
}

fn any_policy() -> impl Strategy<Value = Option<RunRetryPolicy>> {
    prop_oneof![
        2 => Just(None),
        2 => (1u32..5).prop_map(|attempts| Some(policy(Some(attempts), None))),
        2 => (0u64..2500).prop_map(|loop_ms| Some(policy(None, Some(loop_ms)))),
        1 => Just(Some(policy(None, None))),
    ]
}

fn any_timeout() -> impl Strategy<Value = Option<u64>> {
    prop::option::of(0u64..50)
}

fn any_op() -> impl Strategy<Value = (u64, Op)> {
    let op = prop_oneof![
        60 => (any_outcome(), any_timeout(), any_meta()).prop_map(
            |(outcome, timeout_ms, else_meta)| Op::Next { outcome, timeout_ms, else_meta }
        ),
        2 => any_meta().prop_map(|else_meta| Op::EnterRecorded { else_meta }),
        1 => any_meta().prop_map(Op::Enter),
        6 => any_outcome().prop_map(Op::Ran),
        4 => any_policy().prop_map(Op::RunFailed),
        6 => any_timeout().prop_map(|timeout_ms| Op::Wait { timeout_ms }),
        8 => any_outcome().prop_map(Op::Resume),
        8 => Just(Op::TakeSettled),
        8 => Just(Op::TakeYield),
        1 => prop_oneof![
            Just(Ok("9".to_owned())),
            Just(Err(TerminalError::new("declined"))),
        ]
        .prop_map(Op::Returned),
        1 => Just(Op::Failed),
    ];
    (0u64..3000, op)
}

fn any_journal() -> impl Strategy<Value = Vec<JournalEntry>> {
    prop::collection::vec(
        (any_meta(), any_outcome()).prop_map(|(meta, outcome)| entry(meta, outcome)),
        0..5,
    )
}

/// The two machines, given every input together. Each method is one input and says whether it
/// did anything, which is what [`Op::Next`] goes by.
struct Pair {
    journal: Vec<JournalEntry>,
    real: ReplayMachine,
    naive: Oracle,
}

impl Pair {
    fn enter(&mut self, meta: StepMeta) {
        assert_eq!(
            self.real.enter(meta.clone()),
            self.naive.enter(meta.clone()),
            "enter {meta:?}"
        );
    }

    fn enter_recorded(&mut self, else_meta: StepMeta) {
        let meta = self
            .journal
            .get(self.naive.cursor() as usize)
            .map_or(else_meta, |recorded| recorded.meta.clone());
        self.enter(meta);
    }

    fn ran(&mut self, outcome: StepOutcome) -> bool {
        if self.naive.active() != Some(StepKind::Run) {
            return false;
        }
        self.real.ran(outcome.clone());
        self.naive.ran(outcome);
        true
    }

    fn run_failed(&mut self, now: Instant, policy: Option<&RunRetryPolicy>) {
        if self.naive.active() != Some(StepKind::Run) {
            return;
        }
        assert_eq!(
            self.real.run_failed(now, "down".into(), policy),
            self.naive.run_failed(now, "down".into(), policy),
            "run failed with {policy:?}"
        );
    }

    fn wait(&mut self, timeout_ms: Option<u64>) -> bool {
        let wait = match self.naive.active() {
            Some(StepKind::Sleep) => Wait::Timer {
                duration_ms: timeout_ms.unwrap_or(0),
            },
            Some(StepKind::Signal) => Wait::Signal { timeout_ms },
            Some(StepKind::Promise) => Wait::Promise { timeout_ms },
            Some(StepKind::Run) | None => return false,
        };
        self.real.wait(wait);
        self.naive.wait(wait);
        true
    }

    fn take_yield(&mut self) -> bool {
        let yielded = self.real.take_yield();
        assert_eq!(yielded, self.naive.take_yield(), "take yield");
        yielded.is_some()
    }

    fn resume(&mut self, now: Instant, outcome: StepOutcome) -> bool {
        let step = self.naive.cursor();
        let resume = [
            Resume::Committed { step },
            Resume::Resolved { step, outcome },
        ]
        .into_iter()
        .find(|resume| self.naive.answers(resume));
        let Some(resume) = resume else {
            return false;
        };
        self.real.resumed(now, resume.clone());
        self.naive.resumed(now, resume);
        true
    }

    fn take_settled(&mut self) -> bool {
        let settled = self.real.take_settled();
        assert_eq!(settled, self.naive.take_settled(), "take settled");
        settled.is_some()
    }

    fn apply(&mut self, now: Instant, op: Op) {
        match op {
            Op::Next {
                outcome,
                timeout_ms,
                else_meta,
            } => {
                let moved = self.ran(outcome.clone())
                    || self.wait(timeout_ms)
                    || self.take_yield()
                    || self.resume(now, outcome)
                    || self.take_settled();
                if !moved {
                    self.enter_recorded(else_meta);
                }
            }
            Op::EnterRecorded { else_meta } => self.enter_recorded(else_meta),
            Op::Enter(meta) => self.enter(meta),
            Op::Ran(outcome) => {
                self.ran(outcome);
            }
            Op::RunFailed(policy) => self.run_failed(now, policy.as_ref()),
            Op::Wait { timeout_ms } => {
                self.wait(timeout_ms);
            }
            Op::Resume(outcome) => {
                self.resume(now, outcome);
            }
            Op::TakeSettled => {
                self.take_settled();
            }
            Op::TakeYield => {
                self.take_yield();
            }
            Op::Returned(result) => {
                self.real.returned(result.clone());
                self.naive.returned(result);
            }
            Op::Failed => {
                self.real.failed("gone".into());
                self.naive.failed("gone".into());
            }
        }
    }
}

/// What a run of ops got to, so that the generator can be seen to reach what it is meant to.
#[derive(Debug, Default, PartialEq, Eq)]
struct Reached {
    cursor: StepIndex,
    ended: bool,
}

fn run_ops(
    start_ms: u64,
    journal: Vec<JournalEntry>,
    retry_info: EntryRetryInfo,
    ops: Vec<(u64, Op)>,
) -> Reached {
    let mut pair = Pair {
        real: ReplayMachine::new(at(start_ms), journal.clone(), retry_info),
        naive: Oracle::new(at(start_ms), journal.clone(), retry_info),
        journal,
    };
    for (now_ms, op) in ops {
        pair.apply(at(now_ms), op.clone());
        assert_eq!(
            pair.real.cursor(),
            pair.naive.cursor(),
            "cursor after {op:?}"
        );
        assert_eq!(
            pair.real.is_ended(),
            pair.naive.is_ended(),
            "ended after {op:?}"
        );
    }
    // What the last inputs left behind is compared too.
    pair.take_yield();
    pair.take_settled();
    Reached {
        cursor: pair.real.cursor(),
        ended: pair.real.is_ended(),
    }
}

proptest! {
    // The inputs that tell a wrong retry loop from a right one are a resume followed by a
    // failing run under a policy bounded in time: rare enough to want more than the default
    // number of cases, and a case is a few dozen calls.
    #![proptest_config(ProptestConfig::with_cases(2048))]

    #[test]
    fn the_machine_matches_the_naive_oracle(
        start_ms in 0u64..3000,
        journal in any_journal(),
        retry_count in 0u32..4,
        retry_loop_ms in 0u64..1500,
        ops in prop::collection::vec(any_op(), 1..60),
    ) {
        run_ops(start_ms, journal, failures(retry_count, retry_loop_ms), ops);
    }
}

/// The generator's reach, measured: a differential test whose inputs end every attempt in its
/// first few steps compares little. Fixed seeds, so the numbers do not move.
#[test]
fn the_generated_inputs_reach_past_the_journal_and_every_end() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::Config;
    use proptest::test_runner::RngAlgorithm;
    use proptest::test_runner::TestRng;
    use proptest::test_runner::TestRunner;

    let case = (any_journal(), prop::collection::vec(any_op(), 60));
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::deterministic_rng(RngAlgorithm::ChaCha),
    );
    let (mut past_journal, mut settled_three_fresh, mut ended, mut alive) = (0, 0, 0, 0);
    let cases = 400;
    for _ in 0..cases {
        let (journal, ops) = case
            .new_tree(&mut runner)
            .expect("the strategy rejects nothing")
            .current();
        let recorded = journal.len() as StepIndex;
        let reached = run_ops(0, journal, failures(0, 0), ops);
        past_journal += usize::from(reached.cursor > recorded);
        settled_three_fresh += usize::from(reached.cursor >= recorded + 3);
        ended += usize::from(reached.ended);
        alive += usize::from(!reached.ended);
    }
    assert!(
        past_journal * 2 > cases,
        "{past_journal} of {cases} settled a fresh step"
    );
    assert!(
        settled_three_fresh * 5 > cases,
        "{settled_three_fresh} of {cases} settled three fresh steps"
    );
    assert!(ended * 4 > cases, "{ended} of {cases} ended");
    assert!(alive * 25 > cases, "{alive} of {cases} were still going");
}
