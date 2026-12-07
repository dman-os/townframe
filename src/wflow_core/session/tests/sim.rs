//! Generated wflows through crashes, lost acknowledgements and retries.
//!
//! A script is a list of steps and how each behaves: how often a run's closure fails, what it
//! ends as, what a wait resolves with. One wflow interprets any script, and the fake partition
//! drives it attempt after attempt, dropping the session at the points a node can stop at. What
//! must hold on every path is asserted where it happens: in the run's closure (it never runs
//! once recorded), on every yield (the journal grows in order, a policy's delays and give-ups
//! are the ones it computes from the partition's count) and at the end (what the wflow saw is
//! what the journal says).

use std::collections::VecDeque;

use color_eyre::eyre;
use proptest::prelude::*;

use super::*;
use crate::protocol::Fault;
use crate::retry::NextRetry;
use wflow_wdk::Run;
use wflow_wdk::RunRetryPolicy;
use wflow_wdk::TerminalError;
use wflow_wdk::port::Wait;

/// How many failures without progress the fake partition's own policy bears.
const PARTITION_MAX_FAILURES: u32 = 6;
/// The fake partition's backoff for a failure whose run asks for none.
const PARTITION_BACKOFF_MS: u64 = 25;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Fails {
    Never,
    /// The closure's first executions fail, this many of them.
    Times(u32),
    Always,
}

impl Fails {
    fn on(self, nth_execution: u32) -> bool {
        match self {
            Self::Never => false,
            Self::Times(times) => nth_execution <= times,
            Self::Always => true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum RunEnd {
    Value(u32),
    Terminal,
}

#[derive(Debug, Clone, PartialEq)]
enum Step {
    Run {
        name: String,
        fails: Fails,
        ends: RunEnd,
        retry: Option<RunRetryPolicy>,
        takes_ms: u64,
    },
    Sleep {
        ms: u64,
    },
    /// A wait on a signal or a promise, and what the partition resolves it with.
    Wait {
        kind: StepKind,
        name: String,
        timeout_ms: Option<u64>,
        resolution: StepOutcome,
    },
}

impl Step {
    fn meta(&self) -> StepMeta {
        match self {
            Self::Run { name, .. } => meta(StepKind::Run, Some(name)),
            Self::Sleep { .. } => meta(StepKind::Sleep, None),
            Self::Wait { kind, name, .. } => meta(*kind, Some(name)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Ending {
    Value,
    Terminal,
    /// The wflow function itself fails after its last step, on its first executions.
    Fails(u32),
}

#[derive(Debug, Clone, PartialEq)]
struct Script {
    steps: Vec<Step>,
    ending: Ending,
}

/// The step the wflow's own ending counts its executions under.
const ENDING: usize = usize::MAX;

fn seen(result: Result<Option<u32>, TerminalError>) -> StepOutcome {
    match result {
        Ok(Some(number)) => value(&number.to_string()),
        Ok(None) => StepOutcome::TimedOut,
        Err(error) => StepOutcome::TerminalErr(error),
    }
}

/// The wflow that does what `script` says, and returns what each step gave it.
async fn scripted(world: Arc<World>, script: Script, mut cx: WflowCtx) -> Result<Json, WflowError> {
    let mut outcomes = vec![];
    for (index, step) in script.steps.iter().enumerate() {
        let outcome = match step {
            Step::Run {
                name,
                fails,
                ends,
                retry,
                takes_ms,
            } => {
                let mut run = Run::named(name.clone());
                if let Some(policy) = retry {
                    run = run.retry(*policy);
                }
                let result = cx
                    .run(run, || async {
                        if fails.on(world.execute(index, *takes_ms)) {
                            return Err(eyre::eyre!("flaky").into());
                        }
                        match ends {
                            RunEnd::Value(number) => Ok(*number),
                            RunEnd::Terminal => Err(WflowError::terminal("refused")),
                        }
                    })
                    .await;
                seen(result.map(Some))
            }
            Step::Sleep { ms } => {
                cx.sleep(Duration::from_millis(*ms)).await;
                value("null")
            }
            Step::Wait {
                kind,
                name,
                timeout_ms,
                ..
            } => {
                let timeout = timeout_ms.map(Duration::from_millis);
                seen(match (kind, timeout) {
                    (StepKind::Signal, None) => cx.recv(name).await.map(Some),
                    (StepKind::Signal, Some(timeout)) => cx.recv_timeout(name, timeout).await,
                    (StepKind::Promise, None) => cx.promise(name).await.map(Some),
                    (StepKind::Promise, Some(timeout)) => cx.promise_timeout(name, timeout).await,
                    (StepKind::Run | StepKind::Sleep, _) => unreachable!("not a wait"),
                })
            }
        };
        outcomes.push(outcome);
    }
    match script.ending {
        Ending::Value => {}
        Ending::Terminal => return Err(WflowError::terminal("ended")),
        Ending::Fails(times) => {
            if world.execute(ENDING, 1) <= times {
                return Err(eyre::eyre!("tripped at the end").into());
            }
        }
    }
    Ok(serde_json::to_string(&outcomes).expect("outcomes are JSON"))
}

#[derive(Debug, PartialEq)]
enum End {
    Finished(Result<Json, TerminalError>),
    Faulted(Fault),
    /// The partition's policy stopped retrying.
    Exhausted,
}

fn start(
    partition: &mut Partition,
    script: &Script,
) -> Session<impl Future<Output = Result<Json, WflowError>> + use<>> {
    let world = Arc::clone(&partition.world);
    let script = script.clone();
    partition
        .start("scripted", "null", |_key, cx, _args| {
            Some(scripted(world, script, cx))
        })
        .expect("the route serves every key")
}

/// Run `script` to its end as a partition would, stopping the node wherever `crashes` says so.
fn drive(partition: &mut Partition, script: &Script, crashes: &mut VecDeque<bool>) -> End {
    let attempts_bound =
        crashes.len() as u32 + (script.steps.len() as u32 + 2) * (PARTITION_MAX_FAILURES + 1);
    let mut crash = || crashes.pop_front().unwrap_or(false);
    loop {
        if partition.failures >= PARTITION_MAX_FAILURES {
            return End::Exhausted;
        }
        assert!(
            partition.attempts <= attempts_bound,
            "{} attempts and no end",
            partition.attempts
        );
        let mut session = start(partition, script);
        loop {
            let recorded = partition.journal.len();
            match next(&mut session) {
                Yield::Completed {
                    step,
                    meta,
                    outcome,
                } => {
                    assert_eq!(step as usize, recorded, "a completion is the next entry");
                    let Step::Run { ends, retry, .. } = &script.steps[recorded] else {
                        panic!("step {recorded} is not a run, and completed as {meta:?}");
                    };
                    assert_eq!(meta, script.steps[recorded].meta());
                    match (&outcome, ends) {
                        (StepOutcome::Value(json), RunEnd::Value(number)) => {
                            assert_eq!(json, &number.to_string());
                        }
                        (StepOutcome::TerminalErr(error), RunEnd::Terminal)
                            if error.message == "refused" => {}
                        (StepOutcome::TerminalErr(error), _) => {
                            assert_eq!(error.message, "flaky", "a transient failure, given up on");
                            let policy = retry.expect("only a policy gives up");
                            assert_eq!(
                                partition.failing().next_retry(&policy),
                                NextRetry::GiveUp,
                                "gave up at {:?}",
                                partition.failing()
                            );
                        }
                        other => panic!("step {recorded} completed as {other:?}"),
                    }
                    if crash() {
                        // The node stopped before recording: the outcome is lost.
                        break;
                    }
                    partition.record(JournalEntry { meta, outcome });
                    if crash() {
                        // And here after recording: the session never hears of it.
                        break;
                    }
                    session.resume(Resume::Committed { step });
                }
                Yield::Wait { step, meta, wait } => {
                    assert_eq!(step as usize, recorded, "a wait is the next entry");
                    assert_eq!(meta, script.steps[recorded].meta());
                    let (expected, resolution, takes_ms) = match &script.steps[recorded] {
                        Step::Sleep { ms } => {
                            (Wait::Timer { duration_ms: *ms }, value("null"), *ms)
                        }
                        Step::Wait {
                            kind,
                            timeout_ms,
                            resolution,
                            ..
                        } => {
                            let timeout_ms = *timeout_ms;
                            let wait = match kind {
                                StepKind::Signal => Wait::Signal { timeout_ms },
                                _ => Wait::Promise { timeout_ms },
                            };
                            (wait, resolution.clone(), timeout_ms.unwrap_or(40))
                        }
                        Step::Run { .. } => panic!("step {recorded} is a run, and waits"),
                    };
                    assert_eq!(wait, expected);
                    if crash() {
                        // The wait is not resolved yet: the next attempt asks for it again.
                        break;
                    }
                    partition.world.advance(takes_ms);
                    partition.record(JournalEntry {
                        meta,
                        outcome: resolution.clone(),
                    });
                    if crash() {
                        break;
                    }
                    session.resume(Resume::Resolved {
                        step,
                        outcome: resolution,
                    });
                }
                Yield::Failed {
                    at,
                    error,
                    retry_after_ms,
                } => {
                    assert_eq!(at as usize, recorded, "a failure is at the next entry");
                    let policy = match script.steps.get(recorded) {
                        Some(Step::Run { retry, .. }) => {
                            assert_eq!(error, "flaky");
                            *retry
                        }
                        Some(other) => panic!("{other:?} failed"),
                        None => {
                            assert_eq!(error, "tripped at the end");
                            None
                        }
                    };
                    let expected =
                        policy.map(|policy| match partition.failing().next_retry(&policy) {
                            NextRetry::After(delay) => delay.as_millis() as u64,
                            NextRetry::GiveUp => {
                                panic!(
                                    "retried where its policy gives up: {:?}",
                                    partition.failing()
                                )
                            }
                        });
                    assert_eq!(retry_after_ms, expected, "at {:?}", partition.failing());
                    partition.fail(retry_after_ms.unwrap_or(PARTITION_BACKOFF_MS));
                    break;
                }
                Yield::Finished { steps, result } => {
                    assert_eq!(steps as usize, recorded);
                    return End::Finished(result);
                }
                Yield::Faulted(fault) => return End::Faulted(fault),
            }
        }
    }
}

fn any_retry() -> impl Strategy<Value = Option<RunRetryPolicy>> {
    let policy = |max_attempts, max_duration_ms: Option<u64>| RunRetryPolicy {
        initial_delay: Duration::from_millis(10),
        factor: 2.0,
        max_delay: Duration::from_millis(80),
        max_attempts,
        max_duration: max_duration_ms.map(Duration::from_millis),
    };
    prop_oneof![
        3 => Just(None),
        3 => (1u32..5).prop_map(move |attempts| Some(policy(Some(attempts), None))),
        2 => (0u64..200).prop_map(move |loop_ms| Some(policy(None, Some(loop_ms)))),
        1 => Just(Some(policy(None, None))),
    ]
}

fn any_step() -> impl Strategy<Value = Step> {
    let name = || prop_oneof![Just("a"), Just("b"), Just("c")].prop_map(str::to_owned);
    let fails = prop_oneof![
        4 => Just(Fails::Never),
        3 => (1u32..4).prop_map(Fails::Times),
        1 => Just(Fails::Always),
    ];
    let ends = prop_oneof![
        4 => (0u32..100).prop_map(RunEnd::Value),
        1 => Just(RunEnd::Terminal),
    ];
    let wait = (
        prop_oneof![Just(StepKind::Signal), Just(StepKind::Promise)],
        name(),
        prop::option::of(1u64..60),
        0u8..4,
    )
        .prop_map(|(kind, name, timeout_ms, how)| {
            let resolution = match (how, kind, timeout_ms) {
                (0, _, Some(_)) => StepOutcome::TimedOut,
                (1, StepKind::Promise, _) => {
                    StepOutcome::TerminalErr(TerminalError::new("rejected"))
                }
                _ => value("7"),
            };
            Step::Wait {
                kind,
                name,
                timeout_ms,
                resolution,
            }
        });
    prop_oneof![
        5 => (name(), fails, ends, any_retry(), 0u64..40).prop_map(
            |(name, fails, ends, retry, takes_ms)| Step::Run { name, fails, ends, retry, takes_ms }
        ),
        1 => (0u64..500).prop_map(|ms| Step::Sleep { ms }),
        2 => wait,
    ]
}

fn any_script() -> impl Strategy<Value = Script> {
    let ending = prop_oneof![
        6 => Just(Ending::Value),
        1 => Just(Ending::Terminal),
        1 => (1u32..3).prop_map(Ending::Fails),
    ];
    (prop::collection::vec(any_step(), 0..7), ending)
        .prop_map(|(steps, ending)| Script { steps, ending })
}

fn any_crashes() -> impl Strategy<Value = VecDeque<bool>> {
    prop::collection::vec(prop::bool::weighted(0.25), 0..40).prop_map(VecDeque::from)
}

/// A script whose every run and whose ending succeed first time: it finishes in one attempt.
fn calm(mut script: Script) -> Script {
    for step in &mut script.steps {
        if let Step::Run { fails, .. } = step {
            *fails = Fails::Never;
        }
    }
    script.ending = Ending::Value;
    script
}

/// Whether the run at `step` can fail more often than the partition bears.
fn fails_past_the_partition(script: &Script, step: usize) -> bool {
    match script.steps.get(step) {
        Some(Step::Run { fails, .. }) => match fails {
            Fails::Always => true,
            Fails::Times(times) => *times >= PARTITION_MAX_FAILURES,
            Fails::Never => false,
        },
        Some(_) => false,
        None => matches!(script.ending, Ending::Fails(times) if times >= PARTITION_MAX_FAILURES),
    }
}

proptest! {
    /// Whatever the wflow does and wherever the node stops, the job ends, and it ends with the
    /// wflow having seen exactly what the journal records.
    #[test]
    fn a_job_survives_crashes_and_retries(
        script in any_script(),
        mut crashes in any_crashes(),
    ) {
        let mut partition = Partition::new();
        match drive(&mut partition, &script, &mut crashes) {
            End::Finished(result) => {
                let metas = partition.journal.iter().map(|entry| entry.meta.clone());
                prop_assert!(metas.eq(script.steps.iter().map(Step::meta)));
                let recorded = partition
                    .journal
                    .iter()
                    .map(|entry| entry.outcome.clone())
                    .collect::<Vec<_>>();
                match result {
                    Ok(result_json) => {
                        let saw: Vec<StepOutcome> = serde_json::from_str(&result_json).unwrap();
                        prop_assert_eq!(saw, recorded);
                        prop_assert_ne!(script.ending, Ending::Terminal);
                    }
                    Err(error) => {
                        prop_assert_eq!(error.message, "ended");
                        prop_assert_eq!(script.ending, Ending::Terminal);
                    }
                }
            }
            End::Exhausted => {
                prop_assert!(
                    fails_past_the_partition(&script, partition.journal.len()),
                    "exhausted at step {} of {script:?}",
                    partition.journal.len()
                );
            }
            End::Faulted(fault) => prop_assert!(false, "an honest wflow faulted: {fault:?}"),
        }
    }

    /// A finished job's journal replays to the same result without a single message to the
    /// partition or a single closure run.
    #[test]
    fn replay_is_silent_and_runs_nothing(script in any_script().prop_map(calm)) {
        let mut partition = Partition::new();
        let first = drive(&mut partition, &script, &mut VecDeque::new());
        let executions = partition.world.total_executions();
        let mut session = start(&mut partition, &script);
        let steps = script.steps.len() as u64;
        match next(&mut session) {
            Yield::Finished { steps: replayed, result } => {
                prop_assert_eq!(replayed, steps);
                prop_assert_eq!(End::Finished(result), first);
            }
            other => prop_assert!(false, "the replay yielded {other:?}"),
        }
        prop_assert_eq!(partition.world.total_executions(), executions);
    }

    /// Code that takes another step than the one recorded is stopped at that step, having run
    /// nothing; code that returns before the journal's end is stopped at its return.
    #[test]
    fn a_fork_is_caught_where_it_happens(
        script in any_script().prop_map(calm).prop_filter("has steps", |s| !s.steps.is_empty()),
        at in any::<prop::sample::Index>(),
    ) {
        let mut partition = Partition::new();
        drive(&mut partition, &script, &mut VecDeque::new());
        let executions = partition.world.total_executions();
        let recorded = script.steps.len();
        let at = at.index(recorded);

        let mut renamed = script.clone();
        renamed.steps[at] = Step::Run {
            name: "forked".into(),
            fails: Fails::Never,
            ends: RunEnd::Value(1),
            retry: None,
            takes_ms: 0,
        };
        let mut session = start(&mut partition, &renamed);
        prop_assert_eq!(
            next(&mut session),
            Yield::Faulted(Fault::Diverged {
                step: at as u64,
                expected: script.steps[at].meta(),
                found: meta(StepKind::Run, Some("forked")),
            })
        );

        let mut shortened = script.clone();
        shortened.steps.truncate(at);
        let mut session = start(&mut partition, &shortened);
        prop_assert_eq!(
            next(&mut session),
            Yield::Faulted(Fault::Truncated {
                steps: at as u64,
                recorded: recorded as u64,
            })
        );
        prop_assert_eq!(partition.world.total_executions(), executions);
    }
}

/// The generator's reach, measured: the property above says little if the generated jobs
/// never crash, never give up or never wear the partition out. Fixed seeds, so the numbers do
/// not move.
#[test]
fn the_generated_jobs_reach_every_end() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::Config;
    use proptest::test_runner::RngAlgorithm;
    use proptest::test_runner::TestRng;
    use proptest::test_runner::TestRunner;

    let case = (any_script(), any_crashes());
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::deterministic_rng(RngAlgorithm::ChaCha),
    );
    let (mut finished, mut exhausted, mut gave_up, mut crashed, mut retried) = (0, 0, 0, 0, 0);
    let cases = 400;
    for _ in 0..cases {
        let (script, mut crashes) = case
            .new_tree(&mut runner)
            .expect("the strategy rejects nothing")
            .current();
        let planned = crashes.iter().filter(|crash| **crash).count();
        let mut partition = Partition::new();
        match drive(&mut partition, &script, &mut crashes) {
            End::Finished(_) => finished += 1,
            End::Exhausted => exhausted += 1,
            End::Faulted(fault) => panic!("an honest wflow faulted: {fault:?}"),
        }
        let given_up_on = |entry: &JournalEntry| matches!(&entry.outcome, StepOutcome::TerminalErr(error) if error.message == "flaky");
        gave_up += usize::from(partition.journal.iter().any(given_up_on));
        crashed += usize::from(crashes.iter().filter(|crash| **crash).count() < planned);
        retried += usize::from(partition.failures > 0 || partition.attempts > 1);
    }
    assert!(finished * 2 > cases, "{finished} of {cases} finished");
    assert!(
        exhausted * 20 > cases,
        "{exhausted} of {cases} wore the partition out"
    );
    assert!(
        gave_up * 10 > cases,
        "{gave_up} of {cases} had a run given up on"
    );
    assert!(
        crashed * 3 > cases,
        "{crashed} of {cases} lost a session to a crash"
    );
    assert!(
        retried * 2 > cases,
        "{retried} of {cases} took more than one attempt"
    );
}
