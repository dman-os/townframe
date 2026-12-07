//! The behaviours a wflow author relies on, one test each.

use std::rc::Rc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use color_eyre::eyre;
use color_eyre::eyre::WrapErr;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use serde::Deserialize;
use serde::Serialize;

use super::*;
use crate::protocol::Fault;
use wflow_wdk::Bundle;
use wflow_wdk::Run;
use wflow_wdk::RunRetryPolicy;
use wflow_wdk::TerminalError;
use wflow_wdk::port::Wait;

/// The wflow of the crate's docs: charge, wait for approval, refund if declined.
async fn order(world: Arc<World>, mut cx: WflowCtx, item: String) -> Result<String, WflowError> {
    let receipt: String = cx
        .run("charge", || async {
            world.execute(0, 5);
            Ok(format!("receipt for {item}"))
        })
        .await?;
    let approved: bool = cx.promise("approval").await?;
    if !approved {
        cx.run("refund", || async {
            world.execute(2, 5);
            Ok(())
        })
        .await?;
        return Err(WflowError::terminal("the order was declined"));
    }
    Ok(receipt)
}

fn start_order(
    partition: &mut Partition,
) -> Session<impl Future<Output = Result<Json, WflowError>> + use<>> {
    let world = Arc::clone(&partition.world);
    partition
        .start("order", "\"tea\"", |_key, cx, args_json| {
            Some(wflow_wdk::invoke(cx, args_json, |cx, item| {
                order(world, cx, item)
            }))
        })
        .unwrap()
}

#[test]
fn a_job_parks_and_a_later_attempt_finishes_it() {
    let mut partition = Partition::new();
    let mut session = start_order(&mut partition);
    let charged = next(&mut session);
    assert_eq!(
        charged,
        Yield::Completed {
            step: 0,
            meta: meta(StepKind::Run, Some("charge")),
            outcome: value("\"receipt for tea\""),
        }
    );
    partition.answer(&mut session, charged, value("null"));
    assert_eq!(
        next(&mut session),
        Yield::Wait {
            step: 1,
            meta: meta(StepKind::Promise, Some("approval")),
            wait: Wait::Promise { timeout_ms: None },
        }
    );
    // The partition lets the session go while the job waits, and records the promise's
    // resolution when it comes. The attempt that follows replays both steps.
    drop(session);
    partition.record(JournalEntry {
        meta: meta(StepKind::Promise, Some("approval")),
        outcome: value("true"),
    });
    let mut session = start_order(&mut partition);
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 2,
            result: Ok("\"receipt for tea\"".into()),
        }
    );
    assert_eq!(partition.world.executions(0), 1, "charged once");
}

#[test]
fn a_terminal_error_is_the_jobs_result() {
    let mut partition = Partition::new();
    let mut session = start_order(&mut partition);
    let charged = next(&mut session);
    partition.answer(&mut session, charged, value("null"));
    let waiting = next(&mut session);
    partition.answer(&mut session, waiting, value("false"));
    let refunded = next(&mut session);
    assert!(matches!(refunded, Yield::Completed { step: 2, .. }));
    partition.answer(&mut session, refunded, value("null"));
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 3,
            result: Err(TerminalError::new("the order was declined")),
        }
    );
}

#[test]
#[should_panic(expected = "a session yields nothing past its end")]
fn a_session_yields_nothing_past_its_end() {
    let mut partition = Partition::new();
    let mut session = partition
        .start("noop", "null", |_key, _cx, _args| {
            Some(async { Ok("null".to_owned()) })
        })
        .unwrap();
    assert!(next(&mut session).ends_session());
    next(&mut session);
}

/// The code after a step that ended the attempt does not run, so a wflow cannot turn a
/// failure that is to be retried into a result by ignoring it.
#[test]
fn a_failed_run_cannot_be_swallowed() {
    let went_on = Arc::new(AtomicBool::new(false));
    let mut partition = Partition::new();
    let flag = Arc::clone(&went_on);
    let mut session = partition
        .start("swallow", "null", |_key, mut cx, _args| {
            Some(async move {
                let result: Result<u32, _> = cx
                    .run("flaky", || async {
                        Err(eyre::eyre!("the network is down").into())
                    })
                    .await;
                flag.store(true, Ordering::SeqCst);
                Ok(format!("\"went on with {result:?}\""))
            })
        })
        .unwrap();
    assert_eq!(
        next(&mut session),
        Yield::Failed {
            at: 0,
            error: "the network is down".into(),
            retry_after_ms: None,
        }
    );
    assert!(!went_on.load(Ordering::SeqCst));
}

/// A run with a policy hands the wflow its failure once the policy gives up, recorded, so the
/// wflow compensates the same way on every attempt.
#[test]
fn a_policy_that_gives_up_hands_the_wflow_a_recorded_error() {
    let once = RunRetryPolicy {
        initial_delay: Duration::from_millis(10),
        factor: 1.0,
        max_delay: Duration::from_millis(10),
        max_attempts: Some(1),
        max_duration: None,
    };
    let wflow = move |world: Arc<World>, mut cx: WflowCtx| async move {
        let charged: Result<u32, TerminalError> = cx
            .run(Run::named("charge").retry(once), || async {
                world.execute(0, 1);
                Err(eyre::eyre!("card declined").wrap_err("charging").into())
            })
            .await;
        Ok(format!("\"compensated for: {}\"", charged.unwrap_err()))
    };
    let mut partition = Partition::new();
    let world = Arc::clone(&partition.world);
    let mut session = partition
        .start("pay", "null", |_key, cx, _args| Some(wflow(world, cx)))
        .unwrap();
    let gave_up = next(&mut session);
    assert_eq!(
        gave_up,
        Yield::Completed {
            step: 0,
            meta: meta(StepKind::Run, Some("charge")),
            outcome: StepOutcome::TerminalErr(TerminalError::new("charging: card declined")),
        }
    );
    partition.answer(&mut session, gave_up, value("null"));
    let finished = next(&mut session);
    let expected = Yield::Finished {
        steps: 1,
        result: Ok("\"compensated for: charging: card declined\"".into()),
    };
    assert_eq!(finished, expected);

    // The replay answers the same without running the closure.
    let world = Arc::clone(&partition.world);
    let mut session = partition
        .start("pay", "null", |_key, cx, _args| Some(wflow(world, cx)))
        .unwrap();
    assert_eq!(next(&mut session), expected);
    assert_eq!(partition.world.executions(0), 1);
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Receipt {
    id: u32,
    /// Not part of the JSON: lost on the way to the journal.
    #[serde(skip)]
    warm: bool,
}

/// What a run returns on the attempt that ran it is what a replay of it returns: the value as
/// read back from its JSON, not the one the closure made.
#[test]
fn a_run_returns_the_recorded_value_on_the_first_attempt_too() {
    let wflow = |mut cx: WflowCtx| async move {
        let receipt: Receipt = cx
            .run("charge", || async { Ok(Receipt { id: 7, warm: true }) })
            .await?;
        Ok(format!("{}", receipt.warm))
    };
    let mut partition = Partition::new();
    let mut session = partition
        .start("pay", "null", |_key, cx, _args| Some(wflow(cx)))
        .unwrap();
    let charged = next(&mut session);
    partition.answer(&mut session, charged, value("null"));
    let first = next(&mut session);
    let mut session = partition
        .start("pay", "null", |_key, cx, _args| Some(wflow(cx)))
        .unwrap();
    let replayed = next(&mut session);
    assert_eq!(first, replayed);
    assert_eq!(
        first,
        Yield::Finished {
            steps: 1,
            result: Ok("false".into()),
        }
    );
}

/// A step's terminal error stays terminal through a helper that returns `eyre::Result`, context
/// and all. As a plain report it would be retried forever.
#[test]
fn a_terminal_error_stays_terminal_through_a_report() {
    async fn charge(cx: &mut WflowCtx) -> eyre::Result<u32> {
        let charged = cx
            .run("charge", || async {
                Err(WflowError::terminal("card declined"))
            })
            .await
            .wrap_err("charging")?;
        Ok(charged)
    }
    let mut partition = Partition::new();
    let mut session = partition
        .start("pay", "null", |_key, mut cx, _args| {
            Some(async move {
                let charged = charge(&mut cx).await?;
                Ok(charged.to_string())
            })
        })
        .unwrap();
    let declined = next(&mut session);
    partition.answer(&mut session, declined, value("null"));
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 1,
            result: Err(TerminalError::new("charging: card declined")),
        }
    );

    // A report with no terminal error in it is transient.
    let transient = WflowError::from(eyre::eyre!("the network is down"));
    assert!(matches!(transient, WflowError::Transient(_)));
}

/// A recorded value the code cannot read is a terminal error, the same one on every attempt:
/// the kit cannot see that the code changed, only that the value does not fit.
#[test]
fn a_recorded_value_of_another_type_is_a_terminal_error() {
    let journal = vec![
        JournalEntry {
            meta: meta(StepKind::Run, Some("count")),
            outcome: value("\"many\""),
        },
        JournalEntry {
            meta: meta(StepKind::Signal, Some("nudge")),
            outcome: StepOutcome::TimedOut,
        },
    ];
    let mut partition = Partition::with_journal(journal);
    let mut session = partition
        .start("count", "null", |_key, mut cx, _args| {
            Some(async move {
                let count = cx.run::<u32, _>("count", || async { Ok(1) }).await;
                // Recorded by code that waited with a timeout; this code waits without one.
                let nudge = cx.recv::<u32>("nudge").await;
                let said = [count.unwrap_err().message, nudge.unwrap_err().message];
                Ok(serde_json::to_string(&said).unwrap())
            })
        })
        .unwrap();
    let Yield::Finished {
        steps: 2,
        result: Ok(said),
    } = next(&mut session)
    else {
        panic!("the wflow did not finish");
    };
    let said: [String; 2] = serde_json::from_str(&said).unwrap();
    assert!(
        said[0].starts_with("the value of run 'count' is not a u32"),
        "{said:?}"
    );
    assert_eq!(said[1], "signal 'nudge' is recorded as timed out");
}

/// Steps are sequential: a step dropped before it settled cannot be followed by another.
#[test]
fn a_dropped_step_faults_the_job() {
    let mut partition = Partition::new();
    let mut session = partition
        .start("race", "null", |_key, mut cx, _args| {
            Some(async move {
                // What a `select!` against a deadline does when the deadline wins.
                let lost = cx.sleep(Duration::from_secs(60)).now_or_never();
                assert!(lost.is_none());
                cx.run("after", || async { Ok(1u32) }).await?;
                Ok("null".to_owned())
            })
        })
        .unwrap();
    assert_eq!(
        next(&mut session),
        Yield::Faulted(Fault::Abandoned { step: 0 })
    );
}

/// A wflow that runs its step inside an executor of its own is woken by the resume: such an
/// executor polls only what was woken.
#[test]
fn a_resume_wakes_a_step_inside_a_nested_executor() {
    let mut partition = Partition::new();
    let mut session = partition
        .start("nested", "null", |_key, mut cx, _args| {
            Some(async move {
                let mut steps = FuturesUnordered::new();
                steps.push(cx.run("inner", || async { Ok(5u32) }));
                let inner = steps.next().await.expect("one step was pushed")?;
                Ok(inner.to_string())
            })
        })
        .unwrap();
    let completed = next(&mut session);
    partition.answer(&mut session, completed, value("null"));
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 1,
            result: Ok("5".into()),
        }
    );
}

/// A run's closure may wait on the world: the session is pending until the world wakes it, and
/// yields then.
#[test]
fn a_session_waits_on_what_a_run_waits_on() {
    let (answer, answered) = futures::channel::oneshot::channel::<u32>();
    let mut partition = Partition::new();
    let mut session = partition
        .start("ask", "null", |_key, mut cx, _args| {
            Some(async move {
                let got = cx
                    .run("ask", || async {
                        answered
                            .await
                            .wrap_err("nobody answered")
                            .map_err(Into::into)
                    })
                    .await?;
                Ok::<_, WflowError>(u32::to_string(&got))
            })
        })
        .unwrap();
    assert!(session.next_yield().now_or_never().is_none());
    answer.send(42).unwrap();
    assert_eq!(
        next(&mut session),
        Yield::Completed {
            step: 0,
            meta: meta(StepKind::Run, Some("ask")),
            outcome: value("42"),
        }
    );
}

async fn greet(_cx: WflowCtx, name: String) -> Result<String, WflowError> {
    Ok(format!("hello {name}"))
}

async fn nap(mut cx: WflowCtx, ms: u64) -> Result<(), WflowError> {
    cx.sleep(Duration::from_millis(ms)).await;
    Ok(())
}

/// A wflow that is not `Send`: it holds an `Rc` across a step.
async fn local(mut cx: WflowCtx, _args: ()) -> Result<u32, WflowError> {
    let held = Rc::new(3u32);
    cx.sleep(Duration::from_millis(1)).await;
    Ok(*held)
}

struct Demo;
wflow_wdk::bundle!(Demo => { "greet" => greet, "nap" => nap });

struct Local;
wflow_wdk::bundle!(Local => { "local" => local });

#[test]
fn a_bundle_routes_by_key() {
    assert_eq!(Demo.keys(), ["greet", "nap"]);
    let mut partition = Partition::new();
    assert!(
        partition
            .start("missing", "null", |key, cx, args| Demo.run(key, cx, args))
            .is_none()
    );

    let mut session = partition
        .start("greet", "\"ada\"", |key, cx, args| Demo.run(key, cx, args))
        .unwrap();
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 0,
            result: Ok("\"hello ada\"".into()),
        }
    );

    let mut session = partition
        .start("nap", "30", |key, cx, args| Demo.run(key, cx, args))
        .unwrap();
    assert_eq!(
        next(&mut session),
        Yield::Wait {
            step: 0,
            meta: meta(StepKind::Sleep, None),
            wait: Wait::Timer { duration_ms: 30 },
        }
    );

    // Arguments of another shape end the job: no retry reads them differently.
    let mut session = partition
        .start("nap", "\"soon\"", |key, cx, args| Demo.run(key, cx, args))
        .unwrap();
    let Yield::Finished {
        steps: 0,
        result: Err(error),
    } = next(&mut session)
    else {
        panic!("the wflow did not end on its arguments");
    };
    assert!(
        error.message.starts_with("the arguments are not a u64"),
        "{error}"
    );
}

/// A session is `Send` exactly when its wflow is: the kit adds no bound and takes none away.
#[test]
fn a_session_is_as_send_as_its_wflow() {
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let mut partition = Partition::new();
    let session = partition
        .start("nap", "1", |key, cx, args| Demo.run(key, cx, args))
        .unwrap();
    let mut session = assert_send(session);
    assert!(matches!(next(&mut session), Yield::Wait { .. }));

    let mut session = partition
        .start("local", "null", |key, cx, args| Local.run(key, cx, args))
        .unwrap();
    let parked = next(&mut session);
    partition.answer(&mut session, parked, value("null"));
    assert_eq!(
        next(&mut session),
        Yield::Finished {
            steps: 1,
            result: Ok("3".into()),
        }
    );
}
