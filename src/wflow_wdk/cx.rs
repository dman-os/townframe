//! What a wflow is written against: its context, and the errors it may return.

use std::future::Future;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use color_eyre::eyre;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::protocol::StepKind;
use crate::protocol::StepMeta;
use crate::protocol::StepOutcome;
use crate::protocol::TerminalError;
use crate::protocol::Wait;
use crate::replay::Entered;
use crate::replay::RunFailed;
use crate::replay::Settled;
use crate::retry::RunRetryPolicy;
use crate::session::Shared;

/// How a wflow, or the closure of one of its runs, fails.
///
/// It is what those functions return, and deliberately not a [`std::error::Error`]: as one it
/// would convert into an [`eyre::Report`] and come back out of the next `?` as `Transient`,
/// whichever it went in as.
#[derive(Debug)]
pub enum WflowError {
    /// For good: retrying will not help. As a run's error it is recorded as the step's outcome;
    /// as the wflow's it is the job's result.
    Terminal(TerminalError),
    /// For now: another attempt may succeed. This is what `?` makes of an [`eyre::Report`].
    Transient(eyre::Report),
}

impl WflowError {
    pub fn terminal(message: impl Into<String>) -> Self {
        Self::Terminal(TerminalError::new(message))
    }
}

impl From<TerminalError> for WflowError {
    fn from(error: TerminalError) -> Self {
        Self::Terminal(error)
    }
}

impl From<eyre::Report> for WflowError {
    /// A report is transient unless it carries a [`TerminalError`]: a step's terminal error
    /// that a helper returning `eyre::Result` passed up with `?` is still terminal here, with
    /// whatever context was wrapped around it on the way in its message.
    fn from(error: eyre::Report) -> Self {
        if error.downcast_ref::<TerminalError>().is_some() {
            return Self::terminal(format!("{error:#}"));
        }
        Self::Transient(error)
    }
}

/// A run step: its name and, optionally, its own retry policy. A `&str` is a run of that name
/// with no policy, retried as the partition retries the job.
#[derive(Debug, Clone, PartialEq)]
pub struct Run {
    name: String,
    retry: Option<RunRetryPolicy>,
}

impl Run {
    pub fn named(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            retry: None,
        }
    }

    /// Retry this run by `policy`. When the policy gives up, the run's error is recorded and
    /// returned to the wflow as a [`TerminalError`] instead of failing the attempt.
    pub fn retry(mut self, policy: RunRetryPolicy) -> Self {
        self.retry = Some(policy);
        self
    }
}

impl From<&str> for Run {
    fn from(name: &str) -> Self {
        Self::named(name)
    }
}

impl From<String> for Run {
    fn from(name: String) -> Self {
        Self::named(name)
    }
}

/// A wflow's handle on its job: the durable steps it takes.
///
/// Every method is one step of the job's journal. A step that the journal already records
/// returns what was recorded, without doing anything; a new one does its work, and returns once
/// the partition has recorded how it ended. So whatever a step returned, it returns again on
/// every later attempt, and code between steps may rely on it.
///
/// The rules that follow from running a wflow again from the top:
///
/// - **Be deterministic between steps.** The same arguments and step outcomes must lead to the
///   same next step. Clocks, randomness and I/O go inside [`run`](Self::run).
/// - **Steps are sequential.** The methods take `&mut self`, and a step's future must be
///   awaited to its end: dropping it midway (racing it against something else) and then taking
///   another step faults the job.
/// - **A method that does not return has ended the attempt.** When a run fails and is to be
///   retried, or the kit finds the wflow has forked from its journal, the step's future never
///   completes and the session drops the wflow. Nothing after it runs, so there is no error to
///   swallow by mistake.
pub struct WflowCtx {
    job_id: String,
    shared: Arc<Shared>,
}

impl WflowCtx {
    pub(crate) fn new(job_id: String, shared: Arc<Shared>) -> Self {
        Self { job_id, shared }
    }

    /// The job this attempt belongs to.
    pub fn job_id(&self) -> &str {
        &self.job_id
    }

    /// Run `work` and record its result: the step for side effects and anything that may not
    /// be the same twice.
    ///
    /// `work` runs at least once, and never again once its result is recorded. It may run more
    /// than once before that (the node can stop between the work and the record), so the work
    /// should be idempotent, keyed by [`job_id`](Self::job_id) and the step's name if need be.
    ///
    /// - `Ok` is recorded and returned. What is returned is the value as read back from its
    ///   JSON, on the first attempt too, so every attempt sees the same value.
    /// - [`WflowError::Terminal`] is recorded and returned as the `Err`.
    /// - [`WflowError::Transient`] ends the attempt, and a later one runs `work` again, unless
    ///   `step` carries a [`RunRetryPolicy`] that gives up: then the error is recorded and
    ///   returned as a [`TerminalError`].
    pub async fn run<T, Fut>(
        &mut self,
        step: impl Into<Run>,
        work: impl FnOnce() -> Fut,
    ) -> Result<T, TerminalError>
    where
        T: Serialize + DeserializeOwned,
        Fut: Future<Output = Result<T, WflowError>>,
    {
        let Run { name, retry } = step.into();
        let what = format!("run '{name}'");
        let meta = StepMeta {
            kind: StepKind::Run,
            name: Some(name),
        };
        let entered = self.shared.state().machine.enter(meta);
        let outcome = match entered {
            Entered::Replayed(outcome) => return read(&what, &outcome).and_then(present(&what)),
            Entered::Ended => return ended().await,
            Entered::Fresh => match work().await {
                Ok(value) => match serde_json::to_string(&value) {
                    Ok(value_json) => StepOutcome::Value(value_json),
                    Err(error) => StepOutcome::TerminalErr(TerminalError::new(format!(
                        "{what} returned a value that does not serialize to JSON: {error}"
                    ))),
                },
                Err(WflowError::Terminal(error)) => StepOutcome::TerminalErr(error),
                Err(WflowError::Transient(error)) => {
                    let message = format!("{error:#}");
                    let now = self.shared.now();
                    let failed = self.shared.state().machine.run_failed(
                        now,
                        message.clone(),
                        retry.as_ref(),
                    );
                    return match failed {
                        RunFailed::Ended => ended().await,
                        RunFailed::GaveUp => {
                            self.settled().await;
                            Err(TerminalError { message })
                        }
                    };
                }
            },
        };
        // Read before the outcome moves into the yield, and returned after the partition has
        // recorded it: the wflow gets what a replay of this step will get.
        let result = read(&what, &outcome).and_then(present(&what));
        self.shared.state().machine.ran(outcome);
        self.settled().await;
        result
    }

    /// Wait for `duration`. The timer is the partition's and survives the node stopping: an
    /// attempt that replays a sleep that has fired does not wait again.
    pub async fn sleep(&mut self, duration: Duration) {
        let meta = StepMeta {
            kind: StepKind::Sleep,
            name: None,
        };
        let wait = Wait::Timer {
            duration_ms: millis(duration),
        };
        // A timer resolves one way, and nothing of how is the wflow's to read.
        let _fired: StepOutcome = self.park(meta, wait).await;
    }

    /// The next value sent to the job's signal `signal`. Values sent to one signal are received
    /// in the order they were sent, one per call, and a value sent before the wflow asks waits
    /// for it.
    ///
    /// The `Err` is a value that does not decode as `T`.
    pub async fn recv<T: DeserializeOwned>(&mut self, signal: &str) -> Result<T, TerminalError> {
        let what = format!("signal '{signal}'");
        let wait = Wait::Signal { timeout_ms: None };
        let outcome = self.park(named(StepKind::Signal, signal), wait).await;
        read(&what, &outcome).and_then(present(&what))
    }

    /// [`recv`](Self::recv), giving up after `timeout`: `None` when no value came in time.
    pub async fn recv_timeout<T: DeserializeOwned>(
        &mut self,
        signal: &str,
        timeout: Duration,
    ) -> Result<Option<T>, TerminalError> {
        let wait = Wait::Signal {
            timeout_ms: Some(millis(timeout)),
        };
        let outcome = self.park(named(StepKind::Signal, signal), wait).await;
        read(&format!("signal '{signal}'"), &outcome)
    }

    /// The value the job's promise `name` is resolved with. A promise is resolved or rejected
    /// once, by anyone holding the job's key, before or after the wflow asks; every read of it
    /// gets the same answer.
    ///
    /// The `Err` is the promise's rejection, or a value that does not decode as `T`.
    pub async fn promise<T: DeserializeOwned>(&mut self, name: &str) -> Result<T, TerminalError> {
        let what = format!("promise '{name}'");
        let wait = Wait::Promise { timeout_ms: None };
        let outcome = self.park(named(StepKind::Promise, name), wait).await;
        read(&what, &outcome).and_then(present(&what))
    }

    /// [`promise`](Self::promise), giving up after `timeout`: `None` when the promise was
    /// neither resolved nor rejected in time.
    pub async fn promise_timeout<T: DeserializeOwned>(
        &mut self,
        name: &str,
        timeout: Duration,
    ) -> Result<Option<T>, TerminalError> {
        let wait = Wait::Promise {
            timeout_ms: Some(millis(timeout)),
        };
        let outcome = self.park(named(StepKind::Promise, name), wait).await;
        read(&format!("promise '{name}'"), &outcome)
    }

    /// One wait step: its recorded outcome, or the one the partition resolves it with.
    async fn park(&mut self, meta: StepMeta, wait: Wait) -> StepOutcome {
        let entered = {
            let mut state = self.shared.state();
            let entered = state.machine.enter(meta);
            if entered == Entered::Fresh {
                state.machine.wait(wait);
            }
            entered
        };
        match entered {
            Entered::Replayed(outcome) => outcome,
            Entered::Ended => ended().await,
            Entered::Fresh => match self.settled().await {
                Settled::Resolved(outcome) => outcome,
                Settled::Committed => unreachable!("a wait is resolved, not committed"),
            },
        }
    }

    /// Wait for the partition's answer to the step in flight.
    async fn settled(&mut self) -> Settled {
        std::future::poll_fn(|task| {
            let mut state = self.shared.state();
            match state.machine.take_settled() {
                Some(settled) => Poll::Ready(settled),
                None => {
                    state.parked = Some(task.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// The attempt is over: its last yield is out, and the session that reads it drops the wflow
/// instead of polling it again. Until then the wflow must not move, whatever it would do with
/// the step's result.
async fn ended<T>() -> T {
    std::future::pending().await
}

fn named(kind: StepKind, name: &str) -> StepMeta {
    StepMeta {
        kind,
        name: Some(name.to_owned()),
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// What a step's outcome is to the wflow: its value, `None` for a wait that timed out, or the
/// terminal error it ended with. A value that does not decode as `T` is a terminal error too:
/// it is recorded, so it decodes the same way on every attempt.
fn read<T: DeserializeOwned>(
    what: &str,
    outcome: &StepOutcome,
) -> Result<Option<T>, TerminalError> {
    match outcome {
        StepOutcome::Value(value_json) => {
            serde_json::from_str(value_json).map(Some).map_err(|error| {
                TerminalError::new(format!(
                    "the value of {what} is not a {}: {error}",
                    std::any::type_name::<T>()
                ))
            })
        }
        StepOutcome::TerminalErr(error) => Err(error.clone()),
        StepOutcome::TimedOut => Ok(None),
    }
}

/// For a step that has no timeout of its own. Its journal can still record one, when the code
/// that recorded it waited with a timeout and this code does not: the kinds and names agree, so
/// it is not a fork the kit can see, and the wflow is told what happened.
fn present<T>(what: &str) -> impl FnOnce(Option<T>) -> Result<T, TerminalError> {
    move |value| value.ok_or_else(|| TerminalError::new(format!("{what} is recorded as timed out")))
}
