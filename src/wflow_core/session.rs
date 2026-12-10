//! One attempt at a job, as a value the partition's driver holds: the wflow's future and the
//! [`ReplayMachine`] it runs against.
//!
//! A session spawns nothing and owns no channel. [`Session::next_yield`] polls the wflow until
//! the machine has something to say, and [`Session::resume`] feeds the partition's answer back,
//! so the driver runs a session like any other call of its pool and cancels it by dropping it.
//! Whether a session is `Send` is its wflow's future's to say: nothing here asks for it.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use crate::protocol::Resume;
use crate::protocol::Start;
use crate::protocol::Yield;
use crate::replay::ReplayMachine;
use big_automata::kit::Clock;
use big_automata::kit::Instant;
use wflow_wdk::Json;
use wflow_wdk::RunRetryPolicy;
use wflow_wdk::WflowCtx;
use wflow_wdk::WflowError;
use wflow_wdk::port::Entered;
use wflow_wdk::port::Settled;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::StepPort;
use wflow_wdk::port::Wait;

#[cfg(test)]
mod tests;

/// The step port and driver share one host-owned machine. Only the port is given to the handler.
struct Shared {
    clock: Clock,
    state: Mutex<State>,
}

struct State {
    machine: ReplayMachine,
    /// The wflow, parked on a step the partition has not answered.
    parked: Option<Waker>,
}

impl Shared {
    fn now(&self) -> Instant {
        (self.clock)()
    }

    /// The lock is never held across an await: every use is one machine call.
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("the session state lock is poisoned")
    }
}

impl StepPort for Shared {
    fn enter(&self, meta: StepMeta) -> Entered {
        self.state().machine.enter(meta)
    }

    fn ran(&self, outcome: StepOutcome) {
        self.state().machine.ran(outcome);
    }

    fn run_failed(&self, error: String, policy: Option<RunRetryPolicy>) {
        let now = self.now();
        self.state().machine.run_failed(now, error, policy.as_ref());
    }

    fn wait(&self, wait: Wait) {
        self.state().machine.wait(wait);
    }

    fn poll_settled(&self, task: &mut Context<'_>) -> Poll<Settled> {
        let mut state = self.state();
        if let Some(settled) = state.machine.take_settled() {
            return Poll::Ready(settled);
        }
        // Register under the same lock as the readiness check so resume cannot miss a wake.
        state.parked = Some(task.waker().clone());
        Poll::Pending
    }
}

/// In-process execution host for one attempt: `F` is the handler's future.
pub struct Session<F> {
    shared: Arc<Shared>,
    /// `None` once the session has ended.
    wflow: Option<Pin<Box<F>>>,
}

impl<F> Session<F>
where
    F: Future<Output = Result<Json, WflowError>>,
{
    /// Begin the attempt `start` describes. `route` starts the wflow `start.wflow_key` names
    /// with its context and arguments ([`Bundle::run`](wflow_wdk::Bundle::run) is one), and its
    /// `None`, for a key it does not serve, is this function's.
    ///
    /// The wflow has not run when this returns: its first poll is the first
    /// [`next_yield`](Self::next_yield).
    pub fn start(
        start: Start,
        clock: Clock,
        route: impl FnOnce(&str, WflowCtx, Json) -> Option<F>,
    ) -> Option<Self> {
        let Start {
            job_id,
            wflow_key,
            args_json,
            journal,
            retry_info,
        } = start;
        let machine = ReplayMachine::new(clock(), journal, retry_info);
        let shared = Arc::new(Shared {
            clock,
            state: Mutex::new(State {
                machine,
                parked: None,
            }),
        });
        let cx = WflowCtx::new(job_id, Arc::<Shared>::clone(&shared));
        let wflow = route(&wflow_key, cx, args_json)?;
        Some(Self {
            shared,
            wflow: Some(Box::pin(wflow)),
        })
    }

    /// Run the wflow until it has something to tell the partition. After a
    /// [`Yield::Completed`] or [`Yield::Wait`] the next call must follow a
    /// [`resume`](Self::resume).
    ///
    /// Cancel-safe. Panics if the session has ended ([`Yield::ends_session`]).
    pub async fn next_yield(&mut self) -> Yield {
        std::future::poll_fn(|task| self.poll_yield(task)).await
    }

    fn poll_yield(&mut self, task: &mut Context<'_>) -> Poll<Yield> {
        let wflow = self
            .wflow
            .as_mut()
            .expect("a session yields nothing past its end");
        let returned = match wflow.as_mut().poll(task) {
            Poll::Ready(result) => Some(result),
            Poll::Pending => None,
        };
        let mut state = self.shared.state();
        let wflow_returned = returned.is_some();
        match returned {
            None => {}
            Some(Ok(result_json)) => state.machine.returned(Ok(result_json)),
            Some(Err(WflowError::Terminal(error))) => state.machine.returned(Err(error)),
            Some(Err(WflowError::Transient(error))) => state.machine.failed(format!("{error:#}")),
        }
        let Some(yielded) = state.machine.take_yield() else {
            assert!(!wflow_returned, "a wflow that returned ends its session");
            return Poll::Pending;
        };
        drop(state);
        if yielded.ends_session() {
            // The wflow is not polled again: dropping it now frees what it holds.
            self.wflow = None;
        }
        Poll::Ready(yielded)
    }

    /// The partition's answer to the last yield.
    ///
    /// Panics if it does not answer that yield (law 4 of [`replay`](crate::replay)).
    pub fn resume(&mut self, resume: Resume) {
        let parked = {
            let mut state = self.shared.state();
            state.machine.resumed(self.shared.now(), resume);
            state.parked.take()
        };
        // The next `next_yield` polls the wflow anyway; the wake is for a wflow that runs its
        // steps inside an executor of its own (a `FuturesUnordered`, say), which polls only what
        // was woken.
        if let Some(parked) = parked {
            parked.wake();
        }
    }
}
