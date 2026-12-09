//! WIT guest adapter for [`wflow_wdk`]: implements [`StepPort`](crate::port::StepPort) over
//! the `townframe:wflow/host` imports and runs a [`Bundle`](crate::Bundle) from `bundle::run`.
//!
//! Only individual steps cross the guest boundary; the host owns the journal and
//! `ReplayMachine`.

use std::sync::Arc;
use std::sync::Mutex;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use crate::Bundle;
use crate::RunRetryPolicy;
use crate::TerminalError;
use crate::WflowCtx;
use crate::WflowError;
use crate::port::Entered;
use crate::port::Settled;
use crate::port::StepHandle;
use crate::port::StepKind;
use crate::port::StepMeta;
use crate::port::StepOutcome;
use crate::port::StepPort;
use crate::port::Wait;

wit_bindgen::generate!({
    world: "sdk",
    path: "../wash_plugin_wflow/wit",
});

pub use townframe::wflow::host;
pub use townframe::wflow::types;

/// Guest-side [`StepPort`] backed by `townframe:wflow/host` WIT imports.
///
/// The host runs `ran`, `run_failed`, and `wait` on an async Wasmtime fiber and only returns once
/// the partition settles the step (or never returns if the attempt ended), so the settled outcome
/// is buffered locally and handed to [`WflowCtx`] on the immediately following `poll_settled`.
#[derive(Debug)]
pub struct WitStepPort {
    job_id: String,
    settled: Mutex<Option<Settled>>,
}

impl WitStepPort {
    pub fn new(job_id: String) -> Self {
        Self {
            job_id,
            settled: Mutex::new(None),
        }
    }

    fn record_settled(&self, settled: types::Settled) {
        let converted = match settled {
            types::Settled::Committed => Some(Settled::Committed),
            types::Settled::Resolved(outcome) => Some(Settled::Resolved(outcome_from_wit(outcome))),
            // Attempt ended (retry / fault): leave pending forever so nothing after the step runs.
            types::Settled::Ended => None,
        };
        *self.settled.lock().expect("wit step port mutex") = converted;
    }
}

impl StepPort for WitStepPort {
    fn enter(&self, meta: StepMeta) -> Entered {
        let wit_meta = types::StepMeta {
            kind: match meta.kind {
                StepKind::Run => types::StepKind::Run,
                StepKind::Sleep => types::StepKind::Sleep,
                StepKind::Signal => types::StepKind::Signal,
                StepKind::Promise => types::StepKind::Promise,
            },
            name: meta.name,
        };
        match host::enter(&self.job_id, &wit_meta) {
            types::Entered::Fresh => Entered::Fresh,
            types::Entered::Replayed(outcome) => Entered::Replayed(outcome_from_wit(outcome)),
            types::Entered::Ended => Entered::Ended,
        }
    }

    fn ran(&self, outcome: StepOutcome) {
        let settled = host::ran(&self.job_id, &outcome_to_wit(&outcome));
        self.record_settled(settled);
    }

    fn run_failed(&self, error: String, policy: Option<RunRetryPolicy>) {
        let wit_policy = policy.map(|p| types::RunRetryPolicy {
            initial_delay_ms: millis_u64(p.initial_delay),
            factor: p.factor,
            max_delay_ms: millis_u64(p.max_delay),
            max_attempts: p.max_attempts,
            max_duration_ms: p.max_duration.map(millis_u64),
        });
        let settled = host::run_failed(&self.job_id, &error, wit_policy);
        self.record_settled(settled);
    }

    fn wait(&self, wait: Wait) {
        let spec = match wait {
            Wait::Timer { duration_ms } => types::WaitSpec::Timer(duration_ms),
            Wait::Signal { timeout_ms } => types::WaitSpec::Signal(timeout_ms),
            Wait::Promise { timeout_ms } => types::WaitSpec::Promise(timeout_ms),
        };
        let settled = host::wait(&self.job_id, spec);
        self.record_settled(settled);
    }

    fn poll_settled(&self, _task: &mut Context<'_>) -> Poll<Settled> {
        match self.settled.lock().expect("wit step port mutex").take() {
            Some(settled) => Poll::Ready(settled),
            None => Poll::Pending,
        }
    }
}

fn outcome_to_wit(outcome: &StepOutcome) -> types::StepOutcome {
    match outcome {
        StepOutcome::Value(json) => types::StepOutcome::Value(json.clone()),
        StepOutcome::TerminalErr(err) => types::StepOutcome::TerminalErr(types::TerminalError {
            message: err.message.clone(),
        }),
        StepOutcome::TimedOut => types::StepOutcome::TimedOut,
    }
}

fn outcome_from_wit(outcome: types::StepOutcome) -> StepOutcome {
    match outcome {
        types::StepOutcome::Value(json) => StepOutcome::Value(json),
        types::StepOutcome::TerminalErr(err) => {
            StepOutcome::TerminalErr(TerminalError::new(err.message))
        }
        types::StepOutcome::TimedOut => StepOutcome::TimedOut,
    }
}

fn millis_u64(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// Dispatch `args` to a [`Bundle`] over the WIT step port and convert the result for
/// `townframe:wflow/bundle::run`.
pub async fn run_bundle<B: Bundle>(bundle: &B, args: types::RunArgs) -> types::WflowResult {
    let port: Arc<StepHandle> = Arc::new(WitStepPort::new(args.job_id.clone()));
    let cx = WflowCtx::new(args.job_id, port);
    let Some(future) = bundle.run(&args.wflow_key, cx, args.args_json) else {
        return Err(types::WflowError::Terminal(types::TerminalError {
            message: format!("unrecognized wflow key: {}", args.wflow_key),
        }));
    };
    match future.await {
        Ok(value_json) => Ok(value_json),
        Err(WflowError::Terminal(err)) => Err(types::WflowError::Terminal(types::TerminalError {
            message: err.message,
        })),
        Err(WflowError::Transient(err)) => Err(types::WflowError::Transient(format!("{err:#}"))),
    }
}
