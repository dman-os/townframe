//! Conversions between `wflow_wdk` / `wflow_core` vocabulary types and the generated
//! `townframe:wflow` WIT bindgen types.

use std::time::Duration;

use wflow_wdk::RunRetryPolicy;
use wflow_wdk::TerminalError;
use wflow_wdk::port::Entered;
use wflow_wdk::port::Settled;
use wflow_wdk::port::StepKind;
use wflow_wdk::port::StepMeta;
use wflow_wdk::port::StepOutcome;
use wflow_wdk::port::Wait;

use crate::binds_service::townframe::wflow::types;

pub fn meta_from_wit(meta: types::StepMeta) -> StepMeta {
    StepMeta {
        kind: match meta.kind {
            types::StepKind::Run => StepKind::Run,
            types::StepKind::Sleep => StepKind::Sleep,
            types::StepKind::Signal => StepKind::Signal,
            types::StepKind::Promise => StepKind::Promise,
        },
        name: meta.name,
    }
}

pub fn outcome_from_wit(outcome: types::StepOutcome) -> StepOutcome {
    match outcome {
        types::StepOutcome::Value(json) => StepOutcome::Value(json),
        types::StepOutcome::TerminalErr(err) => {
            StepOutcome::TerminalErr(TerminalError::new(err.message))
        }
        types::StepOutcome::TimedOut => StepOutcome::TimedOut,
    }
}

pub fn outcome_to_wit(outcome: StepOutcome) -> types::StepOutcome {
    match outcome {
        StepOutcome::Value(json) => types::StepOutcome::Value(json),
        StepOutcome::TerminalErr(err) => types::StepOutcome::TerminalErr(types::TerminalError {
            message: err.message,
        }),
        StepOutcome::TimedOut => types::StepOutcome::TimedOut,
    }
}

pub fn entered_to_wit(entered: Entered) -> types::Entered {
    match entered {
        Entered::Fresh => types::Entered::Fresh,
        Entered::Replayed(outcome) => types::Entered::Replayed(outcome_to_wit(outcome)),
        Entered::Ended => types::Entered::Ended,
    }
}

pub fn settled_to_wit(settled: Settled) -> types::Settled {
    match settled {
        Settled::Committed => types::Settled::Committed,
        Settled::Resolved(outcome) => types::Settled::Resolved(outcome_to_wit(outcome)),
    }
}

pub fn retry_policy_from_wit(policy: types::RunRetryPolicy) -> RunRetryPolicy {
    RunRetryPolicy {
        initial_delay: Duration::from_millis(policy.initial_delay_ms),
        factor: policy.factor,
        max_delay: Duration::from_millis(policy.max_delay_ms),
        max_attempts: policy.max_attempts,
        max_duration: policy.max_duration_ms.map(Duration::from_millis),
    }
}

pub fn wait_from_wit(spec: types::WaitSpec) -> Wait {
    match spec {
        types::WaitSpec::Timer(duration_ms) => Wait::Timer { duration_ms },
        types::WaitSpec::Signal(timeout_ms) => Wait::Signal { timeout_ms },
        types::WaitSpec::Promise(timeout_ms) => Wait::Promise { timeout_ms },
    }
}
