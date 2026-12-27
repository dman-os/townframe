use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use serde::Serialize;
use serde_json::json;
use utils_rs::expect_tags::ERROR_JSON;
use utils_rs::prelude::eyre;
use utils_rs::prelude::ferr;

// Re-export the types and bundle interfaces for convenience
// The structure is: wit::<package>::<interface>
pub use crate::wit::townframe::wflow::host;
pub use crate::wit::townframe::wflow::types;

pub mod wit {
    wit_bindgen::generate!({
        world: "sdk",
        additional_derives: [serde::Serialize, serde::Deserialize],
        with: {
            "wasi:keyvalue/store@0.2.0-draft": wasm_utils_rs::wit::wasi::keyvalue::store,
            "wasi:keyvalue/atomics@0.2.0-draft": wasm_utils_rs::wit::wasi::keyvalue::atomics,
            "wasi:logging/logging@0.1.0-draft": wasm_utils_rs::wit::wasi::logging::logging,
            "wasmcloud:postgres/types@0.1.1-draft": wasm_utils_rs::wit::wasmcloud::postgres::types,
            "wasmcloud:postgres/query@0.1.1-draft": wasm_utils_rs::wit::wasmcloud::postgres::query,
            "wasi:io/poll@0.2.6": wasm_utils_rs::wit::wasi::io::poll,
            "wasi:clocks/monotonic-clock@0.2.6": wasm_utils_rs::wit::wasi::clocks::monotonic_clock,
            "wasi:clocks/wall-clock@0.2.6": wasm_utils_rs::wit::wasi::clocks::wall_clock,
            "wasi:config/runtime@0.2.0-draft": wasm_utils_rs::wit::wasi::config::runtime,

            "townframe:api-utils/utils": wasm_utils_rs::wit::utils,

            "townframe:wflow/types": generate,
            "townframe:wflow/host": generate,
        }
    });
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum JobErrorX {
    /// terminal error {0:?}
    Terminal(eyre::Report),
    /// transient error {0:?}
    Transient(#[from] eyre::Report),
}

#[derive(Clone)]
pub struct WflowCtx {
    pub job: types::JobCtx,
    in_step: Rc<Cell<bool>>,
}

struct StepGuard {
    in_step: Rc<Cell<bool>>,
}

impl Drop for StepGuard {
    fn drop(&mut self) {
        self.in_step.set(false);
    }
}

pub struct Json<T>(pub T);

pub trait RecvCodec: Sized {
    fn decode(value_json: &str) -> Result<Self, JobErrorX>;
}

impl<T> RecvCodec for Json<T>
where
    T: serde::de::DeserializeOwned,
{
    fn decode(value_json: &str) -> Result<Self, JobErrorX> {
        let value = serde_json::from_str(value_json).map_err(|err| {
            JobErrorX::Terminal(ferr!(
                "error parsing workflow message json for '{type_name}': {err:?}",
                type_name = std::any::type_name::<T>()
            ))
        })?;
        Ok(Json(value))
    }
}

impl WflowCtx {
    fn enter_step(&self, op: &'static str) -> Result<StepGuard, JobErrorX> {
        if self.in_step.replace(true) {
            return Err(JobErrorX::Terminal(ferr!(
                "nested workflow step entry not allowed while executing '{op}'"
            )));
        }
        Ok(StepGuard {
            in_step: Rc::clone(&self.in_step),
        })
    }

    pub async fn effect<F, O, Fut>(&mut self, func: F) -> Result<O, JobErrorX>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Json<O>, JobErrorX>>,
        O: serde::de::DeserializeOwned + Serialize,
    {
        let _step_guard = self.enter_step("effect")?;
        let state = host::next_step(&self.job.job_id)
            .map_err(|err| ferr!("error getting next op: {err}"))?;
        match state {
            host::StepState::Completed(completed) => {
                let value: O = serde_json::from_str(&completed.value_json).map_err(|err| {
                    ferr!(
                        "error parsing replay step value as json for '{type_name}': {err:?}",
                        type_name = std::any::type_name::<O>()
                    )
                })?;
                Ok(value)
            }
            host::StepState::Active(active_op_state) => {
                let Json(result) = func().await?;
                let json = serde_json::to_string(&result).map_err(|err| {
                    ferr!(
                        "error serializing result as json for '{type_name}': {err:?}",
                        type_name = std::any::type_name::<O>()
                    )
                })?;
                host::persist_step(&self.job.job_id, active_op_state.id, &json)
                    .map_err(|err| ferr!("error persisting step {err:?}"))?;
                Ok(result)
            }
        }
    }

    pub async fn sleep(&mut self, duration: Duration) -> Result<(), JobErrorX> {
        let _step_guard = self.enter_step("sleep")?;
        let state = host::next_step(&self.job.job_id)
            .map_err(|err| JobErrorX::Terminal(ferr!("error getting next op: {err}")))?;
        match state {
            host::StepState::Completed(_completed) => Ok(()),
            host::StepState::Active(active_op_state) => host::sleep(
                &self.job.job_id,
                active_op_state.id,
                duration.as_millis().try_into().map_err(|_| {
                    JobErrorX::Terminal(ferr!("duration too large for host sleep API"))
                })?,
            )
            .map_err(|err| JobErrorX::Terminal(ferr!("error in host sleep call: {err}"))),
        }
    }

    pub async fn recv<O>(&mut self) -> Result<O, JobErrorX>
    where
        O: RecvCodec,
    {
        let _step_guard = self.enter_step("recv")?;
        let state = host::next_step(&self.job.job_id)
            .map_err(|err| JobErrorX::Terminal(ferr!("error getting next op: {err}")))?;
        let value_json = match state {
            host::StepState::Completed(completed) => completed.value_json,
            host::StepState::Active(active_op_state) => {
                host::recv_message(&self.job.job_id, active_op_state.id).map_err(|err| {
                    JobErrorX::Terminal(ferr!("error receiving workflow message: {err}"))
                })?
            }
        };
        O::decode(&value_json)
    }
}

/// Helper function to convert JobErrorX to JobError
pub fn job_error_from_x(err: JobErrorX) -> types::JobError {
    use types::TransientJobError;
    match err {
        JobErrorX::Terminal(err) => types::JobError::Terminal(format!("{err:?}")),
        JobErrorX::Transient(err) => types::JobError::Transient(TransientJobError {
            retry_policy: None,
            error_json: serde_json::to_string(&json!({
                "msg": format!("{err:?}")
            }))
            .expect(ERROR_JSON),
        }),
    }
}

/// Helper function to handle workflow routing with JSON parsing/serialization
///
/// This function takes a `RunArgs` and a handler function that routes `wflow_key` to
/// handler functions. It handles:
/// - JSON parsing of args
/// - JSON serialization of results
/// - Error conversion from `JobErrorX` to `JobError`
///
/// # Example
///
/// ```ignore
/// impl wit::exports::townframe::wflow::bundle::Guest for Component {
///     async fn run(args: wit::exports::townframe::wflow::bundle::RunArgs) -> JobResult {
///         wflow_sdk::run_wflow(args, |cx, key, args_json| {
///             Box::pin(async move {
///             match key {
///                 "my-workflow" => {
///                     let args: MyArgs = serde_json::from_str(args_json)?;
///                     my_handler(cx, args).await
///                 }
///                 _ => Err(JobErrorX::Terminal(ferr!("unknown workflow: {key}")))
///             }
///             })
///         })
///         .await
///     }
/// }
/// ```
pub async fn run_wflow<F, R>(args: types::RunArgs, handler: F) -> types::JobResult
where
    F: for<'a> FnOnce(
        &'a mut WflowCtx,
        &'a str,
        &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<R, JobErrorX>> + 'a>>,
    R: Serialize,
{
    let mut cx = WflowCtx {
        job: args.ctx,
        in_step: Rc::new(Cell::new(false)),
    };

    // Parse args JSON
    let args_json = &args.args_json;

    // Call handler and convert errors
    let result = handler(&mut cx, &args.wflow_key, args_json)
        .await
        .map_err(job_error_from_x);

    // Serialize result
    match result {
        Ok(value) => serde_json::to_string(&value).map_err(|err| {
            types::JobError::Terminal(
                serde_json::to_string(&json!({
                    "msg": format!(
                        "error serializing result to json for {key}: {err}",
                        key = args.wflow_key
                    )
                }))
                .expect(ERROR_JSON),
            )
        }),
        Err(err) => types::JobResult::Err(err),
    }
}

/// Macro to simplify workflow routing with automatic JSON parsing
///
/// # Example
///
/// ```ignore
/// impl wit::exports::townframe::wflow::bundle::Guest for Component {
///     async fn run(args: wit::exports::townframe::wflow::bundle::RunArgs) -> JobResult {
///         wflow_sdk::route_wflows!(args, {
///             "fails_once" => |cx, args: FailsOnceArgs| fails_once(cx, args),
///             "other_workflow" => |cx, args: OtherArgs| other_handler(cx, args),
///         })
///         .await
///     }
/// }
/// ```
#[macro_export]
macro_rules! route_wflows {
    ($args:expr, { $($key:literal => |$cx_ident:ident, $args_var:ident: $args_ty:ty| $handler:expr),* $(,)? }) => {
        {
            use $crate::{run_wflow, WflowCtx, JobErrorX};
            use serde_json::json;
            use color_eyre::eyre::format_err as ferr;

            run_wflow($args, |cx, key, args_json| {
                Box::pin(async move {
                    match key {
                    $(
                        $key => {
                            let $args_var: $args_ty = serde_json::from_str(args_json)
                                .map_err(|err| JobErrorX::Terminal(ferr!(
                                    "error parsing json ({json}) for {key} args: {err}",
                                    json = args_json,
                                    key = key
                                )))?;
                            {
                                let $cx_ident = cx;
                                $handler.await
                            }
                        }
                    )*
                        _ => Err(JobErrorX::Terminal(ferr!("unrecognized wflow_key: {key}"))),
                    }
                })
            })
        }
    };
}
