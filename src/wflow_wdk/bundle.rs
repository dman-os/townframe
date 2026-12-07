//! A set of wflows served under their keys.

use std::future::Future;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::WflowCtx;
use crate::WflowError;
use crate::protocol::Json;

/// The wflows one host serves, by key. [`bundle!`](crate::bundle) implements it for a list of
/// `async fn`s; a bundle whose wflows need state of its own (a native host's handles, say)
/// implements it by hand and moves what each wflow needs into its future.
pub trait Bundle {
    /// The keys [`run`](Self::run) answers.
    fn keys(&self) -> &[&'static str];

    /// Start the wflow `wflow_key` names, or `None` if this bundle has none by that key. The
    /// future borrows nothing from the bundle, so a session outlives the call that made it.
    fn run(
        &self,
        wflow_key: &str,
        cx: WflowCtx,
        args_json: Json,
    ) -> Option<impl Future<Output = Result<Json, WflowError>> + use<Self>>;
}

/// Run one wflow with its arguments read from JSON and its result written to it. Arguments that
/// do not decode and a result that does not encode are terminal: no retry changes either.
pub async fn invoke<Args, Out, Fut>(
    cx: WflowCtx,
    args_json: Json,
    wflow: impl FnOnce(WflowCtx, Args) -> Fut,
) -> Result<Json, WflowError>
where
    Args: DeserializeOwned,
    Out: Serialize,
    Fut: Future<Output = Result<Out, WflowError>>,
{
    let args = serde_json::from_str(&args_json).map_err(|error| {
        WflowError::terminal(format!(
            "the arguments are not a {}: {error}",
            std::any::type_name::<Args>()
        ))
    })?;
    let out = wflow(cx, args).await?;
    serde_json::to_string(&out).map_err(|error| {
        WflowError::terminal(format!("the result does not serialize to JSON: {error}"))
    })
}

/// Implements [`Bundle`] for a type from a list of wflows:
///
/// ```
/// # use wflow_wdk::{WflowCtx, WflowError};
/// async fn greet(_cx: WflowCtx, name: String) -> Result<String, WflowError> {
///     Ok(format!("hello {name}"))
/// }
/// async fn tick(mut cx: WflowCtx, ms: u64) -> Result<(), WflowError> {
///     cx.sleep(std::time::Duration::from_millis(ms)).await;
///     Ok(())
/// }
///
/// struct Demo;
/// wflow_wdk::bundle!(Demo => { "greet" => greet, "tick" => tick });
/// ```
///
/// Each wflow is an `async fn(WflowCtx, Args) -> Result<Out, WflowError>` with `Args` and `Out`
/// of its own, both JSON through serde. The keys are the job's durable name for its code:
/// renaming one orphans the jobs submitted under the old key.
#[macro_export]
macro_rules! bundle {
    ($bundle:ty => { $($key:literal => $wflow:expr),* $(,)? }) => {
        impl $crate::Bundle for $bundle {
            fn keys(&self) -> &[&'static str] {
                &[$($key),*]
            }

            fn run(
                &self,
                wflow_key: &str,
                cx: $crate::WflowCtx,
                args_json: $crate::protocol::Json,
            ) -> ::core::option::Option<
                impl ::core::future::Future<
                    Output = ::core::result::Result<$crate::protocol::Json, $crate::WflowError>,
                > + use<>,
            > {
                let wflow_key = *<Self as $crate::Bundle>::keys(self)
                    .iter()
                    .find(|key| **key == wflow_key)?;
                // Each arm boxes its own wflow's future: awaited in place, the block would hold
                // a slot for every arm and be as large as all the bundle's wflows together,
                // which a Wasm guest's small stack does not have. The box is typed, so the
                // block is `Send` exactly when every wflow is.
                ::core::option::Option::Some(async move {
                    $(
                        if wflow_key == $key {
                            return ::std::boxed::Box::pin($crate::invoke(cx, args_json, $wflow))
                                .await;
                        }
                    )*
                    ::core::unreachable!("the key was found among the same keys")
                })
            }
        }
    };
}
