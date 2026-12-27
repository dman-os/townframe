# Public API of `wflow_sdk`

Written by `cargo x guardrails api --package wflow_sdk --bless`.

External crates in signatures: `serde`.

## wflow_sdk

```rust
pub use crate::wit::townframe::wflow::host;
pub use crate::wit::townframe::wflow::types;

macro_rules! route_wflows {
    (
        $args:expr, { $($key:literal => |$cx_ident:ident, $args_var:ident : $args_ty:ty |
        $handler:expr),* $(,)? }
    );
}

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub enum JobErrorX {
    Terminal(eyre::Report),
    Transient(eyre::Report),
}

pub struct Json<T>(pub T);
impl<T> RecvCodec for Json<T>
where
    T: serde::de::DeserializeOwned;

pub trait RecvCodec: Sized {
    fn decode(value_json: &str) -> Result<Self, JobErrorX>;
}

#[derive(Clone)]
pub struct WflowCtx {
    pub job: types::JobCtx,
    /* private fields */
}
impl WflowCtx {
    pub async fn effect<F, O, Fut>(&mut self, func: F) -> Result<O, JobErrorX>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Json<O>, JobErrorX>>,
        O: serde::de::DeserializeOwned + Serialize;
    pub async fn sleep(&mut self, duration: Duration) -> Result<(), JobErrorX>;
    pub async fn recv<O>(&mut self) -> Result<O, JobErrorX>
    where
        O: RecvCodec;
}

pub async fn run_wflow<F, R>(args: types::RunArgs, handler: F) -> types::JobResult
where
    F: for<'a> FnOnce(
        &'a mut WflowCtx,
        &'a str,
        &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<R, JobErrorX>> + 'a>>,
    R: Serialize;
pub fn job_error_from_x(err: JobErrorX) -> types::JobError;
```
