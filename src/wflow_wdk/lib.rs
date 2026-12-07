//! The wflow development kit: what a wflow author writes against, and the guest half of the
//! engine that runs it.
//!
//! A wflow is an `async fn` that takes a [`WflowCtx`] and its arguments. It is durable because
//! it is run again from the top after every interruption, and each step it takes through the
//! context answers from the job's journal when the journal already records it:
//!
//! ```
//! use wflow_wdk::WflowCtx;
//! use wflow_wdk::WflowError;
//!
//! async fn order(mut cx: WflowCtx, item: String) -> Result<String, WflowError> {
//!     // Runs once: a later attempt is handed the recorded receipt instead.
//!     let receipt: String = cx
//!         .run("charge", || async { Ok(format!("receipt for {item}")) })
//!         .await?;
//!     // Parks the job, for days if need be, until someone resolves the promise.
//!     let approved: bool = cx.promise("approval").await?;
//!     if !approved {
//!         cx.run("refund", || async { Ok(()) }).await?;
//!         return Err(WflowError::terminal("the order was declined"));
//!     }
//!     Ok(receipt)
//! }
//!
//! struct Shop;
//! wflow_wdk::bundle!(Shop => { "order" => order });
//! ```
//!
//! # The pieces
//!
//! - [`WflowCtx`] is the authoring surface: `run`, `sleep`, signals and promises.
//! - [`bundle!`] and [`Bundle`] name a set of wflows a host serves by key.
//! - [`protocol`] is what one attempt and the partition that granted it say to each other.
//! - [`replay::ReplayMachine`] is the sans-IO machine that turns a journal back into a wflow's
//!   progress, and decides what a fork from it is.
//! - [`Session`] is one attempt as a value: the wflow's future over a `ReplayMachine`. A driver
//!   reads its [`Yield`](protocol::Yield)s and answers them.
//!
//! The crate has no runtime: it spawns nothing, reads no clock but the one a session is given,
//! and builds for native, `wasm32-unknown-unknown` and `wasm32-wasip3` alike. A native driver
//! holds [`Session`]s directly; a Wasm component or a JavaScript binding runs the same session
//! on its side of the boundary and passes the protocol's messages across.

mod bundle;
mod cx;
pub mod protocol;
pub mod replay;
mod retry;
mod session;

use std::sync::Arc;

pub use bundle::Bundle;
pub use bundle::invoke;
pub use cx::Run;
pub use cx::WflowCtx;
pub use cx::WflowError;
pub use protocol::TerminalError;
pub use retry::NextRetry;
pub use retry::RunRetryPolicy;
pub use session::Session;

/// A monotonic instant: std's on native targets, `performance.now()` on
/// `wasm32-unknown-unknown`, where std's panics. The same type as `big_automata::kit::Instant`.
pub type Instant = web_time::Instant;

/// The clock a session reads, for the one thing it times: how long a run has been failing.
/// Injected so that a simulation's time is the session's.
pub type Clock = Arc<dyn Fn() -> Instant + Send + Sync>;
