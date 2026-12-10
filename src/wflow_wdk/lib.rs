//! The wflow development kit: write a handler against [`WflowCtx`] and name it in a [`Bundle`].
//! Its execution host supplies a [`port::StepPort`]. The host owns the journal, replay cursor,
//! clock and conversation with the partition; none of them is a handler input.
//!
//! ```
//! use wflow_wdk::{WflowCtx, WflowError};
//!
//! async fn order(mut cx: WflowCtx, item: String) -> Result<String, WflowError> {
//!     // Once recorded, a later attempt gets the receipt without calling the closure.
//!     let receipt: String = cx
//!         .run("charge", || async { Ok(format!("receipt for {item}")) })
//!         .await?;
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

mod bundle;
mod cx;
pub mod port;
mod retry;
#[cfg(feature = "wit")]
pub mod wit;

pub use bundle::Bundle;
pub use bundle::invoke;
pub use cx::Run;
pub use cx::WflowCtx;
pub use cx::WflowError;
pub use port::TerminalError;
pub use retry::RunRetryPolicy;

/// A JSON document, as text. Arguments, step values and handler results use the same encoding.
pub type Json = String;
