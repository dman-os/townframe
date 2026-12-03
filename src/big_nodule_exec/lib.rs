//! What hosts a nodule's handlers, apart from the service that manages nodules, so that any
//! executor (wasmtime natively, the component-model polyfill in a browser, a test fake) is built
//! against this crate and not against the service's SQLite and authority stack.
//!
//! - [`executor`]: the seam, a [`NoduleExecutor`](executor::NoduleExecutor) that
//!   [`ensure`](executor::NoduleExecutor::ensure)s a [`HandlerSpec`](executor::HandlerSpec) and
//!   reports what it [`Hosted`](executor::Hosted).
//! - [`wire`]: the delivery request an executor sends a handler and the mapping of its response
//!   back onto dispatch's provider errors.
//! - [`egress`]: the other direction, a handler's outgoing request answered through dispatch's
//!   typed client or authorized against the routine's `#net` permbinds.
//! - [`authority`]: how a refusal of "nobody has said yes yet" is told from "the rules forbid it".
//!
//! The nodule service (`big_nodule`) depends on this crate and implements
//! [`AuthorityHost`](authority::AuthorityHost) and the re-ensure queue's consumer.

pub mod authority;
pub mod egress;
pub mod executor;
pub mod wire;

pub use authority::MissingAuthorityLookup;
