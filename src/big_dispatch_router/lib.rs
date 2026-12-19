//! The routing table dispatch is built on, apart from the service that verifies callers and the
//! XRPC edge that fronts it, so a browser node routes through the same table as a native one.
//!
//! [`Router`] is an immutable snapshot `NSID -> provider entries` replaced as a whole. Whoever
//! owns providers (the nodule reconciler, the node's built-in services through
//! [`ServiceProvider`]) registers them in it; `big_dispatch` resolves a verified call against it.

mod router;
mod service;

pub use router::Caller;
pub use router::Contract;
pub use router::ContractError;
pub use router::LexiconSource;
pub use router::Operation;
pub use router::Provider;
pub use router::ProviderEntry;
pub use router::ProviderError;
pub use router::ProviderKind;
pub use router::ProviderState;
pub use router::Router;
pub use service::ServiceProvider;
