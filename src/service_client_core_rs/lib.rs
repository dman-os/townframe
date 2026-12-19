//! The typed service client for every build target.
//!
//! [`Client`] is the call API over [`method_core::Method`] types. What carries a call to
//! its server is a transport, a type implementing [`UnaryTransport`] and
//! [`SubscriptionTransport`]. This crate holds no I/O and builds for native hosts and wasm guests
//! alike; [`transport::Transport`] is the one concrete transport service code stores, whatever
//! carries its calls (in-process, irpc, or a [`transport::RemoteXrpc`] such as reqwest in
//! `service_client_native_rs` or a MessagePort in a browser), and a guest implements [`xrpc::HttpTransport`] over its own HTTP
//! import, which only moves bytes because [`xrpc`] owns the envelope encoding and decoding.

pub mod client;
pub mod transport;
pub mod xrpc;

pub use client::Client;
pub use client::ClientStream;
pub use client::Subscribed;
pub use client::SubscriptionTransport;
pub use client::UnaryTransport;
