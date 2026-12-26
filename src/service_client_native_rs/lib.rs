//! The native transports of the typed service client: XRPC over HTTP (TCP or a Unix socket,
//! with the `xrpc` feature) and the descriptor socket.
//!
//! [`service_client_core_rs::transport::Transport`] is the one concrete transport service code
//! stores, whatever carries its calls, and lives in the core crate so that wasm builds share
//! it. [`XrpcClient`] is what plugs reqwest and tokio's sockets into it:
//! `Transport::remote(XrpcClient::new(..)?)`.

#[cfg(unix)]
pub mod fd;
#[cfg(feature = "xrpc")]
pub mod xrpc;

#[cfg(unix)]
pub use fd::DescriptorClient;
#[cfg(unix)]
pub use fd::DescriptorClientError;
#[cfg(feature = "xrpc")]
pub use xrpc::XrpcClient;
