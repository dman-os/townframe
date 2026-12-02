//! The native listeners for the XRPC router of [`service_utils_rs`]: bounded HTTP/1 serving
//! over TCP, a Unix socket (reporting the kernel's word on who connected), and Iroh connections.
//! The router and host live in `service_utils_rs`, which builds without sockets; a node in a
//! browser serves its router over a message port instead (`service_port_host_rs`).

mod serve;
#[cfg(unix)]
mod unix;
#[cfg(feature = "iroh-http")]
mod iroh;

#[cfg(feature = "iroh-http")]
pub use iroh::IrohXrpcProtocolHandler;
#[cfg(feature = "iroh-http")]
pub use iroh::iroh_protocol_handler;
pub use serve::AcceptFuture;
pub use serve::ConnectionAcceptor;
pub use serve::serve;
pub use serve::serve_with_acceptor;
pub use serve::serve_with_connection_limit;
#[cfg(unix)]
pub use unix::UnixConnectionAcceptor;

#[cfg(test)]
mod e2e;
#[cfg(test)]
mod xrpc_tests;
