//! Shared runtime for typed services whose canonical interface is XRPC over
//! HTTP, with direct calls and IRPC as same-process and same-node optimizations.
//!
//! A service is declared once and reached three ways, all of which run the
//! same hosted handler:
//!
//! ```text
//! Client<Proto>::call(ctx, params)   (service_client_core_rs::transport)
//!     ├─ Direct ─ routed inline on the caller's task ──┐
//!     ├─ Irpc ─── bounded adapter spawns one task ──────┼─► Host<H> ─► layers ─► Handler<P>
//!     └─ Xrpc ─── HTTP router decodes the request ──────┘
//! ```
//!
//! A stream method (`Client<Proto>::subscribe`) is reached the first two ways only: XRPC is one HTTP
//! request and one response, so it carries unary methods and [`Route::mount`] leaves the others out.
//!
//! * [`Method`](method_core::Method) is implemented on each request type and names its output,
//!   error, and XRPC identity. The request value *is* the method: there is no
//!   per-service client type and no generated method list.
//! * [`service_protocol!`] declares the IRPC enum and routing table, wrapping
//!   each request in an [`Envelope`]; see [`sample::protocol`].
//! * [`Handler<P>`] is implemented by the service for each request type it
//!   serves. Middleware wraps handlers tower-style with [`Layer`] and
//!   [`ServiceBuilder`].
//! * [`Host`] owns the layered handler and enforces what every transport must
//!   share: tracing, context validation, deadlines, and request cancellation.
//! * [`Route`] binds native dispatch and HTTP mounting; the declaration macro
//!   generates it, or protocols can implement it for custom routing.
//! * Every long-lived component boots into an `(Arc<Self>, StopToken)` pair;
//!   [`StopToken::stop`] cancels and then joins, in construction order reversed.
//!
//! # Portable core and native extras
//!
//! The crate builds for `wasm32-unknown-unknown`, so a browser node can host a service and
//! serve it to peers. Everything above (hosts, admission, middleware, the XRPC router and, with
//! `iroh-http`, the iroh protocol handler) is that portable core: it spawns and times through
//! `n0_future`, takes its semaphores from `async-lock`, and uses `tokio::sync` for channels and
//! watch only. The `net` feature adds the native extras that need tokio's runtime and sockets:
//! serving a router over TCP or a Unix socket (`xrpc::serve*`, `xrpc::UnixConnectionAcceptor`).
//!
//! [`sample`] is the reference implementation and the layout new services
//! should copy.

pub use irpc as __irpc;

pub use service_client_core_rs as __client_core;
pub use service_core_rs::Protocol;
pub use service_core_rs::ProtocolMethods;
pub use service_core_rs::UnaryVisitor;
pub use service_core_rs::declare_service_protocol;
#[cfg(unix)]
pub use service_core_rs::descriptor;
pub use service_core_rs::service_method;

pub mod admission;
pub use admission::Admission;
pub use admission::CancellationKey;
pub use admission::CancellationReceiver;
pub use admission::CancellationRequestGuard;
pub use admission::CancellationSignal;
pub use admission::CancellationTransport;
pub use admission::TaskActivity;
pub use admission::cancellation_channel;

pub mod context;
pub use context::HttpMetadata;
pub use context::RequestContext;
pub use context::TraceContext;

pub mod host;
pub use host::Dispatch;
pub use host::Host;
pub use host::Route;
pub use host::ServerBinding;

pub mod irpc_adapter;
pub use irpc_adapter::IrpcAdapter;

pub mod lifecycle;
pub use lifecycle::Spawner;
pub use lifecycle::StopToken;

pub mod middleware;
pub use middleware::Handler;
pub use middleware::Identity;
pub use middleware::Layer;
pub use middleware::ServiceBuilder;
pub use middleware::Stack;

pub mod operation;
pub use operation::Body;
pub use operation::CallOrigin;
pub use operation::ClientError;
pub use operation::EndpointId;
pub use operation::Envelope;
pub use operation::EventFrame;
pub use operation::EventReply;
pub use operation::Reply;
pub use operation::ResponseEnvelope;
pub use operation::ResponseMetadata;
pub use operation::TransportContext;

pub mod sample;

pub mod xrpc;
pub use xrpc::XrpcRouter;

#[cfg(test)]
mod tests;
