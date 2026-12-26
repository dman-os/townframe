# Public API of `service_utils_rs`

Written by `cargo x guardrails api --package service_utils_rs --bless`.

External crates in signatures: `async_lock`, `axum`, `futures`, `irpc`, `n0_future`, `serde`, `serde_json`, `tokio`, `tokio_util`.

## service_utils_rs

```rust
pub use admission::Admission;
pub use admission::CancellationKey;
pub use admission::CancellationReceiver;
pub use admission::CancellationRequestGuard;
pub use admission::CancellationSignal;
pub use admission::CancellationTransport;
pub use admission::TaskActivity;
pub use admission::cancellation_channel;
pub use context::HttpMetadata;
pub use context::RequestContext;
pub use context::TraceContext;
pub use host::Dispatch;
pub use host::Host;
pub use host::Route;
pub use host::ServerBinding;
pub use irpc as __irpc;
pub use irpc_adapter::IrpcAdapter;
pub use lifecycle::Spawner;
pub use lifecycle::StopToken;
pub use middleware::Handler;
pub use middleware::Identity;
pub use middleware::Layer;
pub use middleware::ServiceBuilder;
pub use middleware::Stack;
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
pub use service_client_core_rs as __client_core;
pub use service_client_native_rs as __client_native;
pub use service_core_rs::Protocol;
pub use service_core_rs::ProtocolMethods;
pub use service_core_rs::UnaryVisitor;
pub use service_core_rs::declare_service_protocol;
pub use service_core_rs::descriptor;
pub use service_core_rs::service_method;
pub use xrpc::XrpcRouter;

macro_rules! bind_service_protocol {
    (
        $vis:vis struct $binding:ident for $protocol:path => $message:path { unary {
        $($variant:ident ($params:ty)),* $(,)? } stream { $($stream_variant:ident
        ($stream_params:ty)),* $(,)? } }
    );
}

macro_rules! service_protocol {
    (
        $vis:vis enum $protocol:ident => $message:ident { unary { $($variant:ident
        ($params:ty)),* $(,)? } stream { $($stream_variant:ident ($stream_params:ty)),*
        $(,)? } }
    );
}
```

## service_utils_rs::admission

```rust
pub use service_core_rs::cancellation::CancellationKey;
pub use service_core_rs::cancellation::CancellationReceiver;
pub use service_core_rs::cancellation::CancellationRegistration;
pub use service_core_rs::cancellation::CancellationRequestGuard;
pub use service_core_rs::cancellation::CancellationSignal;
pub use service_core_rs::cancellation::CancellationTransport;
pub use service_core_rs::cancellation::cancellation_channel;

pub struct Admission { /* private fields */ }
impl Admission {
    pub fn new(max_handlers: usize, max_stream_pumps: usize) -> Arc<Self>;
    pub fn with_cancellation(
        max_handlers: usize,
        max_stream_pumps: usize,
        receiver: CancellationReceiver,
    ) -> Arc<Self>;
    pub fn register_cancellation(
        self: &Arc<Self>,
        signal: CancellationSignal,
    ) -> Result<CancellationRegistration, ContextError>;
    pub async fn acquire_unary(&self) -> SemaphoreGuardArc;
    pub fn try_acquire_stream(&self) -> Option<SemaphoreGuardArc>;
    pub fn activity(&self) -> Arc<TaskActivity>;
    pub fn max_handlers(&self) -> usize;
    pub fn max_stream_pumps(&self) -> usize;
}

#[derive(Default)]
pub struct TaskActivity { /* private fields */ }
impl TaskActivity {
    pub fn admitted(self: &Arc<Self>) -> TaskGuard;
    pub fn spawned(self: &Arc<Self>) -> TaskGuard;
    pub fn active(self: &Arc<Self>) -> TaskGuard;
    pub fn stream_pump(self: &Arc<Self>) -> TaskGuard;
    pub fn admitted_count(&self) -> usize;
    pub fn spawned_count(&self) -> usize;
    pub fn active_count(&self) -> usize;
    pub fn peak_count(&self) -> usize;
    pub fn stream_pump_count(&self) -> usize;
    pub fn peak_stream_pump_count(&self) -> usize;
    pub async fn wait_for_change(&self);
}

pub struct TaskGuard { /* private fields */ }
impl Drop for TaskGuard;
```

## service_utils_rs::context

```rust
pub use service_core_rs::context::HttpMetadata;
pub use service_core_rs::context::RequestContext;
pub use service_core_rs::context::TraceContext;
```

## service_utils_rs::host

```rust
#[derive(Clone)]
pub enum Dispatch {
    Inline,
    Admitted { admission: Arc<Admission>, spawner: Spawner },
}

pub struct Host<H> { /* private fields */ }
impl<H: Send + Sync + 'static> Host<H> {
    pub fn new(handler: H) -> (Arc<Self>, StopToken);
    pub async fn invoke<P>(
        self: &Arc<Self>,
        request: Envelope<P>,
    ) -> Result<crate::ResponseEnvelope<P::Output>, P::Error>
    where
        P: Method,
        H: Handler<P>;
    pub async fn unary<P, Proto>(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: WithChannels<Envelope<P>, Proto>,
    )
    where
        P: Unary,
        Proto: Service,
        Envelope<P>: Channels<Proto, Tx = Reply<P>>,
        H: Handler<P>;
    pub async fn stream<P, Proto>(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: WithChannels<Envelope<P>, Proto>,
    )
    where
        P: Subscription,
        Proto: Service,
        Envelope<P>: Channels<Proto, Tx = EventReply<P>>,
        H: Handler<P>;
}
impl<H, Proto> InlineRoute<Proto> for Host<H>
where
    H: Send + Sync + 'static,
    Proto: Route<H>;
impl<H, Proto> ServerBinding<Proto> for Host<H>
where
    H: Send + Sync + 'static,
    Proto: Route<H>;

pub trait Route<H>: Service {
    fn route(
        host: Arc<Host<H>>,
        dispatch: Dispatch,
        message: Self::Message,
    ) -> BoxFuture<'static, ()>;
    fn mount(
        router: &mut XrpcRouter,
        host: Arc<Host<H>>,
    ) -> Result<(), XrpcRegistrationError>;
}

pub trait ServerBinding<Proto: Service>: InlineRoute<Proto> + 'static {
    fn route(
        self: Arc<Self>,
        dispatch: Dispatch,
        message: Proto::Message,
    ) -> BoxFuture<'static, ()>;
    fn mount(
        router: &mut XrpcRouter,
        binding: Arc<Self>,
    ) -> Result<(), XrpcRegistrationError>;
}
```

## service_utils_rs::irpc_adapter

```rust
pub struct IrpcAdapter;
impl IrpcAdapter {
    pub fn local<H, Proto>(
        host: Arc<H>,
        admission: Arc<Admission>,
        queue: usize,
    ) -> (irpc::Client<Proto>, StopToken)
    where
        H: ServerBinding<Proto>,
        Proto: irpc::Service;
    pub fn serve<H, Proto>(
        host: Arc<H>,
        admission: Arc<Admission>,
        mut receiver: tokio::sync::mpsc::Receiver<Proto::Message>,
    ) -> StopToken
    where
        H: ServerBinding<Proto>,
        Proto: irpc::Service;
}
```

## service_utils_rs::lifecycle

```rust
#[derive(Debug, Clone)]
pub struct Spawner { /* private fields */ }
impl Spawner {
    pub fn spawn<F>(&self, future: F) -> Option<n0_future::task::JoinHandle<F::Output>>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static;
    pub fn cancelled(&self) -> tokio_util::sync::WaitForCancellationFuture<'_>;
    pub fn is_cancelled(&self) -> bool;
    pub fn live_tasks(&self) -> usize;
}

#[derive(Debug, Default)]
pub struct StopToken { /* private fields */ }
impl StopToken {
    pub fn new() -> (Self, Spawner);
    pub fn then(mut self, inner: StopToken) -> Self;
    pub async fn stop(self);
}
```

## service_utils_rs::middleware

```rust
pub trait Handler<P: Method>: Send + Sync + 'static {
    fn call(
        &self,
        request: Envelope<P>,
    ) -> impl Future<
        Output = Result<crate::ResponseEnvelope<P::Output>, P::Error>,
    > + Send;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Identity;
impl<H> Layer<H> for Identity;

pub trait Layer<H> {
    type Handler;
    fn layer(&self, inner: H) -> Self::Handler;
}

#[derive(Debug, Clone, Copy)]
pub struct ServiceBuilder<L> { /* private fields */ }
impl ServiceBuilder<Identity> {
    pub fn new() -> Self;
}
impl<L> ServiceBuilder<L> {
    pub fn layer<New>(self, layer: New) -> ServiceBuilder<Stack<New, L>>;
    pub fn service<H>(&self, handler: H) -> L::Handler
    where
        L: Layer<H>;
}
impl Default for ServiceBuilder<Identity>;

#[derive(Debug, Clone, Copy)]
pub struct Stack<Inner, Outer> { /* private fields */ }
impl<H, Inner, Outer> Layer<H> for Stack<Inner, Outer>
where
    Inner: Layer<H>,
    Outer: Layer<Inner::Handler>;

impl<P: Method, H: Handler<P> + ?Sized> Handler<P> for Arc<H>;
```

## service_utils_rs::operation

```rust
pub use service_core_rs::operation::Body;
pub use service_core_rs::operation::CallOrigin;
pub use service_core_rs::operation::ClientError;
pub use service_core_rs::operation::EndpointId;
pub use service_core_rs::operation::Envelope;
pub use service_core_rs::operation::EventFrame;
pub use service_core_rs::operation::EventReply;
pub use service_core_rs::operation::Reply;
pub use service_core_rs::operation::ResponseEnvelope;
pub use service_core_rs::operation::ResponseMetadata;
pub use service_core_rs::operation::TransportContext;
```

## service_utils_rs::sample

```rust
pub use protocol::GetValue;
pub use protocol::GetValueOutput;
pub use protocol::PutValue;
pub use protocol::PutValueOutput;
pub use protocol::ReadState;
pub use protocol::SampleError;
pub use protocol::SampleEvent;
pub use protocol::SampleMessage;
pub use protocol::SampleProtocol;
pub use protocol::StatePage;
pub use protocol::SubscribeEvents;
pub use protocol::ValueSnapshot;

#[derive(Debug, Clone, Default)]
pub struct CallLog(_);
impl CallLog {
    pub fn entries(&self) -> Vec<String>;
}

#[derive(Debug, Clone)]
pub struct Log { /* private fields */ }
impl Log {
    pub fn new(log: CallLog) -> Self;
}
impl<H> Layer<H> for Log;

pub struct Logged<H> { /* private fields */ }
impl<P: Method, H: Handler<P>> Handler<P> for Logged<H>;

pub struct Sample {
    pub service: Arc<SampleService>,
    pub host: Arc<Host<SampleHandler>>,
    pub calls: CallLog,
}

pub type SampleHandler = Logged<Arc<SampleService>>;

pub struct SampleService { /* private fields */ }
impl SampleService {
    pub fn boot(initial_value: impl Into<String>) -> (Arc<Self>, StopToken);
    pub fn inject_source(&self, value: impl Into<String>) -> u64;
    pub fn subscribe_events(&self) -> broadcast::Receiver<SampleEvent>;
}
impl Handler<GetValue> for SampleService;
impl Handler<PutValue> for SampleService;
impl Handler<ReadState> for SampleService;
impl Handler<SubscribeEvents> for SampleService;

pub fn boot(initial_value: impl Into<String>) -> (Sample, StopToken);
```

## service_utils_rs::sample::protocol

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetValue {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetValueOutput {
    pub snapshot: ValueSnapshot,
    pub observed_context: RequestContext,
    pub observed_metadata: HttpMetadata,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutValue {
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PutValueOutput {
    pub snapshot: ValueSnapshot,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadState {
    pub after_source_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum SampleError {
    Context(ContextError),
    InvalidValue { message: String },
    SubscriptionLagged { skipped: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SampleEvent {
    pub source_revision: u64,
    pub service_revision: u64,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatePage {
    pub snapshot: ValueSnapshot,
    pub reset_required: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubscribeEvents {
    pub after_source_revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValueSnapshot {
    pub value: String,
    pub source_revision: u64,
    pub service_revision: u64,
}
```

## service_utils_rs::xrpc

```rust
pub use service_core_rs::xrpc::AUTHORIZATION_HEADER;
pub use service_core_rs::xrpc::DOMAIN_ERROR_FIELD;
pub use service_core_rs::xrpc::DOMAIN_ERROR_STATUS;
pub use service_core_rs::xrpc::IDEMPOTENCY_KEY_HEADER;
pub use service_core_rs::xrpc::REQUEST_ID_HEADER;
pub use service_core_rs::xrpc::TIMEOUT_HEADER;
pub use service_core_rs::xrpc::TRACEPARENT_HEADER;
pub use service_core_rs::xrpc::XrpcDomainDetailsError;
pub use service_core_rs::xrpc::XrpcErrorEnvelope;
pub use service_core_rs::xrpc::domain_error_envelope;
pub use service_core_rs::xrpc::error_name;

pub type AcceptFuture<'a, S, P> = Pin<
    Box<dyn Future<Output = std::io::Result<(S, P)>> + Send + 'a>,
>;

pub trait ConnectionAcceptor: Send {
    type Stream: AsyncRead + AsyncWrite + Unpin + Send + 'static;
    type Peer: Clone + Send + Sync + 'static;
    fn accept(&mut self) -> AcceptFuture<'_, Self::Stream, Self::Peer>;
}

#[derive(Clone)]
pub struct IrohXrpcProtocolHandler { /* private fields */ }
impl iroh::protocol::ProtocolHandler for IrohXrpcProtocolHandler;
impl std::fmt::Debug for IrohXrpcProtocolHandler;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerCredentials {
    pub uid: u32,
    pub gid: u32,
    pub pid: Option<i32>,
}

pub struct UnixConnectionAcceptor { /* private fields */ }
impl UnixConnectionAcceptor {
    pub fn new(listener: tokio::net::UnixListener) -> Self;
}
impl ConnectionAcceptor for UnixConnectionAcceptor;

#[derive(Clone)]
pub struct XrpcFallbackHandler { /* private fields */ }
impl XrpcFallbackHandler {
    pub fn new<F, Fut>(handler: F) -> Self
    where
        F: Fn(XrpcFallbackRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<XrpcFallbackResponse, XrpcHandlerError>> + Send
            + 'static;
}
impl std::fmt::Debug for XrpcFallbackHandler;

#[derive(Debug)]
pub struct XrpcFallbackRequest {
    pub nsid: String,
    pub verb: method_core::HttpMethod,
    pub context: RequestContext,
    pub metadata: HttpMetadata,
    pub raw_query: Option<String>,
    pub body: Option<method_core::ByteBody>,
    pub transport: crate::TransportContext,
    pub peer: Option<PeerCredentials>,
}

#[derive(Debug)]
pub enum XrpcFallbackResponse {
    Json(crate::ResponseEnvelope<Value>),
    Bytes { metadata: crate::ResponseMetadata, body: method_core::ByteBody },
}

#[derive(Debug, Error)]
pub enum XrpcHandlerError {
    InvalidInput(String),
    Domain { status: StatusCode, body: XrpcErrorEnvelope },
    Unavailable(String),
    Internal(String),
}
impl XrpcHandlerError {
    pub fn domain(
        status: StatusCode,
        error: impl Into<String>,
        message: impl Into<String>,
    ) -> Self;
    pub fn domain_with_details(
        status: StatusCode,
        error: impl Into<String>,
        message: impl Into<String>,
        details: BTreeMap<String, Value>,
    ) -> Result<Self, XrpcDomainDetailsError>;
}

#[derive(Clone)]
pub struct XrpcMethodHandler { /* private fields */ }
impl XrpcMethodHandler {
    pub fn new<F, Fut, O>(operation: XrpcMethod, handler: F) -> Self
    where
        F: Fn(XrpcRequest) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, XrpcHandlerError>> + Send + 'static,
        O: Into<crate::ResponseEnvelope<Value>> + 'static;
    pub fn typed<P, O, F, Fut>(operation: XrpcMethod, handler: F) -> Self
    where
        P: DeserializeOwned + Send + 'static,
        O: Serialize + Send + 'static,
        F: Fn(RequestContext, HttpMetadata, P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<O, XrpcHandlerError>> + Send + 'static;
    pub fn operation(&self) -> XrpcMethod;
}
impl std::fmt::Debug for XrpcMethodHandler;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum XrpcRegistrationError {
    DuplicateOperation(String),
    SubscriptionUnsupported,
    DuplicateFallback,
    ByteBodyUnsupported(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XrpcRequest {
    pub nsid: String,
    pub verb: method_core::HttpMethod,
    pub context: RequestContext,
    pub metadata: HttpMetadata,
    pub body: Vec<u8>,
    pub raw_query: Option<String>,
    pub transport: crate::TransportContext,
}

#[derive(Clone, Debug)]
pub struct XrpcRouter { /* private fields */ }
impl XrpcRouter {
    pub fn new(max_body_bytes: usize) -> Self;
    pub fn with_limits(max_body_bytes: usize, max_concurrent_handlers: usize) -> Self;
    pub fn with_admission_limits(
        max_body_bytes: usize,
        max_concurrent_handlers: usize,
        max_concurrent_long_polls: usize,
    ) -> Self;
    pub fn mount<P, H>(
        &mut self,
        host: Arc<Host<H>>,
    ) -> Result<(), XrpcRegistrationError>
    where
        P: Unary,
        H: Handler<P>;
    pub fn mount_subscription<P, H>(
        &mut self,
        host: Arc<Host<H>>,
    ) -> Result<(), XrpcRegistrationError>
    where
        P: Subscription,
        H: Handler<P>;
    pub fn register(
        &mut self,
        handler: XrpcMethodHandler,
    ) -> Result<(), XrpcRegistrationError>;
    pub fn register_fallback(
        &mut self,
        handler: XrpcFallbackHandler,
    ) -> Result<(), XrpcRegistrationError>;
    pub fn into_router(self) -> Router;
}

pub async fn serve(
    listener: tokio::net::TcpListener,
    router: Router,
) -> Result<
    (tokio::task::JoinHandle<Result<(), std::io::Error>>, oneshot::Sender<()>),
    std::io::Error,
>;
pub async fn serve_with_acceptor<A: ConnectionAcceptor + 'static>(
    mut acceptor: A,
    router: Router,
    max_connections: usize,
) -> Result<
    (tokio::task::JoinHandle<Result<(), std::io::Error>>, oneshot::Sender<()>),
    std::io::Error,
>;
pub async fn serve_with_connection_limit(
    listener: tokio::net::TcpListener,
    router: Router,
    max_connections: usize,
) -> Result<
    (tokio::task::JoinHandle<Result<(), std::io::Error>>, oneshot::Sender<()>),
    std::io::Error,
>;
pub fn iroh_protocol_handler(
    router: Router,
    max_connections: usize,
    max_streams: usize,
) -> IrohXrpcProtocolHandler;
```
