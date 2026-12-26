# Public API of `service_core_rs`

Written by `cargo x guardrails api --package service_core_rs --bless`.

External crates in signatures: `http`, `irpc`, `opentelemetry`, `rustix`, `serde`, `serde_json`, `uuid`.

## service_core_rs

```rust
pub use cancellation::CancellationKey;
pub use cancellation::CancellationReceiver;
pub use cancellation::CancellationRegistration;
pub use cancellation::CancellationRequestGuard;
pub use cancellation::CancellationSignal;
pub use cancellation::CancellationTransport;
pub use cancellation::cancellation_channel;
pub use context::HttpMetadata;
pub use context::RequestContext;
pub use context::TraceContext;
pub use descriptor::DescriptorBody;
pub use irpc as __irpc;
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
pub use protocol::Protocol;
pub use protocol::ProtocolMethods;
pub use protocol::UnaryVisitor;

macro_rules! declare_service_protocol {
    (
        $vis:vis enum $protocol:ident => $message:ident { unary { $($variant:ident
        ($params:ty)),* $(,)? } stream { $($stream_variant:ident ($stream_params:ty)),*
        $(,)? } }
    );
}

macro_rules! service_method {
    (
        $params:ty => $output:ty, $error:ty, $kind:ident ($nsid:literal) $(,
        $attribute:ident $(($($argument:expr),*))?)*
    );
    ($params:ty => stream $event:ty, $error:ty, $nsid:literal);
}
```

## service_core_rs::cancellation

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CancellationKey {
    pub request_id: Uuid,
    pub token: Uuid,
}

pub struct CancellationReceiver { /* private fields */ }
impl CancellationReceiver {
    pub fn register_cancellation(
        &self,
        signal: CancellationSignal,
    ) -> Result<CancellationRegistration, ContextError>;
}

pub struct CancellationRegistration { /* private fields */ }
impl Drop for CancellationRegistration;

pub struct CancellationRequestGuard { /* private fields */ }
impl Drop for CancellationRequestGuard;

#[derive(Clone)]
pub struct CancellationSignal { /* private fields */ }
impl CancellationSignal {
    pub fn with_transport(transport: CancellationTransport) -> Self;
    pub fn bound_to(&self, transport: CancellationTransport) -> Self;
    pub fn cancel(&self);
    pub fn begin_transport_request(
        &self,
    ) -> Result<Option<CancellationRequestGuard>, ContextError>;
    pub async fn cancelled(&self);
    pub fn is_cancelled(&self) -> bool;
    pub fn id(&self) -> Uuid;
}
impl Default for CancellationSignal;
impl Eq for CancellationSignal;
impl PartialEq for CancellationSignal;
impl Serialize for CancellationSignal;
impl fmt::Debug for CancellationSignal;
impl<'de> Deserialize<'de> for CancellationSignal;

#[derive(Clone)]
pub struct CancellationTransport { /* private fields */ }

pub fn cancellation_channel(
    scope_capacity: usize,
) -> (CancellationTransport, CancellationReceiver);
```

## service_core_rs::context

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpMetadata {
    pub authorization: Option<String>,
    pub idempotency_key: Option<String>,
    pub range: Option<method_core::ByteRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestContext {
    pub request_id: Uuid,
    pub trace: TraceContext,
    pub command_id: Option<Uuid>,
    pub cancellation: CancellationSignal,
    /* private fields */
}
impl RequestContext {
    pub fn root() -> Self;
    pub fn child(&self) -> Self;
    pub fn next_hop(&self) -> Self;
    pub fn with_command_id(mut self, command_id: Uuid) -> Self;
    pub fn with_time_budget(mut self, budget: Duration) -> Self;
    pub fn for_receiver(mut self) -> Self;
    pub fn with_cancellation_transport(
        mut self,
        transport: CancellationTransport,
    ) -> Self;
    pub fn cancel(&self);
    pub fn remaining_budget(&self) -> Option<Duration>;
    pub async fn expired(&self);
    pub fn validate(&self) -> Result<(), ContextError>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceContext { /* private fields */ }
impl TraceContext {
    pub fn current() -> Self;
    pub fn from_headers(traceparent: Option<&str>, tracestate: Option<&str>) -> Self;
    pub fn child_span(&self) -> Self;
    pub fn traceparent(&self) -> Option<&str>;
    pub fn tracestate(&self) -> Option<&str>;
    pub fn parent(&self) -> Option<Context>;
}
```

## service_core_rs::descriptor

`#[cfg(unix)]`

```rust
pub const MAX_DESCRIPTORS: usize = 64;
pub const MAX_HEADER_OCTETS: usize = _;

#[derive(Debug)]
pub struct DescriptorBody { /* private fields */ }
impl DescriptorBody {
    pub fn from_fds(descriptors: Vec<OwnedFd>) -> Self;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn into_fds(self) -> Vec<OwnedFd>;
}

pub struct DescriptorFrame {
    pub operation: String,
    pub parameters: Value,
    pub body: DescriptorBody,
}
impl std::fmt::Debug for DescriptorFrame;

pub struct ReceivedPart {
    pub bytes: Vec<u8>,
    pub descriptors: Vec<OwnedFd>,
    pub ancillary_truncated: bool,
    pub unexpected_ancillary: bool,
}

pub fn decode_request(
    bytes: &[u8],
    descriptors: Vec<OwnedFd>,
) -> io::Result<DescriptorFrame>;
pub fn decode_response(bytes: &[u8]) -> io::Result<(u8, usize, Value)>;
pub fn encode_request(
    operation: &str,
    parameters: &Value,
    descriptor_count: usize,
) -> io::Result<Vec<u8>>;
pub fn encode_response(
    status: u8,
    result_count: usize,
    payload: &Value,
) -> io::Result<Vec<u8>>;
pub fn recv_part<Fd: AsFd>(fd: Fd, buffer: &mut [u8]) -> io::Result<ReceivedPart>;
pub fn send_part<Fd: AsFd>(
    fd: Fd,
    bytes: &[u8],
    descriptors: &[OwnedFd],
) -> io::Result<usize>;
```

## service_core_rs::operation

```rust
#[derive(Debug)]
pub enum Body {
    Json(serde_json::Value),
    Bytes(ByteBody),
    #[cfg(unix)]
    Descriptors(crate::descriptor::DescriptorBody),
}
impl Body {
    pub fn case(&self) -> &'static str;
    pub fn into_json(self) -> serde_json::Value;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for Body;
impl Serialize for Body;
impl<'de> Deserialize<'de> for Body;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CallOrigin {
    LocalNode,
    Endpoint(EndpointId),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientError<E> {
    Transport { message: String, outcome_unknown: bool },
    Method(E),
}
impl<E> ClientError<E> {
    pub fn transport(error: impl fmt::Display, outcome_unknown: bool) -> Self;
}
impl<E: From<ContextError>> From<ContextError> for ClientError<E>;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EndpointId(_);
impl EndpointId {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self;
    pub const fn as_bytes(&self) -> &[u8; 32];
}
impl fmt::Debug for EndpointId;
impl fmt::Display for EndpointId;

#[derive(Debug, Serialize, Deserialize)]
pub struct Envelope<P> {
    pub context: RequestContext,
    pub metadata: HttpMetadata,
    pub params: P,
    /* private fields */
}
impl<P> Envelope<P> {
    pub fn with_body(mut self, body: Body) -> Self;
    pub fn take_body(&mut self) -> Option<Body>;
    pub fn has_body(&self) -> bool;
    pub fn transport(&self) -> &TransportContext;
    pub fn set_transport(&mut self, transport: TransportContext);
    pub fn new(context: RequestContext, params: P) -> Self;
    pub fn with_metadata(
        context: RequestContext,
        metadata: HttpMetadata,
        params: P,
    ) -> Self;
    pub fn for_receiver(mut self) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventFrame<E> {
    Open(ResponseMetadata),
    Event(E),
    End,
}

pub type EventReply<P> = irpc::channel::mpsc::Sender<
    Result<EventFrame<<P as Subscription>::Event>, <P as Method>::Error>,
>;

pub type Reply<P> = irpc::channel::oneshot::Sender<
    Result<ResponseEnvelope<<P as Method>::Output>, <P as Method>::Error>,
>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseEnvelope<T> {
    pub output: T,
    pub metadata: ResponseMetadata,
}
impl<T> From<T> for ResponseEnvelope<T>;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResponseMetadata {
    pub etag: Option<String>,
    pub location: Option<String>,
    pub retry_after: Option<String>,
    pub cache_control: Option<String>,
    pub warnings: Vec<String>,
}
impl crate::ResponseMetadata {
    pub fn write_headers(&self, headers: &mut HeaderMap);
    pub fn read_headers(headers: &HeaderMap) -> Result<Self, String>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum TransportContext {
    Unknown,
    Direct { origin: CallOrigin },
    Irpc { origin: CallOrigin },
    Http,
    Iroh { endpoint: EndpointId },
    IrohSession { endpoint: EndpointId, principal: EndpointId },
}
```

## service_core_rs::protocol

```rust
pub trait Protocol: irpc::Service {
    const METHODS: ProtocolMethods;
    fn visit_unary<V: UnaryVisitor<Self>>(visitor: &mut V)
    where
        Self: Sized;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolMethods {
    pub unary: &'static [XrpcMethod],
    pub stream: &'static [XrpcMethod],
}

pub trait StreamMethod: Subscription {
    const DECLARATION: XrpcMethod = _;
}

pub trait UnaryMethod: Unary {
    const DECLARATION: XrpcMethod = _;
}

pub trait UnaryVisitor<Proto: irpc::Service> {
    fn visit<P>(&mut self)
    where
        P: Unary,
        Proto: From<Envelope<P>>,
        Proto::Message: From<WithChannels<Envelope<P>, Proto>>,
        Envelope<P>: Channels<Proto, Tx = Reply<P>, Rx = NoReceiver>;
}

impl<P: Subscription> StreamMethod for P;
impl<P: Unary> UnaryMethod for P;
```

## service_core_rs::xrpc

```rust
pub const AUTHORIZATION_HEADER: &str = "authorization";
pub const DOMAIN_ERROR_FIELD: &str = "operationError";
pub const DOMAIN_ERROR_STATUS: StatusCode = _;
pub const IDEMPOTENCY_KEY_HEADER: &str = "idempotency-key";
pub const NODULE_ACTOR_CAPABILITY_HEADER: &str = "x-nodule-actor-capability";
pub const NODULE_BLOBS_CAPABILITY_HEADER: &str = "x-nodule-blobs-capability";
pub const NODULE_CAPABILITY_HEADER: &str = "x-nodule-capability";
pub const NODULE_CONFIG_CAPABILITY_HEADER: &str = "x-nodule-config-capability";
pub const NODULE_CONFIG_DOC_HEADER: &str = "x-nodule-config-doc";
pub const NODULE_CONFIG_DRAWER_HEADER: &str = "x-nodule-config-drawer";
pub const NODULE_DRAWER_CAPABILITY_HEADER: &str = "x-nodule-drawer-capability";
pub const REQUEST_ID_HEADER: &str = "x-request-id";
pub const TIMEOUT_HEADER: &str = "x-timeout-ms";
pub const TRACEPARENT_HEADER: &str = "traceparent";

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum XrpcDomainDetailsError {
    ReservedField(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct XrpcErrorEnvelope { /* private fields */ }
impl XrpcErrorEnvelope {
    pub fn new(
        error: String,
        message: Option<String>,
        details: BTreeMap<String, Value>,
    ) -> Result<Self, XrpcDomainDetailsError>;
    pub fn error(&self) -> &str;
    pub fn message(&self) -> Option<&str>;
    pub fn details(&self) -> &BTreeMap<String, Value>;
    pub fn into_parts(self) -> (String, Option<String>, BTreeMap<String, Value>);
}
impl<'de> serde::Deserialize<'de> for XrpcErrorEnvelope;

pub fn bearer_header_value(token: &str) -> String;
pub fn bearer_token(value: &str) -> Option<&str>;
pub fn domain_error_envelope<E>(error: &E) -> XrpcErrorEnvelope
where
    E: Serialize + std::fmt::Display;
pub fn error_name(error: &Value) -> &str;
pub fn request_context(
    headers: &HeaderMap,
) -> Result<(crate::RequestContext, crate::HttpMetadata), String>;
```
