# Public API of `service_client_core_rs`

Written by `cargo x guardrails api --package service_client_core_rs --bless`.

External crates in signatures: `futures`, `http`, `irpc`, `serde`, `serde_json`, `uuid`.

## service_client_core_rs

```rust
pub use client::Client;
pub use client::ClientStream;
pub use client::Subscribed;
pub use client::SubscriptionTransport;
pub use client::UnaryTransport;
```

## service_client_core_rs::client

```rust
#[derive(Debug, Clone)]
pub struct Client<T> { /* private fields */ }
impl<T> Client<T> {
    pub fn new(transport: T) -> Self;
    pub fn with_event_buffer(mut self, events: usize) -> Self;
    pub fn transport(&self) -> &T;
    pub async fn call<P>(
        &self,
        context: RequestContext,
        params: P,
    ) -> Result<P::Output, ClientError<P::Error>>
    where
        P: Unary,
        T: UnaryTransport<P>;
    pub async fn call_with<P>(
        &self,
        context: RequestContext,
        metadata: HttpMetadata,
        params: P,
    ) -> Result<P::Output, ClientError<P::Error>>
    where
        P: Unary,
        T: UnaryTransport<P>;
    pub async fn call_with_metadata<P>(
        &self,
        request: Envelope<P>,
    ) -> Result<ResponseEnvelope<P::Output>, ClientError<P::Error>>
    where
        P: Unary,
        T: UnaryTransport<P>;
    pub async fn subscribe<P>(
        &self,
        context: RequestContext,
        params: P,
    ) -> Result<ClientStream<P>, ClientError<P::Error>>
    where
        P: Subscription,
        T: SubscriptionTransport<P>;
    pub async fn subscribe_with_metadata<P>(
        &self,
        request: Envelope<P>,
    ) -> Result<ResponseEnvelope<ClientStream<P>>, ClientError<P::Error>>
    where
        P: Subscription,
        T: SubscriptionTransport<P>;
}

pub struct ClientStream<P: Subscription> { /* private fields */ }
impl<P: Subscription> ClientStream<P> {
    pub async fn open(
        subscribed: Subscribed<P>,
        context: RequestContext,
    ) -> Result<ResponseEnvelope<Self>, ClientError<P::Error>>;
    pub async fn recv(&mut self) -> Result<Option<P::Event>, ClientError<P::Error>>;
}
impl<P: Subscription> Stream for ClientStream<P>;
impl<P: Subscription> std::fmt::Debug for ClientStream<P>;

pub struct Subscribed<P: Subscription> {
    pub frames: FrameStream<P>,
    pub scope: Option<CancellationRequestGuard>,
}

pub trait SubscriptionTransport<P: Subscription> {
    fn subscribe(
        &self,
        request: Envelope<P>,
        buffer: usize,
    ) -> impl Future<Output = Result<Subscribed<P>, ClientError<P::Error>>>;
}

pub trait UnaryTransport<P: Unary> {
    fn call(
        &self,
        request: Envelope<P>,
    ) -> impl Future<
        Output = Result<ResponseEnvelope<P::Output>, ClientError<P::Error>>,
    >;
}
```

## service_client_core_rs::transport

```rust
pub type Client<Proto> = crate::Client<Transport<Proto>>;

pub trait InlineRoute<Proto: Service>: Send + Sync {
    fn route_inline(self: Arc<Self>, message: Proto::Message) -> BoxFuture<'static, ()>;
}

pub trait RemoteXrpc: Send + Sync {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<XrpcResponse, HttpTransportError>>;
    fn subscribe(
        &self,
        request: XrpcRequest,
    ) -> BoxFuture<'_, Result<BoxStream<'static, String>, HttpTransportError>> { .. }
}

pub enum Transport<Proto: Service> {
    Direct(Arc<dyn InlineRoute<Proto>>, CallOrigin),
    Irpc(irpc::Client<Proto>, CallOrigin),
    Remote(Arc<dyn RemoteXrpc>),
}
impl<Proto: Service> Transport<Proto> {
    pub fn direct<R: InlineRoute<Proto> + 'static>(
        host: Arc<R>,
        origin: CallOrigin,
    ) -> Self;
    pub fn irpc(client: irpc::Client<Proto>, origin: CallOrigin) -> Self;
    pub fn remote(remote: impl RemoteXrpc + 'static) -> Self;
}
impl<Proto, P> SubscriptionTransport<P> for Transport<Proto>
where
    Proto: Service + From<Envelope<P>>,
    P: Subscription,
    Proto::Message: From<WithChannels<Envelope<P>, Proto>>,
    Envelope<P>: Channels<Proto, Tx = EventReply<P>, Rx = NoReceiver>;
impl<Proto, P> UnaryTransport<P> for Transport<Proto>
where
    Proto: Service + From<Envelope<P>>,
    P: Unary,
    Proto::Message: From<WithChannels<Envelope<P>, Proto>>,
    Envelope<P>: Channels<Proto, Tx = Reply<P>, Rx = NoReceiver>;
impl<Proto: Service> Clone for Transport<Proto>;
impl<Proto: Service> std::fmt::Debug for Transport<Proto>;
```

## service_client_core_rs::xrpc

```rust
pub type EventFrames<P> = BoxStream<
    'static,
    Result<
        EventFrame<<P as Subscription>::Event>,
        ClientError<<P as method_core::Method>::Error>,
    >,
>;

pub trait HttpTransport {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> impl Future<Output = Result<XrpcResponse, HttpTransportError>>;
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub struct HttpTransportError {
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct Xrpc<H>(pub H);
impl<H: HttpTransport, P: Unary> UnaryTransport<P> for Xrpc<H>;

#[derive(Debug)]
pub enum XrpcBody {
    Json(Vec<u8>),
    Bytes(ByteBody),
}
impl XrpcBody {
    pub fn json(bytes: impl Into<Vec<u8>>) -> Self;
}

#[derive(Debug, Error)]
pub enum XrpcClientError<E> {
    Encode(String),
    Transport { message: String, outcome_unknown: bool },
    Protocol { message: String, outcome_unknown: bool },
    Domain { status: StatusCode, error: E, outcome_unknown: bool },
    Http { status: StatusCode, body: Value, outcome_unknown: bool },
}

#[derive(Debug)]
pub struct XrpcRequest {
    pub method: Method,
    pub path: String,
    pub headers: HeaderMap,
    pub body: XrpcBody,
}

#[derive(Debug)]
pub struct XrpcResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: XrpcBody,
}

pub fn decode_event_frames<P: Subscription>(
    texts: BoxStream<'static, String>,
) -> EventFrames<P>;
pub fn decode_response<O, E>(
    operation: XrpcMethod,
    request_id: uuid::Uuid,
    status: StatusCode,
    headers: &HeaderMap,
    body: &XrpcBody,
) -> Result<ResponseEnvelope<O>, XrpcClientError<E>>
where
    O: DeserializeOwned,
    E: DeserializeOwned;
pub fn encode_request<P: Serialize>(
    operation: XrpcMethod,
    context: &RequestContext,
    metadata: &HttpMetadata,
    params: &P,
) -> Result<XrpcRequest, String>;
pub fn encode_subscription<P: Serialize>(
    operation: XrpcMethod,
    context: &RequestContext,
    metadata: &HttpMetadata,
    params: &P,
) -> Result<XrpcRequest, String>;
pub fn write_context_headers(
    headers: &mut HeaderMap,
    context: &RequestContext,
    metadata: &HttpMetadata,
) -> Result<(), String>;

impl<E> From<XrpcClientError<E>> for ClientError<E>;
```
