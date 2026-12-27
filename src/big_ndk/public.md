# Public API of `big_ndk`

Written by `cargo x guardrails api --package big_ndk --bless`.

External crates in signatures: `http`, `serde_json`.

## big_ndk

```rust
pub use method_core;
pub use service_client_core_rs::xrpc::XrpcBody;

macro_rules! export_nodule {
    ($nodule:ty => [$($method:ty),* $(,)?]);
    ($nodule:ty);
}

#[derive(Clone)]
pub struct Cx { /* private fields */ }
impl Cx {
    pub fn from_headers(
        headers: &http::HeaderMap,
        transport: HttpHandle,
    ) -> Result<Self, String>;
    pub fn request(&self) -> &RequestContext;
    pub fn caller_capability(&self) -> Option<&str>;
    pub fn nodule_capability(&self) -> Option<&str>;
    pub fn config_doc_id(&self) -> Option<&str>;
    pub fn config_drawer_id(&self) -> Option<&str>;
    pub fn config_capability(&self) -> Option<&str>;
    pub fn drawer_capability(&self) -> Option<&str>;
    pub fn blobs_capability(&self) -> Option<&str>;
    pub fn actor_capability(&self) -> Option<&str>;
    pub async fn read_config(
        &self,
        datums: Option<BTreeSet<String>>,
    ) -> Result<Value, ClientError<Value>>;
    pub async fn write_config(
        &self,
        set: BTreeMap<String, Value>,
        remove: BTreeSet<String>,
    ) -> Result<Value, ClientError<Value>>;
    pub fn idempotency_key(&self) -> Option<&str>;
    pub fn next_hop(&self) -> RequestContext;
    pub fn transport(&self) -> HttpHandle;
    pub async fn fetch(
        &self,
        method: http::Method,
        url: &str,
        mut headers: http::HeaderMap,
        body: XrpcBody,
    ) -> Result<XrpcResponse, HttpTransportError>;
    pub async fn call<M: Unary>(
        &self,
        input: M,
    ) -> Result<M::Output, ClientError<M::Error>>;
}
impl std::fmt::Debug for Cx;

pub trait Handler<M: Unary> {
    fn call(
        &self,
        cx: &Cx,
        input: M,
    ) -> impl Future<Output = Result<M::Output, M::Error>>;
}

#[derive(Clone)]
pub struct HttpHandle(_);
impl HttpHandle {
    pub fn new(transport: impl HttpTransport + 'static) -> Self;
}
impl HttpTransport for HttpHandle;

pub trait Nodule: Default {
    fn route(
        &self,
        nsid: &str,
        cx: &Cx,
        body: XrpcBody,
    ) -> impl Future<Output = Option<Reply>>;
}

#[derive(Debug)]
pub struct Reply {
    pub status: StatusCode,
    pub body: XrpcBody,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct WasiHttp;
impl HttpTransport for WasiHttp;

pub async fn invoke<N, M>(nodule: &N, cx: &Cx, body: XrpcBody) -> Reply
where
    N: Handler<M>,
    M: Unary;
pub async fn serve<N: Nodule>(
    nodule: &N,
    transport: HttpHandle,
    method: &Method,
    path: &str,
    headers: &http::HeaderMap,
    body: XrpcBody,
) -> http::Response<XrpcBody>;
pub async fn serve_wasi<N: Nodule>(request: Request) -> Result<Response, ErrorCode>;
```
