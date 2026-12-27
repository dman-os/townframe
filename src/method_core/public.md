# Public API of `method_core`

Written by `cargo x guardrails api --package method_core --bless`.

External crates in signatures: `bytes`, `futures`, `schemars`, `serde`, `serde_json`.

## method_core

```rust
macro_rules! methods {
    (
        error = $error:ty, nsid_prefix = $prefix:literal; $($request:ident => $output:ty,
        $kind:ident, $nsid:literal $(, $attribute:ident)*;)*
    );
}

pub struct ByteBody {
    pub mime: Option<String>,
    pub length: Option<u64>,
    pub span: Option<ByteSpan>,
    /* private fields */
}
impl ByteBody {
    pub fn new(stream: impl Stream<Item = io::Result<Bytes>> + Send + 'static) -> Self;
    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self;
    pub fn with_mime(mut self, mime: impl Into<String>) -> Self;
    pub fn with_length(mut self, length: u64) -> Self;
    pub fn with_span(mut self, span: ByteSpan) -> Self;
    pub async fn collect(mut self, limit: u64) -> Result<Bytes, CollectError>;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for ByteBody;
impl Serialize for ByteBody;
impl Stream for ByteBody;
impl fmt::Debug for ByteBody;
impl<'de> Deserialize<'de> for ByteBody;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ByteRange {
    From(u64),
    Between { start: u64, end: u64 },
    Suffix(u64),
}
impl ByteRange {
    pub fn from_header(value: &str) -> Option<Self>;
    pub fn resolve(self, total: u64) -> Option<(u64, u64)>;
}
impl fmt::Display for ByteRange;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteSpan {
    pub start: u64,
    pub total: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum CollectError {
    TooLarge { limit: u64 },
    Io(io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum ContextError {
    MissingRequestId,
    Cancelled,
    CancellationAlreadyAdmitted,
    CancellationCapacityExceeded { limit: usize },
    StreamCapacityExceeded { limit: usize },
    DeadlineExceeded,
    Unauthenticated,
    MissingAuthority { cartridge: String, permbind: String, request: Option<String> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Deprecation {
    pub since: u32,
    pub note: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Encoding {
    Descriptors,
    Json,
    Bytes { mime: Option<&'static str> },
}
impl Encoding {
    pub const fn is_bytes(self) -> bool;
}

pub type EventStream<E, Err> = Pin<
    Box<dyn Stream<Item = Result<E, Err>> + Send + 'static>,
>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct HandleNeed {
    pub mint: &'static str,
    pub flags: &'static [&'static str],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpInput {
    Query,
    JsonBody,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpMethod {
    Get,
    Post,
}

pub trait Method: Serialize + DeserializeOwned + Send + Sync + 'static {
    type Output: Send + 'static;
    type Error: ServiceError;
    const XRPC: XrpcMethod;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MethodKind {
    Query,
    Procedure,
    Subscription,
}
impl MethodKind {
    pub const fn transport_outcome_unknown(self) -> bool;
}

pub trait ServiceError: From<ContextError> + Wire + fmt::Display { .. }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct Stability {
    pub since: Option<u32>,
    pub deprecated: Option<Deprecation>,
    pub unstable: Option<&'static str>,
}
impl Stability {
    pub const UNANNOTATED: Self = _;
    pub const fn revision(&self) -> Option<u32>;
}

pub trait Subscription: Method<
        Output = EventStream<<Self as Subscription>::Event, <Self as Method>::Error>,
    > {
    type Event: Wire;
}

pub trait Unary: Method<Output: Wire> { .. }

pub trait Wire: fmt::Debug + Serialize + DeserializeOwned + Send + Sync + Unpin + 'static { .. }

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct XrpcMethod {
    pub nsid: &'static str,
    pub kind: MethodKind,
    pub method: HttpMethod,
    pub input: HttpInput,
    pub output_schema: &'static str,
    pub long_poll: bool,
    pub privileged: bool,
    pub input_encoding: Encoding,
    pub output_encoding: Encoding,
    pub local_only: bool,
    pub handle: Option<HandleNeed>,
    pub stability: Stability,
}
impl XrpcMethod {
    pub const fn query(nsid: &'static str) -> Self;
    pub const fn procedure(nsid: &'static str) -> Self;
    pub const fn subscription(nsid: &'static str) -> Self;
    pub const fn with_output_schema(mut self, output_schema: &'static str) -> Self;
    pub const fn long_poll(mut self) -> Self;
    pub const fn privileged(mut self) -> Self;
    pub const fn needs_handle(
        mut self,
        mint: &'static str,
        flags: &'static [&'static str],
    ) -> Self;
    pub const fn since(mut self, revision: u32) -> Self;
    pub const fn deprecated(mut self, revision: u32, note: &'static str) -> Self;
    pub const fn unstable(mut self, feature: &'static str) -> Self;
    pub const fn local_only(mut self) -> Self;
    pub const fn bytes_input(mut self) -> Self;
    pub const fn descriptors_input(mut self) -> Self;
    pub const fn bytes_output(mut self) -> Self;
}

pub fn content_type_essence(mime: &str) -> &str;
pub fn is_json_content_type(mime: &str) -> bool;

impl<E> ServiceError for E
where
    E: From<ContextError> + Wire + fmt::Display;
impl<P> Unary for P
where
    P: Method<Output: Wire>;
impl<T> Wire for T
where
    T: fmt::Debug + Serialize + DeserializeOwned + Send + Sync + Unpin + 'static;
```

## method_core::schema

`#[cfg(feature = "schemars")]`

```rust
pub use schemars;

pub trait MethodSchema: crate::Method {
    fn schemas() -> MethodSchemas;
}

#[derive(Debug, Clone)]
pub struct MethodSchemas {
    pub request: Schema,
    pub output: Schema,
    pub error: Schema,
    pub definitions: serde_json::Map<String, serde_json::Value>,
}
```
