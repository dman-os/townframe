# Public API of `service_client_native_rs`

Written by `cargo x guardrails api --package service_client_native_rs --bless`.

External crates in signatures: `reqwest`, `serde`, `serde_json`, `tokio`.

## service_client_native_rs

```rust
pub use fd::DescriptorClient;
pub use fd::DescriptorClientError;
pub use xrpc::XrpcClient;
```

## service_client_native_rs::fd

`#[cfg(unix)]`

```rust
#[derive(Debug, Clone)]
pub struct DescriptorClient { /* private fields */ }
impl DescriptorClient {
    pub fn unix(path: impl Into<PathBuf>) -> Self;
    pub async fn call<T: DeserializeOwned>(
        &self,
        operation: &str,
        parameters: &Value,
        descriptors: Vec<OwnedFd>,
    ) -> Result<Vec<T>, DescriptorClientError>;
    pub async fn call_files<T: DeserializeOwned>(
        &self,
        operation: &str,
        parameters: &Value,
        paths: &[PathBuf],
    ) -> Result<Vec<T>, DescriptorClientError>;
}

#[derive(Debug, Error)]
pub enum DescriptorClientError {
    Io(std::io::Error),
    Protocol(String),
    Refused(Value),
    Result(String),
}
```

## service_client_native_rs::xrpc

```rust
#[derive(Clone, Debug)]
pub struct XrpcClient { /* private fields */ }
impl XrpcClient {
    pub fn http_client(&self) -> &reqwest::Client;
    pub fn base_url(&self) -> &Url;
    #[cfg(unix)]
    pub fn unix(
        path: impl Into<std::path::PathBuf>,
        max_response_bytes: usize,
    ) -> Result<Self, XrpcClientError<Value>>;
    pub fn new(
        base_url: Url,
        max_response_bytes: usize,
    ) -> Result<Self, XrpcClientError<Value>>;
    pub fn with_client(
        client: reqwest::Client,
        base_url: Url,
        max_response_bytes: usize,
    ) -> Result<Self, XrpcClientError<Value>>;
    pub async fn execute<P, O, E>(
        &self,
        operation: XrpcMethod,
        context: RequestContext,
        metadata: &HttpMetadata,
        params: &P,
    ) -> Result<O, XrpcClientError<E>>
    where
        P: Serialize,
        O: DeserializeOwned,
        E: DeserializeOwned;
    pub async fn execute_with_metadata<P, O, E>(
        &self,
        operation: XrpcMethod,
        context: RequestContext,
        metadata: &HttpMetadata,
        params: &P,
    ) -> Result<ResponseEnvelope<O>, XrpcClientError<E>>
    where
        P: Serialize,
        O: DeserializeOwned,
        E: DeserializeOwned;
}
impl RemoteXrpc for XrpcClient;
```

## service_client_native_rs::xrpc::ws

```rust
pub struct WsIo<S> { /* private fields */ }
impl<S: AsyncRead + AsyncWrite + Unpin> WsIo<S> {
    pub async fn read_message(&mut self) -> io::Result<Option<WsMessage>>;
}
impl<S: AsyncWrite + Unpin> WsIo<S> {
    pub async fn write_text(&mut self, text: &str) -> io::Result<()>;
    pub async fn write_close(&mut self) -> io::Result<()>;
}
impl<S> WsIo<S> {
    pub fn new(stream: S, client: bool) -> Self;
}

pub enum WsMessage {
    Text(String),
    Close,
}

pub fn accept_key(key: &str) -> String;
```
