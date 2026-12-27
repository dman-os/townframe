# Public API of `service_client_native_rs`

Written by `cargo x guardrails api --package service_client_native_rs --bless`.

External crates in signatures: `reqwest`, `serde`, `serde_json`.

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

`#[cfg(feature = "xrpc")]`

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
