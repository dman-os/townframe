# Public API of `service_client_iroh_rs`

Written by `cargo x guardrails api --package service_client_iroh_rs --bless`.

External crates in signatures: `http`, `iroh`.

## service_client_iroh_rs

```rust
pub const IROH_XRPC_HTTP_ALPN: &[u8] = b"townframe/xrpc-http/1";

#[derive(Clone)]
pub struct IrohHttp { /* private fields */ }
impl IrohHttp {
    pub fn new(
        endpoint: iroh::Endpoint,
        endpoint_addr: iroh::EndpointAddr,
        max_response_bytes: usize,
    ) -> Self;
    pub fn on(
        endpoint: iroh::Endpoint,
        endpoint_addr: iroh::EndpointAddr,
        max_response_bytes: usize,
        alpn: &'static [u8],
    ) -> Self;
    pub fn stamped(mut self, headers: http::HeaderMap) -> Self;
    pub async fn active_connection(&self) -> Option<iroh::endpoint::Connection>;
}
impl HttpTransport for IrohHttp;
impl RemoteXrpc for IrohHttp;
impl std::fmt::Debug for IrohHttp;
impl<P: Unary> UnaryTransport<P> for IrohHttp;

pub struct IrohHttpStream { /* private fields */ }
impl IrohHttpStream {
    pub fn new(
        send: iroh::endpoint::SendStream,
        recv: iroh::endpoint::RecvStream,
    ) -> Self;
}
impl hyper::rt::Read for IrohHttpStream;
impl hyper::rt::Write for IrohHttpStream;
```
