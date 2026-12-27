# Public API of `service_port_rs`

Written by `cargo x guardrails api --package service_port_rs --bless`.

External crates in signatures: `bytes`, `futures`, `http`, `wasm_bindgen`, `web_sys`.

## service_port_rs

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Down {
    Response { id: u64, status: u16, headers: Fields },
    Chunk { id: u64, data: Bytes, end: bool },
    Ack { id: u64 },
    Failed { id: u64, message: String },
}

pub type Fields = Vec<(String, Vec<u8>)>;

#[derive(Clone)]
pub struct MessagePortTransport { /* private fields */ }
impl HttpTransport for MessagePortTransport;
impl RemoteXrpc for MessagePortTransport;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Up {
    Request { id: u64, method: String, path: String, headers: Fields },
    Chunk { id: u64, data: Bytes, end: bool },
    Ack { id: u64 },
    Cancel { id: u64 },
}

pub fn client<S, R>(
    mut sink: S,
    mut stream: R,
) -> (MessagePortTransport, impl std::future::Future<Output = ()>)
where
    S: Sink<Up> + Unpin,
    R: Stream<Item = Down> + Unpin;
pub fn fields_of(headers: &HeaderMap) -> Fields;
pub fn headers_of(fields: &Fields) -> Result<HeaderMap, String>;
```

## service_port_rs::web

`#[cfg(target_arch = "wasm32")]`

```rust
pub struct PortStream<M> { /* private fields */ }
impl<M> Stream for PortStream<M>;

pub fn node_end(
    port: MessagePort,
) -> (impl Sink<Down, Error = JsValue> + Unpin, PortStream<Up>);
pub fn page_end(
    port: MessagePort,
) -> (impl Sink<Up, Error = JsValue> + Unpin, PortStream<Down>);
```
