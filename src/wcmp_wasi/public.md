# Public API of `wcmp_wasi`

Written by `cargo x guardrails api --package wcmp_wasi --bless`.

External crates in signatures: `bytes`, `http`, `wcmp`.

## wcmp_wasi

```rust
pub fn define<T: 'static>(linker: &mut Linker<T>, label: &str) -> Result<(), Error>;
```

## wcmp_wasi::http

```rust
#[derive(Debug, thiserror::Error)]
pub enum CallError {
    Trap(String),
    Refused(String),
    TooLarge,
}

pub trait Egress: MaybeSend + 'static {
    fn send(&self, request: http::Request<Bytes>) -> EgressFuture;
}

#[cfg(not(target_arch = "wasm32"))]
pub type EgressFuture = Pin<
    Box<dyn Future<Output = Result<http::Response<Bytes>, SendError>> + Send>,
>;
#[cfg(target_arch = "wasm32")]
pub type EgressFuture = Pin<
    Box<dyn Future<Output = Result<http::Response<Bytes>, SendError>>>,
>;

pub trait HasHttp: MaybeSend + 'static {
    fn http(&mut self) -> &mut HttpState;
}

pub struct HttpComponent { /* private fields */ }
impl HttpComponent {
    pub async fn load(engine: Engine, bytes: &[u8], label: &str) -> Result<Self, Error>;
    pub async fn call(
        &self,
        request: http::Request<Bytes>,
        egress: Box<dyn Egress>,
        max_body_octets: usize,
    ) -> Result<http::Response<Bytes>, CallError>;
}

pub struct HttpState { /* private fields */ }
impl HttpState {
    pub fn new(egress: Box<dyn Egress>, max_body_octets: usize) -> Self;
}

pub struct HttpStore { /* private fields */ }
impl HasHttp for HttpStore;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    Denied,
    Internal(String),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Timeouts {
    pub connect: Option<Duration>,
    pub first_byte: Option<Duration>,
    pub between_bytes: Option<Duration>,
}

pub fn define<T: HasHttp>(
    linker: &mut Linker<T>,
    component: &Component,
) -> Result<(), Error>;
```
