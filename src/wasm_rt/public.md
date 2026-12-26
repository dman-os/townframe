# Public API of `wasm_rt`

Written by `cargo x guardrails api --package wasm_rt --bless`.

External crates in signatures: `bytes`, `http`.

## wasm_rt

```rust
pub trait Egress: MaybeSendSync + 'static {
    async fn send(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<Bytes>, String>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fault {
    pub kind: FaultKind,
    pub message: String,
    pub frames: Vec<FaultFrame>,
    pub stdout_tail: String,
    pub stderr_tail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultFrame {
    pub func_index: u32,
    pub func_name: Option<String>,
    pub module_offset: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultKind {
    Trap,
    Host,
    TooLarge,
}

pub struct HttpSpec {
    pub label: String,
    pub bytes: Vec<u8>,
    pub egress: Arc<dyn Egress>,
    pub max_body_octets: usize,
    pub working_mount: Option<PathBuf>,
}

pub trait HttpWorkload: MaybeSendSync + 'static {
    async fn call(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<Bytes>, Fault>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Limits {
    pub fuel: bool,
    pub memory: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LoadError {
    Failed(String),
    Unsupported(&'static str),
}

#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSendSync: Send + Sync { .. }
#[cfg(target_arch = "wasm32")]
pub trait MaybeSendSync { .. }

pub trait Runtime: MaybeSendSync + 'static {
    fn name(&self) -> &'static str;
    fn limits(&self) -> Limits;
    fn engine(&self) -> &dyn Any;
    async fn load_http(
        &self,
        spec: HttpSpec,
    ) -> Result<Arc<dyn HttpWorkload>, LoadError>;
}

#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync + ?Sized> MaybeSendSync for T;
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSendSync for T;
```
