# Public API of `big_nodule_rt`

Written by `cargo x guardrails api --package big_nodule_rt --bless`.

External crates in signatures: `http`.

## big_nodule_rt

```rust
pub const MAX_BODY_OCTETS: usize = _;
pub const MAX_HANDLER_OCTETS: u64 = _;
pub const WORKING_MOUNT: &str = "/work";

pub struct DispatchEgress(pub Client<DispatchProtocol>);
impl NoduleEgress for DispatchEgress;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandlerBytes {
    Present(Vec<u8>),
    Missing,
    TooLarge { octets: u64 },
}

pub trait HandlerStore: Send + Sync + 'static {
    async fn read_all(&self, blob: &BlobId, max_octets: u64) -> HandlerBytes;
    fn wake_on_arrival(&self, blob: BlobId, wake: Reensure);
    fn forget(&self, cartridge_id: &CartridgeId);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialized {
    pub info: BlobInfo,
    pub name: String,
}

pub trait Mount: Send + Sync + 'static {
    fn dir(&self) -> &Path;
    async fn materialize(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob: BlobId,
    ) -> Result<Materialized, BlobsError>;
    async fn remove(&self) -> std::io::Result<()>;
}

pub trait Mounts: Send + Sync + 'static {
    async fn create(&self) -> std::io::Result<Arc<dyn Mount>>;
}

pub trait NoduleEgress: Send + Sync + 'static {
    async fn call(
        &self,
        caller: &WorkloadCaller,
        method: &Method,
        path: &str,
        headers: &HeaderMap,
        body: XrpcBody,
    ) -> (StatusCode, XrpcBody);
}

pub struct RuntimeExecutor { /* private fields */ }
impl RuntimeExecutor {
    pub async fn shutdown(&self);
}
impl NoduleExecutor for RuntimeExecutor;

pub fn boot(
    store: Arc<dyn HandlerStore>,
    egress: Arc<dyn NoduleEgress>,
    runtime: Arc<dyn Runtime>,
    platform: big_nodule_exec::egress::NetPlatform,
    allow_host_loopback: bool,
    mounts: Option<Arc<dyn Mounts>>,
) -> Arc<RuntimeExecutor>;
```
