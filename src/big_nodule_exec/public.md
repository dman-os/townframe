# Public API of `big_nodule_exec`

Written by `cargo x guardrails api --package big_nodule_exec --bless`.

External crates in signatures: `bytes`, `http`, `http_body`, `http_body_util`, `serde_json`.

## big_nodule_exec

```rust
pub use authority::MissingAuthorityLookup;
```

## big_nodule_exec::authority

```rust
pub trait AuthorityHost: Send + Sync {
    fn pending_request(
        &self,
        cartridge_id: &CartridgeId,
        permbind: &str,
    ) -> Option<String>;
    async fn drawer_created(
        &self,
        context: &RequestContext,
        cartridge_id: &CartridgeId,
        drawer: DrawerId,
    ) -> Result<bool, NodulesError>;
}

#[derive(Clone)]
pub struct MissingAuthorityLookup { /* private fields */ }
#[cfg(feature = "test-support")]
impl MissingAuthorityLookup {
    pub fn detached(cartridge_id: CartridgeId) -> Self;
}
impl MissingAuthorityLookup {
    pub fn new(cartridge_id: CartridgeId, host: Arc<dyn AuthorityHost>) -> Self;
    pub fn set(&self, routines: HashMap<CapId, RoutineUses>);
    pub async fn drawer_created(
        &self,
        context: &RequestContext,
        drawer: DrawerId,
    ) -> Result<bool, NodulesError>;
    pub fn authorize_net(
        &self,
        platform: NetPlatform,
        capability: CapId,
        method: &str,
        host: &str,
        port: u16,
    ) -> Result<NetProfile, NetRefusal>;
    pub fn refine(
        &self,
        capability: CapId,
        operation: &str,
        error: DispatchError,
    ) -> DispatchError;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetRefusal {
    MissingAuthority(DispatchError),
    Denied,
    Unperformable,
}

#[derive(Debug, Clone)]
pub struct NetUse {
    pub binding: String,
    pub permbind: PermbindNet,
    pub target: NetTarget,
    pub granted: bool,
}

#[derive(Debug, Clone, Default)]
pub struct RoutineUses {
    pub ungranted: BTreeMap<String, String>,
    pub nets: Vec<NetUse>,
}
```

## big_nodule_exec::egress

```rust
pub const MAX_MESSAGE_OCTETS: usize = _;
pub const MAX_REDIRECTS: usize = 20;

pub type HttpBody = UnsyncBoxBody<Bytes, std::io::Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetPlatform {
    Native,
    Browser,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetProfile {
    Native,
    Browser,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedirectHop {
    pub method: Method,
    pub uri: Uri,
    pub headers: HeaderMap,
    pub keeps_body: bool,
}

#[derive(Clone)]
pub struct WorkloadCaller {
    pub signer: CapId,
    pub missing_authority: Option<MissingAuthorityLookup>,
}

pub async fn call(
    dispatch: &Client<DispatchProtocol>,
    caller: Option<&WorkloadCaller>,
    method: &Method,
    path: &str,
    headers: &HeaderMap,
    body: XrpcBody,
) -> (StatusCode, XrpcBody);
pub async fn call_http<B>(
    dispatch: &Client<DispatchProtocol>,
    caller: Option<&WorkloadCaller>,
    request: http::Request<B>,
) -> (StatusCode, XrpcBody)
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static;
pub fn authorize_net(
    caller: Option<&WorkloadCaller>,
    platform: NetPlatform,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
) -> Result<NetProfile, (StatusCode, XrpcBody)>;
pub fn carry_node_headers(from: &HeaderMap, to: &mut HeaderMap);
pub fn hide_browser_response_headers(headers: &mut HeaderMap);
pub fn http_response(status: StatusCode, body: XrpcBody) -> http::Response<HttpBody>;
pub fn net_refused() -> (StatusCode, XrpcBody);
pub fn redirect_hop(
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    status: StatusCode,
    location: Option<&HeaderValue>,
) -> Result<Option<RedirectHop>, String>;
pub fn strip_node_headers(headers: &mut HeaderMap);
```

## big_nodule_exec::executor

```rust
pub struct HandlerSpec {
    pub cartridge_id: CartridgeId,
    pub revision: Revision,
    pub components: BTreeMap<String, ManifestComponent>,
    pub routines: BTreeMap<String, RoutineSpec>,
    pub config_doc: big_cabinet_core::dmeta::DocId,
    pub config_drawer: big_cabinet_core::drawer::node::DrawerId,
    pub actor: OpenedActor,
    pub routine_capabilities: BTreeMap<String, RoutineCapabilities>,
    pub reensure: Reensure,
    pub missing_authority: MissingAuthorityLookup,
}

pub enum Hosted {
    Ready(Arc<dyn Provider>),
    NotReady(Readiness),
}

pub trait NoduleExecutor: Send + Sync {
    fn kind(&self) -> &'static str;
    async fn ensure(&self, spec: &HandlerSpec) -> Hosted;
    fn hosts(&self, cartridge_id: &CartridgeId) -> bool;
    async fn retire(&self, cartridge_id: &CartridgeId);
}

#[derive(Clone)]
pub struct Reensure { /* private fields */ }
#[cfg(feature = "test-support")]
impl Reensure {
    pub fn detached(cartridge_id: CartridgeId) -> Self;
}
impl Reensure {
    pub fn cartridge_id(&self) -> &CartridgeId;
    pub fn request(&self);
}

#[derive(Default)]
pub struct ReensureQueue { /* private fields */ }
impl ReensureQueue {
    pub fn handle(self: &Arc<Self>, cartridge_id: CartridgeId) -> Reensure;
    pub async fn requested(&self) -> BTreeSet<CartridgeId>;
}

#[derive(Clone, Default)]
pub struct RoutineCapabilities {
    pub dispatch: Option<CapId>,
    pub docs: Option<CapId>,
    pub drawers: Option<CapId>,
    pub blobs: Option<CapId>,
    pub actor: Option<CapId>,
}

#[derive(Clone)]
pub struct RoutineSpec {
    pub routine_key: String,
    pub component: String,
    pub export: String,
}
```

## big_nodule_exec::wire

```rust
pub fn delivery_headers(
    caller: &Caller,
    request: &RequestContext,
    context: &InvocationContext,
    config_doc: &big_cabinet_core::dmeta::DocId,
    config_drawer: &big_cabinet_core::drawer::node::DrawerId,
    capabilities: &RoutineCapabilities,
) -> HeaderMap;
pub fn descriptor_body_refused() -> ProviderError;
pub fn gateway_error(message: impl std::fmt::Display) -> ProviderError;
pub fn provider_result(status: StatusCode, body: &[u8]) -> Result<Value, ProviderError>;
```
