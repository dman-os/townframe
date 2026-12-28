# Public API of `big_dispatch_core`

Written by `cargo x guardrails api --package big_dispatch_core --bless`.

External crates in signatures: `serde_json`.

## Methods

```rust
// Errors: Denied, Capacity, Conflict, Terms, Unavailable
procedure org.example.daybook.node.getAnchorship(GetAnchorship) -> GetAnchorshipOutput; // unstable
procedure org.example.daybook.node.requestAnchoring(RequestAnchoringCall) -> AnchorshipEntry; // unstable

// Errors: Denied, UnknownOperation, Authority, AuthorityUnavailable, NotReady, InvalidInput, BodyMismatch, LocalOnly, TooLarge, InvalidOutput, Provider
procedure org.example.daybook.dispatch.invoke(Invoke) -> InvokeOutput; // unstable
procedure org.example.daybook.dispatch.mintCapability(MintDispatchCapability) -> Capability; // unstable

// Errors: Unavailable
query org.example.daybook.node.getNodeInfo() -> NodeInfo; // unstable
query org.example.daybook.node.listAnchorships() -> Anchorships; // unstable

struct Anchorship {
    contact: Option<org.example.daybook.defs#datumRef>,
    counterparty: String,
    deviceCard?: Option<String>,
    drawer: DrawerRef,
    expiresAt: String, // format datetime
    introducer: String,
    limits: { bytes: u64, concurrent: u32, objects: u32 },
    member?: Option<String>,
    nodes: Vec<org.example.daybook.defs#datumRef>,
    requestedAt: String, // format datetime
    side: "requester" | "host" | String,
    status: "requested" | "active" | "ended" | String,
}

struct AnchorshipEntry {
    anchorship: Anchorship,
    id: [u8; 16],
}

struct Anchorships {
    anchorships: Vec<AnchorshipEntry>,
}

struct Capability {
    capabilityId: String,
    issuerId: String,
    object: String,
    rights: Rights,
    subject?: Option<String>,
}

struct DefaultMotherInfo {
    autoAnchor: bool,
    connectOnBoot: bool,
    nodeId: String,
    ticket: String,
}

struct DispatchScope {
    authorities?: Vec<String>,
    operations?: Vec<String>,
    privileged?: Vec<String>,
}

struct DrawerRef {
    descriptor: String,
    drawer: String,
}

struct GetAnchorship {
    host: String,
    id: [u8; 16],
}

struct GetAnchorshipOutput {
    anchorship?: Option<Anchorship>,
}

struct HttpForm {
    method: "post" | "get",
    query?: String,
}

struct InvocationContext {
    http?: Option<HttpForm>,
    idempotencyKey?: Option<String>,
}

struct Invoke {
    body: unknown,
    context?: InvocationContext,
    operation: String,
}

struct InvokeOutput {
    body: unknown,
}

struct Limits {
    bytes: u64,
    concurrent: u32,
    objects: u32,
}

struct MintDispatchCapability {
    capability?: Option<String>,
    rights: Rights,
    scope: DispatchScope,
    subject?: Option<String>,
}

struct NodeInfo {
    defaultDrawer: DrawerRef,
    defaultMother?: Option<DefaultMotherInfo>,
    nodeId: String,
    peers?: Option<PeersInfo>,
    realms: Vec<RealmInfo>,
}

struct PeerConnectionInfo {
    direction: String,
    drawer?: Option<String>,
    local: String,
    peer: String,
    scope: String,
}

struct PeersInfo {
    address: String,
    connected: Vec<String>,
    connections?: Vec<PeerConnectionInfo>,
    online: bool,
    relays?: Vec<String>,
}

struct RealmInfo {
    device: String,
    drawer: String,
    group: String,
}

struct RequestAnchoringCall {
    expiresAtMs: i64,
    introducer?: Option<String>,
    limits: Limits,
    reference: DrawerRef,
    request: [u8; 16],
    ticket: String,
}

type Rights = Vec<String>;
```

## big_dispatch_core

```rust
pub use service_core_rs::Body;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum DispatchError {
    Context(ContextError),
    Denied,
    Authority(AuthorityServiceError),
    AuthorityUnavailable(String),
    UnknownOperation,
    NotReady { reason: NotReadyReason },
    InvalidInput(String),
    BodyMismatch { expected: String, found: String },
    LocalOnly,
    TooLarge { limit_octets: u64 },
    InvalidOutput(String),
    Provider { status: u16, body: Value },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DispatchScope {
    pub operations: BTreeSet<String>,
    pub authorities: BTreeSet<String>,
    pub privileged: BTreeSet<String>,
}
impl DispatchScope {
    pub const ALL_AUTHORITIES: &'static str = "*";
    pub fn is_empty(&self) -> bool;
    pub fn authority_owns(authority: &str, nsid: &str) -> bool;
    pub fn route_target<'a>(
        routes: &'a BTreeMap<String, Route>,
        nsid: &str,
    ) -> Option<&'a Route>;
    pub fn permits(&self, nsid: &str) -> bool;
    pub fn admits(&self, nsid: &str, privileged: bool) -> bool;
    pub fn covers(&self, other: &Self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HttpForm {
    Post { query: String },
    Get { query: String },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvocationContext {
    pub idempotency_key: Option<String>,
    pub http: Option<HttpForm>,
    pub range: Option<ByteRange>,
    pub origin: Origin,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Invoke {
    pub operation: String,
    pub parameters: Value,
    pub body: Body,
    pub context: InvocationContext,
}
impl Invoke {
    pub fn json(
        operation: impl Into<String>,
        input: Value,
        context: InvocationContext,
    ) -> Self;
}

#[derive(Debug, Serialize, Deserialize)]
pub struct InvokeOutput {
    pub body: Body,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintDispatchCapability {
    pub capability: Option<CapId>,
    pub scope: DispatchScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum NotReadyReason {
    Provider(Readiness),
    Ambiguous,
    RouteTargetMissing { provider: String },
    RouteInvalid { reason: String },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Origin {
    Remote,
    UnixPeer { uid: u32 },
    Embedded,
    Page,
}
impl Origin {
    pub fn is_local(self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Readiness {
    Ready,
    Refused,
    Disabled,
    NeedsConfiguration,
    ProviderMissing,
    ArtifactsUnavailable,
    ExecutorUnavailable,
    Initializing,
    InitFailed,
}
impl Readiness {
    pub fn is_ready(self) -> bool;
}
impl std::fmt::Display for Readiness;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    Provider(String),
    Invalid(String),
}
```

## big_dispatch_core::node

```rust
pub const GET_ANCHORSHIP: &str = _;
pub const GET_NODE_INFO: &str = _;
pub const LIST_ANCHORSHIPS: &str = _;
pub const REQUEST_ANCHORING: &str = _;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnchorshipEntry {
    pub id: [u8; 16],
    pub anchorship: big_cabinet_core::anchoring::Anchorship,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchorships {
    pub anchorships: Vec<AnchorshipEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DefaultMotherInfo {
    pub node_id: String,
    pub ticket: String,
    pub auto_anchor: bool,
    pub connect_on_boot: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetAnchorship {
    pub host: GroupKey,
    pub id: [u8; 16],
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetAnchorshipOutput {
    pub anchorship: Option<big_cabinet_core::anchoring::Anchorship>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetNodeInfo {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListAnchorships {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeInfo {
    pub node_id: String,
    pub default_drawer: DrawerRef,
    pub realms: Vec<RealmInfo>,
    pub peers: Option<PeersInfo>,
    pub default_mother: Option<DefaultMotherInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum NodeInfoError {
    Context(ContextError),
    Unavailable(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerConnectionInfo {
    pub local: String,
    pub peer: String,
    pub direction: String,
    pub scope: String,
    pub drawer: Option<DrawerId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeersInfo {
    pub address: String,
    pub online: bool,
    pub connected: Vec<String>,
    pub relays: Vec<String>,
    pub connections: Vec<PeerConnectionInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RealmInfo {
    pub drawer: DrawerId,
    pub group: GroupKey,
    pub device: GroupKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestAnchoringCall {
    pub ticket: String,
    pub request: [u8; 16],
    pub reference: DrawerRef,
    pub introducer: Option<GroupKey>,
    pub expires_at_ms: i64,
    pub limits: big_cabinet_core::anchoring::Limits,
}
```
