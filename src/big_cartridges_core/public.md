# Public API of `big_cartridges_core`

Written by `cargo x guardrails api --package big_cartridges_core --bless`.

External crates in signatures: `indexmap`, `semver`, `serde_json`.

## Methods

```rust
// Errors: Denied, Authority, AuthorityUnavailable, Storage, Rejected, AlreadyPublished, PinnedDatumUnreadable, PinnedDocumentMismatch, PinnedDatumInvalid, PinnedEnvelopeUnreadable, PinnedRevisionMismatch, VersionExists, Signature, UnsignedForeignNamespace, Downgrade, NamespaceNotPermitted, Unverified, ArtifactUnavailable, UnknownCartridge, UnknownVersion, CoreCartridge
procedure org.example.daybook.cartridges.answerCartridgeGrantRequest(AnswerCartridgeGrantRequest) -> GrantRequestAnswer; // unstable
procedure org.example.daybook.cartridges.awaitCartridgeGrantRequest(AwaitCartridgeGrantRequest) -> GrantRequestAnswer; // unstable
procedure org.example.daybook.cartridges.awaitCartridgeGrants(AwaitCartridgeGrants) -> CartridgeGrantsAt; // unstable
procedure org.example.daybook.cartridges.clearCartridgeConfig(ClearCartridgeConfig) -> (); // unstable
query org.example.daybook.cartridges.getCartridge(id: String) -> CartridgeRecord; // unstable
query org.example.daybook.cartridges.getCartridgeVersion(id: String, version: String) -> CartridgeVersionRecord; // unstable
query org.example.daybook.cartridges.getPublisher() -> CartridgePublisher; // unstable
procedure org.example.daybook.cartridges.importCartridgeDocument(ImportCartridgeDocument) -> CartridgeRecord; // unstable
procedure org.example.daybook.cartridges.installCartridge(InstallCartridge) -> CartridgeInstallRecord; // unstable
query org.example.daybook.cartridges.listCartridgeGrantRequests() -> GrantRequests; // unstable
query org.example.daybook.cartridges.listCartridgeGrants(cartridgeId?: String) -> CartridgeGrants; // unstable
query org.example.daybook.cartridges.listCartridgeInstalls() -> CartridgeInstalls; // unstable
query org.example.daybook.cartridges.listCartridges() -> CartridgeList; // unstable
procedure org.example.daybook.cartridges.mintCartridgesCapability(MintCartridgesCapability) -> Capability; // unstable
subscription org.example.daybook.cartridges.observeCartridgeInstalls() -> stream CartridgeInstalls; // unstable
procedure org.example.daybook.cartridges.publishCartridgeVersion(PublishCartridgeVersion) -> PublishedCartridgeVersion; // unstable
procedure org.example.daybook.cartridges.removeCartridge(RemoveCartridge) -> (); // unstable
procedure org.example.daybook.cartridges.removeCartridgeVersion(RemoveCartridgeVersion) -> (); // unstable
procedure org.example.daybook.cartridges.requestCartridgeGrant(RequestCartridgeGrant) -> FiledGrantRequest; // unstable
procedure org.example.daybook.cartridges.resolveCartridgePin(ResolveCartridgePin) -> ResolvedCartridge; // unstable
query org.example.daybook.cartridges.resolveCartridgeVersion(id: String, version: String) -> ResolvedCartridge; // unstable
procedure org.example.daybook.cartridges.setCartridgeEnabled(SetCartridgeEnabled) -> CartridgeInstallRecord; // unstable
procedure org.example.daybook.cartridges.setCartridgeGrant(SetCartridgeGrant) -> (); // unstable
procedure org.example.daybook.cartridges.stageCartridgeVersion(StageCartridgeVersion) -> Cartridge; // unstable
procedure org.example.daybook.cartridges.uninstallCartridge(UninstallCartridge) -> (); // unstable
procedure org.example.daybook.cartridges.watchCartridges(WatchCartridges) -> CartridgeChanges; // unstable

struct AnswerCartridgeGrantRequest {
    answer: GrantAnswer,
    drawer?: Option<String>,
    request: String,
}

struct AwaitCartridgeGrantRequest {
    holdMs?: u32,
    request: String,
}

struct AwaitCartridgeGrants {
    cartridgeId: String,
    holdMs?: u32,
    since?: Option<String>,
}

struct Capability {
    capabilityId: String,
    issuerId: String,
    object: String,
    rights: Rights,
    subject?: Option<String>,
}

struct Cartridge {
    authority?: Option<String>,
    categories?: Vec<String>,
    components?: unknown,
    dependencies?: unknown,
    description?: Option<String>,
    icons?: Vec<ImageResource>,
    id: String,
    lexicons?: unknown,
    micro?: Option<MicroContribution>,
    name?: Option<String>,
    nodule?: Option<Nodule>,
    permbinds?: unknown,
    screenshots?: Vec<ImageResource>,
    settings?: Vec<String>,
    shortName?: Option<String>,
    sidecars?: unknown,
    signature?: Option<CartridgeSignature>,
    themeColor?: Option<String>,
    version: String,
}

struct CartridgeChange {
    cartridgeId: String,
    removed: bool,
    seq: u64,
}

struct CartridgeChanges {
    caughtUp: bool,
    changes: Vec<CartridgeChange>,
    reset: bool,
    through: CartridgesCursor,
}

struct CartridgeGrantRecord {
    cartridgeId: String,
    grant: String,
    thisBoot?: bool,
    value: GrantBody,
}

struct CartridgeGrants {
    grants: Vec<CartridgeGrantRecord>,
}

struct CartridgeGrantsAt {
    grants: Vec<CartridgeGrantRecord>,
    revision: String,
}

struct CartridgeInstallRecord {
    cartridgeId: String,
    install: CartridgeInstall,
}

struct CartridgeInstalls {
    installs: Vec<CartridgeInstallRecord>,
}

struct CartridgeList {
    cartridges: Vec<CartridgeRecord>,
}

struct CartridgePublisher {
    publisher: String,
}

struct CartridgeRecord {
    docId: String,
    duplicateDocs?: Vec<String>,
    id: String,
    unreadable?: unknown,
    versions: Vec<CartridgeVersionSummary>,
}

struct CartridgeSignature {
    alg: String,
    value: String,
}

struct CartridgeVersionRecord {
    conflict?: Option<String>,
    envelope: Cartridge,
    id: String,
    revision: String,
    version: String,
}

struct CartridgeVersionSummary {
    conflict?: Option<String>,
    revision: String,
    unverified?: Option<String>,
    version: String,
}

struct CartridgesCursor {
    epoch: String,
    seq: u64,
}

struct CartridgesScope {
    namespaces?: Option<Vec<String>>,
    publish?: bool,
}

struct ClearCartridgeConfig {
    cartridgeId: String,
}

struct ComponentInstall {
    enabled: bool,
}

struct FiledGrantRequest {
    request?: Option<String>,
    state: GrantRequestState,
}

type GrantAnswer = "allow" | "onlyThisBoot" | "decline";

struct GrantBody {
    access?: Option<"Relay" | "Read" | "Write" | "Admin" | String>,
    privileged?: bool,
}

struct GrantRequestAnswer {
    state: GrantRequestState,
}

struct GrantRequestRecord {
    access: RequestedAccess,
    cartridgeId: String,
    description: String,
    filedAtMs: u64,
    id: String,
    permbind: String,
}

type GrantRequestState = "pending" | "allowed" | "onlyThisBoot" | "declined";

struct GrantRequests {
    requests: Vec<GrantRequestRecord>,
}

struct ImageResource {
    label?: Option<String>,
    purpose?: Option<String>,
    sizes?: Option<String>,
    src: org.example.daybook.defs#datumPin,
    type: String,
}

struct ImportCartridgeDocument {
    docId: String,
    read: String,
}

struct Initializer {
    key: String,
    mode: "once" | "everyStart" | String,
    target: String,
}

struct InstallCartridge {
    cartridge: org.example.daybook.defs#datumPin,
}

struct MicroContribution {
    component: String,
    description: unknown,
    schema: String,
    uses?: unknown,
}

struct MintCartridgesCapability {
    rights: Rights,
    scope: CartridgesScope,
    subject?: Option<String>,
}

struct Nodule {
    bindings?: unknown,
    initialization?: Vec<Initializer>,
    localState?: unknown,
    revisionedStores?: unknown,
    routines?: unknown,
}

struct PublishCartridgeVersion {
    envelope: Cartridge,
}

struct PublishedCartridgeVersion {
    record: CartridgeVersionRecord,
    unchanged: bool,
}

struct RemoveCartridge {
    id: String,
}

struct RemoveCartridgeVersion {
    id: String,
    version: String,
}

struct RequestCartridgeGrant {
    drawer?: Option<String>,
    permbind: String,
}

struct RequestedAccess {
    access?: "Relay" | "Read" | "Write" | "Admin",
    drawer?: Option<String>,
    host?: String,
    kind: "drawers" | "method" | "net",
    nsid?: String,
    port?: Option<u16>,
}

struct ResolveCartridgePin {
    pin: org.example.daybook.defs#datumPin,
}

struct ResolvedCartridge {
    cartridge: Cartridge,
    components: unknown,
    lexicons: unknown,
    sidecars: unknown,
}

type Rights = Vec<String>;

struct SetCartridgeEnabled {
    cartridgeId: String,
    component: "nodule" | "micro",
    enabled: bool,
}

struct SetCartridgeGrant {
    cartridgeId: String,
    grant: String,
    value?: Option<GrantBody>,
}

struct StageCartridgeVersion {
    components: unknown,
    id: String,
    lexicons: unknown,
    sidecars: unknown,
    version: String,
}

struct UninstallCartridge {
    cartridgeId: String,
}

struct WatchCartridges {
    after?: Option<CartridgesCursor>,
    holdMs?: u32,
    limit?: u32,
}
```

## Datums

```rust
// org.example.daybook.cartridge.datum, unstable
struct PermbindDatum {
    create?: Option<"required" | "optional" | String>,
    delete?: Option<"required" | "optional" | String>,
    description: String,
    nsid: Nsid,
    read?: Option<"required" | "optional" | String>,
    write?: Option<"required" | "optional" | String>,
}

// org.example.daybook.cartridge.drawers, unstable
struct PermbindDrawers {
    create?: Option<"required" | "optional" | String>,
    delete?: Option<"required" | "optional" | String>,
    description: String,
    read?: Option<"required" | "optional" | String>,
    resolution?: "configured" | "atRuntime" | String,
    write?: Option<"required" | "optional" | String>,
}

// org.example.daybook.cartridge.identity, unstable
struct CartridgeIdentity {
    id: String,
}

// org.example.daybook.cartridge, unstable
struct Cartridge {
    authority?: Option<String>,
    categories?: Vec<String>,
    components?: Map<String, org.example.daybook.defs#datumPin>,
    dependencies?: Map<String, VersionReq>,
    description?: Option<String>,
    icons?: Vec<ImageResource>,
    id: String,
    lexicons?: Map<String, org.example.daybook.defs#datumPin>,
    micro?: Option<MicroContribution>,
    name?: Option<String>,
    nodule?: Option<Nodule>,
    permbinds?: Map<String, org.example.daybook.cartridge.datum | org.example.daybook.cartridge.method | org.example.daybook.cartridge.drawers | org.example.daybook.cartridge.unstableDrawerSteward | org.example.daybook.cartridge.net | unknown>,
    screenshots?: Vec<ImageResource>,
    settings?: Vec<Nsid>,
    shortName?: Option<String>,
    sidecars?: Map<String, org.example.daybook.defs#datumPin>,
    signature?: Option<CartridgeSignature>,
    themeColor?: Option<String>,
    version: String,
}

// org.example.daybook.cartridge.method, unstable
struct PermbindMethod {
    description: String,
    minRevision?: Option<u32>,
    necessity?: "required" | "optional" | String,
    nsid: Nsid,
}

// org.example.daybook.cartridge.micro, unstable
struct MicroContribution {
    component: String,
    description: Map<String, unknown>,
    schema: String,
    uses?: Map<String, RoutineUse>,
}

// org.example.daybook.cartridge.net, unstable
struct PermbindNet {
    browser?: bool,
    description: String,
    host: String,
    methods?: Option<Vec<String>>,
    port?: Option<u16>,
}

// org.example.daybook.cartridge.unstableDrawerSteward, unstable
struct PermbindUnstableDrawerSteward {
    description: String,
}

// org.example.daybook.cartridge.wasm, unstable
struct WasmComponent {
    bytes: org.example.daybook.defs#datumPin,
    digest: Digest,
    mediaType: String,
    size: u64,
}

// org.example.daybook.cartridges.config, unstable
struct CartridgeConfigIdentity {
    cartridge: String,
}

// org.example.daybook.cartridges.grant.authority, unstable
struct AuthorityGrant {
    empty?: Option<bool>,
}

// org.example.daybook.cartridges.grant.cartridge, unstable
struct CartridgeGrant {
    access: "Relay" | "Read" | "Write" | "Admin" | String,
}

// org.example.daybook.cartridges.grant.drawer, unstable
struct DrawerGrant {
    access: "Relay" | "Read" | "Write" | "Admin" | String,
}

// org.example.daybook.cartridges.grant.method, unstable
struct MethodGrant {
    empty?: Option<bool>,
}

// org.example.daybook.cartridges.grant.net, unstable
struct NetGrant {
    empty?: Option<bool>,
}

// org.example.daybook.cartridges.grant.unstableDrawerSteward, unstable
struct UnstableDrawerStewardGrant {
    empty?: Option<bool>,
}

// org.example.daybook.cartridges.install, unstable
struct CartridgeInstall {
    cartridge: org.example.daybook.defs#datumPin,
    configDoc: String,
    micro?: Option<ComponentInstall>,
    nodule?: Option<ComponentInstall>,
}

// org.example.daybook.componentExport, unstable
struct ComponentExport {
    component: String,
    export: String,
}

// org.example.daybook.nodule, unstable
struct Nodule {
    bindings?: Map<String, unknown>,
    initialization?: Vec<Initializer>,
    localState?: Map<String, LocalState>,
    revisionedStores?: Map<String, RevisionedStore>,
    routines?: Map<String, Routine>,
}

struct CartridgeSignature {
    alg: String,
    value: String,
}

struct ComponentInstall {
    enabled: bool,
}

type Digest = String;

struct ImageResource {
    label?: Option<String>,
    purpose?: Option<String>,
    sizes?: Option<String>,
    src: org.example.daybook.defs#datumPin,
    type: String,
}

struct Initializer {
    key: String,
    mode: "once" | "everyStart" | String,
    target: Nsid,
}

struct LocalState {
    kind: "sqlite" | String,
}

type Nsid = String;

struct RevisionedStore {
    entry: Nsid,
    mode: "frontier" | "log" | String,
    selector: Nsid,
    source?: Option<Nsid>,
}

struct Routine {
    impl: org.example.daybook.componentExport | unknown,
    implements: Nsid,
    uses?: Map<String, RoutineUse>,
}

struct RoutineUse {
    create?: bool,
    delete?: bool,
    read?: bool,
    write?: bool,
}

type VersionReq = String;
```

## big_cartridges_core

```rust
pub use request::Necessity;
pub use request::Resolution;

#[cfg(any(test, feature = "test-support"))]
macro_rules! example_cartridge {
    ($name:literal);
}

#[cfg(any(test, feature = "test-support"))]
macro_rules! example_namespace {
    ();
}

pub const AUTHORITY: &str = "org.example.daybook";
pub const CLAY_MICRO_MANIFEST_SCHEMA: &str = "org.example.clay.micro.manifestV2";

#[macros::datum(authority = AUTHORITY)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cartridge {
    pub id: CartridgeId,
    pub version: Version,
    pub authority: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub short_name: Option<String>,
    pub categories: Vec<String>,
    pub theme_color: Option<String>,
    pub icons: Vec<ImageResource>,
    pub screenshots: Vec<ImageResource>,
    pub dependencies: BTreeMap<CartridgeId, VersionReq>,
    pub lexicons: BTreeMap<Nsid, DatumPin>,
    pub sidecars: BTreeMap<Nsid, DatumPin>,
    pub components: BTreeMap<String, DatumPin>,
    pub permbinds: BTreeMap<String, Permbind>,
    pub settings: BTreeSet<Nsid>,
    pub nodule: Option<Nodule>,
    pub micro: Option<MicroContribution>,
    pub signature: Option<signature::CartridgeSignature>,
    pub extra: Extra,
}
impl Cartridge {
    pub fn new(id: CartridgeId, version: Version) -> Self;
    pub fn revision(&self) -> Revision;
    pub fn validate(&self) -> Result<(), CartridgeError>;
    pub fn nodule(&self) -> Option<&Nodule>;
    pub fn micro(&self) -> Option<&MicroContribution>;
    pub fn component(&self, key: &str) -> Option<&DatumPin>;
    pub fn signing_message(&self) -> Vec<u8>;
    pub fn sign_with(&mut self, sign: impl FnOnce(&[u8]) -> [u8; 64]);
    pub fn verify_signature(&self) -> Result<(), SignatureError>;
}

#[derive(Debug, thiserror::Error)]
pub enum CartridgeError {
    Invalid { path: String, reason: String },
    Conflict {
        id: CartridgeId,
        version: Box<Version>,
        existing: Revision,
        incoming: Revision,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CartridgeId {
    pub namespace: String,
    pub name: String,
}
impl CartridgeId {
    pub fn new(namespace: &str, name: &str) -> Result<Self, InvalidCartridgeId>;
}
impl FromStr for CartridgeId;
impl fmt::Display for CartridgeId;

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Component {
    Wasm(WasmComponent),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum(authority = AUTHORITY, name = "componentExport")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ComponentExport {
    pub component: String,
    pub export: String,
    pub extra: Extra,
}

#[macros::datum(authority = AUTHORITY, name = "imageResource")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImageResource {
    pub src: DatumPin,
    pub sizes: Option<String>,
    pub media_type: String,
    pub purpose: Option<String>,
    pub label: Option<String>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Initializer {
    pub key: String,
    pub target: Nsid,
    pub mode: RunMode,
    pub extra: Extra,
}

#[derive(Debug, thiserror::Error)]
pub struct InvalidCartridgeId(pub String);

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LocalState {
    pub kind: StateKind,
    pub extra: Extra,
}

#[macros::datum(authority = Cartridge::ID, name = "micro")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MicroContribution {
    pub component: String,
    pub schema: String,
    pub description: IndexMap<String, serde_json::Value>,
    pub uses: BTreeMap<String, RoutineUse>,
    pub extra: Extra,
}

#[macros::datum(authority = AUTHORITY, name = "nodule")]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Nodule {
    pub routines: BTreeMap<String, Routine>,
    pub revisioned_stores: BTreeMap<String, RevisionedStore>,
    pub local_state: BTreeMap<String, LocalState>,
    pub initialization: Vec<Initializer>,
    pub bindings: IndexMap<String, serde_json::Value>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum Permbind {
    Datum(PermbindDatum),
    Method(PermbindMethod),
    Drawers(PermbindDrawers),
    UnstableDrawerSteward(PermbindUnstableDrawerSteward),
    Net(PermbindNet),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "datum")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermbindDatum {
    pub nsid: Nsid,
    pub description: String,
    pub read: Option<Necessity>,
    pub write: Option<Necessity>,
    pub create: Option<Necessity>,
    pub delete: Option<Necessity>,
    pub extra: Extra,
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "drawers")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermbindDrawers {
    pub description: String,
    pub resolution: Resolution,
    pub read: Option<Necessity>,
    pub write: Option<Necessity>,
    pub create: Option<Necessity>,
    pub delete: Option<Necessity>,
    pub extra: Extra,
}
impl PermbindDrawers {
    pub fn declared_access(&self) -> Option<DrawerAccess>;
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "method")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermbindMethod {
    pub nsid: Nsid,
    pub description: String,
    pub necessity: Necessity,
    pub min_revision: Option<u32>,
    pub extra: Extra,
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "net")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermbindNet {
    pub host: String,
    pub port: Option<u16>,
    pub methods: Option<Vec<String>>,
    pub browser: bool,
    pub description: String,
    pub extra: Extra,
}
impl PermbindNet {
    pub const BROWSER_FORBIDDEN_METHODS: [&'static str; 3] = _;
    pub fn target(&self) -> Result<NetTarget, InvalidNetTarget>;
    pub fn allows_method(&self, method: &str) -> bool;
    pub fn browser_allows_method(method: &str) -> bool;
}

#[macros::datum(authority = PERMBIND_AUTHORITY, name = "unstableDrawerSteward")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PermbindUnstableDrawerSteward {
    pub description: String,
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResolvedCartridge {
    pub cartridge: Cartridge,
    pub lexicons: BTreeMap<Nsid, IndexMap<String, serde_json::Value>>,
    pub sidecars: BTreeMap<Nsid, IndexMap<String, serde_json::Value>>,
    pub components: BTreeMap<String, Component>,
}
impl ResolvedCartridge {
    pub fn new(
        cartridge: Cartridge,
        lexicons: BTreeMap<Nsid, IndexMap<String, serde_json::Value>>,
        sidecars: BTreeMap<Nsid, IndexMap<String, serde_json::Value>>,
        components: BTreeMap<String, Component>,
    ) -> Self;
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RevisionedStore {
    pub selector: Nsid,
    pub entry: Nsid,
    pub mode: StoreMode,
    pub source: Option<Nsid>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Routine {
    pub r#impl: RoutineImpl,
    pub implements: Nsid,
    pub uses: BTreeMap<String, RoutineUse>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineImpl {
    ComponentExport(ComponentExport),
    #[datum(other)]
    Unknown(big_cabinet_core::datum::UnknownMember),
}

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct RoutineUse {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub delete: bool,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RunMode {
    Once,
    EveryStart,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StateKind {
    Sqlite,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StoreMode {
    Frontier,
    Log,
    #[datum(other)]
    Unknown(String),
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Version(pub semver::Version);
impl FromStr for Version;
impl fmt::Display for Version;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct VersionReq(pub semver::VersionReq);
impl FromStr for VersionReq;
impl fmt::Display for VersionReq;

#[macros::datum(authority = COMPONENT_AUTHORITY, name = "wasm")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WasmComponent {
    pub bytes: DatumPin,
    pub digest: Digest,
    pub size: u64,
    pub media_type: String,
    pub extra: Extra,
}
```

## big_cartridges_core::catalog

```rust
#[derive(Debug, Default)]
pub struct Catalog { /* private fields */ }
impl Catalog {
    pub fn new() -> Self;
    pub fn import(&mut self, cartridge: Cartridge) -> Result<Revision, CartridgeError>;
    pub fn cartridge(&self, revision: &Revision) -> Option<&Cartridge>;
    pub fn resolve(
        &self,
        id: &CartridgeId,
        requirement: &VersionReq,
    ) -> Option<&Cartridge>;
}
```

## big_cartridges_core::config

```rust
pub const CONFIG_AUTHORITY: &str = "org.example.daybook.cartridges";

#[macros::datum(authority = GRANT_AUTHORITY, name = "authority")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuthorityGrant {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[macros::datum(authority = CONFIG_AUTHORITY, name = "config")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeConfigIdentity {
    pub cartridge: CartridgeId,
    pub extra: Extra,
}

#[macros::datum(authority = GRANT_AUTHORITY, name = "cartridge")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeGrant {
    pub access: EntryAccess,
    pub extra: Extra,
}

#[macros::datum(authority = CONFIG_AUTHORITY, name = "install")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeInstall {
    pub cartridge: DatumPin,
    pub config_doc: DocId,
    pub nodule: Option<ComponentInstall>,
    pub micro: Option<ComponentInstall>,
    pub extra: Extra,
}
impl CartridgeInstall {
    pub fn component(&self, component: Component) -> Option<&ComponentInstall>;
    pub fn component_mut(
        &mut self,
        component: Component,
    ) -> &mut Option<ComponentInstall>;
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub enum Component {
    Nodule,
    Micro,
}
impl fmt::Display for Component;

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComponentInstall {
    pub enabled: bool,
    pub extra: Extra,
}
impl ComponentInstall {
    pub fn new(enabled: bool) -> Self;
}

#[macros::datum(authority = GRANT_AUTHORITY, name = "drawer")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrawerGrant {
    pub access: EntryAccess,
    pub extra: Extra,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantBody {
    pub access: Option<EntryAccess>,
    pub privileged: bool,
}
impl GrantBody {
    pub fn access(access: EntryAccess) -> Self;
    pub fn present() -> Self;
    pub fn privileged() -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantKey {
    Drawer(DrawerId),
    Cartridge(CartridgeId),
    Net(NetTarget),
    Method(String),
    Authority(String),
    UnstableDrawerSteward,
}
impl GrantKey {
    pub const fn tag(&self) -> &'static str;
    pub fn datum_key(&self) -> DatumKey;
    pub fn from_datum_key(key: &DatumKey) -> Option<Self>;
    pub fn accepts(&self, body: &GrantBody) -> bool;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for GrantKey;
impl FromStr for GrantKey;
impl Serialize for GrantKey;
impl fmt::Display for GrantKey;
impl<'de> Deserialize<'de> for GrantKey;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct InvalidGrantKey(pub String);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct InvalidNetTarget(pub String);

#[macros::datum(authority = GRANT_AUTHORITY, name = "method")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MethodGrant {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[macros::datum(authority = GRANT_AUTHORITY, name = "net")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetGrant {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NetTarget { /* private fields */ }
impl NetTarget {
    pub const HOST_LOOPBACK: &'static str = "host.daybook.internal";
    pub fn new(host: &str, port: Option<u16>) -> Result<Self, InvalidNetTarget>;
    pub fn host(&self) -> &str;
    pub fn port(&self) -> Option<u16>;
    pub fn names_this_machine_or_lan(&self) -> bool;
    pub fn reaches(&self, host: &str, port: u16) -> bool;
    pub fn covers(&self, other: &Self) -> bool;
}
impl FromStr for NetTarget;
impl fmt::Display for NetTarget;

#[macros::datum(authority = GRANT_AUTHORITY, name = "unstableDrawerSteward")]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnstableDrawerStewardGrant {
    pub empty: Option<bool>,
    pub extra: Extra,
}

#[cfg(feature = "schemars")]
pub fn config_declarations() -> Vec<big_cabinet_core::datum::Declaration>;
pub fn config_identity_key() -> DatumKey;
pub fn install_key(cartridge_id: &CartridgeId) -> DatumKey;
```

## big_cartridges_core::protocol

```rust
pub const AWAIT_MAX_HOLD_MS: u32 = 15_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerCartridgeGrantRequest {
    pub request: Uuid7,
    pub answer: GrantAnswer,
    pub drawer: Option<DrawerId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitCartridgeGrantRequest {
    pub request: Uuid7,
    pub hold_ms: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitCartridgeGrants {
    pub cartridge_id: CartridgeId,
    pub since: Option<String>,
    pub hold_ms: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeChange {
    pub seq: u64,
    pub cartridge_id: CartridgeId,
    pub removed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeChanges {
    pub changes: Vec<CartridgeChange>,
    pub through: CartridgesCursor,
    pub caught_up: bool,
    pub reset: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeGrantRecord {
    pub cartridge_id: CartridgeId,
    pub grant: GrantKey,
    pub value: GrantBody,
    pub this_boot: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeGrants {
    pub grants: Vec<CartridgeGrantRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeGrantsAt {
    pub grants: Vec<CartridgeGrantRecord>,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeInstallRecord {
    pub cartridge_id: CartridgeId,
    pub install: CartridgeInstall,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeInstalls {
    pub installs: Vec<CartridgeInstallRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeList {
    pub cartridges: Vec<CartridgeRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgePublisher {
    pub publisher: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeRecord {
    pub id: CartridgeId,
    pub doc_id: DocId,
    pub versions: Vec<CartridgeVersionSummary>,
    pub unreadable: BTreeMap<String, String>,
    pub duplicate_docs: Vec<DocId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CartridgeVersionRecord {
    pub id: CartridgeId,
    pub version: Version,
    pub revision: Revision,
    pub envelope: Cartridge,
    pub conflict: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgeVersionSummary {
    pub version: Version,
    pub revision: Revision,
    pub conflict: Option<String>,
    pub unverified: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgesCursor {
    pub epoch: Uuid7,
    pub seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum CartridgesError {
    Context(ContextError),
    Denied,
    Authority(AuthorityServiceError),
    AuthorityUnavailable(String),
    Storage(String),
    Rejected(String),
    AlreadyPublished { id: CartridgeId, version: Box<Version> },
    PinnedDatumUnreadable {
        id: CartridgeId,
        version: Box<Version>,
        key: String,
        reason: String,
    },
    PinnedDocumentMismatch {
        id: CartridgeId,
        version: Box<Version>,
        key: String,
        actual: DocId,
        expected: DocId,
    },
    PinnedDatumInvalid {
        id: CartridgeId,
        version: Box<Version>,
        key: String,
        reason: String,
    },
    PinnedEnvelopeUnreadable { version: Box<Version>, reason: String },
    PinnedRevisionMismatch { id: CartridgeId, version: Box<Version>, reason: String },
    VersionExists {
        id: CartridgeId,
        version: Box<Version>,
        existing: Revision,
        incoming: Revision,
    },
    Signature(SignatureError),
    UnsignedForeignNamespace { namespace: String },
    Downgrade { id: CartridgeId, version: Box<Version>, newest: Box<Version> },
    NamespaceNotPermitted { namespace: String },
    Unverified { id: CartridgeId, version: Box<Version>, reason: String },
    ArtifactUnavailable { id: CartridgeId, artifact: String },
    UnknownCartridge(CartridgeId),
    UnknownVersion { id: CartridgeId, version: Box<Version> },
    CoreCartridge(CartridgeId),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CartridgesScope {
    pub publish: bool,
    pub namespaces: Option<BTreeSet<String>>,
}
impl CartridgesScope {
    pub fn covers(&self, other: &Self) -> bool;
    pub fn may_publish_under(&self, namespace: &str) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClearCartridgeConfig {
    pub cartridge_id: CartridgeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FiledGrantRequest {
    pub request: Option<Uuid7>,
    pub state: GrantRequestState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetCartridge {
    pub id: CartridgeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetCartridgeVersion {
    pub id: CartridgeId,
    pub version: Version,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetPublisher {}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GrantAnswer {
    Allow,
    OnlyThisBoot,
    Decline,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantRequestAnswer {
    pub state: GrantRequestState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantRequestRecord {
    pub id: Uuid7,
    pub cartridge_id: CartridgeId,
    pub permbind: String,
    pub description: String,
    pub access: RequestedAccess,
    pub filed_at_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GrantRequestState {
    Pending,
    Allowed,
    OnlyThisBoot,
    Declined,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GrantRequests {
    pub requests: Vec<GrantRequestRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportCartridgeDocument {
    pub doc_id: DocId,
    pub read: CapId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallCartridge {
    pub cartridge: DatumPin,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListCartridgeGrantRequests {}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListCartridgeGrants {
    pub cartridge_id: Option<CartridgeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListCartridgeInstalls {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListCartridges {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintCartridgesCapability {
    pub scope: CartridgesScope,
    pub rights: Rights,
    pub subject: Option<Uuid7>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObserveCartridgeInstalls {}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublishCartridgeVersion {
    pub envelope: Cartridge,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublishedCartridgeVersion {
    pub record: CartridgeVersionRecord,
    pub unchanged: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveCartridge {
    pub id: CartridgeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoveCartridgeVersion {
    pub id: CartridgeId,
    pub version: Version,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestCartridgeGrant {
    pub permbind: String,
    pub drawer: Option<DrawerId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestedAccess {
    Drawers { access: DrawerAccess, drawer: Option<DrawerId> },
    Method { nsid: String },
    Net { host: String, port: Option<u16> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveCartridgePin {
    pub pin: DatumPin,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolveCartridgeVersion {
    pub id: CartridgeId,
    pub version: Version,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCartridgeEnabled {
    pub cartridge_id: CartridgeId,
    pub component: Component,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetCartridgeGrant {
    pub cartridge_id: CartridgeId,
    pub grant: GrantKey,
    pub value: Option<GrantBody>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StageCartridgeVersion {
    pub id: CartridgeId,
    pub version: Version,
    pub lexicons: BTreeMap<Nsid, IndexMap<String, Value>>,
    pub sidecars: BTreeMap<Nsid, IndexMap<String, Value>>,
    pub components: BTreeMap<String, Component>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UninstallCartridge {
    pub cartridge_id: CartridgeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchCartridges {
    pub after: Option<CartridgesCursor>,
    pub limit: u32,
    pub hold_ms: u32,
}
```

## big_cartridges_core::registry

```rust
pub const ARTIFACT_SLOT_PREFIX: &str = "cartridge.artifact/";
pub const COMPONENT_TAG: &str = "org.example.daybook.cartridge.component";
pub const LEXICON_TAG: &str = "com.atproto.lexicon.schema";
pub const SIDECAR_TAG: &str = "org.example.daybook.lexicon.sidecar";

#[macros::datum(authority = Cartridge::ID, name = "identity")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CartridgeIdentity {
    pub id: CartridgeId,
    pub extra: Extra,
}

#[cfg(feature = "schemars")]
pub fn registry_universe() -> big_cabinet_core::datum::Universe;
pub fn artifact_key(version: &Version, artifact: &str) -> DatumKey;
pub fn artifact_slot_version(key: &DatumKey) -> Option<String>;
pub fn component_key(version: &Version, key: &str) -> DatumKey;
pub fn identity_key() -> DatumKey;
pub fn lexicon_key(version: &Version, nsid: &Nsid) -> DatumKey;
pub fn sidecar_key(version: &Version, nsid: &Nsid) -> DatumKey;
pub fn version_key(version: &Version) -> DatumKey;
pub fn version_pin(
    doc_id: DocId,
    version: &Version,
    heads: impl IntoIterator<Item = ChangeHash>,
) -> DatumPin;
```

## big_cartridges_core::request

```rust
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum Necessity {
    Required,
    Optional,
    #[datum(other)]
    Unknown(String),
}
impl Necessity {
    pub fn is_required(&self) -> bool;
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Default)]
pub enum Resolution {
    Configured,
    AtRuntime,
    #[datum(other)]
    Unknown(String),
}
```

## big_cartridges_core::signature

```rust
pub const ED25519: &str = "ed25519";
pub const SIGNING_DOMAIN: &[u8] = b"org.example.daybook.cartridge.signature.v1\0";

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CartridgeSignature {
    pub alg: String,
    pub value: String,
    pub extra: Extra,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum SignatureError {
    Missing,
    UnsupportedMethod(String),
    UnsupportedKey(String),
    UnsupportedAlgorithm(String),
    Malformed(String),
    Invalid(String),
}

pub fn did_key(public_key: &[u8; 32]) -> String;
```

## big_cartridges_core::test_support

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub const EXAMPLE_NAMESPACE: &str = _;
pub const EXAMPLE_SEED: [u8; 32] = _;

#[derive(Debug, Clone, PartialEq)]
pub struct FixtureCartridge {
    pub resolved: ResolvedCartridge,
    pub blobs: BTreeMap<Digest, Vec<u8>>,
}
impl FixtureCartridge {
    pub fn new(cartridge: Cartridge) -> Self;
    pub fn with_lexicon(
        &mut self,
        file: IndexMap<String, serde_json::Value>,
    ) -> &mut Self;
    pub fn with_sidecar(
        &mut self,
        nsid: &str,
        document: IndexMap<String, serde_json::Value>,
    ) -> &mut Self;
    pub fn with_wasm(&mut self, key: &str, bytes: &[u8]) -> &mut Self;
    pub fn stage_request(&self) -> protocol::StageCartridgeVersion;
    pub fn staged(&self, staged: Cartridge) -> Cartridge;
    pub fn publishable(&self, staged: Cartridge) -> Cartridge;
    pub fn with_wasm_digest(
        &mut self,
        key: &str,
        digest: Digest,
        size: u64,
    ) -> &mut Self;
}
impl std::ops::Deref for FixtureCartridge;
impl std::ops::DerefMut for FixtureCartridge;

pub fn cartridge_id(name: &str) -> CartridgeId;
pub fn sign_as_example(cartridge: Cartridge) -> Cartridge;
pub fn sign_with_seed(mut cartridge: Cartridge, seed: &[u8; 32]) -> Cartridge;
```
