# Public API of `big_nodule_core`

Written by `cargo x guardrails api --package big_nodule_core --bless`.

External crates in signatures: `indexmap`, `serde_json`.

## Methods

```rust
// Errors: Denied, Authority, AuthorityUnavailable, Storage, Rejected, UnknownCartridge, CoreCartridge
procedure org.example.daybook.nodules.confirmNoduleResolution(ConfirmNoduleResolution) -> NoduleRecord; // unstable
query org.example.daybook.nodules.getNodule(cartridgeId: String) -> NoduleRecord; // unstable
query org.example.daybook.nodules.listNodules() -> NoduleList; // unstable
procedure org.example.daybook.nodules.mintNoduleCapability(MintNoduleCapability) -> Capability; // unstable
procedure org.example.daybook.nodules.setMethodRoute(SetMethodRoute) -> (); // unstable
procedure org.example.daybook.nodules.setNoduleDevTakeover(SetNoduleDevTakeover) -> NoduleRecord; // unstable

struct Capability {
    capabilityId: String,
    issuerId: String,
    object: String,
    rights: Rights,
    subject?: Option<String>,
}

struct ConfirmNoduleResolution {
    binding: String,
    cartridgeId: String,
}

struct DispatchScope {
    authorities?: Vec<String>,
    operations?: Vec<String>,
    privileged?: Vec<String>,
}

struct FilledBy {
    cartridgeId: String,
    version: String,
}

struct MintNoduleCapability {
    rights: Rights,
    scope: NoduleScope,
}

struct NoduleActor {
    actorId: String,
    publicKey: String,
    url: String,
}

struct NoduleInitStatus {
    attempts: u32,
    error?: Option<String>,
}

struct NoduleList {
    nodules: Vec<NoduleRecord>,
}

struct NoduleMethodGrantStatus {
    desired: DispatchScope,
    error?: Option<String>,
    granted: bool,
    unrequested?: DispatchScope,
}

struct NoduleRecord {
    actor?: Option<NoduleActor>,
    appliedHeads?: Option<Vec<String>>,
    artifacts?: unknown,
    cartridgeId: String,
    drawers?: unknown,
    enabled: bool,
    error?: Option<String>,
    filledBy?: Option<FilledBy>,
    init?: Option<NoduleInitStatus>,
    methods?: Option<NoduleMethodGrantStatus>,
    observedHeads?: Vec<String>,
    readiness: Readiness,
    requests?: unknown,
    revision?: Option<String>,
    version?: Option<String>,
}

struct NoduleScope {
    admit?: bool,
    cartridges?: Vec<String>,
}

type Readiness = "ready" | "refused" | "disabled" | "artifactsUnavailable" | "executorUnavailable" | "needsConfiguration" | "providerMissing" | "initializing" | "initFailed";

type Rights = Vec<String>;

struct SetMethodRoute {
    pattern: String,
    provider?: Option<String>,
}

struct SetNoduleDevTakeover {
    by?: Option<String>,
    cartridgeId: String,
}
```

## Datums

```rust
// org.example.daybook.dispatch.route, unstable
struct MethodRoute {
    provider: String,
}

// org.example.daybook.nodule.devTakeover, unstable
struct NoduleDevTakeover {
    by: String,
}
```

## big_nodule_core

```rust
pub const AUTHORITY: &str = "org.example.daybook";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Admitted {
    pub operations: BTreeMap<String, Option<OperationKind>>,
    pub authority: Option<String>,
    pub artifacts: BTreeSet<String>,
}

pub trait NoduleAdmission {
    fn operation_requests(&self) -> Vec<Request>;
    fn provider_requests(&self) -> Vec<Request>;
    fn bind_operations(&self, grants: &DispatchScope) -> (DispatchScope, DispatchScope);
    fn unmet_requests(&self, granted: &DispatchScope) -> Vec<Request>;
    fn missing_providers(
        &self,
        statuses: &BTreeMap<String, providers::RequestStatus>,
    ) -> Vec<Request>;
    fn lexicon_revision(&self, nsid: &str) -> Option<u32>;
    fn datum_lexicons(&self) -> Box<dyn Iterator<Item = &IndexMap<String, Value>> + '_>;
    fn registrable_datums(&self, authority: Option<&str>) -> RegistrableDatums<'_>;
    fn admit(&self, authority: Option<&str>) -> Result<Admitted>;
    fn settings_kinds(&self) -> DatumKinds;
}

#[derive(Debug, thiserror::Error)]
pub enum NoduleError {
    Invalid { path: String, reason: String },
}
impl From<GrammarError> for NoduleError;

#[derive(Debug, Default)]
pub struct RegistrableDatums<'a> {
    pub held: Vec<
        (&'a str, &'a IndexMap<String, Value>, Option<&'a IndexMap<String, Value>>),
    >,
    pub carried: Vec<&'a IndexMap<String, Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub binding: String,
    pub contract: String,
    pub access: Option<String>,
    pub necessity: big_cartridges_core::Necessity,
    pub resolution: big_cartridges_core::Resolution,
    pub min_revision: Option<u32>,
}
impl Request {
    pub fn is_operation_call(&self) -> bool;
}

pub fn actor_segment(name: &str, id: &str) -> String;

impl NoduleAdmission for ResolvedCartridge;
```

## big_nodule_core::config

```rust
#[derive(Debug, Clone, PartialEq)]
pub enum Admission {
    Admitted {
        version: Version,
        revision: Revision,
        resolved: ResolvedCartridge,
        nodule: Nodule,
        admitted: crate::Admitted,
        artifacts: BTreeMap<
            String,
            (crate::inventory::Artifact, crate::inventory::ArtifactState),
        >,
    },
    Refused { version: Option<Version>, revision: Option<Revision>, reason: String },
}
impl Admission {
    pub fn of(resolved: &ResolvedCartridge) -> Self;
    pub fn version(&self) -> Option<&Version>;
    pub fn revision(&self) -> Option<Revision>;
}

#[derive(Default)]
pub struct AdmissionCache { /* private fields */ }
impl AdmissionCache {
    pub fn new() -> Self;
    pub fn needs_read(&self, cartridge_id: &CartridgeId, pin: &DatumPin) -> bool;
    pub fn insert(
        &self,
        cartridge_id: &CartridgeId,
        pin: DatumPin,
        admission: Admission,
        settled: bool,
    ) -> Displaced;
    pub fn restore(&self, cartridge_id: &CartridgeId, displaced: Displaced);
    pub fn admission(
        &self,
        cartridge_id: &CartridgeId,
        install: &CartridgeInstall,
    ) -> Arc<Admission>;
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct CartridgeConfig { /* private fields */ }
impl CartridgeConfig {
    pub fn identity(&self) -> &DatumSlot<CartridgeConfigIdentity>;
    pub fn attach_boot_grants(&mut self, grants: BTreeMap<GrantKey, GrantBody>);
    pub fn grants(&self) -> impl Iterator<Item = (&GrantKey, &DatumSlot<GrantBody>)>;
    pub fn set_grant(
        &mut self,
        grant: GrantKey,
        value: Option<GrantBody>,
    ) -> Result<(), InventoryError>;
    pub fn clear(&mut self);
    pub fn resolve_grants(&self) -> Result<ResolvedGrants, String>;
}
impl DatumStore for CartridgeConfig;

#[derive(Debug, Clone, PartialEq, Default)]
pub enum DatumSlot<T> {
    Absent,
    Accepted { value: T, raw: Option<Value> },
    Invalid { raw: Option<Value>, reason: String },
}
impl<T> DatumSlot<T> {
    pub fn is_absent(&self) -> bool;
    pub fn accepted(&self) -> Option<&T>;
}

pub struct Displaced(_);

#[macros::datum(authority = "org.example.daybook.dispatch", name = "route")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MethodRoute {
    pub provider: String,
    pub extra: Extra,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct NoduleConfig { /* private fields */ }
impl NoduleConfig {
    pub fn new() -> Self;
    pub fn entry(&self, cartridge_id: &CartridgeId) -> Option<&NoduleEntry>;
    pub fn entries(&self) -> &BTreeMap<CartridgeId, NoduleEntry>;
    pub fn carried_keys(&self) -> &BTreeMap<DatumKey, DatumRead>;
    pub fn remove_carried_key(&mut self, key: &DatumKey) -> bool;
    pub fn attach_cartridge_docs(
        &mut self,
        docs: BTreeMap<CartridgeId, CartridgeConfig>,
    );
    pub fn cartridge_docs(&self) -> &BTreeMap<CartridgeId, CartridgeConfig>;
    pub fn config_docs(&self) -> BTreeMap<CartridgeId, DocId>;
    pub fn installs(&self) -> Vec<CartridgeInstallRecord>;
    pub fn install(
        &mut self,
        cache: &AdmissionCache,
        resolved: &ResolvedCartridge,
        pin: DatumPin,
        config_doc: DocId,
    ) -> Result<(), InventoryError>;
    pub fn set_enabled(
        &mut self,
        cache: &AdmissionCache,
        cartridge_id: &CartridgeId,
        component: Component,
        enabled: bool,
    ) -> Result<(), InventoryError>;
    pub fn refuse_dev_takeover(&mut self);
    pub fn routes(&self) -> (BTreeMap<String, Route>, Vec<String>);
    pub fn set_route(
        &mut self,
        pattern: &str,
        provider: Option<String>,
    ) -> std::result::Result<(), InventoryError>;
    pub fn set_dev_takeover(
        &mut self,
        cache: &AdmissionCache,
        cartridge_id: &CartridgeId,
        by: Option<CartridgeId>,
    ) -> Result<(), InventoryError>;
    pub fn uninstall(
        &mut self,
        cartridge_id: &CartridgeId,
    ) -> Result<(), InventoryError>;
    pub fn resolve(
        &self,
        cache: &AdmissionCache,
    ) -> BTreeMap<CartridgeId, NoduleResolution>;
}
impl DatumStore for NoduleConfig;

#[macros::datum(authority = Nodule::ID, name = "devTakeover")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleDevTakeover {
    pub by: CartridgeId,
    pub extra: Extra,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct NoduleEntry {
    pub install: DatumSlot<CartridgeInstall>,
    pub dev_takeover: DatumSlot<NoduleDevTakeover>,
    pub artifacts: BTreeMap<String, DatumSlot<Blob>>,
}
impl NoduleEntry {
    pub fn is_empty(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq)]
pub enum NoduleResolution {
    Admitted {
        installed: InstalledNodule,
        desired_grants: BTreeMap<DrawerId, DrawerAccess>,
        desired_drawer_steward: bool,
        desired_operations: DispatchScope,
        desired_nets: BTreeSet<NetTarget>,
    },
    Refused {
        cartridge_id: CartridgeId,
        version: Option<Version>,
        revision: Option<Revision>,
        enabled: bool,
        reason: String,
    },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResolvedGrants {
    pub drawers: BTreeMap<DrawerId, DrawerAccess>,
    pub drawer_steward: bool,
    pub cartridges: BTreeMap<CartridgeId, DrawerAccess>,
    pub nets: BTreeSet<NetTarget>,
    pub operations: DispatchScope,
}
impl ResolvedGrants {
    pub fn from_grants<'a>(
        grants: impl IntoIterator<Item = (&'a GrantKey, &'a GrantBody)>,
    ) -> Result<Self, String>;
}

#[cfg(feature = "schemars")]
pub fn config_universe() -> big_cabinet_core::datum::Universe;
pub fn artifact_key(cartridge_id: &CartridgeId, artifact: &str) -> DatumKey;
pub fn dev_takeover_key(cartridge_id: &CartridgeId) -> DatumKey;
pub fn route_key(pattern: &str) -> DatumKey;

impl From<InventoryError> for StoreError;
```

## big_nodule_core::inventory

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    pub digest: big_cartridges_core::Digest,
    pub size: Option<u64>,
    pub media_type: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArtifactState {
    Unavailable,
    Available,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FilledBy {
    pub cartridge_id: CartridgeId,
    pub version: Version,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstalledNodule {
    pub cartridge_id: CartridgeId,
    pub config_doc: DocId,
    pub version: Version,
    pub revision: Revision,
    pub resolved: ResolvedCartridge,
    pub nodule: Nodule,
    pub admitted: Admitted,
    pub artifacts: BTreeMap<String, (Artifact, ArtifactState)>,
    pub enabled: bool,
    pub filled_by: Option<FilledBy>,
}
impl InstalledNodule {
    pub fn artifact_states(&self) -> BTreeMap<String, ArtifactState>;
    pub fn readiness(&self) -> Readiness;
    pub fn routine_scopes(
        &self,
        desired_grants: &BTreeMap<DrawerId, DrawerAccess>,
        drawer_steward: bool,
        effective_operations: &DispatchScope,
        builtin_handle_need: impl Fn(&str) -> Option<HandleNeed>,
    ) -> BTreeMap<String, RoutineScopes>;
}

#[derive(Debug, thiserror::Error)]
pub enum InventoryError {
    Cartridge(CartridgeError),
    Nodule(NoduleError),
    MissingContribution(CartridgeId),
    UnsupportedSchema { id: CartridgeId, schema: String },
    InvalidContribution { id: CartridgeId, reason: String },
    MissingArtifact { id: CartridgeId, artifact: String },
    ArtifactSizeRequired { id: CartridgeId, artifact: String },
    AuthorityConflict {
        id: CartridgeId,
        authority: String,
        existing_cartridge: Box<CartridgeId>,
        existing_authority: String,
    },
    LexiconConflict { id: CartridgeId, nsid: String, other: Box<CartridgeId> },
    InvalidDevTakeover { id: CartridgeId, reason: String },
    InvalidRoute { pattern: String, reason: String },
    UnknownCartridge(CartridgeId),
    NothingToInstall(CartridgeId),
    InvalidGrant { grant: String, reason: String },
    NoComponent { id: CartridgeId, component: Component, action: &'static str },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct RoutineScopes {
    pub dispatch: Option<DispatchScope>,
    pub docs: Option<DocScope>,
    pub drawers: Option<HostScope>,
    pub blobs: Option<big_blobs_core::protocol::BlobsScope>,
}
impl RoutineScopes {
    pub fn lower(
        resolved: &ResolvedCartridge,
        config_doc: &DocId,
        uses: &BTreeMap<String, RoutineUse>,
        desired_grants: &BTreeMap<DrawerId, DrawerAccess>,
        drawer_steward: bool,
        effective_operations: &DispatchScope,
        builtin_handle_need: &impl Fn(&str) -> Option<HandleNeed>,
    ) -> Self;
}
```

## big_nodule_core::protocol

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfirmNoduleResolution {
    pub cartridge_id: CartridgeId,
    pub binding: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetNodule {
    pub cartridge_id: CartridgeId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListNodules {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MintNoduleCapability {
    pub scope: NoduleScope,
    pub rights: Rights,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleActor {
    pub actor_id: Uuid7,
    pub url: String,
    pub public_key: MultibaseKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleGrantStatus {
    pub desired: DrawerAccess,
    pub granted: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleInitStatus {
    pub attempts: u32,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NoduleList {
    pub nodules: Vec<NoduleRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleMethodGrantStatus {
    pub desired: DispatchScope,
    pub unrequested: DispatchScope,
    pub granted: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NoduleRecord {
    pub cartridge_id: CartridgeId,
    pub version: Option<Version>,
    pub revision: Option<Revision>,
    pub actor: Option<NoduleActor>,
    pub filled_by: Option<FilledBy>,
    pub enabled: bool,
    pub readiness: Readiness,
    pub artifacts: BTreeMap<String, ArtifactState>,
    pub drawers: BTreeMap<DrawerId, NoduleGrantStatus>,
    pub methods: Option<NoduleMethodGrantStatus>,
    pub requests: BTreeMap<String, RequestStatus>,
    pub init: Option<NoduleInitStatus>,
    pub observed_heads: Vec<ChangeHash>,
    pub applied_heads: Option<Vec<ChangeHash>>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NoduleScope {
    pub admit: bool,
    pub cartridges: BTreeSet<CartridgeId>,
}
impl NoduleScope {
    pub fn covers(&self, other: &Self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum NodulesError {
    Context(ContextError),
    Denied,
    Authority(AuthorityServiceError),
    AuthorityUnavailable(String),
    Storage(String),
    Rejected(String),
    UnknownCartridge(CartridgeId),
    CoreCartridge(CartridgeId),
}
impl From<InventoryError> for NodulesError;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetMethodRoute {
    pub pattern: String,
    pub provider: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetNoduleDevTakeover {
    pub cartridge_id: CartridgeId,
    pub by: Option<CartridgeId>,
}

impl From<NodulesError> for CartridgesError;
```

## big_nodule_core::providers

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LockedProvider {
    pub contract: String,
    pub provider: String,
    pub version: Option<Version>,
    pub lexicon_revision: Option<u32>,
}

pub struct ProviderIndex { /* private fields */ }
impl ProviderIndex {
    pub fn new(
        resolved: &BTreeMap<CartridgeId, NoduleResolution>,
        routes: BTreeMap<String, Route>,
    ) -> Self;
    pub fn is_routed(&self, nsid: &str) -> bool;
    pub fn route_problem(&self, nsid: &str) -> Option<&str>;
    pub fn offers(
        &self,
        nsid: &str,
        native: impl IntoIterator<Item = String>,
    ) -> Vec<LockedProvider>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestStatus {
    pub contract: String,
    pub locked: Option<LockedProvider>,
    pub unresolved: Option<Unresolved>,
}
impl RequestStatus {
    pub fn evaluate(
        request: &Request,
        offers: &[LockedProvider],
        pinned: Option<&LockedProvider>,
    ) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Unresolved {
    NoProvider,
    Ambiguous { providers: Vec<String> },
    RouteInvalid { reason: String },
    RevisionTooOld { provider: String, required: u32, offered: u32 },
    ProviderChanged { from: String, to: String },
}
```
