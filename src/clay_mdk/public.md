# Public API of `clay_mdk`

Written by `cargo x guardrails api --package clay_mdk --bless`.

External crates in signatures: `bytes`, `dioxus_core`, `futures`, `serde`, `serde_json`.

## Datums

```rust
// org.example.clay.micro.manifestV2, unstable
struct manifestV2 {
    collection_contracts: Vec<collectionContract>,
    collection_requests: Vec<request>,
    configuration_requests: Vec<configurationRequest>,
    contributions: Vec<contribution>,
    endpoints: unknown,
    entrypoints: entrypoints,
    requires: Vec<request>,
    schema_requests?: Vec<String>,
    schemas?: Vec<valueSchema>,
}

// org.example.clay.shell, unstable
struct root {
    content: unknown,
    title: String,
}
type rootKey = String;
type roots = token;

struct callbackEndpoint {
    implements: String,
}

struct collectionContract {
    id: String,
    key_schema: String,
    offered: Vec<String>,
    selector_schema: String,
    value_schema: String,
    write_context_schema?: Option<String>,
}

struct configurationRequest {
    binding: String,
    facets: Vec<facetAccess>,
}

struct contribution {
    binding: String,
    id: String,
    key: String,
    links: Vec<linkDeclaration>,
    value: unknown,
}

struct entrypoints {
    initialize: String,
    installer?: Option<String>,
    presentation?: Option<String>,
}

struct facetAccess {
    create: bool,
    delete: bool,
    key_id?: Option<String>,
    read: bool,
    tag: String,
    write: bool,
}

struct link {
    index: u64,
}

struct linkDeclaration {
    endpoint: String,
    index: u64,
}

struct methodEndpoint {
    nsid: String,
}

struct request {
    access?: String,
    binding: String,
    contract: String,
    minRevision?: u64,
    necessity?: String,
    resolution?: String,
}

struct valueSchema {
    document: unknown,
    id: String,
    links: unknown,
}

struct viewEndpoint {
    implements?: String,
    parts?: Vec<String>, // each maxLength 64; maxLength 64
    props?: String,
}
```

## clay_mdk

```rust
pub use bindings::exports::townframe::dayframe::document_events;
pub use bindings::exports::townframe::dayframe::micro_lifecycle;
pub use bindings::exports::townframe::dayframe::presentation_events;
pub use bindings::townframe::dayframe::capability_bank;
pub use bindings::townframe::dayframe::collection_registration;
pub use bindings::townframe::dayframe::collections;
pub use bindings::townframe::dayframe::documents;
pub use bindings::townframe::dayframe::presentation;
pub use clay_collection::CollectionId;
pub use clay_collection::self as collection;
pub use context::Instance;
pub use context::Stamp;
pub use context::WriterId;
pub use guest::GuestDom;
pub use manifest::Access;
pub use manifest::BindingResolution;
pub use manifest::CollectionCapability;
pub use manifest::LexRef;
pub use manifest::Necessity;
pub use manifest::Nsid;
pub use method_core;
pub use mirror::ConfigDocument;
pub use mirror::MirrorSnapshot;
pub use mirror::MirrorWatch;
pub use service_core_rs::ClientError;

macro_rules! export_micro {
    ($activate:path, $manifest:path);
}

pub const LINK_TAG: u64 = 43000;
pub const LINK_TYPE: &str = "org.example.clay.micro.manifestV2#link";
pub const LOCAL_NAMESPACE: &str = "did:example:clay-local";
pub const MANIFEST_LEXICON: &str = _;
pub const MANIFEST_NSID: &str = "org.example.clay.micro.manifestV2";
pub const SHELL_LEXICON: &str = _;
pub const SHELL_ROOTS: &str = "org.example.clay.shell#roots";

pub struct BoundCallback { /* private fields */ }
impl BoundCallback {
    pub fn capability(&self) -> Result<Capability, Error>;
}
impl Drop for BoundCallback;

pub struct CallBinding(_);
impl CallBinding {
    pub async fn call<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        request: &Req,
    ) -> Result<Resp, Error>;
}

pub struct Capability(_);
impl Capability {
    #[cfg(feature = "in_process")]
    pub fn targets_presentation(
        &self,
        micro: &crate::MicroId,
        publication: &str,
    ) -> bool;
    pub fn status(&self) -> RefStatus;
    pub async fn status_changed(&self, seen: RefStatus);
    pub async fn call<Req: Serialize, Resp: DeserializeOwned>(
        &self,
        request: &Req,
    ) -> Result<Resp, Error>;
    pub async fn retain_call(&self) -> Result<CallBinding, Error>;
    pub async fn redeem_presentation(
        &self,
        initial: Option<&PropValue>,
    ) -> Result<PresentationComponent, Error>;
}
impl Clone for Capability;
impl PartialEq for Capability;

pub struct Collection<K, V> { /* private fields */ }
impl<K: DeserializeOwned, V: DeserializeOwned> Collection<K, V> {
    pub fn rows(&self) -> Result<Rc<[Row<K, V>]>, Error>;
    pub fn is_bootstrapped(&self) -> bool;
    pub async fn changed(&mut self) -> Result<(), Error>;
    pub async fn bootstrapped(&self);
}
impl<K: serde::de::DeserializeOwned, V: serde::de::DeserializeOwned> Collection<K, V> {
    pub fn observe(
        host: &Host,
        instance: &Instance,
        activator: Activator<CapabilityPublication>,
        inputs: &Arc<clay_guest_session::capabilities::InputContracts>,
        collection: &BytesRegistrations,
    ) -> Result<(Self, impl Future<Output = ()> + 'static + use<K, V>), Error>;
}
impl<K, V> Clone for Collection<K, V>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CollectionContract {
    pub id: LexRef,
    pub selector_schema: LexRef,
    pub key_schema: LexRef,
    pub value_schema: LexRef,
    pub write_context_schema: Option<LexRef>,
    pub offered: Vec<CollectionCapability>,
}

pub trait CollectionDecl: 'static {
    const NSID: &'static str;
    type Key: Serialize + DeserializeOwned + 'static;
    type Value: Serialize + DeserializeOwned + 'static;
}

pub trait ComponentDecl {
    const NAME: &'static str;
    const IMPLEMENTS: Option<&'static str> = _;
    const PROPS_SCHEMA: Option<&'static str> = _;
    const PARTS: &'static [&'static str] = _;
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct ComponentRef(_, _);
#[cfg(feature = "in_process")]
impl ComponentRef {
    pub fn from_host(reference: clay_host::ComponentRef) -> Self;
    pub fn host(&self) -> clay_host::ComponentRef;
}

#[derive(Clone)]
pub struct Config(_);

pub trait ConfigDecl {
    const BINDING: &'static str;
    const NSID: &'static str;
    const KEY: &'static str;
    type Value: Serialize + DeserializeOwned;
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ConfigurationRequest {
    pub binding: String,
    pub facets: Vec<FacetAccess>,
}

#[derive(Clone)]
pub struct Context(_);
impl Context {
    #[cfg(feature = "in_process")]
    pub fn instance(&self) -> Instance;
    pub fn config<C: ConfigDecl>(&self) -> Result<Option<Facet<C::Value>>, Error>;
    pub fn require(&self, binding: &str) -> Option<&Capability>;
    pub fn collection<C: CollectionDecl>(&self) -> Option<Collection<C::Key, C::Value>>;
    pub fn registration<C: CollectionDecl>(
        &self,
    ) -> Option<Registration<C::Key, C::Value>>;
    pub fn publish<P: ComponentDecl>(
        &self,
        render: impl Fn() -> dioxus_core::Element + 'static,
    ) -> Result<(), Error>;
    pub fn publish_call<Req, Resp, Handler, Fut>(
        &self,
        name: &str,
        handler: Handler,
    ) -> Result<Capability, Error>
    where
        Req: DeserializeOwned + 'static,
        Resp: Serialize + 'static,
        Handler: Fn(Req) -> Fut + 'static,
        Fut: Future<Output = Result<Resp, Error>> + 'static;
    pub async fn call<M: Unary>(
        &self,
        input: M,
    ) -> Result<M::Output, ClientError<M::Error>>;
    pub async fn call_bytes<M>(
        &self,
        input: M,
    ) -> Result<LocalBoxStream<'static, io::Result<Bytes>>, ClientError<M::Error>>
    where
        M: Method<Output = ByteBody>;
    pub async fn sleep(&self, duration: Duration);
    pub fn now(&self) -> Duration;
    pub fn spawn(&self, future: impl Future<Output = ()> + 'static);
    pub fn bind_callback<Req, Resp, Handler, Fut>(
        &self,
        contract: Nsid,
        handler: Handler,
    ) -> Result<BoundCallback, Error>
    where
        Req: DeserializeOwned + 'static,
        Resp: Serialize + 'static,
        Handler: Fn(Req) -> Fut + 'static,
        Fut: Future<Output = Result<Resp, Error>> + 'static;
    pub fn publish_view<V: ParameterizedView>(
        &self,
        render: impl Fn() -> Element + 'static,
    ) -> Result<(), Error>;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContributionDeclaration {
    pub id: String,
    pub binding: String,
    pub key: String,
    pub value: serde_json::Value,
    pub links: Vec<LinkDeclaration>,
}

pub trait DeclaredCollection: CollectionDecl {
    const KEY_SCHEMA: &'static str;
    const VALUE_SCHEMA: &'static str;
    const SELECTOR_SCHEMA: &'static str;
    const OFFERED: &'static [CollectionCapability];
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Endpoint {
    Method { nsid: Nsid },
    Callback { implements: Nsid },
    View { implements: Option<Nsid>, props: Option<LexRef>, parts: Vec<String> },
    Other(serde_json::Map<String, serde_json::Value>),
}
impl<'de> Deserialize<'de> for Endpoint;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Entrypoints {
    pub initialize: InterfaceRef,
    pub presentation: Option<InterfaceRef>,
    pub installer: Option<InterfaceRef>,
    pub extra: BTreeMap<String, serde_json::Value>,
}
impl Entrypoints {
    pub fn micro_client() -> Self;
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    Denied,
    Revoked,
    Unavailable,
    Limit,
    Lagged,
    InvalidProps(String),
    InvalidValue(String),
    Conflict(Option<Stamp>),
    Rejected(String),
}
impl Error {
    pub fn into_reason(self) -> String;
}
impl From<CallError> for Error;
impl From<CapabilityFailure> for Error;
impl From<capability_bank::CallError> for Error;
impl From<capability_bank::CapabilityError> for Error;
impl From<clay_docs::DocumentError> for Error;
impl From<clay_guest_session::collections::WriteFailure> for Error;
impl From<clay_host::AccessError> for Error;
impl From<collection_registration::MutationError> for Error;
impl From<documents::DocumentError> for Error;

pub struct Facet<T>(_);
impl<T: Clone + DeserializeOwned + Serialize> Facet<T> {
    pub fn current(&self) -> Result<FacetSnapshot<T>, Error>;
    pub fn write(&self, value: T) -> Result<Operation, Error>;
    pub fn refresh(&self) -> Result<FacetSnapshot<T>, Error>;
}
impl<T: Clone> Clone for Facet<T>;
impl<T> PartialEq for Facet<T>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct FacetAccess {
    pub tag: Nsid,
    pub key_id: Option<String>,
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub delete: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FacetSnapshot<T> {
    pub state: FacetState<T>,
    pub refreshing: bool,
    pub revision: u64,
    pub pending: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FacetState<T = String> {
    Loading,
    Absent,
    Present(T),
}

#[derive(Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub struct InterfaceRef(_);
impl InterfaceRef {
    pub fn new(interface: impl Into<String>) -> Self;
    pub fn as_str(&self) -> &str;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Link(_);
impl Link {
    pub fn at(index: u64) -> Self;
    pub fn index(self) -> usize;
}
impl Serialize for Link;
impl<'de> Deserialize<'de> for Link;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum LinkContract {
    Presentation,
    Callback(Nsid),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct LinkDeclaration {
    pub index: u32,
    pub endpoint: String,
}

pub struct Links<'a> { /* private fields */ }
impl Links<'_> {
    pub fn own<P: ComponentDecl>(&mut self) -> Link;
    pub fn by_name(&mut self, endpoint: &str) -> Link;
}

pub struct ManifestBuilder { /* private fields */ }
impl ManifestBuilder {
    pub fn new() -> Self;
    pub fn view<P: ComponentDecl>(self) -> Self;
    pub fn method(self, name: &str, nsid: &str) -> Self;
    pub fn callback(self, name: &str, implements: &str) -> Self;
    pub fn schema(mut self, schema: ValueSchema) -> Self;
    pub fn requests_schema(mut self, schema: &str) -> Self;
    pub fn requires(
        mut self,
        binding: &str,
        contract: &str,
        necessity: Necessity,
    ) -> Self;
    pub fn config<C: ConfigDecl>(mut self) -> Self;
    pub fn declares<C: DeclaredCollection>(mut self) -> Self;
    pub fn reads<C: CollectionDecl>(self, binding: &str, necessity: Necessity) -> Self;
    pub fn writes<C: CollectionDecl>(self, binding: &str, necessity: Necessity) -> Self;
    pub fn contributes<C: CollectionDecl>(
        mut self,
        id: &str,
        key: &str,
        row: impl FnOnce(&mut Links) -> C::Value,
    ) -> Self;
    pub fn build(self) -> MicroManifest;
}
impl Default for ManifestBuilder;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct MicroId { /* private fields */ }
impl MicroId {
    pub fn parse(text: &str) -> Result<Self, String>;
    pub fn installed(namespace: &str, name: &str) -> Result<Self, String>;
    pub fn local(name: &str) -> Self;
    pub fn as_str(&self) -> &str;
    pub fn namespace(&self) -> &str;
    pub fn name(&self) -> &str;
}
impl From<&crate::MicroId> for MicroId;
impl TryFrom<String> for MicroId;
impl std::fmt::Display for MicroId;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct MicroManifest {
    pub entrypoints: Entrypoints,
    pub endpoints: BTreeMap<String, Endpoint>,
    pub requires: Vec<Request>,
    pub configuration_requests: Vec<ConfigurationRequest>,
    pub schemas: Vec<ValueSchema>,
    pub schema_requests: Vec<LexRef>,
    pub collection_contracts: Vec<CollectionContract>,
    pub collection_requests: Vec<Request>,
    pub contributions: Vec<ContributionDeclaration>,
    pub extra: BTreeMap<String, serde_json::Value>,
}
impl MicroManifest {
    pub fn validate(&self) -> Result<(), String>;
}

#[derive(Clone)]
pub struct Operation(_);
impl Operation {
    pub fn current(&self) -> OperationReceipt;
    pub async fn next(
        &self,
        after_revision: u64,
    ) -> Result<Option<OperationReceipt>, Error>;
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum OperationError {
    Rejected { message: String },
    Transport { message: String, outcome_unknown: bool },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperationReceipt {
    pub id: u64,
    pub revision: u64,
    pub status: OperationStatus,
}
impl From<clay_docs::OperationReceipt> for crate::OperationReceipt;
impl From<documents::OperationReceipt> for OperationReceipt;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OperationStatus {
    LocallyApplied,
    Accepted,
    RolledBack(OperationError),
}

pub trait PackageDecl {
    const ID: &'static str;
    const VERSION: u32;
    const AUTHORITY: &'static str;
}

pub trait ParameterizedView: ComponentDecl {
    type Props: Serialize + serde::de::DeserializeOwned + 'static;
}

pub struct PresentationComponent(_);
impl PresentationComponent {
    pub fn component(&self) -> Result<Mount, Error>;
    pub async fn revoked(&self);
    pub fn set_props(&self, value: &PropValue) -> Result<(), Error>;
}

#[derive(Clone, PartialEq)]
pub struct PropValue(_);
impl PropValue {
    pub fn encode<P: Serialize>(
        value: &P,
        links: Vec<Capability>,
    ) -> Result<Self, Error>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefStatus {
    Live,
    Dormant,
    Disabled,
    Faulted,
    Unavailable,
    Revoked,
}
impl RefStatus {
    pub fn blocked_reason(self) -> Option<&'static str>;
}
impl From<RefStatus> for capability_bank::RefStatus;
impl From<capability_bank::RefStatus> for RefStatus;
impl From<clay_guest_session::capabilities::RefStatus> for crate::RefStatus;
impl From<crate::RefStatus> for clay_guest_session::capabilities::RefStatus;

pub struct Registration<K, V> { /* private fields */ }
impl<
    K: Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
> Registration<K, V> {
    pub fn collection(&self) -> &Collection<K, V>;
    pub async fn put(
        &self,
        key: &K,
        value: &V,
        links: Vec<RowLink>,
    ) -> Result<Stamp, Error>;
    pub async fn delete(&self, key: &K) -> Result<Stamp, Error>;
}
impl<K, V> Clone for Registration<K, V>;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub binding: String,
    pub contract: LexRef,
    pub access: Option<Access>,
    pub necessity: Necessity,
    pub resolution: BindingResolution,
    pub min_revision: Option<u32>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RootRow {
    pub title: String,
    pub content: Link,
}

pub struct Row<K, V> {
    pub key: K,
    pub value: V,
    pub stamp: Stamp,
    pub links: Vec<Capability>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowLink(_);
impl RowLink {
    pub fn own<P: ComponentDecl>() -> Self;
    pub fn by_name(endpoint: impl Into<String>) -> Self;
}

pub struct ShellRoots;
impl CollectionDecl for ShellRoots;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Sidecar {
    pub id: String,
    pub package_version: u32,
    pub authority: Option<String>,
    pub manifest: MicroManifest,
}
impl Sidecar {
    pub fn new(
        id: impl Into<String>,
        package_version: u32,
        manifest: MicroManifest,
    ) -> Self;
    pub fn with_authority(mut self, authority: impl Into<String>) -> Self;
    pub fn validate(&self) -> Result<(), String>;
    pub fn of<P: PackageDecl>(manifest: MicroManifest) -> Self;
}

#[cfg(feature = "wit")]
pub struct StatelessRoot;
#[cfg(feature = "wit")]
impl micro_lifecycle::GuestInstanceRoot for StatelessRoot;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ValueSchema {
    pub id: LexRef,
    pub document: serde_json::Value,
    pub links: BTreeMap<String, LinkContract>,
}
impl ValueSchema {
    pub fn main(
        id: &str,
        definition: serde_json::Value,
        links: impl IntoIterator<Item = (&'static str, LinkContract)>,
    ) -> Self;
}

#[cfg(all(target_os = "wasi", target_env = "p3"))]
pub extern "C" fn __pthread_tsd_run_dtors();
#[cfg(all(target_os = "wasi", target_env = "p3"))]
pub extern "C" fn __wasilibc_task_hook(
    hook: i32,
    prev_context_0: i32,
    hook_stack: i32,
) -> i32;
#[cfg(all(target_os = "wasi", target_env = "p3"))]
pub extern "C" fn wit_bindgen_0_62_0_get_task_context() -> *mut u8;
#[cfg(all(target_os = "wasi", target_env = "p3"))]
pub extern "C" fn wit_bindgen_0_62_0_set_task_context(ptr: *mut u8);
```

## clay_mdk::guest

`#[cfg(feature = "guest")]`

```rust
pub struct GuestDom { /* private fields */ }
impl GuestDom {
    pub fn new(render: fn() -> dioxus_core::Element) -> Self;
    pub fn new_with_props<P: Clone + 'static>(
        render: fn(P) -> dioxus_core::Element,
        props: P,
    ) -> Self;
    pub fn with_setup(setup: impl Fn() + 'static, render: RenderFn) -> Self;
    pub fn mount(
        &mut self,
        placement: &presentation::MountPoint,
        props: Option<crate::capability_bank::EncodedValue>,
    ) -> Result<presentation::Surface, presentation::PresentationError>;
    pub fn unmount(&mut self, surface: &presentation::Surface);
    pub fn update(
        &mut self,
        change: impl FnOnce(),
    ) -> Result<(), presentation::PresentationError>;
    pub fn render(&mut self) -> Result<(), presentation::PresentationError>;
    pub fn dispatch(
        &mut self,
        surface: &presentation::Surface,
        event: presentation_events::Event,
    ) -> presentation_events::EventResponse;
}
```

## clay_mdk::hooks

`#[cfg(any(feature = "view", feature = "guest"))]`

```rust
#[derive(Props, Clone, PartialEq)]
pub struct PresentationSlotProps {
    pub reference: Capability,
    pub props: Option<crate::PropValue>,
    pub children: Option<Element>,
    pub placeholder_chrome: Option<Element>,
}

pub struct ViewProps<P> {
    pub value: Rc<P>,
    /* private fields */
}
impl<P: DeserializeOwned> ViewProps<P> {
    pub fn link(&self, link: Link) -> Capability;
}
impl<P> Clone for ViewProps<P>;
impl<P> PartialEq for ViewProps<P>;

pub fn PresentationSlot(props: PresentationSlotProps) -> Element;
pub fn Stylesheet(css: std::borrow::Cow<'static, str>) -> Element;
pub fn use_facet<T>(facet: &Facet<T>) -> FacetSnapshot<T>
where
    T: Clone + DeserializeOwned + Serialize + 'static;
pub fn use_ref_status(reference: &Capability) -> RefStatus;
pub fn use_rows<K, V>(collection: &Collection<K, V>) -> Rc<[Row<K, V>]>
where
    K: DeserializeOwned + 'static,
    V: DeserializeOwned + 'static;
pub fn use_view_props<P: DeserializeOwned + 'static>() -> ViewProps<P>;
```

## clay_mdk::host

`#[cfg(feature = "in_process")]`

```rust
pub use clay_collection::ReplicaId;
pub use clay_dioxus::LightDomStylesheets;
pub use clay_dioxus::MountTemplate;
pub use clay_dioxus::UserStylesheet;
pub use clay_dioxus::refuse_fetching_stylesheet;
pub use clay_docs::FacetRoute;
pub use clay_guest_session::capabilities::CapabilityPublication;
pub use clay_guest_session::capabilities::PresentationComponent;
pub use crate::native::CollectionRegistry;
pub use crate::native::DocumentService;
pub use crate::wasm::WasmEngine;
pub use crate::wasm::WasmPackage;
pub use crate::wasm::factory as wasm_factory;
pub use crate::wasm::set_component_cache_directory;
pub use crate::wcmp::WcmpPackage;
pub use crate::wcmp::factory as wcmp_factory;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BoundCollection {
    pub id: CollectionId,
    pub write: bool,
}
impl BoundCollection {
    pub fn read(id: CollectionId) -> Self;
    pub fn write(id: CollectionId) -> Self;
}

#[derive(Clone, Debug, Default)]
pub struct CollectionBindings(_);
impl CollectionBindings {
    pub fn new(bound: impl IntoIterator<Item = (String, BoundCollection)>) -> Self;
    pub fn replace(&self, bound: BTreeMap<String, BoundCollection>);
    pub fn snapshot(&self) -> BTreeMap<String, BoundCollection>;
}

pub type DeclaredRows = BTreeMap<String, BTreeMap<Vec<u8>, Option<CollectionValue>>>;

#[derive(Clone)]
pub struct Resources {
    pub inputs: Arc<clay_guest_session::capabilities::InputContracts>,
    pub components: NativeComponents,
    pub documents: DocumentService,
    pub collections: CollectionRegistry<BytesRegistrations>,
}
impl Resources {
    pub fn new<'a>(
        components: NativeComponents,
        documents: DocumentService,
        collections: CollectionRegistry<BytesRegistrations>,
        validator: Arc<dyn ValueValidator>,
        catalog: impl IntoIterator<Item = (clay_host::MicroId, &'a MicroManifest)>,
    ) -> Self;
}

pub struct ValueSchemas { /* private fields */ }
impl ValueSchemas {
    pub fn admit(&mut self, declarations: &[ValueSchema]) -> Result<(), String>;
    pub fn contains(&self, schema: &LexRef) -> bool;
}
impl Default for ValueSchemas;
impl ValueValidator for ValueSchemas;

pub fn declared_rows(
    micro: &crate::manifest::MicroId,
    sidecar: &Sidecar,
) -> Result<DeclaredRows, String>;
pub fn factory<Fut: Future<Output = Result<(), Error>> + 'static>(
    resources: Resources,
    micro: crate::MicroId,
    manifest: MicroManifest,
    bindings: CollectionBindings,
    activate: impl Fn(Context) -> Fut + 'static,
) -> Rc<dyn Factory<CapabilityPublication>>;
pub fn factory<Fut>(
    resources: Resources,
    micro: MicroId,
    manifest: MicroManifest,
    bindings: CollectionBindings,
    egress: Option<Arc<dyn DispatchEgress>>,
    package: impl Fn() -> Fut + 'static,
) -> Rc<dyn Factory<CapabilityPublication>>
where
    Fut: Future<Output = Result<WasmPackage, String>> + 'static;
pub fn factory<Fut>(
    resources: Resources,
    micro: MicroId,
    manifest: MicroManifest,
    bindings: CollectionBindings,
    egress: Option<Arc<dyn DispatchEgress>>,
    package: impl Fn() -> Fut + 'static,
) -> Rc<dyn Factory<CapabilityPublication>>
where
    Fut: Future<Output = Result<WcmpPackage, String>> + 'static;
pub fn is_manifest_scope(scope_key: &[u8]) -> bool;
pub fn manifest_scope(micro: &MicroId) -> Vec<u8>;
pub fn runtime_scope(micro: &MicroId) -> Vec<u8>;
```

## clay_mdk::mirror

`#[cfg(feature = "wit")]`

```rust
#[derive(Clone)]
pub struct ConfigDocument { /* private fields */ }
impl ConfigDocument {
    pub fn name(&self) -> &str;
    pub fn facet<T>(
        &self,
        tag: &str,
        key_id: &str,
    ) -> Result<Facet<T>, documents::DocumentError>;
    pub fn watch(
        &self,
        tag: &str,
        key_id: &str,
    ) -> Result<MirrorWatch, documents::DocumentError>;
    pub fn write<T: serde::Serialize>(
        &self,
        tag: &str,
        key_id: &str,
        value: &T,
    ) -> Result<MirrorOperation, documents::DocumentError>;
}

#[derive(Clone, Default)]
pub struct DocumentMirror { /* private fields */ }
impl DocumentMirror {
    pub fn set_notifier(&self, notifier: impl Fn() + 'static);
    pub fn bind(&self, binding: documents::DocumentBinding) -> ConfigDocument;
    pub fn changed(&self, snapshot: documents::DocumentSnapshot) -> bool;
    pub fn lagged(&self, watch_id: u64) -> Option<MirrorWatch>;
    pub fn completed(&self, receipt: documents::OperationReceipt) -> bool;
}

pub struct Facet<T> { /* private fields */ }
impl<T> Facet<T> {
    pub fn watch(&self) -> &MirrorWatch;
    pub fn current(&self) -> MirrorSnapshot;
    pub fn resync(&self) -> Result<bool, documents::DocumentError>;
    pub fn refresh(&self) -> Result<(), documents::DocumentError>;
    pub fn state(&self, snapshot: &MirrorSnapshot) -> FacetState<T>
    where
        T: serde::de::DeserializeOwned;
    pub fn write(&self, value: &T) -> Result<MirrorOperation, documents::DocumentError>
    where
        T: serde::Serialize;
}
impl<T> Clone for Facet<T>;
impl<T> PartialEq for Facet<T>;

#[derive(Clone)]
pub struct MirrorOperation { /* private fields */ }
impl MirrorOperation {
    pub fn current(&self) -> documents::OperationReceipt;
    pub async fn next(
        &self,
        after_revision: u64,
    ) -> Result<Option<documents::OperationReceipt>, documents::DocumentError>;
}
impl PartialEq for MirrorOperation;

#[derive(Clone, Debug, PartialEq)]
pub struct MirrorSnapshot {
    pub revision: u64,
    pub facets: BTreeMap<(String, String), FacetState>,
    pub pending: Vec<u64>,
    pub refreshing: bool,
    pub status: MirrorStatus,
}
impl MirrorSnapshot {
    pub fn value<T: serde::de::DeserializeOwned>(
        &self,
        tag: &str,
        key_id: &str,
    ) -> Result<FacetState<T>, documents::DocumentError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MirrorStatus {
    Live,
    Lagged,
    Released,
    Revoked,
}

#[derive(Clone)]
pub struct MirrorWatch { /* private fields */ }
impl MirrorWatch {
    pub fn current(&self) -> MirrorSnapshot;
    pub fn release(&self);
    pub fn resync(&self) -> Result<bool, documents::DocumentError>;
    pub fn refresh(&self) -> Result<(), documents::DocumentError>;
}
impl PartialEq for MirrorWatch;
```

## clay_mdk::package

`#[cfg(feature = "package")]`

```rust
#[derive(Clone, Debug, PartialEq)]
pub struct Package { /* private fields */ }
impl Package {
    pub fn new(
        namespace: &str,
        sidecar: Sidecar,
        bytes: impl Into<Vec<u8>>,
    ) -> Result<Self, String>;
    pub fn from_json(
        namespace: &str,
        sidecar_json: &[u8],
        bytes: impl Into<Vec<u8>>,
    ) -> Result<Self, String>;
    pub fn id(&self) -> &MicroId;
    pub fn sidecar(&self) -> &Sidecar;
    pub fn manifest(&self) -> &MicroManifest;
    pub fn digest(&self) -> &str;
    pub fn bytes(&self) -> &[u8];
}
```

## clay_mdk::registration

`#[cfg(feature = "wit")]`

```rust
pub struct RegistrationWriter<F> { /* private fields */ }
impl<F: Fn(&Vec<u8>) -> WriteBasis> RegistrationWriter<F> {
    pub fn new(writer: wire::RegistrationWriter, replica_basis: F) -> Self;
    pub async fn put(
        &self,
        key: Vec<u8>,
        value: wire::WrittenValue,
    ) -> Result<collections::Stamp, wire::MutationError>;
    pub async fn put_with(
        &self,
        key: Vec<u8>,
        basis: wire::WriteBasis,
        value: wire::WrittenValue,
    ) -> Result<collections::Stamp, wire::MutationError>;
    pub async fn delete(
        &self,
        key: Vec<u8>,
    ) -> Result<collections::Stamp, wire::MutationError>;
    pub async fn delete_with(
        &self,
        key: Vec<u8>,
        basis: wire::WriteBasis,
    ) -> Result<collections::Stamp, wire::MutationError>;
}

impl From<Stamp> for collections::Stamp;
impl From<WriteBasis> for wire::WriteBasis;
impl From<collections::Stamp> for Stamp;
```

## clay_mdk::wire

`#[cfg(feature = "guest")]`

```rust
pub const ELEMENT_REPLY: &str = "element-reply";
pub const SLOT_ATTRIBUTE: &str = "data-clay-slot";

#[derive(Default)]
pub struct WireMutations<'a> { /* private fields */ }
impl<'a> WireMutations<'a> {
    pub fn mount_component(&mut self, component: &'a crate::presentation::ComponentRef);
    pub fn take(&mut self) -> Vec<Mutation<'a>>;
    pub fn take_resolving<'b>(
        &mut self,
        component: impl Fn(u64) -> &'b crate::presentation::ComponentRef,
    ) -> Vec<Mutation<'b>>
    where
        'a: 'b;
    pub fn is_empty(&self) -> bool;
}
impl WriteMutations for WireMutations<'_>;
```
