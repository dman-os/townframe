# Public API of `clay_host`

Written by `cargo x guardrails api --package clay_host --bless`.

External crates in signatures: `tokio`.

## clay_host

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    Denied,
    Revoked,
}

pub struct Activator<P> { /* private fields */ }
impl<P> Activator<P> {
    pub async fn acquire(
        &self,
        micro: &MicroId,
        publication: &str,
    ) -> Result<Lease<P>, StartError>;
    pub fn status(&self, micro: &MicroId) -> Option<MicroState>;
    pub fn changes(&self) -> watch::Receiver<u64>;
}
impl<P> Clone for Activator<P>;

pub struct Binding { /* private fields */ }
impl Drop for Binding;

#[derive(Clone, Debug, Default, Eq, PartialEq, thiserror::Error)]
pub struct CloseError(pub BTreeMap<MicroId, String>);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CloseReason {
    Requested,
    DependencyWithdrawn,
    HostShutdown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionContract {
    pub id: LexRef,
    pub key_schema: LexRef,
    pub value_schema: LexRef,
}

pub struct CollectionRegistry<C> { /* private fields */ }
impl<C: Clone> CollectionRegistry<C> {
    pub fn new(replica: ReplicaId) -> Self;
    pub fn writer(&self, micro: &MicroId) -> WriterId;
    pub fn declare(
        &self,
        contract: CollectionContract,
        collection: C,
    ) -> Result<CollectionId, DeclareError>;
    pub fn contract(&self, id: &CollectionId) -> Option<CollectionContract>;
    pub fn collection(&self, id: &CollectionId) -> Option<C>;
    pub fn grant(
        &self,
        id: &CollectionId,
        micro: &MicroId,
    ) -> Result<Grant<C>, GrantError>;
}
impl<C> Clone for CollectionRegistry<C>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ComponentRef { /* private fields */ }

pub struct ConfiguredMicro<P> {
    pub identity: MicroId,
    pub eager: bool,
    pub enabled: bool,
    pub requirements: BTreeMap<String, Requirement>,
    pub unresolved_bindings: Vec<String>,
    pub factory: Rc<dyn Factory<P>>,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum DeclareError {
    AlreadyDeclared(LexRef),
}

pub trait Factory<P> {
    fn initialize(
        &self,
        host: Host,
        instance: Instance,
        requirements: BTreeMap<String, P>,
        activator: Activator<P>,
    ) -> LocalFuture<'static, Result<Initialized<P>, String>>;
}

#[derive(Clone)]
pub struct Grant<C> {
    pub contract: Option<CollectionContract>,
    pub collection: C,
    pub micro: MicroId,
    pub writer: WriterId,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum GrantError {
    Undeclared(CollectionId),
}

#[derive(Clone)]
pub struct Host { /* private fields */ }
impl Host {
    pub fn new() -> Self;
    pub fn start(&self, name: impl Into<String>) -> Instance;
    pub fn try_start(&self, name: impl Into<String>) -> Result<Instance, AccessError>;
    pub fn create(&self, name: impl Into<String>) -> Result<Instance, AccessError>;
    pub async fn initialize<T, E, F>(
        &self,
        name: impl Into<String>,
        initialize: impl FnOnce(Instance) -> F,
    ) -> Result<(Instance, T), E>
    where
        E: From<AccessError>,
        F: std::future::Future<Output = Result<T, E>>;
    pub fn begin_initialization(&self, instance: &Instance) -> Result<(), AccessError>;
    pub fn commit_initialization(&self, instance: &Instance) -> Result<(), AccessError>;
    pub fn begin_close(&self, instance: &Instance) -> Result<bool, AccessError>;
    pub fn on_outward(
        &self,
        instance: &Instance,
        hook: impl Fn(Lifecycle) + Send + Sync + 'static,
    ) -> Result<Lifecycle, AccessError>;
    pub fn lifecycle(&self, instance: &Instance) -> Lifecycle;
    pub fn observe_lifecycle(
        &self,
        instance: &Instance,
    ) -> Result<watch::Receiver<Lifecycle>, AccessError>;
    pub fn publish_component(
        &self,
        owner: &Instance,
    ) -> Result<ComponentRef, AccessError>;
    pub fn check_component(&self, reference: ComponentRef) -> Result<(), AccessError>;
    pub fn mount(
        &self,
        owner: &Instance,
        component: ComponentRef,
    ) -> Result<Mount, AccessError>;
    pub fn check(&self, instance: &Instance) -> Result<(), AccessError>;
    pub fn observe_instance(
        &self,
        instance: &Instance,
    ) -> Result<watch::Receiver<Option<CloseReason>>, AccessError>;
    pub async fn await_close(&self, instance: &Instance);
    pub fn own(&self, instance: &Instance, cleanup: Cleanup) -> Result<(), AccessError>;
    pub fn changes(&self) -> watch::Receiver<HostStatus>;
    pub fn close(&self);
    pub fn record_fault(&self, instance: &Instance, message: String);
    pub fn fault(&self, instance: &Instance) -> Option<String>;
    pub fn close_instance(&self, instance: &Instance) -> Result<(), AccessError>;
    pub fn bind(
        &self,
        consumer: &Instance,
        provider: &Instance,
    ) -> Result<Binding, AccessError>;
    pub fn is_bound(&self, provider: &Instance) -> bool;
}
impl Default for Host;
impl PartialEq for Host;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HostStatus {
    Running,
    Closing,
    Closed,
}

pub struct Initialized<P> {
    pub root: Box<dyn Root>,
    pub publications: BTreeMap<String, P>,
}

#[derive(Clone, Debug)]
pub struct Instance {
    pub name: String,
    /* private fields */
}
impl Instance {
    pub fn scope_id(&self) -> ScopeId;
}
impl PartialEq for Instance;

pub struct Lease<P> { /* private fields */ }
impl<P> Deref for Lease<P>;
impl<P> Drop for Lease<P>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Lifecycle {
    Created,
    Initializing,
    Active,
    Closing,
    Closed,
}

pub type LocalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct MicroId(_);
impl MicroId {
    pub fn new(id: impl Into<String>) -> Self;
    pub fn as_str(&self) -> &str;
}
impl fmt::Display for MicroId;

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MicroState {
    Disabled,
    Idle,
    Blocked(Vec<String>),
    Unconfigured(Vec<String>),
    Initializing,
    Active,
    Closing,
    Faulted(String),
}

pub struct Mount { /* private fields */ }
impl Mount {
    pub fn is_live(&self) -> bool;
    pub fn subscribe(&self) -> watch::Receiver<bool>;
}
impl Drop for Mount;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Necessity {
    Required,
    Optional,
}

pub trait RendererRegistry: Clone {
    type Render: 'static;
    fn for_host(host: &Host) -> Self;
    type Guard: 'static;
    fn publish<F>(
        &self,
        owner: &Instance,
        binding: &str,
        parts: &[String],
        render: F,
    ) -> Result<(ComponentRef, Self::Guard), AccessError>
    where
        F: Fn() -> Self::Render + 'static;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Requirement {
    pub provider: Option<MicroId>,
    pub publication: String,
    pub necessity: Necessity,
}

pub trait Root {
    fn close(self: Box<Self>) -> LocalFuture<'static, Result<(), String>>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootMount {
    pub title: String,
    pub content: ComponentRef,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum StartError {
    Unknown(MicroId),
    Disabled(MicroId),
    Unconfigured(MicroId, Vec<String>),
    Cycle(MicroId),
    Unavailable { binding: String, cause: Box<StartError> },
    Unsupplied,
    Unpublished { provider: MicroId, publication: String },
    Faulted(String),
    Access(AccessError),
}

pub struct Supervisor<P> { /* private fields */ }
impl<P: Clone + 'static> Supervisor<P> {
    pub fn new(
        host: Host,
        micros: impl IntoIterator<Item = ConfiguredMicro<P>>,
    ) -> Self;
    pub fn changes(&self) -> watch::Receiver<u64>;
    pub fn activator(&self) -> Activator<P>;
    pub async fn reconcile(&self) -> BTreeMap<MicroId, StartError>;
    pub async fn acquire(
        &self,
        micro: &MicroId,
        publication: &str,
    ) -> Result<Lease<P>, StartError>;
    pub async fn drive(&self) -> !;
    pub async fn disable(&self, identity: &MicroId) -> Result<(), CloseError>;
    pub fn enable(&self, identity: &MicroId);
    pub async fn reconfigure(
        &self,
        identity: &MicroId,
        unresolved: Vec<String>,
    ) -> Result<(), CloseError>;
    pub fn retry(&self, identity: &MicroId);
    pub async fn shutdown(&self) -> Result<(), CloseError>;
    pub fn state(&self, identity: &MicroId) -> MicroState;
    pub fn instance(&self, identity: &MicroId) -> Option<Instance>;
}
```
