# Public API of `clay_guest_session`

Written by `cargo x guardrails api --package clay_guest_session --bless`.

External crates in signatures: `bytes`, `ciborium`, `futures`, `http`, `http_body_util`, `tokio`.

## clay_guest_session

```rust
pub use presentation::Placement;
pub use presentation::PresentationHost;
pub use presentation::Surface;
pub use presentation::ingress_budget;

pub struct Access { /* private fields */ }
impl Access {
    pub fn watch(&self, selection: WatchSelection) -> Result<Watch, AccessError>;
    pub fn mutate(
        &self,
        route: FacetRoute,
        mutation: FacetMutation,
    ) -> Result<Operation, AccessError>;
}

#[derive(Debug, PartialEq)]
pub enum Delivery {
    Changed { id: u64, snapshot: DocumentSnapshot },
    Lagged(u64),
    Completed(OperationReceipt),
}

#[derive(Debug, PartialEq)]
pub enum DeliveryOutcome {
    Delivered,
    Skipped,
    Stopped,
    Trapped(String),
}

pub struct DocumentSession { /* private fields */ }
impl DocumentSession {
    pub fn new(
        host: Host,
        instance: Instance,
        limits: Limits,
    ) -> Result<(Self, mpsc::Receiver<Work>), AccessError>;
    pub fn grant(&self, access: DocumentAccess) -> Result<Access, AccessError>;
    pub fn check(&self) -> Result<(), AccessError>;
    pub fn limits(&self) -> Limits;
    pub fn handle_count(&self) -> usize;
}

#[derive(Default)]
pub struct InitialContext {
    pub inputs: Option<Arc<capabilities::InputContracts>>,
    pub arguments: Vec<u8>,
    pub configs: BTreeMap<String, DocumentRef>,
    pub collections: BTreeMap<String, collections::BytesProjection>,
    pub registrations: BTreeMap<
        String,
        clay_host::Grant<collections::BytesRegistrations>,
    >,
    pub requirements: BTreeMap<String, capabilities::CapabilityPublication>,
    pub publications: BTreeMap<String, capabilities::DeclaredPublication>,
    pub micro: Option<clay_host::MicroId>,
    pub activator: Option<clay_host::Activator<capabilities::CapabilityPublication>>,
    pub egress: Option<Arc<dyn egress::DispatchEgress>>,
}

#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InitializationFailure {
    InvalidConfiguration(String),
    Unavailable(String),
    Rejected(String),
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub handles: usize,
    pub pending_deliveries: usize,
}
impl Default for Limits;

pub struct Operation { /* private fields */ }
impl Operation {
    pub fn current(&self) -> Result<OperationReceipt, AccessError>;
}

pub struct Watch { /* private fields */ }
impl Watch {
    pub fn id(&self) -> u64;
    pub fn current(&self) -> Result<DocumentSnapshot, AccessError>;
    pub fn select(&self, selection: WatchSelection) -> Result<(), AccessError>;
    pub fn refresh(&self) -> Result<(), AccessError>;
}
impl Drop for Watch;

pub struct Work { /* private fields */ }
impl Work {
    pub async fn wait(mut self) -> Option<(Self, Delivery)>;
    pub fn released(&self) -> bool;
}

pub async fn drive(
    host: Host,
    instance: Instance,
    mut incoming: mpsc::Receiver<Work>,
    pending_limit: usize,
    mut deliver: impl FnMut(&Work, Delivery) -> DeliveryOutcome,
);
```

## clay_guest_session::capabilities

```rust
pub struct CallBinding(_);
impl CallBinding {
    pub fn share(&self) -> Self;
    pub async fn call(&self, request: Vec<u8>) -> Result<Vec<u8>, CallError>;
    pub fn is_revoked(&self) -> bool;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CallError {
    Capability(CapabilityFailure),
    Provider(String),
}
impl From<CapabilityFailure> for CallError;

pub trait CallTarget: Send + Sync {
    fn call(&self, request: Vec<u8>) -> BoxFuture<'static, Result<Vec<u8>, CallError>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapabilityFailure {
    InvalidProps(&'static str),
    ContractMismatch,
    Revoked,
    LimitExceeded,
    Unavailable,
}

#[derive(Clone, Copy, Debug)]
pub struct CapabilityLimits {
    pub publications: usize,
    pub references: usize,
    pub proxies: usize,
}
impl Default for CapabilityLimits;

#[derive(Clone)]
pub struct CapabilityPublication { /* private fields */ }
impl CapabilityPublication {
    pub fn id(&self) -> u64;
    pub fn contract(&self) -> &Contract;
    pub fn name(&self) -> &str;
    pub fn kind(&self) -> PublicationKind;
    pub fn component(&self) -> Option<ComponentRef>;
    pub fn is_revoked(&self) -> bool;
}
impl Eq for CapabilityPublication;
impl PartialEq for CapabilityPublication;
impl std::fmt::Debug for CapabilityPublication;

pub struct CapabilityRef(_);
impl CapabilityRef {
    pub fn share(&self) -> Self;
    pub fn same_reference(&self, other: &Self) -> bool;
    pub fn recipient_scope(&self) -> u64;
    pub fn lazy_endpoint(&self) -> Option<&PublicationEndpoint>;
    pub fn attachment(&self) -> RowAttachment;
    pub fn status(&self) -> RefStatus;
    pub fn status_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>>;
    pub async fn status_changed(&self, seen: RefStatus);
    pub async fn call(&self, request: Vec<u8>) -> Result<Vec<u8>, CallError>;
    pub async fn retain_call(&self) -> Result<CallBinding, CapabilityFailure>;
    pub async fn redeem_presentation(
        &self,
        initial: Option<CollectionValue>,
    ) -> Result<PresentationComponent, CapabilityFailure>;
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure>;
}

#[derive(Clone)]
pub struct CapabilitySession { /* private fields */ }
impl CapabilitySession {
    pub fn new(host: Host, instance: Instance, limits: CapabilityLimits) -> Self;
    pub fn attach_activator(&self, activator: Activator<CapabilityPublication>);
    pub fn attach_own(
        &self,
        micro: &MicroId,
        declared: &BTreeMap<String, DeclaredPublication>,
    );
    pub fn own_endpoint(&self, name: &str) -> Option<RowAttachment>;
    pub fn publication_count(&self) -> usize;
    pub fn reference_count(&self) -> usize;
    pub fn proxy_count(&self) -> usize;
    pub fn publish_presentation(
        &self,
        name: &str,
        props: Option<&str>,
    ) -> Result<PublishedCapability, CapabilityFailure>;
    pub fn publish_component(
        &self,
        name: &str,
        component: ComponentRef,
        props_schema: Option<clay_collection::LexRef>,
    ) -> Result<PublishedCapability, CapabilityFailure>;
    pub fn publish_call(
        &self,
        name: &str,
        contract: Nsid,
        target: Arc<dyn CallTarget>,
    ) -> Result<PublishedCapability, CapabilityFailure>;
    pub fn mint(
        &self,
        publication: &CapabilityPublication,
    ) -> Result<CapabilityRef, CapabilityFailure>;
    pub fn mint_lazy(
        &self,
        endpoint: &PublicationEndpoint,
    ) -> Result<CapabilityRef, CapabilityFailure>;
    pub fn mint_attachment(
        &self,
        attachment: &RowAttachment,
    ) -> Result<CapabilityRef, CapabilityFailure>;
    pub fn same_recipient(&self, reference: &CapabilityRef) -> bool;
    pub fn mint_inputs(
        &self,
        value: &CollectionValue,
    ) -> Result<Vec<CapabilityRef>, clay_surface::PresentationError>;
    pub fn attach_inputs(&self, inputs: Arc<InputContracts>);
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure>;
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Contract {
    Presentation,
    Call(Nsid),
}
impl Contract {
    pub fn kind(&self) -> PublicationKind;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeclaredPublication {
    pub contract: Contract,
    pub props_schema: Option<clay_collection::LexRef>,
}

pub struct GuestCall {
    pub publication: String,
    pub request: Vec<u8>,
    pub reply: oneshot::Sender<Result<Vec<u8>, CallError>>,
}

pub struct GuestCallTarget { /* private fields */ }
impl GuestCallTarget {
    pub fn new(publication: String, calls: mpsc::UnboundedSender<GuestCall>) -> Self;
}
impl CallTarget for GuestCallTarget;

pub struct InFlightCall(_);
impl Drop for InFlightCall;

#[derive(Clone, Default)]
pub struct InFlightCalls(_);
impl InFlightCalls {
    pub fn start(&self) -> InFlightCall;
    pub fn count(&self) -> usize;
    pub async fn drained(&self);
}

pub struct InputContracts {
    pub validator: Arc<dyn ValueValidator>,
    pub endpoints: BTreeMap<MicroId, BTreeMap<String, DeclaredPublication>>,
}

pub struct PresentationComponent { /* private fields */ }
impl PresentationComponent {
    pub fn owner(&self) -> &Instance;
    pub fn component(
        &self,
    ) -> Result<clay_surface::MountTarget<ComponentRef>, CapabilityFailure>;
    pub fn is_revoked(&self) -> bool;
    pub fn revocation(&self) -> Revocation;
    pub fn prop_input(
        &self,
        body: Vec<u8>,
        links: &[&CapabilityRef],
    ) -> Result<CollectionValue, CapabilityFailure>;
    pub fn props(&self) -> Option<PropsFeed>;
    pub fn set_props(&self, next: CollectionValue) -> Result<(), CapabilityFailure>;
}
impl Drop for PresentationComponent;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PublicationEndpoint {
    pub micro: MicroId,
    pub publication: String,
    pub contract: Contract,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationKind {
    Call,
    Presentation,
}

pub struct PublishedCapability { /* private fields */ }
impl PublishedCapability {
    pub fn publication(&self) -> CapabilityPublication;
    pub fn reference(&self) -> Result<CapabilityRef, CapabilityFailure>;
    pub fn revoke(&self);
}
impl Drop for PublishedCapability;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RefStatus {
    Live,
    Dormant,
    Disabled,
    Faulted,
    Unavailable,
    Revoked,
}

pub struct Revocation { /* private fields */ }
impl Revocation {
    pub async fn wait(mut self);
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RowAttachment {
    Bound(CapabilityPublication),
    Endpoint(PublicationEndpoint),
}

pub fn admit_publications(
    declared: &BTreeMap<String, DeclaredPublication>,
    returned: impl IntoIterator<Item = (String, PublishedCapability)>,
) -> Result<BTreeMap<String, PublishedCapability>, String>;
```

## clay_guest_session::collections

```rust
pub const CAPABILITY_ATTACHMENT_TAG: u64 = 43000;
pub const CAPABILITY_PAGE_BYTES: usize = 32;

pub type Bytes = Vec<u8>;

pub type BytesPage = Page<Bytes, Stamped<Option<CollectionValue>>>;

pub type BytesProjection = Projection<
    Bytes,
    Stamped<Option<CollectionValue>>,
    BytesSource,
>;

pub type BytesRegistrations = RegistrationCollection<
    Bytes,
    CollectionValue,
    BytesSource,
>;

pub type BytesScope = RegistrationScope<Bytes, CollectionValue, BytesSource>;

#[derive(Clone, Debug)]
pub struct BytesSource;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CollectionLimits {
    pub readers: usize,
    pub writers: usize,
    pub key_bytes: usize,
    pub value_bytes: usize,
    pub capabilities_per_value: usize,
    pub rows_per_writer: usize,
    pub selector_bytes: usize,
    pub cursor_bytes: usize,
    pub page_bytes: usize,
    pub max_transactions: u32,
    pub max_changes: u32,
    pub max_poll_timeout: Duration,
}
impl Default for CollectionLimits;

#[derive(Clone)]
pub struct CollectionReader { /* private fields */ }
impl CollectionReader {
    pub fn acquire(
        &self,
        selector: Bytes,
        resume: Option<Cursor>,
    ) -> Result<ProjectionReader, AcquireError>;
}

#[derive(Clone)]
pub struct CollectionSession { /* private fields */ }
impl CollectionSession {
    pub fn with_validator(
        mut self,
        validator: Arc<dyn crate::values::ValueValidator>,
    ) -> Self;
    pub fn new(host: Host, instance: Instance, limits: CollectionLimits) -> Self;
    pub fn grant(
        &self,
        projection: BytesProjection,
    ) -> Result<CollectionReader, AccessError>;
    pub fn reader_count(&self) -> usize;
    pub fn grant_writer(
        &self,
        grant: clay_host::Grant<BytesRegistrations>,
    ) -> Result<RegistrationWriter, AccessError>;
    pub fn writer_count(&self) -> usize;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CollectionValue {
    pub body: Bytes,
    pub attachments: Vec<RowAttachment>,
}
impl CollectionValue {
    pub fn plain(body: Bytes) -> Self;
    pub fn byte_len(&self) -> usize;
}

#[derive(Clone)]
pub struct ProjectionReader { /* private fields */ }
impl ProjectionReader {
    pub fn cancel(&self);
    pub fn poll_timeout(&self, requested: Duration) -> Duration;
    pub async fn read(
        &self,
        committed: Option<Cursor>,
        limits: ReadLimits,
        timeout: impl Future<Output = ()>,
    ) -> Result<BytesPage, ReadFailure>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadFailure {
    Read(ReadError),
    Busy,
    PageLimit,
}
impl From<ReadError> for ReadFailure;

pub struct RegistrationWriter { /* private fields */ }
impl RegistrationWriter {
    pub fn put(
        &self,
        key: Bytes,
        basis: WriteBasis,
        value: Bytes,
    ) -> Result<Stamp, WriteFailure>;
    pub fn put_value(
        &self,
        key: Bytes,
        basis: WriteBasis,
        value: CollectionValue,
    ) -> Result<Stamp, WriteFailure>;
    pub fn delete(&self, key: Bytes, basis: WriteBasis) -> Result<Stamp, WriteFailure>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WriteFailure {
    Conflict { current: Option<Stamp> },
    Revoked,
    KeyTooLarge,
    ValueTooLarge,
    RowLimit,
    InvalidAttachment,
    InvalidValue,
    CapabilityLimit,
}
impl From<MutationError> for WriteFailure;

pub async fn durable_bytes_registrations<
    St: clay_store::OrderedStore + Send + Sync + 'static,
>(
    store: Arc<St>,
    collection_id: Bytes,
    replay_capacity: NonZeroUsize,
    runtime_epoch: [u64; 2],
) -> Result<BytesRegistrations, clay_store::StoreError>;
pub fn attachment_indices(body: &[u8]) -> Option<Vec<usize>>;
pub fn bytes_registrations(
    replay_capacity: NonZeroUsize,
    runtime_epoch: [u64; 2],
) -> BytesRegistrations;
pub fn durable_codec() -> DurableCodec<Bytes, CollectionValue>;
```

## clay_guest_session::egress

```rust
pub const DISPATCH_AUTHORITY: &str = "dispatch.local";

pub trait DispatchEgress: Send + Sync + 'static {
    fn send(
        &self,
        request: http::Request<EgressBody>,
    ) -> BoxFuture<'static, http::Response<EgressBody>>;
}

pub type EgressBody = UnsyncBoxBody<Bytes, std::io::Error>;
```

## clay_guest_session::lifecycle_conformance

`#[cfg(feature = "test-utils")]`

```rust
pub trait GuestIncarnations: Incarnations {
    fn mount(runtime: &Self::Runtime, publication: &str) -> Result<Box<dyn Any>, String>;
    fn mount_inputs(
        runtime: &Self::Runtime,
        input: clay_surface::PropsSnapshot,
    ) -> (clay_surface::SurfaceSession, Box<dyn Fn() -> String>);
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GuestResidue {
    pub table_empty: bool,
    pub publications: usize,
    pub references: usize,
    pub proxies: usize,
    pub readers: usize,
    pub writers: usize,
    pub calls: usize,
}
impl GuestResidue {
    pub const NONE: Self = _;
    pub fn of(
        table_empty: bool,
        capabilities: &CapabilitySession,
        collections: &CollectionSession,
    ) -> Self;
}

pub trait Incarnations: 'static {
    type Runtime: 'static;
    fn initialize(
        self: Rc<Self>,
        host: Host,
        instance: Instance,
        context: InitialContext,
    ) -> LocalFuture<'static, Result<(Self::Runtime, LocalFuture<'static, ()>), String>>;
    fn publications(runtime: &Self::Runtime) -> BTreeMap<String, CapabilityPublication>;
    fn inspect(runtime: &Self::Runtime) -> GuestResidue;
    fn calls_in_flight(runtime: &Self::Runtime) -> InFlightCalls;
    fn close(
        runtime: Self::Runtime,
    ) -> LocalFuture<'static, (Result<(), String>, GuestResidue)>;
}

pub async fn calls_reenter_their_provider<E: Incarnations>(engine: E);
pub async fn context_collections_and_calls<E: Incarnations>(engine: E);
pub async fn context_follows_a_provider<E: Incarnations>(engine: E);
pub async fn context_peers_demanding_each_other_fail_as_unavailable<E: Incarnations>(
    engine: E,
);
pub async fn context_peers_retaining_each_other_close_together<E: Incarnations>(
    engine: E,
);
pub async fn context_retains_a_call<E: Incarnations>(engine: E);
pub async fn context_sees_a_closed_provider_revoked<E: Incarnations>(engine: E);
pub async fn disable_with_calls_in_flight_revokes_callers<E: Incarnations>(engine: E);
pub async fn dropped_call_finishes_in_the_guest_without_leaks<E: GuestIncarnations>(
    engine: E,
);
pub async fn failed_registration_initialization_publishes_nothing<E: Incarnations>(
    engine: E,
);
pub async fn failing_provider_publishes_nothing<E: Incarnations>(engine: E);
pub async fn guest_trap_fails_outstanding_calls<E: GuestIncarnations>(engine: E);
pub async fn lazy_references_activate_retain_and_release<E: Incarnations>(engine: E);
pub async fn leased_provider_closes_when_idle<E: Incarnations>(engine: E);
pub async fn many_overlapping_calls_complete<E: Incarnations>(engine: E);
pub async fn overlapping_calls_complete_out_of_order<E: Incarnations>(engine: E);
pub async fn provider_consumer_graph<E: Incarnations>(engine: E);
pub async fn registration_scope_ownership<E: Incarnations>(engine: E);
pub async fn shutdown_with_calls_in_flight_revokes_callers<E: Incarnations>(engine: E);
pub async fn sync_exports_interleave_with_suspended_calls<E: GuestIncarnations>(
    engine: E,
);
pub async fn undeclared_publications_fail_initialization<E: Incarnations>(engine: E);
pub async fn view_props_callback_dispatch<E: Incarnations>(engine: E);
pub async fn view_props_engine<E: GuestIncarnations>(engine: E);
```

## clay_guest_session::presentation

```rust
pub struct Placement { /* private fields */ }
impl Placement {
    pub fn new(
        writer: Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        revoked: Arc<AtomicBool>,
    ) -> Self;
    pub fn surface_identity(&self) -> Option<u64>;
}

pub struct PresentationHost { /* private fields */ }
impl PresentationHost {
    pub const MAX_SURFACE_HANDLES: usize = 1024;
    pub const MAX_COMPONENT_HANDLES: usize = 1024;
    pub fn new(host: Host, instance: Instance) -> Self;
    pub fn host(&self) -> &Host;
    pub fn instance(&self) -> &Instance;
    pub fn check(&self) -> Result<(), AccessError>;
    pub fn surface_handles(&self) -> usize;
    pub fn component_handles(&self) -> usize;
    pub fn admit_components(&mut self, count: usize) -> Result<(), PresentationError>;
    pub fn release_component(&mut self);
    pub fn open(
        &mut self,
        placement: &mut Placement,
    ) -> Result<Surface, PresentationError>;
    pub fn admit<R>(
        &self,
        surface: &Surface,
        edits: &[Mutation<R>],
    ) -> Result<(), PresentationError>;
    pub fn apply(
        &self,
        surface: &Surface,
        edits: &[Mutation<clay_surface::MountTarget<ComponentRef>>],
    ) -> Result<u64, PresentationError>;
    pub fn element_command(
        &self,
        surface: &Surface,
        element: clay_surface::NodeId,
        command: ElementCommand,
    ) -> Result<(), PresentationError>;
    pub fn retain(&mut self, surface: &Surface) -> Result<Surface, PresentationError>;
    pub fn identity(&self, surface: &Surface) -> Result<u64, AccessError>;
    pub fn release_surface(&mut self);
}

#[derive(Clone)]
pub struct Surface { /* private fields */ }
impl Surface {
    pub fn identity(&self) -> u64;
    pub fn writer(
        &self,
    ) -> &Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>;
}
impl Drop for Surface;

pub fn ingress_budget<R>(edits: &[Mutation<R>]) -> Result<(), &'static str>;
pub fn map_mutations<R, C, E>(
    edits: Vec<Mutation<R>>,
    mut resolve: impl FnMut(R) -> Result<C, E>,
) -> Result<Vec<Mutation<C>>, E>;
```

## clay_guest_session::values

```rust
pub trait ValueValidator: Send + Sync {
    fn validate(
        &self,
        schema: &LexRef,
        body: &ciborium::Value,
        attachments: &[RowAttachment],
    ) -> Result<(), String>;
}

pub fn validate_row(
    validator: &dyn ValueValidator,
    contract: &CollectionContract,
    limits: CollectionLimits,
    key: &[u8],
    value: Option<&CollectionValue>,
) -> Result<(), WriteFailure>;
```
