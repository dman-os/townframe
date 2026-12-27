# Public API of `clay_rt_wcmp`

Written by `cargo x guardrails api --package clay_rt_wcmp --bless`.

External crates in signatures: `tokio`, `wcmp`.

## clay_rt_wcmp

```rust
pub use bindings::townframe::dayframe::presentation as wit_presentation;
pub use clay_guest_session::InitialContext;
pub use clay_guest_session::InitializationFailure;
pub use clay_guest_session::Placement as WcmpPlacement;
pub use clay_guest_session::Surface as WcmpSurface;

#[derive(Debug, thiserror::Error)]
pub enum ActivationError {
    Access(clay_host::AccessError),
    Initialization(String),
    Refused(InitializationFailure),
}

pub struct WcmpComponentRef(_);

pub struct WcmpPackage { /* private fields */ }
impl WcmpPackage {
    pub async fn load(engine: Engine, bytes: &[u8]) -> Result<Self, String>;
}

#[derive(Clone)]
pub struct WcmpRuntime { /* private fields */ }
impl WcmpRuntime {
    pub async fn initialize(
        host: &Host,
        instance: Instance,
        package: &WcmpPackage,
        context: InitialContext,
    ) -> Result<(Self, impl Future<Output = ()> + 'static), ActivationError>;
    pub fn publications(&self) -> BTreeMap<String, CapabilityPublication>;
    pub async fn close(&self) -> Result<(), String>;
    pub fn mount(
        &self,
        publication: &str,
        writer: Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        initial: Option<clay_surface::PropsSnapshot>,
    ) -> Result<SurfaceSession, PresentationError>;
}

pub struct WcmpStoreState {
    pub table: ResourceTable,
    pub documents: DocumentSession,
    pub collections: CollectionSession,
    pub capabilities: clay_guest_session::capabilities::CapabilitySession,
    pub presentation: clay_guest_session::PresentationHost,
    /* private fields */
}
#[cfg(feature = "test-utils")]
impl WcmpStoreState {
    pub fn detached(
        host: Host,
        instance: Instance,
        limits: DocumentLimits,
    ) -> Result<(Self, mpsc::Receiver<Work>), clay_host::AccessError>;
    pub fn grant_components(
        &mut self,
        components: &[ComponentRef],
    ) -> Result<Vec<Resource<WcmpComponentRef>>, PresentationError>;
    pub fn calls_in_flight(&self) -> &InFlightCalls;
}
impl cap_wit::Host for WcmpStoreState;
impl cap_wit::HostCallBinding for WcmpStoreState;
impl cap_wit::HostCapabilityRef for WcmpStoreState;
impl cap_wit::HostPresentationComponent for WcmpStoreState;
impl cap_wit::HostPublishedCapability for WcmpStoreState;
impl registration_wit::Host for WcmpStoreState;
impl registration_wit::HostRegistrationWriter for WcmpStoreState;
impl wasi::http::HasHttp for WcmpStoreState;
impl wit::Host for WcmpStoreState;
impl wit::HostCollectionReader for WcmpStoreState;
impl wit::HostDocumentAccess for WcmpStoreState;
impl wit::HostDocumentWatch for WcmpStoreState;
impl wit::HostOperation for WcmpStoreState;
impl wit::HostProjectionLease for WcmpStoreState;
impl wit_presentation::Host for WcmpStoreState;
impl wit_presentation::HostComponentRef for WcmpStoreState;
impl wit_presentation::HostMountPoint for WcmpStoreState;
impl wit_presentation::HostSurface for WcmpStoreState;

pub fn convert_element_command(
    command: wit_presentation::ElementCommand,
) -> ElementCommand;
pub fn convert_mutation(
    mutation: wit_presentation::Mutation,
) -> Mutation<Resource<WcmpComponentRef>>;
pub fn first_poll<F: Future>(
    call: F,
    waker: &Waker,
    export: impl std::fmt::Display,
) -> F::Output;
```

## clay_rt_wcmp::test_utils

`#[cfg(feature = "test-utils")]`

```rust
pub use crate::WcmpStoreState;
pub use crate::convert_mutation;
pub use crate::documents::wit;
pub use crate::wit_presentation;
pub use wcmp_wasi::define as define_wasi;

pub async fn close_inspecting<R>(
    runtime: &crate::WcmpRuntime,
    inspect: impl FnOnce(&WcmpStoreState) -> R,
) -> (Result<(), String>, R);
pub fn inspect<R>(
    runtime: &crate::WcmpRuntime,
    inspect: impl FnOnce(&WcmpStoreState) -> R,
) -> R;
pub fn receipt_to_wire(receipt: OperationReceipt) -> wit::OperationReceipt;
pub fn resolve_component(
    table: &wcmp::ResourceTable,
    reference: &wcmp::Resource<crate::WcmpComponentRef>,
) -> wcmp::Result<clay_surface::MountTarget<clay_host::ComponentRef>>;
```
