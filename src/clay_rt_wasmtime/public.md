# Public API of `clay_rt_wasmtime`

Written by `cargo x guardrails api --package clay_rt_wasmtime --bless`.

External crates in signatures: none.

## clay_rt_wasmtime

```rust
pub use clay_guest_session::InitialContext;
pub use clay_guest_session::InitializationFailure;

#[derive(Debug, thiserror::Error)]
pub enum ActivationError {
    Access(clay_host::AccessError),
    Initialization(String),
    Refused(InitializationFailure),
}

pub struct WasmComponentRef(_);

#[derive(Clone)]
pub struct WasmEngine { /* private fields */ }
impl WasmEngine {
    pub fn new(engine: Engine) -> Result<Self, String>;
}

#[derive(Clone)]
pub struct WasmPackage { /* private fields */ }
impl WasmPackage {
    pub async fn from_env(engine: &WasmEngine, name: &str) -> Result<Self, String>;
    pub async fn from_bytes(
        engine: &WasmEngine,
        bytes: Vec<u8>,
    ) -> Result<Self, String>;
}

#[derive(Clone)]
pub struct WasmRuntime { /* private fields */ }
impl WasmRuntime {
    pub async fn initialize(
        host: &Host,
        instance: Instance,
        package: &WasmPackage,
        context: InitialContext,
    ) -> Result<
        (Self, impl std::future::Future<Output = ()> + 'static),
        ActivationError,
    >;
    pub fn publications(&self) -> BTreeMap<String, CapabilityPublication>;
    pub async fn close(&self) -> Result<(), String>;
    pub fn mount(
        &self,
        publication: &str,
        writer: Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        initial: Option<clay_surface::PropsSnapshot>,
    ) -> Result<SurfaceSession, PresentationError>;
    pub fn exhaust_fuel(&self);
    pub fn fuel_budget(&self) -> Arc<AtomicU64>;
}

pub fn set_component_cache_directory(directory: PathBuf);
```
