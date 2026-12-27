# Public API of `daytxt_native`

Written by `cargo x guardrails api --package daytxt_native --bless`.

External crates in signatures: none.

## daytxt_native

```rust
pub use clay_mdk::host::set_component_cache_directory;
pub use daytxt_core::CompositionRuntime;

pub static SYSTEM_BACK: SystemBack = _;

#[cfg(any(feature = "blitz", feature = "wry"))]
pub type InsetsSource = Callback<f64, Insets>;

pub type MicroEgresses<'a> = &'a dyn Fn(&str) -> Option<Arc<dyn DispatchEgress>>;

pub struct NodeHost {
    pub root: PathBuf,
    pub serve: bool,
    pub pairing_directories: Vec<PathBuf>,
}

pub trait PackageEngine: Fn(
        Resources,
        clay_mdk::MicroId,
        clay_mdk::MicroManifest,
        CollectionBindings,
        Option<Arc<dyn DispatchEgress>>,
        Vec<u8>,
    ) -> Rc<dyn Factory<CapabilityPublication>> + Clone + 'static { .. }

#[derive(Clone)]
pub struct PackageFiles {
    pub origin: String,
    pub manifest_json: Vec<u8>,
    pub component: Vec<u8>,
}

pub type ReadyView = Callback<Signal<Option<CompositionRuntime>>, Element>;

pub type RuntimeLoader = Callback<
    (),
    Pin<Box<dyn Future<Output = Result<CompositionRuntime, String>>>>,
>;

pub struct SystemBack { /* private fields */ }
impl SystemBack {
    pub fn request(&self) -> bool;
}

#[cfg(feature = "wry")]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Viewport {
    pub width: f64,
    pub height: f64,
    pub scale: f64,
}

#[cfg(feature = "wry")]
pub type ViewportSource = Callback<(), Viewport>;

#[cfg(feature = "blitz")]
pub fn BlitzApplication(
    runtime: Signal<Option<CompositionRuntime>>,
    insets: Option<InsetsSource>,
) -> Element;
#[cfg(feature = "wry")]
pub fn WryApplication(
    runtime: Signal<Option<CompositionRuntime>>,
    insets: Option<InsetsSource>,
    viewport: Option<ViewportSource>,
) -> Element;
pub async fn hosted_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
    packages: Vec<PackageFiles>,
    package_errors: Vec<String>,
    engine: impl PackageEngine,
    host: NodeHost,
) -> Result<CompositionRuntime, String>;
pub async fn native_runtime<St: OrderedStore + Send + Sync + 'static>(
    store: Arc<St>,
    node_micros: Vec<InstalledMicro>,
    packages: Vec<PackageFiles>,
    cartridges: &[clay_node::CartridgeMicro],
    package_errors: Vec<String>,
    engine: impl PackageEngine,
    egresses: MicroEgresses<'_>,
) -> Result<CompositionRuntime, clay_store::StoreError>;
pub async fn open_store(path: &Path) -> Result<clay_store::SqliteStore, String>;
pub fn Shell(load: RuntimeLoader, ready: ReadyView) -> Element;
pub fn runtime_loader<Fut>(build: impl Fn() -> Fut + 'static) -> RuntimeLoader
where
    Fut: Future<Output = Result<CompositionRuntime, String>> + 'static;
pub fn standalone_wasmtime() -> clay_mdk::host::WasmEngine;
pub fn wasmtime_engine(engine: clay_mdk::host::WasmEngine) -> impl PackageEngine;

impl<F> PackageEngine for F
where
    F: Fn(
            Resources,
            clay_mdk::MicroId,
            clay_mdk::MicroManifest,
            CollectionBindings,
            Option<Arc<dyn DispatchEgress>>,
            Vec<u8>,
        ) -> Rc<dyn Factory<CapabilityPublication>> + Clone + 'static;
```
