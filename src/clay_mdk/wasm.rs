//! Wasmtime guest assembly: the engine-backed twin of [`crate::native::factory`]. A wasm guest
//! renders into a wire surface instead of a host-linked view, so this backend is bound to the
//! Dioxus adapter's surface registry; its authoring vocabulary stays the MDK's. The shared
//! incarnation logic lives in [`crate::engine`]; this module only says how Wasmtime
//! initializes, mounts, and closes a guest.
use std::collections::BTreeMap;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;

use clay_guest_session::InitialContext;
use clay_guest_session::capabilities::CapabilityPublication;
use clay_guest_session::egress::DispatchEgress;
use clay_host::ComponentRef;
use clay_host::Factory;
use clay_host::Host;
use clay_host::Instance;
use clay_host::LocalFuture;
pub use clay_rt_wasmtime::WasmEngine;
pub use clay_rt_wasmtime::WasmPackage;
use clay_rt_wasmtime::WasmRuntime;
pub use clay_rt_wasmtime::set_component_cache_directory;
use clay_surface::PresentationError;
use clay_surface::SurfaceSession;
use clay_surface::SurfaceSink;

use crate::engine::Engine;
use crate::engine::PackageSource;
use crate::engine::Started;
use crate::manifest::MicroId;
use crate::manifest::MicroManifest;
use crate::native::CollectionBindings;
use crate::native::Resources;

struct Wasmtime;

impl Engine for Wasmtime {
    type Package = WasmPackage;
    type Runtime = WasmRuntime;

    fn initialize(
        host: Host,
        instance: Instance,
        package: WasmPackage,
        context: InitialContext,
    ) -> Started<Self> {
        Box::pin(async move {
            let (runtime, driver) = WasmRuntime::initialize(&host, instance, &package, context)
                .await
                .map_err(|error| error.to_string())?;
            let driver: LocalFuture<'static, ()> = Box::pin(driver);
            Ok((runtime, driver))
        })
    }

    fn publications(runtime: &WasmRuntime) -> BTreeMap<String, CapabilityPublication> {
        runtime.publications()
    }

    fn mount(
        runtime: &WasmRuntime,
        publication: &str,
        writer: Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        initial: Option<clay_surface::PropsSnapshot>,
    ) -> Result<SurfaceSession, PresentationError> {
        runtime.mount(publication, writer, initial)
    }

    fn close(runtime: WasmRuntime) -> LocalFuture<'static, Result<(), String>> {
        Box::pin(async move { runtime.close().await })
    }
}

/// Turn a wasm micro (identity + manifest + package source) into a supervisor factory. The package is
/// compiled inside the async initialization, not at composition-construction time, and a
/// source error (fetch, compile, missing artifact) is an initialization failure the supervisor
/// retains as `Faulted` until retried, never a shell panic. The composition root calls this;
/// micro crates never build factories themselves.
///
/// `egress` answers the guest's `wasi:http` requests to `dispatch.local` as this micro's actor
/// (see [`DispatchEgress`]); with `None` every such request is refused and the micro can call no
/// node method.
pub fn factory<Fut>(
    resources: Resources,
    micro: MicroId,
    manifest: MicroManifest,
    bindings: CollectionBindings,
    egress: Option<Arc<dyn DispatchEgress>>,
    package: impl Fn() -> Fut + 'static,
) -> Rc<dyn Factory<CapabilityPublication>>
where
    Fut: Future<Output = Result<WasmPackage, String>> + 'static,
{
    let package: PackageSource<Wasmtime> = Rc::new(move || Box::pin(package()));
    crate::engine::factory::<Wasmtime>(resources, micro, manifest, bindings, package, egress)
}

#[cfg(test)]
mod tests;
