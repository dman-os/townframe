//! Wasmtime host adapter for WIT `presentation-client` micro components.
//!
//! Each activated micro [`Instance`] owns an isolated `wasmtime::Store` so a guest trap never
//! taints sibling micros or a later re-enabled incarnation. If a guest traps during `mount` or
//! `dispatch`, the adapter immediately withdraws the surface and closes the micro's [`Instance`],
//! which revokes its [`clay_host::ComponentRef`] and any host collections bound to that instance.

mod collections;
mod documents;
mod egress;

use clay_guest_session::DocumentSession;
pub use clay_guest_session::InitialContext;
pub use clay_guest_session::InitializationFailure;
use clay_guest_session::Limits as DocumentLimits;
use clay_guest_session::Placement;
use clay_guest_session::PresentationHost;
use clay_guest_session::Surface;
use clay_guest_session::Work;
use clay_guest_session::capabilities::CallError;
use clay_guest_session::capabilities::CapabilityFailure;
use clay_guest_session::capabilities::CapabilityPublication;
use clay_guest_session::capabilities::GuestCall;
use clay_guest_session::capabilities::InFlightCall;
use clay_guest_session::capabilities::InFlightCalls;
use clay_guest_session::capabilities::PublishedCapability;
use clay_guest_session::presentation::map_mutations;
use clay_host::ComponentRef;
use clay_host::Host;
use clay_host::Instance;
use clay_surface::AttributeValue;
use clay_surface::ElementAction;
use clay_surface::ElementCommand;
use clay_surface::ElementRead;
use clay_surface::Event;
use clay_surface::EventResponse;
use clay_surface::Mutation;
use clay_surface::PresentationError;
use clay_surface::ScrollAlign;
use clay_surface::ScrollBehavior;
use clay_surface::ScrollIntoView;
use clay_surface::ScrollOffsets;
use clay_surface::SurfaceSession;
use clay_surface::SurfaceSink;
use tokio::sync::oneshot;

#[derive(Debug, thiserror::Error)]
pub enum ActivationError {
    #[error(transparent)]
    Access(#[from] clay_host::AccessError),
    #[error("Wasm initialization failed: {0}")]
    Initialization(String),
    /// The guest declined to initialize under this configuration (no trap).
    #[error("guest refused initialization: {0}")]
    Refused(#[from] InitializationFailure),
}
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;
use tokio::sync::mpsc;
use wasmtime_wasi::WasiCtx;
use wasmtime_wasi::WasiCtxView;
use wasmtime_wasi::WasiView;
use wasmtime_wasi_http::WasiHttpCtx;
use wasmtime_wasi_http::WasiHttpCtxView;
use wasmtime_wasi_http::WasiHttpView;

/// Marks a presentation call that suspended on its first poll: a guest contract violation
/// (the sync exports promise a decision before the listener closure returns), handled at
/// every call site exactly like a trap — withdraw the surface, close the instance.
#[derive(Debug, thiserror::Error)]
#[error("guest presentation call suspended on its first poll")]
pub(crate) struct Suspended;

/// Why a guest entry failed, for the fault the supervisor reports. Wasmtime's error is a chain:
/// the outermost link is only the context `error while executing at wasm backtrace:` (whose
/// text holds the guest frames) and the root cause is the trap itself (`all fuel consumed by
/// WebAssembly`, `wasm trap: unreachable`, or a host error the guest called into). `{:#}` of
/// the error prints just the outermost link, which is how a trap used to read as no reason at
/// all, so the chain is walked here, root cause first.
pub(crate) fn trap_reason(error: &wasmtime::Error) -> String {
    let mut links = error.chain().map(ToString::to_string).collect::<Vec<_>>();
    links.reverse();
    links.join("; ")
}

/// Test probe: how many presentation calls hit [`Suspended`] (i.e. returned `Pending`)
/// rather than completing or failing on the first poll. The W2 spike asserts a guest that
/// blocks inside `dispatch` fails with the engine's `CannotBlock` (`Ready(Err)`) and never
/// increments this counter.
#[cfg(test)]
pub(crate) fn suspended_count() -> u64 {
    SUSPENDED.load(Ordering::Relaxed)
}

#[cfg(test)]
static SUSPENDED: AtomicU64 = AtomicU64::new(0);

/// Drive a presentation or document call to completion on its first poll. The WIT world has no
/// async export (ADR 018 §3); WASI p3 lifts the *imports* through component-model async, which
/// forces async `call_*` bindings. A conforming guest that blocks inside a sync-typed call fails
/// with the spec's `CannotBlock` cause on the first poll (`Ready(Err)`); a guest that actually
/// suspends returns `Pending` and is treated as [`Suspended`], i.e. as a trap. Either way the
/// caller withdraws the surface and closes the instance — never a host panic.
pub(crate) fn first_poll<F: Future>(call: F, waker: &Waker) -> Result<F::Output, Suspended> {
    match std::pin::pin!(call).poll(&mut Context::from_waker(waker)) {
        Poll::Ready(output) => Ok(output),
        Poll::Pending => {
            #[cfg(test)]
            SUSPENDED.fetch_add(1, Ordering::Relaxed);
            Err(Suspended)
        }
    }
}

struct IncarnationWake {
    notified: AtomicBool,
    driver: futures::task::AtomicWaker,
}

struct IncarnationCallWake {
    call: Waker,
    incarnation: Arc<IncarnationWake>,
}

impl Wake for IncarnationCallWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.call.wake_by_ref();
        self.incarnation.wake_by_ref();
    }
}

impl IncarnationWake {
    fn new() -> Self {
        Self {
            notified: AtomicBool::new(true),
            driver: futures::task::AtomicWaker::new(),
        }
    }

    async fn wait(&self) {
        std::future::poll_fn(|context| {
            self.driver.register(context.waker());
            if self.notified.swap(false, Ordering::AcqRel) {
                self.driver.register(context.waker());
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await
    }

    /// A waker that wakes `call` and this incarnation's driver.
    fn waker_for(self: &Arc<Self>, call: &Waker) -> Waker {
        Waker::from(Arc::new(IncarnationCallWake {
            call: call.clone(),
            incarnation: Arc::clone(self),
        }))
    }

    /// Drive a host future a guest import is awaiting. Its completion also wakes the
    /// incarnation's driver, so the store task that awaits it is polled again.
    async fn drive<F: Future>(self: &Arc<Self>, call: F) -> F::Output {
        let mut call = std::pin::pin!(call);
        std::future::poll_fn(|context| {
            let result = call
                .as_mut()
                .poll(&mut Context::from_waker(&self.waker_for(context.waker())));
            if result.is_ready() {
                self.wake_by_ref();
            }
            result
        })
        .await
    }

    /// Run one bounded burst of the store's event loop. Whatever host future a store task is
    /// left awaiting keeps this waker, so its wake-up (a clock, a stream, a nested call) sets
    /// the incarnation's `notified` flag and the driver ticks again. Unlike [`Self::drive`] a
    /// finished burst does not wake the driver: it ends because nothing is runnable.
    async fn drive_burst<F: Future>(self: &Arc<Self>, burst: F) -> F::Output {
        let mut burst = std::pin::pin!(burst);
        std::future::poll_fn(|context| {
            burst
                .as_mut()
                .poll(&mut Context::from_waker(&self.waker_for(context.waker())))
        })
        .await
    }
}

impl Wake for IncarnationWake {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notified.store(true, Ordering::Release);
        self.driver.wake();
    }
}

/// host and the runtime can never resolve to two wasmtime copies. The
/// `wasmtime_crate` option below points the generated bindings at the same
/// path instead of a bare `wasmtime::` dependency.
pub(crate) use wash_runtime::wasmtime;

use std::path::PathBuf;
use std::sync::OnceLock;
use wasmtime::Engine;
use wasmtime::Store;
use wasmtime::StoreLimits;
use wasmtime::StoreLimitsBuilder;
use wasmtime::component::Component;
use wasmtime::component::HasSelf;
use wasmtime::component::Linker;
use wasmtime::component::Resource;
use wasmtime::component::ResourceAny;
use wasmtime::component::ResourceTable;

mod bindings {
    wash_runtime::wasmtime::component::bindgen!({
        path: "../clay_guest_session/wit",
        world: "micro-client",
        wasmtime_crate: wash_runtime::wasmtime,
        imports: { default: trappable },
        exports: { default: async },
        with: {
            "townframe:dayframe/presentation.surface": clay_guest_session::Surface,
            "townframe:dayframe/presentation.mount-point": clay_guest_session::Placement,
            "townframe:dayframe/presentation.component-ref": super::WasmComponentRef,
            "townframe:dayframe/documents.document-access": super::documents::WasmDocumentAccess,
            "townframe:dayframe/documents.document-watch": super::documents::WasmDocumentWatch,
            "townframe:dayframe/documents.operation": super::documents::WasmOperation,
            "townframe:dayframe/collections.collection-reader": clay_guest_session::collections::CollectionReader,
            "townframe:dayframe/collections.projection-lease": clay_guest_session::collections::ProjectionReader,
            "townframe:dayframe/collection-registration.registration-writer": clay_guest_session::collections::RegistrationWriter,
            "townframe:dayframe/capability-bank.capability-ref": clay_guest_session::capabilities::CapabilityRef,
            "townframe:dayframe/capability-bank.call-binding": clay_guest_session::capabilities::CallBinding,
            "townframe:dayframe/capability-bank.published-capability": clay_guest_session::capabilities::PublishedCapability,
            "townframe:dayframe/capability-bank.presentation-component": clay_guest_session::capabilities::PresentationComponent,
        },
    });
}

use bindings::MicroClient;
use bindings::exports::townframe::dayframe::presentation_events;
use bindings::townframe::dayframe::presentation::{self as wit_presentation};

pub struct WasmComponentRef(clay_surface::MountTarget<ComponentRef>);

/// The store task of one [`GuestCall`], see [`WasmIncarnation::start_call`].
struct GuestCallTask {
    lifecycle: bindings::exports::townframe::dayframe::micro_lifecycle::Guest,
    publication: String,
    request: Vec<u8>,
    reply: oneshot::Sender<Result<Vec<u8>, CallError>>,
    /// Counts the task as in flight until it ends or the store drops it.
    _in_flight: InFlightCall,
}

impl wasmtime::component::AccessorTask<WasmStoreState> for GuestCallTask {
    async fn run(
        self,
        accessor: &wasmtime::component::Accessor<WasmStoreState>,
    ) -> wasmtime::Result<()> {
        let Self {
            lifecycle,
            publication,
            request,
            reply,
            _in_flight,
        } = self;
        match lifecycle.call_call(accessor, publication, request).await {
            Ok(handled) => {
                // A caller that dropped its call meanwhile just loses the reply: the host
                // cannot cancel a guest task, so the handler ran to completion regardless.
                drop(reply.send(handled.map_err(CallError::Provider)));
                Ok(())
            }
            Err(trap) => {
                drop(reply.send(Err(CallError::Provider(format!(
                    "guest trapped during call: {}",
                    trap_reason(&trap)
                )))));
                Err(trap)
            }
        }
    }
}

struct WasmStoreState {
    wasi: WasiCtx,
    /// `wasi:http/client`, which reaches only `dispatch.local` (see [`egress`]).
    http: WasiHttpCtx,
    http_hooks: egress::Hooks,
    table: ResourceTable,
    documents: DocumentSession,
    collections: clay_guest_session::collections::CollectionSession,
    capabilities: clay_guest_session::capabilities::CapabilitySession,
    collection_wake: Option<Arc<IncarnationWake>>,
    /// Where this incarnation's call publications queue their requests (see [`GuestCall`]).
    calls: mpsc::UnboundedSender<GuestCall>,
    presentation: PresentationHost,
    limits: StoreLimits,
}

#[cfg(test)]
impl WasmStoreState {
    /// A store state for tests that drive host imports directly, with nothing to serve its
    /// call publications: the call queue's receiving end is dropped.
    fn detached(
        host: Host,
        instance: Instance,
        limits: DocumentLimits,
    ) -> Result<(Self, mpsc::Receiver<Work>), clay_host::AccessError> {
        Self::new(host, instance, limits, mpsc::unbounded_channel().0)
    }

    /// Push component handles the way a capability redemption does (and under its limit), for
    /// tests that drive the presentation imports with handles of their own.
    fn grant_components(
        &mut self,
        components: &[ComponentRef],
    ) -> Result<Vec<Resource<WasmComponentRef>>, PresentationError> {
        self.presentation.admit_components(components.len())?;
        let table = &mut self.table;
        Ok(components
            .iter()
            .map(|&reference| {
                table
                    .push(WasmComponentRef(reference.into()))
                    .expect("bounded component resource table")
            })
            .collect())
    }
}

impl WasiHttpView for WasmStoreState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.http_hooks,
        }
    }
}

impl WasiView for WasmStoreState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasmStoreState {
    fn new(
        host: Host,
        instance: Instance,
        limits: DocumentLimits,
        calls: mpsc::UnboundedSender<GuestCall>,
    ) -> Result<(Self, mpsc::Receiver<Work>), clay_host::AccessError> {
        let (documents, incoming) = DocumentSession::new(host.clone(), instance.clone(), limits)?;
        let presentation = PresentationHost::new(host.clone(), instance.clone());
        let collections = clay_guest_session::collections::CollectionSession::new(
            host.clone(),
            instance.clone(),
            clay_guest_session::collections::CollectionLimits::default(),
        );
        let capabilities = clay_guest_session::capabilities::CapabilitySession::new(
            host,
            instance,
            clay_guest_session::capabilities::CapabilityLimits::default(),
        );
        let mut wasi = WasiCtx::builder();
        wasi.inherit_stderr();
        Ok((
            Self {
                wasi: wasi.build(),
                http: WasiHttpCtx::new(),
                http_hooks: egress::Hooks::default(),
                table: ResourceTable::new(),
                documents,
                collections,
                capabilities,
                collection_wake: None,
                calls,
                presentation,
                limits: StoreLimitsBuilder::new()
                    .memory_size(64 * 1024 * 1024)
                    .table_elements(8192)
                    .build(),
            },
            incoming,
        ))
    }
}

fn convert_attribute_value(value: wit_presentation::AttributeValue) -> AttributeValue {
    match value {
        wit_presentation::AttributeValue::Text(text) => AttributeValue::Text(text),
        wit_presentation::AttributeValue::Float(float) => AttributeValue::Float(float),
        wit_presentation::AttributeValue::Int(int) => AttributeValue::Int(int),
        wit_presentation::AttributeValue::Boolean(bool) => AttributeValue::Boolean(bool),
        wit_presentation::AttributeValue::None => AttributeValue::None,
    }
}

fn convert_mutation(mutation: wit_presentation::Mutation) -> Mutation<Resource<WasmComponentRef>> {
    match mutation {
        wit_presentation::Mutation::PushId(id) => Mutation::PushId(id),
        wit_presentation::Mutation::SetId(id) => Mutation::SetId(id),
        wit_presentation::Mutation::Child(index) => Mutation::Child(index),
        wit_presentation::Mutation::Pop => Mutation::Pop,
        wit_presentation::Mutation::CreateElement((tag, ns)) => Mutation::CreateElement((tag, ns)),
        wit_presentation::Mutation::CreateText(value) => Mutation::CreateText(value),
        wit_presentation::Mutation::MountComponent(reference) => {
            Mutation::MountComponent(reference)
        }
        wit_presentation::Mutation::CloneNode => Mutation::CloneNode,
        wit_presentation::Mutation::AppendChildren(m) => Mutation::AppendChildren(m),
        wit_presentation::Mutation::ReplaceWith(m) => Mutation::ReplaceWith(m),
        wit_presentation::Mutation::InsertAfter(m) => Mutation::InsertAfter(m),
        wit_presentation::Mutation::InsertBefore(m) => Mutation::InsertBefore(m),
        wit_presentation::Mutation::SetAttribute((name, ns, value)) => {
            Mutation::SetAttribute((name, ns, convert_attribute_value(value)))
        }
        wit_presentation::Mutation::SetText(value) => Mutation::SetText(value),
        wit_presentation::Mutation::SetStyleSheet(sheet) => Mutation::SetStyleSheet(sheet),
        wit_presentation::Mutation::AddEventListener(name) => Mutation::AddEventListener(name),
        wit_presentation::Mutation::RemoveEventListener(name) => {
            Mutation::RemoveEventListener(name)
        }
        wit_presentation::Mutation::Remove => Mutation::Remove,
    }
}

fn convert_element_command(command: wit_presentation::ElementCommand) -> ElementCommand {
    use wit_presentation::ElementAction as Wire;
    let behavior = |behavior| match behavior {
        wit_presentation::ScrollBehavior::Instant => ScrollBehavior::Instant,
        wit_presentation::ScrollBehavior::Smooth => ScrollBehavior::Smooth,
    };
    let align = |align| match align {
        wit_presentation::ScrollAlign::Start => ScrollAlign::Start,
        wit_presentation::ScrollAlign::Center => ScrollAlign::Center,
        wit_presentation::ScrollAlign::End => ScrollAlign::End,
        wit_presentation::ScrollAlign::Nearest => ScrollAlign::Nearest,
    };
    ElementCommand {
        request: command.request,
        action: match command.action {
            Wire::Scroll(to) => ElementAction::Scroll(ScrollOffsets {
                left: to.left,
                top: to.top,
                behavior: behavior(to.behavior),
            }),
            Wire::ScrollIntoView(view) => ElementAction::ScrollIntoView(ScrollIntoView {
                behavior: behavior(view.behavior),
                vertical: align(view.vertical),
                horizontal: align(view.horizontal),
            }),
            Wire::SetFocus(focus) => ElementAction::SetFocus(focus),
            Wire::Read(what) => ElementAction::Read(match what {
                wit_presentation::ElementRead::ClientRect => ElementRead::ClientRect,
                wit_presentation::ElementRead::ScrollOffset => ElementRead::ScrollOffset,
                wit_presentation::ElementRead::ScrollSize => ElementRead::ScrollSize,
            }),
        },
    }
}

fn convert_error(error: PresentationError) -> wit_presentation::PresentationError {
    match error {
        PresentationError::InputUnavailable => {
            wit_presentation::PresentationError::Unsupported(error.to_string())
        }
        PresentationError::Revoked => wit_presentation::PresentationError::Revoked,
        PresentationError::Unsupported(msg) => {
            wit_presentation::PresentationError::Unsupported(msg)
        }
        PresentationError::InvalidBatch(msg) => {
            wit_presentation::PresentationError::InvalidBatch(msg)
        }
    }
}

impl wit_presentation::Host for WasmStoreState {}

impl wit_presentation::HostComponentRef for WasmStoreState {
    fn drop(&mut self, component: Resource<WasmComponentRef>) -> wasmtime::Result<()> {
        self.table.delete(component)?;
        self.presentation.release_component();
        Ok(())
    }
}

impl wit_presentation::HostMountPoint for WasmStoreState {
    fn open(
        &mut self,
        placement: Resource<Placement>,
    ) -> wasmtime::Result<Result<Resource<Surface>, wit_presentation::PresentationError>> {
        let surface = match self.presentation.open(self.table.get_mut(&placement)?) {
            Ok(surface) => surface,
            Err(error) => return Ok(Err(convert_error(error))),
        };
        Ok(Ok(self.table.push(surface)?))
    }

    fn drop(&mut self, placement: Resource<Placement>) -> wasmtime::Result<()> {
        self.table.delete(placement)?;
        Ok(())
    }
}

impl wit_presentation::HostSurface for WasmStoreState {
    fn apply(
        &mut self,
        surface: Resource<Surface>,
        edits: Vec<wit_presentation::Mutation>,
    ) -> wasmtime::Result<Result<u64, wit_presentation::PresentationError>> {
        let edits: Vec<_> = edits.into_iter().map(convert_mutation).collect();
        let surface = self.table.get(&surface)?.clone();
        if let Err(error) = self.presentation.admit(&surface, &edits) {
            return Ok(Err(convert_error(error)));
        }
        let converted = map_mutations(edits, |reference| {
            self.table
                .get(&reference)
                .map(|component| component.0.clone())
        })?;
        Ok(self
            .presentation
            .apply(&surface, &converted)
            .map_err(convert_error))
    }

    fn element_command(
        &mut self,
        surface: Resource<Surface>,
        element: u32,
        command: wit_presentation::ElementCommand,
    ) -> wasmtime::Result<Result<(), wit_presentation::PresentationError>> {
        let surface = self.table.get(&surface)?;
        Ok(self
            .presentation
            .element_command(surface, element, convert_element_command(command))
            .map_err(convert_error))
    }

    fn retain(
        &mut self,
        surface: Resource<Surface>,
    ) -> wasmtime::Result<Result<Resource<Surface>, wit_presentation::PresentationError>> {
        let retained = match self.presentation.retain(self.table.get(&surface)?) {
            Ok(retained) => retained,
            Err(error) => return Ok(Err(convert_error(error))),
        };
        Ok(Ok(self.table.push(retained)?))
    }

    fn identity(&mut self, surface: Resource<Surface>) -> wasmtime::Result<u64> {
        Ok(self.presentation.identity(self.table.get(&surface)?)?)
    }

    fn drop(&mut self, surface: Resource<Surface>) -> wasmtime::Result<()> {
        self.table.delete(surface)?;
        self.presentation.release_surface();
        Ok(())
    }
}

/// Compiled Wasm component and pre-configured linker reusable across incarnations.
#[derive(Clone)]
pub struct WasmPackage {
    engine: Engine,
    component: Component,
    linker: Arc<Linker<WasmStoreState>>,
}

/// The node's one wasmtime engine, with the linker every micro on it shares.
///
/// The engine is not built here: wasmtime's model is one engine per process (it owns the code and
/// type registries, the allocator, and every policy that has to be uniform), and nodules run on
/// the same one, so it comes from the node's `wasm_rt_wasmtime` runtime
/// (`WasmtimeRuntime::wasmtime_engine`), which builds it from `wasm_rt_wasmtime::engine_config`.
/// The engine must count fuel (stores are metered per call) and have the component-model async
/// ABI on (WASI p3's `async func` imports need the `*_async` entrypoints); `engine_config` sets
/// both.
///
/// The linker (WASI p3, `wasi:http` p3 plus the micro client) is identical for every package on
/// the engine, so it is built once here rather than per micro.
#[derive(Clone)]
pub struct WasmEngine {
    engine: Engine,
    linker: Arc<Linker<WasmStoreState>>,
}

impl WasmEngine {
    pub fn new(engine: Engine) -> Result<Self, String> {
        if !engine.get_consume_fuel() {
            return Err("the micro runtime needs an engine that counts fuel".to_owned());
        }
        let mut linker = Linker::new(&engine);
        wasmtime_wasi::p3::add_to_linker(&mut linker).map_err(|error| error.to_string())?;
        wasmtime_wasi_http::p3::add_to_linker(&mut linker).map_err(|error| error.to_string())?;
        MicroClient::add_to_linker::<_, HasSelf<WasmStoreState>>(&mut linker, |state| state)
            .map_err(|error| error.to_string())?;
        Ok(Self {
            engine,
            linker: Arc::new(linker),
        })
    }
}

/// Compile a component, reusing a precompiled artifact when one exists.
///
/// A cold compile of a Dioxus-sized micro is ~160 ms, and demand-driven activation now puts that
/// on the user's first click. The cache is keyed by the artifact bytes plus the engine's own
/// compatibility hash, so a wasmtime upgrade or a config change invalidates it instead of loading
/// incompatible machine code. A missing or unusable cache entry is repaired by compiling.
fn compile_component(engine: &Engine, bytes: &[u8]) -> Result<Component, String> {
    let Some(path) = cache_path(engine, bytes) else {
        return Component::new(engine, bytes).map_err(|error| error.to_string());
    };
    if path.exists() {
        // SAFETY: this file was written by this module and is only ever read afterwards; nothing
        // may modify it while it is mapped. A corrupt or incompatible file fails to load and is
        // recompiled rather than trusted.
        if let Ok(component) = unsafe { Component::deserialize_file(engine, &path) } {
            return Ok(component);
        }
    }
    let compiled = engine
        .precompile_component(bytes)
        .map_err(|error| error.to_string())?;
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory).map_err(|error| {
            format!(
                "cannot create component cache {}: {error}",
                directory.display()
            )
        })?;
    }
    // Write-then-rename so a concurrent reader never maps a partial artifact.
    static TEMP: AtomicU64 = AtomicU64::new(0);
    let temporary = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        TEMP.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::write(&temporary, &compiled).map_err(|error| {
        format!(
            "cannot write component cache {}: {error}",
            temporary.display()
        )
    })?;
    std::fs::rename(&temporary, &path)
        .map_err(|error| format!("cannot publish component cache {}: {error}", path.display()))?;
    // Load the artifact just compiled instead of compiling `bytes` a second time: a miss costs
    // one compile, not two.
    // SAFETY: `compiled` is the output of `precompile_component` on this same engine, in this
    // call; it is not untrusted input.
    unsafe { Component::deserialize(engine, &compiled) }.map_err(|error| error.to_string())
}

/// Where compiled artifacts live, set once by a composition root that has app storage of its own.
static CACHE_DIRECTORY: OnceLock<PathBuf> = OnceLock::new();

/// Keep compiled components under `directory` (created on first write). A composition root whose
/// process has no `$HOME` or XDG cache, an Android app, sets this once before it loads a
/// package; without it every start recompiles every guest. Setting it twice is a programming
/// error, since artifacts would then be split between two directories.
pub fn set_component_cache_directory(directory: PathBuf) {
    CACHE_DIRECTORY
        .set(directory)
        .expect("the component cache directory is set once per process");
}

/// The directory set by [`set_component_cache_directory`], else `$DAYTXT_COMPONENT_CACHE`,
/// else the XDG/home cache, keyed by content and engine compatibility. `None` means the process
/// has no cache location at all; compilation then happens in memory only.
fn cache_path(engine: &Engine, bytes: &[u8]) -> Option<PathBuf> {
    let directory = match CACHE_DIRECTORY.get() {
        Some(directory) => directory.clone(),
        None => match std::env::var_os("DAYTXT_COMPONENT_CACHE") {
            Some(directory) => PathBuf::from(directory),
            None => {
                let base = std::env::var_os("XDG_CACHE_HOME")
                    .map(PathBuf::from)
                    .or_else(|| {
                        std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache"))
                    })?;
                base.join("claytxt").join("components")
            }
        },
    };
    let mut key = blake3::Hasher::new();
    key.update(bytes);
    let mut compatibility = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&engine.precompile_compatibility_hash(), &mut compatibility);
    key.update(&std::hash::Hasher::finish(&compatibility).to_le_bytes());
    Some(directory.join(format!("{}.cwasm", key.finalize().to_hex())))
}

impl WasmPackage {
    /// Load a component artifact prepared by `x/check-daytxt.ts`, named by the environment
    /// variable `DAYTXT_<name>_COMPONENT` (uppercased, `-` → `_`; e.g. `sleeper` →
    /// `DAYTXT_SLEEPER_COMPONENT`). Test and fixture code only: compositions that ship a package
    /// embed or fetch it themselves.
    pub async fn from_env(engine: &WasmEngine, name: &str) -> Result<Self, String> {
        let variable = format!("DAYTXT_{}_COMPONENT", name.to_uppercase().replace('-', "_"));
        let path = std::env::var(&variable).map_err(|_| {
            format!(
                "{variable} must name a prepared {name} component; run deno run --allow-all x/check-daytxt.ts --prepare-only and export the printed path"
            )
        })?;
        let path = std::path::PathBuf::from(path);
        if !path.is_absolute() {
            return Err(format!(
                "{variable} must be an absolute path: {}",
                path.display()
            ));
        }
        let bytes = std::fs::read(&path)
            .map_err(|error| format!("cannot read {variable} at {}: {error}", path.display()))?;
        Self::from_bytes(engine, bytes).await
    }

    /// Compile `bytes` off the polling thread and wait for it. Cranelift runs for seconds on a
    /// phone, and the caller is a local future the shell polls on its UI thread; compiling in the
    /// poll froze the frame (and with it the section's loading state) for the whole compile.
    ///
    /// Inside a tokio runtime the compile goes to its blocking pool, not a bare thread: a runtime
    /// with a paused test clock auto-advances virtual time whenever every task is parked, and a
    /// future parked on a bare thread's oneshot looks parked on nothing, so the clock jumped to the
    /// next timer (a guest feed's 30 s long poll) while the compile was still running. Tokio
    /// inhibits that auto-advance while a blocking task is in flight, which makes the compile a
    /// real wait that a deterministic test clock respects. Without a runtime (the Android shell
    /// polls on its own executor) a `wasm-compile` thread does the same job.
    pub async fn from_bytes(engine: &WasmEngine, bytes: Vec<u8>) -> Result<Self, String> {
        let compile = {
            let engine = engine.engine.clone();
            move || compile_component(&engine, &bytes)
        };
        let component = match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime
                .spawn_blocking(compile)
                .await
                .expect("the compile task does not panic")?,
            Err(_) => {
                let (sender, receiver) = tokio::sync::oneshot::channel();
                std::thread::Builder::new()
                    .name("wasm-compile".into())
                    .spawn(move || {
                        // A closed receiver is the activation being cancelled mid-compile (the
                        // micro was disabled); the finished artifact is already in the cache.
                        sender.send(compile()).ok();
                    })
                    .expect("the OS can spawn a compile thread");
                receiver
                    .await
                    .expect("the compile thread reports before it exits")?
            }
        };
        Ok(Self {
            engine: engine.engine.clone(),
            component,
            linker: Arc::clone(&engine.linker),
        })
    }

    async fn instantiate(
        &self,
        host: &Host,
        instance: Instance,
    ) -> Result<
        (
            WasmIncarnation,
            mpsc::Receiver<Work>,
            mpsc::UnboundedReceiver<GuestCall>,
        ),
        ActivationError,
    > {
        let (calls, incoming_calls) = mpsc::unbounded_channel();
        let (mut state, incoming) =
            WasmStoreState::new(host.clone(), instance, DocumentLimits::default(), calls)?;
        let wake = Arc::new(IncarnationWake::new());
        let waker = Waker::from(Arc::clone(&wake));
        state.collection_wake = Some(Arc::clone(&wake));
        let mut store = Store::new(&self.engine, state);
        store.limiter(|state| &mut state.limits);
        let fuel_per_call = Arc::new(AtomicU64::new(WasmIncarnation::FUEL_PER_CALL));
        store
            .set_fuel(fuel_per_call.load(Ordering::Relaxed))
            .unwrap();
        let client = MicroClient::instantiate_async(&mut store, &self.component, &self.linker)
            .await
            .map_err(|error| {
                ActivationError::Initialization(format!("instantiating Wasm component: {error:#}"))
            })?;
        Ok((
            WasmIncarnation {
                store,
                client,
                fuel_per_call,
                wake,
                waker,
                root: None,
                publications: BTreeMap::new(),
                calls_in_flight: InFlightCalls::default(),
            },
            incoming,
            incoming_calls,
        ))
    }
}

struct WasmIncarnation {
    store: Store<WasmStoreState>,
    client: MicroClient,
    fuel_per_call: Arc<AtomicU64>,
    wake: Arc<IncarnationWake>,
    waker: Waker,
    /// The guest's `instance-root`, held from a successful `initialize` until [`Self::close`].
    root: Option<ResourceAny>,
    /// Publication leases of the publications `initialize` returned, by name. Dropping one
    /// revokes the publication and every consumer proxy derived from it.
    publications: BTreeMap<String, PublishedCapability>,
    /// How many [`GuestCallTask`]s are in the store: calls whose handler has not returned,
    /// including those whose caller already gave up.
    calls_in_flight: InFlightCalls,
}

impl WasmIncarnation {
    const FUEL_PER_CALL: u64 = 50_000_000;

    /// Every host-initiated guest entry gets a fresh, bounded instruction budget, so a guest that
    /// loops forever inside one synchronous call traps with `OutOfFuel` instead of hanging the UI
    /// or document driver that called it.
    fn refuel(&mut self) {
        self.store
            .set_fuel(self.fuel_per_call.load(Ordering::Relaxed))
            .unwrap();
    }

    async fn tick(&mut self) -> wasmtime::Result<()> {
        self.refuel();
        self.wake
            .drive_burst(self.store.drive_until_stalled())
            .await
    }

    /// Start the guest's exported `call` for one queued request as a task in this incarnation's
    /// store and return without waiting for it. Any number of calls may be in flight: every
    /// call is its own component-model task, and the guest keeps each task's state apart (see
    /// `clay_mdk`'s task hook). The task advances only while the store's event loop is driven,
    /// which [`Self::tick`] does in bounded bursts exactly as for other pending async work, so
    /// a call suspended on something external (a nested call into another micro, or into this
    /// one) never keeps the incarnation lock and the synchronous `mount`/`dispatch` entries
    /// interleave freely. The reply is sent from the task when the handler returns; dropping
    /// the store first (a trap, a forced close) drops the task and with it the reply, which
    /// the caller reads as `Revoked`.
    fn start_call(&mut self, call: GuestCall) -> wasmtime::Result<()> {
        let GuestCall {
            publication,
            request,
            reply,
        } = call;
        let lifecycle = self.client.townframe_dayframe_micro_lifecycle().clone();
        self.store.spawn(GuestCallTask {
            lifecycle,
            publication,
            request,
            reply,
            _in_flight: self.calls_in_flight.start(),
        })?;
        Ok(())
    }

    /// The guest half of an orderly close (ADR 030 §6): run `instance-root.close` while the
    /// incarnation's host authority and dependencies are still live, then drop the root (its
    /// guest destructor releases whatever the root held) and only then revoke the publications.
    /// The store itself stays up so a caller can audit what the guest still holds.
    async fn close(&mut self) -> Result<(), String> {
        let root = self
            .root
            .take()
            .expect("only an initialized incarnation is closed");
        self.refuel();
        let lifecycle = self.client.townframe_dayframe_micro_lifecycle();
        let closed = self
            .store
            .run_concurrent(async |accessor| {
                lifecycle.instance_root().call_close(accessor, root).await
            })
            .await
            .and_then(|trapped| trapped)
            .map_err(|trap| format!("guest trapped while closing: {}", trap_reason(&trap)));
        self.refuel();
        let dropped = root
            .resource_drop_async(&mut self.store)
            .await
            .map_err(|trap| {
                format!(
                    "guest trapped dropping its instance root: {}",
                    trap_reason(&trap)
                )
            });
        self.publications.clear();
        closed??;
        dropped
    }
}

#[derive(Clone)]
pub struct WasmRuntime {
    host: Host,
    instance: Instance,
    incarnation: Arc<Mutex<Option<WasmIncarnation>>>,
    /// What each returned publication publishes, by name. The leases themselves live in the
    /// incarnation, so a close revokes them.
    publications: Arc<BTreeMap<String, CapabilityPublication>>,
    revoked: Arc<AtomicBool>,
    fuel: Arc<AtomicU64>,
}

impl WasmRuntime {
    /// Instantiate `package` for `instance` and run its `micro-lifecycle.initialize` with
    /// `context`. The returned driver future delivers document events and drives the guest's
    /// background tasks until the incarnation ends; the caller owns it.
    pub async fn initialize(
        host: &Host,
        instance: Instance,
        package: &WasmPackage,
        context: InitialContext,
    ) -> Result<(Self, impl std::future::Future<Output = ()> + 'static), ActivationError> {
        let (mut active, incoming, mut calls) = package.instantiate(host, instance.clone()).await?;
        let (root, leases) = documents::initialize(&mut active, context).await?;
        active.root = Some(root);
        let publications = leases
            .iter()
            .map(|(name, lease)| (name.clone(), lease.publication()))
            .collect();
        active.publications = leases;
        let pending_limit = active.store.data().documents.limits().pending_deliveries;
        let fuel = Arc::clone(&active.fuel_per_call);
        let incarnation = Arc::new(Mutex::new(Some(active)));
        let driver_incarnation = Arc::clone(&incarnation);
        let pump_incarnation = Arc::clone(&incarnation);
        let pump_host = host.clone();
        let pump_instance = instance.clone();
        let documents = clay_guest_session::drive(
            host.clone(),
            instance.clone(),
            incoming,
            pending_limit,
            move |work, delivery| documents::deliver(&driver_incarnation, work, delivery),
        );
        // Stall-driving must retain exclusive store access across its await so synchronous
        // mount/dispatch entry cannot borrow the same incarnation while the engine is active.
        #[expect(
            clippy::await_holding_lock,
            reason = "store access is serialized across stall-driving"
        )]
        let driver = async move {
            tokio::pin!(documents);
            loop {
                let wake = {
                    let guard = pump_incarnation.lock().unwrap();
                    let Some(active) = guard.as_ref() else {
                        return;
                    };
                    Arc::clone(&active.wake)
                };
                tokio::select! {
                    () = &mut documents => return,
                    Some(call) = calls.recv() => {
                        // Start the handler as a task in the provider's own store and go back
                        // to the loop: the wake arm drives it in bounded bursts, so this
                        // incarnation's sync entries and other calls are never held up
                        // behind a handler that is suspended on something external.
                        let mut guard = pump_incarnation.lock().unwrap();
                        let Some(active) = guard.as_mut() else {
                            // Closing or closed: the guest half ended before this call began.
                            drop(call.reply.send(Err(CapabilityFailure::Revoked.into())));
                            return;
                        };
                        // Spawning only fails when the store lacks concurrency support,
                        // which the engine configuration rules out.
                        active
                            .start_call(call)
                            .expect("store spawns the call task");
                        active.wake.wake_by_ref();
                    }
                    () = wake.wait() => {
                        let trapped = {
                            let mut guard = pump_incarnation.lock().unwrap();
                            let Some(active) = guard.as_mut() else {
                                return;
                            };
                            let trapped = active.tick().await.err();
                            if trapped.is_some() {
                                guard.take();
                            }
                            trapped
                        };
                        if let Some(trap) = trapped {
                            pump_host.record_fault(
                                &pump_instance,
                                format!("guest trapped in its event loop: {}", trap_reason(&trap)),
                            );
                            if pump_host.check(&pump_instance).is_ok() {
                                pump_host.close_instance(&pump_instance).unwrap();
                            }
                            return;
                        }
                    }
                }
            }
        };
        let revoked = Arc::new(AtomicBool::new(false));
        let cleanup_revoked = Arc::clone(&revoked);
        host.own(
            &instance,
            Box::new(move || {
                cleanup_revoked.store(true, Ordering::Release);
            }),
        )?;
        Ok((
            Self {
                host: host.clone(),
                instance,
                incarnation,
                publications: Arc::new(publications),
                revoked,
                fuel,
            },
            driver,
        ))
    }

    /// The publications this incarnation's `initialize` returned, by name. They become
    /// reachable to other micros only once the host commits the initialization.
    pub fn publications(&self) -> BTreeMap<String, CapabilityPublication> {
        (*self.publications).clone()
    }

    /// Close the incarnation's guest half (ADR 030 §6 step 2). The incarnation stops taking
    /// presentation and document calls, its `instance-root.close` runs to completion, the
    /// root and the publication leases are released, and the store is dropped. The caller has
    /// already withdrawn outward visibility and tears the host incarnation down afterwards.
    pub async fn close(&self) -> Result<(), String> {
        let mut active = self
            .incarnation
            .lock()
            .unwrap()
            .take()
            .ok_or_else(|| "the incarnation already ended".to_owned())?;
        active.close().await
    }

    /// Mount the presentation this incarnation published as `publication`.
    pub fn mount(
        &self,
        publication: &str,
        writer: Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        initial: Option<clay_surface::PropsSnapshot>,
    ) -> Result<SurfaceSession, PresentationError> {
        let instance_for_surface = self.instance.clone();
        let incarnation_for_surface = Arc::clone(&self.incarnation);
        let surface_rep = self.mount_guest_surface(
            publication,
            &writer,
            &instance_for_surface,
            &incarnation_for_surface,
            initial,
        )?;
        let dispatch_host = self.host.clone();
        let dispatch_incarnation = Arc::clone(&incarnation_for_surface);
        let dispatch_instance = instance_for_surface.clone();
        let dispatch_writer = Arc::clone(&writer);
        let drop_host = self.host.clone();
        let drop_incarnation = Arc::clone(&incarnation_for_surface);
        let drop_instance = instance_for_surface.clone();
        let drop_writer = Arc::clone(&writer);

        let updates = self.clone();
        Ok(SurfaceSession::with_drop(
            move |event: Event| {
                let wit_event = presentation_events::Event {
                    revision: event.revision,
                    element: event.element,
                    name: event.name,
                    bubbles: event.bubbles,
                    data_json: event.data_json,
                };
                let result = {
                    let mut guard = dispatch_incarnation.lock().unwrap();
                    if dispatch_host.check(&dispatch_instance).is_err() {
                        return EventResponse::default();
                    }
                    let Some(active) = guard.as_mut() else {
                        return EventResponse::default();
                    };
                    active.refuel();
                    match first_poll(
                        active
                            .client
                            .townframe_dayframe_presentation_events()
                            .call_dispatch(
                                &mut active.store,
                                Resource::new_borrow(surface_rep),
                                &wit_event,
                            ),
                        &active.waker,
                    ) {
                        Ok(outcome) => {
                            if outcome.is_err() {
                                guard.take();
                            }
                            outcome
                        }
                        Err(Suspended) => {
                            guard.take();
                            Err(wasmtime::Error::msg(
                                "guest presentation call suspended on its first poll",
                            ))
                        }
                    }
                };
                match result {
                    Ok(response) => EventResponse {
                        prevent_default: response.prevent_default,
                        stop_propagation: response.stop_propagation,
                    },
                    Err(trap) => {
                        dispatch_writer.withdraw();
                        dispatch_host.record_fault(
                            &dispatch_instance,
                            format!("guest trapped during dispatch: {}", trap_reason(&trap)),
                        );
                        dispatch_host.close_instance(&dispatch_instance).unwrap();
                        EventResponse::default()
                    }
                }
            },
            move || {
                let mut guard = drop_incarnation.lock().unwrap();
                let trapped = if let Some(active) = guard.as_mut() {
                    let outcome = if drop_host.check(&drop_instance).is_ok() {
                        active.refuel();
                        match first_poll(
                            active
                                .client
                                .townframe_dayframe_presentation_events()
                                .call_unmount(&mut active.store, Resource::new_borrow(surface_rep)),
                            &active.waker,
                        ) {
                            Ok(outcome) => outcome,
                            Err(Suspended) => Err(wasmtime::Error::msg(
                                "guest presentation call suspended on its first poll",
                            )),
                        }
                    } else {
                        Ok(())
                    };
                    if let Err(trap) = outcome {
                        guard.take();
                        Some(format!(
                            "guest trapped during unmount: {}",
                            trap_reason(&trap)
                        ))
                    } else {
                        wit_presentation::HostSurface::drop(
                            active.store.data_mut(),
                            Resource::new_own(surface_rep),
                        )
                        .expect("mounted surface must remain in the host resource table");
                        None
                    }
                } else {
                    None
                };
                drop(guard);
                drop_writer.withdraw();
                if let Some(cause) = trapped {
                    drop_host.record_fault(&drop_instance, cause);
                    drop_host.close_instance(&drop_instance).unwrap();
                }
            },
        )
        .with_props(move |snapshot| updates.update_props(surface_rep, &writer, snapshot)))
    }

    fn update_props(
        &self,
        surface: u32,
        writer: &Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        snapshot: clay_surface::PropsSnapshot,
    ) -> Result<(), PresentationError> {
        let mut guard = self.incarnation.lock().unwrap();
        if !writer.is_live() || self.host.check(&self.instance).is_err() {
            return Err(PresentationError::Revoked);
        }
        let active = guard.as_mut().ok_or(PresentationError::Revoked)?;
        let props = active.store.data_mut().deliver_props(snapshot)?;
        active.refuel();
        let outcome = first_poll(
            active
                .client
                .townframe_dayframe_presentation_events()
                .call_update_props(&mut active.store, Resource::new_borrow(surface), &props),
            &active.waker,
        );
        let reason = match outcome {
            Ok(Ok(Ok(()))) => return Ok(()),
            Ok(Ok(Err(_))) => "guest refused validated inputs".to_owned(),
            Ok(Err(trap)) => format!("guest trapped during update-props: {trap}"),
            Err(_) => "guest suspended during update-props".to_owned(),
        };
        guard.take();
        drop(guard);
        writer.withdraw();
        self.host.record_fault(&self.instance, reason);
        self.host.close_instance(&self.instance).unwrap();
        Err(PresentationError::Revoked)
    }

    fn mount_guest_surface(
        &self,
        publication: &str,
        writer: &Arc<dyn SurfaceSink<clay_surface::MountTarget<ComponentRef>>>,
        instance: &Instance,
        incarnation: &Arc<Mutex<Option<WasmIncarnation>>>,
        initial: Option<clay_surface::PropsSnapshot>,
    ) -> Result<u32, PresentationError> {
        let revoked = Arc::clone(&self.revoked);
        let mut guard = incarnation.lock().unwrap();
        if self.host.check(instance).is_err() {
            return Err(PresentationError::Revoked);
        }
        let Some(active) = guard.as_mut() else {
            return Err(PresentationError::Revoked);
        };
        let placement = active
            .store
            .data_mut()
            .table
            .push(Placement::new(Arc::clone(writer), revoked))
            .map_err(|_| PresentationError::Revoked)?;
        let props = match initial
            .map(|value| active.store.data_mut().deliver_props(value))
            .transpose()
        {
            Ok(props) => props,
            Err(error) => {
                active
                    .store
                    .data_mut()
                    .table
                    .delete(placement)
                    .expect("untransferred placement");
                return Err(error);
            }
        };
        let placement_rep = placement.rep();
        active.refuel();
        let mount_result = match first_poll(
            active
                .client
                .townframe_dayframe_presentation_events()
                .call_mount(
                    &mut active.store,
                    publication,
                    Resource::new_borrow(placement_rep),
                    props.as_ref(),
                ),
            &active.waker,
        ) {
            Ok(outcome) => outcome,
            Err(Suspended) => Err(wasmtime::Error::msg(
                "guest presentation call suspended on its first poll",
            )),
        };
        let placement = active
            .store
            .data_mut()
            .table
            .delete(Resource::<Placement>::new_own(placement_rep))
            .expect("borrowed placement must remain in the host resource table");
        match mount_result {
            Ok(Ok(surface)) => {
                let granted = active
                    .store
                    .data()
                    .table
                    .get(&surface)
                    .expect("returned surface must be in the host resource table");
                if placement.surface_identity() != Some(granted.identity()) {
                    wit_presentation::HostSurface::drop(active.store.data_mut(), surface)
                        .expect("returned surface must remain in the host resource table");
                    writer.withdraw();
                    return Err(PresentationError::InvalidBatch(
                        "guest returned a surface from another placement".into(),
                    ));
                }
                Ok(surface.rep())
            }
            Ok(Err(err)) => {
                writer.withdraw();
                Err(match err {
                    wit_presentation::PresentationError::Revoked => PresentationError::Revoked,
                    wit_presentation::PresentationError::Unsupported(msg) => {
                        PresentationError::Unsupported(msg)
                    }
                    wit_presentation::PresentationError::InvalidBatch(msg) => {
                        PresentationError::InvalidBatch(msg)
                    }
                })
            }
            Err(trap) => {
                guard.take();
                drop(guard);
                writer.withdraw();
                self.host.record_fault(
                    instance,
                    format!("guest trapped during mount: {}", trap_reason(&trap)),
                );
                self.host.close_instance(instance).unwrap();
                Err(PresentationError::Revoked)
            }
        }
    }

    /// Withdraws this incarnation's execution budget, so the next guest entry (event dispatch,
    /// mount, or document callback) traps with `OutOfFuel`. This drives the same trap recovery a
    /// runaway guest takes: the store is discarded, the instance closes, and its contributions are
    /// withdrawn while sibling micros keep running.
    pub fn exhaust_fuel(&self) {
        self.fuel.store(0, Ordering::Relaxed);
    }

    /// The shared per-call fuel budget for this incarnation. Cloning it gives a caller a test
    /// control knob (`store(0)` makes the next guest entry trap with `OutOfFuel`) without
    /// handing out the runtime or its store.
    pub fn fuel_budget(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.fuel)
    }
}

#[cfg(test)]
mod lifecycle_tests;
#[cfg(test)]
mod tests;
