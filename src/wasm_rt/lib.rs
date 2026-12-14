//! The engine-neutral layer a node hosts wasm components through.
//!
//! A node has **one runtime**, picked by its composition root: wasmtime natively, wcmp (the
//! component-model polyfill, on wasmi in tests and on the page's own `WebAssembly` in a
//! browser) where there is no wasmtime. Everything that runs a component takes an
//! `Arc<dyn Runtime>`; no executor switches on a feature flag or on the engine's name.
//!
//! # What the abstraction is
//!
//! A [`Runtime`] loads a component *for a world* and answers a workload for that world. The
//! unit is the world, not the engine: a world's imports are linked by the backend (a
//! wasmtime linker, a wcmp linker), so the engine-specific part of "link imports, instantiate,
//! call, bound" lives behind one method per world and nothing engine-typed crosses the seam.
//!
//! Today there is one world here, the nodule's `wasi:http/handler@0.3.0` ([`Runtime::load_http`]):
//! a request goes in, a response comes out, and the guest's outgoing `wasi:http/client` calls
//! come back out through an [`Egress`] the loader supplies.
//!
//! Micros' `presentation-client` world is deliberately not a method of [`Runtime`]. Its binding
//! code is the host side of clay (`clay_host` collections, documents, surfaces, capability
//! leases), so a method for it would make this contract depend on clay and, to stay engine-neutral,
//! would have to restate clay's whole host interface as engine-free traits. Instead `clay_rt_wasmtime`
//! and `clay_rt_wcmp` stay the world bindings, and what is shared is the engine: they bind against
//! the value [`Runtime::engine`] hands out (`wasmtime::Engine`, `wcmp::Engine`), so micros and
//! nodules run on one engine per node and one configuration (`wasm_rt_wasmtime::engine_config`).
//!
//! # The wash decision
//!
//! wasmtime's nodule host is wash-runtime, which owns the host, the HTTP ingress and the
//! workload volumes. That shape is an implementation detail of the wasmtime backend: it starts
//! one wash workload per [`Runtime::load_http`], serves each [`HttpWorkload::call`] through
//! wash's in-process ingress, and maps [`HttpSpec::working_mount`] to a wash volume. A backend
//! that cannot give a capability (wcmp has no filesystem) refuses the spec that asks for it
//! ([`LoadError::Unsupported`]) instead of silently dropping it.
//!
//! # Limits
//!
//! [`HttpSpec::max_body_octets`] bounds a body in both directions on every backend. Fuel and
//! memory limits are wasmtime-only; [`Runtime::limits`] says what a backend enforces so an
//! operator can tell.

pub mod kv;

use async_trait::async_trait;
use bytes::Bytes;
use serde::Deserialize;
use serde::Serialize;
use std::any::Any;
use std::path::PathBuf;
use std::sync::Arc;

/// `Send + Sync` where the engine is thread-safe, and nothing in a browser, where the page's
/// `WebAssembly` and every future that touches it stay on one thread. The traits below use it so
/// one definition serves both.
#[cfg(not(target_arch = "wasm32"))]
pub trait MaybeSendSync: Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Send + Sync + ?Sized> MaybeSendSync for T {}
#[cfg(target_arch = "wasm32")]
pub trait MaybeSendSync {}
#[cfg(target_arch = "wasm32")]
impl<T: ?Sized> MaybeSendSync for T {}

/// What a runtime bounds on a guest, beyond body sizes (which every backend enforces).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Limits {
    /// Instruction fuel: a looping guest is stopped.
    pub fuel: bool,
    /// A linear-memory growth cap.
    pub memory: bool,
}

/// Where a guest's outgoing `wasi:http/client` requests go. An `Err` is a transport failure the
/// guest sees as an error; a refusal or an HTTP error status is an ordinary response.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait Egress: MaybeSendSync + 'static {
    async fn send(&self, request: http::Request<Bytes>) -> Result<http::Response<Bytes>, String>;
}

/// Everything a runtime needs to host one `wasi:http/handler` component.
pub struct HttpSpec {
    /// Names the workload in logs and in the guest's stdout prefix.
    pub label: String,
    pub bytes: Vec<u8>,
    pub egress: Arc<dyn Egress>,
    pub kv: Option<kv::Scope>,
    /// No request or response body, in either direction, may exceed this.
    pub max_body_octets: usize,
    /// A host directory the guest sees preopened read-write at `/work`. A backend without a
    /// filesystem refuses a spec that sets it.
    pub working_mount: Option<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LoadError {
    #[error("the component failed to load: {0}")]
    Failed(String),
    #[error("this runtime does not provide {0}")]
    Unsupported(&'static str),
}

/// A node's one engine, as workloads are loaded through it.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait Runtime: MaybeSendSync + 'static {
    /// `"wasmtime"` or `"wcmp"`: for logs and for dispatch's provider kind, never for control
    /// flow.
    fn name(&self) -> &'static str;

    fn limits(&self) -> Limits;

    /// The engine itself, for the runtimes of other worlds (clay's) that bind against the same
    /// one: a `wcmp::Engine` (`runtime.engine().downcast_ref::<wcmp::Engine>()`) or, for wasmtime, a
    /// `wasmtime::Engine` (the one wash runs nodules on).
    fn engine(&self) -> &dyn Any;

    /// Compiles the component and links the nodule world's imports for it. The workload stops
    /// when the last handle to it is dropped; calls already running finish.
    async fn load_http(&self, spec: HttpSpec) -> Result<Arc<dyn HttpWorkload>, LoadError>;
}

/// One loaded `wasi:http/handler` component. Every call runs in an instance of its own, so a
/// component is stateless between requests.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait HttpWorkload: MaybeSendSync + 'static {
    async fn call(&self, request: http::Request<Bytes>) -> Result<http::Response<Bytes>, Fault>;
}

/// Why a guest failed a call, as data. A backend fills what it can: wasmtime has frames and
/// stdio tails, wcmp has the message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fault {
    pub kind: FaultKind,
    /// One line: the trap's cause, or what the host failed at.
    pub message: String,
    #[serde(default)]
    pub frames: Vec<FaultFrame>,
    /// The last output of the workload, node-side only (a guest instance can hold another
    /// caller's data).
    #[serde(skip_serializing, default)]
    pub stdout_tail: String,
    #[serde(skip_serializing, default)]
    pub stderr_tail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultKind {
    /// The guest trapped.
    Trap,
    /// The host failed to run the guest.
    Host,
    /// A body was over [`HttpSpec::max_body_octets`].
    TooLarge,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FaultFrame {
    pub func_index: u32,
    pub func_name: Option<String>,
    pub module_offset: Option<usize>,
}
