//! The wcmp backend of [`wasm_rt`]: [`WcmpRuntime`] runs components on a `wcmp::Engine`.
//!
//! A `wcmp` store is not thread-safe, and in a browser the engine is the context's own, so every
//! guest runs inside one future, the [`Driver`], that owns the engine. [`runtime`] (or `web` in a
//! browser) returns the runtime handle and the driver; the composition root spawns
//! the driver where the engine belongs (`tokio::spawn` natively, `spawn_local` in a browser) and
//! hands the runtime to everything that hosts components. Only native handles are `Send + Sync`.
//!
//! A [`Fault`](wasm_rt::Fault) from this backend carries no `stdout_tail` or `stderr_tail`: `wcmp_wasi`
//! prints a guest's stdio straight to the host's stdout and stderr or browser console (`wcmp_wasi::io::Console`)
//! with no sink to hook, so a capture would first need that crate to take a writer per workload.
//! The wasmtime backend fills them (`wasm_rt_wasmtime`'s stdio capture).

mod driver;

pub use driver::Driver;

use async_trait::async_trait;
use bytes::Bytes;
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use wasm_rt::Fault;
use wasm_rt::FaultKind;
use wasm_rt::HttpSpec;
use wasm_rt::HttpWorkload;
use wasm_rt::Limits;
use wasm_rt::LoadError;
use wasm_rt::Runtime;

/// The runtime over `engine`, and the future that runs its guests.
#[cfg_attr(
    target_arch = "wasm32",
    expect(
        clippy::arc_with_non_send_sync,
        reason = "node composition shares a single Arc handle shape with native, but the browser engine stays in its own worker"
    )
)]
pub fn runtime(engine: wcmp::Engine) -> (Arc<WcmpRuntime>, Driver) {
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Arc::new(WcmpRuntime {
            engine: engine.clone(),
            commands,
            next: AtomicU64::new(0),
        }),
        Driver::new(engine, receiver),
    )
}

/// The runtime over this browser context's `WebAssembly` engine, and the future that runs its
/// guests.
#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
pub fn web() -> Result<(Arc<WcmpRuntime>, Driver), String> {
    let engine = wcmp::Engine::with_backend(wcmp_wasm_core_web::Web::new())
        .map_err(|error| error.to_string())?;
    Ok(runtime(engine))
}

pub struct WcmpRuntime {
    engine: wcmp::Engine,
    commands: mpsc::UnboundedSender<driver::Command>,
    next: AtomicU64,
}

impl WcmpRuntime {
    /// Stop accepting new commands, drop loaded workloads, and let [`Driver::run`] exit once
    /// in-flight calls finish, even if an `Arc<WcmpRuntime>` is still held.
    pub fn shutdown(&self) {
        drop(self.commands.send(driver::Command::Shutdown));
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl Runtime for WcmpRuntime {
    fn name(&self) -> &'static str {
        "wcmp"
    }

    /// wcmp has no instruction fuel and no memory limiter.
    fn limits(&self) -> Limits {
        Limits::default()
    }

    fn engine(&self) -> &dyn Any {
        &self.engine
    }

    async fn load_http(&self, spec: HttpSpec) -> Result<Arc<dyn HttpWorkload>, wasm_rt::LoadError> {
        wasm_rt::kv::validate_world(&spec.bytes, spec.kv.is_some())?;
        if spec.working_mount.is_some() {
            return Err(LoadError::Unsupported("a working directory"));
        }
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let (reply, loaded) = oneshot::channel();
        self.commands
            .send(driver::Command::Load {
                id,
                label: spec.label,
                bytes: spec.bytes,
                kv: spec.kv,
                egress: spec.egress,
                max_body_octets: spec.max_body_octets,
                reply,
            })
            .expect("the driver outlives the runtime's loads");
        loaded
            .await
            .expect("the driver answers every load")
            .map_err(LoadError::Failed)?;
        #[cfg_attr(
            target_arch = "wasm32",
            expect(
                clippy::arc_with_non_send_sync,
                reason = "the engine-neutral Runtime trait returns an Arc workload on both targets; its browser commands stay on one worker"
            )
        )]
        let workload = Arc::new(WcmpWorkload {
            id,
            commands: self.commands.clone(),
        });
        Ok(workload)
    }
}

struct WcmpWorkload {
    id: u64,
    commands: mpsc::UnboundedSender<driver::Command>,
}

impl Drop for WcmpWorkload {
    fn drop(&mut self) {
        // A driver that already ended has no workload left to forget.
        drop(self.commands.send(driver::Command::Unload { id: self.id }));
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl HttpWorkload for WcmpWorkload {
    async fn call(&self, request: http::Request<Bytes>) -> Result<http::Response<Bytes>, Fault> {
        let (reply, answered) = oneshot::channel();
        self.commands
            .send(driver::Command::Call {
                id: self.id,
                request,
                reply,
            })
            .expect("the driver outlives the workloads it runs");
        answered
            .await
            .expect("the driver answers every call")
            .map_err(|error| Fault {
                kind: match error {
                    wcmp_wasi::http::CallError::TooLarge => FaultKind::TooLarge,
                    _ => FaultKind::Trap,
                },
                message: error.to_string(),
                frames: Vec::new(),
                stdout_tail: String::new(),
                stderr_tail: String::new(),
            })
    }
}
