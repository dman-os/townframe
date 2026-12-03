//! The wcmp executor for nodule handlers: a [`NoduleExecutor`] that runs each declared nodule
//! component on the wasm-component-model polyfill (`wcmp`) instead of wasmtime, so a node
//! without wasmtime (a browser) can host nodules. The engine is the embedder's: Wasmi natively,
//! the page's own `WebAssembly` in a browser.
//!
//! The wasmtime executor (`big_nodule_wasm`) is the reference. A call enters the component as a
//! `wasi:http/handler@0.3.0#handle` request, built by the shared `big_nodule::wire`, and the
//! guest's outgoing requests go to `dispatch.local`, served by the shared `big_nodule::egress`.
//! What differs is how the component runs: [`wcmp_wasi::http::HttpComponent`] compiles it once
//! and serves every call in an instance of its own.
//!
//! # Gaps against the wasmtime executor
//!
//! | Capability | wasmtime (`big_nodule_wasm`) | here |
//! |---|---|---|
//! | Compile and instantiate | wash `Host`, pooled instances | `wcmp` `Component` once, fresh `Store` per call (no pooling) |
//! | `wasi:http/handler` export | yes | yes |
//! | `wasi:http/client` import to `dispatch.local` | yes | yes, signed with the workload's actor |
//! | `wasi:http/client` to `http(s)` URLs (`#net`) | performed with a pooled hyper client | authorized by `egress::authorize_net`, then refused: this crate has no HTTP client (a browser's is `fetch`) |
//! | Streaming bodies | request and response bodies are streams end to end | whole bodies held in memory, capped at [`MAX_BODY_OCTETS`] |
//! | Working mount (`/work`, `materialize`) | host directory preopen, blobs materialized into it | none: `wasi:filesystem` preopens nothing, and `materialize` answers `501` (needs a `wasi:filesystem` host in `wcmp_wasi`) |
//! | stdio capture for faults | last 16 KiB of stdout/stderr on a [`GuestFault`] | stdout and stderr go to the process's own, no tails |
//! | Trap frames | `WasmBacktrace` frames in the fault | message only (the polyfill reports no frames) |
//! | Fuel and memory limits | wasmtime store limits | none: wcmp has no instruction fuel and no memory limiter, so a looping guest stalls its driver |
//! | Threads | engine is `Send` | the store is driven by one future ([`Driver`]) the embedder spawns, where the engine lives |
//! | `wasi:clocks/monotonic-clock#wait-for` | host timer | in a browser worker `wcmp_wasi` returns at once (`window()` is absent) |
//! | wasm32-unknown-unknown | n/a | `wcmp_wasi` builds there; this crate does not, because `big_nodule`, `big_dispatch` and the native dispatch client are native-only |
//!
//! Handler bytes come from a [`HandlerStore`], not the blob service, so the executor does not
//! depend on the blob service's shape (a node on `big_hive` and a native node store them
//! differently).

mod driver;
mod egress;

pub use driver::Driver;
pub use egress::DispatchEgress;
pub use egress::NoduleEgress;

use async_trait::async_trait;
use big_blobs_core::BlobId;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Component as ManifestComponent;
use big_cartridges_core::Digest;
use big_cartridges_core::Revision;
use big_dispatch::Caller;
use big_dispatch::Provider;
use big_dispatch::ProviderError;
use big_dispatch_core::Body;
use big_dispatch_core::HttpForm;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Readiness;
use big_nodule::XrpcBody;
use big_nodule::egress::WorkloadCaller;
use big_nodule::executor::HandlerSpec;
use big_nodule::executor::Hosted;
use big_nodule::executor::NoduleExecutor;
use big_nodule::executor::Reensure;
use big_nodule::executor::RoutineCapabilities;
use big_nodule::wire::delivery_headers;
use big_nodule::wire::gateway_error;
use big_nodule::wire::provider_result;
use bytes::Bytes;
use futures::StreamExt;
use method_core::ByteBody;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use service_utils_rs::RequestContext;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use wcmp_wasi::http::CallError;

/// The provider type tag dispatch records for nodules this executor hosts. Dispatch grants
/// are written against it, so it is the same as the wasmtime executor's: a nodule does not
/// change kind with the engine that happens to run it.
const KIND: &str = "wasm";

/// The authority every request is addressed to, as the guest sees it in its `Host` header.
const AUTHORITY: &str = "nodule.local";

/// Handler components larger than this are not loaded: the whole component is held in memory
/// while it compiles.
pub const MAX_HANDLER_OCTETS: u64 = 64 * 1024 * 1024;

/// A request or response body larger than this fails the call. Bodies cross the host whole (see
/// the gap table), so this is also what one call may hold in memory, in each direction.
pub const MAX_BODY_OCTETS: usize = 64 * 1024 * 1024;

/// A JSON message larger than this fails the call, as in the wasmtime executor: it is held
/// parsed, several times its encoded size, and anything bigger belongs in a blob.
const MAX_MESSAGE_OCTETS: usize = 4 * 1024 * 1024;

/// Where an executor reads handler component bytes from.
#[async_trait]
pub trait HandlerStore: Send + Sync + 'static {
    /// The whole of `blob`, or `None` when it is not stored (yet).
    async fn read_all(&self, blob: &BlobId, max_octets: u64) -> Option<Vec<u8>>;

    /// Ask `wake` to be called when `blob` becomes available. Called before
    /// [`read_all`](Self::read_all), so an arrival racing that read still wakes the reconcile.
    fn wake_on_arrival(&self, blob: BlobId, wake: Reensure);

    /// Forget every wake registered for `cartridge_id`.
    fn forget(&self, cartridge_id: &CartridgeId);
}

/// Why a guest failed a call, as data: the shape of the wasmtime executor's `GuestFault`
/// minus the fields only wasmtime can fill (frames and stdio tails), so a caller decodes either
/// executor's `502` body the same way.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GuestFault {
    pub kind: FaultKind,
    pub message: String,
    pub component_hash: BlobId,
    pub frames: Vec<()>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FaultKind {
    Trap,
    Host,
}

fn component_digest(component: &ManifestComponent) -> Digest {
    let ManifestComponent::Wasm(component) = component else {
        panic!("a nodule component is not wasm")
    };
    component.digest
}

/// Hosts nodule handlers as wcmp components. Built by [`boot`].
pub struct WcmpExecutor {
    store: Arc<dyn HandlerStore>,
    commands: mpsc::UnboundedSender<driver::Command>,
    egress: Arc<dyn NoduleEgress>,
    /// What `ensure` started, by cartridge. Never locked across an await: `ensure` and `retire`
    /// are only called from the nodule service's state actor, one at a time.
    hosted: Mutex<BTreeMap<CartridgeId, Running>>,
}

struct RunningComponent {
    workload_id: String,
    artifact: BlobId,
}

struct Running {
    revision: Revision,
    components: BTreeMap<String, RunningComponent>,
    provider: Arc<WcmpProvider>,
}

/// An executor and the [`Driver`] that runs its guests. The driver is a future the embedder
/// spawns on the thread the engine belongs on (`tokio::spawn` natively, `spawn_local` in a
/// browser); it ends when the executor is dropped, and a call or `ensure` made after it ended
/// is a lifecycle error and panics.
///
/// `engine` is the backend the guests run on, e.g. `wcmp_wasm_core_wasmi::Wasmi` natively or
/// `wcmp_wasm_core_web::Web` in a browser.
pub fn boot(
    store: Arc<dyn HandlerStore>,
    egress: Arc<dyn NoduleEgress>,
    engine: wcmp::Engine,
) -> (Arc<WcmpExecutor>, Driver) {
    let (commands, receiver) = mpsc::unbounded_channel();
    (
        Arc::new(WcmpExecutor {
            store,
            commands,
            egress,
            hosted: Mutex::default(),
        }),
        Driver::new(engine, receiver),
    )
}

impl WcmpExecutor {
    fn send(&self, command: driver::Command) {
        self.commands
            .send(command)
            .expect("the driver outlives the executor's calls");
    }

    async fn load(&self, workload_id: &str, spec: &HandlerSpec, bytes: Vec<u8>) -> Result<(), String> {
        let (reply, loaded) = oneshot::channel();
        self.send(driver::Command::Load {
            workload_id: workload_id.to_owned(),
            bytes,
            egress: egress::WorkloadEgress::new(
                Arc::clone(&self.egress),
                WorkloadCaller {
                    signer: spec.actor.capability,
                    missing_authority: spec.missing_authority.clone(),
                },
            ),
            reply,
        });
        loaded.await.expect("the driver answers every load")
    }

    fn unload(&self, running: &RunningComponent) {
        self.send(driver::Command::Unload {
            workload_id: running.workload_id.clone(),
        });
    }

    /// The workload each admitted operation is served by: that of the component its routine
    /// names, which routines sharing a component share.
    fn route_table(
        spec: &HandlerSpec,
        components: &BTreeMap<String, RunningComponent>,
    ) -> BTreeMap<String, RoutineTarget> {
        spec.routines
            .iter()
            .map(|(operation, routine)| {
                let component = components
                    .get(&routine.component)
                    .expect("admission resolved every routine component");
                (
                    operation.clone(),
                    RoutineTarget {
                        routine_key: routine.routine_key.clone(),
                        workload_id: component.workload_id.clone(),
                        artifact: component.artifact,
                        export: routine.export.clone(),
                    },
                )
            })
            .collect()
    }
}

#[async_trait]
impl NoduleExecutor for WcmpExecutor {
    fn kind(&self) -> &'static str {
        KIND
    }

    async fn ensure(&self, spec: &HandlerSpec) -> Hosted {
        let stale = {
            let mut hosted = self.hosted.lock().expect("hosted lock");
            match hosted.get(&spec.cartridge_id) {
                Some(running)
                    if running.revision == spec.revision
                        && running.components.len() == spec.components.len()
                        && running.components.iter().all(|(key, running)| {
                            spec.components.get(key).is_some_and(|artifact| {
                                running.artifact == BlobId::new(component_digest(artifact).0)
                            })
                        }) =>
                {
                    // Grants may change without recompiling a component: every routine provider
                    // sees the capability that is live now on its next request.
                    running
                        .provider
                        .set_capabilities(spec.routine_capabilities.clone());
                    running.provider.set_config(spec.config_doc.clone());
                    return Hosted::Ready(Arc::clone(&running.provider) as Arc<dyn Provider>);
                }
                Some(_) => hosted.remove(&spec.cartridge_id),
                None => None,
            }
        };
        if let Some(stale) = stale {
            for component in stale.components.values() {
                self.unload(component);
            }
        }

        // Register every component before looking for its bytes, so an announcement racing this
        // check wakes the reconcile rather than leaving one routine permanently unavailable.
        let mut bytes = BTreeMap::new();
        for (key, artifact) in &spec.components {
            let blob = BlobId::new(component_digest(artifact).0);
            self.store.wake_on_arrival(blob, spec.reensure.clone());
            let Some(component_bytes) = self.store.read_all(&blob, MAX_HANDLER_OCTETS).await else {
                return Hosted::NotReady(Readiness::ArtifactsUnavailable);
            };
            assert_eq!(
                blake3_check(&component_bytes),
                blob.to_bytes32(),
                "the handler store returned bytes that do not hash to their id"
            );
            bytes.insert(key.clone(), (blob, component_bytes));
        }

        let mut components = BTreeMap::new();
        for (key, (artifact, component_bytes)) in bytes {
            let workload_id = format!("nodule/{}/{}/{}", spec.cartridge_id, spec.revision, key);
            if let Err(error) = self.load(&workload_id, spec, component_bytes).await {
                for component in components.values() {
                    self.unload(component);
                }
                tracing::warn!(
                    cartridge = %spec.cartridge_id,
                    revision = %spec.revision,
                    component = key,
                    "nodule component failed to load: {error}"
                );
                return Hosted::NotReady(Readiness::ExecutorUnavailable);
            }
            components.insert(
                key,
                RunningComponent {
                    workload_id,
                    artifact,
                },
            );
        }
        self.store.forget(&spec.cartridge_id);

        let provider = Arc::new(WcmpProvider {
            cartridge: spec.cartridge_id.clone(),
            commands: self.commands.clone(),
            routines: Self::route_table(spec, &components),
            routine_capabilities: Mutex::new(spec.routine_capabilities.clone()),
            config: Mutex::new(spec.config_doc.clone()),
        });
        self.hosted.lock().expect("hosted lock").insert(
            spec.cartridge_id.clone(),
            Running {
                revision: spec.revision,
                components,
                provider: Arc::clone(&provider),
            },
        );
        Hosted::Ready(provider)
    }

    fn hosts(&self, cartridge_id: &CartridgeId) -> bool {
        self.hosted
            .lock()
            .expect("hosted lock")
            .contains_key(cartridge_id)
    }

    async fn retire(&self, cartridge_id: &CartridgeId) {
        let running = self
            .hosted
            .lock()
            .expect("hosted lock")
            .remove(cartridge_id);
        if let Some(running) = running {
            for component in running.components.values() {
                self.unload(component);
            }
        }
        self.store.forget(cartridge_id);
    }
}

/// The digest a [`BlobId`] is: blake3 of the bytes.
fn blake3_check(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

/// Routes an operation to the workload for its routine's component.
struct RoutineTarget {
    workload_id: String,
    /// The component the workload runs, which a fault names.
    artifact: BlobId,
    routine_key: String,
    export: String,
}

/// Calls one running routine component over in-process `wasi:http`.
struct WcmpProvider {
    cartridge: CartridgeId,
    commands: mpsc::UnboundedSender<driver::Command>,
    routines: BTreeMap<String, RoutineTarget>,
    routine_capabilities: Mutex<BTreeMap<String, RoutineCapabilities>>,
    config: Mutex<big_cabinet_core::dmeta::DocId>,
}

impl WcmpProvider {
    fn set_capabilities(&self, capabilities: BTreeMap<String, RoutineCapabilities>) {
        *self
            .routine_capabilities
            .lock()
            .expect("routine capabilities lock") = capabilities;
    }

    fn set_config(&self, doc_id: big_cabinet_core::dmeta::DocId) {
        *self.config.lock().expect("config lock") = doc_id;
    }

    /// The answer to a call the guest failed, as the wasmtime executor gives it: `502` whose
    /// body is `{ "error": "GuestFault", "message", "fault" }`, logged at `error`.
    fn fault(&self, routine: &RoutineTarget, error: &CallError) -> ProviderError {
        let fault = GuestFault {
            kind: FaultKind::Trap,
            message: error.to_string(),
            component_hash: routine.artifact,
            frames: Vec::new(),
        };
        tracing::error!(
            cartridge = %self.cartridge,
            component_hash = %fault.component_hash,
            "{}",
            fault.message
        );
        ProviderError::Failed {
            status: 502,
            body: json!({
                "error": "GuestFault",
                "message": fault.message,
                "fault": fault,
            }),
        }
    }
}

/// A message body as the bytes the host hands a guest, with the content type and length headers
/// that go with it.
async fn body_bytes(body: XrpcBody) -> Result<(Bytes, Option<String>), ProviderError> {
    match body {
        XrpcBody::Json(body) => Ok((Bytes::from(body), Some("application/json".to_owned()))),
        XrpcBody::Bytes(mut body) => {
            let mime = body.mime.clone();
            let mut whole = Vec::new();
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|error| gateway_error(format!("request body: {error}")))?;
                if whole.len() + chunk.len() > MAX_BODY_OCTETS {
                    return Err(gateway_error(format!(
                        "a request body over {MAX_BODY_OCTETS} bytes"
                    )));
                }
                whole.extend_from_slice(&chunk);
            }
            Ok((Bytes::from(whole), mime))
        }
    }
}

#[async_trait]
impl Provider for WcmpProvider {
    async fn call(
        &self,
        caller: &Caller,
        operation: &str,
        request: &RequestContext,
        context: &InvocationContext,
        input: Value,
        body: Option<Body>,
    ) -> Result<Body, ProviderError> {
        let body = match body {
            None => XrpcBody::json(serde_json::to_vec(&input).expect("a JSON value serializes")),
            Some(Body::Bytes(body)) => XrpcBody::Bytes(body),
            Some(Body::Json(body)) => {
                XrpcBody::json(serde_json::to_vec(&body).expect("a JSON value serializes"))
            }
            #[cfg(unix)]
            Some(Body::Descriptors(_)) => return Err(big_nodule::wire::descriptor_body_refused()),
        };

        // The guest sees the contract every XRPC hop speaks, built by the shared `wire`.
        let config_doc = self.config.lock().expect("config lock").clone();
        let routine = self
            .routines
            .get(operation)
            .expect("dispatch routed an operation without an admitted routine");
        assert_eq!(
            routine.export, "handle",
            "the nodule HTTP ABI uses the shared handle export"
        );
        let headers = delivery_headers(
            caller,
            request,
            context,
            &config_doc,
            self.routine_capabilities
                .lock()
                .expect("routine capabilities lock")
                .get(&routine.routine_key)
                .expect("a ready routine has capabilities"),
        );
        let (body, mime) = body_bytes(body).await?;
        let path = match &context.http {
            Some(HttpForm::Post { query }) if !query.is_empty() => {
                format!("/xrpc/{operation}?{query}")
            }
            _ => format!("/xrpc/{operation}"),
        };
        let mut http_request = http::Request::post(format!("http://{AUTHORITY}{path}"));
        if let Some(mime) = mime {
            http_request = http_request.header(http::header::CONTENT_TYPE, mime);
        }
        http_request = http_request.header(http::header::CONTENT_LENGTH, body.len());
        http_request
            .headers_mut()
            .expect("a fresh request builder has headers")
            .extend(headers);
        // The operation is an NSID the router resolved, so the URI and headers are valid.
        let http_request = http_request.body(body).expect("a well-formed request");

        let (reply, answered) = oneshot::channel();
        self.commands
            .send(driver::Command::Call {
                workload_id: routine.workload_id.clone(),
                request: http_request,
                reply,
            })
            .expect("the driver outlives the executor's calls");
        let response = answered
            .await
            .expect("the driver answers every call")
            .map_err(|error| self.fault(routine, &error))?;
        let (parts, body) = response.into_parts();
        let mime = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let is_json = mime
            .as_deref()
            .is_some_and(method_core::is_json_content_type);
        if is_json {
            if body.len() > MAX_MESSAGE_OCTETS {
                return Err(gateway_error(format!(
                    "a JSON response over {MAX_MESSAGE_OCTETS} bytes"
                )));
            }
            provider_result(parts.status, &body).map(Body::Json)
        } else if parts.status.is_success() {
            let length = body.len() as u64;
            let mut body = ByteBody::new(futures::stream::once(async move {
                Ok::<_, std::io::Error>(body)
            }))
            .with_length(length);
            if let Some(mime) = mime {
                body = body.with_mime(mime);
            }
            Ok(Body::Bytes(body))
        } else {
            Err(gateway_error("a failed byte response is not an XRPC error"))
        }
    }
}

#[cfg(test)]
mod tests;
