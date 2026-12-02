//! The nodule executor: a [`NoduleExecutor`] that hosts each declared nodule component through
//! the node's one [`wasm_rt::Runtime`], so the same executor runs on wasmtime natively and on the
//! component-model polyfill (`wasm_rt_wcmp`) where there is no wasmtime. It never looks at which
//! engine it has.
//!
//! A call enters the component as a `wasi:http/handler@0.3.0#handle` request, built by the
//! shared `big_nodule_exec::wire`, and the guest's outgoing requests go to `dispatch.local`, served by
//! the shared `big_nodule_exec::egress`. What a backend does not provide (see the `wasm_rt_wcmp` and
//! wasmtime backend docs: `#net` egress, a working mount, streaming bodies, fuel) shows up as a
//! refusal from the backend or as the egress's own answer, not as a branch here.
//!
//! Handler bytes come from a [`HandlerStore`], not the blob service, so the executor does not
//! depend on the blob service's shape.

mod egress;
mod materialize;
mod mount;
mod net;
pub use egress::DispatchEgress;
pub use egress::NoduleEgress;
pub use materialize::WORKING_MOUNT;
pub use mount::Materialized;
pub use mount::Mount;
pub use mount::Mounts;

use async_trait::async_trait;
use big_blobs_core::BlobId;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Component as ManifestComponent;
use big_cartridges_core::Digest;
use big_cartridges_core::Revision;
use big_dispatch_router::Caller;
use big_dispatch_router::Provider;
use big_dispatch_router::ProviderError;
use big_dispatch_core::Body;
use big_dispatch_core::HttpForm;
use big_dispatch_core::InvocationContext;
use big_dispatch_core::Readiness;
use service_client_core_rs::xrpc::XrpcBody;
use big_nodule_exec::egress::WorkloadCaller;
use big_nodule_exec::executor::HandlerSpec;
use big_nodule_exec::executor::Hosted;
use big_nodule_exec::executor::NoduleExecutor;
use big_nodule_exec::executor::Reensure;
use big_nodule_exec::executor::RoutineCapabilities;
use big_nodule_exec::wire::delivery_headers;
use big_nodule_exec::wire::gateway_error;
use big_nodule_exec::wire::provider_result;
use bytes::Bytes;
use futures::StreamExt;
use method_core::ByteBody;
use serde_json::Value;
use serde_json::json;
use service_utils_rs::RequestContext;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use wasm_rt::Fault;
use wasm_rt::HttpSpec;
use wasm_rt::HttpWorkload;
use wasm_rt::Runtime;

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

fn component_digest(component: &ManifestComponent) -> Digest {
    let ManifestComponent::Wasm(component) = component else {
        panic!("a nodule component is not wasm")
    };
    component.digest
}

/// Hosts nodule handlers on a [`Runtime`].
pub struct RuntimeExecutor {
    store: Arc<dyn HandlerStore>,
    runtime: Arc<dyn Runtime>,
    egress: Arc<dyn NoduleEgress>,
    /// The node's switch for `NetTarget::HOST_LOOPBACK`: only when it is on does that name, for
    /// the ports a cartridge holds a `grant/net` for, reach `127.0.0.1`. A guest's own `127.0.0.1`
    /// and `localhost` never do.
    allow_host_loopback: bool,
    /// Where workloads' working directories come from: `None` gives them none, and a
    /// `materialize` request is answered `NotImplemented`.
    mounts: Option<Arc<dyn Mounts>>,
    /// What `ensure` started, by cartridge. Never locked across an await: `ensure` and `retire`
    /// are only called from the nodule service's state actor, one at a time.
    hosted: Mutex<BTreeMap<CartridgeId, Running>>,
}

struct RunningComponent {
    workload: Arc<dyn HttpWorkload>,
    artifact: BlobId,
    /// Removed once the workload is retired.
    mount: Option<Arc<dyn Mount>>,
}

impl Running {
    /// Stops the workloads (calls already running finish) and removes their mounts.
    async fn stop(self) {
        let mounts: Vec<_> = self
            .components
            .into_values()
            .filter_map(|component| component.mount)
            .collect();
        for mount in mounts {
            mount.remove().await.expect("removing a working mount");
        }
    }
}

struct Running {
    revision: Revision,
    components: BTreeMap<String, RunningComponent>,
    provider: Arc<RuntimeProvider>,
}

/// The executor over `runtime`.
pub fn boot(
    store: Arc<dyn HandlerStore>,
    egress: Arc<dyn NoduleEgress>,
    runtime: Arc<dyn Runtime>,
    allow_host_loopback: bool,
    mounts: Option<Arc<dyn Mounts>>,
) -> Arc<RuntimeExecutor> {
    Arc::new(RuntimeExecutor {
        store,
        runtime,
        egress,
        allow_host_loopback,
        mounts,
        hosted: Mutex::default(),
    })
}

impl RuntimeExecutor {
    async fn load(
        &self,
        label: String,
        spec: &HandlerSpec,
        bytes: Vec<u8>,
    ) -> Result<(Arc<dyn HttpWorkload>, Option<Arc<dyn Mount>>), wasm_rt::LoadError> {
        let mount = match &self.mounts {
            Some(mounts) => Some(
                mounts
                    .create()
                    .await
                    .expect("creating a working mount"),
            ),
            None => None,
        };
        let loaded = self
            .runtime
            .load_http(HttpSpec {
                label,
                bytes,
                egress: Arc::new(egress::WorkloadEgress::new(
                    Arc::clone(&self.egress),
                    WorkloadCaller {
                        signer: spec.actor.capability,
                        missing_authority: spec.missing_authority.clone(),
                    },
                    self.allow_host_loopback,
                    mount.clone(),
                )),
                max_body_octets: MAX_BODY_OCTETS,
                working_mount: mount.as_ref().map(|mount| mount.dir().to_owned()),
            })
            .await;
        match loaded {
            Ok(workload) => Ok((workload, mount)),
            Err(error) => {
                if let Some(mount) = mount {
                    mount.remove().await.expect("removing a working mount");
                }
                Err(error)
            }
        }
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
                        workload: Arc::clone(&component.workload),
                        artifact: component.artifact,
                        export: routine.export.clone(),
                    },
                )
            })
            .collect()
    }
}

#[async_trait]
impl NoduleExecutor for RuntimeExecutor {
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
            stale.stop().await;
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
            let label = format!("nodule/{}/{}/{}", spec.cartridge_id, spec.revision, key);
            let (workload, mount) = match self.load(label, spec, component_bytes).await {
                Ok(loaded) => loaded,
                Err(error) => {
                tracing::warn!(
                    cartridge = %spec.cartridge_id,
                    revision = %spec.revision,
                    component = key,
                    "nodule component failed to load: {error}"
                );
                return Hosted::NotReady(Readiness::ExecutorUnavailable);
                }
            };
            components.insert(
                key,
                RunningComponent {
                    workload,
                    artifact,
                    mount,
                },
            );
        }
        self.store.forget(&spec.cartridge_id);

        let provider = Arc::new(RuntimeProvider {
            cartridge: spec.cartridge_id.clone(),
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
            running.stop().await;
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
    workload: Arc<dyn HttpWorkload>,
    /// The component the workload runs, which a fault names.
    artifact: BlobId,
    routine_key: String,
    export: String,
}

/// Calls one running routine component over in-process `wasi:http`.
struct RuntimeProvider {
    cartridge: CartridgeId,
    routines: BTreeMap<String, RoutineTarget>,
    routine_capabilities: Mutex<BTreeMap<String, RoutineCapabilities>>,
    config: Mutex<big_cabinet_core::dmeta::DocId>,
}

impl RuntimeProvider {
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
    fn fault(&self, routine: &RoutineTarget, fault: &Fault) -> ProviderError {
        tracing::error!(
            cartridge = %self.cartridge,
            component_hash = %routine.artifact,
            kind = ?fault.kind,
            frames = ?fault.frames,
            stdout_tail = fault.stdout_tail,
            stderr_tail = fault.stderr_tail,
            "{}",
            fault.message
        );
        let mut body = serde_json::to_value(fault).expect("a fault serializes");
        body["component_hash"] = json!(routine.artifact);
        ProviderError::Failed {
            status: 502,
            body: json!({
                "error": "GuestFault",
                "message": fault.message,
                "fault": body,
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
impl Provider for RuntimeProvider {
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
            Some(Body::Descriptors(_)) => return Err(big_nodule_exec::wire::descriptor_body_refused()),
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

        let response = routine
            .workload
            .call(http_request)
            .await
            .map_err(|fault| self.fault(routine, &fault))?;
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
