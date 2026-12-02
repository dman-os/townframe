#![recursion_limit = "256"]
//! The wasmtime backend of [`wasm_rt`]: [`WasmtimeRuntime`] hosts components in one
//! wash-runtime `Host`.
//!
//! wash owns the host, the HTTP ingress and the workload volumes; that stays in here. Each
//! [`Runtime::load_http`] starts one wash workload (a `wasi:http/handler@0.3.0` component), each
//! call enters it through wash's in-process [`Ingress::dispatch_request`] (nothing is reachable
//! over the network: the ingress router refuses every incoming request), and a workload's
//! outgoing `wasi:http` requests all go to the [`Egress`] its spec carried, which is where a
//! nodule's `dispatch.local` calls, `#net` requests and the like are decided, identically for
//! every backend.
//!
//! Not carried over from `big_nodule_wasm` yet (it still serves the node until the executor
//! collapse lands): stdout/stderr tails and `materialize` working mounts of blob content (a
//! plain `working_mount` directory is supported), and the `#net` client, which belongs to the
//! egress now.

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::BodyExt;
use http_body_util::Full;
use http_body_util::Limited;
use std::any::Any;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use wasm_rt::Egress as RtEgress;
use wasm_rt::Fault;
use wasm_rt::FaultFrame;
use wasm_rt::FaultKind;
use wasm_rt::HttpSpec;
use wasm_rt::HttpWorkload;
use wasm_rt::Limits;
use wasm_rt::LoadError;
use wasm_rt::Runtime;
use wash_runtime::engine::Engine;
use wash_runtime::engine::workload::ResolvedWorkload;
use wash_runtime::host::Host;
use wash_runtime::host::HostApi;
use wash_runtime::host::HostBuilder;
use wash_runtime::host::allowed_hosts::AllowedHost;
use wash_runtime::host::http::HostHandler;
use wash_runtime::host::http::Ingress;
use wash_runtime::host::http::OutgoingHandler;
use wash_runtime::host::http::RequestIoFuture;
use wash_runtime::host::http::RouteError;
use wash_runtime::host::http::Router;
use wash_runtime::host::http::SendFuture;
use wash_runtime::host::http::SendResult;
use wash_runtime::types::Component;
use wash_runtime::types::HostPathVolume;
use wash_runtime::types::LocalResources;
use wash_runtime::types::Volume;
use wash_runtime::types::VolumeMount;
use wash_runtime::types::VolumeType;
use wash_runtime::types::Workload;
use wash_runtime::types::WorkloadStartRequest;
use wash_runtime::types::WorkloadStopRequest;
use wash_runtime::wasmtime::WasmBacktrace;
use wash_runtime::wit::WitInterface;
use wasmtime_wasi_http::RequestOptions;
use wasmtime_wasi_http::WasiBody;

/// The authority every call is addressed to; the workload is picked by id, not by `Host`.
const AUTHORITY: &str = "nodule.local";

/// Where a guest's working directory appears, preopened read-write.
const WORKING_MOUNT: &str = "/work";

/// The workloads' egresses, by wash workload id, shared with the ingress's outgoing handler.
type Egresses = Arc<Mutex<HashMap<String, (Arc<dyn RtEgress>, usize)>>>;

pub struct WasmtimeRuntime {
    host: Arc<Host>,
    ingress: Arc<Ingress<Sealed, EgressAdapter>>,
    egresses: Egresses,
    next: AtomicU64,
}

/// Starts the wash host. `mount_root` is the one directory a workload's `working_mount` may
/// live under (wash refuses any other host path).
pub async fn boot(mount_root: Option<PathBuf>) -> Result<Arc<WasmtimeRuntime>, String> {
    let egresses = Egresses::default();
    let ingress = Arc::new(
        Ingress::builder(Sealed, "127.0.0.1:0".parse().expect("literal address"))
            .outgoing_handler(EgressAdapter {
                egresses: Arc::clone(&egresses),
            })
            .build()
            .await
            .map_err(|error| error.to_string())?,
    );
    let engine = Engine::builder()
        .with_allowed_host_paths(mount_root)
        .build()
        .map_err(|error| error.to_string())?;
    let host = HostBuilder::new()
        .with_engine(engine)
        .with_friendly_name("wasm-rt")
        .with_http_handler(Arc::clone(&ingress) as Arc<dyn HostHandler>)
        .build()
        .map_err(|error| error.to_string())?
        .start()
        .await
        .map_err(|error| error.to_string())?;
    Ok(Arc::new(WasmtimeRuntime {
        host,
        ingress,
        egresses,
        next: AtomicU64::new(0),
    }))
}

#[async_trait]
impl Runtime for WasmtimeRuntime {
    fn name(&self) -> &'static str {
        "wasmtime"
    }

    /// wash enforces no fuel or memory cap yet; the engine's own pooling limits apply.
    fn limits(&self) -> Limits {
        Limits::default()
    }

    /// The wash `Host` (which owns the wasmtime engine).
    fn engine(&self) -> &(dyn Any + Send + Sync) {
        &self.host
    }

    async fn load_http(&self, spec: HttpSpec) -> Result<Arc<dyn HttpWorkload>, LoadError> {
        let id = format!("{}#{}", spec.label, self.next.fetch_add(1, Ordering::Relaxed));
        self.egresses
            .lock()
            .expect("egresses lock")
            .insert(id.clone(), (Arc::clone(&spec.egress), spec.max_body_octets));
        let (volumes, volume_mounts) = match &spec.working_mount {
            None => (Vec::new(), Vec::new()),
            Some(dir) => (
                vec![Volume {
                    name: "work".to_owned(),
                    volume_type: VolumeType::HostPath(HostPathVolume {
                        local_path: dir
                            .to_str()
                            .expect("a working mount's path is UTF-8 because wash volumes are strings")
                            .to_owned(),
                    }),
                }],
                vec![VolumeMount {
                    name: "work".to_owned(),
                    mount_path: WORKING_MOUNT.to_owned(),
                    read_only: false,
                }],
            ),
        };
        let started = self
            .host
            .workload_start(WorkloadStartRequest {
                workload_id: id.clone(),
                workload: Workload {
                    namespace: "nodules".to_owned(),
                    name: spec.label.clone(),
                    annotations: Default::default(),
                    service: None,
                    components: vec![Component {
                        name: "handler".to_owned(),
                        bytes: spec.bytes.into(),
                        pool_size: 0,
                        local_resources: LocalResources {
                            volume_mounts,
                            ..Default::default()
                        },
                        ..Default::default()
                    }],
                    host_interfaces: vec![WitInterface::from("wasi:http/handler@0.3.0")],
                    volumes,
                },
            })
            .await;
        if let Err(error) = started {
            self.egresses.lock().expect("egresses lock").remove(&id);
            return Err(LoadError::Failed(format!("{error:#}")));
        }
        Ok(Arc::new(WasmtimeWorkload {
            id,
            host: Arc::clone(&self.host),
            ingress: Arc::clone(&self.ingress),
            egresses: Arc::clone(&self.egresses),
            max_body_octets: spec.max_body_octets,
        }))
    }
}

struct WasmtimeWorkload {
    id: String,
    host: Arc<Host>,
    ingress: Arc<Ingress<Sealed, EgressAdapter>>,
    egresses: Egresses,
    max_body_octets: usize,
}

impl Drop for WasmtimeWorkload {
    fn drop(&mut self) {
        // The egress stays registered until the workload is stopped, so calls still draining
        // keep their identity.
        let (host, egresses, id) = (Arc::clone(&self.host), Arc::clone(&self.egresses), self.id.clone());
        tokio::spawn(async move {
            host.workload_stop(WorkloadStopRequest {
                workload_id: id.clone(),
            })
            .await
            .expect("stopping a workload this runtime started");
            egresses.lock().expect("egresses lock").remove(&id);
        });
    }
}

fn host_fault(message: impl Into<String>, kind: FaultKind) -> Fault {
    Fault {
        kind,
        message: message.into(),
        frames: Vec::new(),
        stdout_tail: String::new(),
        stderr_tail: String::new(),
    }
}

fn fault_of(error: wash_runtime::wasmtime::anyhow::Error) -> Fault {
    let (kind, frames) = match error.downcast_ref::<WasmBacktrace>() {
        Some(backtrace) => (
            FaultKind::Trap,
            backtrace
                .frames()
                .iter()
                .map(|frame| FaultFrame {
                    func_index: frame.func_index(),
                    func_name: frame.func_name().map(str::to_owned),
                    module_offset: frame.module_offset(),
                })
                .collect(),
        ),
        None => (FaultKind::Host, Vec::new()),
    };
    Fault {
        kind,
        message: error.root_cause().to_string(),
        frames,
        stdout_tail: String::new(),
        stderr_tail: String::new(),
    }
}

#[async_trait]
impl HttpWorkload for WasmtimeWorkload {
    async fn call(&self, request: http::Request<Bytes>) -> Result<http::Response<Bytes>, Fault> {
        let (mut parts, body) = request.into_parts();
        // The workload is picked by id, so the authority is only what the guest sees.
        let path = parts
            .uri
            .path_and_query()
            .map_or("/", |target| target.as_str());
        parts.uri = format!("http://{AUTHORITY}{path}")
            .parse()
            .expect("an authority and a request path are a URI");
        let body: WasiBody = Full::new(body)
            .map_err(|never| match never {})
            .boxed_unsync();
        let request = hyper::Request::from_parts(parts, body);
        let response = self
            .ingress
            .dispatch_request(&self.id, request)
            .await
            .map_err(fault_of)?;
        let (parts, body) = response.into_parts();
        let body = Limited::new(body, self.max_body_octets)
            .collect()
            .await
            .map_err(|error| {
                host_fault(format!("the response body failed: {error}"), FaultKind::TooLarge)
            })?
            .to_bytes();
        Ok(http::Response::from_parts(parts, body))
    }
}

/// The ingress router: nothing is routable from outside. Calls enter through
/// [`Ingress::dispatch_request`], which consults no router.
struct Sealed;

#[async_trait]
impl Router for Sealed {
    async fn on_workload_resolved(
        &self,
        _resolved_handle: &ResolvedWorkload,
        _component_id: &str,
    ) -> wash_runtime::wasmtime::anyhow::Result<()> {
        Ok(())
    }

    async fn on_workload_unbind(&self, _workload_id: &str) -> wash_runtime::wasmtime::anyhow::Result<()> {
        Ok(())
    }

    /// Everything but gRPC is let through to the [`RtEgress`], which is where a request is
    /// decided. gRPC is refused because wash sends it around the outgoing handler (it needs
    /// HTTP/2), so its destination would never be checked.
    fn allow_outgoing_request(
        &self,
        _workload_id: &str,
        request: &hyper::Request<WasiBody>,
        _options: Option<RequestOptions>,
        _allowed_hosts: &[AllowedHost],
    ) -> wash_runtime::wasmtime::anyhow::Result<()> {
        if request
            .headers()
            .get(hyper::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.starts_with("application/grpc"))
        {
            wash_runtime::wasmtime::anyhow::bail!("nodule handlers may not send gRPC requests")
        }
        Ok(())
    }

    fn route_incoming_request(
        &self,
        _req: &hyper::Request<hyper::body::Incoming>,
    ) -> Result<String, RouteError> {
        Err(RouteError::NoWorkloadForHost(String::new()))
    }
}

/// Hands a workload's outgoing `wasi:http` requests to the egress of that workload.
#[derive(Clone)]
struct EgressAdapter {
    egresses: Egresses,
}

fn answer(status: hyper::StatusCode, body: Bytes, content_type: Option<&str>) -> SendResult {
    let mut builder = hyper::Response::builder().status(status);
    if let Some(content_type) = content_type {
        builder = builder.header(hyper::header::CONTENT_TYPE, content_type);
    }
    let length = body.len() as u64;
    let response = builder
        .header(hyper::header::CONTENT_LENGTH, length)
        .body(
            Full::new(body)
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .expect("a well-formed response");
    // Nothing is uploaded out of band: the request body was read in full above.
    let io: RequestIoFuture = Box::new(async { Ok(()) });
    Ok((response, io))
}

impl OutgoingHandler for EgressAdapter {
    fn send_request(
        &self,
        workload_id: &str,
        request: hyper::Request<WasiBody>,
        _options: Option<RequestOptions>,
        _fut: RequestIoFuture,
    ) -> SendFuture {
        let egress = self
            .egresses
            .lock()
            .expect("egresses lock")
            .get(workload_id)
            .cloned();
        Box::new(async move {
            // A call that outlives its stopped workload has no egress left: a gone upstream.
            let Some((egress, max)) = egress else {
                return answer(hyper::StatusCode::SERVICE_UNAVAILABLE, Bytes::new(), None);
            };
            let (parts, body) = request.into_parts();
            let body = match Limited::new(body, max).collect().await {
                Ok(body) => body.to_bytes(),
                Err(error) => {
                    let message = format!("the request body failed or is too large: {error}");
                    return answer(hyper::StatusCode::PAYLOAD_TOO_LARGE, Bytes::from(message), None);
                }
            };
            match egress.send(http::Request::from_parts(parts, body)).await {
                Ok(response) => {
                    let (parts, body) = response.into_parts();
                    let content_type = parts
                        .headers
                        .get(hyper::header::CONTENT_TYPE)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    answer(parts.status, body, content_type.as_deref())
                }
                Err(message) => answer(hyper::StatusCode::BAD_GATEWAY, Bytes::from(message), None),
            }
        })
    }
}

