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
//! Stdout and stderr of every workload are captured (not inherited) by [`stdio`]: they become
//! `tracing` events at target `guest` (labelled with the workload's [`HttpSpec::label`]) and the
//! last 16 KiB of each is carried by the [`Fault`] of a failed call.
//!
//! Not carried over from `big_nodule_wasm` (it still serves the node until the executor collapse
//! lands): `materialize` working mounts of blob content; a plain `working_mount` directory is
//! supported.

mod stdio;

pub use wash_runtime::wasmtime;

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
use wasm_rt::Egress as RtEgress;
use wasm_rt::Fault;
use wasm_rt::FaultFrame;
use wasm_rt::FaultKind;
use wasm_rt::HttpSpec;
use wasm_rt::HttpWorkload;
use wasm_rt::Limits;
use wasm_rt::LoadError;
use wasm_rt::Runtime;
use wasmtime_wasi_http::Error as WasiHttpError;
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
    engine: Engine,
    pipes: stdio::Pipes,
    ingress: Arc<Ingress<Sealed, EgressAdapter>>,
    egresses: Egresses,
    next: AtomicU64,
}

/// Instances the shared engine's pool holds at once, of each kind (component instances, core
/// instances, memories, tables). A nodule instantiates per call and a micro holds one instance
/// for its whole life, so this bounds concurrent calls plus live micros: 256 is far above what a
/// node runs together, and reserves `256 x 64 MiB` = 16 GiB of address space (untouched until a
/// guest grows into it), well under a 39-bit mobile address space.
const POOL_INSTANCES: u32 = 256;

/// Largest linear memory a pooled guest may grow to, matching the 64 MiB micro stores enforce.
const POOL_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// The configuration of the node's one wasmtime engine, which nodules and micros both run on.
///
/// It is the micros' configuration (what `clay_rt_wasmtime` used to build for itself) with the
/// pooling allocator nodules need, because that is the stricter one and nodules run fine under it:
/// - fuel is counted, so a store can be metered (wash sets its own stores to unlimited fuel);
/// - the component-model async ABI is on, which WASI p3 lifts its streams through;
/// - instances come from a pool of [`POOL_INSTANCES`] slots of [`POOL_MEMORY_BYTES`] each:
///   nodules instantiate on every call, which on-demand allocation makes mmap-heavy. wash only
///   installs its own pool for a default config, so the pool is named here and wash is handed
///   this config as is.
///
/// Both worlds are handed this one policy so that the engine they share is the same engine
/// whichever of them started it.
pub fn engine_config() -> wash_runtime::wasmtime::Config {
    let mut pool = wash_runtime::wasmtime::PoolingAllocationConfig::default();
    pool.total_component_instances(POOL_INSTANCES)
        .total_core_instances(POOL_INSTANCES)
        .total_memories(POOL_INSTANCES)
        .total_tables(POOL_INSTANCES)
        .max_memory_size(POOL_MEMORY_BYTES);
    let mut config = wash_runtime::wasmtime::Config::new();
    config.consume_fuel(true);
    config.wasm_component_model_async(true);
    config.allocation_strategy(wash_runtime::wasmtime::InstanceAllocationStrategy::Pooling(
        pool,
    ));
    config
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
    let pipes = stdio::Pipes::default();
    let engine = Engine::builder()
        .with_config(engine_config())
        .with_guest_stdio(Arc::new(stdio::Stdio(Arc::clone(&pipes))))
        .with_allowed_host_paths(mount_root)
        .build()
        .map_err(|error| error.to_string())?;
    let host = HostBuilder::new()
        .with_engine(engine.clone())
        .with_friendly_name("wasm-rt")
        .with_http_handler(Arc::clone(&ingress) as Arc<dyn HostHandler>)
        .build()
        .map_err(|error| error.to_string())?
        .start()
        .await
        .map_err(|error| error.to_string())?;
    Ok(Arc::new(WasmtimeRuntime {
        host,
        engine,
        pipes,
        ingress,
        egresses,
        next: AtomicU64::new(0),
    }))
}

impl WasmtimeRuntime {
    /// The node's one wasmtime engine, shared with clay's micro runtimes.
    pub fn wasmtime_engine(&self) -> &wash_runtime::wasmtime::Engine {
        self.engine.inner()
    }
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

    /// The node's one `wasmtime::Engine`, the very engine wash runs nodules on, for clay's
    /// runtimes to bind against: `runtime.engine().downcast_ref::<wash_runtime::wasmtime::Engine>()`.
    fn engine(&self) -> &dyn Any {
        self.engine.inner()
    }

    async fn load_http(&self, spec: HttpSpec) -> Result<Arc<dyn HttpWorkload>, LoadError> {
        let id = format!(
            "{}#{}",
            spec.label,
            self.next.fetch_add(1, Ordering::Relaxed)
        );
        // wash asks for the workload's stdio while starting it, so the pipes exist first.
        let pipes = Arc::new(stdio::WorkloadPipes::new(&spec.label));
        self.pipes
            .lock()
            .expect("pipes lock")
            .insert(id.clone(), Arc::clone(&pipes));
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
                            .expect(
                                "a working mount's path is UTF-8 because wash volumes are strings",
                            )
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
            self.pipes.lock().expect("pipes lock").remove(&id);
            self.egresses.lock().expect("egresses lock").remove(&id);
            return Err(LoadError::Failed(format!("{error:#}")));
        }
        Ok(Arc::new(WasmtimeWorkload {
            pipes,
            registry: Arc::clone(&self.pipes),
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
    /// This workload's captured stdio, which a fault carries the tails of.
    pipes: Arc<stdio::WorkloadPipes>,
    /// The runtime's registry of pipes, which the entry of this workload is removed from on stop.
    registry: stdio::Pipes,
    host: Arc<Host>,
    ingress: Arc<Ingress<Sealed, EgressAdapter>>,
    egresses: Egresses,
    max_body_octets: usize,
}

impl Drop for WasmtimeWorkload {
    fn drop(&mut self) {
        // The egress stays registered until the workload is stopped, so calls still draining
        // keep their identity.
        let (host, egresses, registry, id) = (
            Arc::clone(&self.host),
            Arc::clone(&self.egresses),
            Arc::clone(&self.registry),
            self.id.clone(),
        );
        tokio::spawn(async move {
            host.workload_stop(WorkloadStopRequest {
                workload_id: id.clone(),
            })
            .await
            .expect("stopping a workload this runtime started");
            egresses.lock().expect("egresses lock").remove(&id);
            registry.lock().expect("pipes lock").remove(&id);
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

impl WasmtimeWorkload {
    /// `fault` with the last output of this workload's stdout and stderr, which a Rust guest
    /// prints its panic message to just before it traps.
    fn with_tails(&self, mut fault: Fault) -> Fault {
        (fault.stdout_tail, fault.stderr_tail) = self.pipes.tails();
        fault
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
            .map_err(|error| self.with_tails(fault_of(error)))?;
        let (parts, body) = response.into_parts();
        let body = Limited::new(body, self.max_body_octets)
            .collect()
            .await
            .map_err(|error| {
                self.with_tails(host_fault(
                    format!("the response body failed: {error}"),
                    FaultKind::TooLarge,
                ))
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

    async fn on_workload_unbind(
        &self,
        _workload_id: &str,
    ) -> wash_runtime::wasmtime::anyhow::Result<()> {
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

/// The response a guest reads, with exactly the headers the egress answered with. A guest's
/// `wasi:http` client decodes `Link` pagination, `ETag` revalidation, `Retry-After` and
/// `X-RateLimit-*` from them, and which engine hosts the guest must not decide which of them it
/// sees: the polyfill backend hands every header over.
fn answer(status: hyper::StatusCode, headers: hyper::HeaderMap, body: Bytes) -> SendResult {
    let mut response = hyper::Response::new(
        Full::new(body)
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    *response.headers_mut() = headers;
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
                return answer(
                    hyper::StatusCode::SERVICE_UNAVAILABLE,
                    hyper::HeaderMap::new(),
                    Bytes::new(),
                );
            };
            let (parts, body) = request.into_parts();
            // A body the host will not hold whole never reaches the egress, so nothing was sent
            // and there is no response to answer with: the guest's own request failed, which
            // `wasi:http` reports as an error code (the polyfill backend's `internal-error`).
            let body = Limited::new(body, max).collect().await.map_err(|error| {
                WasiHttpError::InternalError(Some(format!(
                    "the request body failed or is over {max} bytes: {error}"
                )))
            })?;
            // An `Egress` `Err` is a transport failure, which `wasi:http` reports as an error
            // code and never as an HTTP response: a fabricated `502` would tell the guest a
            // server answered when none did.
            let response = egress
                .send(http::Request::from_parts(parts, body.to_bytes()))
                .await
                .map_err(|message| WasiHttpError::InternalError(Some(message)))?;
            let (parts, body) = response.into_parts();
            answer(parts.status, parts.headers, body)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An egress that answers what the closure says, for the adapter to hand requests to.
    struct Fake<F>(F);

    #[async_trait]
    impl<F> RtEgress for Fake<F>
    where
        F: Fn(http::Request<Bytes>) -> Result<http::Response<Bytes>, String>
            + Send
            + Sync
            + 'static,
    {
        async fn send(
            &self,
            request: http::Request<Bytes>,
        ) -> Result<http::Response<Bytes>, String> {
            (self.0)(request)
        }
    }

    fn adapter(
        workload_id: &str,
        egress: impl Fn(http::Request<Bytes>) -> Result<http::Response<Bytes>, String>
        + Send
        + Sync
        + 'static,
        max_body_octets: usize,
    ) -> EgressAdapter {
        let egresses = Egresses::default();
        egresses.lock().expect("egresses lock").insert(
            workload_id.to_owned(),
            (Arc::new(Fake(egress)), max_body_octets),
        );
        EgressAdapter { egresses }
    }

    fn request(body: &'static [u8]) -> hyper::Request<WasiBody> {
        hyper::Request::post("http://example.test/xrpc/org.example.thing")
            .header(hyper::header::AUTHORIZATION, "Bearer cap")
            .body(
                Full::new(Bytes::from_static(body))
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .expect("a well-formed request")
    }

    async fn send(
        adapter: &EgressAdapter,
        workload_id: &str,
        request: hyper::Request<WasiBody>,
    ) -> SendResult {
        Box::into_pin(adapter.send_request(workload_id, request, None, Box::new(async { Ok(()) })))
            .await
    }

    /// The guest reads every header the egress answered with, repeated ones included: which
    /// engine hosts a nodule must not decide whether its `Link` pagination, `ETag`,
    /// `Retry-After` or rate-limit headers reach the guest.
    #[tokio::test]
    async fn a_guest_reads_every_header_the_egress_answered_with() {
        let adapter = adapter(
            "w",
            |_| {
                let mut response = http::Response::builder()
                    .status(429)
                    .header("content-type", "application/json")
                    .header("etag", "\"abc\"")
                    .header("retry-after", "30")
                    .header("x-ratelimit-remaining", "0")
                    .header("link", "<https://api.example/p2>; rel=\"next\"")
                    .header("link", "<https://api.example/p9>; rel=\"last\"")
                    .body(Bytes::from_static(b"{}"))
                    .expect("a well-formed response");
                response
                    .headers_mut()
                    .insert("location", "https://api.example/other".parse().unwrap());
                Ok(response)
            },
            64,
        );
        let (response, _io) = send(&adapter, "w", request(b"")).await.expect("an answer");
        assert_eq!(response.status(), 429);
        let headers = response.headers();
        assert_eq!(headers.get("content-type").unwrap(), "application/json");
        assert_eq!(headers.get("etag").unwrap(), "\"abc\"");
        assert_eq!(headers.get("retry-after").unwrap(), "30");
        assert_eq!(headers.get("x-ratelimit-remaining").unwrap(), "0");
        assert_eq!(
            headers.get("location").unwrap(),
            "https://api.example/other"
        );
        let links: Vec<_> = headers
            .get_all("link")
            .iter()
            .map(|value| value.to_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            links,
            [
                "<https://api.example/p2>; rel=\"next\"",
                "<https://api.example/p9>; rel=\"last\""
            ]
        );
        let body = response
            .into_body()
            .collect()
            .await
            .expect("a complete body")
            .to_bytes();
        assert_eq!(body, Bytes::from_static(b"{}"));
    }

    /// An egress failure is the guest's transport error, which `wasi:http` reports as an error
    /// code: no HTTP response is fabricated for it, and none of the error's text is lost.
    #[tokio::test]
    async fn a_transport_failure_is_a_wasi_http_error_and_never_a_response() {
        let adapter = adapter("w", |_| Err("the connection was reset".to_owned()), 64);
        match send(&adapter, "w", request(b"")).await {
            Err(WasiHttpError::InternalError(Some(message))) => {
                assert_eq!(message, "the connection was reset");
            }
            Err(other) => panic!("a transport failure was not internal-error: {other:?}"),
            Ok(_) => panic!("a transport failure was answered with an HTTP response"),
        }
    }

    /// A request body over the cap never reached the egress, so nothing was sent and no server
    /// answered: the guest's own request failed, as the polyfill backend reports it.
    #[tokio::test]
    async fn a_request_body_over_the_cap_is_a_wasi_http_error() {
        let adapter = adapter(
            "w",
            |_| panic!("an over-cap body must not reach the egress"),
            4,
        );
        match send(&adapter, "w", request(b"12345678")).await {
            Err(WasiHttpError::InternalError(Some(message))) => {
                assert!(message.contains("over 4 bytes"), "{message}");
            }
            Err(other) => panic!("an over-cap body was not internal-error: {other:?}"),
            Ok(_) => panic!("an over-cap body was answered with an HTTP response"),
        }
    }

    /// A call that outlived its workload has no egress left and is answered like a call to a
    /// drained upstream.
    #[tokio::test]
    async fn a_call_that_outlived_its_workload_is_answered_service_unavailable() {
        let adapter = adapter("w", |_| panic!("an unknown workload has no egress"), 64);
        let (response, _io) = send(&adapter, "gone", request(b""))
            .await
            .expect("an answer");
        assert_eq!(response.status(), hyper::StatusCode::SERVICE_UNAVAILABLE);
    }
}
