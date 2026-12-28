//! The native nodule executor: serves a [`big_ndk::Nodule`] in-process in place of the wasm
//! component the author ships.
//!
//! It reports provider kind `"wasm"` because it stands in for the wasm nodule the author ships,
//! so grants behave as in production. Everything else on the path is the production one: the
//! delivery request is built by `big_nodule_exec::wire` and served by `big_ndk::serve`, and the
//! handler's outgoing calls go through `big_nodule_exec::egress::call` signed with the nodule's own
//! actor capability, so they are authorized exactly like wasm egress.
//!
//! Handler futures are not `Send` and a [`Provider`] must be, so each hosted nodule owns an OS
//! thread running a current-thread runtime and a `LocalSet`. Calls reach it over a channel and
//! answer through a oneshot.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread::JoinHandle;

use async_trait::async_trait;
use big_cabinet_core::authority::CapId;
use big_cartridges_core::CartridgeId;
use big_cartridges_core::Digest;
use big_cartridges_core::Revision;
use big_dispatch_core::Body;
use big_dispatch_core::DispatchProtocol;
use big_dispatch_core::InvocationContext;
use big_dispatch_router::Caller;
use big_dispatch_router::Provider;
use big_dispatch_router::ProviderError;
use big_ndk::HttpHandle;
use big_ndk::Nodule;
use big_nodule_exec::egress;
use big_nodule_exec::egress::WorkloadCaller;
use big_nodule_exec::executor::HandlerSpec;
use big_nodule_exec::executor::Hosted;
use big_nodule_exec::executor::NoduleExecutor;
use big_nodule_exec::executor::RoutineCapabilities;
use big_nodule_exec::wire::delivery_headers;
use big_nodule_exec::wire::gateway_error;
use big_nodule_exec::wire::provider_result;
use big_nodule_wasm::WasmExecutor;
use http::HeaderMap;
use http::Method;
use http::StatusCode;
use serde_json::Value;
use service_client_core_rs::transport::Client;
use service_client_core_rs::xrpc::HttpTransport;
use service_client_core_rs::xrpc::HttpTransportError;
use service_client_core_rs::xrpc::XrpcBody;
use service_client_core_rs::xrpc::XrpcRequest;
use service_client_core_rs::xrpc::XrpcResponse;
use service_utils_rs::RequestContext;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::LocalSet;

/// A nodule the harness hosts, type-erased over the author's [`Nodule`].
pub(crate) trait Registered: Send + Sync {
    /// Starts a thread serving the nodule, whose outgoing calls go over `egress`.
    fn start(&self, thread_name: String, egress: Egress) -> Started;
}

/// The registration of one nodule: the instance each request is served from a clone of. The
/// wasm component is stateless between requests (`export_nodule!` builds a fresh `Default` per
/// request), so a clone per request keeps state from leaking between calls here too.
pub(crate) struct Hosting<N>(pub(crate) Mutex<N>);

impl<N: Nodule + Clone + Send + 'static> Registered for Hosting<N> {
    fn start(&self, thread_name: String, egress: Egress) -> Started {
        let template = self.0.lock().expect("nodule template lock").clone();
        let (jobs, mut inbox) = mpsc::unbounded_channel::<Job>();
        let (stop, mut stopped) = oneshot::channel::<()>();
        let thread = std::thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("building the nodule thread's runtime");
                let local = LocalSet::new();
                let transport = HttpHandle::new(egress);
                local.block_on(&runtime, async {
                    loop {
                        let job = tokio::select! {
                            biased;
                            _ = &mut stopped => break,
                            job = inbox.recv() => match job {
                                Some(job) => job,
                                // Every sender is gone: nothing can call this nodule any more.
                                None => break,
                            },
                        };
                        let nodule = template.clone();
                        let transport = transport.clone();
                        tokio::task::spawn_local(async move {
                            let response = big_ndk::serve(
                                &nodule,
                                transport,
                                &Method::POST,
                                &job.path,
                                &job.headers,
                                job.body,
                            )
                            .await;
                            // The caller's deadline or cancellation drops its end of the reply
                            // channel while the handler runs, which is a call nobody awaits any
                            // more, not a lifecycle break.
                            drop(job.reply.send((response.status(), response.into_body())));
                        });
                    }
                });
                // Handlers still running (a call in flight when the nodule was retired) finish
                // before the thread ends, as a stopping wasm workload drains its requests.
                runtime.block_on(local);
            })
            .expect("spawning a nodule thread");
        Started { jobs, stop, thread }
    }
}

/// One request to a hosted nodule: the delivery the wire builds, and where the answer goes.
struct Job {
    path: String,
    headers: HeaderMap,
    body: XrpcBody,
    reply: oneshot::Sender<(StatusCode, XrpcBody)>,
}

pub(crate) struct Started {
    jobs: mpsc::UnboundedSender<Job>,
    stop: oneshot::Sender<()>,
    thread: JoinHandle<()>,
}

/// The `dispatch.local` egress of one hosted nodule: its calls are signed with the nodule's own
/// actor capability, which comes from the executor's table and never from the handler.
#[derive(Clone)]
pub(crate) struct Egress {
    dispatch: Client<DispatchProtocol>,
    caller: WorkloadCaller,
}

impl HttpTransport for Egress {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let XrpcRequest {
            method,
            path,
            headers,
            body,
        } = request;
        let (status, body) = if path.starts_with("http://") || path.starts_with("https://") {
            // The check is the host's own; this harness has no HTTP client of its own to
            // perform an allowed request with, so one that passes is answered as unimplemented.
            match egress::authorize_net(
                Some(&self.caller),
                egress::NetPlatform::Native,
                &method,
                &path.parse().expect("a test fixture sends a valid URL"),
                &headers,
            ) {
                Ok(_) => (
                    StatusCode::NOT_IMPLEMENTED,
                    XrpcBody::json(
                        br#"{"error":"NotImplemented","message":"the native harness performs no network requests"}"#
                            .to_vec(),
                    ),
                ),
                Err(refusal) => refusal,
            }
        } else {
            egress::call(
                &self.dispatch,
                Some(&self.caller),
                &method,
                &format!("/{path}"),
                &headers,
                body,
            )
            .await
        };
        Ok(XrpcResponse {
            status,
            headers: HeaderMap::new(),
            body,
        })
    }
}

struct NativeProvider {
    jobs: mpsc::UnboundedSender<Job>,
    routine_keys: BTreeMap<String, String>,
    routine_capabilities: Mutex<BTreeMap<String, RoutineCapabilities>>,
    config: Mutex<(
        big_cabinet_core::dmeta::DocId,
        big_cabinet_core::drawer::node::DrawerId,
    )>,
}

#[async_trait]
impl Provider for NativeProvider {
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
            Some(Body::Descriptors(_)) => {
                return Err(big_nodule_exec::wire::descriptor_body_refused());
            }
        };
        let (reply, answer) = oneshot::channel();
        let routine_key = self
            .routine_keys
            .get(operation)
            .expect("dispatch routed an operation without an admitted routine");
        let capabilities = self
            .routine_capabilities
            .lock()
            .expect("routine capabilities lock")
            .get(routine_key)
            .expect("a ready routine has capabilities")
            .clone();
        let (config_doc, config_drawer) = self.config.lock().expect("config lock").clone();
        let job = Job {
            path: format!("/xrpc/{operation}"),
            headers: delivery_headers(
                caller,
                request,
                context,
                &config_doc,
                &config_drawer,
                &capabilities,
            ),
            body,
            reply,
        };
        // A call that raced the nodule's retirement reaches a stopped thread. Like the wasm
        // provider's gone workload, that is a gateway failure, not a broken invariant.
        self.jobs
            .send(job)
            .map_err(|_| gateway_error("the nodule has been stopped"))?;
        let (status, body) = answer
            .await
            .map_err(|_| gateway_error("the nodule stopped before it answered"))?;
        match body {
            XrpcBody::Json(body) => provider_result(status, &body).map(Body::Json),
            XrpcBody::Bytes(body) if status.is_success() => Ok(Body::Bytes(body)),
            XrpcBody::Bytes(_) => Err(gateway_error("a failed byte response is not an XRPC error")),
        }
    }
}

struct Running {
    revision: Revision,
    actor: CapId,
    components: BTreeMap<String, Digest>,
    provider: Arc<NativeProvider>,
    stop: oneshot::Sender<()>,
    thread: JoinHandle<()>,
}

impl Running {
    async fn stop(self) {
        let stopped = self.stop.send(());
        let thread = self.thread;
        let joined = tokio::task::spawn_blocking(move || thread.join())
            .await
            .expect("joining a nodule thread");
        if let Err(payload) = joined {
            std::panic::resume_unwind(payload);
        }
        stopped.expect("a nodule thread ended before it was stopped");
    }
}

/// The cartridge every node carries whose nodule is the production wasm one (the micros runtime),
/// and the production executor that hosts it. The authors' nodules are the native ones.
pub(crate) struct CoreHost {
    pub(crate) cartridge_id: CartridgeId,
    pub(crate) wasm: Arc<WasmExecutor>,
}

pub(crate) struct NativeExecutor {
    core: CoreHost,
    nodules: BTreeMap<CartridgeId, Box<dyn Registered>>,
    dispatch: Client<DispatchProtocol>,
    hosted: Mutex<BTreeMap<CartridgeId, Running>>,
}

/// What the node minted for a cartridge's hosted nodule: the durable actor its calls are signed
/// with, and each routine's service handles by routine key (the same ones a wasm routine is
/// delivered).
#[derive(Clone)]
pub struct CartridgeHandles {
    pub actor: CapId,
    pub routines: BTreeMap<String, RoutineCapabilities>,
}

impl NativeExecutor {
    /// The handles of the nodule hosted for `cartridge_id`, as of its last `ensure`; `None` while
    /// it is not hosted (not enabled yet, or retired).
    pub(crate) fn handles(&self, cartridge_id: &CartridgeId) -> Option<CartridgeHandles> {
        let hosted = self.hosted.lock().expect("hosted lock");
        let running = hosted.get(cartridge_id)?;
        Some(CartridgeHandles {
            actor: running.actor,
            routines: running
                .provider
                .routine_capabilities
                .lock()
                .expect("routine capabilities lock")
                .clone(),
        })
    }

    pub(crate) fn new(
        core: CoreHost,
        nodules: BTreeMap<CartridgeId, Box<dyn Registered>>,
        dispatch: Client<DispatchProtocol>,
    ) -> Arc<Self> {
        Arc::new(Self {
            core,
            nodules,
            dispatch,
            hosted: Mutex::default(),
        })
    }

    /// Stops every nodule still hosted, for the node's shutdown.
    pub(crate) async fn stop_all(&self) {
        let running = std::mem::take(&mut *self.hosted.lock().expect("hosted lock"));
        for (_, running) in running {
            running.stop().await;
        }
    }
}

#[async_trait]
impl NoduleExecutor for NativeExecutor {
    fn kind(&self) -> &'static str {
        // It stands in for the wasm nodule the author ships, so grants behave as in production.
        "wasm"
    }

    async fn ensure(&self, spec: &HandlerSpec) -> Hosted {
        if spec.cartridge_id == self.core.cartridge_id {
            return self.core.wasm.ensure(spec).await;
        }
        let components = spec
            .components
            .iter()
            .map(|(key, component)| {
                let big_cartridges_core::Component::Wasm(wasm) = component else {
                    unreachable!("admission accepts wasm components only")
                };
                (key.clone(), wasm.digest)
            })
            .collect::<BTreeMap<_, _>>();
        let stale = {
            let mut hosted = self.hosted.lock().expect("hosted lock");
            match hosted.get(&spec.cartridge_id) {
                Some(running)
                    if running.revision == spec.revision && running.components == components =>
                {
                    // The grants may have changed since the last ensure: the nodule is told
                    // the capability that is live now, on its next request.
                    *running
                        .provider
                        .routine_capabilities
                        .lock()
                        .expect("routine capabilities lock") = spec.routine_capabilities.clone();
                    *running.provider.config.lock().expect("config lock") =
                        (spec.config_doc.clone(), spec.config_drawer);
                    return Hosted::Ready(Arc::clone(&running.provider) as Arc<dyn Provider>);
                }
                Some(_) => hosted.remove(&spec.cartridge_id),
                None => None,
            }
        };
        if let Some(stale) = stale {
            stale.stop().await;
        }
        let registered = self.nodules.get(&spec.cartridge_id).unwrap_or_else(|| {
            panic!(
                "cartridge {} was admitted but no native nodule was registered for it",
                spec.cartridge_id
            )
        });
        // The handler artifact's bytes are never read: the nodule is the Rust value the author
        // registered, so only the envelope's declaration that it has a handler matters.
        let started = registered.start(
            format!("nodule/{}", spec.cartridge_id),
            Egress {
                dispatch: self.dispatch.clone(),
                caller: WorkloadCaller {
                    signer: spec.actor.capability,
                    missing_authority: Some(spec.missing_authority.clone()),
                },
            },
        );
        let provider = Arc::new(NativeProvider {
            jobs: started.jobs,
            routine_keys: spec
                .routines
                .iter()
                .map(|(operation, routine)| (operation.clone(), routine.routine_key.clone()))
                .collect(),
            routine_capabilities: Mutex::new(spec.routine_capabilities.clone()),
            config: Mutex::new((spec.config_doc.clone(), spec.config_drawer)),
        });
        self.hosted.lock().expect("hosted lock").insert(
            spec.cartridge_id.clone(),
            Running {
                revision: spec.revision,
                actor: spec.actor.capability,
                components: components.clone(),
                provider: Arc::clone(&provider),
                stop: started.stop,
                thread: started.thread,
            },
        );
        Hosted::Ready(provider)
    }

    fn hosts(&self, cartridge_id: &CartridgeId) -> bool {
        if *cartridge_id == self.core.cartridge_id {
            return self.core.wasm.hosts(cartridge_id);
        }
        self.hosted
            .lock()
            .expect("hosted lock")
            .contains_key(cartridge_id)
    }

    async fn retire(&self, cartridge_id: &CartridgeId) {
        if *cartridge_id == self.core.cartridge_id {
            return self.core.wasm.retire(cartridge_id).await;
        }
        let running = self
            .hosted
            .lock()
            .expect("hosted lock")
            .remove(cartridge_id);
        if let Some(running) = running {
            running.stop().await;
        }
    }
}
