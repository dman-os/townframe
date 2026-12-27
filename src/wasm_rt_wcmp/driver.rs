//! The one future that owns the engine and every store.

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use wasm_rt::Egress;
use wcmp_wasi::http::CallError;
use wcmp_wasi::http::EgressFuture;
use wcmp_wasi::http::HttpComponent;

pub(crate) enum Command {
    Load {
        id: u64,
        label: String,
        bytes: Vec<u8>,
        egress: Arc<dyn Egress>,
        max_body_octets: usize,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Forget a workload. Calls already running finish.
    Unload { id: u64 },
    Call {
        id: u64,
        request: http::Request<Bytes>,
        reply: oneshot::Sender<Result<http::Response<Bytes>, CallError>>,
    },
    /// Stop taking new commands and forget loaded workloads so the driver exits once in-flight
    /// calls finish.
    Shutdown,
}

/// `wasm_rt`'s egress as the polyfill WASI host's.
struct Adapter(Arc<dyn Egress>);

impl wcmp_wasi::http::Egress for Adapter {
    fn send(&self, request: http::Request<Bytes>) -> EgressFuture {
        let egress = Arc::clone(&self.0);
        Box::pin(async move {
            egress
                .send(request)
                .await
                .map_err(wcmp_wasi::http::SendError::Internal)
        })
    }
}

struct Loaded {
    component: Rc<HttpComponent>,
    egress: Arc<dyn Egress>,
    max_body_octets: usize,
}

enum Done {
    Loaded(
        u64,
        Box<Result<Loaded, String>>,
        oneshot::Sender<Result<(), String>>,
    ),
    Called,
}

/// Runs the guests of one [`WcmpRuntime`](crate::WcmpRuntime). Poll it to completion on the
/// thread the engine belongs on; it ends when [`WcmpRuntime::shutdown`](crate::WcmpRuntime::shutdown)
/// is called (or when the runtime and every workload are dropped) and the calls it already took
/// have been answered.
pub struct Driver {
    engine: wcmp::Engine,
    commands: mpsc::UnboundedReceiver<Command>,
}

impl Driver {
    pub(crate) fn new(engine: wcmp::Engine, commands: mpsc::UnboundedReceiver<Command>) -> Self {
        Self { engine, commands }
    }

    pub async fn run(mut self) {
        let mut workloads: HashMap<u64, Loaded> = HashMap::new();
        let mut running: FuturesUnordered<LocalBoxFuture<'_, Done>> = FuturesUnordered::new();
        let mut open = true;
        while open {
            futures::select! {
                command = self.commands.recv().fuse() => match command {
                    None => open = false,
                    Some(Command::Shutdown) => {
                        open = false;
                        workloads.clear();
                    }
                    Some(Command::Load { id, label, bytes, egress, max_body_octets, reply }) => {
                        let engine = self.engine.clone();
                        running.push(
                            async move {
                                let loaded = HttpComponent::load(engine, &bytes, &label)
                                    .await
                                    .map(|component| Loaded {
                                        component: Rc::new(component),
                                        egress,
                                        max_body_octets,
                                    })
                                    .map_err(|error| error.to_string());
                                Done::Loaded(id, Box::new(loaded), reply)
                            }
                            .boxed_local(),
                        );
                    }
                    Some(Command::Unload { id }) => {
                        workloads.remove(&id);
                    }
                    Some(Command::Call { id, request, reply }) => {
                        let workload = workloads
                            .get(&id)
                            .expect("a call is made on a loaded workload");
                        let component = Rc::clone(&workload.component);
                        let egress = Box::new(Adapter(Arc::clone(&workload.egress)));
                        let max = workload.max_body_octets;
                        running.push(
                            async move {
                                let answer = component.call(request, egress, max).await;
                                // The workload holds the receiver while it waits; a dropped call
                                // has no one to tell.
                                drop(reply.send(answer));
                                Done::Called
                            }
                            .boxed_local(),
                        );
                    }
                },
                done = running.select_next_some() => {
                    if let Done::Loaded(id, loaded, reply) = done {
                        let answer = (*loaded).map(|loaded| {
                            workloads.insert(id, loaded);
                        });
                        reply.send(answer).expect("a load waits for its answer");
                    }
                },
            }
        }
        self.commands.close();
        workloads.clear();
        while let Some(done) = running.next().await {
            if let Done::Loaded(_id, _loaded, reply) = done {
                drop(reply.send(Err("wasm runtime shut down".to_owned())));
            }
        }
    }
}
