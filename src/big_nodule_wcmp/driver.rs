//! The one future that owns the engine and every store.
//!
//! A `wcmp` store is not thread-safe, and in a browser the engine is the page's own, so
//! guests run in this future and nowhere else. The executor and its providers (which are `Send`
//! and `Sync`) reach it through a command channel.

use crate::egress::WorkloadEgress;
use bytes::Bytes;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::LocalBoxFuture;
use futures::stream::FuturesUnordered;
use std::collections::HashMap;
use std::rc::Rc;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use wcmp_wasi::http::CallError;
use wcmp_wasi::http::HttpComponent;

pub(crate) enum Command {
    /// Compile `bytes` as the workload `workload_id`.
    Load {
        workload_id: String,
        bytes: Vec<u8>,
        egress: WorkloadEgress,
        reply: oneshot::Sender<Result<(), String>>,
    },
    /// Forget a workload. Calls already running finish.
    Unload { workload_id: String },
    /// Serve `request` in a fresh instance of the workload.
    Call {
        workload_id: String,
        request: http::Request<Bytes>,
        reply: oneshot::Sender<Result<http::Response<Bytes>, CallError>>,
    },
}

/// What finished inside the driver.
enum Done {
    Loaded(
        String,
        Box<Result<(HttpComponent, WorkloadEgress), String>>,
        oneshot::Sender<Result<(), String>>,
    ),
    Called,
}

/// Runs the guests of one [`WcmpExecutor`](crate::WcmpExecutor). Poll it to completion on the
/// thread the engine belongs on; it ends when the executor (the command channel's sending
/// side) is dropped and the calls it already took have been answered.
pub struct Driver {
    engine: wcmp::Engine,
    commands: mpsc::UnboundedReceiver<Command>,
}

impl Driver {
    pub(crate) fn new(engine: wcmp::Engine, commands: mpsc::UnboundedReceiver<Command>) -> Self {
        Self { engine, commands }
    }

    /// Serve commands until the executor is gone. Loads and calls run concurrently with each
    /// other, so one slow guest does not hold up the rest.
    pub async fn run(mut self) {
        let mut workloads: HashMap<String, (Rc<HttpComponent>, WorkloadEgress)> = HashMap::new();
        let mut running: FuturesUnordered<LocalBoxFuture<'_, Done>> = FuturesUnordered::new();
        let mut open = true;
        while open || !running.is_empty() {
            futures::select! {
                command = self.commands.recv().fuse() => match command {
                    None => open = false,
                    Some(Command::Load { workload_id, bytes, egress, reply }) => {
                        let engine = self.engine.clone();
                        running.push(
                            async move {
                                let loaded = HttpComponent::load(engine, &bytes, &workload_id)
                                    .await
                                    .map(|component| (component, egress))
                                    .map_err(|error| error.to_string());
                                Done::Loaded(workload_id, Box::new(loaded), reply)
                            }
                            .boxed_local(),
                        );
                    }
                    Some(Command::Unload { workload_id }) => {
                        workloads.remove(&workload_id);
                    }
                    Some(Command::Call { workload_id, request, reply }) => {
                        let (component, egress) = workloads
                            .get(&workload_id)
                            .expect("a call is routed to a loaded workload");
                        let component = Rc::clone(component);
                        let egress = egress.clone();
                        running.push(
                            async move {
                                let answer = component
                                    .call(request, Box::new(egress), crate::MAX_BODY_OCTETS)
                                    .await;
                                // The provider holds the receiver for as long as it waits; a
                                // dropped call has no one to tell.
                                drop(reply.send(answer));
                                Done::Called
                            }
                            .boxed_local(),
                        );
                    }
                },
                done = running.select_next_some() => {
                    if let Done::Loaded(workload_id, loaded, reply) = done {
                        let answer = (*loaded).map(|(component, egress)| {
                            workloads.insert(workload_id, (Rc::new(component), egress));
                        });
                        reply.send(answer).expect("`ensure` waits for its load");
                    }
                },
            }
        }
    }
}
