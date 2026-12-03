mod interlude {
    pub use utils_rs::prelude::*;
}

use crate::interlude::*;

use std::collections::HashSet;
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use tokio_util::sync::CancellationToken;
use utils_rs::prelude::tokio::sync::mpsc;
use wash_runtime::engine::ctx::SharedCtx as SharedWashCtx;
use wash_runtime::engine::workload::WorkloadItem;
use wash_runtime::plugin::WitInterfaces;
use wash_runtime::wit::WitInterface;
use wash_runtime::wit::WitWorld;

use wasmtime::component::HasSelf;
use wflow_core::r#gen::metastore::WasmcloudWflowServiceMeta;
use wflow_core::r#gen::metastore::WflowServiceMeta;
use wflow_core::metastore::MetdataStore;
use wflow_core::partition::effects;
use wflow_core::partition::job_events;
use wflow_core::partition::state;
use wflow_tokio::partition::service;

pub mod binds_partition_host {
    wash_runtime::wasmtime::component::bindgen!({
        world: "rt-partition-host",
        imports: { default: async | trappable | tracing },
        exports: { default: async | trappable | tracing },
        additional_derives: [serde::Serialize, serde::Deserialize],
        anyhow: false
    });
}
use binds_partition_host::townframe::wflow::partition_host;

pub mod binds_metastore {
    wash_runtime::wasmtime::component::bindgen!({
        world: "rt-metastore",
        imports: { default: async | trappable | tracing },
        exports: { default: async | trappable | tracing },
        additional_derives: [serde::Serialize, serde::Deserialize],
    });
}
use binds_metastore::townframe::wflow::metastore;

mod binds_service {
    wash_runtime::wasmtime::component::bindgen!({
        world: "service",
        path: "../wash_plugin_wflow/wit",
        imports: { default: async | trappable | tracing },
        exports: { default: async | trappable | tracing },
    });
}
pub use crate::binds_metastore::townframe::wflow::metastore as service_metastore;
pub use crate::binds_partition_host::townframe::wflow::partition_host as service_partition_host;
use binds_service::exports::townframe::wflow::bundle;
use binds_service::townframe::wflow::host;
pub use binds_service::townframe::wflow::host as service_host;
use binds_service::townframe::wflow::types;

#[derive(educe::Educe)]
#[educe(Debug)]
struct ActiveJobCtx {
    #[educe(Debug(ignore))]
    yield_tx: mpsc::UnboundedSender<JobTrap>,
    #[educe(Debug(ignore))]
    resume_rx: std::sync::Mutex<Option<mpsc::UnboundedReceiver<SessionResume>>>,
    #[educe(Debug(ignore))]
    pause_cancel: CancellationToken,
    cur_step: AtomicU64,
    active_step: std::sync::Mutex<Option<ActiveStepCtx>>,
    journal: std::sync::Mutex<state::JobState>,
}

impl ActiveJobCtx {
    /// Waits for the driver's next resume command, or `None` when the pause is cancelled.
    /// The receiver is moved out of its slot for the wait and restored on drop (even if the
    /// host call is dropped mid-wait), so no lock guard crosses the await; exclusivity holds
    /// because the guest is single threaded and issues one blocking host call at a time.
    async fn next_resume(&self) -> Option<Option<SessionResume>> {
        struct Taken<'a> {
            slot: &'a std::sync::Mutex<Option<mpsc::UnboundedReceiver<SessionResume>>>,
            rx: Option<mpsc::UnboundedReceiver<SessionResume>>,
        }
        impl Drop for Taken<'_> {
            fn drop(&mut self) {
                *self.slot.lock().expect(ERROR_MUTEX) = self.rx.take();
            }
        }
        let rx = self
            .resume_rx
            .lock()
            .expect(ERROR_MUTEX)
            .take()
            .expect("one blocking host call at a time");
        let mut taken = Taken {
            slot: &self.resume_rx,
            rx: Some(rx),
        };
        let rx = taken.rx.as_mut().expect("just set");
        tokio::select! {
            _ = self.pause_cancel.cancelled() => None,
            cmd = rx.recv() => Some(cmd),
        }
    }
}

#[derive(Debug)]
struct ActiveStepCtx {
    attempt_id: u64,
    step_id: u64,
    start_at: Timestamp,
}

enum JobTrap {
    PersistStep {
        step_id: u64,
        start_at: Timestamp,
        end_at: Timestamp,
        value_json: Arc<str>,
        attempt_id: u64,
    },
    WaitStep {
        step_id: u64,
        attempt_id: u64,
        start_at: Timestamp,
        deets: WaitTrapDeets,
    },
    RunComplete(Result<String, types::JobError>),
}

#[derive(Debug)]
enum WaitTrapDeets {
    Timer { wait_id: u64, fire_at: Timestamp },
    Message { wait_id: u64 },
}

#[derive(Debug, Clone, Copy)]
enum SessionResume {
    Continue,
    Stop,
}

fn wasmtime_err(msg: impl std::fmt::Display) -> wasmtime::Error {
    wasmtime::Error::msg(msg.to_string())
}

fn wait_id_for(step_id: u64, attempt_id: u64) -> u64 {
    let lo = step_id & 0xFFFF_FFFF;
    let hi = (attempt_id & 0xFFFF_FFFF) << 32;
    hi | lo
}

struct SessionHandle {
    job_id: Arc<str>,
    ctx_id: Arc<str>,
    workload_id: Arc<str>,
    component_id: String,
    next_run_id: u64,
    last_effect_id: effects::EffectId,
    resume_tx: mpsc::UnboundedSender<SessionResume>,
    yield_rx: mpsc::UnboundedReceiver<JobTrap>,
    cancel_token: CancellationToken,
    join_handle: tokio::task::JoinHandle<()>,
}

impl SessionHandle {
    fn request_cancel(&self) {
        self.resume_tx
            .send(SessionResume::Stop)
            .inspect_err(|err| warn_loc!(ERROR_CHANNEL, ?err))
            .ok();
        self.cancel_token.cancel();
    }
}

/// The spawned run task watches `cancel_token` and panics if its yield channel
/// is closed while the token is not lit (a dropped owner without cancellation).
/// Teardown can abort the effect worker while a run is in flight, dropping this
/// handle without going through `drop_session_handle`, so the token must always
/// be lit (and the run task aborted) on drop to keep that invariant.
impl Drop for SessionHandle {
    fn drop(&mut self) {
        self.cancel_token.cancel();
        self.join_handle.abort();
    }
}

struct WasmRunSession {
    session: Option<SessionHandle>,
}

impl service::WflowServiceSession for WasmRunSession {
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

impl host::Host for SharedWashCtx {
    async fn next_step(
        &mut self,
        job_id: partition_host::JobId,
    ) -> wasmtime::Result<Result<host::StepState, String>> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(job) = plugin
            .active_jobs
            .read()
            .expect(ERROR_MUTEX)
            .get(job_id.as_str())
            .cloned()
        else {
            return Err(wasmtime_err("job not active"));
        };
        let mut active_step = job.active_step.lock().expect(ERROR_MUTEX);
        if let Some(stale_active) = active_step.as_ref() {
            let stale_step_id = stale_active.step_id;
            let journal = job.journal.lock().expect(ERROR_MUTEX);
            let stale_completed = journal.steps.get(stale_step_id as usize).and_then(|state| {
                use wflow_core::partition::job_events::JobEffectResultDeets;
                use wflow_core::partition::state::JobStepState;
                let JobStepState::Effect { attempts } = state;
                attempts.last().and_then(|attempt| match &attempt.deets {
                    JobEffectResultDeets::Success { .. } => Some(()),
                    JobEffectResultDeets::EffectErr(_) => None,
                })
            });
            drop(journal);
            if stale_completed.is_some() {
                active_step.take();
                job.cur_step
                    .compare_exchange(
                        stale_step_id,
                        stale_step_id + 1,
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::Relaxed,
                    )
                    .expect("impossible: wasm is single threaded");
            } else {
                return Err(wasmtime_err("concurrent steps not allowed"));
            }
        }
        let step_id = job.cur_step.load(std::sync::atomic::Ordering::Relaxed);
        let journal = job.journal.lock().expect(ERROR_MUTEX);
        let attempt_id = if let Some(state) = journal.steps.get(step_id as usize) {
            use wflow_core::partition::job_events::JobEffectResultDeets;
            use wflow_core::partition::state::JobStepState;
            match state {
                JobStepState::Effect { attempts } => {
                    if let Some(attempt) = attempts.last() {
                        match &attempt.deets {
                            JobEffectResultDeets::Success { value_json } => {
                                job.cur_step
                                    .compare_exchange(
                                        step_id,
                                        step_id + 1,
                                        std::sync::atomic::Ordering::SeqCst,
                                        std::sync::atomic::Ordering::Relaxed,
                                    )
                                    .expect("impossible: wasm is single threaded");
                                return Ok(Ok(host::StepState::Completed(
                                    host::CompletedStepState {
                                        id: step_id,
                                        value_json: value_json.to_string(),
                                    },
                                )));
                            }
                            JobEffectResultDeets::EffectErr(_) => attempts.len(),
                        }
                    } else {
                        0
                    }
                }
            }
        } else {
            0
        };
        drop(journal);
        let start_at = Timestamp::now();
        active_step.replace(ActiveStepCtx {
            attempt_id: attempt_id as u64,
            step_id,
            start_at,
        });
        Ok(Ok(host::StepState::Active(host::ActiveStepState {
            id: step_id,
        })))
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "the job's resume receiver is exclusive to its one parked session and needs &mut across the await"
    )]
    async fn persist_step(
        &mut self,
        job_id: partition_host::JobId,
        step_id: host::StepId,
        value_json: String,
    ) -> wasmtime::Result<Result<(), String>> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(job) = plugin
            .active_jobs
            .read()
            .expect(ERROR_MUTEX)
            .get(job_id.as_str())
            .cloned()
        else {
            return Err(wasmtime_err("job not active"));
        };
        let trap = {
            let mut active_step = job.active_step.lock().expect(ERROR_MUTEX);
            let Some(active_step) = active_step.take() else {
                return Err(wasmtime_err("step not active"));
            };
            if active_step.step_id != step_id {
                return Err(wasmtime_err("given step_id is not active"));
            }
            let end_at = Timestamp::now();
            JobTrap::PersistStep {
                step_id,
                value_json: value_json.into(),
                attempt_id: active_step.attempt_id,
                start_at: active_step.start_at,
                end_at,
            }
        };

        job.cur_step
            .compare_exchange(
                step_id,
                step_id + 1,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::Relaxed,
            )
            .expect("impossible: wasm is single threaded");

        if job.yield_tx.send(trap).is_err() {
            return Err(wasmtime_err("session parent dropped"));
        }

        let Some(cmd) = job.next_resume().await else {
            return Ok(Err("session cancelled".to_string()));
        };
        match cmd {
            Some(SessionResume::Continue) => Ok(Ok(())),
            Some(SessionResume::Stop) | None => Ok(Err("session stopped".to_string())),
        }
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "the job's resume receiver is exclusive to its one parked session and needs &mut across the await"
    )]
    async fn sleep(
        &mut self,
        job_id: partition_host::JobId,
        step_id: host::StepId,
        duration_ms: u64,
    ) -> wasmtime::Result<Result<(), String>> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(job) = plugin
            .active_jobs
            .read()
            .expect(ERROR_MUTEX)
            .get(job_id.as_str())
            .cloned()
        else {
            return Err(wasmtime_err("job not active"));
        };
        let (attempt_id, start_at) = {
            let active_step = job.active_step.lock().expect(ERROR_MUTEX);
            let Some(active_step) = active_step.as_ref() else {
                return Err(wasmtime_err("step not active"));
            };
            if active_step.step_id != step_id {
                return Err(wasmtime_err("given step_id is not active"));
            }
            (active_step.attempt_id, active_step.start_at)
        };

        let fire_at = start_at
            .checked_add(Duration::from_millis(duration_ms))
            .expect("ts overflow");
        let trap = JobTrap::WaitStep {
            step_id,
            attempt_id,
            start_at,
            deets: WaitTrapDeets::Timer {
                wait_id: wait_id_for(step_id, attempt_id),
                fire_at,
            },
        };

        if job.yield_tx.send(trap).is_err() {
            return Err(wasmtime_err("session parent dropped"));
        }

        let Some(cmd) = job.next_resume().await else {
            return Ok(Err("session cancelled".to_string()));
        };
        match cmd {
            Some(SessionResume::Continue) => Ok(Ok(())),
            Some(SessionResume::Stop) | None => Ok(Err("session stopped".to_string())),
        }
    }

    #[expect(
        clippy::await_holding_invalid_type,
        reason = "the job's resume receiver is exclusive to its one parked session and needs &mut across the await"
    )]
    async fn recv_message(
        &mut self,
        job_id: partition_host::JobId,
        step_id: host::StepId,
    ) -> wasmtime::Result<Result<String, String>> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(job) = plugin
            .active_jobs
            .read()
            .expect(ERROR_MUTEX)
            .get(job_id.as_str())
            .cloned()
        else {
            return Err(wasmtime_err("job not active"));
        };
        let (attempt_id, start_at) = {
            let active_step = job.active_step.lock().expect(ERROR_MUTEX);
            let Some(active_step) = active_step.as_ref() else {
                return Err(wasmtime_err("step not active"));
            };
            if active_step.step_id != step_id {
                return Err(wasmtime_err("given step_id is not active"));
            }
            (active_step.attempt_id, active_step.start_at)
        };

        let trap = JobTrap::WaitStep {
            step_id,
            attempt_id,
            start_at,
            deets: WaitTrapDeets::Message {
                wait_id: wait_id_for(step_id, attempt_id),
            },
        };

        if job.yield_tx.send(trap).is_err() {
            return Err(wasmtime_err("session parent dropped"));
        }

        let Some(cmd) = job.next_resume().await else {
            return Ok(Err("session cancelled".to_string()));
        };
        match cmd {
            Some(SessionResume::Continue) => {
                let journal = job.journal.lock().expect(ERROR_MUTEX);
                let Some(step_state) = journal.steps.get(step_id as usize) else {
                    return Err(wasmtime_err("step missing from journal"));
                };
                let wflow_core::partition::state::JobStepState::Effect { attempts } = step_state;
                let Some(last_attempt) = attempts.last() else {
                    return Err(wasmtime_err("step has no attempts in journal"));
                };
                let wflow_core::partition::job_events::JobEffectResultDeets::Success { value_json } =
                    &last_attempt.deets
                else {
                    return Err(wasmtime_err("step has no success value"));
                };
                Ok(Ok(value_json.to_string()))
            }
            Some(SessionResume::Stop) | None => Ok(Err("session stopped".to_string())),
        }
    }
}

impl partition_host::Host for SharedWashCtx {
    async fn add_job(
        &mut self,
        _id: partition_host::PartitionId,
        _args: partition_host::AddJobArgs,
    ) -> wasmtime::Result<()> {
        todo!()
    }

    async fn send_message(
        &mut self,
        _id: partition_host::PartitionId,
        _job_id: partition_host::JobId,
        _payload_json: String,
    ) -> wasmtime::Result<()> {
        todo!()
    }
}

impl metastore::Host for SharedWashCtx {
    async fn get_wflow(&mut self, key: String) -> wasmtime::Result<Option<metastore::WflowMeta>> {
        let plugin = WflowPlugin::from_ctx(self);
        let meta = plugin
            .metastore
            .get_wflow(&key)
            .await
            .map_err(wasmtime_err)?;
        Ok(meta.map(|meta| metastore::WflowMeta {
            key: meta.key,
            service: match meta.service {
                WflowServiceMeta::Wasmcloud(wflow) => {
                    metastore::WflowServiceMeta::Wasmcloud(metastore::WasmcloudWflowServiceMeta {
                        workload_id: wflow.workload_id,
                    })
                }
                WflowServiceMeta::LocalNative => metastore::WflowServiceMeta::LocalNative,
            },
        }))
    }

    async fn get_partitions(&mut self) -> wasmtime::Result<metastore::PartitionsMeta> {
        let plugin = WflowPlugin::from_ctx(self);
        let meta = plugin
            .metastore
            .get_partitions()
            .await
            .map_err(wasmtime_err)?;
        Ok(metastore::PartitionsMeta {
            version: meta.version,
            partition_count: meta.partition_count,
        })
    }
}

pub struct WflowPlugin {
    pending_workloads: DHashMap<Arc<str>, HashSet<Arc<str>>>,

    // workload_id -> workload
    active_workloads: RwLock<HashMap<Arc<str>, Arc<WflowWorkload>>>,
    // wflow key -> workload_id
    active_keys: DHashMap<Arc<str>, Arc<str>>,
    // job id ->
    active_jobs: RwLock<HashMap<Arc<str>, Arc<ActiveJobCtx>>>,
    // ctx id -> job id
    active_contexts: DHashMap<Arc<str>, Arc<str>>,
    metastore: Arc<dyn MetdataStore>,
}

impl WflowPlugin {
    pub fn new(metastore: Arc<dyn MetdataStore>) -> Self {
        Self {
            active_workloads: default(),
            pending_workloads: default(),
            active_keys: default(),
            active_jobs: default(),
            active_contexts: default(),
            metastore,
        }
    }

    const ID: &str = "townframe:wflow";

    pub fn try_from_ctx(wcx: &SharedWashCtx) -> Option<Arc<Self>> {
        wcx.active_ctx.try_get_plugin::<Self>(Self::ID).ok()
    }

    fn from_ctx(wcx: &SharedWashCtx) -> Arc<Self> {
        wcx.active_ctx.get_plugin::<Self>(Self::ID)
    }

    pub fn job_id_of_ctx(&self, wcx: &SharedWashCtx) -> Option<Arc<str>> {
        self.active_contexts
            .get(&wcx.active_ctx.id[..])
            .map(|val| Arc::clone(val.value()))
    }

    fn drop_session_handle(&self, session: SessionHandle) {
        session
            .resume_tx
            .send(SessionResume::Stop)
            .inspect_err(|err| warn_loc!(ERROR_CHANNEL, ?err))
            .ok();
        session.cancel_token.cancel();
        session.join_handle.abort();
        self.active_contexts.remove(&session.ctx_id);
        self.active_jobs
            .write()
            .expect(ERROR_MUTEX)
            .remove(&session.job_id);
    }

    fn trap_to_result(trap: JobTrap) -> Result<job_events::JobRunResult, job_events::JobRunResult> {
        match trap {
            JobTrap::RunComplete(Err(err)) => match err {
                types::JobError::Transient(err) => Err(job_events::JobError::Transient {
                    error_json: err.error_json.into(),
                    retry_policy: err.retry_policy.map(|policy| match policy {
                        types::RetryPolicy::Immediate => {
                            wflow_core::partition::RetryPolicy::Immediate
                        }
                    }),
                }
                .into()),
                types::JobError::Terminal(err_json) => Err(job_events::JobError::Terminal {
                    error_json: err_json.into(),
                }
                .into()),
            },
            JobTrap::PersistStep {
                step_id,
                value_json,
                start_at,
                end_at,
                attempt_id,
            } => Ok(job_events::JobRunResult::StepEffect(
                job_events::JobEffectResult {
                    step_id,
                    attempt_id,
                    start_at,
                    end_at,
                    deets: job_events::JobEffectResultDeets::Success { value_json },
                },
            )),
            JobTrap::WaitStep {
                step_id,
                attempt_id,
                start_at,
                deets,
            } => Ok(job_events::JobRunResult::StepWait(
                job_events::JobWaitResult {
                    step_id,
                    attempt_id,
                    start_at,
                    deets: match deets {
                        WaitTrapDeets::Timer { wait_id, fire_at } => {
                            job_events::JobWaitResultDeets::Timer { wait_id, fire_at }
                        }
                        WaitTrapDeets::Message { wait_id } => {
                            job_events::JobWaitResultDeets::Message { wait_id }
                        }
                    },
                },
            )),
            JobTrap::RunComplete(Ok(value_json)) => Ok(job_events::JobRunResult::Success {
                value_json: value_json.into(),
            }),
        }
    }

    async fn start_session(
        &self,
        workload: &Arc<WflowWorkload>,
        job_id: Arc<str>,
        journal: state::JobState,
    ) -> Result<SessionHandle, job_events::JobRunResult> {
        let mut store = workload
            .resolved_handle
            .new_store(&workload.component_id)
            .await
            .map_err(|err| eyre::eyre!("{err}"))
            .wrap_err("error creating component store")
            .map_err(Into::<job_events::JobRunResult>::into)?;
        let instance = workload
            .instance_pre
            .instantiate_async(&mut store)
            .await
            .map_err(|err| eyre::eyre!("{err}"))
            .wrap_err("error creating component store")
            .map_err(Into::<job_events::JobRunResult>::into)?;
        let bundle_args = bundle::RunArgs {
            ctx: types::JobCtx {
                job_id: job_id.to_string(),
            },
            wflow_key: journal.wflow.key.clone(),
            args_json: journal.init_args_json.to_string(),
        };
        let ctx_id = Arc::clone(&store.data().active_ctx.id);
        let (yield_tx, yield_rx) = mpsc::unbounded_channel();
        let (resume_tx, resume_rx) = mpsc::unbounded_channel();
        let pause_cancel = CancellationToken::new();
        let _old = self.active_jobs.write().expect(ERROR_MUTEX).insert(
            Arc::clone(&job_id),
            ActiveJobCtx {
                yield_tx: yield_tx.clone(),
                resume_rx: std::sync::Mutex::new(Some(resume_rx)),
                pause_cancel: pause_cancel.clone(),
                journal: std::sync::Mutex::new(journal),
                cur_step: default(),
                active_step: None.into(),
            }
            .into(),
        );
        assert!(_old.is_none(), "fishy");

        self.active_contexts
            .insert(Arc::clone(&ctx_id), Arc::clone(&job_id));
        let join_handle = tokio::spawn({
            let cancel_token = pause_cancel.clone();
            async move {
                cancel_token
                    .clone()
                    .run_until_cancelled(async move {
                        let trap = match store
                            .run_concurrent(async move |accessor| {
                                instance
                                    .townframe_wflow_bundle()
                                    .call_run(accessor, bundle_args)
                                    .await
                            })
                            .await
                            .and_then(|res| res)
                        {
                            Ok(res) => JobTrap::RunComplete(res),
                            Err(err) => {
                                let terminal =
                                    types::JobError::Terminal(format!("wasm error: {err:?}"));
                                JobTrap::RunComplete(Err(terminal))
                            }
                        };
                        if yield_tx.send(trap).is_err() && !cancel_token.is_cancelled() {
                            panic!("{}", ERROR_CALLER);
                        }
                    })
                    .await;
            }
        });

        Ok(SessionHandle {
            job_id: Arc::clone(&job_id),
            ctx_id,
            workload_id: Arc::from(workload.resolved_handle.id()),
            component_id: workload.component_id.clone(),
            next_run_id: 0,
            last_effect_id: effects::EffectId {
                entry_id: 0,
                effect_idx: 0,
            },
            resume_tx,
            yield_rx,
            cancel_token: pause_cancel,
            join_handle,
        })
    }

    async fn wait_for_session_yield(
        &self,
        session: &mut SessionHandle,
        cancel_token: &CancellationToken,
    ) -> Result<job_events::JobRunResult, job_events::JobRunResult> {
        let trap = tokio::select! {
            biased;
            _ = cancel_token.cancelled() => {
                debug!("cancel token lit");
                session.request_cancel();
                return Ok(job_events::JobRunResult::Aborted);
            }
            trap = session.yield_rx.recv() => trap
        };
        let Some(trap) = trap else {
            return Err(job_events::JobRunResult::WorkerErr(
                job_events::JobRunWorkerError::Other {
                    msg: "session loop closed without yielding".into(),
                },
            ));
        };
        Self::trap_to_result(trap)
    }
}

#[derive(educe::Educe)]
#[educe(Debug)]
struct WflowWorkload {
    wflow_keys: HashSet<Arc<str>>,
    resolved_handle: wash_runtime::engine::workload::ResolvedWorkload,
    component_id: String,
    #[educe(Debug(ignore))]
    instance_pre: binds_service::ServicePre<SharedWashCtx>,
}

#[async_trait]
impl wash_runtime::plugin::HostPlugin for WflowPlugin {
    fn id(&self) -> &'static str {
        Self::ID
    }

    fn world(&self) -> WitWorld {
        WitWorld {
            exports: std::collections::HashSet::from([
                //
                WitInterface::from("townframe:wflow/bundle"),
            ]),
            imports: std::collections::HashSet::from([
                //
                WitInterface::from("townframe:wflow/host,partition-host,metadata-store"),
            ]),
        }
    }

    async fn start(&self) -> anyhow::Result<()> {
        Ok(())
    }

    async fn on_workload_bind(
        &self,
        workload: &wash_runtime::engine::workload::UnresolvedWorkload,
        interface_configs: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        let Some(iface) = interface_configs
            .iter()
            .find(|iface| iface.namespace == "townframe" && iface.package == "wflow")
        else {
            unreachable!();
        };
        if !iface.interfaces.contains("bundle") {
            anyhow::bail!("unupported component {interface_configs:?}");
        }
        let Some(wflow_keys_raw) = iface.config.get("wflow_keys") else {
            anyhow::bail!("no wflow_keys defined for townframe:wflow component");
        };
        let wflow_keys: HashSet<Arc<str>> = wflow_keys_raw
            .split(",")
            .map(|key| key.trim().into())
            .collect();
        // FIXME: regex for valid job keys
        if wflow_keys.is_empty() {
            anyhow::bail!("wflow_keys is empty: \"{wflow_keys_raw}\"");
        }
        for key in &wflow_keys {
            if let Some(occupied) = self.metastore.get_wflow(key).await.to_anyhow()? {
                if let WflowServiceMeta::Wasmcloud(WasmcloudWflowServiceMeta { workload_id }) =
                    &occupied.service
                {
                    if workload_id != workload.id() {
                        anyhow::bail!(
                            "wflow under key '{key}' in metatstore '{occupied:?}' doesn't match workload id '{}'",
                            workload.id()
                        );
                    }
                } else {
                    anyhow::bail!(
                        "wflow under key '{key}' in metatstore '{occupied:?}' doesn't match workload type for workload '{}'",
                        workload.id()
                    );
                }
            }
        }
        let workload_id: Arc<str> = workload.id().into();
        self.pending_workloads.insert(workload_id, wflow_keys);
        Ok(())
    }

    async fn on_workload_item_bind<'a>(
        &self,
        item: &mut WorkloadItem<'a>,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        let world = item.world();
        for iface in world.imports {
            if iface.namespace == "townframe" && iface.package == "wflow" {
                if iface.interfaces.contains("host") {
                    host::add_to_linker::<_, HasSelf<SharedWashCtx>>(item.linker(), |ctx| ctx)?;
                }
                if iface.interfaces.contains("partition-host") {
                    partition_host::add_to_linker::<_, HasSelf<SharedWashCtx>>(
                        item.linker(),
                        |ctx| ctx,
                    )?;
                }
                if iface.interfaces.contains("metadata-store") {
                    metastore::add_to_linker::<_, HasSelf<SharedWashCtx>>(item.linker(), |ctx| {
                        ctx
                    })?;
                }
            }
        }
        Ok(())
    }

    async fn on_workload_resolved(
        &self,
        resolved: &wash_runtime::engine::workload::ResolvedWorkload,
        component_id: &str,
    ) -> anyhow::Result<()> {
        let Some((workload_id, wflow_keys)) = self.pending_workloads.remove(resolved.id()) else {
            anyhow::bail!("unrecognized workload was resolved");
        };
        let instance_pre = resolved.instantiate_pre(component_id).await?;
        let instance_pre = binds_service::ServicePre::new(instance_pre)
            .map_err(|err| anyhow::anyhow!("error pre instantiating service component: {err}"))?;

        // Handle workload restarts/re-resolves deterministically by clearing any
        // prior registration for this workload ID before inserting fresh keys.
        if let Some(previous_workload) = self
            .active_workloads
            .write()
            .expect(ERROR_MUTEX)
            .remove(&workload_id)
        {
            for key in &previous_workload.wflow_keys {
                self.active_keys.remove(key);
            }
        }

        for key in &wflow_keys {
            let old = self
                .active_keys
                .insert(Arc::clone(key), Arc::clone(&workload_id));
            if let Some(old_workload_id) = old
                && old_workload_id != workload_id
            {
                anyhow::bail!(
                    "wflow key '{key}' already mapped to workload '{old_workload_id}', cannot remap to '{workload_id}'"
                );
            }
        }
        let wflow = WflowWorkload {
            wflow_keys,
            instance_pre,
            resolved_handle: resolved.clone(),
            component_id: component_id.into(),
        };
        let wflow = Arc::new(wflow);
        self.active_workloads
            .write()
            .expect(ERROR_MUTEX)
            .insert(workload_id, wflow);
        Ok(())
    }

    async fn on_workload_unbind(
        &self,
        workload_id: &str,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        if let Some(wflow) = self
            .active_workloads
            .write()
            .expect(ERROR_MUTEX)
            .remove(workload_id)
        {
            for key in &wflow.wflow_keys {
                self.active_keys.remove(key);
            }
        }
        // FIXME: cleaanup from meta store
        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

#[async_trait]
impl service::WflowServiceHost for WflowPlugin {
    type ExtraArgs = WasmcloudWflowServiceMeta;
    async fn run(
        &self,
        run_ctx: &service::RunJobCtx,
        job_id: Arc<str>,
        journal: state::JobState,
        mut session: Option<Box<dyn service::WflowServiceSession>>,
        cancel_token: CancellationToken,
        args: &Self::ExtraArgs,
    ) -> service::RunJobReply {
        let Some(workload) = self
            .active_workloads
            .read()
            .expect(ERROR_MUTEX)
            .get(&args.workload_id[..])
            .cloned()
        else {
            return service::RunJobReply {
                result: Err(job_events::JobRunResult::WorkerErr(
                    job_events::JobRunWorkerError::WflowNotFound,
                )),
                session: None,
            };
        };
        let start_session = |journal| async {
            self.start_session(&workload, Arc::clone(&job_id), journal)
                .await
        };
        let mut session = if let Some(mut session_box) = session.take() {
            let session = session_box
                .as_any_mut()
                .downcast_mut::<WasmRunSession>()
                .expect("invalid session type for wasm host")
                .session
                .take()
                .expect("wasm session already taken");
            let session_valid = session.next_run_id == run_ctx.run_id
                && session.job_id == job_id
                && session.last_effect_id != run_ctx.effect_id
                && session.workload_id.as_ref() == args.workload_id
                && session.component_id == workload.component_id
                && self
                    .active_jobs
                    .read()
                    .expect(ERROR_MUTEX)
                    .contains_key(&job_id);
            if !session_valid {
                self.drop_session_handle(session);
                match start_session(journal.clone()).await {
                    Ok(session) => session,
                    Err(result) => {
                        return service::RunJobReply {
                            result: Err(result),
                            session: None,
                        };
                    }
                }
            } else {
                let active_job = self
                    .active_jobs
                    .read()
                    .expect(ERROR_MUTEX)
                    .get(&job_id)
                    .cloned()
                    .expect("active job missing for valid session");
                *active_job.journal.lock().expect(ERROR_MUTEX) = journal.clone();
                if session.resume_tx.send(SessionResume::Continue).is_err() {
                    self.drop_session_handle(session);
                    match start_session(journal.clone()).await {
                        Ok(session) => session,
                        Err(result) => {
                            return service::RunJobReply {
                                result: Err(result),
                                session: None,
                            };
                        }
                    }
                } else {
                    session
                }
            }
        } else {
            match start_session(journal.clone()).await {
                Ok(session) => session,
                Err(result) => {
                    return service::RunJobReply {
                        result: Err(result),
                        session: None,
                    };
                }
            }
        };

        let result = self
            .wait_for_session_yield(&mut session, &cancel_token)
            .await;
        match &result {
            Ok(_) | Err(_) => {
                session.next_run_id = run_ctx.run_id + 1;
                session.last_effect_id = run_ctx.effect_id.clone();
            }
        }
        service::RunJobReply {
            result,
            session: Some(Box::new(WasmRunSession {
                session: Some(session),
            })),
        }
    }

    fn drop_session(&self, mut session: Box<dyn service::WflowServiceSession>) {
        let session = session
            .as_any_mut()
            .downcast_mut::<WasmRunSession>()
            .expect("invalid session type for wasm host")
            .session
            .take()
            .expect("wasm session already taken");
        self.drop_session_handle(session);
    }
}
