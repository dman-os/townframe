//! `wash-runtime` [`HostPlugin`] and [`wflow_driver::host::Host`] implementation for Wasm wflow
//! bundles.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::RwLock;

use big_automata::kit::Clock;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use wash_runtime::engine::ctx::SharedCtx as SharedWashCtx;
use wash_runtime::engine::workload::ResolvedWorkload;
use wash_runtime::engine::workload::WorkloadItem;
use wash_runtime::plugin::HostPlugin;
use wash_runtime::plugin::WitInterfaces;
use wash_runtime::wit::WitInterface;
use wash_runtime::wit::WitWorld;
use wasmtime::component::HasSelf;
use wflow_core::activation::SpawnError;
use wflow_core::protocol::Start;
use wflow_core::replay::ReplayMachine;
use wflow_driver::host::Host;
use wflow_wdk::TerminalError;

use crate::attempt::ActiveAttempt;
use crate::attempt::AttemptMap;
use crate::attempt::WasmSession;
use crate::binds_service::ServicePre;
use crate::binds_service::exports::townframe::wflow::bundle;
use crate::binds_service::townframe::wflow::host;
use crate::binds_service::townframe::wflow::types;
use crate::wit_conv;

/// Type-erased bound Wasm workload so downstream callers proving `WflowPlugin: Send + Sync`
/// inside deep async driver futures do not have to recurse into `wash_runtime` / `wasmtime`
/// internal types.
trait BoundWorkload: Send + Sync {
    fn wflow_keys(&self) -> &HashSet<Arc<str>>;
    fn spawn_session(
        self: Arc<Self>,
        clock: Clock,
        attempts: AttemptMap,
        start: Start,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<WasmSession, SpawnError>> + Send>>;
}

struct WflowWorkload {
    wflow_keys: HashSet<Arc<str>>,
    instance_pre: ServicePre<SharedWashCtx>,
    resolved_handle: ResolvedWorkload,
    component_id: Arc<str>,
}

impl BoundWorkload for WflowWorkload {
    fn wflow_keys(&self) -> &HashSet<Arc<str>> {
        &self.wflow_keys
    }

    fn spawn_session(
        self: Arc<Self>,
        clock: Clock,
        attempts: AttemptMap,
        start: Start,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<WasmSession, SpawnError>> + Send>>
    {
        Box::pin(async move {
            let mut store = self
                .resolved_handle
                .new_store(&self.component_id)
                .await
                .map_err(|err| SpawnError::Unavailable {
                    message: format!("error creating component store: {err}"),
                })?;
            let instance = self
                .instance_pre
                .instantiate_async(&mut store)
                .await
                .map_err(|err| SpawnError::Unavailable {
                    message: format!("error instantiating wflow component: {err}"),
                })?;

            let ctx_id = Arc::clone(&store.data().active_ctx.id);
            let (yield_tx, yield_rx) = mpsc::unbounded_channel();
            let (resume_tx, resume_rx) = mpsc::unbounded_channel();
            let cancel_token = CancellationToken::new();

            let machine = ReplayMachine::new(clock(), start.journal, start.retry_info);
            let attempt = Arc::new(ActiveAttempt::new(
                start.job_id.clone(),
                clock,
                machine,
                yield_tx,
                resume_rx,
                cancel_token.clone(),
            ));

            let prev = attempts
                .write()
                .expect("active_attempts lock")
                .insert(Arc::clone(&ctx_id), Arc::clone(&attempt));
            assert!(prev.is_none(), "duplicate wash ctx id {ctx_id:?}");

            let run_args = bundle::RunArgs {
                job_id: start.job_id,
                wflow_key: start.wflow_key,
                args_json: start.args_json,
            };

            let task_attempts = Arc::clone(&attempts);
            let task_ctx_id = Arc::clone(&ctx_id);
            let task_cancel = cancel_token.clone();
            let join_handle = tokio::spawn(async move {
                let outcome = task_cancel
                    .run_until_cancelled(async move {
                        store
                            .run_concurrent(async move |accessor| {
                                instance
                                    .townframe_wflow_bundle()
                                    .call_run(accessor, run_args)
                                    .await
                            })
                            .await
                            .and_then(|res| res)
                    })
                    .await;

                if let Some(call_result) = outcome {
                    match call_result {
                        Ok(Ok(value_json)) => attempt.on_returned(Ok(value_json)),
                        Ok(Err(types::WflowError::Terminal(err))) => {
                            attempt.on_returned(Err(TerminalError::new(err.message)));
                        }
                        Ok(Err(types::WflowError::Transient(msg))) => {
                            attempt.on_failed(msg);
                        }
                        Err(trap) => {
                            attempt.on_panicked(format!("{trap:#}"));
                        }
                    }
                }
                task_attempts
                    .write()
                    .expect("active_attempts lock")
                    .remove(&task_ctx_id);
            });

            Ok(WasmSession::new(
                attempts,
                ctx_id,
                yield_rx,
                resume_tx,
                cancel_token,
                join_handle,
            ))
        })
    }
}

/// `wash-runtime` plugin that binds `townframe:wflow` workloads and executes attempts as a
/// [`wflow_driver::host::Host`].
pub struct WflowPlugin {
    clock: Clock,
    pending_workloads: RwLock<HashMap<Arc<str>, HashSet<Arc<str>>>>,
    active_workloads: RwLock<HashMap<Arc<str>, Arc<dyn BoundWorkload>>>,
    active_keys: RwLock<HashMap<Arc<str>, Arc<str>>>,
    active_attempts: AttemptMap,
}

impl WflowPlugin {
    pub const ID: &str = "townframe:wflow";

    pub fn new(clock: Clock) -> Self {
        Self {
            clock,
            pending_workloads: RwLock::new(HashMap::new()),
            active_workloads: RwLock::new(HashMap::new()),
            active_keys: RwLock::new(HashMap::new()),
            active_attempts: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn try_from_ctx(wcx: &SharedWashCtx) -> Option<Arc<Self>> {
        wcx.active_ctx.try_get_plugin::<Self>(Self::ID).ok()
    }

    fn from_ctx(wcx: &SharedWashCtx) -> Arc<Self> {
        wcx.active_ctx.get_plugin::<Self>(Self::ID)
    }

    pub fn job_id_of_ctx(&self, wcx: &SharedWashCtx) -> Option<String> {
        self.active_attempts
            .read()
            .expect("active_attempts lock")
            .get(&wcx.active_ctx.id[..])
            .map(|attempt| attempt.job_id.clone())
    }

    pub(crate) fn attempt_of_ctx(&self, wcx: &SharedWashCtx) -> Option<Arc<ActiveAttempt>> {
        self.active_attempts
            .read()
            .expect("active_attempts lock")
            .get(&wcx.active_ctx.id[..])
            .cloned()
    }

    fn lookup_workload(&self, wflow_key: &str) -> Option<Arc<dyn BoundWorkload>> {
        let workload_id = self
            .active_keys
            .read()
            .expect("active_keys lock")
            .get(wflow_key)
            .cloned()?;
        self.active_workloads
            .read()
            .expect("active_workloads lock")
            .get(&workload_id)
            .cloned()
    }

    /// Spawn one Wasm attempt for `start`.
    pub async fn spawn_attempt(&self, start: Start) -> Result<WasmSession, SpawnError> {
        let Some(workload) = self.lookup_workload(&start.wflow_key) else {
            return Err(SpawnError::Rejected {
                message: format!("no wasm workload serves wflow key {:?}", start.wflow_key),
            });
        };
        workload
            .spawn_session(
                Clock::clone(&self.clock),
                Arc::clone(&self.active_attempts),
                start,
            )
            .await
    }
}

impl Host for WflowPlugin {
    type Session = WasmSession;

    fn spawn(
        &self,
        start: Start,
    ) -> impl std::future::Future<Output = Result<Self::Session, SpawnError>> {
        // Erase Wasmtime/wash_runtime's deep future type behind `dyn Future + Send` so the
        // portable driver's future state machine stays small and rustc proves `Send` in O(1).
        let fut: std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Self::Session, SpawnError>> + Send + '_>,
        > = Box::pin(WflowPlugin::spawn_attempt(self, start));
        fut
    }
}

impl host::Host for SharedWashCtx {
    async fn enter(
        &mut self,
        job_id: types::JobId,
        meta: types::StepMeta,
    ) -> wasmtime::Result<types::Entered> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(attempt) = plugin.attempt_of_ctx(self) else {
            return Err(wasmtime::Error::msg("wflow attempt not active"));
        };
        attempt
            .handle_enter(&job_id, wit_conv::meta_from_wit(meta))
            .await
    }

    async fn ran(
        &mut self,
        job_id: types::JobId,
        outcome: types::StepOutcome,
    ) -> wasmtime::Result<types::Settled> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(attempt) = plugin.attempt_of_ctx(self) else {
            return Err(wasmtime::Error::msg("wflow attempt not active"));
        };
        attempt
            .handle_ran(&job_id, wit_conv::outcome_from_wit(outcome))
            .await
    }

    async fn run_failed(
        &mut self,
        job_id: types::JobId,
        error: String,
        policy: Option<types::RunRetryPolicy>,
    ) -> wasmtime::Result<types::Settled> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(attempt) = plugin.attempt_of_ctx(self) else {
            return Err(wasmtime::Error::msg("wflow attempt not active"));
        };
        attempt
            .handle_run_failed(&job_id, error, policy.map(wit_conv::retry_policy_from_wit))
            .await
    }

    async fn wait(
        &mut self,
        job_id: types::JobId,
        spec: types::WaitSpec,
    ) -> wasmtime::Result<types::Settled> {
        let plugin = WflowPlugin::from_ctx(self);
        let Some(attempt) = plugin.attempt_of_ctx(self) else {
            return Err(wasmtime::Error::msg("wflow attempt not active"));
        };
        attempt
            .handle_wait(&job_id, wit_conv::wait_from_wit(spec))
            .await
    }
}

#[async_trait::async_trait]
impl HostPlugin for WflowPlugin {
    fn id(&self) -> &'static str {
        Self::ID
    }

    fn world(&self) -> WitWorld {
        WitWorld {
            exports: HashSet::from([WitInterface::from("townframe:wflow/bundle")]),
            imports: HashSet::from([WitInterface::from("townframe:wflow/host")]),
        }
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
            anyhow::bail!("missing townframe:wflow interface configuration");
        };
        if !iface.interfaces.contains("bundle") {
            anyhow::bail!("unsupported townframe:wflow component: {interface_configs:?}");
        }
        let Some(wflow_keys_raw) = iface.config.get("wflow_keys") else {
            anyhow::bail!("no wflow_keys defined for townframe:wflow component");
        };
        let wflow_keys: HashSet<Arc<str>> = wflow_keys_raw
            .split(',')
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(Arc::from)
            .collect();
        if wflow_keys.is_empty() {
            anyhow::bail!("wflow_keys is empty: {wflow_keys_raw:?}");
        }
        self.pending_workloads
            .write()
            .expect("pending_workloads lock")
            .insert(Arc::from(workload.id()), wflow_keys);
        Ok(())
    }

    async fn on_workload_item_bind<'a>(
        &self,
        item: &mut WorkloadItem<'a>,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        for iface in item.world().imports {
            if iface.namespace == "townframe"
                && iface.package == "wflow"
                && iface.interfaces.contains("host")
            {
                host::add_to_linker::<_, HasSelf<SharedWashCtx>>(item.linker(), |ctx| ctx)?;
            }
        }
        Ok(())
    }

    async fn on_workload_resolved(
        &self,
        resolved: &ResolvedWorkload,
        component_id: &str,
    ) -> anyhow::Result<()> {
        let Some(wflow_keys) = self
            .pending_workloads
            .write()
            .expect("pending_workloads lock")
            .remove(resolved.id())
        else {
            anyhow::bail!("unrecognized workload was resolved: {}", resolved.id());
        };
        let instance_pre = resolved.instantiate_pre(component_id).await?;
        let instance_pre = ServicePre::new(instance_pre)
            .map_err(|err| anyhow::anyhow!("error pre-instantiating service component: {err}"))?;

        let workload_id: Arc<str> = Arc::from(resolved.id());
        let mut workloads = self
            .active_workloads
            .write()
            .expect("active_workloads lock");
        let mut keys = self.active_keys.write().expect("active_keys lock");
        if let Some(prev) = workloads.remove(&workload_id) {
            for key in prev.wflow_keys() {
                keys.remove(key);
            }
        }
        for key in &wflow_keys {
            if let Some(existing) = keys.get(key)
                && existing != &workload_id
            {
                anyhow::bail!(
                    "wflow key '{key}' already mapped to workload '{existing}', cannot remap to '{workload_id}'"
                );
            }
        }
        for key in &wflow_keys {
            keys.insert(Arc::clone(key), Arc::clone(&workload_id));
        }
        workloads.insert(
            workload_id,
            Arc::new(WflowWorkload {
                wflow_keys,
                instance_pre,
                resolved_handle: resolved.clone(),
                component_id: Arc::from(component_id),
            }),
        );
        Ok(())
    }

    async fn on_workload_unbind(
        &self,
        workload_id: &str,
        _interfaces: WitInterfaces<'_>,
    ) -> anyhow::Result<()> {
        let mut workloads = self
            .active_workloads
            .write()
            .expect("active_workloads lock");
        if let Some(workload) = workloads.remove(workload_id) {
            let mut keys = self.active_keys.write().expect("active_keys lock");
            for key in workload.wflow_keys() {
                keys.remove(key);
            }
        }
        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        Ok(())
    }
}
