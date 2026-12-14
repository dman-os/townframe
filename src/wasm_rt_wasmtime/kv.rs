//! wash binds its backend while starting the workload. A one-start registration bridges
//! its string configuration to the host's actual handles. No paths, pooling or fallback.
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use wash_runtime::host::Host;
use wash_runtime::host::HostApi;
use wash_runtime::plugin::PluginEgressPolicy;
use wash_runtime::plugin::multiplex::BackendProvider;
use wash_runtime::plugin::wasi_keyvalue::KeyResponse;
use wash_runtime::plugin::wasi_keyvalue::KvBackend;
use wash_runtime::plugin::wasi_keyvalue::KvId;
use wash_runtime::plugin::wasi_keyvalue::MultiplexedAsyncKeyValue;
use wash_runtime::plugin::wasi_keyvalue::StoreError;
use wash_runtime::types::WorkloadStartRequest;
use wash_runtime::types::WorkloadState;
use wash_runtime::wasmtime::anyhow;
use wash_runtime::wit::WitInterface;
use wasm_rt::kv::Bucket;
use wasm_rt::kv::Error;
use wasm_rt::kv::Scope;

#[derive(Default)]
pub struct Registry(Mutex<HashMap<String, Scope>>);

struct Pending<'a>(&'a Registry, String);
impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.0.0.lock().unwrap().remove(&self.1).unwrap();
    }
}

impl Registry {
    pub fn plugin(self: &Arc<Self>) -> Arc<MultiplexedAsyncKeyValue> {
        Arc::new(MultiplexedAsyncKeyValue::new().with_provider(Arc::<Self>::clone(self)))
    }

    pub async fn start(
        &self,
        host: &Host,
        scope: Option<Scope>,
        mut request: WorkloadStartRequest,
    ) -> anyhow::Result<()> {
        let _pending = scope.map(|scope| {
            let id = request.workload_id.clone();
            assert!(self.0.lock().unwrap().insert(id.clone(), scope).is_none());
            let mut interface = WitInterface::from("wasmcloud:keyvalue/store@0.2.0");
            interface
                .config
                .insert("backend".into(), self.backend_type().into());
            interface.config.insert("scope".into(), id.clone());
            request.workload.host_interfaces.push(interface);
            Pending(self, id)
        });
        // wash returns Ok even for failed resolutions. Only a running workload has a
        // usable backend; wash owns that Arc until its on_workload_unbind hook runs.
        let status = host.workload_start(request).await?.workload_status;
        anyhow::ensure!(
            status.workload_state == WorkloadState::Running,
            "{}",
            status.message
        );
        Ok(())
    }
}

#[async_trait]
impl BackendProvider<KvId> for Registry {
    fn backend_type(&self) -> &'static str {
        "nodule-local"
    }
    fn check_egress(
        &self,
        _: &HashMap<String, String>,
        _: &PluginEgressPolicy,
    ) -> anyhow::Result<()> {
        Ok(())
    }
    async fn instantiate(
        &self,
        config: &HashMap<String, String>,
        _: Option<&PluginEgressPolicy>,
    ) -> anyhow::Result<KvId> {
        let scopes = self.0.lock().unwrap();
        let scope = config
            .get("scope")
            .and_then(|id| scopes.get(id))
            .ok_or_else(|| anyhow::anyhow!("missing local KV binding"))?;
        Ok(Arc::new(Backend(scope.clone())))
    }
}

struct Backend(Scope);
fn error(err: Error) -> StoreError {
    match err {
        Error::Denied => StoreError::AccessDenied,
        Error::Invalid => StoreError::Other("invalid KV argument".into()),
        Error::Unavailable => StoreError::Other("local KV unavailable".into()),
    }
}
impl Backend {
    fn bucket(&self, name: &str) -> Result<Arc<dyn Bucket>, StoreError> {
        self.0.open(name).map_err(error)
    }
}

#[async_trait]
impl KvBackend for Backend {
    async fn open(&self, name: &str) -> Result<(), StoreError> {
        self.bucket(name).map(drop)
    }
    async fn get(&self, name: &str, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.bucket(name)?.get(key).await.map_err(error)
    }
    async fn set(&self, name: &str, key: &str, value: Vec<u8>) -> Result<(), StoreError> {
        self.bucket(name)?
            .set(key, value, false)
            .await
            .map(|_| ())
            .map_err(error)
    }
    async fn put_if_absent(
        &self,
        name: &str,
        key: &str,
        value: Vec<u8>,
    ) -> Result<bool, StoreError> {
        self.bucket(name)?
            .set(key, value, true)
            .await
            .map_err(error)
    }
    async fn delete(&self, name: &str, key: &str) -> Result<(), StoreError> {
        self.bucket(name)?.delete(key).await.map_err(error)
    }
    async fn exists(&self, name: &str, key: &str) -> Result<bool, StoreError> {
        self.bucket(name)?.exists(key).await.map_err(error)
    }
    async fn list_keys(&self, name: &str, cursor: Option<u64>) -> Result<KeyResponse, StoreError> {
        let (keys, cursor) = self.bucket(name)?.list(cursor).await.map_err(error)?;
        Ok(KeyResponse { keys, cursor })
    }
    // Required by wash's combined backend trait, never admitted by the nodule world.
    async fn increment(&self, _: &str, _: &str, _: i64) -> Result<i64, StoreError> {
        Err(StoreError::AccessDenied)
    }
    async fn get_many(
        &self,
        _: &str,
        _: Vec<String>,
    ) -> Result<Vec<Option<(String, Vec<u8>)>>, StoreError> {
        Err(StoreError::AccessDenied)
    }
    async fn set_many(&self, _: &str, _: Vec<(String, Vec<u8>)>) -> Result<(), StoreError> {
        Err(StoreError::AccessDenied)
    }
    async fn delete_many(&self, _: &str, _: Vec<String>) -> Result<(), StoreError> {
        Err(StoreError::AccessDenied)
    }
}
