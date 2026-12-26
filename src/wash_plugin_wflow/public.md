# Public API of `wash_plugin_wflow`

Written by `cargo x guardrails api --package wash_plugin_wflow --bless`.

External crates in signatures: `wash_runtime`.

## wash_plugin_wflow

```rust
pub use binds_service::townframe::wflow::host as service_host;
pub use crate::binds_metastore::townframe::wflow::metastore as service_metastore;
pub use crate::binds_partition_host::townframe::wflow::partition_host as service_partition_host;

pub struct WflowPlugin { /* private fields */ }
impl WflowPlugin {
    pub fn new(metastore: Arc<dyn MetdataStore>) -> Self;
    pub fn try_from_ctx(wcx: &SharedWashCtx) -> Option<Arc<Self>>;
    pub fn job_id_of_ctx(&self, wcx: &SharedWashCtx) -> Option<Arc<str>>;
}
impl service::WflowServiceHost for WflowPlugin;
impl wash_runtime::plugin::HostPlugin for WflowPlugin;

impl host::Host for SharedWashCtx;
impl metastore::Host for SharedWashCtx;
impl partition_host::Host for SharedWashCtx;
```
