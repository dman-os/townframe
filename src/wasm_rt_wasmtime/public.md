# Public API of `wasm_rt_wasmtime`

Written by `cargo x guardrails api --package wasm_rt_wasmtime --bless`.

External crates in signatures: `wash_runtime`.

## wasm_rt_wasmtime

```rust
pub use wash_runtime::wasmtime;

pub struct WasmtimeRuntime { /* private fields */ }
impl WasmtimeRuntime {
    pub fn wasmtime_engine(&self) -> &wash_runtime::wasmtime::Engine;
}
impl Runtime for WasmtimeRuntime;

pub async fn boot(mount_root: Option<PathBuf>) -> Result<Arc<WasmtimeRuntime>, String>;
pub fn engine_config() -> wash_runtime::wasmtime::Config;
```
