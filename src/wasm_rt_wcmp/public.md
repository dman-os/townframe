# Public API of `wasm_rt_wcmp`

Written by `cargo x guardrails api --package wasm_rt_wcmp --bless`.

External crates in signatures: `wcmp`.

## wasm_rt_wcmp

```rust
pub struct Driver { /* private fields */ }
impl Driver {
    pub async fn run(mut self);
}

pub struct WcmpRuntime { /* private fields */ }
impl WcmpRuntime {
    pub fn shutdown(&self);
}
impl Runtime for WcmpRuntime;

#[cfg(all(target_arch = "wasm32", not(target_os = "wasi")))]
pub fn web() -> Result<(Arc<WcmpRuntime>, Driver), String>;
pub fn runtime(engine: wcmp::Engine) -> (Arc<WcmpRuntime>, Driver);
```
