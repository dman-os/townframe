# Public API of `clay_rt_wcmp_wasmi`

Written by `cargo x guardrails api --package clay_rt_wcmp_wasmi --bless`.

External crates in signatures: `wcmp`.

## clay_rt_wcmp_wasmi

```rust
pub use clay_rt_wcmp::ActivationError;
pub use clay_rt_wcmp::WcmpRuntime;

pub struct WcmpPackage(_);
impl WcmpPackage {
    pub async fn load(engine: &Engine, bytes: &[u8]) -> Result<Self, String>;
    pub async fn from_env(engine: &Engine, name: &str) -> Result<Self, String>;
    pub fn as_shared(&self) -> &clay_rt_wcmp::WcmpPackage;
}

pub fn engine() -> Result<Engine, String>;
```
