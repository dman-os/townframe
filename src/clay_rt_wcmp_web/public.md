# Public API of `clay_rt_wcmp_web`

Written by `cargo x guardrails api --package clay_rt_wcmp_web --bless`.

External crates in signatures: `wcmp`.

## clay_rt_wcmp_web

```rust
pub async fn load(bytes: &[u8]) -> Result<clay_rt_wcmp::WcmpPackage, String>;
pub fn engine() -> Result<wcmp::Engine, String>;
```
