# Public API of `big_blobs_web`

Written by `cargo x guardrails api --package big_blobs_web --bless`.

External crates in signatures: none.

## big_blobs_web

```rust
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub async fn opfs(directory: &str, db: sqlite_rs::WebDb) -> Res<Storage>;
pub fn memory() -> Res<Storage>;
```
