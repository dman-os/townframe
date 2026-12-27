# Public API of `big_nodule_blobs`

Written by `cargo x guardrails api --package big_nodule_blobs --bless`.

External crates in signatures: none.

## big_nodule_blobs

```rust
pub struct BlobHandlers { /* private fields */ }
impl HandlerStore for BlobHandlers;

#[cfg(not(target_arch = "wasm32"))]
pub struct BlobMounts {
    pub service: Arc<BlobService>,
    pub mounts: Arc<WorkingMounts>,
}
#[cfg(not(target_arch = "wasm32"))]
impl Mounts for BlobMounts;

pub async fn handlers(blobs: Arc<BlobService>) -> Res<(Arc<BlobHandlers>, StopToken)>;
```
