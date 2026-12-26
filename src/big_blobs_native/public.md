# Public API of `big_blobs_native`

Written by `cargo x guardrails api --package big_blobs_native --bless`.

External crates in signatures: none.

## big_blobs_native

```rust
pub struct FsDownloadLedger { /* private fields */ }
impl FsDownloadLedger {
    pub fn new(root: impl Into<PathBuf>) -> Self;
}
impl DownloadLedger for FsDownloadLedger;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialized {
    pub info: BlobInfo,
    pub name: String,
}

pub struct NativeStorage {
    pub storage: Storage,
    pub mounts: Arc<WorkingMounts>,
}

pub struct WorkingMount { /* private fields */ }
impl WorkingMount {
    pub fn dir(&self) -> &Path;
    pub async fn remove(&self) -> std::io::Result<()>;
    pub async fn materialize(
        self: &Arc<Self>,
        blobs: &Arc<BlobService>,
        context: &RequestContext,
        authorization: Authorization,
        blob_id: BlobId,
    ) -> Result<Materialized, BlobsError>;
}

pub struct WorkingMounts { /* private fields */ }
impl WorkingMounts {
    pub async fn open(store_root: Option<&Path>) -> Res<Self>;
    pub fn scratch() -> Res<Self>;
    pub fn root(&self) -> &Path;
    pub async fn create(&self) -> std::io::Result<Arc<WorkingMount>>;
}

pub async fn filesystem(root: PathBuf) -> Res<NativeStorage>;
pub fn memory() -> Res<NativeStorage>;
```
