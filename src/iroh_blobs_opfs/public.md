# Public API of `iroh_blobs_opfs`

Written by `cargo x guardrails api --package iroh_blobs_opfs --bless`.

External crates in signatures: `iroh_blobs`.

## iroh_blobs_opfs

```rust
pub trait BlobFiles: Send + Sync + 'static {
    fn open(
        &self,
        id: u64,
        kind: FileKind,
    ) -> PersistFuture<'_, io::Result<Arc<dyn SyncFile>>>;
    fn remove(&self, id: u64, kind: FileKind) -> PersistFuture<'_, io::Result<()>>;
    fn list(&self) -> PersistFuture<'_, io::Result<Vec<(u64, FileKind)>>>;
}

#[derive(Debug, Clone)]
pub struct CrashFiles<F> { /* private fields */ }
impl<F: BlobFiles> CrashFiles<F> {
    pub fn new(inner: F) -> Self;
    pub fn pending(&self) -> Vec<PendingWrite>;
    pub fn crash(
        &self,
        mut survives: impl FnMut(&PendingWrite) -> bool,
    ) -> io::Result<()>;
}
impl<F: BlobFiles> BlobFiles for CrashFiles<F>;

#[derive(Debug, Clone)]
pub struct DirFiles(_);
impl DirFiles {
    pub fn new(dir: impl Into<PathBuf>) -> Self;
}
impl BlobFiles for DirFiles;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FileKind {
    Data,
    Outboard,
}

pub struct FilePersistence<F> { /* private fields */ }
impl<F: BlobFiles> FilePersistence<F> {
    pub async fn open(files: F, db: Db) -> io::Result<(Arc<Self>, Vec<Hash>)>;
    #[cfg(any(test, feature = "test-support"))]
    pub async fn crash(&self);
}
impl<F: BlobFiles> Persistence for FilePersistence<F>;
impl<F> std::fmt::Debug for FilePersistence<F>;

#[derive(Debug, Clone, Default)]
pub struct MemFiles(_);
impl BlobFiles for MemFiles;

pub struct Opened<F> {
    pub store: MemStore,
    pub providers: VirtualProviders,
    pub persistence: Arc<FilePersistence<F>>,
    pub dropped: Vec<Hash>,
}

#[derive(Clone)]
pub struct OpfsFiles { /* private fields */ }
impl OpfsFiles {
    pub async fn open(directory: &str) -> io::Result<Self>;
    pub fn persisted(&self) -> bool;
}
impl BlobFiles for OpfsFiles;
impl fmt::Debug for OpfsFiles;

pub async fn open<F: BlobFiles>(
    files: F,
    db: Db,
    opts: Options,
) -> io::Result<Opened<F>>;
```
