# Public API of `native_utils_rs`

Written by `cargo x guardrails api --package native_utils_rs --bless`.

External crates in signatures: none.

## native_utils_rs

```rust
pub async fn file_exists(path: &std::path::Path) -> Result<bool, std::io::Error>;
```

## native_utils_rs::downloader

```rust
#[derive(Debug, Clone)]
pub enum DownloadEvent {
    Started,
    Progress(DownloadProgress),
    Completed,
    Failed { message: String },
}

#[derive(Clone)]
pub struct DownloadObserver { /* private fields */ }
impl DownloadObserver {
    pub fn new<F>(on_event: F) -> Self
    where
        F: Fn(DownloadEvent) + Send + Sync + 'static;
}

#[derive(Debug, Clone)]
pub struct DownloadProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct DownloadRequest {
    pub url: String,
    pub output_path: PathBuf,
}

pub trait Downloader: Send + Sync {
    async fn download_to_path(
        &self,
        request: &DownloadRequest,
        observer: Option<&DownloadObserver>,
    ) -> Res<()>;
}

pub struct ReqwestRangeDownloader { /* private fields */ }
impl ReqwestRangeDownloader {
    pub fn new() -> Res<Self>;
}
impl Downloader for ReqwestRangeDownloader;
```
