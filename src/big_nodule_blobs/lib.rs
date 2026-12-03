//! The blob service as the nodule executor's working mounts.
//!
//! [`BlobMounts`] makes each workload a [`WorkingMount`](big_blobs::service::mount::WorkingMount)
//! of the blob service and answers `materialize` with the service's own
//! (`BlobService::materialize`): the authority is the blobs handle the guest presents, under the
//! workload's actor, and a blob the node does not hold yet is waited for until the call's
//! deadline, so the file is only ever whole. The service follows the handle while the mount
//! lives, which is how a retracted handle unlinks its files.
//!
//! The directory a mount is made in is the one the runtime must be told it may preopen: boot the
//! wasmtime backend with `BlobService::working_mounts().root()` as its mount root.

use async_trait::async_trait;
use big_blobs::BlobService;
use big_blobs_native::WorkingMount;
use big_blobs_native::WorkingMounts;
use big_blobs_core::BlobId;
use big_blobs_core::BlobsError;
use big_cabinet_core::authority::Authorization;
use big_nodule_rt::Materialized;
use big_nodule_rt::Mount;
use big_nodule_rt::Mounts;
use service_utils_rs::RequestContext;
use std::path::Path;
use std::sync::Arc;

/// The mounts of the nodule executor, over one blob service and the mounts beside its store.
pub struct BlobMounts {
    pub service: Arc<BlobService>,
    pub mounts: Arc<WorkingMounts>,
}

#[async_trait]
impl Mounts for BlobMounts {
    async fn create(&self) -> std::io::Result<Arc<dyn Mount>> {
        Ok(Arc::new(BlobMount {
            service: Arc::clone(&self.service),
            mount: self.mounts.create().await?,
        }))
    }
}

struct BlobMount {
    service: Arc<BlobService>,
    mount: Arc<WorkingMount>,
}

#[async_trait]
impl Mount for BlobMount {
    fn dir(&self) -> &Path {
        self.mount.dir()
    }

    async fn materialize(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob: BlobId,
    ) -> Result<Materialized, BlobsError> {
        let materialized = self
            .mount
            .materialize(&self.service, context, authorization, blob)
            .await?;
        Ok(Materialized {
            info: materialized.info,
            name: materialized.name,
        })
    }

    async fn remove(&self) -> std::io::Result<()> {
        self.mount.remove().await
    }
}
