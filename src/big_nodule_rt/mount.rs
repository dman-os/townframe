//! Working mounts: a directory a workload sees at `/work`, and the blobs it asks for in it.
//!
//! The executor does not know where blobs live or how a directory is made, so both are seams:
//! [`Mounts`] makes a workload's [`Mount`] (and the executor removes it when the workload is
//! retired), and a `materialize` request the guest sends is answered by the workload's own mount,
//! never by anything the guest names (see [`crate::materialize`]). A runtime that has no
//! filesystem (wcmp) refuses a spec that carries a mount ([`wasm_rt::LoadError::Unsupported`]), so
//! an executor booted with [`Mounts`] needs a runtime that has one.
//!
//! The blob service's adapter is `big_nodule_blobs`.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use big_blobs_core::BlobId;
use big_blobs_core::BlobInfo;
use big_blobs_core::BlobsError;
use big_cabinet_core::authority::Authorization;
use service_utils_rs::RequestContext;

/// What a mount made readable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialized {
    pub info: BlobInfo,
    /// The file's name within the mount.
    pub name: String,
}

/// Where workloads' working directories come from.
#[async_trait]
pub trait Mounts: Send + Sync + 'static {
    /// A fresh, empty directory for one workload.
    async fn create(&self) -> std::io::Result<Arc<dyn Mount>>;
}

/// One workload's working directory.
#[async_trait]
pub trait Mount: Send + Sync + 'static {
    /// The host directory the guest sees preopened read-write at `/work`.
    fn dir(&self) -> &Path;

    /// Makes `blob` readable as a file in the directory and answers its name. The authority is
    /// the blobs handle in `authorization`, which is the only thing consulted: the same check a
    /// read of the blob makes.
    async fn materialize(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob: BlobId,
    ) -> Result<Materialized, BlobsError>;

    /// Removes the directory once its workload has been retired.
    async fn remove(&self) -> std::io::Result<()>;
}
