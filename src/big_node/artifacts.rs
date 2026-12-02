//! The cartridge registry's artifact store on a node that runs the blob service: component bytes
//! are blobs, so a component's digest is its blob id.

use async_trait::async_trait;
use big_blobs::BlobService;
use big_blobs_core::BlobId;
use big_cartridges::ArtifactError;
use big_cartridges::ArtifactStore;
use big_cartridges_core::Digest;
use bytes::Bytes;
use std::sync::Arc;

pub struct BlobArtifacts(pub Arc<BlobService>);

fn failed(error: impl std::fmt::Display) -> ArtifactError {
    ArtifactError(error.to_string())
}

#[async_trait]
impl ArtifactStore for BlobArtifacts {
    async fn length(&self, digest: &Digest) -> Result<Option<u64>, ArtifactError> {
        Ok(self
            .0
            .stat(&BlobId::new(digest.0))
            .await
            .map_err(failed)?
            .map(|info| info.length_octets))
    }

    async fn read(&self, digest: &Digest, max: u64) -> Result<Option<Bytes>, ArtifactError> {
        Ok(self
            .0
            .read_all(&BlobId::new(digest.0), max)
            .await
            .map_err(failed)?
            .map(Bytes::from))
    }

    async fn put(&self, bytes: Bytes) -> Result<Digest, ArtifactError> {
        let imported = self
            .0
            .import_stream(futures::stream::iter([Ok(bytes)]))
            .await
            .map_err(failed)?;
        Ok(Digest(imported.info.blob_id.to_bytes32()))
    }
}
