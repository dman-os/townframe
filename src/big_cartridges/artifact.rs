//! Where a cartridge's component bytes are kept: the one thing the registry asks of a store.
//!
//! The registry checks that a staged component's bytes exist at the size the version declares,
//! and a publisher puts the bytes there first. A node that runs the blob service answers through
//! it; a node without one (the browser's first target) answers from a table in its own database.
//! Futures are `Send`: an implementation wraps any thread-bound handle at its own edge.

use async_trait::async_trait;
use big_cartridges_core::Digest;
use bytes::Bytes;

/// The store failed: the bytes' absence is not an error (see [`ArtifactStore::length`]).
#[derive(Debug, thiserror::Error)]
#[error("artifact storage failed: {0}")]
pub struct ArtifactError(pub String);

/// Component bytes by BLAKE3 digest.
#[async_trait]
pub trait ArtifactStore: Send + Sync {
    /// The octets stored under `digest`, or `None` when the store holds none.
    async fn length(&self, digest: &Digest) -> Result<Option<u64>, ArtifactError>;

    /// The bytes under `digest`, or `None` when the store holds none. Holding more than `max`
    /// octets is an error and not a truncation, so a caller's allocation stays bounded. The
    /// caller checks the digest.
    async fn read(&self, digest: &Digest, max: u64) -> Result<Option<Bytes>, ArtifactError>;

    /// Stores `bytes` and returns their digest. Storing bytes already held changes nothing.
    async fn put(&self, bytes: Bytes) -> Result<Digest, ArtifactError>;
}
