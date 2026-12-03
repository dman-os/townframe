//! The native composition of the blob service: what a process on a machine adds to
//! [`big_blobs`], a filesystem store under an owner lock, the working mounts workloads read blobs
//! from as files (ADR 051 §2), and reading a descriptor the node was handed (the fd socket).
//!
//! `big_blobs` is the portable core and never names this crate: a composition builds its
//! [`big_blobs::Storage`] and hands it to [`big_blobs::boot`].

mod ledger;
mod mounts;

pub use ledger::FsDownloadLedger;

pub use mounts::Materialized;
pub use mounts::WorkingMount;
pub use mounts::WorkingMounts;

use big_blobs::Storage;
use big_blobs_core::BlobsError;
use big_blobs_core::MAX_PUT_OCTETS;
use bytes::Bytes;
use fs4::fs_std::FileExt;
use futures::stream;
use method_core::ByteBody;
use rustix::fs::FileType;
use rustix::fs::fstat;
use std::path::PathBuf;
use std::sync::Arc;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

/// A blob store with what native adds to it: the mounts workloads read its blobs through.
pub struct NativeStorage {
    pub storage: Storage,
    pub mounts: Arc<WorkingMounts>,
}

/// A store that lives and dies with the process. Must be called inside a tokio runtime.
pub fn memory() -> Res<NativeStorage> {
    Ok(NativeStorage {
        storage: Storage::memory()?.with_descriptor_import(descriptor_body),
        mounts: Arc::new(WorkingMounts::scratch()?),
    })
}

/// Opens (creating if needed) the store rooted at `root` and takes its exclusive owner lock,
/// which the store holds for as long as it lives. The mounts are under `root`, so by default
/// every link from the store's files is on one filesystem, and the mounts a previous run left
/// behind are removed (the lock is held, so none is live).
pub async fn filesystem(root: PathBuf) -> Res<NativeStorage> {
    tokio::fs::create_dir_all(&root).await?;
    let owner = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("owner.lock"))?;
    // fs4 reports contention as `Ok(false)`, not an error: only real IO
    // failures arrive in `Err`. Proceeding on `false` would reopen the
    // already-owned `blobs.db` and block forever inside redb's own
    // exclusive lock, so the second open must fail here instead.
    let locked = owner
        .try_lock_exclusive()
        .map_err(|error| eyre::eyre!("could not take the blob store owner lock: {error}"))?;
    if !locked {
        return Err(eyre::eyre!(
            "blob store already has an owner; connect through its service"
        ));
    }
    let (filesystem, virtuals) = iroh_blobs::store::fs::FsStore::load_with_virtuals(
        root.join("blobs.db"),
        iroh_blobs::store::fs::options::Options::new(&root),
    )
    .await?;
    let storage = Storage::new(iroh_blobs::api::Store::from(filesystem), &virtuals)?
        .keep_alive(owner)
        .with_descriptor_import(descriptor_body);
    let mounts = Arc::new(WorkingMounts::open(Some(&root)).await?);
    Ok(NativeStorage { storage, mounts })
}

/// The bytes of a regular file the node was handed a descriptor of, read by position so the
/// descriptor's own offset is never touched.
fn descriptor_body(descriptor: std::os::fd::OwnedFd) -> Result<ByteBody, BlobsError> {
    let stat = fstat(&descriptor).map_err(|error| BlobsError::Unreadable {
        reason: error.to_string(),
    })?;
    if !FileType::from_raw_mode(stat.st_mode).is_file() {
        return Err(BlobsError::InvalidInput {
            reason: "descriptor is not a regular file".to_owned(),
        });
    }
    let length = u64::try_from(stat.st_size).map_err(|_| BlobsError::Unreadable {
        reason: "descriptor has a negative length".to_owned(),
    })?;
    if length > MAX_PUT_OCTETS {
        return Err(BlobsError::TooLarge {
            limit_octets: MAX_PUT_OCTETS,
        });
    }
    Ok(ByteBody::new(stream::unfold(
        Some((descriptor, 0_u64)),
        |state| async move {
            let (descriptor, offset) = state?;

            let read = tokio::task::spawn_blocking(move || {
                let mut buffer = vec![0_u8; 64 * 1024];
                let count = rustix::io::pread(&descriptor, &mut buffer, offset)?;
                buffer.truncate(count);
                Ok::<_, std::io::Error>((descriptor, offset + count as u64, buffer))
            })
            .await
            .expect("descriptor reader task panicked");
            match read {
                Ok((_descriptor, _offset, buffer)) if buffer.is_empty() => None,
                Ok((descriptor, offset, buffer)) => {
                    Some((Ok(Bytes::from(buffer)), Some((descriptor, offset))))
                }
                Err(error) => Some((Err(error), None)),
            }
        },
    )))
}
