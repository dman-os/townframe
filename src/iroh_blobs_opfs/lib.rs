//! A durable iroh-blobs store: the fork's `MemStore` over a [`Persistence`](iroh_blobs::store::mem::Persistence)
//! that keeps blob bytes in files ([`BlobFiles`]: a native directory, in tests memory, in the
//! browser OPFS) and the entry table and tags in SQLite.
//!
//! The store itself is the fork's mem actor, so every command, gc, temp tags and virtual blobs are
//! the same code as the in-memory store. What differs is where bytes live (a file per blob, read
//! through synchronous handles, so a blob costs no heap) and that a restart finds the entries
//! again. See `docs/scratch/opfs-blob-store-design.md`.
//!
//! ```ignore
//! let Opened { store, providers, dropped } = iroh_blobs_opfs::open(files, db, Default::default()).await?;
//! let store: iroh_blobs::api::Store = store.into();
//! ```
//!
//! `dropped` lists the entries whose files were missing or short at open (evicted storage, a lost
//! file): they are gone from the store and the caller re-fetches what it still wants.

use sqlite_rs as sqlite_rs_alias;

use std::io;
use std::sync::Arc;

use iroh_blobs::Hash;
use iroh_blobs::store::mem::MemStore;
use iroh_blobs::store::mem::Options;
use iroh_blobs::store::virtual_blob::VirtualProviders;

#[cfg(not(target_arch = "wasm32"))]
pub(crate) type Db = sqlite_rs::Database;
#[cfg(target_arch = "wasm32")]
pub(crate) type Db = sqlite_rs::WebDb;

mod sqlite {
    pub mod queries {
        include!("sqlite/gen.rs");
    }
}

mod files;
pub use files::BlobFiles;
#[cfg(any(test, feature = "test-support"))]
pub use files::CrashFiles;
#[cfg(unix)]
pub use files::DirFiles;
pub use files::FileKind;
pub use files::MemFiles;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod opfs;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use opfs::OpfsFiles;

mod persistence;
pub use persistence::FilePersistence;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

/// An opened durable store.
pub struct Opened<F> {
    /// The store. `Store::from(store)` is what the rest of a node uses.
    pub store: MemStore,
    /// Where the node registers the providers of its virtual blobs, again after every restart.
    pub providers: VirtualProviders,
    /// The persistence under the store.
    pub persistence: Arc<FilePersistence<F>>,
    /// The entries dropped because their files were missing or short.
    pub dropped: Vec<Hash>,
}

/// Opens the store over `files` and `db` (see [`FilePersistence::open`]).
pub async fn open<F: BlobFiles>(files: F, db: Db, opts: Options) -> io::Result<Opened<F>> {
    let (persistence, dropped) = FilePersistence::open(files, db).await?;
    let (store, providers) = MemStore::open(opts, Arc::clone(&persistence) as _).await?;
    Ok(Opened {
        store,
        providers,
        persistence,
        dropped,
    })
}

// The browser store is held by `big_blobs::Storage::keep_alive`, which needs this.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
const _: fn() = || {
    fn is_keep_alive<T: std::any::Any + Send + Sync>() {}
    is_keep_alive::<FilePersistence<OpfsFiles>>();
};
