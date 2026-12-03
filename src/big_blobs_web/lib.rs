//! The browser composition of the blob service: what a page's worker gives [`big_blobs`] to
//! store blobs in. [`memory`] is iroh-blobs' in-memory store, so a blob lives as long as the
//! tab's worker and a node that holds the only copy of one loses it on reload; [`opfs`] is the
//! durable store on the worker's OPFS, the same [`Storage`] over `iroh_blobs_opfs`.
//!
//! `big_blobs` is the portable core and never names this crate. Served `Get` needs nothing
//! here: the node attaches iroh-blobs' protocol to its endpoint over the [`Storage`]'s store
//! like any other node, through the relay.

use big_blobs::Storage;
use iroh_blobs::api::Store;
use iroh_blobs::store::mem::MemStore;
use utils_rs::prelude::Res;

/// A store that lives and dies with the worker. A browser reads no descriptor (a picked file is
/// a stream of bytes), so none is registered: `ImportFile` is refused.
pub fn memory() -> Res<Storage> {
    let (store, virtuals) = MemStore::new_with_virtuals(Default::default());
    Storage::new(Store::from(store), &virtuals)
}

/// A store on the worker's OPFS: its blobs, tags and half-downloaded blobs outlive a reload. The
/// bytes live in files under `directory` (in the OPFS root), the entry table and tags in `db`,
/// which is the store's own database (one connection, never shared with the node's).
///
/// Where OPFS is unusable (a window, an insecure context) this fails and the failure is the answer:
/// the error's chain holds the [`std::io::Error`] of kind [`Unsupported`](std::io::ErrorKind::Unsupported).
/// There is no fallback to [`memory`], because a node that persists its state in a database over a
/// store that forgets would claim blobs it no longer has (`durability(sql) <= durability(store)`).
///
/// The caller holds the worker's leader Web Lock before calling, so no other worker opens the same
/// files. Blobs the browser evicted since the last run are dropped from the store at open and
/// reported through the returned [`Storage`] (`big_blobs::Blobs::lost_at_boot`): the node still
/// claims them until its workers reconcile, which decides what to retract and what to fetch again.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub async fn opfs(directory: &str, db: sqlite_rs::WebDb) -> Res<Storage> {
    use utils_rs::prelude::eyre::WrapErr as _;
    let files = iroh_blobs_opfs::OpfsFiles::open(directory)
        .await
        .wrap_err("the OPFS blob directory opens")?;
    let opened = iroh_blobs_opfs::open(files, db, Default::default())
        .await
        .wrap_err("the durable blob store opens")?;
    // Blobs the browser evicted are gone from the store; the node still claims them until its workers
    // reconcile (`Blobs::lost_at_boot`). The persistence lives as long as the store, through the guard.
    Storage::new(Store::from(opened.store), &opened.providers).map(|storage| {
        storage
            .with_lost(opened.dropped)
            .keep_alive(opened.persistence)
    })
}
