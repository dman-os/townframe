//! The browser composition of the blob service: what a page's worker gives [`big_blobs`] to
//! store blobs in. Today that is iroh-blobs' in-memory store, so a blob lives as long as the
//! tab's worker and a node that holds the only copy of one loses it on reload. The store
//! behind a worker's OPFS is a later composition of the same [`Storage`].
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
