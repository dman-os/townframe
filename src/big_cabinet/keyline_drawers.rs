//! The drawer on Keyline (ADR 073): founding, membership, the listing worker, and the service that
//! hosts them. It sits beside the old drawer layer (roster, layouts, node-local drawers), which the
//! last layer deletes.
//!
//! Consumers use [`host::KeylineDrawers`] in process, or [`host_service`]'s hosted protocol
//! ([`DrawersProtocol`](big_cabinet_core::drawer::service::DrawersProtocol)) through the
//! capabilities it mints.

pub mod access;
pub mod follow;
pub mod descriptor_doc;
pub mod found;
pub mod host;
pub mod host_service;
pub mod listing;
pub mod members;
pub mod placement;
pub mod realm;

/// The one change the docs service gives every document: an empty `datums` map. A doc founded with no
/// history at all reads as `Missing` (nothing readable) and the docs service answers every read of it
/// `Pending`, so a doc a node-local service reads before its first write (the blob inventories, the
/// placed docs) is founded with this.
pub(crate) fn seeded_history() -> automerge::Automerge {
    use automerge::transaction::Transactable as _;
    let mut seed = automerge::Automerge::new();
    {
        let mut tx = seed.transaction();
        tx.put_object(automerge::ROOT, "datums", automerge::ObjType::Map)
            .expect("a fresh document takes its datums map");
        tx.commit();
    }
    seed
}
#[cfg(test)]
mod test_hive;
