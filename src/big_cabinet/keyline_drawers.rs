//! The drawer on Keyline (ADR 073): founding, membership, the listing worker, and the service that
//! hosts them. It sits beside the old drawer layer (roster, layouts, node-local drawers), which the
//! last layer deletes.
//!
//! Consumers use [`host::KeylineDrawers`] in process, or [`host_service`]'s hosted protocol
//! ([`DrawerHostProtocol`](big_cabinet_core::drawer::service::DrawerHostProtocol)) through the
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
#[cfg(test)]
mod test_hive;
