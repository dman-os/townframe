//! The drawer on Keyline (ADR 073): founding, membership, the listing worker, and the service that
//! hosts them. It sits beside the old drawer layer (roster, layouts, node-local drawers), which the
//! last layer deletes.
//!
//! Consumers use [`host::KeylineDrawers`] in process, or [`host_service`]'s hosted protocol
//! ([`DrawersProtocol`](big_cabinet_core::drawer::service::DrawersProtocol)) through the
//! capabilities it mints.

pub mod access;
pub mod anchoring;
pub mod descriptor_doc;
mod dialer;
pub mod doc_ticket;
pub mod follow;
pub mod found;
pub mod host;
pub mod host_service;
pub mod invites;
pub mod listing;
mod member_profile;
pub mod members;
mod own_profile;
pub mod placement;
pub mod realm;
mod shared_reader;
pub(crate) mod signed;
#[cfg(test)]
mod test_hive;
pub mod titles;
