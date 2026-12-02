//! The drawer on Keyline (ADR 073): founding, membership, the listing worker, and the service that
//! hosts them. It sits beside the old drawer layer (roster, layouts, node-local drawers), which the
//! last layer deletes.

mod descriptor_doc;
mod found;
mod host;
pub mod host_service;
mod listing;
mod members;
#[cfg(test)]
mod test_hive;
