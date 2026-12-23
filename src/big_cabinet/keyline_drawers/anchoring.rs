//! Local authority and durable commitments for directly sponsored drawers (ADR 087).
pub use super::dialer::hosting;
mod discovery;
pub(super) use discovery::Discovery;
mod identity;
pub use identity::Hosting;
#[cfg(test)]
pub(super) use identity::verify;
mod requester;
pub use requester::Sponsorship;
pub(super) use requester::demands;
mod store;
pub use store::Store;
#[cfg(test)]
mod tests;

use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::RequestAnchoring;
use serde::Deserialize;
use serde::Serialize;

/// Local configuration. An allowance id can be disabled but never reassigned to
/// another caller (that would also transfer access to previous agreements).
#[derive(Clone, Serialize, Deserialize)]
pub struct Allowance {
    pub id: [u8; 16],
    pub principal: [u8; 32],
    pub expires_at_ms: i64,
    pub reservation_ms: u32,
    pub slots: u32,
    pub capacity: Limits,
    pub enabled: bool,
}

/// Requester's private record. Contact is the serialized administrative ticket.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Intent {
    pub host: [u8; 32],
    pub contact: String,
    pub request: RequestAnchoring,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Reserved,
    Preparing,
    Active,
    Expired,
    Withdrawn,
}

/// Private host record. Only active rows constitute replication obligations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub id: [u8; 16],
    pub realm: [u8; 16],
    pub request: RequestAnchoring,
    pub deadline: i64,
    pub version: i64,
    pub phase: Phase,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not authorized for this hosting allowance")]
    Denied,
    #[error("hosting allowance exhausted")]
    Capacity,
    #[error("conflicting enrollment or stale transition")]
    Conflict,
    #[error("unsupported hosting terms")]
    Terms,
    #[error("the offered realm does not have ciphertext-only standing")]
    Standing,
    #[error("the service identity commit failed: {0}")]
    Identity(String),
    #[error(transparent)]
    Host(#[from] Box<super::host::HostError>),
    #[error(transparent)]
    Storage(#[from] sqlite_rs::SqlError),
}
