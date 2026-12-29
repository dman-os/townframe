//! Private anchorship agreements, public announcements and restricted hosting (ADR 087).
use big_cabinet_core::anchoring::RequestAnchoring;

pub use super::dialer::hosting;

mod discovery;
pub use discovery::announce;
pub(super) use discovery::discover;

mod identity;
pub use identity::Hosting;
#[cfg(test)]
pub(super) use identity::verify;

mod observe;
pub use observe::AgreementChange;
pub use observe::observe_agreements;

mod requester;

mod store;
pub use store::Store;

#[cfg(test)]
mod tests;

/// How long an agreement lasts when nobody named a term. Well within what a host accepts
/// (`HostLimits::max_term_ms`, 365 days), so clock skew cannot turn it down.
pub const DEFAULT_TERM: std::time::Duration = std::time::Duration::from_hours(30 * 24);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Reserved,
    Active,
    Expired,
    Withdrawn,
}

/// Current host projection. Neither this view nor the local key slot is an agreement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub caller: [u8; 32],
    pub id: [u8; 16],
    pub realm: [u8; 16],
    pub request: RequestAnchoring,
    pub deadline: i64,
    pub version: i64,
    pub phase: Phase,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("not authorized for this agreement")]
    Denied,
    #[error("hosting capacity exhausted")]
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
