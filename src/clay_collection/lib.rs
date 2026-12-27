//! The shared collection substrate (ADR 017).
//!
//! The waist is leased partial replication. The authority publishes every transition of
//! a collection into a [`Projection`]; readers acquire a [`ProjectionLease`] and read
//! forward: whole [`Transaction`]s inline in bounded [`Page`]s, an opaque [`Cursor`] to
//! acknowledge with, long polling (parking, never spinning) when caught up, and a
//! `bootstrap_complete` boundary instead of a separate hydration phase. A reset begins a
//! new projection generation; every stale cursor then fails as data —
//! [`ReadError::ResetRequired`] — so the reader clears its [`Mirror`] and re-bootstraps.
//!
//! Optimism is host-side and travels on the rows: a [`Change`] carries
//! [`RowEvidence::Pending`] or [`RowEvidence::Authoritative`], and an overlay in the
//! [`Ledger`] retires when the authoritative row it predicted arrives.
//!
//! [`RegistrationCollection`] is the owner-scoped contribution primitive: a causal map
//! whose per-writer-scope candidates are stamped, resolved to a winner per key, and
//! retracted atomically when the scope dies. Writer handles do not own row lifetime.

pub use datum_core::InvalidNsid;
pub use datum_core::LexRef;
pub use datum_core::Nsid;

mod ledger;
pub use ledger::Ledger;
pub use ledger::Overlay;
pub use ledger::OverlayWait;

mod mirror;
pub use mirror::Mirror;
pub use mirror::ReadTicket;

mod projection;
pub use projection::PendingNotifications;
pub use projection::Projection;
pub use projection::ProjectionLease;
pub use projection::ProjectionRead;

mod registration;
pub use registration::DurableCodec;
pub use registration::InstalledWriteError;
pub use registration::InstalledWriter;
pub use registration::RegistrationCollection;
pub use registration::RegistrationDispatch;
pub use registration::RegistrationScope;
pub use registration::RegistrationWriter;
pub use registration::Retention;

mod replica;
pub use replica::Entry;
pub use replica::Replica;

mod source;
pub use source::Source;

mod types;
pub use types::AcquireError;
pub use types::Change;
pub use types::CollectionId;
pub use types::Cursor;
pub use types::MutationError;
pub use types::OperationId;
pub use types::Page;
pub use types::ReadError;
pub use types::ReadLimits;
pub use types::RegistrationScopeId;
pub use types::ReplicaId;
pub use types::RowEvidence;
pub use types::ScopeId;
pub use types::Stamp;
pub use types::Stamped;
pub use types::Transaction;
pub use types::Version;
pub use types::WriteBasis;
pub use types::WriteOutcome;
pub use types::WriterId;

#[cfg(test)]
mod tests;
