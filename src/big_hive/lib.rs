// The `Send` auto-trait proof for the keyhive driver's loop future (the facade spawns it) unfolds
// every call the loop can issue through `Pool::wait`'s opaque futures, and the driver's calls
// (the locked operations and the served reads, which go through `subduction_keyhive`'s generic
// `KeyhiveAccess`) add enough opaque `impl Future` layers to overflow rustc's default 128-step
// recursion budget, which nightly reports as the crate-wide `recursion_depth_exceeding_limit` lint
// (rust-lang/rust#159228); raising the limit lets the proof complete.
#![recursion_limit = "256"]

//! The replacement for `big_repo`'s runtime.
//!
//! One SQLite database holds all of a node's replicated state. Every state change is persisted
//! first and applied to memory after (persist-then-apply), and the protocol logic is sans-IO
//! machines that take events and return effects, so the same code runs on native, `wasm32-wasip3`
//! and the browser (`wasm32-unknown-unknown`).
//!
//! The crate sits on the `townframe-changes` forks of keyhive and subduction, which are newer
//! than the revisions `big_repo` is pinned to; the two coexist in one workspace until `big_repo`
//! is retired.

use sqlite_rs as sqlite_rs_alias;

pub mod access_feed;
pub mod backend;
pub mod cipher;
pub mod coordinator;

pub mod declared;
pub use declared::GroupPartPolicy;
pub use declared::HIVE_ACCESS;
pub use declared::HIVE_ARRIVALS;
pub use declared::HIVE_DOCS;
pub use declared::HIVE_HEADS;
pub use declared::HiveNamespaces;
pub use declared::HivePartStore;
pub use declared::PartitionState;

pub mod document;

pub mod ephemeral;
pub use ephemeral::WallClock;

pub mod executor;

pub mod facade;
pub use facade::AcceptLimits;
pub use facade::Admission;
pub use facade::Backoff;
pub use facade::BigDocHandle;
pub use facade::BigHive;
pub use facade::Config;
pub use facade::Connection;
pub use facade::CreateError;
pub use facade::Disconnected;
pub use facade::DocEdit;
pub use facade::DocFreshness;
pub use facade::DocHeadState;
pub use facade::DocReservation;
pub use facade::Edited;
pub use facade::Embedder;
pub use facade::Ended;
pub use facade::GroupReservation;
pub use facade::Interest;
pub use facade::Known;
pub use facade::MembershipBatch;
pub use facade::NetError;
pub use facade::NewDoc;
pub use facade::NodeEphemeral;
pub use facade::NodeSubscription;
pub use facade::NotYet;
pub use facade::OpenOptions;
pub use facade::PeerRpc;
pub use facade::Plan;
pub use facade::PlanOutputs;
pub use facade::PrekeyBundle;
pub use facade::PrekeyBundleError;
pub use facade::Reach;
pub use facade::ReadError;
pub use facade::Seed;
pub use facade::ServingNode;
pub use facade::Slot;
pub use facade::Subject;
pub use facade::SyncDocError;
pub use facade::SyncDocReceipt;
pub use facade::SyncKeyhiveError;
pub use facade::certificates;
#[cfg(any(test, feature = "test-support"))]
pub use facade::connect_in_memory;

pub mod group_parts;
pub mod heads;

pub mod hub;
pub use hub::Availability;
pub use hub::Draining;

pub mod keyhive_boundary;

pub mod keyhive_driver;
pub use keyhive_driver::GroupRef;
pub use keyhive_driver::KeyUnavailable;
pub use keyhive_driver::MembershipError;
pub use keyhive_driver::Principal;
pub use keyhive_driver::Resource;
pub use keyhive_driver::Roots;

pub mod observe;
pub use observe::Observe;
pub use observe::Observer;

pub mod scope;
pub use scope::GroupScope;

pub mod sedimentree;
pub mod sync;
pub mod translate;

#[cfg(test)]
mod contract;
#[cfg(test)]
mod tests;

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the tests probe the tables through queries that nothing else calls"
    )
)]
mod sqlite {
    pub mod queries {
        include!("sqlite/gen.rs");
    }
}
pub use sqlite::queries::MIGRATION_TABLE;
pub use sqlite::queries::MIGRATIONS;

// Compile-time proof that the SQLite Keyline backend satisfies the fork's `Keyline` bound: the
// `keyline` named here and the one `keyline_sqlite` implements are the same crate, so this fails
// to compile if the two ever resolve to different sources.
const _: () = {
    use future_form::FutureForm;
    use future_form::Local;
    use future_form::Sendable;
    use keyhive_codec::traits::Decode;
    use keyhive_codec::traits::Encode;
    use keyline::contract::Keyline;
    use keyline_sqlite::SqliteKeyline;
    use sqlite_rs::SqliteDb;

    fn requires_keyline<F: FutureForm, K: Keyline<F>>(_: &K) {}

    // `keyline_sqlite` implements `Keyline` once per future form, with `Send + Sync` bounds on the
    // watermark for `Sendable`.
    #[expect(dead_code, reason = "exists only to be type checked")]
    fn sqlite_keyline_is_the_forks_keyline<W, D>(keyline: &SqliteKeyline<W, D>)
    where
        W: Encode + Decode + Send + Sync,
        D: SqliteDb,
    {
        requires_keyline::<Sendable, _>(keyline);
        requires_keyline::<Local, _>(keyline);
    }
};
