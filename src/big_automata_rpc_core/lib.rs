//! The big_automata sync protocols and the values that cross their wire, with no
//! implementation behind them: the replay session protocol ([`replay`]), the sibling sync rpc
//! protocol ([`sync_rpc`]) and the ids, revisions, fingerprints and summaries those messages are
//! made of. A typed client, a service host, a Lexicon list or a browser embedder depends on this
//! crate for the declarations and on `big_automata` only if it runs the machines.
//!
//! The protocols' laws live with their implementation, in `big_automata::replay` and
//! `big_automata::sync::rpc`; this crate adds no protocol semantics.

mod interlude {
    pub use utils_rs::prelude::*;

    pub use crate::BuckId;
    pub use crate::BuckLevel;
    pub use crate::Map;
    pub use crate::ObjKey;
    pub use crate::PartKey;
}

pub mod bucket_summary;

mod cursor;
pub use cursor::Cursor;
pub use cursor::LogKey;

pub mod fingerprint;

mod ids;
pub use ids::BuckId;
pub use ids::BuckLevel;
pub use ids::ByteKey;
pub use ids::DecodeError;
pub use ids::ObjKey;
pub use ids::PartKey;
pub use ids::PeerKey;

mod namespace;
pub use namespace::Namespace;

pub mod part;
pub mod replay;
pub mod sync_rpc;

/// A revision: one per committed atomic batch of a revisioned source, strictly increasing per
/// source. `0` is the rev of a source that has committed nothing. A
/// peer's cursor into a part's log is the rev it has consumed through.
pub type Rev = u64;

/// A hash map with a fixed hasher: `RandomState` seeds each map from the operating system, so
/// two runs of one input would iterate the same keys in different orders. With std's
/// `DefaultHasher` (SipHash 1-3 under zero keys, the speed of `RandomState`'s) the order is a
/// function of the insertion history alone. Build one with `default()` or
/// `with_capacity_and_hasher`, as `new` exists only for `RandomState`.
pub type Map<K, V> = std::collections::HashMap<
    K,
    V,
    std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
>;

#[cfg(test)]
mod contract;
