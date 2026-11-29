mod interlude {
    pub use utils_rs::prelude::*;

    pub use crate::ids::*;
    pub use structstruck::strike;

    /// Hash maps and sets with a fixed hasher: `RandomState` seeds each map from the operating
    /// system, so two runs of one input would iterate the same keys in different orders. With
    /// std's `DefaultHasher` (SipHash 1-3 under zero keys, the speed of `RandomState`'s) the
    /// order is a function of the insertion history alone. Build one with `default()` or
    /// `with_capacity_and_hasher`, as `new` exists only for `RandomState`.
    pub type Map<K, V> = std::collections::HashMap<
        K,
        V,
        std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
    >;
    pub type Set<K> = std::collections::HashSet<
        K,
        std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
    >;
}

pub use ids::BuckId;
pub use ids::BuckLevel;
pub use ids::ByteKey;
pub use ids::ObjKey;
pub use ids::PartKey;
pub use ids::PeerKey;

#[cfg(any(test, feature = "test-support"))]
pub mod bench;
pub mod driver;
pub mod durable_outbox;
pub mod fingerprint;
mod ids;
pub mod kit;
pub mod long_poll;
pub mod okv;
pub mod part_store;
pub mod replay;
pub mod rev;
#[cfg(test)]
mod scaling;
pub mod sessions;
pub mod sync;

#[derive(Default, Debug, Clone, Copy)]
pub enum AllowedStrat {
    Cursor,
    #[default]
    CursorAndBucket,
}
