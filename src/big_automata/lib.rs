mod interlude {
    pub use utils_rs::prelude::*;

    pub use big_automata_rpc_core::BuckId;
    pub use big_automata_rpc_core::BuckLevel;
    pub use big_automata_rpc_core::ByteKey;
    pub use big_automata_rpc_core::Map;
    pub use big_automata_rpc_core::ObjKey;
    pub use big_automata_rpc_core::PartKey;
    pub use big_automata_rpc_core::PeerKey;
    pub use structstruck::strike;

    /// Hash sets with a fixed hasher, as [`Map`] is a hash map with one (see its docs).
    pub type Set<K> = std::collections::HashSet<
        K,
        std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
    >;
}

#[cfg(any(test, feature = "test-support"))]
pub mod bench;
pub mod driver;
pub mod durable_outbox;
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
