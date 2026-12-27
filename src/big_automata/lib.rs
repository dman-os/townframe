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

/// Hash sets with a fixed hasher, as [`Map`](big_automata_rpc_core::Map) is a hash map with one
/// (see its docs).
pub(crate) type Set<K> = std::collections::HashSet<
    K,
    std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
>;
