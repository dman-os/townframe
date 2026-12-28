//! Generic keyed-frontier implementations: an in-memory one, and one over a SQLite table that the
//! datum-set index (`big_cabinet`) and the blob projection (`big_blobs`) keep their revisioned
//! projections in. The contracts (`KeyedFrontier`, `RevisionedStore`) are `big_sync_core`'s.

use sqlite_rs as sqlite_rs_alias;

mod interlude {
    pub use utils_rs::prelude::Arc;
    pub use utils_rs::prelude::async_trait;
    pub use utils_rs::prelude::tracing;
}

mod db;

mod memory;
pub use memory::MemoryKeySelector;
pub use memory::MemoryKeyedFrontier;
pub use memory::MemoryKeyedFrontierSelector;
pub use memory::MemoryKeyedFrontierSource;
pub use memory::MemoryKeyedFrontierTable;
pub use memory::MemoryKeyedFrontierTxn;
pub use memory::MemoryKeyedFrontierView;
pub use memory::open_memory_keyed_frontier;

mod sqlite;

mod sqlite_generic;
pub use sqlite_generic::SqliteFrontierCodec;
pub use sqlite_generic::SqliteFrontierSelector;
pub use sqlite_generic::SqliteKeyedFrontier;
pub use sqlite_generic::SqliteKeyedFrontierTransaction;

mod sqlite_read;
#[cfg(test)]
pub(crate) use sqlite_read::open_sqlite_reader_with_byte_budget;

#[cfg(any(test, feature = "test-support"))]
pub mod contract;

#[cfg(test)]
mod tests;
