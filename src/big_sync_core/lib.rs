//! The contracts the node's projections are written against: [`keyed_frontier`] (a keyed,
//! revisioned log of memberships) and [`revisioned_store`] (a store whose readers replay it from a
//! revision), and the keys they name. The machinery that once synced parts and objects over them
//! (walkers, scheduler, bucket diff, rpc) is gone with `big_sync`: syncing is `big_hive`'s.

mod interlude {
    pub use utils_rs::prelude::Deserialize;
    pub use utils_rs::prelude::Res;
    pub use utils_rs::prelude::Serialize;
    pub use utils_rs::prelude::displaydoc;
    pub use utils_rs::prelude::eyre;
}

mod ids;
pub mod keyed_frontier;
pub mod live_revision_watch;
pub mod revisioned_store;

pub use ids::ByteKey;
pub use ids::ObjKey;
pub use ids::PartKey;
pub use ids::PeerKey;

#[cfg(feature = "uniffi")]
uniffi::setup_scaffolding!();

#[cfg(feature = "uniffi")]
uniffi::custom_type!(ByteKey, String, {
    remote,
    lower: |id| format!("{id}"),
    try_lift: |str| {
        use std::str::FromStr;
        ByteKey::from_str(&str).map_err(|err| uniffi::deps::anyhow::anyhow!("unable to parse ByteKey from {str:?}: {err:?}"))
    }
});
#[cfg(feature = "uniffi")]
uniffi::custom_newtype!(PeerKey, ByteKey);
#[cfg(feature = "uniffi")]
uniffi::custom_newtype!(PartKey, ByteKey);
#[cfg(feature = "uniffi")]
uniffi::custom_newtype!(ObjKey, ByteKey);
