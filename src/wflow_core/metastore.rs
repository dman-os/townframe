use async_trait::async_trait;
use utils_rs::prelude::Res;

pub use crate::r#gen::metastore::*;

// Contains information about what wflows exist
#[async_trait]
pub trait MetdataStore: Send + Sync {
    async fn get_wflow(&self, key: &str) -> Res<Option<WflowMeta>>;
    async fn set_wflow(&self, key: &str, meta: &WflowMeta) -> Res<Option<WflowMeta>>;
    async fn get_partitions(&self) -> Res<PartitionsMeta>;
    async fn set_partitions(&self, meta: PartitionsMeta) -> Res<()>;
}
