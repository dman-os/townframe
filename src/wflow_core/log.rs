use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use utils_rs::prelude::Res;

pub struct TailLogEntry {
    pub idx: u64,
    /// None when there's a hole at that
    /// index due to crashes
    pub val: Option<Arc<[u8]>>,
}

#[async_trait]
pub trait LogStore: Send + Sync {
    async fn append(&self, entry: &[u8]) -> Res<u64>;
    fn tail(&'_ self, offset: u64) -> BoxStream<'_, Res<TailLogEntry>>;
    async fn latest_idx(&self) -> Res<u64>;
}
