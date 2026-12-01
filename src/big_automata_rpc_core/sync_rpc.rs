//! What the sync rpc protocol says on the wire: part summaries, bucket listing and bucket
//! leaves, the calls the per-peer machine makes besides the replay session. `big_automata`
//! owns the laws they obey (its `sync::rpc` module docs) and the responder that answers them.

pub mod bucket;
pub mod summary;

/// Ceiling on the parts one summary request may name. Remote input: a peer that names
/// thousands of parts would make the responder do store work for each. Honest requests name a
/// peer's newly pending parts, orders of magnitude below it.
pub const MAX_SUMMARY_PARTS: usize = 64;

/// Ceiling on a bucket listing's `limit_hint`.
pub const MAX_LIST_BUCKETS: u32 = 1024;

/// Ceiling on the buckets one leaf request may name. Remote input: each bucket answers a page
/// of up to [`MAX_LEAF_PAGE`] entries, so a request is bounded by this times that. The old
/// `big_sync` responder had no such cap, only the page-size ceiling. The asker
/// (`BucketMachine`) splits a larger selection across requests.
pub const MAX_LEAF_BUCKETS: usize = 64;

/// Ceiling on the entries of one leaf page, whatever the hint.
pub const MAX_LEAF_PAGE: u32 = 1024;

// Reads, but procedures: their parameters are maps and lists, which a query string cannot carry.
service_core_rs::service_method!(summary::PartSummariesRequest => summary::PartSummariesResponse, summary::PartSummariesError, procedure("org.townframe.bigsync.rpc.partSummaries"));
service_core_rs::service_method!(bucket::GetChangedBucketsRequest => bucket::GetChangedBucketsResponse, bucket::BucketsError, procedure("org.townframe.bigsync.rpc.changedBuckets"));
service_core_rs::service_method!(bucket::LeafBucketsRequest => bucket::LeafBucketsResponse, bucket::BucketsError, procedure("org.townframe.bigsync.rpc.leafBuckets"));

service_core_rs::declare_service_protocol! {
    pub enum SyncRpcProtocol => SyncRpcMessage {
        unary {
            PartSummaries(summary::PartSummariesRequest),
            ChangedBuckets(bucket::GetChangedBucketsRequest),
            LeafBuckets(bucket::LeafBucketsRequest)
        }
        stream {}
    }
}
