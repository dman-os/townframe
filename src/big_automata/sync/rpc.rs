//! The calls the per-peer machine makes besides the replay session: part summaries, bucket
//! listing and bucket leaves. The replay methods are served by `ReplayProtocol`; the three here
//! are the sibling [`SyncRpcProtocol`](big_automata_rpc_core::sync_rpc::SyncRpcProtocol), answered by [`responder::RpcResponder`] and bound onto
//! the service stack by `big_automata_rpc`.
//!
//! # Laws
//!
//! 1. **Answers are per principal, and refusal looks like absence.** Every answer is read for
//!    the asking peer from `PartStoreServe`: a part it may not read and a part the store does
//!    not know answer alike, so no answer confirms that a part exists.
//! 2. **One snapshot per answer.** Access is decided and rows are read under one snapshot, so a
//!    grant or revocation never lands between deciding and reading: each answer is exactly one
//!    store call.
//! 3. **Summaries are per part.** The answer holds a `PartSummary` for each readable part
//!    asked and nothing for the rest. A request naming more than [`MAX_SUMMARY_PARTS`] parts is
//!    refused whole with `TooManyParts { cap }`, before the store is read; the asker chunks
//!    (PartLifecycle law 4). A request at the cap is answered.
//! 4. **Bucket listing** returns the part's non-empty buckets from `offset` through `to_level`,
//!    in bucket order, changed after `since`, `limit_hint` of them (at most
//!    [`MAX_LIST_BUCKETS`]) plus the remaining siblings of the last; a part the asker may not
//!    read answers `UnknownPart`, at any limit.
//! 5. **Leaves** return, per asked bucket, its member entries (live with their fingerprint under
//!    the request's seed, dead without) after `after`, at most the limit (the hint, at least 1
//!    and at most the responder's cap, which is at most [`MAX_LEAF_PAGE`]; a hint above the
//!    cap is capped, not refused), and at most [`LEAF_PAGE_BYTE_BUDGET`](crate::part_store::LEAF_PAGE_BYTE_BUDGET) encoded bytes of
//!    entries (each costing [`LeafEntry::wire_bytes`](crate::part_store::LeafEntry::wire_bytes) of its key's width), whichever
//!    ends the page first; a page always carries its first entry, however wide, and a page that
//!    stops for bytes stops before the entry that did not fit, never past it. Each page echoes
//!    the `after` it answers and carries `next_after` exactly when the bucket has more (the walk
//!    drops a redelivered page by the echo). A bucket unchanged past `since` answers an empty
//!    page. A page is empty only when the bucket is finished: a page with no entries reads as
//!    done, so a budget that could empty one would strand the rest.
//!    A request naming more than [`MAX_LEAF_BUCKETS`] buckets is refused whole with
//!    `TooManyBuckets { cap }` before the store is read, and the asker never sends one.
//!    A request that is malformed whatever the store holds (a bucket id beyond the deepest level
//!    or not canonical, an `after` that is not in its bucket, a listing offset beyond the deepest
//!    level) is refused whole as `Invalid` before the store is read, which discloses nothing
//!    about any part.
//! 6. **Binding.** The three methods are a sibling protocol of `ReplayProtocol` on the same
//!    service stack and connection, so the replay protocol's spec and conformance stay as
//!    they are. The wire types are the store's (`PartSummary`, `BucketSummary`, leaf entries);
//!    the replay methods of [`BigSyncRpcClient`] delegate to the replay protocol's calls.
//!
//! # Testing
//!
//! Law tests against `NamespacedMemoryStore` in [`responder`]'s tests, a differential proptest of the
//! responder against the part oracle over random stores, grants and requests, and one end to
//! end test per binding in `big_automata_rpc`.

use big_automata_rpc_core::sync_rpc::bucket;
use big_automata_rpc_core::sync_rpc::summary;
use serde::Deserialize;
use serde::Serialize;
use utils_rs::prelude::displaydoc;

#[cfg(any(test, feature = "test-support"))]
pub mod in_process;
pub mod responder;

/// What the per-peer machine's driver calls on a peer: the three calls of [`SyncRpcProtocol`](big_automata_rpc_core::sync_rpc::SyncRpcProtocol)
/// and the three of the replay protocol.
pub trait BigSyncRpcClient {
    fn part_summaries(
        &self,
        req: summary::PartSummariesRequest,
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<summary::PartSummariesResponse, summary::PartSummariesError>,
        >,
    >;

    fn update_replay_session(
        &self,
        req: big_automata_rpc_core::replay::UpdateSession,
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<
                big_automata_rpc_core::replay::SessionUpdated,
                big_automata_rpc_core::replay::SessionError,
            >,
        >,
    >;

    fn page_replay_session(
        &self,
        req: big_automata_rpc_core::replay::PageSession,
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<
                big_automata_rpc_core::replay::SessionPage,
                big_automata_rpc_core::replay::SessionError,
            >,
        >,
    >;

    fn close_replay_session(
        &self,
        req: big_automata_rpc_core::replay::CloseSession,
    ) -> impl Future<Output = BigSyncRpcResult<Result<(), big_automata_rpc_core::replay::SessionError>>>;

    fn get_changed_buckets(
        &self,
        req: bucket::GetChangedBucketsRequest,
    ) -> impl Future<
        Output = BigSyncRpcResult<Result<bucket::GetChangedBucketsResponse, bucket::BucketsError>>,
    >;

    /// A page per asked bucket, at most the responder's cap of entries each: a hint above the
    /// cap is capped, so a walk follows `next_after` until a page finishes its bucket.
    fn leaf_buckets(
        &self,
        req: bucket::LeafBucketsRequest,
    ) -> impl Future<Output = BigSyncRpcResult<Result<bucket::LeafBucketsResponse, bucket::BucketsError>>>;
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error, displaydoc::Display,
)]
pub enum RpcError {
    /// TransportError {0}
    TransportError(String),
    /// InvalidRequest {0}
    InvalidRequest(String),
    /// Unauthorized
    Unauthorized,
    /// UnknownSubscription
    UnknownSubscription,
    /// SubscriptionLimit
    SubscriptionLimit,
    /// Internal
    Internal,
}

pub type BigSyncRpcResult<T> = Result<T, RpcError>;
