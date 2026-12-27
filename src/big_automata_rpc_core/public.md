# Public API of `big_automata_rpc_core`

Written by `cargo x guardrails api --package big_automata_rpc_core --bless`.

External crates in signatures: `serde_json`, `siphasher`.

## Methods

```rust
// Errors: TooManyParts
procedure org.townframe.bigsync.rpc.partSummaries(PartSummariesRequest) -> PartSummariesResponse; // unstable

// Errors: UnknownPart, TooManyBuckets, Invalid
procedure org.townframe.bigsync.rpc.changedBuckets(GetChangedBucketsRequest) -> GetChangedBucketsResponse; // unstable
procedure org.townframe.bigsync.rpc.leafBuckets(LeafBucketsRequest) -> LeafBucketsResponse; // unstable

// Errors: UnknownSession, UnknownTarget, Limit, Invalid
procedure org.townframe.bigsync.replay.closeSession(CloseSession) -> (); // unstable
procedure org.townframe.bigsync.replay.pageSession(PageSession) -> SessionPage; // unstable
procedure org.townframe.bigsync.replay.updateSession(UpdateSession) -> SessionUpdated; // unstable

struct BucketSummary {
    changed_at: u64,
    dead_fp: u64,
    id: u32,
    len: u32,
    live_count: u32,
    live_fp: u64,
}

struct CloseSession {
    namespace: Namespace,
    session_id: String,
}

struct Cursor {
    key?: Option<LogKey>,
    rev: u64,
}

type FingerprintSeed = [u8; 16];

struct GetChangedBucketsRequest {
    limit_hint: u32,
    namespace: Namespace,
    offset: u32,
    part_key: String,
    since: u64,
    to_level: u8,
}

struct GetChangedBucketsResponse {
    buckets: Vec<BucketSummary>,
}

struct LeafBucketRequest {
    after?: Option<String>,
    buck_id: u32,
}

struct LeafBucketsRequest {
    buckets: Vec<LeafBucketRequest>,
    limit_hint?: Option<u32>,
    namespace: Namespace,
    part_key: String,
    seed: FingerprintSeed,
    since: u64,
}

struct LeafBucketsResponse {
    pages: unknown,
}

struct LogKey {
    Member?: { obj: String, part: String },
}

type Namespace = String;

struct PageEvent {
    Changed?: { obj_key: String, payload: unknown, rev: u64, targets: Vec<u32> },
    Removed?: { obj_key: String, rev: u64, target: u32 },
}

struct PageSession {
    hold_ms: u32,
    limit: u32,
    linger_ms?: Option<u32>,
    namespace: Namespace,
    session_id: String,
    targets: Vec<TargetCursor>,
}

struct PartSummariesRequest {
    namespace: Namespace,
    parts: unknown,
}

struct PartSummariesResponse {
    summaries: unknown,
}

struct Route {
    Object?: { obj_key: String },
    Part?: { part_key: String },
}

struct SessionPage {
    events: Vec<PageEvent>,
    verdicts: Vec<TargetVerdict>,
}

struct SessionUpdated {
    refused: Vec<u32>,
    seq: u64,
}

struct TargetAddition {
    route: Route,
    target: u32,
}

struct TargetCursor {
    cursor: Cursor,
    target: u32,
}

struct TargetGeneration {
    generation: String,
    target: u32,
}

struct TargetVerdict {
    target: u32,
    verdict: Verdict,
}

struct UpdateSession {
    additions: Vec<TargetAddition>,
    generations: Vec<TargetGeneration>,
    namespace: Namespace,
    removals: Vec<u32>,
    seq: u64,
    session_id: String,
}

struct Verdict {
    drained?: bool,
    kind: "events" | "refused" | "generationChanged",
    resume?: Cursor,
}
```

## big_automata_rpc_core

```rust
pub use ids::ObjKey;
pub use ids::PartKey;
pub use ids::PeerKey;

#[derive(
    Debug,
    Clone,
    Copy,
    Hash,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize
)]
pub struct BuckId(_);
impl BuckId {
    pub const ROOT: Self = _;
    pub const ARITY: u16 = 16;
    pub const BITS_PER_LEVEL: u8 = _;
    pub const MAX_LEVEL: u8 = _;
    pub const fn new(level: u8, index: u16) -> Self;
    pub const fn level(&self) -> u8;
    pub const fn index(&self) -> u16;
    pub const fn parent(&self) -> Self;
    pub const fn to_level(&self, level: u8) -> Self;
    pub fn deepest_from_obj_key(obj_key: &ObjKey) -> Self;
    pub fn leaf_cmp(a: &ObjKey, b: &ObjKey) -> std::cmp::Ordering;
    pub fn from_obj_key(level: BuckLevel, obj_key: &ObjKey) -> Self;
    pub fn increment(&self) -> Self;
}

pub type BuckLevel = u8;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ByteKey {
    Inline { len: u8, buf: [u8; 32] },
    Heap(Arc<[u8]>),
}
impl ByteKey {
    pub fn new(bytes: &[u8]) -> Self;
    pub fn as_bytes(&self) -> &[u8];
    pub fn into_bytes(self) -> Arc<[u8]>;
}
#[cfg(feature = "automerge")]
impl autosurgeon::Hydrate for ByteKey;
#[cfg(feature = "automerge")]
impl autosurgeon::Reconcile for ByteKey;
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for ByteKey;
impl Serialize for ByteKey;
impl std::fmt::Debug for ByteKey;
impl std::fmt::Display for ByteKey;
impl std::str::FromStr for ByteKey;
impl<'de> serde::Deserialize<'de> for ByteKey;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Cursor<K> {
    pub rev: Rev,
    pub key: Option<K>,
}
impl<K: Ord> Cursor<K> {
    pub fn precedes(&self, rev: Rev, key: &K) -> bool;
}
impl<K> Cursor<K> {
    pub const fn whole(rev: Rev) -> Self;
    pub const fn within(rev: Rev, key: K) -> Self;
    pub fn settled_rev(&self) -> Rev;
    pub fn is_past(&self, rev: Rev) -> bool;
}
impl<K: Ord> Ord for Cursor<K>;
impl<K: Ord> PartialOrd for Cursor<K>;
impl<K> Default for Cursor<K>;

#[derive(Debug, thiserror::Error, displaydoc::Display)]
pub struct DecodeError;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum LogKey {
    Member { obj: ObjKey, part: PartKey },
}

pub type Map<K, V> = std::collections::HashMap<
    K,
    V,
    std::hash::BuildHasherDefault<std::collections::hash_map::DefaultHasher>,
>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Namespace(_);
impl Namespace {
    pub fn parse(text: &str) -> Result<Self, InvalidNsid>;
    pub fn literal(text: &str) -> Self;
    pub fn as_str(&self) -> &str;
}
impl std::fmt::Display for Namespace;
impl std::str::FromStr for Namespace;

pub type Rev = u64;
```

## big_automata_rpc_core::bucket_summary

```rust
pub const BUCKET_DEAD_FP_SEED: FingerprintSeed = _;
pub const BUCKET_LIVE_FP_SEED: FingerprintSeed = _;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketFingerprint(_);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketMemberKind {
    Absent,
    Live(PayloadDigest),
    Dead,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketSummary {
    pub id: BuckId,
    pub len: u32,
    pub live_count: u32,
    pub live_fp: BucketFingerprint,
    pub dead_fp: BucketFingerprint,
    pub changed_at: Rev,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct BucketSummaryRaw {
    pub changed_at: Rev,
    pub live_count: u32,
    pub dead_count: u32,
    pub live_fp: u64,
    pub dead_fp: u64,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BucketSummaryState { /* private fields */ }
impl BucketSummaryState {
    pub fn raw(&self) -> BucketSummaryRaw;
    pub fn apply_transition(
        &mut self,
        buck_id: BuckId,
        obj_id: ObjKey,
        cursor: Rev,
        old: BucketMemberKind,
        new: BucketMemberKind,
    );
    pub fn summary(&self, id: BuckId) -> BucketSummary;
    pub const fn changed_at(&self) -> Rev;
}
impl From<BucketSummaryRaw> for BucketSummaryState;
```

## big_automata_rpc_core::fingerprint

```rust
pub struct Fingerprint<T> { /* private fields */ }
impl<T: core::hash::Hash> Fingerprint<T> {
    pub fn new(seed: &FingerprintSeed, value: &T) -> Self;
}
impl<T> Fingerprint<T> {
    pub const fn from_u64(hash: u64) -> Self;
    pub const fn as_u64(&self) -> u64;
}
#[cfg(feature = "schemars")]
impl<T> schemars::JsonSchema for Fingerprint<T>;
impl<'de, T> serde::Deserialize<'de> for Fingerprint<T>;
impl<T> Clone for Fingerprint<T>;
impl<T> Copy for Fingerprint<T>;
impl<T> Eq for Fingerprint<T>;
impl<T> Ord for Fingerprint<T>;
impl<T> PartialEq for Fingerprint<T>;
impl<T> PartialOrd for Fingerprint<T>;
impl<T> core::fmt::Debug for Fingerprint<T>;
impl<T> core::fmt::Display for Fingerprint<T>;
impl<T> core::hash::Hash for Fingerprint<T>;
impl<T> serde::Serialize for Fingerprint<T>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FingerprintSeed { /* private fields */ }
impl FingerprintSeed {
    pub const fn new(key0: u64, key1: u64) -> Self;
    pub const fn key0(&self) -> u64;
    pub const fn key1(&self) -> u64;
    pub fn hasher(&self) -> SipHasher24;
}
#[cfg(feature = "schemars")]
impl schemars::JsonSchema for FingerprintSeed;
impl serde::Serialize for FingerprintSeed;
impl<'de> serde::Deserialize<'de> for FingerprintSeed;
```

## big_automata_rpc_core::part

```rust
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
)]
pub struct Generation(pub Uuid);
impl Generation {
    pub fn from_random_bytes(bytes: [u8; 16]) -> Self;
}
impl std::fmt::Display for Generation;

pub type ObjPayload = serde_json::Value;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartDirtyCount {
    pub member_changes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartSummary {
    pub generation: Generation,
    pub latest_cursor: Rev,
    pub member_count: u64,
    pub deepest_bucket_level: BuckLevel,
    pub dirty: PartDirtyCount,
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize
)]
pub struct PayloadDigest(pub [u8; 32]);
impl PayloadDigest {
    pub fn of(payload: &ObjPayload) -> Res<Self>;
}
```

## big_automata_rpc_core::replay

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CloseSession {
    pub namespace: Namespace,
    pub session_id: SessionId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PageEvent {
    Changed { rev: Rev, obj_key: ObjKey, targets: Vec<TargetId>, payload: ObjPayload },
    Removed { rev: Rev, obj_key: ObjKey, target: TargetId },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageSession {
    pub namespace: Namespace,
    pub session_id: SessionId,
    pub targets: Vec<TargetCursor>,
    pub limit: u32,
    pub hold_ms: u32,
    pub linger_ms: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Route {
    Part { part_key: PartKey },
    Object { obj_key: ObjKey },
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    thiserror::Error,
    displaydoc::Display,
)]
pub enum SessionError {
    UnknownSession,
    UnknownTarget { target: TargetId },
    Limit,
    Invalid(String),
    Context(method_core::ContextError),
}

pub type SessionId = Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionPage {
    pub events: Vec<PageEvent>,
    pub verdicts: Vec<TargetVerdict>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionUpdated {
    pub seq: UpdateSeq,
    pub refused: Vec<TargetId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetAddition {
    pub target: TargetId,
    pub route: Route,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetCursor {
    pub target: TargetId,
    pub cursor: Cursor<LogKey>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetGeneration {
    pub target: TargetId,
    pub generation: Generation,
}

pub type TargetId = u32;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetVerdict {
    pub target: TargetId,
    pub verdict: Verdict,
}

pub type UpdateSeq = u64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpdateSession {
    pub namespace: Namespace,
    pub session_id: SessionId,
    pub seq: UpdateSeq,
    pub additions: Vec<TargetAddition>,
    pub generations: Vec<TargetGeneration>,
    pub removals: Vec<TargetId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Verdict {
    Events { resume: Cursor<LogKey>, drained: bool },
    Refused,
    GenerationChanged,
}
```

## big_automata_rpc_core::sync_rpc

```rust
pub const MAX_LEAF_BUCKETS: usize = 64;
pub const MAX_LEAF_PAGE: u32 = 1024;
pub const MAX_LIST_BUCKETS: u32 = 1024;
pub const MAX_SUMMARY_PARTS: usize = 64;
```

## big_automata_rpc_core::sync_rpc::bucket

```rust
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    thiserror::Error,
    displaydoc::Display,
)]
pub enum BucketsError {
    UnknownPart,
    TooManyBuckets { cap: usize },
    Invalid(String),
    Context(method_core::ContextError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetChangedBucketsRequest {
    pub namespace: Namespace,
    pub part_key: PartKey,
    pub offset: BuckId,
    pub to_level: BuckLevel,
    pub since: Rev,
    pub limit_hint: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetChangedBucketsResponse {
    pub buckets: Vec<BucketSummary>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeafBucketsResponse {
    pub pages: Map<BuckId, LeafBucketPage>,
}

impl BucketObjPageEntry {
    pub fn fingerprint(
        seed: &FingerprintSeed,
        obj_key: &ObjKey,
        digest: PayloadDigest,
    ) -> Fingerprint<(&'static str, ObjKey, PayloadDigest)>;
}
```

## big_automata_rpc_core::sync_rpc::summary

```rust
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    thiserror::Error,
    displaydoc::Display,
)]
pub enum PartSummariesError {
    TooManyParts { cap: usize },
    Context(method_core::ContextError),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartSummariesRequest {
    pub namespace: Namespace,
    pub parts: Map<PartKey, Rev>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartSummariesResponse {
    pub summaries: Map<PartKey, PartSummary>,
}
```
