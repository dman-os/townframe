# Public API of `big_automata`

Written by `cargo x guardrails api --package big_automata --bless`.

External crates in signatures: `async_channel`, `futures`, `serde_json`, `tokio`, `web_time`.

## big_automata

```rust
#[derive(Default, Debug, Clone, Copy)]
pub enum AllowedStrat {
    Cursor,
    CursorAndBucket,
}
```

## big_automata::bench

`#[cfg(any(test, feature = "test-support"))]`

```rust
#[derive(Debug, Clone, Copy)]
pub struct SyncReport {
    pub objects: usize,
    pub rtt: Duration,
    pub elapsed: Duration,
    pub wall: Duration,
    pub calls: u64,
    pub rounds: u64,
    pub bytes_up: u64,
    pub bytes_down: u64,
    pub allocations: u64,
    pub alloc_bytes: u64,
}
impl SyncReport {
    pub fn record_lines(&self, bench: &str) -> Vec<String>;
}

pub async fn sync_once(
    objects: usize,
    rtt: Duration,
    config: impl FnOnce(&mut DriverConfig),
    clock: Clock,
) -> SyncReport;
pub fn record_line(
    name: &str,
    metric: &str,
    unit: &str,
    value: f64,
    params: &[(&str, String)],
) -> String;
```

## big_automata::driver

```rust
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub local: PeerKey,
    pub peer: PeerKey,
    pub namespace: Namespace,
    pub backend: String,
    pub window: usize,
    pub max_tracked: usize,
    pub fetch_cap: usize,
    pub strat: AllowedStrat,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub live_linger: Option<Duration>,
    pub rng: Rng,
}
impl DriverConfig {
    pub fn new(
        local: PeerKey,
        peer: PeerKey,
        namespace: Namespace,
        backend: impl Into<String>,
        rng: Rng,
    ) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fact {
    Unsynced,
    Synced,
    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactEvent {
    pub peer: PeerKey,
    pub part: PartKey,
    pub fact: Fact,
}

pub struct FactStream { /* private fields */ }
impl FactStream {
    pub async fn next(&mut self) -> FactEvent;
}

#[derive(Clone, Default)]
pub struct Facts { /* private fields */ }
impl Facts {
    pub fn new() -> Self;
    pub fn synced(&self, peer: &PeerKey, part: &PartKey) -> Option<bool>;
    pub fn subscribe(&self) -> FactStream;
    pub async fn wait_for_full_sync(
        &self,
        pairs: impl IntoIterator<Item = (PeerKey, PartKey)>,
    ) -> Result<(), Removed>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjJob {
    pub obj: ObjKey,
    pub add: Vec<PartKey>,
    pub remove: Vec<PartKey>,
    pub payload: Option<ObjPayload>,
}

pub trait PeerCursors {
    fn read(
        &self,
        local: &PeerKey,
        peer: &PeerKey,
        backend: &str,
        parts: &[PartKey],
    ) -> impl Future<Output = Res<Vec<Option<PeerCursor>>>>;
    fn write(
        &self,
        local: &PeerKey,
        peer: &PeerKey,
        backend: &str,
        writes: &[(PartKey, PeerCursor)],
    ) -> impl Future<Output = Res<()>>;
}

pub struct PeerDriver<C> { /* private fields */ }
impl<C> PeerDriver<C>
where
    C: BigSyncRpcClient,
{
    pub fn start<B, K, S>(
        config: DriverConfig,
        clock: Clock,
        facts: Facts,
        backend: B,
        cursors: K,
        local: S,
    ) -> (Self, impl Future<Output = ()> + use<C, B, K, S>)
    where
        B: SyncBackend,
        K: PeerCursors,
        S: PartStoreRead;
    pub async fn update_routes(&self, update: RouteUpdate);
    pub fn connect(&self, client: C);
    pub fn disconnect(&self);
}
impl<C> Clone for PeerDriver<C>;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct Removed {
    pub peer: PeerKey,
    pub part: PartKey,
}

#[derive(Debug, Clone, Default)]
pub struct RouteUpdate {
    pub added_parts: Vec<PartKey>,
    pub removed_parts: Vec<PartKey>,
    pub added_objects: Vec<ObjKey>,
    pub removed_objects: Vec<ObjKey>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settle {
    Done,
    Fetch,
}

pub trait SyncBackend {
    fn record(&self, job: ObjJob) -> impl Future<Output = Res<Settle>>;
    fn fetch(&self, job: ObjJob) -> impl Future<Output = Res<()>>;
}
```

## big_automata::driver::backend_laws

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub trait BackendRig {
    type Backend: SyncBackend;
    type Stamp: PartialEq + std::fmt::Debug;
    const DOWNLOADS: bool;
    fn fresh(&self) -> Self::Backend;
    fn peer_holds(
        &self,
        backend: &Self::Backend,
        obj: &ObjKey,
        payload: Option<&ObjPayload>,
    ) -> impl Future<Output = Res<()>>;
    fn member_added(
        &self,
        backend: &Self::Backend,
        obj: &ObjKey,
        part: &PartKey,
    ) -> impl Future<Output = Res<()>>;
    fn member_removed(
        &self,
        backend: &Self::Backend,
        obj: &ObjKey,
        part: &PartKey,
    ) -> impl Future<Output = Res<()>>;
    fn observe(
        &self,
        backend: &Self::Backend,
        obj: &ObjKey,
    ) -> impl Future<Output = Res<Option<ObjState>>>;
    fn stamp(&self, backend: &Self::Backend) -> impl Future<Output = Res<Self::Stamp>>;
    fn fail_next_write(&self, backend: &Self::Backend);
    fn payload(value: u8) -> ObjPayload;
    fn concurrent_payloads(&self) -> (ObjPayload, ObjPayload);
}

pub async fn sync_backend_laws<R: BackendRig>(rig: &R) -> Res<()>;
```

## big_automata::driver::memory

`#[cfg(any(test, feature = "test-support"))]`

```rust
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Failing {
    Reads,
    Writes,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LwwPayload {
    pub value: serde_json::Value,
    pub written_at: u64,
    pub writer_id: PeerKey,
}
impl LwwPayload {
    pub fn into_payload(self) -> ObjPayload;
    pub fn at(value: u8) -> ObjPayload;
    pub fn set(payloads: &[(u8, u8)]) -> PartWrite;
    pub fn wins(incoming: &ObjPayload, held: &ObjPayload) -> bool;
}

pub struct MemoryBackend { /* private fields */ }
impl MemoryBackend {
    pub fn new(local: NamespacedMemoryStore, source: NamespacedMemoryStore) -> Self;
    pub fn hinted(local: NamespacedMemoryStore) -> Self;
    pub fn sibling(&self, source: NamespacedMemoryStore) -> Self;
    pub fn local(&self) -> &NamespacedMemoryStore;
    pub fn source(&self) -> Option<&NamespacedMemoryStore>;
    pub fn fail_next_write(&self);
    pub async fn member_added(&self, obj: &ObjKey, part: &PartKey) -> Res<()>;
    pub async fn member_removed(&self, obj: &ObjKey, part: &PartKey) -> Res<()>;
}
impl SyncBackend for MemoryBackend;

#[derive(Clone, Default)]
pub struct MemoryPeerCursors { /* private fields */ }
impl MemoryPeerCursors {
    pub fn written(&self) -> Vec<(PartKey, PeerCursor)>;
    pub fn get(
        &self,
        local: &PeerKey,
        peer: &PeerKey,
        backend: &str,
        part: &PartKey,
    ) -> Option<PeerCursor>;
    pub fn fail(&self, failing: Failing);
}
impl PeerCursors for MemoryPeerCursors;
```

## big_automata::driver::table_laws

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub async fn peer_cursor_table_laws<K: PeerCursors>(table: &K) -> Res<()>;
```

## big_automata::durable_outbox

```rust
pub use driver::DriverConfig;
pub use driver::OutboxBackend;
pub use driver::OutboxHandle;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Advert {
    pub provider: PeerKey,
    pub priority: Priority,
    pub identity: ByteKey,
    pub version: Version,
}
impl Advert {
    pub fn new(
        provider: PeerKey,
        priority: Priority,
        identity: ByteKey,
        version: Version,
    ) -> Self;
}

pub type CallId = TaskId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Fetch { call: CallId, job: Job },
    Cancel { call: CallId },
    Land { obj: ObjKey, version: Version },
    Refuse { obj: ObjKey, version: Version, provider: PeerKey },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub max_fetches: usize,
    pub max_in_flight: usize,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub aging: Duration,
}
impl Default for Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    Fetched(Fetched),
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fetched {
    Durable,
    Landed { deleted: bool },
    Refused,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Job {
    pub obj: ObjKey,
    pub version: Version,
    pub identity: ByteKey,
    pub provider: PeerKey,
}

#[derive(Debug)]
pub struct Outbox { /* private fields */ }
impl Outbox {
    pub fn new(config: Config) -> Self;
    pub fn rows(&mut self, rows: impl IntoIterator<Item = (ObjKey, Option<Want>)>);
    pub fn peer_connected(&mut self, peer: PeerKey);
    pub fn peer_disconnected(&mut self, peer: &PeerKey);
    pub fn fetch_ended(&mut self, now: Instant, call: CallId, ended: Ended);
    pub fn landed(&mut self, obj: &ObjKey, version: Version, deleted: bool);
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command>);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn version_of(&self, obj: &ObjKey) -> Option<Version>;
    pub fn fetching(&self) -> usize;
    pub fn landings(&self) -> usize;
    pub fn rounds_of(&self, obj: &ObjKey) -> Option<u32>;
    pub fn phase_of(&self, obj: &ObjKey) -> Option<Phase>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Ready,
    Backoff,
    Parked,
    Draining,
    Fetching(CallId),
    Landing,
    Stale,
}

pub type Priority = u8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorded {
    Created,
    Superseded,
    Updated,
    Unchanged,
}

pub type Version = u64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Want {
    pub version: Version,
    pub queued_at: u64,
    pub priority: Priority,
    pub identity: ByteKey,
    pub providers: BTreeSet<PeerKey>,
}
impl Want {
    pub fn encode(&self) -> Vec<u8>;
    pub fn record(
        old: Option<&Want>,
        advert: Advert,
        now_ms: u64,
    ) -> Option<(Want, Recorded)>;
    pub fn decode(row: &[u8]) -> Self;
}

#[derive(Clone)]
pub struct WantsTable<S> { /* private fields */ }
impl<S> WantsTable<S>
where
    S: OkvStore<Key = Vec<u8>, Value = Vec<u8>>,
{
    pub fn new(store: S) -> Self;
    pub fn store(&self) -> &S;
    pub async fn record(
        &self,
        tx: &mut S::Tx,
        obj: &ObjKey,
        advert: Advert,
        now_ms: u64,
    ) -> Res<Recorded>;
    pub async fn get(&self, tx: &mut S::Tx, obj: &ObjKey) -> Res<Option<Want>>;
    pub async fn withdraw(&self, tx: &mut S::Tx, obj: &ObjKey) -> Res<bool>;
    pub async fn drop_provider(
        &self,
        tx: &mut S::Tx,
        obj: &ObjKey,
        version: Version,
        peer: &PeerKey,
    ) -> Res<bool>;
    pub async fn land(
        &self,
        tx: &mut S::Tx,
        obj: &ObjKey,
        version: Version,
    ) -> Res<bool>;
}
```

## big_automata::durable_outbox::driver

```rust
#[derive(Debug, Clone)]
pub struct DriverConfig {
    pub outbox: Config,
    pub consumer: String,
    pub page_entries: NonZeroUsize,
    pub prune_every: Rev,
}
impl DriverConfig {
    pub fn new(consumer: impl Into<String>) -> Self;
}

pub trait OutboxBackend {
    fn fetch(&self, job: &Job) -> impl Future<Output = Res<Fetched>>;
    fn land(&self, obj: &ObjKey, version: Version) -> impl Future<Output = Res<bool>>;
    fn refuse(
        &self,
        obj: &ObjKey,
        version: Version,
        provider: &PeerKey,
    ) -> impl Future<Output = Res<bool>>;
}

#[derive(Clone)]
pub struct OutboxHandle { /* private fields */ }
impl OutboxHandle {
    pub fn start<S, B>(
        config: DriverConfig,
        clock: Clock,
        store: S,
        backend: B,
    ) -> (Self, impl Future<Output = ()> + use<S, B>)
    where
        S: OkvStore<Key = Vec<u8>, Value = Vec<u8>> + Clone + Sync + 'static,
        B: OutboxBackend;
    pub fn peer_connected(&self, peer: PeerKey);
    pub fn peer_disconnected(&self, peer: PeerKey);
}
```

## big_automata::kit

```rust
pub type Clock = std::sync::Arc<dyn Fn() -> Instant + Send + Sync>;

pub type Instant = web_time::Instant;

#[derive(Clone)]
pub struct Rng(_);
impl Rng {
    pub fn new(fill: impl Fn(&mut [u8]) + Send + Sync + 'static) -> Self;
    pub fn os() -> Self;
    pub fn fill(&self, buf: &mut [u8]);
    pub fn bytes<const N: usize>(&self) -> [u8; N];
    pub fn u64(&self) -> u64;
    pub fn u128(&self) -> u128;
}
impl std::fmt::Debug for Rng;
```

## big_automata::kit::calls

```rust
pub struct Aborts<Id>(_);
impl<Id: Ord> Aborts<Id> {
    pub fn track<F: Future>(
        &mut self,
        id: Id,
        call: F,
        cancelled: F::Output,
    ) -> impl Future<Output = F::Output> + use<Id, F>;
    pub fn cancel(&self, id: &Id);
    pub fn finish(&mut self, id: &Id);
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}
impl<Id> Default for Aborts<Id>;

#[derive(Debug)]
pub enum Event<I, O, X> {
    Done(O),
    Input(Option<I>),
    Extra(X),
    Timer,
}

pub struct Pool<F>(_);
impl<F: Future> Pool<F> {
    pub fn extend(&mut self, calls: impl IntoIterator<Item = F>);
    pub fn clear(&mut self);
    pub async fn next(&mut self) -> F::Output;
    pub async fn drive<T>(
        &mut self,
        work: impl Future<Output = T>,
    ) -> (T, Vec<F::Output>);
    pub async fn wait<I, X>(
        &mut self,
        inputs: &async_channel::Receiver<I>,
        extra: impl Future<Output = X>,
        now: Instant,
        due: Option<Instant>,
    ) -> Event<I, F::Output, X>;
}
impl<F> Default for Pool<F>;
```

## big_automata::kit::calls::turn

`#[cfg(any(test, feature = "test-support"))]`

```rust
#[derive(Clone)]
pub struct OneTurn(_);
impl OneTurn {
    pub async fn hold<T>(&self, polls: usize, work: impl Future<Output = T>) -> T;
    pub async fn take<T>(&self, work: impl Future<Output = T>) -> T;
    pub fn is_held(&self) -> bool;
}
impl Default for OneTurn;
```

## big_automata::kit::scheduler

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SchedulerCounts {
    pub live: usize,
    pub delayed: usize,
    pub spawn_queue: usize,
    pub stop_queue: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stopped {
    pub retry: Retry,
    pub running: bool,
}

pub type TaskId = u64;

impl<Seed> Scheduler<Seed> {
    pub fn set_max_backoff(&mut self, max_backoff: Duration);
    pub fn counts(&self) -> SchedulerCounts;
    pub fn queue(&mut self, now: Instant, seed: Seed) -> TaskId;
    pub fn complete(&mut self, id: TaskId) -> Option<Retry>;
    pub fn stop(&mut self, id: TaskId) -> Option<Stopped>;
    pub fn retry(
        &mut self,
        id: TaskId,
        seed: Seed,
        min_delay: Duration,
        now: Instant,
    ) -> Option<TaskId>;
    pub fn next_due(&self) -> Option<Instant>;
    pub fn tick(&mut self, now: Instant);
    pub fn drain_spawn_queue(&mut self) -> std::vec::Drain<'_, TaskSeed<Seed>>;
    pub fn requeue_spawned(&mut self, tasks: impl IntoIterator<Item = TaskSeed<Seed>>);
    pub fn drain_stop_queue(&mut self) -> std::vec::Drain<'_, TaskId>;
    pub fn retry_of(&self, id: TaskId) -> Option<Retry>;
}
impl<Seed> Default for Scheduler<Seed>;
```

## big_automata::kit::scheduler::keyed

```rust
#[derive(Debug)]
pub struct KeyedScheduler<Key, Seed> { /* private fields */ }
impl<Key, Seed> KeyedScheduler<Key, Seed>
where
    Key: Ord + Clone,
    Seed: Clone,
{
    pub fn set_max_backoff(&mut self, max_backoff: Duration);
    pub fn replace(&mut self, now: Instant, key: Key, seed: Seed) -> Option<TaskId>;
    pub fn replace_with(
        &mut self,
        now: Instant,
        key: Key,
        seed: Seed,
        merge: impl FnOnce(Seed, Seed) -> Seed,
    ) -> Option<TaskId>;
    pub fn cancel(&mut self, key: &Key) -> Option<TaskId>;
    pub fn stopped(&mut self, now: Instant, task: TaskId) -> Option<TaskId>;
    pub fn complete(&mut self, task: TaskId) -> Option<(Key, Seed)>;
    pub fn fail(
        &mut self,
        task: TaskId,
        min_delay: Duration,
        now: Instant,
    ) -> Option<TaskId>;
    pub fn park(&mut self, key: Key, seed: Seed);
    pub fn wake(&mut self, now: Instant, key: &Key) -> Option<TaskId>;
    pub fn active_task(&self, key: &Key) -> Option<TaskId>;
    pub fn stopping_task(&self, key: &Key) -> Option<TaskId>;
    pub fn stopping(&self) -> usize;
    pub fn is_parked(&self, key: &Key) -> bool;
    pub fn key_of(&self, task: TaskId) -> Option<&Key>;
    pub fn retry_of(&self, task: TaskId) -> Option<Retry>;
    pub fn counts(&self) -> SchedulerCounts;
    pub fn next_due(&self) -> Option<Instant>;
    pub fn tick(&mut self, now: Instant);
    pub fn drain_spawn_queue(&mut self) -> std::vec::Drain<'_, TaskSeed<Seed>>;
    pub fn drain_stop_queue(&mut self) -> std::vec::Drain<'_, TaskId>;
}
impl<Key, Seed> Default for KeyedScheduler<Key, Seed>;
```

## big_automata::kit::walk

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batch {
    pub max_jobs: usize,
    pub max_rows: usize,
}

pub type CallId = TaskId;

pub struct Cohorts<K: Ord + Clone> { /* private fields */ }
impl<K: Ord + Clone> Cohorts<K> {
    pub fn track(&mut self, key: K, at: Pos);
    pub fn untrack(&mut self, key: &K);
    pub fn settled(&mut self, key: &K, through: Pos);
    pub fn position(&self, key: &K) -> Option<Pos>;
    pub fn caught_up(&self, key: &K, head: Pos) -> bool;
    pub fn groups(&self) -> impl Iterator<Item = (Pos, &BTreeSet<K>)>;
    pub fn joinable(&self, issued: Pos) -> impl Iterator<Item = &K>;
}
impl<K: Ord + Clone> Default for Cohorts<K>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<K> {
    Read { call: CallId, after: Pos, limit: NonZeroUsize },
    Run { call: CallId, key: K, from: Pos, through: Pos },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    pub limit: NonZeroUsize,
    pub window: usize,
    pub max_jobs: usize,
    pub batch: Batch,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Done {
    pub rows: usize,
    pub more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<K> {
    pub through: Pos,
    pub jobs: Vec<K>,
}

pub type Pos = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    At(Pos),
    Head,
}

pub struct Walk<K: Ord + Clone> { /* private fields */ }
impl<K: Ord + Clone> Walk<K> {
    pub fn new(start: Start, config: Config) -> Self;
    pub fn head(&mut self, head: Pos);
    pub fn skip(&mut self, to: Pos);
    pub fn durable(&self) -> Pos;
    pub fn issued(&self) -> Pos;
    pub fn caught_up(&self) -> bool;
    pub fn page(&mut self, call: CallId, page: Page<K>);
    pub fn read_failed(&mut self, call: CallId, now: Instant);
    pub fn job_done(&mut self, call: CallId, done: Done);
    pub fn job_failed(&mut self, call: CallId, now: Instant);
    pub fn next_batch(&mut self) -> Option<WriteBatch<K>>;
    pub fn settled(&mut self, batch: WriteBatch<K>);
    pub fn batch_failed(&mut self, batch: WriteBatch<K>);
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<K>>);
    pub fn next_due(&self) -> Option<Instant>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteBatch<K> {
    pub jobs: Vec<Written<K>>,
    pub rows: usize,
    pub reaches: Option<Pos>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written<K> {
    pub key: K,
    pub through: Pos,
    pub more: bool,
}
```

## big_automata::kit::walk::contract

`#[cfg(any(test, feature = "test-support"))]`

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observed {
    pub items: Vec<Pos>,
    pub through: Pos,
    pub head: Pos,
}

pub trait Source {
    fn append(&mut self, count: usize) -> Vec<Pos>;
    fn head(&mut self) -> Pos;
    fn read(&mut self, after: Pos, limit: NonZeroUsize) -> Observed;
}

pub struct StrictFake { /* private fields */ }
impl StrictFake {
    pub fn new(seed: u64) -> Self;
    pub fn items(&self) -> &[Pos];
    pub fn head(&self) -> Pos;
    pub fn push(&mut self) -> Pos;
    pub fn waste(&mut self);
}
impl Source for StrictFake;

pub fn check(source: &mut impl Source, appends: &[usize], limits: &[NonZeroUsize]);
```

## big_automata::kit::watermark

```rust
impl<Key, StreamId, Cursor> WatermarkMachine<Key, StreamId, Cursor>
where
    StreamId: Eq + Hash + Ord + Clone,
    Cursor: Ord + Copy,
    Key: Ord + Clone,
{
    pub fn retire_stream(&mut self, sid: &StreamId);
    #[cfg(test)]
    pub fn pending_jobs_len(&self) -> usize;
    #[cfg(test)]
    pub fn watermark(&self, sid: &StreamId) -> Option<Cursor>;
    #[cfg(test)]
    pub fn owes(&self, key: &Key, cursor: &Cursor) -> bool;
    pub fn add_job(
        &mut self,
        key: Key,
        cursor: Cursor,
        sids: impl IntoIterator<Item = StreamId>,
    ) -> Set<StreamId>;
    pub fn is_settled(&self, sid: &StreamId) -> bool;
    pub fn settle_on_cursor(
        &mut self,
        key: &Key,
        cursor: &Cursor,
    ) -> Vec<(StreamId, Option<Cursor>)>;
    pub fn would_reach(
        &self,
        sid: &StreamId,
        settling: &[(Key, Cursor)],
    ) -> Option<Cursor>;
    pub fn release_stream(
        &mut self,
        key: &Key,
        sid: &StreamId,
        before_cursor: &Cursor,
    ) -> Option<Cursor>;
}
impl<Key, Cursor> Default for StreamState<Key, Cursor>;
impl<Key, StreamId, Cursor> Default for WatermarkMachine<Key, StreamId, Cursor>;
impl<Key> Default for CursorSlotState<Key>;
impl<StreamId, Cursor> Default for JobState<StreamId, Cursor>;
```

## big_automata::long_poll

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Linger {
    pub window: Duration,
    pub min_amount: u64,
}
impl Linger {
    pub const NONE: Self = _;
}

#[derive(Debug)]
pub struct LongPoll<K> { /* private fields */ }
impl<K: Ord + Clone> LongPoll<K> {
    pub fn new() -> Self;
    pub fn head(&self) -> Rev;
    pub fn parked(&self) -> usize;
    pub fn is_parked(&self, waiter: WaiterId) -> bool;
    pub fn touched(&self) -> u64;
    pub fn next_due(&self) -> Option<Instant>;
    pub fn due_of(&self, waiter: WaiterId) -> Option<Instant>;
    pub fn park(
        &mut self,
        now: Instant,
        waiter: WaiterId,
        request: Park<'_, K>,
        out: &mut Vec<Output>,
    );
    pub fn committed(
        &mut self,
        now: Instant,
        rev: Rev,
        changes: impl IntoIterator<Item = (K, u64)>,
        out: &mut Vec<Output>,
    );
    pub fn poked(
        &mut self,
        now: Instant,
        interests: impl IntoIterator<Item = K>,
        out: &mut Vec<Output>,
    );
    pub fn tick(&mut self, now: Instant, out: &mut Vec<Output>);
    pub fn cancelled(&mut self, waiter: WaiterId);
}
impl<K> Default for LongPoll<K>;

pub struct LongPollHub<K> { /* private fields */ }
impl<K: Ord + Clone> LongPollHub<K> {
    pub fn new(clock: Clock) -> Self;
    pub fn clock(&self) -> Clock;
    pub fn now(&self) -> Instant;
    pub fn committed(&self, rev: Rev, changes: impl IntoIterator<Item = (K, u64)>);
    pub fn poked(&self, interests: impl IntoIterator<Item = K>);
    pub fn park(
        &self,
        interests: &[K],
        after_rev: Rev,
        deadline: Instant,
        linger: Linger,
    ) -> Waiting<K>;
    pub fn parked(&self) -> usize;
    pub fn touched(&self) -> u64;
}
impl<K> Clone for LongPollHub<K>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Ready { through_rev: Rev },
    TimedOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Output {
    Lingering { waiter: WaiterId, until: Instant },
    Ready { waiter: WaiterId, through_rev: Rev },
    TimedOut { waiter: WaiterId },
}

#[derive(Debug, Clone, Copy)]
pub struct Park<'a, K> {
    pub interests: &'a [K],
    pub after_rev: Rev,
    pub deadline: Instant,
    pub linger: Linger,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct RuntimeTimer;
impl Timer for RuntimeTimer;

pub trait Timer {
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send + use<Self>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WaiterId(pub u64);

pub struct Waiting<K: Ord + Clone> { /* private fields */ }
impl<K: Ord + Clone> Waiting<K> {
    pub fn outcome(&self) -> Option<Outcome>;
    pub async fn wait(mut self, timer: &impl Timer) -> Outcome;
}
impl<K: Ord + Clone> Drop for Waiting<K>;
```

## big_automata::okv

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation<K, V> {
    Put { key: K, value: V },
    Delete { key: K },
}
impl<K, V> Mutation<K, V> {
    pub fn into_row(self) -> (K, Option<V>);
}

pub trait OkvStore: RevSource<Selector = Selector<<Self as RevSource>::Key>> {
    type Tx;
    fn apply(
        &self,
        tx: &mut Self::Tx,
        mutations: Vec<Mutation<Self::Key, Self::Value>>,
    ) -> impl Future<Output = Res<Rev>> + Send;
    fn get(
        &self,
        tx: &mut Self::Tx,
        key: &Self::Key,
    ) -> impl Future<Output = Res<Option<Self::Value>>> + Send;
    fn register_consumer(&self, consumer: &str) -> impl Future<Output = Res<Rev>> + Send;
    fn report_cursor(
        &self,
        consumer: &str,
        cursor: Rev,
    ) -> impl Future<Output = Res<()>> + Send;
    fn unregister_consumer(
        &self,
        consumer: &str,
    ) -> impl Future<Output = Res<()>> + Send;
    fn consumers(&self) -> impl Future<Output = Res<BTreeMap<String, Rev>>> + Send;
    fn prune(&self) -> impl Future<Output = Res<Pruned>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pruned {
    pub floor: Rev,
    pub tombstones: usize,
}

pub fn row_bytes<K: AsRef<[u8]>, V: AsRef<[u8]>>(key: &K, value: Option<&V>) -> usize;

impl<K: Ord> Selector<K> {
    pub fn matches(&self, key: &K) -> bool;
}
```

## big_automata::okv::laws

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub trait Backend: Clone + Send + Sync + 'static {
    type Db: Clone + Send + Sync + 'static;
    type Store: OkvStore<Key = Bytes, Value = Bytes, Tx: Send>
        + Clone
        + Send
        + Sync
        + 'static;
    async fn open(&self) -> Res<Self::Db>;
    async fn table(&self, db: &Self::Db) -> Res<Self::Store>;
    async fn begin(&self, db: &Self::Db) -> Res<Tx<Self>>;
    async fn commit(&self, tx: Tx<Self>) -> Res<()>;
    async fn rollback(&self, tx: Tx<Self>) -> Res<()>;
}

pub type Bytes = Vec<u8>;

#[derive(Clone)]
pub struct OkvStreams<B>(pub B);
impl<B: Backend> StreamBackend for OkvStreams<B>;

pub async fn collapse<B: Backend>(backend: &B) -> Res<()>;
pub async fn consumer_cursors<B: Backend>(backend: &B) -> Res<()>;
pub async fn differential<B: Backend>(backend: &B, ops: Vec<Op>) -> Res<()>;
pub async fn empty_batch_panics<B: Backend>(backend: &B) -> Res<()>;
pub async fn get_reads_your_writes<B: Backend>(backend: &B) -> Res<()>;
pub async fn hard_limits<B: Backend>(backend: &B) -> Res<()>;
pub async fn large_revision<B: Backend>(backend: &B) -> Res<()>;
pub async fn prune_by_lowest_cursor<B: Backend>(backend: &B) -> Res<()>;
pub async fn report_past_the_latest_rev_panics<B: Backend>(backend: &B) -> Res<()>;
pub async fn report_unregistered_panics<B: Backend>(backend: &B) -> Res<()>;
pub async fn revs_strictly_increase<B: Backend>(backend: &B) -> Res<()>;
pub async fn rollback_leaves_no_trace<B: Backend>(backend: &B) -> Res<()>;
pub async fn tables_commit_together<B: Backend>(backend: &B) -> Res<()>;
pub async fn tombstones<B: Backend>(backend: &B) -> Res<()>;
pub async fn wakeups_follow_commit<B: Backend>(backend: &B) -> Res<()>;
pub fn ops() -> impl Strategy<Value = Vec<Op>>;
```

## big_automata::okv::memory

```rust
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub struct Conflict {
    pub base: Rev,
    pub current: Rev,
}

pub struct MemoryOkv<K, V> { /* private fields */ }
impl<K, V> Clone for MemoryOkv<K, V>;
impl<K, V> OkvStore for MemoryOkv<K, V>
where
    K: Ord + Clone + AsRef<[u8]> + Send + Sync + 'static,
    V: Clone + AsRef<[u8]> + Send + Sync + 'static;
impl<K, V> RevSource for MemoryOkv<K, V>
where
    K: Ord + Clone + AsRef<[u8]> + Send + Sync + 'static,
    V: Clone + AsRef<[u8]> + Send + Sync + 'static;

pub struct MemoryTx { /* private fields */ }
impl MemoryTx {
    pub fn commit(mut self) -> Result<(), Conflict>;
}

impl MemoryDb {
    pub fn table<K, V>(&self) -> MemoryOkv<K, V>
    where
        K: Send + 'static,
        V: Send + 'static;
    pub fn begin(&self) -> MemoryTx;
}
impl Default for MemoryDb;
```

## big_automata::okv::oracle

`#[cfg(any(test, feature = "test-support"))]`

```rust
impl<K, V> Oracle<K, V>
where
    K: Ord + Clone + AsRef<[u8]>,
    V: Clone + AsRef<[u8]>,
{
    pub fn latest_rev(&self) -> Rev;
    pub fn commit(&mut self, mutations: Vec<Mutation<K, V>>) -> Rev;
    pub fn register(&mut self, consumer: &str) -> Rev;
    pub fn report(&mut self, consumer: &str, cursor: Rev);
    pub fn unregister(&mut self, consumer: &str);
    pub fn consumers(&self) -> &BTreeMap<String, Rev>;
    pub fn prune(&mut self) -> Pruned;
    pub fn state(&self) -> BTreeMap<K, Entry<K, V>>;
    pub fn get(&self, key: &K) -> Option<V>;
    pub fn written_at(&self, key: &K, rev: Rev) -> Option<Entry<K, V>>;
    pub fn window(
        &self,
        selector: &Selector<K>,
        after: &Cursor<K>,
        until: Rev,
    ) -> Vec<Entry<K, V>>;
    pub fn read(
        &self,
        selector: &Selector<K>,
        after: &Cursor<K>,
        until: Rev,
        limits: Limits,
    ) -> Page<K, V>;
}
impl<K, V> Default for Oracle<K, V>;
```

## big_automata::part_store

```rust
pub use big_automata_rpc_core::LogKey;
pub use policy::AccessPolicy;
pub use policy::DynAccessPolicy;
pub use policy::Judge;
pub use policy::PolicyChange;
pub use policy::Verdict;
pub use policy::downcast_policy;

pub const LEAF_PAGE_BYTE_BUDGET: usize = _;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AccessLevel {
    Pull,
    Read,
    Write,
    Admin,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct AuthorizedPage {
    pub parts: Vec<ReadVerdict>,
    pub generations: Vec<Generation>,
    pub objects: Vec<ReadVerdict>,
    pub rows: Page<LogKey, LogEntry>,
    pub payloads: Vec<(ObjKey, ObjPayload)>,
}
impl AuthorizedPage {
    pub fn payload_slot(&self, obj: &ObjKey) -> usize;
    pub fn refuse(&mut self, routes: &LogRoutes, until: Rev);
}

#[derive(Debug, Clone)]
pub enum Holding<P> {
    Served(P),
    LocalOnly,
}
impl<Tx: ?Sized + 'static> Holding<SharedPolicy<Tx>> {
    pub fn served(policy: impl AccessPolicy<Tx> + 'static) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeafEntry {
    pub obj: ObjKey,
    pub live: Option<PayloadDigest>,
}
impl LeafEntry {
    pub const fn wire_bytes(key_len: usize) -> usize;
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct LeafPage {
    pub entries: Vec<LeafEntry>,
    pub more: bool,
}
impl LeafPage {
    pub fn collect(
        entries: impl IntoIterator<Item = LeafEntry>,
        limit: usize,
        byte_budget: usize,
    ) -> Self;
}

#[derive(Debug)]
pub struct LeafPageFill { /* private fields */ }
impl LeafPageFill {
    pub fn new(limit: usize, byte_budget: usize) -> Self;
    pub fn push(&mut self, entry: LeafEntry) -> bool;
    pub fn finish(self) -> LeafPage;
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LogInterest {
    Part(PartKey),
    Object(ObjKey),
    Principal(PeerKey),
    Policy,
}
impl LogInterest {
    pub fn of_row(key: &LogKey) -> [Self; 2];
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjState {
    pub content: Option<(ObjPayload, PayloadDigest)>,
    pub parts: BTreeSet<PartKey>,
}

pub trait PartStoreHost: Clone + Send + Sync + 'static {
    type Serve: PartStoreServe + Clone + Send + Sync + 'static;
    fn serve(&self, namespace: &Namespace) -> Self::Serve;
}

pub trait PartStoreRead {
    fn obj_states(
        &self,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send;
    fn bucket_summaries(
        &self,
        part: &PartKey,
        ids: &[BuckId],
    ) -> impl Future<Output = Res<Vec<BucketSummary>>> + Send;
    fn member_count(&self, part: &PartKey) -> impl Future<Output = Res<u64>> + Send;
    fn partless_objects(
        &self,
        limit: usize,
        after: Option<&ObjKey>,
    ) -> impl Future<Output = Res<Vec<ObjKey>>> + Send;
}

pub trait PartStoreServe {
    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send;
    fn watch(&self) -> RevWatch;
    fn long_poll(&self) -> LongPollHub<LogInterest>;
    fn policy_changed(&self, change: PolicyChange) { .. }
    fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
        page: &mut AuthorizedPage,
    ) -> impl Future<Output = Res<()>> + Send;
    fn part_summaries(
        &self,
        principal: &PeerKey,
        parts: &[(PartKey, Rev)],
    ) -> impl Future<Output = Res<Vec<Option<PartSummary>>>> + Send;
    fn readable_obj_states(
        &self,
        principal: &PeerKey,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<Vec<Option<ObjState>>>> + Send;
    fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> impl Future<Output = Res<Option<Vec<BucketSummary>>>> + Send;
    fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> impl Future<Output = Res<Option<Vec<LeafPage>>>> + Send;
}

pub trait PartStoreWrite {
    type Tx;
    fn ensure_parts(
        &self,
        tx: &mut Self::Tx,
        parts: &[PartKey],
    ) -> impl Future<Output = Res<()>> + Send;
    fn set_payloads(
        &self,
        tx: &mut Self::Tx,
        payloads: Vec<(ObjKey, ObjPayload)>,
    ) -> impl Future<Output = Res<()>> + Send;
    fn add_members(
        &self,
        tx: &mut Self::Tx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send;
    fn remove_members(
        &self,
        tx: &mut Self::Tx,
        members: &[(ObjKey, PartKey)],
    ) -> impl Future<Output = Res<()>> + Send;
    fn drop_payloads(
        &self,
        tx: &mut Self::Tx,
        objs: &[ObjKey],
    ) -> impl Future<Output = Res<()>> + Send;
    fn drop_part(
        &self,
        tx: &mut Self::Tx,
        part: &PartKey,
    ) -> impl Future<Output = Res<()>> + Send;
    fn remint_generations(&self) -> impl Future<Output = Res<()>> + Send;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadVerdict {
    Permitted,
    Denied,
    UnknownPart,
}
impl From<Verdict> for ReadVerdict;

pub type SharedPolicy<Tx> = Arc<dyn DynAccessPolicy<Tx>>;

pub fn log_row_bytes(key: &LogKey, value: Option<&LogEntry>) -> usize;

impl LogRoutes {
    pub fn interests_into(&self, principal: &PeerKey, out: &mut Vec<LogInterest>);
    pub fn carriers(&self, obj: &ObjKey, part: &PartKey, rev: Rev) -> (bool, bool);
}
impl LogSelector {
    pub fn selects(&self, key: &LogKey, rev: Rev) -> bool;
}
```

## big_automata::part_store::laws

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub static NAMESPACE: std::sync::LazyLock<Namespace> = _;
pub static OTHER_NAMESPACE: std::sync::LazyLock<Namespace> = _;

pub trait Backend: Clone + Send + Sync + 'static {
    type Store: PartStoreWrite<Tx: Send>
        + GrantStore
        + PartStoreRead
        + PartStoreServe
        + RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>
        + Clone
        + Send
        + Sync
        + 'static;
    async fn open(&self) -> Res<Self::Store>;
    async fn begin(&self, store: &Self::Store) -> Res<Tx<Self>>;
    async fn commit(&self, tx: Tx<Self>) -> Res<()>;
    async fn rollback(&self, tx: Tx<Self>) -> Res<()>;
}

pub trait GrantStore: PartStoreWrite {
    fn grant_access(
        &self,
        tx: &mut Self::Tx,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> impl Future<Output = Res<()>> + Send;
    fn revoke_access(
        &self,
        tx: &mut Self::Tx,
        revokes: &[(PartKey, PeerKey)],
    ) -> impl Future<Output = Res<()>> + Send;
}

pub struct Harness<B: Backend> { /* private fields */ }
impl<B: Backend> Harness<B> {
    pub async fn open(backend: &B) -> Res<Self>;
    pub async fn open_over(backend: &B, objs: Vec<ObjKey>) -> Res<Self>;
    pub async fn remint_generations(&mut self) -> Res<()>;
    pub async fn commit(&mut self, writes: Vec<PartWrite>) -> Res<Option<Rev>>;
    pub async fn rollback(&mut self, writes: Vec<PartWrite>) -> Res<()>;
    pub async fn check(&mut self) -> Res<()>;
    pub async fn read(
        &self,
        selector: &LogSelector,
        after: Rev,
        until: Rev,
        limits: Limits,
    ) -> Res<Page<LogKey, LogEntry>>;
    pub async fn read_from(
        &self,
        selector: &LogSelector,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> Res<Page<LogKey, LogEntry>>;
    pub async fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: Rev,
        until: Rev,
        limits: Limits,
    ) -> Res<AuthorizedPage>;
    pub async fn read_authorized_from(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> Res<AuthorizedPage>;
}

pub struct Held<B: NamespaceBackend> {
    pub host: B::Host,
    pub a: B::Store,
    pub b: B::Store,
}

#[derive(Clone)]
pub struct LogStreams<B: Backend> { /* private fields */ }
impl<B: Backend> LogStreams<B> {
    pub fn new(backend: B) -> Self;
}
impl<B: Backend> StreamBackend for LogStreams<B>;

#[derive(Clone, Default)]
pub struct MapPolicy { /* private fields */ }
impl MapPolicy {
    pub fn set_object(&self, obj: ObjKey, principal: PeerKey, verdict: Verdict);
    pub fn set(&self, part: PartKey, principal: PeerKey, verdict: Verdict);
}
impl<Tx: ?Sized> AccessPolicy<Tx> for MapPolicy;

pub trait NamespaceBackend: Clone + Send + Sync + 'static {
    type Store: PartStoreWrite<Tx: Send>
        + GrantStore
        + PartStoreRead
        + PartStoreServe
        + RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>
        + Clone
        + Send
        + Sync
        + 'static;
    type Host: PartStoreHost<Serve = Self::Store>;
    async fn open(&self) -> Res<Held<Self>>;
    async fn open_local_only(&self) -> Res<Held<Self>>;
    async fn begin(&self, store: &Self::Store) -> Res<NsTx<Self>>;
    async fn commit(&self, tx: NsTx<Self>) -> Res<()>;
    async fn grant_in(
        &self,
        tx: &mut NsTx<Self>,
        namespace: &Namespace,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    ) -> Res<()>;
}

pub trait PolicyBackend: Clone + Send + Sync + 'static {
    type Store: PartStoreWrite<Tx: Send>
        + PartStoreServe
        + RevSource<Key = LogKey, Value = LogEntry, Selector = LogSelector>
        + Clone
        + Send
        + Sync
        + 'static;
    async fn open(&self, policy: MapPolicy) -> Res<Self::Store>;
    async fn begin(
        &self,
        store: &Self::Store,
    ) -> Res<<Self::Store as PartStoreWrite>::Tx>;
    async fn commit(&self, tx: <Self::Store as PartStoreWrite>::Tx) -> Res<()>;
}

pub async fn a_client_of_the_old_generation_ends_with_the_new_membership<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_dropped_part_is_gone<B: Backend>(backend: &B) -> Res<()>;
pub async fn a_dropped_payload_is_gone<B: Backend>(backend: &B) -> Res<()>;
pub async fn a_listing_ends_at_the_last_bucket_of_a_level<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_local_only_namespace_refuses_every_remote_read<B: NamespaceBackend>(
    backend: &B,
) -> Res<()>;
pub async fn a_namespace_is_blind_to_its_neighbour<B: NamespaceBackend>(
    backend: &B,
) -> Res<()>;
pub async fn a_part_made_again_is_a_new_generation<B: Backend>(backend: &B) -> Res<()>;
pub async fn a_partless_object_is_listed_until_its_payload_is_dropped<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_payload_with_no_canonical_form_is_refused<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_policy_decides_every_serving_path<B: PolicyBackend>(
    backend: &B,
) -> Res<()>;
pub async fn a_read_names_the_generation_of_each_part_it_reads<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_refused_route_keeps_its_cursor_and_reads_the_backlog_once_granted<
    B: PolicyBackend,
>(backend: &B) -> Res<()>;
pub async fn a_regrant_after_a_drop_makes_the_part_known_again<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_remint_gives_every_part_a_new_generation<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_remint_in_one_namespace_leaves_the_others_generations<
    B: NamespaceBackend,
>(backend: &B) -> Res<()>;
pub async fn a_revision_ten_times_the_page_pages_out_and_converges<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_since_past_every_row_reads_nothing_changed<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn a_write_in_one_namespace_wakes_none_of_the_others_waiters<
    B: NamespaceBackend,
>(backend: &B) -> Res<()>;
pub async fn an_empty_window_reads_verdicts_only<B: Backend>(backend: &B) -> Res<()>;
pub async fn an_object_grant_serves_its_route_outside_every_granted_part<
    B: PolicyBackend,
>(backend: &B) -> Res<()>;
pub async fn an_unknown_namespace_is_refused_like_an_unknown_part<B: NamespaceBackend>(
    backend: &B,
) -> Res<()>;
pub async fn authorization_follows_current_access<B: Backend>(backend: &B) -> Res<()>;
pub async fn authorized_reads_carry_their_payloads<B: Backend>(backend: &B) -> Res<()>;
pub async fn bucket_summaries_follow_changes_inside_one_bucket<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn bucket_summaries_ignore_write_order<B: Backend>(backend: &B) -> Res<()>;
pub async fn collapse_and_tombstones<B: Backend>(backend: &B) -> Res<()>;
pub async fn crowded_buckets_count_and_list_every_member<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn crowded_differential<B: Backend>(backend: &B, ops: Vec<PartOp>) -> Res<()>;
pub async fn differential<B: Backend>(backend: &B, ops: Vec<PartOp>) -> Res<()>;
pub async fn dirty_count_counts_log_rows<B: Backend>(backend: &B) -> Res<()>;
pub async fn dropping_is_atomic_with_its_transaction<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn dropping_the_payload_of_a_member_is_a_caller_bug<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn gc_of_one_namespace_never_drops_the_others_objects<B: NamespaceBackend>(
    backend: &B,
) -> Res<()>;
pub async fn grant_returns_the_backlog<B: Backend>(backend: &B) -> Res<()>;
pub async fn grants_stamp_no_row_and_wake_polls_when_they_commit<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn leaf_pages_are_the_longest_prefix_within_the_byte_budget<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn object_routes_follow_the_readable_parts<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn one_transaction_commits_two_namespaces_at_one_rev<B: NamespaceBackend>(
    backend: &B,
) -> Res<()>;
pub async fn pending_goes_live_once<B: Backend>(backend: &B) -> Res<()>;
pub async fn policy_changed_wakes_a_parked_session_that_rejudges<B: PolicyBackend>(
    backend: &B,
) -> Res<()>;
pub async fn removals_reach_every_route_above_its_bound<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn removing_then_dropping_in_one_transaction_is_valid<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn replay_reconstructs_membership<B: Backend>(backend: &B) -> Res<()>;
pub async fn revocation_hides_every_row_of_the_part<B: Backend>(backend: &B) -> Res<()>;
pub async fn revocation_hides_the_parts_buckets<B: Backend>(backend: &B) -> Res<()>;
pub async fn revocation_mid_stream_hides_the_unread_rows<B: Backend>(
    backend: &B,
) -> Res<()>;
pub async fn stage<S: GrantStore>(
    store: &S,
    tx: &mut S::Tx,
    write: PartWrite,
) -> Res<()>;
pub async fn unchanged_writes_stamp_nothing<B: Backend>(backend: &B) -> Res<()>;
pub async fn writes_are_atomic<B: Backend>(backend: &B) -> Res<()>;
pub fn add(members: &[(u8, u8)]) -> PartWrite;
pub fn assert_page_within(page: &Page<LogKey, LogEntry>, limits: Limits);
pub fn crowd_ops() -> impl Strategy<Value = Vec<PartOp>>;
pub fn drop_part(part_index: u8) -> PartWrite;
pub fn drop_payloads(objs: &[u8]) -> PartWrite;
pub fn grant(grants: &[(u8, u8)]) -> PartWrite;
pub fn memory_store() -> NamespacedMemoryStore;
pub fn memory_store_on(namespace: &Namespace) -> NamespacedMemoryStore;
pub fn memory_store_with(
    clock: crate::kit::Clock,
    mints: Option<Arc<std::sync::atomic::AtomicU64>>,
    namespace: &Namespace,
) -> NamespacedMemoryStore;
pub fn obj(index: u8) -> ObjKey;
pub fn obj_in_bucket(bucket: BuckId, nth: usize) -> ObjKey;
pub fn part(index: u8) -> PartKey;
pub fn part_ops() -> impl Strategy<Value = Vec<PartOp>>;
pub fn part_writes() -> impl Strategy<Value = Vec<PartWrite>>;
pub fn payload(value: u8) -> ObjPayload;
pub fn principal(index: u8) -> PeerKey;
pub fn remove(members: &[(u8, u8)]) -> PartWrite;
pub fn revoke(revokes: &[(u8, u8)]) -> PartWrite;
pub fn set(payloads: &[(u8, u8)]) -> PartWrite;
```

## big_automata::part_store::memory

```rust
#[derive(Clone)]
pub struct MemoryAccessRows { /* private fields */ }
impl MemoryAccessRows {
    pub fn new(namespace: Namespace) -> Self;
    pub fn grant(
        &self,
        tx: &mut MemoryPartTx,
        grants: &[(PartKey, PeerKey, AccessLevel)],
    );
    pub fn revoke(&self, tx: &mut MemoryPartTx, revokes: &[(PartKey, PeerKey)]);
    pub fn snapshot(&self) -> Self;
}
impl<'a> AccessPolicy<MemoryRead<'a>> for MemoryAccessRows;

pub struct MemoryPartStore { /* private fields */ }
impl MemoryPartStore {
    pub fn new(
        clock: Clock,
        mints: Option<Arc<std::sync::atomic::AtomicU64>>,
        namespaces: impl IntoIterator<Item = (Namespace, Holding<MemoryPolicy>)>,
    ) -> Self;
    pub fn open(
        namespaces: impl IntoIterator<Item = (Namespace, Holding<MemoryPolicy>)>,
    ) -> Self;
    pub fn ns(&self, namespace: &Namespace) -> NamespacedMemoryStore;
    pub fn begin(&self) -> MemoryPartTx;
    pub fn served(namespaces: impl IntoIterator<Item = Namespace>) -> Self;
    pub fn snapshot(&self) -> Self;
}
impl Clone for MemoryPartStore;
impl PartStoreHost for MemoryPartStore;

pub struct MemoryPartTx { /* private fields */ }
impl MemoryPartTx {
    pub fn stage_policy(
        &mut self,
        namespace: &Namespace,
        apply: impl FnOnce() -> Option<PolicyChange> + Send + 'static,
    );
    pub fn policy_changed(&mut self, namespace: &Namespace, change: PolicyChange);
    pub fn commit(self) -> Option<Rev>;
}

pub type MemoryPolicy = Arc<dyn for<'a> DynAccessPolicy<MemoryRead<'a>>>;

pub struct MemoryRead<'a>(_);
impl MemoryRead<'_> {
    pub fn knows_part(&self, part: &PartKey) -> bool;
}

pub struct NamespacedMemoryStore { /* private fields */ }
impl NamespacedMemoryStore {
    pub fn snapshot(&self) -> Self;
    pub fn policy<T: 'static>(&self) -> Option<&T>;
    pub fn namespace(&self) -> &Namespace;
    pub fn begin(&self) -> MemoryPartTx;
}
impl Clone for NamespacedMemoryStore;
impl GrantStore for NamespacedMemoryStore;
impl PartStoreRead for NamespacedMemoryStore;
impl PartStoreServe for NamespacedMemoryStore;
impl PartStoreWrite for NamespacedMemoryStore;
impl RevSource for NamespacedMemoryStore;
```

## big_automata::part_store::oracle

`#[cfg(any(test, feature = "test-support"))]`

```rust
#[derive(Debug, Clone, Default)]
pub struct PartOracle { /* private fields */ }
impl PartOracle {
    pub fn remint(&mut self);
    pub fn latest_rev(&self) -> Rev;
    pub fn knows_part(&self, part: &PartKey) -> bool;
    pub fn may_read(&self, principal: &PeerKey, part: &PartKey) -> bool;
    pub fn observe_generation(&mut self, part: &PartKey, generation: Generation);
    pub async fn learn_generations<S: crate::part_store::PartStoreServe>(
        &mut self,
        store: &S,
    ) -> Res<()>;
    pub fn generation(&self, part: &PartKey) -> Option<Generation>;
    pub fn commit(&mut self, writes: Vec<PartWrite>) -> Option<Rev>;
    pub fn obj_state(&self, obj: &ObjKey) -> Option<ObjState>;
    pub fn partless_objects(&self, limit: usize, after: Option<&ObjKey>) -> Vec<ObjKey>;
    pub fn without_member_drops(&self, writes: Vec<PartWrite>) -> Vec<PartWrite>;
    pub fn readable_obj_state(
        &self,
        principal: &PeerKey,
        obj: &ObjKey,
    ) -> Option<ObjState>;
    pub fn buckets(&self, part: &PartKey) -> BTreeMap<BuckId, BucketSummaryState>;
    pub fn bucket_summary(&self, part: &PartKey, id: BuckId) -> BucketSummary;
    pub fn member_count(&self, part: &PartKey) -> u64;
    pub fn bucket_list(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        from: BuckId,
        to_level: BuckLevel,
        since: Rev,
        limit: usize,
    ) -> Option<Vec<BucketSummary>>;
    pub fn bucket_leaves(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        bucks: &[(BuckId, Option<ObjKey>)],
        since: Rev,
        limit: usize,
        byte_budget: usize,
    ) -> Option<Vec<LeafPage>>;
    pub fn members_of(
        &self,
        part: &PartKey,
        buck: BuckId,
        after: Option<&ObjKey>,
        limit: usize,
    ) -> Vec<LeafEntry>;
    pub fn part_summary(
        &self,
        principal: &PeerKey,
        part: &PartKey,
        since: Rev,
    ) -> Option<PartSummary>;
    pub fn live_members(&self) -> BTreeSet<(ObjKey, PartKey)>;
    pub fn grants(&self) -> &BTreeMap<(PartKey, PeerKey), AccessLevel>;
    pub fn read(
        &self,
        selector: &LogSelector,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> Page<LogKey, LogEntry>;
    pub fn read_authorized(
        &self,
        principal: &PeerKey,
        routes: &LogRoutes,
        after: &Cursor<LogKey>,
        until: Rev,
        limits: Limits,
    ) -> AuthorizedPage;
}
```

## big_automata::part_store::policy

```rust
pub trait AccessPolicy<Tx: ?Sized>: Send + Sync {
    fn verdict(
        &self,
        tx: &Tx,
        part: &PartKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send;
    fn object_verdict(
        &self,
        tx: &Tx,
        obj: &ObjKey,
        principal: &PeerKey,
    ) -> impl Future<Output = Res<Verdict>> + Send;
    fn lists(
        &self,
        _tx: &Tx,
        _obj: &ObjKey,
        _principal: &PeerKey,
    ) -> impl Future<Output = Res<bool>> + Send { .. }
}

pub trait DynAccessPolicy<Tx: ?Sized>: Send + Sync {
    fn verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        part: &'a PartKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>>;
    fn object_verdict_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<Verdict>>;
    fn lists_boxed<'a>(
        &'a self,
        tx: &'a Tx,
        obj: &'a ObjKey,
        principal: &'a PeerKey,
    ) -> BoxFuture<'a, Res<bool>>;
    fn as_any(&self) -> &dyn std::any::Any;
}
impl<'p, Tx: ?Sized + Sync> AccessPolicy<Tx> for dyn DynAccessPolicy<Tx> + 'p;

pub struct Judge<'a, P: ?Sized, Tx: ?Sized> { /* private fields */ }
impl<'a, P: AccessPolicy<Tx> + ?Sized, Tx: ?Sized> Judge<'a, P, Tx> {
    pub fn new(policy: &'a P, tx: &'a Tx, principal: &'a PeerKey) -> Self;
    pub async fn lists(&mut self, obj: &ObjKey) -> Res<bool>;
    pub async fn object_verdict(&mut self, obj: &ObjKey) -> Res<Verdict>;
    pub fn object_verdict_now(&mut self, obj: &ObjKey) -> Res<Verdict>;
    pub async fn verdict(&mut self, part: &PartKey) -> Res<Verdict>;
    pub async fn grants(&mut self, part: &PartKey) -> Res<bool>;
    pub fn verdict_now(&mut self, part: &PartKey) -> Res<Verdict>;
    pub fn judged_grant(&self, part: &PartKey) -> bool;
    pub fn grants_now(&mut self, part: &PartKey) -> Res<bool>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyChange {
    Any,
    Principals(Vec<PeerKey>),
    Parts(Vec<PartKey>),
}
impl PolicyChange {
    pub fn interests(&self) -> Vec<LogInterest>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    Granted(AccessLevel),
    Denied,
    UnknownPart,
}
impl Verdict {
    pub fn is_granted(self) -> bool;
}

pub fn downcast_policy<Tx: ?Sized, T: 'static>(
    policy: &dyn DynAccessPolicy<Tx>,
) -> Option<&T>;

impl<Tx: ?Sized, P: AccessPolicy<Tx> + 'static> DynAccessPolicy<Tx> for P;
```

## big_automata::replay::client

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundOutcome {
    Answered,
    Stale,
    Reset,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetOutcome {
    Advance { resume: Cursor<LogKey>, drained: bool },
    Refused,
    GenerationChanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateOutcome {
    Applied { blocked: usize },
    Stale,
    Reset,
    Limit,
}

impl ReplayClient {
    pub fn new(namespace: Namespace, session_id: SessionId) -> Self;
    pub fn session_id(&self) -> SessionId;
    pub fn acked(&self) -> impl Iterator<Item = (TargetId, &Route)>;
    pub fn route_of(&self, id: TargetId) -> Option<&Route>;
    pub fn is_acked(&self, route: &Route) -> bool;
    pub fn blocked(&self) -> impl Iterator<Item = &Route>;
    pub fn is_settled(&self) -> bool;
    pub fn want(&mut self, route: Route);
    pub fn want_in(&mut self, route: Route, life: Generation);
    pub fn unwant(&mut self, route: &Route);
    pub fn retry_blocked(&mut self);
    pub fn next_update(&mut self) -> Option<&UpdateSession>;
    pub fn update_lost(&mut self, request: &UpdateSession);
    pub fn update_answered(
        &mut self,
        request: &UpdateSession,
        answer: &Result<SessionUpdated, SessionError>,
        acked: &mut Vec<Route>,
    ) -> Res<UpdateOutcome>;
    pub fn round(
        &self,
        mut cursor_of: impl FnMut(&Route) -> Option<Cursor<LogKey>>,
        limit: u32,
        hold_ms: u32,
        linger_ms: Option<u32>,
    ) -> Option<PageSession>;
    pub fn round_answered(
        &mut self,
        request: &PageSession,
        answer: &Result<SessionPage, SessionError>,
        outcomes: &mut Vec<(TargetId, Route, TargetOutcome)>,
    ) -> Res<RoundOutcome>;
}
```

## big_automata::replay::responder

```rust
pub use crate::long_poll::Timer;

pub const DEFAULT_LINGER_CAP: Duration = _;

pub struct Responder<S, T> { /* private fields */ }
impl<S, T> Responder<S, T>
where
    S: PartStoreServe,
    T: Timer,
{
    pub fn new(store: S, timer: T) -> Self;
    pub fn with_linger_cap(mut self, cap: Duration) -> Self;
    pub async fn page(
        &mut self,
        principal: &PeerKey,
        resolve: impl FnOnce(&mut Round) -> Result<(), SessionError>,
    ) -> Res<Result<&SessionPage, SessionError>>;
    pub async fn admission(
        &mut self,
        principal: &PeerKey,
        update: &UpdateSession,
    ) -> Res<impl FnMut(&Route) -> bool + '_>;
}
```

## big_automata::replay::server

```rust
pub const MAX_HOLD: Duration = _;
pub const MAX_PAGE_LIMIT: u32 = 1024;
pub const MAX_SESSIONS_PER_CLIENT: usize = 8;
pub const MAX_TARGETS_PER_SESSION: usize = 16_384;
pub const SESSION_TTL: Duration = _;

impl ReplayServer {
    pub fn update(
        &mut self,
        principal: &PeerKey,
        update: &UpdateSession,
        now: Instant,
        mut admits: impl FnMut(&Route) -> bool,
    ) -> Result<SessionUpdated, SessionError>;
    pub fn close(&mut self, principal: &PeerKey, close: &CloseSession);
    pub fn sweep(&mut self, now: Instant);
    pub fn resolve_round(
        &mut self,
        principal: &PeerKey,
        request: &PageSession,
        now: Instant,
        round: &mut Round,
    ) -> Result<(), SessionError>;
}
impl Round {
    pub fn routes(&self) -> &LogRoutes;
    pub fn after(&self) -> &Cursor<LogKey>;
    pub fn after_within(&self, until: Rev) -> Cursor<LogKey>;
    pub fn limits(&self) -> Limits;
    pub fn hold(&self) -> Duration;
    pub fn linger(&self) -> Duration;
    pub fn has_generation_changed(&self, read: &AuthorizedPage) -> bool;
    pub fn answer(
        &mut self,
        read: &mut AuthorizedPage,
        until: Rev,
        out: &mut SessionPage,
    );
}
impl Default for ReplayServer;
impl Default for Round;
```

## big_automata::rev

```rust
pub use big_automata_rpc_core::Cursor;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry<K, V> {
    pub key: K,
    pub rev: Rev,
    pub value: Option<V>,
}

pub struct Filler<'a, K, V> { /* private fields */ }
impl<'a, K: Clone, V> Filler<'a, K, V> {
    pub fn new(page: &'a mut Page<K, V>, limits: Limits) -> Self;
    pub fn has_room(&self, cost: usize) -> bool;
    pub fn push(&mut self, entry: Entry<K, V>, cost: usize);
    pub fn cut(self, next_rev: Rev);
    pub fn finish(self, until: Rev);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_entries: NonZeroUsize,
    pub max_bytes: Option<NonZeroUsize>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Page<K, V> {
    pub entries: Vec<Entry<K, V>>,
    pub through: Cursor<K>,
}
impl<K, V> Page<K, V> {
    pub fn revisions(&self) -> impl Iterator<Item = &[Entry<K, V>]>;
}
impl<K, V> Default for Page<K, V>;

pub struct RevFilterKeys<S, F>(_);
impl<S, F> RevSource for RevFilterKeys<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    F: Fn(&S::Key) -> bool + Sync;

pub struct RevFilterMap<S, F>(_);
impl<S, F, W> RevSource for RevFilterMap<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    W: Send,
    F: Fn(&S::Key, S::Value) -> Option<W> + Sync;

pub struct RevMap<S, F>(_);
impl<S, F, W> RevSource for RevMap<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    W: Send,
    F: Fn(&S::Key, S::Value) -> W + Sync;

pub trait RevSource {
    type Key: Send + Sync;
    type Value: Send;
    type Selector: Send + Sync;
    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send;
    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send;
    fn watch(&self) -> RevWatch;
}

pub trait RevSourceExt: RevSource + Sized {
    fn map<F>(self, map: F) -> RevMap<Self, F> { .. }
    fn filter_map<F>(self, filter_map: F) -> RevFilterMap<Self, F> { .. }
    fn filter_keys<F>(self, keep: F) -> RevFilterKeys<Self, F> { .. }
}

pub struct RevStream<S: RevSource> { /* private fields */ }
impl<S: RevSource> RevStream<S>
where
    S::Key: Clone + Ord,
{
    pub fn new(source: S, selector: S::Selector, after: Rev) -> Self;
    pub fn snapshot_rev(&self) -> Option<Rev>;
    pub fn caught_up(&self) -> bool;
    pub async fn next_into(
        &mut self,
        page: &mut Page<S::Key, S::Value>,
        limits: Limits,
    ) -> Res<()>;
}

#[derive(Debug, Clone)]
pub struct RevWatch { /* private fields */ }
impl RevWatch {
    pub fn new(rx: watch::Receiver<Rev>) -> Self;
    pub fn latest(&self) -> Rev;
    pub async fn wait_past(&mut self, after: Rev) -> Rev;
}

impl<S: RevSource + Sync> RevSource for Arc<S>;
impl<S: RevSource> RevSourceExt for S;
```

## big_automata::rev::laws

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub trait StreamBackend: Clone + Send + Sync + 'static {
    type Source: RevSource<
            Key: Ord + Clone + Debug + Send,
            Value: Clone + PartialEq + Debug + Send,
            Selector: Sync,
        >
        + Clone
        + Send
        + Sync
        + 'static;
    type Writer: Clone + Send + Sync + 'static;
    async fn open(&self) -> Res<(Self::Source, Self::Writer)>;
    async fn commit(&self, writer: &Self::Writer, batches: Batches) -> Res<()>;
    async fn rollback(&self, writer: &Self::Writer, batches: Batches) -> Res<()>;
    fn selector(
        &self,
        selector: &Selector<Bytes>,
    ) -> <Self::Source as RevSource>::Selector;
    fn expected(
        &self,
        oracle: &Oracle<Bytes, Bytes>,
        selector: &Selector<Bytes>,
        after: &Cursor<Key<Self>>,
        until: Rev,
        limits: Limits,
    ) -> Page<Key<Self>, Value<Self>>;
}

pub struct WakeCount { /* private fields */ }
impl WakeCount {
    pub fn poll<F: Future>(&self, future: Pin<&mut F>) -> Poll<F::Output>;
    pub fn count(&self) -> usize;
}
impl Default for WakeCount;

pub async fn stream_commit_during_read<B: StreamBackend>(backend: &B) -> Res<()>;
pub async fn stream_commit_during_replay<B: StreamBackend>(backend: &B) -> Res<()>;
pub async fn stream_follows<B: StreamBackend>(
    backend: &B,
    script: StreamScript,
) -> Res<()>;
pub async fn stream_follows_current_state<B: StreamBackend>(
    backend: &B,
    kept: &[u8],
    dropped: &[u8],
) -> Res<()>;
pub async fn stream_overwrite_of_unread_key<B: StreamBackend>(backend: &B) -> Res<()>;
pub fn limits(max_entries: usize, max_bytes: Option<usize>) -> Limits;
pub fn stream_scripts() -> impl Strategy<Value = StreamScript>;
```

## big_automata::sessions

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Grace {
    Starting,
    Until(Instant),
}
```

## big_automata::sessions::interest

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<K, S> {
    AddRoute { object: K, session: S },
    RemoveRoute { object: K, session: S },
    NeedSession { session: S },
    ReleaseSession { session: S },
}

#[derive(Debug)]
pub struct Interest<K, S> { /* private fields */ }
impl<K, S> Interest<K, S>
where
    K: Ord + Clone + Debug,
    S: Ord + Clone + Debug,
{
    pub fn new(grace: Duration) -> Self;
    pub fn lease_acquired(&mut self, object: K);
    pub fn lease_dropped(&mut self, object: &K);
    pub fn standing(&mut self, object: &K, eligible: BTreeMap<S, Tier>) -> bool;
    pub fn refused(&mut self, object: &K, session: &S);
    pub fn session_opened(&mut self, session: S);
    pub fn session_closed(&mut self, session: &S);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<K, S>>);
    pub fn phase(&self, object: &K) -> Option<Phase>;
    pub fn needs(&self, object: &K) -> Option<&BTreeSet<S>>;
    pub fn routes(&self, object: &K) -> Option<&BTreeSet<S>>;
    pub fn needed(&self, session: &S) -> bool;
    pub fn is_empty(&self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Wanted,
    Routed,
    Idle(Grace),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Tier {
    Default,
    OnDemand,
}
```

## big_automata::sessions::session

```rust
pub type CallId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<P, L> {
    Dial { call: CallId, peer: P, principal: L },
    Close { peer: P, principal: L },
}

#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub grace: Duration,
    pub per_peer: usize,
    pub total: usize,
    pub backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Wanted { admitted: bool },
    Dialing { call: CallId },
    Open,
    Idle(Grace),
}

#[derive(Debug)]
pub struct Sessions<P, L> { /* private fields */ }
impl<P, L> Sessions<P, L>
where
    P: Ord + Clone + Debug,
    L: Ord + Clone + Debug,
{
    pub fn new(cfg: Config) -> Self;
    pub fn need(&mut self, peer: P, principal: L);
    pub fn release(&mut self, peer: P, principal: L);
    pub fn peer_connected(&mut self, peer: P, default: L);
    pub fn peer_disconnected(&mut self, peer: &P, principal: &L);
    pub fn dialed(&mut self, now: Instant, call: CallId, ok: bool);
    pub fn closed(&mut self, now: Instant, peer: P, principal: L);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<P, L>>);
    pub fn counted(&self, peer: &P, principal: &L) -> bool;
    pub fn phase(&self, peer: &P, principal: &L) -> Option<Phase>;
    pub fn sessions(&self) -> impl Iterator<Item = (&P, &L, Phase)>;
}
```

## big_automata::sync

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerCursor {
    pub generation: Generation,
    pub rev: Rev,
}
```

## big_automata::sync::rpc

```rust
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
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<(), big_automata_rpc_core::replay::SessionError>,
        >,
    >;
    fn get_changed_buckets(
        &self,
        req: bucket::GetChangedBucketsRequest,
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<bucket::GetChangedBucketsResponse, bucket::BucketsError>,
        >,
    >;
    fn leaf_buckets(
        &self,
        req: bucket::LeafBucketsRequest,
    ) -> impl Future<
        Output = BigSyncRpcResult<
            Result<bucket::LeafBucketsResponse, bucket::BucketsError>,
        >,
    >;
}

pub type BigSyncRpcResult<T> = Result<T, RpcError>;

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
pub enum RpcError {
    TransportError(String),
    InvalidRequest(String),
    Unauthorized,
    UnknownSubscription,
    SubscriptionLimit,
    Internal,
}
```

## big_automata::sync::rpc::in_process

`#[cfg(any(test, feature = "test-support"))]`

```rust
pub struct InProcessClient<S, T> { /* private fields */ }
impl<S, T> InProcessClient<S, T> {
    pub fn new(server: Arc<InProcessServer<S, T>>, reader: PeerKey, clock: Clock) -> Self
    where
        S: Send + Sync + 'static,
        T: Send + Sync + 'static;
    pub fn through(
        reach: impl Fn(
        ) -> BigSyncRpcResult<Arc<InProcessServer<S, T>>> + Send + Sync + 'static,
        reader: PeerKey,
        clock: Clock,
    ) -> Self;
}
impl<S, T> BigSyncRpcClient for InProcessClient<S, T>
where
    S: PartStoreHost,
    T: Timer + Clone;
impl<S, T> Clone for InProcessClient<S, T>;

pub struct InProcessServer<S, T> { /* private fields */ }
impl<S, T> InProcessServer<S, T>
where
    S: PartStoreHost,
{
    pub fn new(store: S, timer: T) -> Self;
}
```

## big_automata::sync::rpc::responder

```rust
#[derive(Debug, Clone)]
pub struct RpcResponder<S> { /* private fields */ }
impl<S: PartStoreServe> RpcResponder<S> {
    pub fn new(store: S) -> Self;
    pub fn with_leaf_cap(mut self, leaf_cap: u32) -> Self;
    pub fn with_leaf_byte_budget(mut self, leaf_byte_budget: usize) -> Self;
    pub fn store(&self) -> &S;
    pub async fn part_summaries(
        &self,
        principal: &PeerKey,
        req: PartSummariesRequest,
    ) -> Res<Result<PartSummariesResponse, PartSummariesError>>;
    pub async fn changed_buckets(
        &self,
        principal: &PeerKey,
        req: GetChangedBucketsRequest,
    ) -> Res<Result<GetChangedBucketsResponse, BucketsError>>;
    pub async fn leaf_buckets(
        &self,
        principal: &PeerKey,
        req: LeafBucketsRequest,
    ) -> Res<Result<LeafBucketsResponse, BucketsError>>;
}
```
