# Public API of `big_hive`

Written by `cargo x guardrails api --package big_hive --bless`.

External crates in signatures: `async_channel`, `automerge`, `beekem`, `ed25519_dalek`, `future_form`, `futures`, `keyhive_codec`, `keyhive_content`, `keyhive_core`, `keyhive_crypto`, `keyline`, `rand08`, `sedimentree_core`, `subduction_core`, `subduction_crypto`, `subduction_ephemeral`, `subduction_keyhive`, `tokio`, `web_time`, `zeroize`.

## Methods

```rust
procedure org.townframe.bighive.keyhive.changed() -> (); // unstable
```

## big_hive

```rust
pub use declared::GroupPartPolicy;
pub use declared::HIVE_ACCESS;
pub use declared::HIVE_ARRIVALS;
pub use declared::HIVE_DOCS;
pub use declared::HIVE_HEADS;
pub use declared::HiveNamespaces;
pub use declared::HivePartStore;
pub use declared::PartitionState;
pub use ephemeral::WallClock;
pub use facade::AcceptLimits;
pub use facade::Admission;
pub use facade::Backoff;
pub use facade::BigDocHandle;
pub use facade::BigHive;
pub use facade::Config;
pub use facade::Connection;
pub use facade::CreateError;
pub use facade::Disconnected;
pub use facade::DocEdit;
pub use facade::DocFreshness;
pub use facade::DocHeadState;
pub use facade::DocReservation;
pub use facade::Edited;
pub use facade::Embedder;
pub use facade::Ended;
pub use facade::GroupReservation;
pub use facade::Interest;
pub use facade::Known;
pub use facade::MembershipBatch;
pub use facade::NetError;
pub use facade::NewDoc;
pub use facade::NodeEphemeral;
pub use facade::NodeSubscription;
pub use facade::NotYet;
pub use facade::OpenOptions;
pub use facade::PeerRpc;
pub use facade::Plan;
pub use facade::PlanOutputs;
pub use facade::PrekeyBundle;
pub use facade::PrekeyBundleError;
pub use facade::Reach;
pub use facade::ReadError;
pub use facade::Seed;
pub use facade::ServingNode;
pub use facade::Slot;
pub use facade::Subject;
pub use facade::SyncDocError;
pub use facade::SyncDocReceipt;
pub use facade::SyncKeyhiveError;
pub use facade::certificates;
pub use facade::connect_in_memory;
pub use hub::Availability;
pub use hub::Draining;
pub use keyhive_driver::GroupRef;
pub use keyhive_driver::KeyUnavailable;
pub use keyhive_driver::MembershipError;
pub use keyhive_driver::Principal;
pub use keyhive_driver::Resource;
pub use keyhive_driver::Roots;
pub use observe::Observe;
pub use observe::Observer;
pub use scope::GroupScope;
pub use sqlite::queries::MIGRATIONS;
pub use sqlite::queries::MIGRATION_TABLE;
```

## big_hive::access_feed

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessDelta {
    pub subject: Identifier,
    pub kind: SubjectKind,
    pub agents: BTreeMap<Identifier, Power>,
}
impl AccessDelta {
    pub fn names(&self, principal: &Identifier) -> bool;
    pub fn from_payload(payload: &ObjPayload) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubjectKind {
    Document,
    Group,
}

pub fn access_key(subject: Identifier) -> ObjKey;
pub fn access_part() -> PartKey;
pub fn access_selector() -> LogSelector;
pub fn access_subject(obj: &ObjKey) -> Option<Identifier>;
```

## big_hive::backend

```rust
pub trait Backend {
    type Trees: RevSource<Key = SedimentreeId, Value = (), Selector = ()>;
    fn trees(&self) -> Self::Trees;
    fn frontiers(&self, docs: &[DocId]) -> impl Future<Output = Vec<Frontier>>;
    fn epochs(&self, docs: &[DocId]) -> impl Future<Output = Vec<Epoch>>;
    fn tree_rev(&self, doc: DocId) -> impl Future<Output = Rev>;
    fn tree_heads(&self, doc: DocId) -> impl Future<Output = Vec<(CommitId, Vec<u8>)>>;
    fn rejudge_covering(&self, docs: &[DocId]) -> impl Future<Output = ()>;
    fn align_heads(&self, docs: &[DocId]) -> impl Future<Output = ()>;
    fn load_cursor(&self) -> impl Future<Output = Rev>;
    fn save_cursor(&self, rev: Rev) -> impl Future<Output = ()>;
    fn read(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = Read>;
    fn retracted(&self, doc: DocId, seen: Arc<Seen>) -> impl Future<Output = bool>;
    fn record_content_heads(
        &self,
        doc: DocId,
        heads: Vec<automerge::ChangeHash>,
    ) -> impl Future<Output = ()>;
    fn commit(
        &self,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> impl Future<Output = Result<Verdict, CommitFailed>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct CommitFailed;

#[derive(Debug)]
pub struct Read {
    pub rev: Rev,
    pub frontier: Frontier,
    pub sealed: Vec<Sealed>,
    pub withheld: usize,
}

#[derive(Debug, Clone, Default)]
pub struct Seen {
    pub commits: BTreeSet<CommitId>,
    pub fragments: BTreeSet<CommitId>,
}
impl Seen {
    pub fn insert(&mut self, id: SealedId);
}
impl Extend<SealedId> for Seen;
impl FromIterator<SealedId> for Seen;

pub struct SqliteBackend<D: SqliteDb, M, W, S, N> { /* private fields */ }
impl<D, M, W, S, N> SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric,
    S: Signer<Sendable>,
    N: Directory,
{
    pub async fn tree_shape(&self, doc: DocId) -> (usize, usize);
}
impl<D: SqliteDb, M, W, S, N> SqliteBackend<D, M, W, S, N> {
    pub fn new(
        db: D,
        executor: Executor<D, M, Ref, W>,
        trees: SedimentreeStore<D, M>,
        parts: HivePartStore<D>,
        translator: Translator<S, N>,
        trap: Trap,
    ) -> Self;
}
impl<D, M, W, S, N> Backend for SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
    W: Encode + Decode,
    S: Signer<Sendable>,
    N: Directory;
impl<D, M, W, S, N> Founder<D> for SqliteBackend<D, M, W, S, N>
where
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
    W: Encode + Decode + Send + Sync + 'static,
    S: Signer<Sendable> + Send + Sync + 'static,
    N: Directory + Send + Sync + 'static;
```

## big_hive::cipher

```rust
pub const CHECKPOINT: &[u8] = b"townframe/hive/checkpoint/v1";

#[derive(Clone)]
pub struct Batched {
    pub by: IndividualId,
    pub documents: Vec<Foundation>,
    pub groups: Arc<OnceLock<BTreeMap<usize, GroupId>>>,
    /* private fields */
}

pub trait Cipher {
    fn prepare_encrypt(
        &self,
        doc: DocId,
        by: IndividualId,
        plains: Vec<Plain>,
    ) -> impl Future<Output = Result<Prepared, Refused>> + Send;
    fn settle(&self, token: u64, applied: bool);
    fn decrypt(
        &self,
        doc: DocId,
        sealed: Vec<Sealed>,
    ) -> impl Future<Output = Result<Vec<Opened>, Refused>> + Send;
    fn checkpoint(
        &self,
        doc: DocId,
        heads: Vec<(CommitId, Vec<u8>)>,
    ) -> impl Future<Output = Result<Option<(IndividualId, Plain)>, Refused>> + Send;
    fn commit_plan(
        &self,
        op: &PlanOp,
        entries: PlanEntries,
        rows: Option<Rows>,
    ) -> impl Future<Output = Result<Executed, PlanStop>> + Send;
}

#[derive(Clone)]
pub struct Foundation {
    pub by: IndividualId,
    pub doc: DocId,
    pub reserved: Arc<ReservedKey>,
    pub founding: Founding,
    pub genesis: Option<Genesis>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Commit,
    Fragment,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Opened {
    Plain(Vec<u8>),
    NoKey,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plain {
    pub head: CommitId,
    pub parents: BTreeSet<CommitId>,
    pub bytes: Vec<u8>,
    pub fragment: Option<Vec<u8>>,
}

pub enum PlanEntries {
    Sealed(Vec<Write>),
    Unsealed(Vec<Unsealed>),
}

#[derive(Clone)]
pub enum PlanOp {
    Found(Box<Foundation>),
    Batch(Box<Batched>),
}

#[derive(Clone)]
pub struct Prepared {
    pub token: u64,
    pub ciphertexts: Vec<Vec<u8>>,
    pub epoch: Epoch,
    pub pcs_update_hashes: Vec<[u8; 32]>,
    pub rows: KeyhiveRows<Ref>,
    pub fragments: Vec<Option<Vec<u8>>>,
}

pub type Ref = [u8; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct Refused;

pub struct ReservedKey(_);
impl ReservedKey {
    pub fn new(key: ed25519_dalek::SigningKey) -> Self;
    pub fn seed(&self) -> zeroize::Zeroizing<[u8; 32]>;
    pub fn spend(&self);
    #[cfg(test)]
    pub fn is_spent(&self) -> bool;
}
impl std::fmt::Debug for ReservedKey;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sealed {
    pub kind: Kind,
    pub head: CommitId,
    pub parents: BTreeSet<CommitId>,
    pub blob: Vec<u8>,
}
impl Sealed {
    pub fn id(&self) -> SealedId;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SealedId {
    pub kind: Kind,
    pub head: CommitId,
}

pub fn checkpoint_of(epoch: &BTreeSet<[u8; 32]>, covered: BTreeSet<CommitId>) -> Plain;
```

## big_hive::coordinator

```rust
pub type Answer<O> = Result<Vec<(DocId, Written<Option<O>>)>, PlanError<O>>;

#[derive(Debug)]
pub enum Command<O> {
    Prepare { doc: DocId, by: IndividualId, plan: PlanId, work: Work<O> },
    PrepareEncrypt {
        call: CallId,
        plan: PlanId,
        doc: DocId,
        by: IndividualId,
        changes: Vec<Draft>,
    },
    Commit { call: CallId, plan: PlanId, rows: Vec<DocRows> },
    CommitUnsealed { call: CallId, plan: PlanId, docs: Vec<DocChanges> },
    SettleEncrypt { token: u64, applied: bool },
    Apply { doc: DocId, plan: PlanId, landed: Landed },
    Abort { doc: DocId, plan: PlanId },
    Cancel { call: CallId },
    Reply { ticket: Ticket, result: Answer<O> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitStop {
    KeysUnavailable,
    Founding(usize),
    Membership(usize),
    Denied(DocId),
    RowsAborted,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub max_plans: usize,
    pub max_stale_retries: u32,
}
impl Default for Config;

pub struct Coordinator<O> { /* private fields */ }
impl<O> Coordinator<O> {
    pub fn new(config: Config) -> Self;
    pub fn submit(
        &mut self,
        ticket: Ticket,
        writes: Vec<Entry<O>>,
        kind: PlanKind,
    ) -> PlanId;
    pub fn prepared(
        &mut self,
        doc: DocId,
        plan: PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    );
    pub fn encrypted(&mut self, call: CallId, outcome: Outcome<EncryptedBatch>);
    pub fn commit_stopped(&mut self, call: CallId, stop: CommitStop);
    pub fn committed(&mut self, call: CallId, outcome: Outcome<Vec<(DocId, Landed)>>);
    pub fn flush(&mut self, out: &mut Vec<Command<O>>);
    pub fn is_idle(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocChanges {
    pub doc: DocId,
    pub by: IndividualId,
    pub changes: Vec<Draft>,
    pub frontier: Option<FrontierRow>,
    pub heads: Vec<ChangeHash>,
}

pub type DocId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocRows {
    pub doc: DocId,
    pub batch: EncryptedBatch,
    pub frontier: Option<FrontierRow>,
    pub heads: Vec<ChangeHash>,
    pub if_epoch: Option<Epoch>,
}

pub struct Entry<O> {
    pub doc: DocId,
    pub by: IndividualId,
    pub work: Work<O>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanError<O, R = ()> {
    Refused { doc: DocId, why: Rejected<O> },
    Denied { doc: DocId },
    Failed,
    Stale { doc: DocId },
    AlreadyFounded,
    Absent(DocumentId),
    KeysUnavailable,
    Founding { at: usize },
    Membership { at: usize },
    Rows(R),
}
impl<O, R> PlanError<O, R> {
    pub fn map_aborted<P>(self, convert: impl FnOnce(O) -> P) -> PlanError<P, R>;
    pub fn map_rows<S>(self, convert: impl FnOnce(R) -> S) -> PlanError<O, S>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanKind {
    Documents,
    Founding,
    Batch,
}
```

## big_hive::coordinator::driver

```rust
pub struct CoordinatorHandle<O> { /* private fields */ }
impl<O> CoordinatorHandle<O> {
    pub fn start<B: Backend, C: Cipher, R: Documents<O>>(
        config: Config,
        clock: Clock,
        backend: Arc<B>,
        cipher: Arc<C>,
        documents: Arc<R>,
    ) -> (Self, impl Future<Output = ()> + use<B, C, R, O>);
    pub async fn submit(
        &self,
        writes: Vec<Entry<O>>,
        op: Option<PlanOp>,
        rows: Option<Rows>,
    ) -> Answer<O>;
    pub fn prepared(
        &self,
        doc: DocId,
        plan: crate::document::PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    );
}
impl<O> Clone for CoordinatorHandle<O>;

pub trait Documents<O> {
    fn send(&self, doc: DocId, input: DocumentInput<O>);
}

pub enum Input<O> {
    Submit {
        writes: Vec<Entry<O>>,
        op: Option<PlanOp>,
        rows: Option<Rows>,
        reply: oneshot::Sender<Answer<O>>,
    },
    Prepared {
        doc: DocId,
        plan: crate::document::PlanId,
        result: Result<PlanPrepared<O>, Rejected<O>>,
    },
}
```

## big_hive::declared

```rust
pub static HIVE_ACCESS: std::sync::LazyLock<Namespace> = _;
pub static HIVE_ARRIVALS: std::sync::LazyLock<Namespace> = _;
pub static HIVE_DOCS: std::sync::LazyLock<Namespace> = _;
pub static HIVE_HEADS: std::sync::LazyLock<Namespace> = _;

#[derive(Debug, Clone, Copy, Default)]
pub struct GroupPartPolicy { /* private fields */ }
impl<X: QueryExecutor> AccessPolicy<X> for GroupPartPolicy;

pub trait HiveNamespaces<D: SqliteDb> {
    fn docs(&self) -> HivePartStore<D>;
    fn heads(&self) -> HivePartStore<D>;
    fn access(&self) -> HivePartStore<D>;
    fn arrivals(&self) -> HivePartStore<D>;
}

pub type HivePartStore<D> = NamespacedStore<D>;
impl<D: SqliteDb> HiveNamespaces<D> for HivePartStore<D>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionState {
    Backfilling,
    Rescanning,
    Ready,
    Retiring,
}

pub async fn open_parts<D: SqliteDb>(
    db: D,
    clock: big_automata::kit::Clock,
    rng: big_automata::kit::Rng,
) -> Res<HivePartStore<D>>;
```

## big_hive::document

```rust
pub use web_time::Instant;

#[derive(Clone)]
pub struct ActorOf(_);
impl ActorOf {
    pub fn new(of: impl Fn(IndividualId) -> ActorId + Send + Sync + 'static) -> Self;
    pub fn of(&self, by: IndividualId) -> ActorId;
}
impl std::fmt::Debug for ActorOf;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    pub boundary: Vec<ChangeHash>,
    pub checkpoints: Vec<ChangeHash>,
    pub bytes: Vec<u8>,
}

pub type CallId = u64;

#[derive(Debug, Clone, PartialEq)]
pub enum Command<O> {
    Hydrate { call: CallId },
    Decrypt { call: CallId, heads: Vec<ChangeHash>, rev: Rev },
    PrepareEncrypt { call: CallId, by: IndividualId, changes: Vec<Draft> },
    Commit { call: CallId, plan: Plan },
    SettleEncrypt { token: u64, applied: bool },
    Prepared { plan: PlanId, result: Result<PlanPrepared<O>, Rejected<O>> },
    Reply { ticket: Ticket, result: Result<O, Rejected<O>> },
    Wrote { ticket: Ticket, result: Result<Written<O>, Rejected<O>> },
    Ingested { ticket: Ticket, result: Result<Vec<ChangeHash>, Rejected<O>> },
    Notify { origin: Origin, heads: Vec<ChangeHash> },
    PublishFrontier { call: CallId, heads: Vec<ChangeHash>, rev: Rev, epoch: Epoch },
    Cancel { call: CallId },
    NewActor { call: CallId, by: IndividualId },
    Cover { call: CallId },
    Audit { call: CallId },
    Evictable,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub idle_ttl: Duration,
    pub min_backoff: Duration,
    pub max_backoff: Duration,
    pub max_stale_retries: u32,
    pub depth: fn(CommitId) -> Depth,
    /* private fields */
}
impl Default for Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ContentRef(pub [u8; 32]);

pub struct Document<O> { /* private fields */ }
impl<O> Document<O> {
    pub fn new(config: Config, start: Start) -> Self;
    pub fn generation(&self) -> u64;
    pub fn opened(&mut self) -> Handle;
    pub fn handle_dropped(&mut self, handle: Handle);
    pub fn interest_acquired(&mut self);
    pub fn interest_released(&mut self);
    pub fn write(
        &mut self,
        ticket: Ticket,
        handle: Handle,
        by: IndividualId,
        edit: Edit<O>,
    );
    pub fn ingest(&mut self, ticket: Ticket, by: IndividualId, changes: Vec<Change>);
    pub fn read(&mut self, ticket: Ticket, handle: Handle, op: ReadOp<O>);
    pub fn try_read(&mut self, ticket: Ticket, handle: Handle, op: ReadOp<O>);
    pub fn ask(&mut self, ticket: Ticket, handle: Handle, read: Read<O>, wait: bool);
    pub fn actor_assigned(&mut self, call: CallId, actor: ActorId);
    pub fn tree_changed(&mut self, rev: Rev);
    pub fn epoch_moved(&mut self, readable: bool, epoch: Epoch);
    pub fn heads_moved(&mut self, publishes: bool);
    pub fn audited(&mut self, call: CallId, outcome: Outcome<bool>);
    pub fn prepare(&mut self, plan: PlanId, by: IndividualId, edit: Edit<O>);
    pub fn prepare_work(&mut self, plan: PlanId, by: IndividualId, work: Work<O>);
    pub fn prepare_ingest(
        &mut self,
        plan: PlanId,
        by: IndividualId,
        changes: Vec<Change>,
    );
    pub fn apply(&mut self, plan: PlanId, landed: Landed);
    pub fn abort(&mut self, plan: PlanId);
    pub fn hydrated(&mut self, call: CallId, outcome: Outcome<Materialized>);
    pub fn decrypted(&mut self, call: CallId, outcome: Outcome<Materialized>);
    pub fn encrypted(&mut self, call: CallId, outcome: Outcome<EncryptedBatch>);
    pub fn committed(&mut self, call: CallId, outcome: Outcome<Landed>);
    pub fn covered(&mut self, call: CallId, outcome: Outcome<()>);
    pub fn published(&mut self, call: CallId, outcome: Outcome<()>);
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<O>>);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn evictable(&self) -> bool;
    pub fn missing(&self) -> &[ContentRef];
    pub fn catching_up(&self) -> bool;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draft {
    pub bytes: Vec<u8>,
    pub fragment: Option<Bundle>,
}

pub struct Edit<O> { /* private fields */ }
impl<O> Edit<O> {
    pub fn new(
        op: impl FnOnce(&mut Transaction<'_>) -> Result<O, OpError<O>> + Send + 'static,
    ) -> Self;
    pub fn if_heads(mut self, heads: Vec<ChangeHash>) -> Self;
    pub fn at(mut self, heads: Vec<ChangeHash>) -> Self;
    pub fn commit_with(mut self, options: CommitOptions) -> Self;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncryptedBatch {
    pub token: u64,
    pub ciphertexts: Vec<Vec<u8>>,
    pub epoch: Epoch,
    pub fragments: Vec<Option<Vec<u8>>>,
}

pub type Epoch = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierRow {
    pub heads: Vec<ChangeHash>,
    pub if_prior_rev: Rev,
    pub epoch: Epoch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Handle {
    pub generation: u64,
    pub id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Landed {
    pub rev: Rev,
    pub prior_rev: Rev,
}

#[derive(Debug, Clone)]
pub struct Materialized {
    pub changes: Vec<Change>,
    pub bundles: Vec<Vec<u8>>,
    pub rev: Rev,
    pub frontier: crate::executor::Frontier,
    pub blocked: Vec<ContentRef>,
    pub withheld: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotYet {
    Hydrating,
    Parked,
    Writing,
}

#[derive(Debug)]
pub enum OpError<O> {
    Automerge(AutomergeError),
    Typed(O),
}
impl<O> From<AutomergeError> for OpError<O>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    Local,
    Remote,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome<T> {
    Done(T),
    Failed,
    Denied,
    Cancelled,
    Stale { doc: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub batch: EncryptedBatch,
    pub frontier: Option<FrontierRow>,
    pub if_epoch: Option<Epoch>,
    pub heads: Vec<ChangeHash>,
}

pub type PlanId = u64;

#[derive(Debug, Clone, PartialEq)]
pub struct PlanPrepared<O> {
    pub changes: Vec<Draft>,
    pub frontier: Option<FrontierRow>,
    pub out: Option<O>,
    pub heads: Vec<ChangeHash>,
}

pub enum Read<O> {
    Doc(ReadOp<O>),
    At { heads: Vec<ChangeHash>, op: ReadAtOp<O> },
}

pub type ReadAtOp<O> = Box<
    dyn FnOnce(&mut automerge::transaction::Transaction<'_>) -> O + Send,
>;

pub type ReadOp<O> = Box<dyn FnOnce(&automerge::Automerge) -> O + Send>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rejected<O> {
    StaleHandle,
    Unreadable,
    Parked,
    Op(String),
    Aborted(O),
    UnknownHeads(Vec<ChangeHash>),
    HeadsMoved { live: Vec<ChangeHash> },
    MissingDependencies(Vec<ChangeHash>),
    Denied,
    NotYet(NotYet),
    Failed,
    Stale,
}
impl<O> Rejected<O> {
    pub fn map_aborted<P>(self, convert: impl FnOnce(O) -> P) -> Rejected<P>;
}

#[derive(Debug, Clone)]
pub struct Start {
    pub generation: u64,
    pub actors: ActorOf,
    pub readable: bool,
    pub heads: bool,
    pub known_rev: Rev,
    pub frontier_rev: Rev,
    pub epoch: Epoch,
    pub frontier_epoch: Epoch,
}

pub type Ticket = u64;

pub enum Work<O> {
    Op(Edit<O>),
    Changes(Vec<Change>),
}
impl<O> std::fmt::Debug for Work<O>;

#[derive(Debug, Clone, PartialEq)]
pub struct Written<T> {
    pub out: T,
    pub heads: Vec<ChangeHash>,
}
```

## big_hive::document::driver

```rust
#[derive(Debug, Clone)]
pub struct Config {
    pub machine: super::Config,
    pub notifications: usize,
    pub observer: crate::Observer,
}
impl Default for Config;

pub struct DocumentHandle<O> { /* private fields */ }
impl<O> DocumentHandle<O> {
    pub fn start<B: Backend, C: Cipher>(
        config: Config,
        clock: Clock,
        doc: DocId,
        start: Start,
        backend: Arc<B>,
        cipher: Arc<C>,
        plans: CoordinatorHandle<O>,
        reports: Reports,
    ) -> (Self, impl Future<Output = ()> + use<B, C, O>);
    pub fn send(&self, input: Input<O>);
    pub async fn open(&self) -> Handle;
    pub fn close(&self, handle: Handle);
    pub async fn write(
        &self,
        handle: Handle,
        by: IndividualId,
        edit: Edit<O>,
    ) -> Result<Written<O>, Rejected<O>>;
    pub async fn read(&self, handle: Handle, op: ReadOp<O>) -> Result<O, Rejected<O>>;
    pub async fn try_read(
        &self,
        handle: Handle,
        op: ReadOp<O>,
    ) -> Result<O, Rejected<O>>;
    pub async fn read_at(
        &self,
        handle: Handle,
        heads: Vec<ChangeHash>,
        op: ReadAtOp<O>,
        wait: bool,
    ) -> Result<O, Rejected<O>>;
    pub async fn ingest(
        &self,
        by: IndividualId,
        changes: Vec<Change>,
    ) -> Result<Vec<ChangeHash>, Rejected<O>>;
    pub fn skipped_items(&self) -> usize;
    pub fn subscribe(&self) -> broadcast::Receiver<Notified>;
}
impl<O> Clone for DocumentHandle<O>;

pub enum Input<O> {
    Open(oneshot::Sender<Handle>),
    Close(Handle),
    Write { handle: Handle, by: IndividualId, edit: Edit<O>, reply: WriteReply<O> },
    Read { handle: Handle, read: Read<O>, wait: bool, reply: Reply<O> },
    Ingest {
        by: IndividualId,
        changes: Vec<Change>,
        reply: oneshot::Sender<Result<Vec<ChangeHash>, Rejected<O>>>,
    },
    Notice(Notice),
    ActorAssigned { call: CallId, actor: ActorId },
    Prepare { plan: PlanId, by: IndividualId, work: Work<O> },
    Apply { plan: PlanId, landed: Landed },
    Abort { plan: PlanId },
    Stop,
}
impl<O> std::fmt::Debug for Input<O>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notified {
    pub origin: Origin,
    pub heads: Vec<ChangeHash>,
}

pub type Reply<O> = oneshot::Sender<Result<O, Rejected<O>>>;

pub type Reports = async_channel::Sender<(DocId, u64, Report)>;

pub type WriteReply<O> = oneshot::Sender<Result<Written<O>, Rejected<O>>>;
```

## big_hive::ephemeral

```rust
pub use subduction_ephemeral::config::EphemeralConfig;
pub use subduction_ephemeral::policy::OpenEphemeralPolicy;
pub use subduction_ephemeral::topic::Topic;

pub struct Ephemeral<C: Clone + 'static, P: EphemeralPolicy<Sendable>, Sp> { /* private fields */ }
impl<C, P, Sp> Ephemeral<C, P, Sp>
where
    C: Connection<Sendable, EphemeralMessage> + Clone + Send + Sync + 'static,
    P: EphemeralPolicy<Sendable> + Clone + Send + Sync + 'static,
    P::SubscribeDisallowed: Send + 'static,
    P::PublishDisallowed: Send + 'static,
    <C as Connection<Sendable, EphemeralMessage>>::SendError: Send + 'static,
    Sp: Spawn<Sendable> + Clone + Send + Sync + 'static,
{
    pub fn new(
        handler: EphemeralHandler<Sendable, C, P, WallClock, Sp>,
        signer: MemorySigner,
        events: Receiver<EphemeralEvent>,
        wall: WallClock,
        rng: big_automata::kit::Rng,
    ) -> (Self, impl Future<Output = ()> + Send + use<C, P, Sp>);
    pub async fn publish(&self, topic: Topic, payload: Vec<u8>);
    pub async fn subscribe(&self, filter: Filter) -> Subscription;
    pub async fn reevaluate(&self, topics: Vec<Topic>);
    pub async fn peer_connected(&self, session: Session);
}
impl<C, P, Sp> Clone for Ephemeral<C, P, Sp>
where
    C: Clone + 'static,
    P: EphemeralPolicy<Sendable> + Clone,
    Sp: Clone;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub topic: Topic,
    pub sender: PeerId,
    pub nonce: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filter {
    pub topic: Topic,
    pub sender: Option<PeerId>,
}
impl Filter {
    pub const fn new(topic: Topic) -> Self;
    pub const fn from_sender(mut self, sender: PeerId) -> Self;
}

#[derive(Clone)]
pub struct KeylineEphemeralPolicy<K, N> { /* private fields */ }
impl<K, N> KeylineEphemeralPolicy<K, N> {
    pub fn new(keyline: K, docs: N, local: Identifier) -> Self;
}

#[derive(Debug, thiserror::Error)]
pub struct NoStanding {
    pub peer: PeerId,
    pub topic: Topic,
}

#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    NoKey { topic: Topic },
}

pub struct Subscription { /* private fields */ }
impl Subscription {
    pub async fn recv(&self) -> Option<Event>;
}
impl Drop for Subscription;

#[derive(Clone)]
pub struct WallClock(_);
impl WallClock {
    pub fn new(seconds: impl Fn() -> u64 + Send + Sync + 'static) -> Self;
    pub fn system() -> Self;
    pub fn secs(&self) -> u64;
    pub fn now_ms(&self) -> i64;
}
impl Clock for WallClock;
impl std::fmt::Debug for WallClock;
```

## big_hive::executor

```rust
pub struct CommitPlan<T: ContentRef, W> {
    pub docs: Vec<DocCommit>,
    pub certificates: Vec<VerifiedCertificate<W>>,
    pub keyhive: BTreeMap<IndividualId, KeyhiveRows<T>>,
    pub content_heads: Vec<(DocumentId, Vec<T>)>,
    pub parts: PartRows,
    pub rows: Option<Rows>,
}
impl<T: ContentRef, W> CommitPlan<T, W> {
    pub fn new() -> Self;
    pub fn keyhive_of(&mut self, who: IndividualId) -> &mut KeyhiveRows<T>;
}
impl<T: ContentRef, W> Default for CommitPlan<T, W>;

pub struct DocCommit {
    pub doc: DocId,
    pub tree: SedimentreeId,
    pub commits: Vec<Save<LooseCommit>>,
    pub fragments: Vec<Save<Fragment>>,
    pub frontier: Option<FrontierWrite>,
    pub keyhive_doc: DocumentId,
    pub if_epoch: Option<Epoch>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocReport {
    pub doc: DocId,
    pub landed: Landed,
    pub frontier: FrontierOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Executed {
    pub docs: Vec<DocReport>,
    pub tree_rev: Option<Rev>,
    pub parts_rev: Option<Rev>,
}
impl Executed {
    pub fn landed(&self) -> Vec<(DocId, Landed)>;
}

pub struct Executor<D: SqliteDb, M, T, W> { /* private fields */ }
impl<D, M, T, W> Executor<D, M, T, W>
where
    D: SqliteDb,
    M: DepthMetric,
    T: ContentRef,
    W: Encode + Decode,
{
    pub fn new(
        trees: SedimentreeStore<D, M>,
        keyline: SqliteKeyline<W, D>,
        stores: Stores<T, D>,
        parts: HivePartStore<D>,
    ) -> Self;
    pub fn scoped(mut self, heads: ScopeWatch) -> Self;
    pub async fn align_or_trap(&self, docs: &[(ObjKey, ObjKey)], trap: &Trap);
    pub async fn align_heads(&self, docs: &[(ObjKey, ObjKey)]) -> Result<(), Fault>;
    pub async fn run_or_trap(&self, plan: CommitPlan<T, W>, trap: &Trap) -> Verdict;
    pub async fn execute(&self, plan: CommitPlan<T, W>) -> Result<Verdict, Fault>;
}

#[derive(Debug, thiserror::Error)]
pub struct Fault {
    pub stage: Stage,
    /* private fields */
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Frontier {
    pub heads: Vec<ChangeHash>,
    pub rev: Rev,
    pub epoch: Epoch,
}
impl Frontier {
    pub fn to_payload(&self) -> ObjPayload;
    pub fn from_payload(payload: &ObjPayload) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontierOutcome {
    Absent,
    Written,
    Stale,
    OutOfScope,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontierWrite {
    pub obj: ObjKey,
    pub like: ObjKey,
    pub heads: Vec<ChangeHash>,
    pub if_prior_rev: Rev,
    pub epoch: Epoch,
}

#[derive(Clone)]
pub struct KeyhiveRows<T: ContentRef> {
    pub key_pairs: Vec<(ShareKey, ShareSecretKey)>,
    pub prekey_ops: Vec<(IndividualId, Vec<Arc<KeyOp>>)>,
    pub cgka_ops: Vec<(DocumentId, Vec<Arc<Verified<CgkaOperation>>>)>,
    pub content_heads: Vec<(DocumentId, Vec<T>)>,
    pub content_keys: Vec<(DocumentId, T, SymmetricKey)>,
    pub pending_put: Vec<StaticEvent<T>>,
    pub pending_drop: Vec<Digest<StaticEvent<T>>>,
}
impl<T: ContentRef> Default for KeyhiveRows<T>;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartRows {
    pub add: Vec<(ObjKey, PartKey)>,
    pub remove: Vec<(ObjKey, PartKey)>,
}

#[derive(Clone)]
pub struct Rows(_);
impl Rows {
    pub fn new<D: SqliteDb>(
        run: impl for<'a> Fn(
            &'a D::Write,
        ) -> futures::future::BoxFuture<'a, Result<(), ()>> + Send + Sync + 'static,
    ) -> Self;
}
impl std::fmt::Debug for Rows;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Begin,
    Epoch,
    Certificates,
    Keyhive,
    Tree,
    Frontier,
    Membership,
    Commit,
    Rollback,
}

pub enum Stop {
    Stale(DocId),
    Rows,
    Fault(Fault),
}
impl From<Fault> for Stop;

pub type Stores<T, D> = Arc<
    dyn Fn(IndividualId) -> SqliteKeyhiveStore<T, D> + Send + Sync,
>;

#[derive(Clone)]
pub struct Trap { /* private fields */ }
impl Trap {
    pub fn new() -> (Self, mpsc::Receiver<Fault>);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Committed(Executed),
    RowsAborted,
    Stale { doc: DocId },
}

pub struct Written<W> { /* private fields */ }

pub fn frontier_all_part() -> PartKey;
pub fn frontier_part(group: &PartKey) -> PartKey;
```

## big_hive::facade

```rust
pub use crate::document::NotYet;
pub use crate::document::driver::Notified;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcceptLimits {
    pub total: usize,
    pub per_peer: usize,
}
impl Default for AcceptLimits;

#[derive(Clone)]
pub struct ActorBase(_);
impl ActorBase {
    pub fn new(
        base: impl Fn(
            IndividualId,
            DocumentId,
        ) -> automerge::ActorId + Send + Sync + 'static,
    ) -> Self;
}
impl std::fmt::Debug for ActorBase;

pub struct Admission { /* private fields */ }
impl Drop for Admission;

#[derive(Debug, Clone, Copy)]
pub struct Backoff {
    pub min: Duration,
    pub max: Duration,
}
impl Default for Backoff;

pub struct BigDocHandle<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> BigDocHandle<D> {
    pub fn document_id(&self) -> DocumentId;
    pub fn interest(&mut self) -> Option<&mut Interest<D>>;
    pub async fn read<R, F>(&self, operation: F) -> Result<R, Rejected<Output>>
    where
        R: Send + 'static,
        F: FnOnce(&automerge::Automerge) -> R + Send + 'static;
    pub async fn try_read<R, F>(&self, operation: F) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&automerge::Automerge) -> R + Send + 'static;
    pub async fn read_at<R, F>(
        &self,
        heads: Vec<automerge::ChangeHash>,
        operation: F,
    ) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&mut automerge::transaction::Transaction<'_>) -> R + Send + 'static;
    pub async fn try_read_at<R, F>(
        &self,
        heads: Vec<automerge::ChangeHash>,
        operation: F,
    ) -> Result<R, ReadError>
    where
        R: Send + 'static,
        F: FnOnce(&mut automerge::transaction::Transaction<'_>) -> R + Send + 'static;
    pub async fn export(&self) -> Result<Vec<u8>, Rejected<Output>>;
    pub async fn edit<R, E>(
        &self,
        by: IndividualId,
        edit: DocEdit<R, E>,
    ) -> Result<Edited<R>, PlanError<E, Infallible>>
    where
        R: Send + 'static,
        E: Send + 'static;
    pub async fn ingest(
        &self,
        by: IndividualId,
        changes: Vec<automerge::Change>,
    ) -> Result<Edited<()>, PlanError<Output, Infallible>>;
    pub async fn subscribe(&self) -> broadcast::Receiver<Notified>;
    pub async fn is_held(&self) -> bool;
    pub async fn availability(&self) -> Availability;
    pub async fn ready(&self) -> Result<(), Draining>;
}
impl<D: SqliteDb> Drop for BigDocHandle<D>;

pub struct BigHive<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> BigHive<D> {
    pub fn migrations() -> [(&'static str, &'static [Migration<'static>]); 4];
    pub async fn open<E: Embedder<Db = D>>(
        embedder: Arc<E>,
        mut config: Config,
    ) -> Arc<Self>;
    pub fn set_automerge_heads_scope(&self, scope: GroupScope);
    pub fn automerge_heads_scope(&self) -> GroupScope;
    pub async fn until_evicted(&self);
    pub async fn add_namespace(
        &self,
        namespace: Namespace,
        holding: Holding<SharedPolicy<D::Read>>,
    ) -> HivePartStore<D>;
    pub fn automerge_heads_part_store(&self) -> HivePartStore<D>;
    pub fn access_part_store(&self) -> HivePartStore<D>;
    pub async fn index_group_parts(&self, principals: &[Identifier]);
    pub async fn group_parts_ready(&self);
    pub async fn unindex_group_parts(&self, principals: &[Identifier]);
    pub fn access_part() -> PartKey;
    #[cfg(any(test, feature = "test-support"))]
    pub async fn tree_heads(
        &self,
        document_id: &DocumentId,
    ) -> Option<
        std::collections::BTreeSet<sedimentree_core::loose_commit::id::CommitId>,
    >;
    #[cfg(any(test, feature = "test-support"))]
    pub fn crash(&self);
    pub async fn shutdown(self: Arc<Self>);
    pub async fn register_individual(
        &self,
        who: IndividualId,
    ) -> Result<(), KeyUnavailable>;
    pub async fn unregister_individual(&self, who: IndividualId);
    pub fn individuals(&self) -> Vec<IndividualId>;
    pub async fn individuals_with_access(
        &self,
        docs: &[DocumentId],
        at_least: Power,
    ) -> Vec<Vec<(IndividualId, Power)>>;
    pub async fn known_as(&self, id: Identifier) -> Option<Known>;
    pub async fn members_of(
        &self,
        resources: &[Identifier],
        reach: Reach,
    ) -> BTreeMap<Identifier, BTreeMap<Identifier, Power>>;
    pub async fn keyhive_events_for(
        &self,
        of: IndividualId,
        agent: Identifier,
    ) -> std::collections::BTreeSet<[u8; 32]>;
    pub fn reserve_doc(&self) -> DocReservation;
    pub fn reserve_group(&self) -> GroupReservation;
    pub async fn create_doc(
        &self,
        by: IndividualId,
        new: NewDoc<'_>,
    ) -> Result<DocumentId, CreateError>;
    pub fn doc_ids(&self) -> Vec<DocumentId>;
    pub async fn get_doc(
        self: &Arc<Self>,
        document_id: &DocumentId,
        options: OpenOptions,
    ) -> Result<BigDocHandle<D>, Draining>;
    pub async fn doc_head_state(
        &self,
        document_id: &DocumentId,
    ) -> Option<DocHeadState>;
    pub async fn grant_doc_access(
        &self,
        by: IndividualId,
        doc_id: DocumentId,
        principal: Identifier,
        access: Power,
    ) -> Result<(), MembershipError>;
    pub async fn revoke_doc_access(
        &self,
        by: IndividualId,
        doc_id: DocumentId,
        principal: Identifier,
    ) -> Result<(), MembershipError>;
    pub async fn create_group_with_parents(
        &self,
        by: IndividualId,
        parents: Vec<Identifier>,
    ) -> Result<GroupId, MembershipError>;
    pub async fn add_member_to_group(
        &self,
        by: IndividualId,
        member: Identifier,
        group: GroupId,
        access: Power,
    ) -> Result<(), MembershipError>;
    pub async fn remove_member_from_group(
        &self,
        by: IndividualId,
        member: Identifier,
        group: GroupId,
    ) -> Result<(), MembershipError>;
    pub fn moves(&self) -> tokio::sync::watch::Receiver<u64>;
    pub async fn standing(
        &self,
        subject: Identifier,
        keys: &[Identifier],
    ) -> Vec<Option<Power>>;
    pub async fn standing_over(
        &self,
        asks: &[(Identifier, Identifier)],
    ) -> Vec<Option<Power>>;
    pub async fn delegations_about(
        &self,
        subjects: &[Identifier],
    ) -> BTreeMap<Identifier, Vec<Delegated>>;
    pub async fn supplies_into(&self, audience: Identifier) -> Vec<Delegated>;
    pub async fn certificate_version(&self) -> Version;
    pub async fn revocation_signers(
        &self,
        subject: Identifier,
        audience: Identifier,
    ) -> BTreeMap<Digest<Delegation>, BTreeSet<Identifier>>;
    pub async fn certificates_after(&self, after: u64, limit: usize) -> Page;
    pub async fn interest(
        self: &Arc<Self>,
        by: IndividualId,
        subject: Subject,
    ) -> Result<Interest<D>, Draining>;
    pub fn interests(
        &self,
        by: IndividualId,
    ) -> watch::Receiver<Arc<BTreeSet<Subject>>>;
    pub async fn availability(
        &self,
        by: IndividualId,
        subject: &Subject,
    ) -> Availability;
    pub async fn local_keyhive_contact_card(&self, of: IndividualId) -> ContactCard;
    pub async fn keyhive_events_of(
        &self,
        of: IndividualId,
        agent: Identifier,
    ) -> Vec<Vec<u8>>;
    pub async fn keyhive_doc_events_of(
        &self,
        of: IndividualId,
        doc: Identifier,
    ) -> Vec<Vec<u8>>;
    pub async fn keyhive_root_edge_of(
        &self,
        of: IndividualId,
        subject: Identifier,
    ) -> Option<Vec<u8>>;
    pub async fn welcome_keyhive_events(
        &self,
        by: IndividualId,
        group: Identifier,
        device: Identifier,
        events: &[Vec<u8>],
    ) -> Result<(), MembershipError>;
    pub async fn welcome_doc_events(
        &self,
        by: IndividualId,
        doc: Identifier,
        proxy: Identifier,
        shared: Identifier,
        events: &[Vec<u8>],
    ) -> Result<(), MembershipError>;
    pub async fn welcome_root_edge(
        &self,
        by: IndividualId,
        subject: Identifier,
        event: &[u8],
    ) -> Result<(), MembershipError>;
    pub async fn receive_keyhive_contact_card(
        &self,
        by: IndividualId,
        card: &ContactCard,
    ) -> Result<(), MembershipError>;
    pub async fn agent_access_on(
        &self,
        agent: Identifier,
        resource: Identifier,
    ) -> Option<Power>;
    pub async fn serve(
        self: &Arc<Self>,
        as_: IndividualId,
    ) -> Result<ServingNode<D>, KeyUnavailable>;
    pub async fn write_docs<E: Send + 'static>(
        &self,
        plan: Plan<D, E>,
    ) -> Result<PlanOutputs, PlanError<E, E>>;
    pub async fn sign_as(
        &self,
        by: IndividualId,
        message: &[u8],
    ) -> Result<[u8; 64], KeyUnavailable>;
    pub async fn register_imported_individual(
        &self,
        bundle: &PrekeyBundle,
        frozen: bool,
    ) -> Result<IndividualId, KeyUnavailable>;
    pub async fn export_prekey_bundle(
        &self,
        who: IndividualId,
    ) -> Result<PrekeyBundle, KeyUnavailable>;
    pub fn is_frozen_individual(&self, who: IndividualId) -> bool;
    pub async fn sync_doc_with_peer(
        &self,
        by: IndividualId,
        doc: DocumentId,
        peer: Identifier,
    ) -> Result<SyncDocReceipt, SyncDocError>;
    pub async fn sync_keyhive_with_peer(
        &self,
        by: IndividualId,
        peer: Identifier,
    ) -> Result<(), SyncKeyhiveError>;
    pub async fn doc_freshness(&self, document_id: &DocumentId) -> Option<DocFreshness>;
    pub async fn mark_doc_stale(&self, document_id: &DocumentId);
    pub async fn last_full_sync(
        &self,
        by: IndividualId,
        peer: Identifier,
    ) -> Option<i64>;
}

#[derive(Debug, Clone, Default)]
pub struct Config {
    pub hub: crate::hub::driver::Config,
    pub coordinator: coordinator::Config,
    pub keyhive: crate::keyhive_driver::Config,
    pub backoff: Backoff,
    pub accept: AcceptLimits,
    pub actor_base: Option<ActorBase>,
    pub automerge_heads_scope: GroupScope,
    pub group_parts: crate::group_parts::Config,
}

#[derive(Debug, Clone)]
pub struct Connection {
    pub peer: Identifier,
    /* private fields */
}
impl Connection {
    pub async fn ended(&self) -> Ended;
    pub fn is_closed(&self) -> bool;
}
impl Eq for Connection;
impl PartialEq for Connection;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CreateError {
    Refused,
    Draining,
    Unstorable,
}
impl From<MembershipError> for CreateError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct Disconnected;

pub struct DocEdit<R, E = Infallible> { /* private fields */ }
impl<R: Send + 'static, E: Send + 'static> DocEdit<R, E> {
    pub fn new(
        op: impl FnOnce(&mut Transaction<'_>) -> Result<R, OpError<E>> + Send + 'static,
    ) -> Self;
    pub fn at(mut self, heads: Vec<ChangeHash>) -> Self;
    pub fn if_heads(mut self, heads: Vec<ChangeHash>) -> Self;
    pub fn refuse_absent(mut self) -> Self;
    pub fn commit_with(mut self, options: CommitOptions) -> Self;
}
impl<R: Send + 'static> DocEdit<R, Infallible> {
    pub fn plain(
        op: impl FnOnce(
            &mut Transaction<'_>,
        ) -> Result<R, AutomergeError> + Send + 'static,
    ) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DocFreshness {
    pub source_peer: Option<Identifier>,
    pub stale: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocHeadState {
    pub tree_rev: Rev,
    pub automerge_heads_rev: Rev,
    pub automerge_heads_epoch: Epoch,
    pub loose_commits: usize,
    pub fragments: usize,
}

pub struct DocReservation { /* private fields */ }
impl DocReservation {
    pub fn id(&self) -> DocumentId;
}
impl std::fmt::Debug for DocReservation;

#[derive(Debug, Clone, PartialEq)]
pub struct Edited<R> {
    pub value: R,
    pub heads: Vec<ChangeHash>,
}

pub trait Embedder: Send + Sync + 'static {
    type Db: SqliteDb;
    type Keks: KekSource + Clone;
    type Rng: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static;
    fn db(&self) -> Self::Db;
    fn clock(&self) -> Clock;
    fn wall(&self) -> crate::ephemeral::WallClock;
    fn observer(&self) -> crate::Observer { .. }
    fn rng(&self) -> Self::Rng;
    fn seed(&self, who: IndividualId) -> BoxFuture<'_, Result<Seed, KeyUnavailable>>;
    fn keks(
        &self,
        who: IndividualId,
    ) -> BoxFuture<'_, Result<Self::Keks, KeyUnavailable>>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    Transport(String),
    SessionDropped,
    Replaced,
    Closed,
    Shutdown,
}

pub struct GroupReservation { /* private fields */ }
impl GroupReservation {
    pub fn id(&self) -> GroupId;
}
impl std::fmt::Debug for GroupReservation;

pub struct Interest<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> Interest<D> {
    pub fn subject(&self) -> &Subject;
    pub async fn availability(&self) -> Availability;
    pub async fn changed(&mut self) -> Result<(), Draining>;
    pub async fn ready(&mut self) -> Result<(), Draining>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Known {
    Agent,
    Delegated,
    Document,
}

#[derive(Debug, Clone, Default)]
pub struct MembershipBatch { /* private fields */ }
impl MembershipBatch {
    pub fn new() -> Self;
    pub fn found_group(
        &mut self,
        roots: Roots,
        reservation: Option<&crate::GroupReservation>,
    ) -> GroupRef;
    pub fn annotate_at(
        &mut self,
        version: keyline::contract::Version,
        decide: impl for<'a> Fn(
            &'a dyn AfterMembership,
        ) -> BoxFuture<'a, Option<Vec<Annotation>>> + Send + Sync + 'static,
    ) -> &mut Self;
    pub fn add(
        &mut self,
        who: impl Into<Principal>,
        resource: impl Into<Resource>,
        can: Power,
    ) -> &mut Self;
    pub fn revoke(
        &mut self,
        who: impl Into<Principal>,
        resource: impl Into<Resource>,
        retain_others: bool,
    ) -> &mut Self;
}

#[derive(Debug, thiserror::Error)]
pub enum NetError {
    Handshake(String),
    Refused(String),
    AcceptLimit(String),
}

#[derive(Debug, Default)]
pub struct NewDoc<'a> {
    pub parents: Vec<Identifier>,
    pub roots: Option<Vec<(Principal, Power)>>,
    pub content: Option<automerge::Automerge>,
    pub reservation: Option<&'a DocReservation>,
}

pub struct NodeEphemeral<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> NodeEphemeral<D> {
    pub fn document_topic(&self, doc: DocumentId) -> Option<Topic>;
    pub async fn publish(
        &self,
        topic: Topic,
        payload: Vec<u8>,
    ) -> Result<(), PublishError>;
    pub async fn subscribe(&self, filter: Filter) -> NodeSubscription<D>;
}
impl<D: SqliteDb> Clone for NodeEphemeral<D>;

pub struct NodeSubscription<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> NodeSubscription<D> {
    pub async fn recv(&self) -> Option<ephemeral::Event>;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpenOptions {
    pub interest: Option<IndividualId>,
}
impl OpenOptions {
    pub fn interested(by: IndividualId) -> Self;
}

pub trait PeerRpc: Send + Sync + 'static {
    fn part_summaries(
        &self,
        req: PartSummariesRequest,
    ) -> BoxFuture<
        '_,
        BigSyncRpcResult<Result<PartSummariesResponse, PartSummariesError>>,
    >;
    fn update_replay_session(
        &self,
        req: UpdateSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionUpdated, SessionError>>>;
    fn page_replay_session(
        &self,
        req: PageSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<SessionPage, SessionError>>>;
    fn close_replay_session(
        &self,
        req: CloseSession,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<(), SessionError>>>;
    fn get_changed_buckets(
        &self,
        req: GetChangedBucketsRequest,
    ) -> BoxFuture<
        '_,
        BigSyncRpcResult<Result<GetChangedBucketsResponse, BucketsError>>,
    >;
    fn leaf_buckets(
        &self,
        req: LeafBucketsRequest,
    ) -> BoxFuture<'_, BigSyncRpcResult<Result<LeafBucketsResponse, BucketsError>>>;
}

pub struct Plan<D: SqliteDb, E = Infallible> { /* private fields */ }
impl<D: SqliteDb, E: Send + 'static> Plan<D, E> {
    pub fn new(hive: &Arc<BigHive<D>>) -> Self;
    pub fn with_rows<F>(&mut self, rows: F)
    where
        F: for<'a> Fn(&'a D::Write) -> BoxFuture<'a, Result<(), E>> + Send + Sync
            + 'static;
    pub fn edit<R: Send + 'static>(
        &mut self,
        handle: &BigDocHandle<D>,
        by: IndividualId,
        edit: DocEdit<R, E>,
    ) -> Slot<R>;
    pub fn ingest(
        &mut self,
        handle: &BigDocHandle<D>,
        by: IndividualId,
        changes: Vec<automerge::Change>,
    );
    pub fn found(
        &mut self,
        by: IndividualId,
        new: NewDoc<'_>,
    ) -> Result<DocumentId, CreateError>;
    pub fn memberships(&mut self, by: IndividualId, batch: MembershipBatch);
}

pub struct PlanOutputs { /* private fields */ }
impl PlanOutputs {
    pub fn group(&self, group: GroupRef) -> GroupId;
    pub fn heads<R>(&self, slot: &Slot<R>) -> &[ChangeHash];
    pub fn take<R: Send + 'static>(&mut self, slot: Slot<R>) -> R;
}

#[derive(Clone, PartialEq, Eq)]
pub struct PrekeyBundle { /* private fields */ }
impl PrekeyBundle {
    pub fn mint_single_prekey<R: rand08::CryptoRng + rand08::RngCore>(
        csprng: &mut R,
    ) -> Self;
    pub fn individual_id(&self) -> IndividualId;
    pub fn seed_bytes(&self) -> [u8; 32];
    pub fn contact_card(&self) -> ContactCard;
    pub fn prekey_count(&self) -> usize;
    pub fn to_bytes(&self) -> zeroize::Zeroizing<Vec<u8>>;
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, PrekeyBundleError>;
}
impl std::fmt::Debug for PrekeyBundle;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PrekeyBundleError {
    UnsupportedVersion(u8),
    Decode(DecodeError),
    Verify(VerifyError),
    MismatchedShareKey(ShareKey),
    MismatchedSeed { expected: IndividualId, issuer: IndividualId },
    EmptyPrekeys,
    MissingSecretKey(ShareKey),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    Direct,
    Flattened,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadError {
    NotYet(NotYet),
    Unreadable,
    Absent,
    UnknownHeads(Vec<automerge::ChangeHash>),
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub struct ReplaceError;

pub struct Seed(_);
impl Seed {
    pub fn new(bytes: [u8; 32]) -> Self;
    pub fn as_bytes(&self) -> &[u8; 32];
}
impl std::fmt::Debug for Seed;

pub struct ServingNode<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> ServingNode<D> {
    pub fn restrict_replication(&mut self);
    pub fn replication_slot(&self) -> Arc<tokio::sync::Semaphore>;
    pub async fn replication_budget(
        &self,
        documents: &[DocumentId],
        bytes: u64,
    ) -> tokio::sync::watch::Receiver<bool>;
    pub async fn select_replication(
        &self,
        connection: &Connection,
        documents: &[DocumentId],
    ) -> bool;
    pub fn individual(&self) -> IndividualId;
    pub fn contact_card(&self) -> &ContactCard;
    pub fn ephemeral(&self) -> NodeEphemeral<D>;
    pub fn part_store(&self) -> big_automata_sqlite::SqlitePartStore<D>;
    pub async fn connect<T>(
        &self,
        transport: T,
        rpc: impl PeerRpc,
        peer: Identifier,
    ) -> Result<Connection, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static;
    pub fn admit(&self) -> Result<super::Admission, NetError>;
    pub async fn accept<T>(
        &self,
        mut admission: super::Admission,
        transport: T,
        rpc: impl PeerRpc,
    ) -> Result<Connection, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static;
    pub async fn close_connection(&self, connection: &Connection);
    pub async fn connections(&self, peer: Identifier) -> Vec<Connection>;
    pub async fn replace(
        &self,
        old: &Connection,
        new: &Connection,
    ) -> Result<(), ReplaceError>;
    pub async fn sync_doc_with_peer(
        &self,
        doc: DocumentId,
        peer: Identifier,
    ) -> Result<super::SyncDocReceipt, super::SyncDocError>;
    pub async fn sync_keyhive_with_peer(
        &self,
        peer: Identifier,
    ) -> Result<(), super::SyncKeyhiveError>;
    pub async fn shutdown(self);
    #[cfg(any(test, feature = "test-support"))]
    pub async fn drop_session(&self, peer: Identifier);
}

#[derive(Debug)]
pub struct Slot<R> { /* private fields */ }

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Subject {
    Document(DocumentId),
    Group(GroupId),
    GroupPart(Identifier),
}

#[derive(Debug, thiserror::Error)]
pub enum SyncDocError {
    NotFound,
    Unauthorized,
    Policy { local_state: String },
    Transport(eyre::Report),
    Disconnected,
    Draining,
}
impl From<Disconnected> for SyncDocError;
impl From<Draining> for SyncDocError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SyncDocReceipt {
    Applied,
    Stored,
    Pending { blocked: Vec<ContentRef> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SyncKeyhiveError {
    Disconnected,
    Failed(RoundFailure),
    Draining,
}
impl From<Disconnected> for SyncKeyhiveError;
impl From<Draining> for SyncKeyhiveError;

pub async fn connect_in_memory<D: SqliteDb>(
    dialer: &ServingNode<D>,
    acceptor: &ServingNode<D>,
) -> (Connection, Connection);
```

## big_hive::facade::certificates

```rust
pub use keyline_sqlite::Delegated;
pub use keyline_sqlite::Entry;
pub use keyline_sqlite::Page;
pub use keyline_sqlite::Touched;

pub trait AfterMembership: Sync {
    fn standing<'a>(
        &'a self,
        subject: Identifier,
        keys: &'a [Identifier],
    ) -> BoxFuture<'a, Vec<Option<Power>>>;
    fn conveys<'a>(&'a self, id: Digest<Delegation>) -> BoxFuture<'a, Option<Power>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Annotation {
    Relay { subject: Identifier, audience: Identifier },
    Reverse { target: Digest<Delegation> },
}
```

## big_hive::group_parts

```rust
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub tuning: Tuning,
    pub window: usize,
    pub max_jobs: usize,
    pub batch: Batch,
}
impl Default for Config;

#[derive(Debug, Clone, Copy)]
pub struct Tuning {
    pub chunk: usize,
    pub rescan_over: usize,
    pub page: NonZeroUsize,
}
impl Default for Tuning;
```

## big_hive::heads

```rust
pub fn all_part() -> PartKey;
pub fn doc(key: &ObjKey) -> Option<DocumentId>;
pub fn key(doc: DocumentId) -> ObjKey;
pub fn part(group: &PartKey) -> PartKey;
```

## big_hive::hub

```rust
pub const ACTOR_TAG: usize = 16;

#[derive(Clone)]
pub struct ActorBase(_);
impl ActorBase {
    pub fn new(
        base: impl Fn(DocId, IndividualId) -> ActorId + Send + Sync + 'static,
    ) -> Self;
}
impl Debug for ActorBase;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Missing,
    Pending,
    Parked,
    Ready,
}

#[derive(Debug, Clone, Copy)]
pub struct Boot {
    pub cursor: Rev,
    pub nonce: [u8; 16],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Catch {
    Queued,
    Running,
    Parked,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Command<P, L> {
    StartDocument { doc: DocId, generation: u64, actors: WriterActors },
    StopDocument { doc: DocId, generation: u64 },
    ToDocument { doc: DocId, generation: u64, input: ToDoc },
    SaveCursor { rev: Rev },
    Dial { call: CallId, peer: P, principal: L },
    Close { peer: P, principal: L },
    AddRoute { subject: Subject, peer: P, principal: L },
    RemoveRoute { subject: Subject, peer: P, principal: L },
    StartRound { call: CallId, peer: P, principal: L },
    CancelRound { call: CallId },
    RoundResolved { waiter: Waiter, end: RoundEnd },
    RoundSlow {
        call: CallId,
        peer: P,
        principal: L,
        age: Duration,
        admitted: usize,
        waiting: usize,
    },
    Drained,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub catch_up: usize,
    pub window: usize,
    pub interest_grace: Duration,
    pub slow_round: Duration,
    pub sessions: session::Config,
    pub actor_base: Option<ActorBase>,
}
impl Default for Config;

pub type Connection = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DocView {
    pub generation: Option<u64>,
    pub serving: Option<u64>,
    pub demand: usize,
    pub catch: Option<Catch>,
    pub in_flight: u64,
    pub unsettled: Option<Rev>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct Draining;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochMove {
    pub doc: DocId,
    pub readable: bool,
    pub heads: bool,
    pub tree_rev: Rev,
    pub frontier_rev: Rev,
    pub epoch: Epoch,
    pub frontier_epoch: Epoch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedRow {
    pub doc: DocId,
    pub rev: Rev,
    pub frontier_rev: Rev,
    pub readable: bool,
    pub heads: bool,
    pub epoch_behind: bool,
}

pub struct Hub<P, L> { /* private fields */ }
impl<P, L> Hub<P, L>
where
    P: Ord + Clone + Debug,
    L: Ord + Clone + Debug,
{
    pub fn new(config: Config, boot: Boot) -> Self;
    pub fn demand(&mut self, doc: DocId) -> Result<(), Draining>;
    pub fn undemand(&mut self, doc: DocId);
    pub fn interest_acquired(&mut self, subject: Subject) -> Result<(), Draining>;
    pub fn interest_released(&mut self, subject: Subject);
    pub fn reported(&mut self, doc: DocId, generation: u64, report: Report);
    pub fn feed(&mut self, row: FeedRow);
    pub fn epoch_moved(&mut self, moved: EpochMove);
    pub fn feed_complete(&mut self, through: Rev);
    pub fn drain(&mut self);
    pub fn drained(&self) -> bool;
    pub fn next_due(&self) -> Option<Instant>;
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<P, L>>);
    pub fn doc(&self, doc: DocId) -> DocView;
    pub fn catching_up(&self) -> usize;
    pub fn interest(&self) -> &Interest<Subject, (P, L)>;
    pub fn sessions(&self) -> &Sessions<P, L>;
    pub fn saved_cursor(&self) -> Rev;
    pub fn availability(&self, doc: DocId, held: bool) -> Availability;
    pub fn blocked(&self, doc: DocId) -> Arc<[ContentRef]>;
    pub fn peer_connected(&mut self, peer: P, principal: L, connection: Connection);
    pub fn peer_promoted(&mut self, peer: &P, principal: &L, connection: Connection);
    pub fn peer_disconnected(
        &mut self,
        peer: &P,
        principal: &L,
        connection: Connection,
    );
    pub fn standing(
        &mut self,
        subject: Subject,
        eligible: BTreeMap<(P, L), Tier>,
    ) -> bool;
    pub fn refused(&mut self, subject: Subject, session: (P, L));
    pub fn routed(&self, subject: &Subject) -> Vec<(P, L)>;
    pub fn dialed(&mut self, now: Instant, call: CallId, ok: bool);
    pub fn session_lost(&mut self, now: Instant, peer: P, principal: L);
    pub fn connection_of(&self, peer: &P, principal: &L) -> Option<Connection>;
    pub fn keyhive_wanted(&mut self, peer: &P, principal: &L, waiter: Option<Waiter>);
    pub fn card_received(&mut self, peer: &P);
    pub fn keyhive_cancelled(&mut self, waiter: Waiter);
    pub fn round_done(&mut self, now: Instant, call: CallId, result: RoundResult);
    pub fn admission_advanced(&mut self, head: u64);
    pub fn round_of(&self, peer: &P, principal: &L) -> Option<RoundState>;
}

pub type Name = [u8; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Notice {
    pub tree: Option<Rev>,
    pub readable: Option<bool>,
    pub epoch: Option<Epoch>,
    pub heads: Option<bool>,
    pub acquired: u32,
    pub released: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Report {
    Status(Status),
    Evictable,
    NeedsActor { call: CallId, by: IndividualId },
    Stopped,
    StopRefused,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundEnd {
    Reconciled,
    Failed(RoundFailure),
    NotConnected,
    PeerLost,
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundFailure {
    NoContactCard,
    Unavailable,
    NotStarted,
    PeerFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundResult {
    Done(u64),
    Failed(RoundFailure),
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Settled {
    Applied,
    Stored,
    Pending(Arc<[ContentRef]>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub consumed: u64,
    pub catching_up: bool,
    pub blocked: Option<Arc<[ContentRef]>>,
    pub evictable: bool,
}
impl Status {
    pub fn parked(&self) -> bool;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Subject {
    Doc { by: Name, doc: DocId },
    Absent { by: Name, doc: Name },
    Group { by: Name, group: Name },
    Part { by: Name, part: Name },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToDoc {
    Notice(Notice),
    ActorAssigned { call: CallId, actor: ActorId },
}

pub type Waiter = u64;

#[derive(Clone)]
pub struct WriterActors { /* private fields */ }
impl WriterActors {
    pub fn of(&self, by: IndividualId) -> ActorId;
}
impl Debug for WriterActors;
impl PartialEq for WriterActors;
```

## big_hive::hub::catalog

```rust
pub struct KeylineCatalog<N, D: SqliteDb> { /* private fields */ }
impl<N, D: SqliteDb> KeylineCatalog<N, D> {
    pub fn new(
        docs: N,
        keyline: SqliteKeyline<ContentHeads<Ref>, D>,
        keyhive: Handle,
        parts: HivePartStore<D>,
        heads: ScopeWatch,
        registered: std::sync::Arc<Mutex<BTreeSet<IndividualId>>>,
    ) -> Self;
}
impl<N: Directory, D: SqliteDb> Catalog for KeylineCatalog<N, D>;
impl<N: Directory, D: SqliteDb> Directory for KeylineCatalog<N, D>;
```

## big_hive::hub::driver

```rust
pub trait Catalog: Directory {
    fn readable(&self, docs: &[DocId]) -> impl Future<Output = Vec<bool>>;
    fn heads(&self, docs: &[DocId]) -> impl Future<Output = Vec<bool>>;
    fn writable(
        &self,
        asks: &[(DocId, IndividualId)],
    ) -> impl Future<Output = Vec<bool>>;
    fn standing_over(&self, asks: &[(Name, Name)]) -> impl Future<Output = Vec<bool>>;
}

#[derive(Debug, Clone, Default)]
pub struct Config {
    pub hub: super::Config,
    pub document: crate::document::driver::Config,
    pub observer: crate::Observer,
}

pub struct Held<O, P, L> { /* private fields */ }
impl<O, P, L> Held<O, P, L> {
    pub fn document(&self) -> &DocumentHandle<O>;
}
impl<O, P, L> Drop for Held<O, P, L>;

pub struct HubHandle<O, P, L> { /* private fields */ }
impl<O, P, L> HubHandle<O, P, L> {
    pub async fn start<B, C, K, N, R, S, M, F>(
        config: Config,
        clock: Clock,
        rng: big_automata::kit::Rng,
        backend: Arc<B>,
        cipher: Arc<C>,
        catalog: Arc<K>,
        network: Arc<N>,
        rounds: Arc<R>,
        spawn: S,
        launch: M,
        plans: CoordinatorHandle<O>,
        registry: Arc<Registry<O>>,
    ) -> (Self, impl Future<Output = ()> + use<B, C, K, N, R, S, M, F, O, P, L>)
    where
        B: Backend + 'static,
        C: Cipher + 'static,
        K: Catalog,
        N: Network<P, L>,
        R: Rounds<P, L>,
        S: Spawn,
        M: Fn(
            crate::document::driver::Config,
            Clock,
            DocId,
            Start,
            Arc<B>,
            Arc<C>,
            CoordinatorHandle<O>,
            Reports,
        ) -> (DocumentHandle<O>, F),
        F: Future<Output = ()> + Send + 'static,
        O: 'static,
        P: Ord + Clone + std::fmt::Debug,
        L: Ord + Clone + std::fmt::Debug;
    pub async fn open(&self, doc: DocId) -> Result<Held<O, P, L>, Draining>;
    pub async fn lease(&self, subject: Subject) -> Result<Lease<O, P, L>, Draining>;
    pub fn moves(&self) -> tokio::sync::watch::Receiver<u64>;
    pub async fn submit(&self, writes: Vec<Entry<O>>) -> Result<Answer<O>, Draining>;
    pub async fn submit_with(
        &self,
        mut writes: Vec<Entry<O>>,
        op: Option<PlanOp>,
        rows: Option<Rows>,
    ) -> Result<Answer<O>, Draining>;
    pub async fn availability(&self, subject: Subject) -> Availability;
    pub async fn document_availability(&self, doc: DocId) -> Availability;
    pub async fn ready(&self, doc: DocId) -> Result<(), Draining>;
    pub async fn settled(&self, doc: DocId) -> Result<Settled, Draining>;
    pub fn epoch_moved(&self, docs: Vec<DocId>);
    pub fn scope_moved(&self);
    pub fn readers_moved(&self, docs: Vec<DocId>);
    pub fn peering(&self, input: Peering<P, L>);
    pub fn keyhive_changed(&self, peer: P, principal: L);
    pub fn card_received(&self, peer: P);
    pub async fn reconcile(&self, peer: P, principal: L) -> RoundEnd;
    pub async fn drain(&self);
}
impl<O, P, L> Clone for HubHandle<O, P, L>;

pub struct Lease<O, P, L> { /* private fields */ }
impl<O, P, L> Drop for Lease<O, P, L>;

pub trait Network<P, L> {
    fn dial(&self, peer: P, principal: L) -> impl Future<Output = bool>;
    fn close(&self, peer: P, principal: L);
    fn add_route(&self, subject: Subject, peer: P, principal: L);
    fn remove_route(&self, subject: Subject, peer: P, principal: L);
    fn synced(&self, subject: &Subject, peer: &P, principal: &L) -> bool;
    fn verify(&self, subject: &Subject, peer: &P, principal: &L);
}

#[derive(Debug, Clone)]
pub enum Peering<P, L> {
    Connected { peer: P, default_principal: L, connection: super::Connection },
    Promoted { peer: P, principal: L, connection: super::Connection },
    Disconnected { peer: P, principal: L, connection: super::Connection },
    Standing { subject: Subject, eligible: BTreeMap<(P, L), Tier> },
    Refused { subject: Subject, session: (P, L) },
    SessionLost { peer: P, principal: L },
    NetworkMoved,
    AdmissionAdvanced(u64),
}

pub struct Registry<O> { /* private fields */ }
impl<O> Default for Registry<O>;
impl<O> Documents<O> for Registry<O>;

pub trait Rounds<P, L> {
    fn round(
        &self,
        peer: P,
        principal: L,
    ) -> impl Future<Output = Result<u64, RoundFailure>>;
}

pub trait Spawn {
    fn spawn(&self, future: impl Future<Output = ()> + Send + 'static);
}
```

## big_hive::keyhive_boundary

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentEvents {
    pub events: Vec<(EventHash, Vec<u8>)>,
    pub agent_hashes: BTreeMap<AgentId, BTreeSet<EventHash>>,
}

pub type AgentId = [u8; 32];

#[derive(Debug)]
pub enum Command {
    Hydrate { call: CallId, doc: DocId },
    Encrypt { call: CallId, doc: DocId, changes: Vec<Vec<u8>> },
    Decrypt { call: CallId, doc: DocId, payload: Vec<u8> },
    EpochKey { call: CallId, doc: DocId, epoch: Option<Vec<u8>> },
    Serve { call: CallId, request: ServeRequest },
    ApplyEncrypt { call: CallId, token: u64 },
    DropEncrypt { token: u64 },
    Evict { doc: DocId },
    AcquireLock { call: CallId },
    Begin { call: CallId, batch: bool },
    Run { call: CallId, op: Option<LockedOp>, refill: bool },
    Commit { call: CallId },
    Rollback { call: CallId },
    Reopen { call: CallId },
    ReleaseLock,
    Eligible { call: CallId, session: SessionId, events: BTreeSet<EventId> },
    Notify { session: SessionId, events: Vec<EventId> },
    Told { events: Vec<EventId> },
    Cancel { call: CallId },
    Encrypted { call: CallId, outcome: Outcome<EncryptedBatch> },
    Decrypted { call: CallId, outcome: Outcome<Vec<u8>> },
    EpochKeyed { call: CallId, outcome: Outcome<Option<Vec<u8>>> },
    Served { call: CallId, outcome: Outcome<Served> },
    Reply { ticket: Ticket, result: Result<(), Refused> },
    Trap { during: Step },
}

#[derive(Debug, Clone)]
pub struct Config {
    pub debounce: Duration,
    pub max_delay: Duration,
    pub prekey_floor: usize,
    pub refill_backoff_min: Duration,
    pub refill_backoff_max: Duration,
}
impl Default for Config;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended<T> {
    Done(T),
    Refused,
    StoreFailed,
    Cancelled,
}

pub type EventHash = [u8; 32];

pub type EventId = u64;

pub struct KeyhiveBoundary { /* private fields */ }
impl KeyhiveBoundary {
    pub fn new(config: Config) -> Self;
    pub fn numbering_calls_from(mut self, base: CallId) -> Self;
    pub fn is_quiescent(&self) -> bool;
    pub fn prepare_encrypt(&mut self, call: CallId, doc: DocId, changes: Vec<Vec<u8>>);
    pub fn decrypt(&mut self, call: CallId, doc: DocId, payload: Vec<u8>);
    pub fn epoch_key(&mut self, call: CallId, doc: DocId, epoch: Option<Vec<u8>>);
    pub fn settle_encrypt(&mut self, token: u64, applied: bool);
    pub fn locked(&mut self, ticket: Ticket, op: LockedOp);
    pub fn retry_waiting(&mut self);
    pub fn has_sessions(&self) -> bool;
    pub fn has_card(&self, session: SessionId) -> bool;
    pub fn told_by_sibling(&mut self, events: &[EventId]);
    pub fn holds(&self, doc: DocId) -> bool;
    pub fn evict(&mut self, doc: DocId);
    pub fn session_opened(&mut self, session: SessionId);
    pub fn session_closed(&mut self, session: SessionId);
    pub fn prekeys_remaining(&mut self, left: usize);
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command>);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn is_idle(&self) -> bool;
    pub fn is_trapped(&self) -> bool;
    pub fn hydrated(&mut self, call: CallId, ended: Ended<()>);
    pub fn encrypted(&mut self, call: CallId, ended: Ended<Prepared>);
    pub fn decrypted(&mut self, call: CallId, ended: Ended<Vec<u8>>);
    pub fn epoch_keyed(&mut self, call: CallId, ended: Ended<Option<Vec<u8>>>);
    pub fn applied(&mut self, call: CallId, ended: Ended<()>);
    pub fn lock_acquired(&mut self, call: CallId);
    pub fn began(&mut self, call: CallId, ended: Ended<()>);
    pub fn ran(&mut self, call: CallId, ended: Ended<Report>);
    pub fn committed(&mut self, call: CallId, ended: Ended<()>);
    pub fn rolled_back(&mut self, call: CallId, ended: Ended<()>);
    pub fn reopened(&mut self, call: CallId, ended: Ended<()>);
    pub fn instance_lost(&mut self);
    pub fn eligible(&mut self, call: CallId, ended: Ended<BTreeSet<EventId>>);
    pub fn serve(&mut self, call: CallId, request: ServeRequest);
    pub fn served(&mut self, call: CallId, ended: Ended<Served>);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockedOp {
    Membership(Vec<u8>),
    Ingest { from: SessionId, peer: [u8; 32], events: Vec<u8>, welcome: bool },
    ContactCard { from: SessionId, card: Vec<u8> },
    Found { doc: Option<DocId>, spec: Secret },
    Batch { docs: Vec<DocId>, spec: Secret },
    Retry,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Prepared {
    pub ciphertexts: Vec<Vec<u8>>,
    pub events: Vec<EventId>,
    pub epoch: Epoch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Refused;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub hydrated: Vec<DocId>,
    pub events: Vec<(EventId, Option<SessionId>)>,
    pub prekeys: usize,
}

#[derive(Clone, PartialEq, Eq, Default)]
pub struct Secret(_);
impl Secret {
    pub fn new(bytes: Vec<u8>) -> Self;
}
impl Drop for Secret;
impl std::fmt::Debug for Secret;
impl std::ops::Deref for Secret;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServeRequest {
    TotalOps,
    PendingEventHashes,
    IsKnownAgent(AgentId),
    IsKnownIndividual(AgentId),
    EventsForAgent { agent: AgentId, within: Option<BTreeSet<EventHash>> },
    EventHashesForAgent(AgentId),
    AllAgentEvents { skip: BTreeSet<EventHash> },
    SignBytes(Vec<u8>),
    ContactCard,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Served {
    TotalOps(u64),
    PendingEventHashes(Vec<EventHash>),
    IsKnownAgent(bool),
    IsKnownIndividual(bool),
    EventsForAgent(BTreeMap<EventHash, Vec<u8>>),
    EventHashesForAgent(BTreeSet<EventHash>),
    AllAgentEvents(AgentEvents),
    SignBytes(Vec<u8>),
    ContactCard(Vec<u8>),
}

pub type SessionId = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    Hydrate,
    Encrypt,
    Decrypt,
    EpochKey,
    Serve,
    Apply,
    Begin,
    Run,
    Commit,
    Rollback,
    Reopen,
    Eligible,
}
```

## big_hive::keyhive_driver

```rust
pub use wire::KeyhiveProtocol;

#[derive(Clone)]
pub struct Access { /* private fields */ }
impl Access {
    pub fn new(handle: Handle, sessions: Sessions, who: IndividualId) -> Self;
    pub fn on_card(
        mut self,
        on_card: impl Fn([u8; 32]) + Send + Sync + 'static,
    ) -> Self;
    pub async fn contact_card(&self) -> Vec<u8>;
}
impl Dupe for Access;
impl KeyhiveAccess<Sendable> for Access;

#[derive(Debug, thiserror::Error)]
pub enum AccessError {
    Refused,
    Draining,
    NoSession(KeyhivePeerId),
    Card(ContactCardError),
}
impl From<MembershipError> for AccessError;
impl From<Refused> for AccessError;

#[derive(Default)]
pub struct Attached {
    pub genesis: Vec<Option<Genesis>>,
    pub writes: Vec<Write>,
    pub unsealed: Vec<Unsealed>,
    pub rows: Option<Rows>,
    /* private fields */
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closed {
    Last,
    Promoted(SessionId),
    Superseded,
}

#[derive(Debug, Clone)]
pub struct Config {
    pub boundary: crate::keyhive_boundary::Config,
    pub event_memory: usize,
    pub idle: Duration,
    pub observer: crate::Observer,
}
impl Default for Config;

pub struct Embedding<D: SqliteDb, S, R> {
    pub individuals: Arc<dyn Individuals<S>>,
    pub make_rng: Arc<dyn Fn() -> R + Send + Sync>,
    pub founder: Option<Arc<dyn Founder<D>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct EpochId(_);
impl EpochId {
    pub const LEN: usize = 64;
    pub const fn from_bytes(bytes: [u8; Self::LEN]) -> Self;
    pub const fn as_bytes(&self) -> &[u8; Self::LEN];
}

#[derive(Clone)]
pub struct EpochKey {
    pub epoch: EpochId,
    pub key: SymmetricKey,
}

#[derive(Debug)]
pub enum Exit {
    Closed,
    Trapped { during: Step, cause: Option<Box<dyn Error + Send + Sync>> },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Founded {
    Document { id: DocumentId, created: bool },
    Group { id: GroupId },
}

pub trait Founder<D: SqliteDb>: Send + Sync + 'static {
    fn write<'a>(
        &'a self,
        tx: &'a mut SqlitePartTx<D>,
        writes: Vec<Write>,
        rows: Option<Rows>,
    ) -> BoxFuture<'a, Result<Written, Stop>>;
    fn committed(
        &self,
        written: Written,
        parts_rev: Option<big_automata_rpc_core::Rev>,
    ) -> Executed;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Founding {
    pub roots: Roots,
    pub members: Vec<(Identifier, Power)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupRef(_);

#[derive(Clone)]
pub struct Handle { /* private fields */ }
impl Handle {
    pub fn start<D, S, R>(
        config: Config,
        clock: Clock,
        db: D,
        parts: crate::HivePartStore<D>,
        embedding: Embedding<D, S, R>,
        partitions: Partitions,
        frozen: Arc<Mutex<BTreeSet<IndividualId>>>,
    ) -> (Self, async_channel::Receiver<Notice>, impl Future<Output = Exit>)
    where
        D: SqliteDb,
        S: AsyncSigner<Sendable> + Clone + Send + Sync + 'static,
        R: rand08::CryptoRng + rand08::RngCore + Send + Sync + 'static;
    pub fn downgrade(&self) -> WeakHandle;
    pub async fn name_doc(&self, doc: DocId, keyhive_doc: DocumentId);
    pub async fn membership(
        &self,
        by: IndividualId,
        change: Membership,
    ) -> Result<(), MembershipError>;
    pub async fn ingest(
        &self,
        by: IndividualId,
        from: SessionId,
        peer: [u8; 32],
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError>;
    pub async fn welcome(
        &self,
        by: IndividualId,
        group: Identifier,
        device: Identifier,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError>;
    pub async fn welcome_doc(
        &self,
        by: IndividualId,
        doc: Identifier,
        proxy: Identifier,
        shared: Identifier,
        events: &[StaticEvent<Ref>],
    ) -> Result<(), MembershipError>;
    pub async fn welcome_root(
        &self,
        by: IndividualId,
        subject: Identifier,
        event: &StaticEvent<Ref>,
    ) -> Result<(), MembershipError>;
    pub async fn found_document(
        &self,
        by: IndividualId,
        doc: DocId,
        reserved: Option<&crate::cipher::ReservedKey>,
        founding: &Founding,
        genesis: Option<Genesis>,
    ) -> Result<Founded, MembershipError>;
    pub async fn found_group(
        &self,
        by: IndividualId,
        founding: &Founding,
    ) -> Result<keyhive_core::principal::group::id::GroupId, MembershipError>;
    pub async fn receive_contact_card(
        &self,
        by: IndividualId,
        from: SessionId,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Result<(), MembershipError>;
    pub fn individuals_changed(&self);
    pub fn evict(&self, doc: DocId);
    pub fn session_opened(
        &self,
        session: SessionId,
        principal: Identifier,
        by: IndividualId,
    );
    pub fn session_closed(&self, session: SessionId);
    pub async fn notices_handed_on(&self);
    pub async fn epoch_key(&self, doc: DocId, by: IndividualId) -> Option<EpochKey>;
    pub async fn epoch_key_for(
        &self,
        doc: DocId,
        by: IndividualId,
        epoch: EpochId,
    ) -> Option<SymmetricKey>;
    pub async fn serve(
        &self,
        by: IndividualId,
        request: ServeRequest,
    ) -> Result<Served, crate::cipher::Refused>;
}
impl Cipher for Handle;

pub trait Individuals<S>: Send + Sync + 'static {
    fn signer(&self, who: IndividualId) -> BoxFuture<'_, Result<S, KeyUnavailable>>;
    fn keks(
        &self,
        who: IndividualId,
    ) -> BoxFuture<'_, Result<Arc<dyn KekSource>, KeyUnavailable>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub struct KeyUnavailable;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyhiveChanged;

pub trait KeyhiveNotifyClient {
    fn changed(
        &self,
        session: SessionId,
    ) -> impl Future<Output = Result<(), KeyhiveNotifyError>>;
}

#[derive(Debug, thiserror::Error)]
pub struct KeyhiveNotifyError {
    pub session: SessionId,
    pub reason: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Membership {
    Add { who: Identifier, resource: MemberedId, can: Power },
    Revoke { who: Identifier, resource: MemberedId, retain_others: bool },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MembershipError {
    Refused,
    Draining,
    NotAProof,
}

#[derive(Debug)]
pub enum Notice {
    Notify { session: SessionId, events: Vec<EventId> },
    EpochMoved { docs: Vec<DocId> },
    Barrier(oneshot::Sender<()>),
}

#[derive(Clone, Copy)]
pub struct Partitions {
    pub access: fn(Identifier) -> ObjKey,
    pub access_part: fn() -> PartKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanStop {
    KeysUnavailable,
    RowsAborted,
    Membership(usize),
    Founding(usize),
    Stale(DocId),
    Denied(DocId),
    Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Principal {
    Id(Identifier),
    Founded(GroupRef),
}
impl From<GroupRef> for Principal;
impl<I: Into<Identifier>> From<I> for Principal;

pub type Ref = [u8; 32];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Doc(DocumentId),
    Group(GroupId),
    Founded(GroupRef),
}
impl From<DocumentId> for Resource;
impl From<GroupId> for Resource;
impl From<GroupRef> for Resource;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Roots {
    Admins(Vec<Principal>),
    Explicit(Vec<(Principal, Power)>),
}
impl Roots {
    pub fn of(
        parents: Vec<Identifier>,
        explicit: Option<Vec<(Principal, Power)>>,
    ) -> Self;
}
impl Default for Roots;

#[derive(Debug, Clone, Default)]
pub struct Sessions { /* private fields */ }
impl Sessions {
    pub fn sibling(&self) -> Self;
    pub fn open(
        &self,
        handle: &Handle,
        peer: &KeyhivePeerId,
        who: IndividualId,
    ) -> SessionId;
    pub fn close(
        &self,
        handle: &Handle,
        session: SessionId,
    ) -> Option<([u8; 32], Closed)>;
    pub fn promote(&self, session: SessionId);
    pub fn peer_of(&self, session: SessionId) -> Option<[u8; 32]>;
    pub fn all_of(&self, key: &[u8; 32]) -> Vec<SessionId>;
    pub fn peers(&self) -> Vec<[u8; 32]>;
    pub fn of(&self, key: &[u8; 32]) -> Option<SessionId>;
}

#[derive(Clone)]
pub struct WeakHandle { /* private fields */ }
impl WeakHandle {
    pub async fn epoch_key(&self, doc: DocId, by: IndividualId) -> Option<EpochKey>;
    pub async fn epoch_key_for(
        &self,
        doc: DocId,
        by: IndividualId,
        epoch: EpochId,
    ) -> Option<SymmetricKey>;
}

pub type Written = Box<dyn std::any::Any + Send>;

pub async fn forward<C: KeyhiveNotifyClient>(client: &C, notice: &Notice) -> bool;
```

## big_hive::observe

```rust
pub trait Observe: Send + Sync + 'static {
    fn observe(&self, site: &'static str, event: &dyn Debug);
}

#[derive(Clone, Default)]
pub struct Observer(_);
impl Observer {
    pub fn new(observe: impl Observe) -> Self;
    pub fn record(&self, site: &'static str, event: &dyn Debug);
    pub fn is_listening(&self) -> bool;
}
impl Debug for Observer;
```

## big_hive::scope

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum GroupScope {
    All,
    Parts(BTreeSet<PartKey>),
}
impl GroupScope {
    pub fn groups(principals: impl IntoIterator<Item = Identifier>) -> Self;
    pub fn nothing() -> Self;
    pub fn admits<'a>(&self, parts: impl IntoIterator<Item = &'a PartKey>) -> bool;
    pub fn admits_part(&self, part: &PartKey) -> bool;
}

#[derive(Debug, Clone)]
pub struct ScopeCell(_);
impl ScopeCell {
    pub fn new(initial: GroupScope) -> Self;
    pub fn set(&self, scope: GroupScope) -> bool;
    pub fn get(&self) -> GroupScope;
    pub fn watch(&self) -> ScopeWatch;
}

#[derive(Debug, Clone)]
pub struct ScopeWatch(_);
impl ScopeWatch {
    pub fn fixed(scope: GroupScope) -> Self;
    pub fn is_all(&self) -> bool;
    pub fn admits<'a>(&self, parts: impl IntoIterator<Item = &'a PartKey>) -> bool;
    pub fn admits_part(&self, part: &PartKey) -> bool;
}
impl Default for ScopeWatch;

pub fn group_part(principal: Identifier) -> PartKey;
```

## big_hive::sedimentree

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Applied {
    pub changed: bool,
    pub saved: usize,
}

#[derive(Debug, Clone)]
pub struct Authored {
    pub head: CommitId,
    pub author: [u8; 32],
    pub origin: Option<[u8; 32]>,
    pub parents: BTreeSet<CommitId>,
    pub checkpoints: BTreeSet<sedimentree_core::fragment::checkpoint::Checkpoint>,
}

#[derive(Default)]
pub struct Batch { /* private fields */ }
impl Batch {
    pub fn rev(&self) -> Option<Rev>;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    Admission,
    Sql(SqlError),
    Stored(DecodeError),
    Keyline(keyline_sqlite::Error),
    Parts(utils_rs::prelude::eyre::Report),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Generation { /* private fields */ }

pub enum Mutation {
    Register,
    Retire,
    Save { commits: Vec<Save<LooseCommit>>, fragments: Vec<Save<Fragment>> },
    DeleteCommit(CommitId),
    DeleteCommits,
    DeleteFragment(CommitId),
    DeleteFragments,
    Rejudge,
}

#[derive(Clone)]
pub struct Save<T: Schema + EncodeFields + DecodeFields> {
    pub verified: VerifiedMeta<T>,
    pub pcs_update_hash: Option<[u8; 32]>,
}
impl<T: Schema + EncodeFields + DecodeFields> From<VerifiedMeta<T>> for Save<T>;

pub struct SedimentreeStore<D: SqliteDb, M> { /* private fields */ }
impl<D: SqliteDb, M: DepthMetric> SedimentreeStore<D, M> {
    pub fn new(
        db: D,
        depth: M,
        keyhive_of: impl Fn(SedimentreeId) -> Option<Identifier> + Send + Sync + 'static,
    ) -> Self;
    pub fn publishing(mut self, parts: HivePartStore<D>) -> Self;
    pub async fn blobs_under(
        &self,
        id: SedimentreeId,
        pcs_update_hash: [u8; 32],
    ) -> Result<Vec<Vec<u8>>, Error>;
    pub async fn heads_with_blobs(
        &self,
        id: SedimentreeId,
    ) -> Result<Vec<(CommitId, Vec<u8>)>, Error>;
    pub async fn unseen(
        &self,
        id: SedimentreeId,
        seen_commits: &BTreeSet<CommitId>,
        seen_fragments: &BTreeSet<CommitId>,
    ) -> Result<Unseen, Error>;
    pub async fn authored(&self, id: SedimentreeId) -> Result<Skeleton, Error>;
    pub async fn tree(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<MinimizedSedimentree>, Error>;
    pub async fn heads(
        &self,
        id: SedimentreeId,
    ) -> Result<Option<Vec<sedimentree_core::loose_commit::id::CommitId>>, Error>;
    pub async fn holds_heads(
        &self,
        id: SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> Result<bool, Error>;
    pub async fn holds_history(
        &self,
        id: SedimentreeId,
        heads: &[sedimentree_core::loose_commit::id::CommitId],
    ) -> Result<bool, Error>;
    pub async fn rev(&self, id: SedimentreeId) -> Result<Rev, Error>;
    pub fn batch(&self) -> Batch;
    pub async fn apply_in(
        &self,
        tx: &impl Executor,
        batch: &mut Batch,
        id: SedimentreeId,
        mutation: Mutation,
    ) -> Result<Applied, Error>;
    pub fn committed(&self, batch: Batch);
    pub async fn head_payloads(
        &self,
        tx: &impl Executor,
        batch: &Batch,
    ) -> Result<Vec<(ObjKey, ObjPayload)>, Error>;
    pub async fn rejudge(&self, id: SedimentreeId) -> Result<bool, Error>;
    pub async fn apply(
        &self,
        id: SedimentreeId,
        mutation: Mutation,
    ) -> Result<usize, Error>;
}
impl<
    Async: FutureForm,
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
> Storage<Async> for SedimentreeStore<D, M>;
impl<
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
> SharedMinimizedTreeStore<Sendable> for SedimentreeStore<D, M>;
impl<
    F: FutureForm,
    D: SqliteDb,
    M: DepthMetric + Send + Sync + 'static,
> MinimizedTreeStore<F> for SedimentreeStore<D, M>;
impl<D: SqliteDb, M: DepthMetric + Send + Sync + 'static> RevSource
for SedimentreeStore<D, M>;
impl<D: SqliteDb, M: DepthMetric + Send + Sync + 'static> SharedMinimizedTreeStore<Local>
for SedimentreeStore<D, M>;
impl<D: SqliteDb, M: DepthMetric> crate::sync::Holds for SedimentreeStore<D, M>;
impl<D: SqliteDb, M> Clone for SedimentreeStore<D, M>;
impl<D: SqliteDb, M> std::fmt::Debug for SedimentreeStore<D, M>;

#[derive(Debug, Default)]
pub struct Skeleton {
    pub commits: Vec<Authored>,
    pub fragments: Vec<Authored>,
}

#[derive(Debug)]
pub struct Unseen {
    pub rev: Rev,
    pub commits: Vec<VerifiedMeta<LooseCommit>>,
    pub fragments: Vec<VerifiedMeta<Fragment>>,
}

pub fn arrival_obj(tree: &SedimentreeId) -> ObjKey;
pub fn arrivals_part() -> PartKey;
pub fn object_lane_part() -> PartKey;
```

## big_hive::sync

```rust
pub use pull::SyncRefusal;

pub trait Documents {
    fn by_object(&self, object: &ObjKey) -> Option<DocNames>;
    fn entitlement(
        &self,
        names: &DocNames,
        who: &PeerKey,
    ) -> impl Future<Output = Entitlement> + Send;
    fn local_state(
        &self,
        names: &DocNames,
        provider: &PeerKey,
        us: &PeerKey,
    ) -> impl Future<Output = String> + Send;
    fn register(&self, names: &DocNames) -> impl Future<Output = ()> + Send;
    type Lent: Send;
    fn lend(&self, names: &DocNames) -> Self::Lent;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entitlement {
    Unknown,
    Entitled,
    Revoked,
}

pub struct HiveSync<P, N, R> { /* private fields */ }
impl<P, N, R> HiveSync<P, N, R>
where
    P: Pull,
    N: Documents,
    R: Reconcile,
{
    pub fn new(pull: P, docs: N, reconcile: R, us: PeerKey) -> Self;
    pub fn rejected_payloads(&self) -> u64;
    pub async fn sync_doc(
        &self,
        provider: &PeerKey,
        names: &DocNames,
    ) -> Result<(), SyncDocFailure>;
    pub fn peer(&self, peer: PeerKey) -> PeerBackend<P, N, R>;
}
impl<P, N, R> Clone for HiveSync<P, N, R>;

pub trait Holds {
    fn holds(
        &self,
        tree: SedimentreeId,
        heads: &[CommitId],
    ) -> impl Future<Output = bool>;
}

pub struct KeylinePolicy<K, N> { /* private fields */ }
impl<K, N> KeylinePolicy<K, N> {
    pub fn new(keyline: K, docs: N, local: Identifier) -> Self;
}
impl<K, N> ConnectionPolicy<Sendable> for KeylinePolicy<K, N>
where
    K: Send + Sync,
    N: Send + Sync;
impl<K, N> StoragePolicy<Sendable> for KeylinePolicy<K, N>
where
    K: Keyline<Sendable> + Send + Sync,
    K::Error: Send + Sync + 'static,
    N: Directory + Send + Sync;

#[derive(Debug, thiserror::Error)]
pub struct NoConnection {
    pub peer: PeerKey,
    pub session: Option<Session>,
}

#[derive(Debug, thiserror::Error)]
pub struct NotServed {
    pub session: Session,
    pub tree: SedimentreeId,
    pub why: SyncRefusal,
}

pub struct PeerBackend<P, N, R> { /* private fields */ }
impl<P, N, R> SyncBackend for PeerBackend<P, N, R>
where
    P: Pull,
    N: Documents,
    R: Reconcile;

pub trait Pull {
    fn pull(&self, peer: &PeerKey, tree: SedimentreeId) -> impl Future<Output = Res<()>>;
    fn holds(
        &self,
        tree: SedimentreeId,
        heads: &[CommitId],
    ) -> impl Future<Output = bool>;
}

pub trait Reconcile {
    fn reconcile(&self, peer: &PeerKey) -> impl Future<Output = bool>;
}

#[derive(Debug, thiserror::Error)]
pub enum Refusal {
    LocalPolicy { obj: ObjKey, provider: PeerKey, local_state: String },
    RemoteNotFound { obj: ObjKey, provider: PeerKey },
    Unknown { obj: ObjKey, provider: PeerKey },
    Entitled { obj: ObjKey, provider: PeerKey },
    Unreconciled { obj: ObjKey, provider: PeerKey },
}

pub struct SubductionPull<Node, Sessions, Trees> { /* private fields */ }
impl<Node, Sessions, Trees> SubductionPull<Node, Sessions, Trees> {
    pub fn new(node: Arc<Node>, sessions: Sessions, trees: Trees) -> Self;
}
impl<E, Conn, Hdl, Metric, Sessions, Trees> Pull
for SubductionPull<Subduction<'static, Sendable, E, Conn, Hdl, Metric>, Sessions, Trees>
where
    Trees: Holds,
    E: Effects<Sendable>,
    Conn: Connection<Sendable, Hdl::Message> + PartialEq + Clone + 'static,
    Hdl: Handler<Sendable, Conn> + RemoteHeadsNotifier,
    Metric: DepthMetric,
    Sendable: SubductionFutureForm<'static, Conn, Hdl::Message>,
    Hdl::Message: From<SyncMessage>,
    Hdl::HandlerError: Into<ListenError<Sendable, E::Storage, Conn, Hdl::Message>>,
    ManagedConnection<
        Conn,
        Sendable,
        E::Timer,
    >: ManagedCall<
        Sendable,
        Hdl::Message,
        SendError = <Conn as Connection<Sendable, Hdl::Message>>::SendError,
    >,
    Sessions: Fn(&PeerKey) -> Option<Session>;

#[derive(Debug)]
pub enum SyncDocFailure {
    NotFound,
    Unauthorized,
    LocalPolicy { local_state: String },
    NotConnected,
    Failed(eyre::Report),
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Timer;
impl Timeout<Sendable> for Timer;

pub fn heads_of(payload: Option<&ObjPayload>) -> Result<Vec<CommitId>, &'static str>;
```

## big_hive::translate

```rust
pub trait Directory {
    fn names(&self, doc: DocId) -> DocNames;
    fn document_of(&self, tree: SedimentreeId) -> Option<DocumentId>;
    fn doc_of(&self, tree: SedimentreeId) -> Option<DocId>;
}

#[derive(Debug, Clone)]
pub struct DocNames {
    pub tree: SedimentreeId,
    pub keyhive: DocumentId,
    pub frontier: ObjKey,
    pub object: ObjKey,
}

#[derive(Clone)]
pub struct Extras {
    pub by: IndividualId,
    pub items: Vec<ItemExtras>,
    pub rows: KeyhiveRows<Ref>,
}

#[derive(Clone)]
pub struct FragmentShape {
    pub boundary: BTreeSet<CommitId>,
    pub checkpoints: Vec<CommitId>,
}

#[derive(Clone)]
pub struct Genesis { /* private fields */ }
impl Genesis {
    pub fn of(history: &Automerge, depth: fn(CommitId) -> Depth) -> Option<Self>;
}

#[derive(Clone)]
pub struct ItemExtras {
    pub head: CommitId,
    pub parents: BTreeSet<CommitId>,
    pub pcs_update_hash: [u8; 32],
    pub fragment: Option<FragmentShape>,
}

pub struct Planned {
    pub docs: Vec<DocCommit>,
    pub keyhive: BTreeMap<IndividualId, KeyhiveRows<Ref>>,
    pub content_heads: Vec<(DocumentId, Vec<Ref>)>,
}

pub type Signers<S> = std::sync::Arc<dyn Fn(IndividualId) -> S + Send + Sync>;

pub struct Translator<S, N> { /* private fields */ }
impl<S: Signer<Sendable>, N: Directory> Translator<S, N> {
    pub fn new(signers: Signers<S>, directory: N) -> Self;
    pub fn names(&self, doc: DocId) -> DocNames;
    pub async fn plan(&self, writes: Vec<Write>) -> Planned;
}

#[derive(Clone)]
pub struct Unsealed {
    pub by: IndividualId,
    /* private fields */
}
impl Unsealed {
    pub fn of(
        doc: DocId,
        by: IndividualId,
        drafts: Vec<Draft>,
        frontier: Option<FrontierRow>,
        heads: Vec<ChangeHash>,
    ) -> Option<Self>;
}

#[derive(Clone)]
pub struct Write {
    pub doc: DocId,
    pub changes: Option<(EncryptedBatch, Box<Extras>)>,
    pub frontier: Option<FrontierRow>,
    pub if_epoch: Option<Epoch>,
    pub applied: Option<Vec<ChangeHash>>,
}
```
