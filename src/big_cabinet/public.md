# Public API of `big_cabinet`

Written by `cargo x guardrails api --package big_cabinet --bless`.

External crates in signatures: `automerge`, `futures`, `jiff`, `keyhive_core`, `keyhive_crypto`, `keyline`, `serde`, `serde_json`, `tokio`.

## big_cabinet

```rust
pub use authority::Authority;
pub use authority::AuthorityError;
pub use authority::AuthorityHandler;
pub use authority::AuthorityService;
pub use authority::boot;
pub use big_cabinet_core::doc::DatumPatch;
pub use big_cabinet_core::doc::DatumStore;
pub use big_cabinet_core::doc::StoreError;
pub use big_cabinet_core::doc::StoreSnapshot;
pub use datum_store::DatumStoreHandle;
pub use doc::DocAccess;
pub use doc::DocsConfig;
pub use doc::DocsHandler;
pub use doc::DocsRepo;
pub use doc::DocsService;
pub use doc::LedgerAccess;
pub use doc::boot as boot_docs;
pub use index::datum_ref::DatumRefStore;
pub use index::datum_set::DatumSetStore;
pub use schema::SchemaHandle;
pub use schema::SchemaRegistration;
pub use schema::SchemaRegistrationGroup;
pub use schema::SchemaRepo;
pub use schema::SchemaRepoError;
```

## big_cabinet::authority

```rust
pub type ActorPublicKey = [u8; 32];

pub struct Authority {
    pub service: Arc<AuthorityService>,
    pub host: Arc<Host<AuthorityHandler>>,
    pub client: Client<AuthorityProtocol>,
    pub root: CapId,
    pub node_issuer: MultibaseKey,
}

#[derive(Debug, Error)]
pub enum AuthorityError {
    InvalidCapability,
    Unauthorized,
    Escalation,
    UnrecognizedActor,
    InvalidActorPath,
    ActorNotFound,
    StateCorrupt(String),
    Storage(sqlite_rs::SqlError),
    Secrets(SecretsError),
    Claim(DmetaError),
    Attribution(AttributionError),
}

pub type AuthorityHandler = Arc<AuthorityService>;

pub struct AuthorityService { /* private fields */ }
impl AuthorityService {
    pub async fn boot(
        secrets: &SecretStore,
        node_id: &str,
        node_seed: [u8; 32],
        sql: Database,
    ) -> Result<(Arc<Self>, StopToken), AuthorityError>;
    pub async fn open_namespace(
        &self,
        namespace_id: Uuid7,
    ) -> Result<Namespace, AuthorityError>;
    pub fn root_cap(&self) -> CapId;
    pub fn operator_uuid(&self) -> Uuid7;
    pub fn node_public_key(&self) -> ActorPublicKey;
    pub fn sign_as_node(&self, domain: &[u8], payload: &[u8]) -> [u8; 64];
    pub fn node_seed(&self) -> [u8; 32];
    pub fn node_issuer(&self) -> MultibaseKey;
}
impl Handler<AttenuateCapability> for AuthorityService;
impl Handler<InspectCapability> for AuthorityService;
impl Handler<MintCapability> for AuthorityService;
impl Handler<ObserveCapability> for AuthorityService;
impl Handler<OpenActor> for AuthorityService;
impl Handler<ResolveActor> for AuthorityService;
impl Handler<ResolveAuthority> for AuthorityService;
impl Handler<RetractCapability> for AuthorityService;
impl Handler<SignDatumClaim> for AuthorityService;

pub enum DomainAuthority<S> {
    Operator,
    Identity(Uuid7),
    Scoped(S),
}
impl<S> DomainAuthority<S> {
    pub fn holder(&self) -> Option<Holder>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Holder {
    Operator,
    Actor(Uuid7),
}

pub async fn boot(
    secrets: &SecretStore,
    node_id: &str,
    node_seed: [u8; 32],
    sql: Database,
) -> Result<(Authority, StopToken), AuthorityError>;
pub async fn delete_wrapping_key(
    secrets: &SecretStore,
    node_id: &str,
) -> Result<bool, AuthorityError>;

impl From<AuthorityError> for AuthorityServiceError;
```

## big_cabinet::capability

```rust
#[derive(Clone)]
pub struct DomainCapabilities { /* private fields */ }
impl DomainCapabilities {
    pub fn new(
        authority: Client<AuthorityProtocol>,
        namespace: Namespace,
        prefix: &'static str,
    ) -> Self;
    pub fn stop_token(&self) -> StopToken;
    pub async fn resolve<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: CapId,
    ) -> Result<Invocation<S>, Error>;
    pub async fn source<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Result<Invocation<S>, Error>;
    pub async fn minter<S: DeserializeOwned>(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: Option<CapId>,
    ) -> Result<Invocation<S>, Error>;
    pub async fn presenter(
        &self,
        context: &RequestContext,
        authorization: Authorization,
    ) -> Result<Presenter, Error>;
    pub async fn admit_privileged(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        granted: &GrantedMethods,
        method: &str,
    ) -> Result<(), Error>;
    pub async fn mint<S: Serialize>(
        &self,
        context: &RequestContext,
        caller: &Invocation<S>,
        subject: Option<Uuid7>,
        scope: S,
        rights: Rights,
        dependencies: Vec<CapId>,
    ) -> Result<Capability, Error>;
    pub async fn retracted(
        &self,
        context: &RequestContext,
        capability: CapId,
    ) -> Result<(), Error>;
    pub async fn retract(
        &self,
        context: &RequestContext,
        capability: CapId,
    ) -> Result<(), Error>;
}

#[derive(Clone, Default)]
pub struct GrantedMethods(_);
impl GrantedMethods {
    pub fn bind(&self, holder: Weak<dyn PrivilegedGrants>);
}

pub struct Invocation<S> {
    pub authority: DomainAuthority<S>,
    pub handle: CapId,
    pub via: CapId,
    pub signer: Actor,
    pub rights: Rights,
    pub originating_actor: Option<Uuid7>,
}

pub enum Presenter {
    Operator,
    Actor(Uuid7),
}

pub trait PrivilegedGrants: Send + Sync {
    fn holds<'a>(
        &'a self,
        actor: Uuid7,
        method: &'a str,
    ) -> futures::future::BoxFuture<'a, bool>;
}
```

## big_cabinet::datum_store

```rust
#[derive(Clone)]
pub struct DatumStoreHandle<S> { /* private fields */ }
impl<S: DatumStore> DatumStoreHandle<S> {
    pub async fn load(
        context: &RequestContext,
        docs: Client<DocsProtocol>,
        capability: CapId,
        doc_id: DocId,
        drawer: DrawerId,
    ) -> Result<(Self, StopToken), StoreError>;
    pub async fn snapshot(&self) -> Result<StoreSnapshot<S>, StoreError>;
    pub async fn at(
        &self,
        heads: Vec<ChangeHash>,
    ) -> Result<StoreSnapshot<S>, StoreError>;
    pub async fn mutate<O>(
        &self,
        context: &RequestContext,
        command: Option<CommandId>,
        edit: impl FnOnce(&mut S) -> Result<O, StoreError> + Send + 'static,
    ) -> Result<(O, Option<WriteReceipt>), StoreError>
    where
        O: Send + 'static;
    pub async fn watch(&self) -> Result<watch::Receiver<u64>, StoreError>;
}
impl<S> std::fmt::Debug for DatumStoreHandle<S>;
```

## big_cabinet::doc

```rust
pub use self::access::AccessError;
pub use self::access::AccessFuture;
pub use self::access::AccessRequest;
pub use self::access::DocAccess;
pub use self::access::LedgerAccess;

#[derive(Debug, Clone, PartialEq)]
pub struct ClaimHistoryEntry {
    pub marker: ObjId,
    pub result: ClaimHistoryResult,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimHistoryError {
    ResourceRefused(&'static str),
    Unsupported(&'static str),
    MalformedWitness(&'static str),
    InvalidSignature,
    Automerge(String),
}
impl From<NativeReadError> for ClaimHistoryError;
impl From<automerge::AutomergeError> for ClaimHistoryError;

#[derive(Debug, Clone, PartialEq)]
pub enum ClaimHistoryResult {
    Accepted(Box<ReconstructedClaim>),
    Pending(ClaimHistoryError),
    ProvenForgery(ClaimHistoryError),
}

pub struct DocsConfig {
    pub hive: Arc<Hive>,
    pub acting: Acting,
    pub schema_repo: Arc<SchemaRepo>,
    pub authority: Client<AuthorityProtocol>,
    pub issuer: CapId,
    pub namespace: Namespace,
    pub access: Arc<dyn DocAccess>,
    pub sql: Database,
    pub datum_set: Option<Arc<DatumSetStore>>,
    pub datum_ref: Option<Arc<DatumRefStore>>,
}

pub type DocsHandler = Arc<DocsService>;

pub struct DocsRepo {
    pub host: Arc<Host<DocsHandler>>,
    pub client: Client<DocsProtocol>,
    /* private fields */
}
impl DocsRepo {
    pub async fn mint_inspection_handle(
        &self,
        doc_id: DocId,
        subject: Uuid7,
    ) -> Result<Capability, DocsError>;
    pub async fn recover(&self) -> Result<(), DocsError>;
    pub async fn write_on_behalf(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        params: WriteDatums,
    ) -> Result<WriteReceipt, DocsError>;
}

pub struct DocsService { /* private fields */ }
impl Handler<BranchDoc> for DocsService;
impl Handler<CreateDoc> for DocsService;
impl Handler<GetDocAvailability> for DocsService;
impl Handler<InspectDatumClaims> for DocsService;
impl Handler<ListDatums> for DocsService;
impl Handler<MergeDoc> for DocsService;
impl Handler<ObserveDocAvailability> for DocsService;
impl Handler<PollDatums> for DocsService;
impl Handler<QueryDatumRefs> for DocsService;
impl Handler<ReadDatums> for DocsService;
impl Handler<UnsafeInspectDatum> for DocsService;
impl Handler<WriteDatums> for DocsService;
impl service_utils_rs::Handler<MintDocCapability> for DocsService;

#[derive(Debug, Clone, Copy)]
pub struct HistoryBudget {
    pub max_claims: usize,
    pub max_entries_per_frontier: usize,
    pub max_value_nodes: usize,
    pub max_bytes: usize,
    pub max_depth: usize,
}
impl Default for HistoryBudget;

#[derive(Debug, Clone, PartialEq)]
pub struct ReconstructedClaim {
    pub introduction: SignatureIntroduction,
    pub signature: DatumSignature,
    pub actor_public_key: MultibaseKey,
    pub actor_url: Option<String>,
    pub certificate: Option<Bytes>,
    pub claim: DatumClaim,
    /* private fields */
}

#[derive(Debug, Clone, PartialEq)]
pub struct SignatureIntroduction {
    pub marker: ObjId,
    pub introduction_hash: ChangeHash,
    pub parents: Vec<ChangeHash>,
    pub resulting_heads: Vec<ChangeHash>,
    pub automerge_actor: automerge::ActorId,
}

pub async fn boot(config: DocsConfig) -> Result<(DocsRepo, StopToken), DocsError>;
pub async fn prepare(config: DocsConfig) -> Result<(DocsRepo, StopToken), DocsError>;
pub fn actor_base() -> big_hive::facade::ActorBase;
pub fn predecessor_ids(
    doc: &Automerge,
    datum_key: &DatumKey,
    heads: &[ChangeHash],
    budget: HistoryBudget,
) -> Result<Vec<SignatureId>, ClaimHistoryError>;
pub fn reconstruct_claim(
    doc: &Automerge,
    datum_key: &DatumKey,
    introduction_hash: ChangeHash,
    budget: HistoryBudget,
) -> ClaimHistoryResult;
pub fn reconstruct_claim_for_marker(
    doc: &Automerge,
    datum_key: &DatumKey,
    marker: &ObjId,
    budget: HistoryBudget,
) -> ClaimHistoryResult;
pub fn reconstruct_current_claims(
    doc: &Automerge,
    datum_key: &DatumKey,
    heads: &[ChangeHash],
    budget: HistoryBudget,
) -> Result<Vec<ClaimHistoryEntry>, ClaimHistoryError>;
```

## big_cabinet::doc::access

```rust
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    Unavailable(String),
    Refused(String),
}

pub type AccessFuture<'a, T> = Pin<
    Box<dyn Future<Output = Result<T, AccessError>> + Send + 'a>,
>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessRequest<'a> {
    Read(&'a DocId),
    Write(&'a DocId),
    Create { placement: &'a str },
}

pub trait DocAccess: Send + Sync + 'static {
    fn prove<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        scope: &'a DocScope,
    ) -> AccessFuture<'a, Vec<CapId>>;
    fn check<'a>(
        &'a self,
        context: &'a RequestContext,
        holder: Holder,
        request: AccessRequest<'a>,
    ) -> AccessFuture<'a, bool>;
    fn owned_founder<'a>(
        &'a self,
        _drawer: &'a DocId,
    ) -> AccessFuture<
        'a,
        Option<keyhive_core::principal::individual::id::IndividualId>,
    > { .. }
    fn place<'a>(
        &'a self,
        context: &'a RequestContext,
        actor: Option<Uuid7>,
        document: &'a DocId,
        placement: &'a str,
    ) -> AccessFuture<'a, ()>;
    fn writes_in<'a>(
        &'a self,
        _doc: &'a DocId,
        _drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> AccessFuture<'a, bool> { .. }
    fn readable_in_drawer<'a>(
        &'a self,
        _context: &'a RequestContext,
        _holder: Holder,
        _drawer_id: &'a DocId,
    ) -> AccessFuture<'a, Option<BTreeSet<DocId>>> { .. }
    fn scoped_docs<'a>(
        &'a self,
        _context: &'a RequestContext,
        _drawers: &'a BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>,
        _drawer_steward: bool,
        _documents: Option<&'a BTreeSet<DocId>>,
        _needed: big_cabinet_core::drawer::DrawerAccess,
    ) -> AccessFuture<'a, BTreeMap<DocId, big_cabinet_core::drawer::DrawerAccess>> { .. }
    fn catch_up<'a>(&'a self) -> AccessFuture<'a, ()> { .. }
    fn subscribe_changes(&self) -> Option<tokio::sync::watch::Receiver<u64>> { .. }
}

pub struct LedgerAccess {
    pub grants: Arc<Grants>,
}
impl LedgerAccess {
    pub async fn open(
        sql: Database,
        authority: Client<AuthorityProtocol>,
        namespace: Namespace,
    ) -> Result<Self, AccessError>;
    pub fn object(request: AccessRequest<'_>) -> String;
}
impl DocAccess for LedgerAccess;
```

## big_cabinet::grants

```rust
#[derive(Debug, thiserror::Error)]
pub enum GrantError {
    Storage(SqlError),
    Authority(ClientError<AuthorityServiceError>),
}

pub struct GrantProof {
    pub rights: Rights,
    pub dependencies: Vec<CapId>,
}

pub struct Grants { /* private fields */ }
impl Grants {
    pub async fn open(
        sql: Database,
        authority: Client<AuthorityProtocol>,
        namespace: Namespace,
    ) -> Result<Self, GrantError>;
    pub async fn grant(
        &self,
        context: &RequestContext,
        subject: Uuid7,
        object: String,
        rights: Rights,
        source: Option<CapId>,
    ) -> Result<(), GrantError>;
    pub async fn revoke(
        &self,
        context: &RequestContext,
        subject: Uuid7,
        objects: &[String],
    ) -> Result<(), GrantError>;
    pub async fn matching(
        &self,
        context: &RequestContext,
        subject: Uuid7,
        objects: &[String],
    ) -> Result<Vec<GrantProof>, GrantError>;
}
```

## big_cabinet::hive

```rust
#[derive(Clone)]
pub struct Acting { /* private fields */ }
impl Acting {
    pub fn node(individual: IndividualId) -> Self;
    pub fn bind(&self, realms: std::sync::Arc<dyn DocRealms>);
    pub fn unbind(&self);
    pub async fn for_doc(&self, hive: &Hive, doc: &DocId) -> Option<IndividualId>;
    pub fn senior_local(&self, hive: &Hive) -> IndividualId;
    pub async fn for_drawer(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> IndividualId;
    pub async fn for_listed(&self, doc: &DocId) -> Option<IndividualId>;
    pub async fn for_placement(&self, placement: &str) -> IndividualId;
    pub async fn sign_as(
        &self,
        who: IndividualId,
        message: &[u8],
    ) -> Result<[u8; 64], big_hive::KeyUnavailable>;
    pub fn for_holder(&self, _holder: &crate::authority::Holder) -> IndividualId;
    pub fn for_invocation(
        &self,
        _signer: &big_cabinet_core::authority::Actor,
    ) -> IndividualId;
    pub fn identity(&self) -> IndividualId;
}
impl std::fmt::Debug for Acting;

pub type DocHandle = BigDocHandle<Database>;

pub trait DocRealms: Send + Sync {
    fn is_steward(&self, who: IndividualId) -> bool;
    fn for_drawer(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> futures::future::BoxFuture<'_, Option<IndividualId>>;
    fn for_listed<'a>(
        &'a self,
        doc: &'a DocId,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>>;
    fn for_placement<'a>(
        &'a self,
        placement: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<IndividualId>>;
    fn sign<'a>(
        &'a self,
        who: IndividualId,
        message: &'a [u8],
    ) -> futures::future::BoxFuture<'a, Result<[u8; 64], big_hive::KeyUnavailable>>;
}

#[derive(Default)]
pub struct Founding<'a> { /* private fields */ }
impl<'a> Founding<'a> {
    pub fn new() -> Self;
    pub fn rooted(
        mut self,
        roots: Vec<(big_hive::Principal, keyline::power::Power)>,
    ) -> Self;
    pub fn with_history(mut self, history: automerge::Automerge) -> Self;
    pub fn reserved(mut self, reservation: &'a big_hive::DocReservation) -> Self;
    pub fn into_new_doc(self) -> big_hive::NewDoc<'a>;
    pub async fn found(
        self,
        hive: &Hive,
        by: IndividualId,
    ) -> Result<DocumentId, big_hive::CreateError>;
}

pub type Hive = BigHive<Database>;

pub async fn readers(hive: &Hive, doc: &DocId) -> Vec<IndividualId>;
pub async fn senior_reader(hive: &Hive, doc: &DocId) -> Option<IndividualId>;
pub fn doc_id(document: DocumentId) -> DocId;
pub fn document_id(doc: &DocId) -> Result<DocumentId, DocsError>;
pub fn seeded_history() -> automerge::Automerge;
```

## big_cabinet::index

```rust
pub use datum_ref::DatumRefEdge;
pub use datum_ref::DatumRefQuery;
pub use datum_ref::DatumRefStore;
pub use datum_set::DatumMembership;
pub use datum_set::DatumRecord;
pub use datum_set::DatumRoute;
pub use datum_set::DatumSetQuery;
pub use datum_set::DatumSetStore;

pub struct Indexes {
    pub datum_set: Arc<DatumSetStore>,
    pub datum_ref: Arc<DatumRefStore>,
    /* private fields */
}
impl Indexes {
    pub async fn boot(
        hive: Arc<Hive>,
        schemas: Arc<SchemaRepo>,
        sql: Database,
        concurrency: NonZeroUsize,
    ) -> Res<(Arc<Self>, StopToken)>;
    pub fn live_tasks(&self) -> usize;
}

pub struct StopToken { /* private fields */ }
impl StopToken {
    pub async fn stop(self);
}
```

## big_cabinet::index::datum_ref

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatumRefEdge {
    pub origin: DatumRoute,
    pub path: String,
    pub target: DatumRoute,
    pub ref_heads: Vec<ChangeHash>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatumRefQuery {
    Origin(DatumRoute),
    OriginDoc(DocId),
    Target(DatumRoute),
    TargetDoc(DocId),
}

#[derive(Clone)]
pub struct DatumRefStore { /* private fields */ }
impl DatumRefStore {
    pub async fn new(sql: Database) -> Res<Self>;
    pub async fn query(&self, selector: DatumRefQuery) -> Res<Vec<DatumRefEdge>>;
}
```

## big_cabinet::index::datum_set

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatumMembership {
    Present { doc_heads: Vec<ChangeHash>, datum_heads: Vec<ChangeHash>, clock: u64 },
    Removed {
        doc_heads: Option<Vec<ChangeHash>>,
        datum_heads: Vec<ChangeHash>,
        clock: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatumRecord {
    pub route: DatumRoute,
    pub doc_heads: Vec<ChangeHash>,
    pub datum_heads: Vec<ChangeHash>,
    pub clock: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct DatumRoute {
    pub doc_id: DocId,
    pub datum_key: DatumKey,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DatumSetQuery {
    Doc(DocId),
    Tag(DatumTag),
    Route(DatumRoute),
    Key(DatumKey),
}

#[derive(Clone)]
pub struct DatumSetStore { /* private fields */ }
impl DatumSetStore {
    pub async fn new(sql: Database, schemas: Arc<SchemaRepo>) -> Res<Self>;
    pub async fn settled_through(
        &self,
        hive: &Arc<Hive>,
        doc_id: &DocId,
        heads: &[ChangeHash],
    ) -> Res<()>;
    pub async fn open_all(
        &self,
        after: u64,
    ) -> Result<
        KeyedFrontierRevisionReader<'_, DatumRoute, DatumMembership>,
        KeyedFrontierError,
    >;
    pub async fn open_tags(
        &self,
        tags: impl IntoIterator<Item = (DatumTag, u64)>,
    ) -> Result<
        KeyedFrontierRevisionReader<'_, DatumRoute, DatumMembership>,
        KeyedFrontierError,
    >;
    pub async fn source_revision(&self) -> Res<u64>;
    pub async fn query(&self, selector: DatumSetQuery) -> Res<Vec<DatumRecord>>;
    pub async fn query_docs(
        &self,
        docs: &BTreeSet<DocId>,
        tag: Option<&DatumTag>,
        key: Option<&DatumKey>,
    ) -> Res<Vec<DatumRecord>>;
    pub async fn query_predicate(&self, predicate: &Predicate) -> Res<Vec<DatumRecord>>;
    pub async fn matching_docs(
        &self,
        predicate: &Predicate,
        docs: &BTreeSet<DocId>,
    ) -> Res<BTreeSet<DocId>>;
    pub async fn run(&self, hive: Arc<Hive>, concurrency: NonZeroUsize) -> Res<()>;
    pub async fn roster_entries(
        &self,
        source: &DocId,
    ) -> Res<BTreeMap<DatumKey, RosterEntry>>;
    pub async fn roster_shards(&self, source: &DocId) -> Res<BTreeSet<DocId>>;
    pub async fn roster_docs(&self, drawer: DrawerId) -> Res<Vec<DocId>>;
    pub async fn drawers_with_roster_doc(&self, source: &DocId) -> Res<Vec<DrawerId>>;
}
impl RevisionedStore for DatumSetStore;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RosterEntry {
    pub listed: bool,
    pub removed: bool,
}
```

## big_cabinet::keyline_drawers::access

```rust
pub struct KeylineAccess { /* private fields */ }
impl KeylineAccess {
    pub fn new(hive: Arc<Hive>, acting: Acting, drawers: Arc<KeylineDrawers>) -> Self;
}
impl DocAccess for KeylineAccess;
```

## big_cabinet::keyline_drawers::anchoring

```rust
pub use super::dialer::hosting;

pub const DEFAULT_TERM: std::time::Duration = _;

#[derive(Debug)]
pub struct AgreementChange {
    pub id: [u8; 16],
    pub counterparty: [u8; 32],
    pub host: bool,
    pub record: Option<Anchorship>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub caller: [u8; 32],
    pub id: [u8; 16],
    pub realm: [u8; 16],
    pub request: RequestAnchoring,
    pub deadline: i64,
    pub version: i64,
    pub phase: Phase,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    Denied,
    Capacity,
    Conflict,
    Terms,
    Standing,
    Identity(String),
    Host(Box<super::host::HostError>),
    Storage(sqlite_rs::SqlError),
}

pub struct Hosting { /* private fields */ }
impl Hosting {
    pub fn new(drawers: Arc<KeylineDrawers>) -> Self;
    pub async fn offer(
        &mut self,
        row: &Enrollment,
        now: i64,
    ) -> Result<Admission, Error>;
    pub async fn retire(&mut self, realm: [u8; 16], now: i64) -> Result<(), Error>;
    pub async fn history(
        &self,
        row: &Enrollment,
        device: Identifier,
        service: &DocId,
    ) -> Result<(std::collections::BTreeSet<[u8; 32]>, DocId), Error>;
    pub async fn reconcile(
        &mut self,
        row: &Enrollment,
        routes: &[String],
        now: i64,
        expires_at_ms: i64,
    ) -> Result<Option<DocId>, Error>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Reserved,
    Active,
    Expired,
    Withdrawn,
}

#[derive(Clone)]
pub struct Store { /* private fields */ }
impl Store {
    pub async fn requester_drawer(
        &self,
        record: &Anchorship,
    ) -> Result<crate::keyline_drawers::members::OpenDrawer, Error>;
    pub async fn request(
        &self,
        card: &ContactCard,
        address: DnodeAddress,
        request: RequestAnchoring,
    ) -> Result<(), Error>;
    pub async fn addresses(
        &self,
        record: &Anchorship,
    ) -> Result<Vec<(ContactCard, DnodeAddress)>, Error>;
    pub async fn advance(
        &self,
        id: [u8; 16],
        before: &Anchorship,
        status: Status,
        offer: Option<(&crate::keyline_drawers::host::Admission, i64)>,
    ) -> Result<(), Error>;
    pub fn forget_request(&self, host: [u8; 32], id: [u8; 16]);
    pub fn reservation_deadline(record: &Anchorship) -> Option<Timestamp>;
    pub async fn place_request(
        &self,
        id: [u8; 16],
        record: &Anchorship,
        addresses: Vec<DnodeAddress>,
    ) -> Result<Identifier, Error>;
    pub fn for_drawers(drawers: &Arc<KeylineDrawers>) -> Self;
    pub async fn reserve(
        &self,
        caller: [u8; 32],
        req: &RequestAnchoring,
        now: i64,
    ) -> Result<Enrollment, Error>;
    pub async fn status(
        &self,
        caller: [u8; 32],
        id: [u8; 16],
        now: i64,
    ) -> Result<Enrollment, Error>;
    pub async fn live(&self, now: i64) -> Result<Vec<Enrollment>, Error>;
    pub async fn bind(
        &self,
        row: &Enrollment,
        member: GroupKey,
        now: i64,
    ) -> Result<Enrollment, Error>;
    pub async fn withdraw(
        &self,
        row: &Enrollment,
        now: i64,
    ) -> Result<Enrollment, Error>;
    pub async fn document(&self) -> Result<DocId, Error>;
    pub async fn write(&self, values: Vec<(DatumKey, Value)>) -> Result<(), Error>;
    pub async fn read<T: DeserializeOwned>(
        &self,
        key: &DatumKey,
    ) -> Result<Option<T>, Error>;
    pub fn key(id: [u8; 16], counterparty: [u8; 32], side: Side) -> DatumKey;
    pub fn parse_key(key: &DatumKey) -> Option<([u8; 16], [u8; 32], Side)>;
    pub async fn get(
        &self,
        id: [u8; 16],
        counterparty: [u8; 32],
        side: Side,
    ) -> Result<Option<Anchorship>, Error>;
    pub async fn records(&self) -> Result<Vec<([u8; 16], Anchorship)>, Error>;
    pub async fn put(&self, id: [u8; 16], record: Anchorship) -> Result<(), Error>;
}

pub async fn announce(
    drawer: &OpenDrawer,
    previous: Option<DocId>,
    addresses: Vec<String>,
    expires_at: Timestamp,
) -> Result<DocId, Error>;
pub async fn observe_agreements(
    drawers: Arc<KeylineDrawers>,
    tx: mpsc::Sender<RevisionRead<u64, AgreementChange>>,
    stop: impl Future<Output = ()> + Send,
) -> Result<(), Error>;
```

## big_cabinet::keyline_drawers::descriptor_doc

```rust
pub fn read(doc: &Automerge) -> Result<Option<DrawerDescriptor>, String>;
pub fn stage(descriptor: &DrawerDescriptor) -> Result<Automerge, String>;
pub fn write(
    tx: &mut automerge::transaction::Transaction<'_>,
    descriptor: &DrawerDescriptor,
) -> Result<(), String>;
```

## big_cabinet::keyline_drawers::doc_ticket

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileReading {
    pub status: VerificationStatus,
    pub display_name: Option<String>,
}
impl From<Unread> for ProfileReading;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    Held,
    Fetch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unread {
    NotHeld,
    NoRoute,
    Unreachable,
    TimedOut,
    Invalid,
}
```

## big_cabinet::keyline_drawers::follow

```rust
pub async fn follow(
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    cancelled: impl Future<Output = ()>,
) -> Result<(), HostError>;
```

## big_cabinet::keyline_drawers::found

```rust
#[derive(Debug, thiserror::Error)]
pub enum FoundError<E: std::fmt::Debug> {
    Plan(PlanError<sqlite_rs::SqlError, sqlite_rs::SqlError>),
    Content(E),
    MemberList(String),
    Roster(String),
    Unstorable,
}

#[derive(Debug, Clone)]
pub struct FoundedDrawer {
    pub reference: DrawerRef,
    pub roles: Vec<(RoleKind, GroupKey)>,
}

#[derive(Debug, Clone)]
pub struct NewDrawer {
    pub realm_default: bool,
    pub accepts: Vec<DocKind>,
}

pub struct Reserved { /* private fields */ }
impl Reserved {
    pub fn new(hive: &Hive) -> Self;
    pub fn drawer(&self) -> DrawerId;
    pub fn descriptor(&self) -> DocId;
    pub fn manager_meta(&self) -> DocId;
    pub fn proxy(&self) -> GroupKey;
}

pub async fn descriptor_by_edge(hive: &Hive, drawer: DrawerId) -> Option<DocId>;
pub async fn found_drawer<E: std::fmt::Debug>(
    hive: &Arc<Hive>,
    reserved: Reserved,
    founder: &Realm,
    new: NewDrawer,
    content: impl FnOnce(&DrawerDescriptor) -> Result<Automerge, E>,
) -> Result<FoundedDrawer, FoundError<E>>;
pub async fn found_proxy(
    hive: &Arc<Hive>,
    reservation: GroupReservation,
    realm: &Realm,
) -> Result<(), PlanError<Infallible, Infallible>>;
pub async fn found_proxy_keys(
    hive: &Arc<Hive>,
    reservation: GroupReservation,
    steward: keyhive_core::principal::individual::id::IndividualId,
    device: keyhive_core::principal::individual::id::IndividualId,
) -> Result<(), PlanError<Infallible, Infallible>>;
pub fn key(group: GroupId) -> GroupKey;
```

## big_cabinet::keyline_drawers::host

```rust
#[derive(Debug, Clone)]
pub struct Admission {
    pub group: GroupKey,
    pub card: keyhive_core::contact_card::ContactCard,
    pub proof: Vec<Vec<u8>>,
}

#[derive(Debug, thiserror::Error)]
pub enum HostError {
    Commands(big_cabinet_core::doc::DocsError),
    Storage(sqlite_rs::SqlError),
    Listing(ListingError),
    Drawer(DrawerError),
    Realm(RealmError),
    Found(FoundError<String>),
    Entry(big_cabinet_core::drawer::EntryError),
    Invite(InviteHostError),
    Doc(big_hive::CreateError),
    Proxy(
        big_hive::coordinator::PlanError<
            std::convert::Infallible,
            std::convert::Infallible,
        >,
    ),
    NotADoc(DocId),
    NotListed(DocId),
    NoRealm(DrawerId),
    NoSensitiveRoot(DrawerId),
}

pub struct KeylineDrawers { /* private fields */ }
impl KeylineDrawers {
    pub async fn read_profile_ticket(
        &self,
        holder: &DocId,
        slot: &str,
        proxy: Option<ProxyClaim<'_>>,
        reach: Reach,
    ) -> Result<Result<ProfileReading, Unread>, HostError>;
    pub async fn follow_admitted(&self) -> Result<(), HostError>;
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
        secrets: Arc<SecretStore>,
        node: &str,
        invite_net: Arc<dyn InviteNetwork>,
    ) -> Result<Self, HostError>;
    pub fn invite_net(&self) -> &Arc<dyn InviteNetwork>;
    pub async fn observe_realms(
        &self,
        observer: Arc<dyn RealmObserver>,
    ) -> Result<(), HostError>;
    pub async fn realm_card(
        &self,
        drawer: DrawerId,
    ) -> Result<keyhive_core::contact_card::ContactCard, HostError>;
    pub async fn create(
        &self,
        accepts: Vec<DocKind>,
        realm_default: bool,
    ) -> Result<DrawerRef, HostError>;
    pub async fn prepare_admission(
        &self,
        reference: DrawerRef,
    ) -> Result<Admission, HostError>;
    pub fn listing(&self) -> &Listing;
    pub async fn realm_entries(&self) -> Result<Vec<RealmEntry>, HostError>;
    pub async fn inventory_drawer(
        &self,
        doc: &DocId,
    ) -> Result<Option<DrawerId>, HostError>;
    pub async fn realm(&self, drawer: DrawerId) -> Result<Realm, HostError>;
    pub async fn standing_in(
        &self,
        drawer: DrawerId,
    ) -> Result<Option<Standing>, HostError>;
    pub async fn reference_of(&self, drawer: DrawerId) -> Result<DrawerRef, HostError>;
    pub async fn open_drawer(&self, drawer: DrawerId) -> Result<OpenDrawer, HostError>;
    pub async fn get(&self, reference: DrawerRef) -> Result<OpenDrawer, HostError>;
    pub async fn default_drawer(&self) -> Result<DrawerRef, HostError>;
    pub async fn list_drawers(&self) -> Result<Vec<DrawerView>, HostError>;
    pub async fn held_drawers(&self) -> Result<Vec<DrawerRef>, HostError>;
    pub async fn dismiss(&self, drawer: DrawerId) -> Result<(), HostError>;
    pub async fn dismiss_entry(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<(), HostError>;
    pub async fn add_doc(&self, request: AddDoc) -> Result<AddedDoc, HostError>;
    pub async fn list_entries(
        &self,
        drawer: DrawerId,
        caller: &DomainAuthority<HostScope>,
        _after: u64,
        limit: u32,
        _hold_ms: u32,
    ) -> Result<EntryPage, HostError>;
    pub async fn issue_invite(
        self: &Arc<Self>,
        params: IssueInvite,
    ) -> Result<IssuedInvite, HostError>;
    pub async fn open_invite(&self, raw_link: &str) -> Result<OpenedInvite, HostError>;
    pub async fn submit_invite_bid(
        self: &Arc<Self>,
        params: SubmitInviteBid,
    ) -> Result<SubmittedInviteBid, HostError>;
    pub async fn submitted_bids(&self) -> Result<Vec<SubmittedBidView>, HostError>;
    pub async fn collect_pending_admissions(&self) -> Result<usize, HostError>;
    pub async fn list_invites(
        &self,
        drawer: DrawerId,
    ) -> Result<DrawerInvites, HostError>;
    pub async fn fetch_profile(
        &self,
        drawer: DrawerId,
        proxy: GroupKey,
    ) -> Result<ProfileFetch, HostError>;
    pub async fn list_members(
        &self,
        drawer: DrawerId,
    ) -> Result<Vec<MemberEntry>, HostError>;
    pub async fn manage_invite(
        &self,
        drawer: DrawerId,
        action: InviteAction,
    ) -> Result<(), HostError>;
    pub async fn present_profile(
        self: &Arc<Self>,
        drawer: DrawerId,
        present: PresentedAs,
    ) -> Result<(), HostError>;
    pub async fn own_profile(&self) -> Result<Option<service::OwnProfile>, HostError>;
    pub async fn change_own_profile(
        &self,
        change: DrawerText,
    ) -> Result<service::OwnProfile, HostError>;
    pub async fn drawer_text(&self, drawer: DrawerId) -> Result<DrawerText, HostError>;
    pub async fn change_text(
        &self,
        drawer: DrawerId,
        change: DrawerText,
        sensitive: bool,
    ) -> Result<(), HostError>;
}
impl crate::hive::DocRealms for KeylineDrawers;

pub trait RealmObserver: Send + Sync {
    fn minted<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;
    fn forgotten<'a>(&'a self, realm: &'a Realm) -> futures::future::BoxFuture<'a, ()>;
    fn serve_individual<'a>(
        &'a self,
        individual: IndividualId,
    ) -> futures::future::BoxFuture<'a, ()>;
    fn unserve_individual<'a>(
        &'a self,
        individual: IndividualId,
    ) -> futures::future::BoxFuture<'a, ()>;
}
```

## big_cabinet::keyline_drawers::host_service

```rust
pub struct Drawers {
    pub host: Arc<Host<DrawersHandler>>,
    pub client: Client<DrawersProtocol>,
    pub drawers: Arc<KeylineDrawers>,
}
impl Drawers {
    pub async fn node_default_drawer(&self) -> Result<DrawerRef, DrawersError>;
    pub async fn node_system_drawer(&self) -> Result<DrawerRef, DrawersError>;
    pub async fn mint_capability(
        &self,
        context: &RequestContext,
        authorization: big_cabinet_core::authority::Authorization,
        scope: HostScope,
        rights: Rights,
    ) -> Result<Capability, DrawersError>;
}

pub struct DrawersConfig {
    pub hive: Arc<Hive>,
    pub db: Database,
    pub secrets: Arc<SecretStore>,
    pub node: String,
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
    pub index: Arc<DatumSetStore>,
    pub invite_net: Arc<dyn InviteNetwork>,
}

pub type DrawersHandler = Arc<DrawersService>;

#[derive(Clone)]
pub struct DrawersService { /* private fields */ }

pub async fn boot_host(
    config: DrawersConfig,
) -> Result<(Drawers, StopToken), HostError>;
```

## big_cabinet::keyline_drawers::invites

```rust
pub type InviteFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Debug, thiserror::Error)]
pub enum InviteHostError {
    InvalidLink(String),
    NotFound(DrawerId),
    Closed,
    Expired,
    DuplicateBid,
    AmbiguousBid(DrawerId),
    MotherUnavailable,
    Failed(String),
}

pub trait InviteNetwork: Send + Sync {
    fn local_addresses(&self) -> InviteFuture<'_, Vec<DnodeAddress>>;
    fn default_host(&self) -> Option<NodeTicket> { .. }
    fn keeps_owned_drawers(&self) -> bool { .. }
    fn review<'a>(
        &'a self,
        _addresses: &'a [DnodeAddress],
        _local: GroupKey,
        _peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> { .. }
    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>>;
    fn session_ended<'a>(
        &'a self,
        _local: GroupKey,
        _peer_card: &'a [u8],
    ) -> InviteFuture<'a, ()> { .. }
}

pub struct NoopInviteNetwork;
impl InviteNetwork for NoopInviteNetwork;
```

## big_cabinet::keyline_drawers::listing

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub doc: DocId,
    pub kind: EntryKind,
    pub state: EntryState,
    pub signer: Identifier,
}

pub struct Listing { /* private fields */ }
impl Listing {
    pub fn datum_set(&self) -> &Arc<DatumSetStore>;
    pub async fn open(
        hive: &Arc<Hive>,
        db: Database,
        index: Arc<DatumSetStore>,
    ) -> Result<Self, ListingError>;
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<u64>;
    pub fn subscribe_moves(&self) -> tokio::sync::broadcast::Receiver<Arc<[DocId]>>;
    pub async fn drawers_listing(
        &self,
        doc: &DocId,
    ) -> Result<Vec<DrawerId>, ListingError>;
    pub async fn inventory_drawer(
        &self,
        doc: &DocId,
    ) -> Result<Option<DrawerId>, ListingError>;
    pub async fn track(&self, open: &OpenDrawer) -> Result<(), ListingError>;
    pub async fn resync(&self, drawer: DrawerId) -> Result<(), ListingError>;
    pub async fn step(&self) -> Result<bool, ListingError>;
    pub async fn catch_up(&self) -> Result<(), ListingError>;
    pub async fn entries(&self, drawer: DrawerId) -> Result<Vec<Entry>, ListingError>;
    pub async fn standing(
        &self,
        who: Identifier,
        drawer: DrawerId,
    ) -> Result<Option<Standing>, ListingError>;
    pub async fn dismiss(
        &self,
        drawer: DrawerId,
        doc: &DocId,
    ) -> Result<(), ListingError>;
    pub async fn is_tracked(&self, drawer: DrawerId) -> Result<bool, ListingError>;
}

#[derive(Debug, thiserror::Error)]
pub enum ListingError {
    Storage(sqlite_rs::SqlError),
    Index(String),
}
```

## big_cabinet::keyline_drawers::members

```rust
#[derive(Debug, thiserror::Error)]
pub enum DrawerError {
    Absent,
    Unreadable,
    NotADescriptor,
    Descriptor(String),
    MemberList(String),
    NoRole(RoleKind),
    UnknownRotationRole(String),
    NotAMember(GroupKey),
    Denied { needs: RoleKind },
    Plan(PlanError<Infallible, Infallible>),
    InventoryExists(String),
    Invite(super::invites::InviteHostError),
    Draining,
}
impl From<PlanError<Infallible, Infallible>> for DrawerError;

pub struct OpenDrawer { /* private fields */ }
impl OpenDrawer {
    pub async fn open(
        hive: &Arc<Hive>,
        acting: Realm,
        reference: DrawerRef,
    ) -> Result<Self, DrawerError>;
    pub fn descriptor(&self) -> &DrawerDescriptor;
    pub fn reference(&self) -> &DrawerRef;
    pub fn acting(&self) -> &Realm;
    pub fn hive(&self) -> &Arc<Hive>;
    pub fn manager_meta_doc(&self) -> &big_cabinet_core::DocId;
    pub fn member_list_doc(&self) -> &big_cabinet_core::DocId;
    pub fn sensitive_meta_doc(&self) -> Option<&big_cabinet_core::DocId>;
    pub fn role_node(&self, role: RoleKind) -> Result<GroupKey, DrawerError>;
    pub async fn require_manager(&self) -> Result<GroupKey, DrawerError>;
    pub async fn add_member(
        &self,
        who: Identifier,
        level: Level,
    ) -> Result<(), DrawerError>;
    pub async fn add_curator(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn add_member_manager(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn remove_member(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn remove_curator(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn add_relay(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn remove_relay(&self, who: Identifier) -> Result<(), DrawerError>;
    pub async fn set_role(
        &self,
        who: Identifier,
        role: ContentRole,
    ) -> Result<(), DrawerError>;
    pub async fn invite_provisionally(
        &self,
        who: Identifier,
        level: Level,
    ) -> Result<(), DrawerError>;
    pub async fn include(
        &self,
        parent: DrawerId,
        level: Level,
        through_links: bool,
    ) -> Result<(), DrawerError>;
    pub async fn cut(
        &self,
        parent: DrawerId,
        through_links: bool,
    ) -> Result<(), DrawerError>;
    pub async fn add_links_role(&mut self) -> Result<(), DrawerError>;
    pub async fn add_inventory(
        &mut self,
        name: &str,
    ) -> Result<big_cabinet_core::DocId, DrawerError>;
    pub async fn is_curator(&self) -> Result<bool, DrawerError>;
    pub async fn delist(&self, doc: DocumentId) -> Result<(), DrawerError>;
    pub async fn rotate(&mut self, removed: Identifier) -> Result<(), DrawerError>;
    pub async fn list_members(
        &self,
    ) -> Result<Vec<big_cabinet_core::drawer::service::MemberEntry>, DrawerError>;
}
```

## big_cabinet::keyline_drawers::placement

```rust
#[derive(Clone)]
pub struct Placement { /* private fields */ }
impl Placement {
    pub fn new(drawers: Arc<KeylineDrawers>, reference: DrawerRef) -> Self;
    pub async fn system(drawers: Arc<KeylineDrawers>) -> Result<Self, HostError>;
    pub fn reference(&self) -> &DrawerRef;
    pub fn drawer_doc(&self) -> DocId;
    pub fn drawers(&self) -> &Arc<KeylineDrawers>;
    pub async fn create_doc(&self, title: &str) -> Result<DocId, HostError>;
    pub async fn supply(&self, doc: &DocId) -> Result<(), HostError>;
    pub async fn listed(&self) -> Result<BTreeSet<DocId>, ListingError>;
}
```

## big_cabinet::keyline_drawers::realm

```rust
pub const SERVICE: &str = "big_cabinet.realm";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BidOutcome {
    Joined(DrawerId),
    AlreadyHeld(DrawerId),
    Invalid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrawerUse {
    Ordinary,
    Default,
    System,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InviteIndividual {
    pub individual: IndividualId,
    pub frozen: bool,
    pub served: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Realm {
    pub drawer: DrawerId,
    pub group: GroupKey,
    pub steward: IndividualId,
    pub device: IndividualId,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RealmEntry {
    pub realm: Realm,
    pub descriptor: DocId,
    pub realm_default: bool,
    pub system: bool,
    pub lapsed_at: Option<u64>,
}
impl RealmEntry {
    pub fn reference(&self) -> DrawerRef;
}

#[derive(Debug, thiserror::Error)]
pub enum RealmError {
    Storage(sqlite_rs::SqlError),
    Keyring(SecretsError),
    Held,
    Expired,
    System(DrawerId),
    NotUnbound(GroupKey),
    Unavailable,
}

pub struct Realms { /* private fields */ }
impl Realms {
    pub async fn open(
        db: Database,
        secrets: Arc<SecretStore>,
        node: &str,
    ) -> Result<Self, RealmError>;
    pub async fn delete_all(
        db: &Database,
        secrets: &SecretStore,
        node: &str,
    ) -> Result<usize, RealmError>;
    pub async fn mint(
        &self,
        drawer: DrawerId,
        group: GroupKey,
        descriptor: &DocId,
        used_as: DrawerUse,
    ) -> Result<Realm, RealmError>;
    pub async fn get(&self, drawer: DrawerId) -> Result<Option<Realm>, RealmError>;
    pub async fn realm_entry(
        &self,
        drawer: DrawerId,
    ) -> Result<Option<RealmEntry>, RealmError>;
    pub async fn realm_entries(&self) -> Result<Vec<RealmEntry>, RealmError>;
    pub async fn default_entries(&self) -> Result<Vec<RealmEntry>, RealmError>;
    pub async fn system_entries(&self) -> Result<Vec<RealmEntry>, RealmError>;
    pub async fn set_standing(
        &self,
        drawer: DrawerId,
        lapsed_at: Option<u64>,
    ) -> Result<(), RealmError>;
    pub async fn all(&self) -> Result<Vec<Realm>, RealmError>;
    pub async fn forget(&self, drawer: DrawerId) -> Result<(), RealmError>;
    pub async fn register_all(&self, hive: &Hive) -> Result<(), RealmError>;
    pub async fn register(hive: &Hive, realm: &Realm) -> Result<(), RealmError>;
    pub async fn seed(&self, who: IndividualId) -> Result<Seed, KeyUnavailable>;
    pub async fn sign(
        &self,
        who: IndividualId,
        message: &[u8],
    ) -> Result<[u8; 64], KeyUnavailable>;
    pub async fn kek(&self, who: IndividualId) -> Result<Kek, KeyUnavailable>;
    pub async fn mint_unbound(
        &self,
        group: GroupKey,
        invite_drawer: DrawerId,
        invite_realm: DrawerId,
        bid_doc: &DocId,
        invite_doc: &DocId,
        bid_device: IndividualId,
        expires_at: Option<Timestamp>,
        nonce: [u8; 32],
        invite_commitment: [u8; 32],
    ) -> Result<UnboundRealm, RealmError>;
    pub async fn record_submission(
        &self,
        attempt: &UnboundRealm,
        notice: &InviteNotice,
    ) -> Result<(), RealmError>;
    pub async fn submitted_bids(&self) -> Result<Vec<SubmittedBid>, RealmError>;
    pub async fn unbound_realms(&self) -> Result<Vec<UnboundRealm>, RealmError>;
    pub async fn unbound_realm(
        &self,
        group: GroupKey,
    ) -> Result<Option<UnboundRealm>, RealmError>;
    pub async fn bind_unbound(
        &self,
        group: GroupKey,
        drawer: DrawerId,
        descriptor: &DocId,
    ) -> Result<Realm, RealmError>;
    pub async fn discard_unbound(
        &self,
        group: GroupKey,
        outcome: BidOutcome,
    ) -> Result<Option<UnboundRealm>, RealmError>;
    pub async fn mint_invite_individual(
        &self,
        hive: &Hive,
        served: bool,
    ) -> Result<IndividualId, RealmError>;
    pub async fn import_invite_individual(
        &self,
        hive: &Hive,
        bundle: &PrekeyBundle,
        frozen: bool,
        served: bool,
    ) -> Result<IndividualId, RealmError>;
    pub async fn invite_individuals(&self) -> Result<Vec<InviteIndividual>, RealmError>;
    pub async fn set_invite_individual_served(
        &self,
        individual: IndividualId,
        served: bool,
    ) -> Result<(), RealmError>;
    pub async fn forget_invite_individual(
        &self,
        individual: IndividualId,
    ) -> Result<(), RealmError>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct SubmittedBid {
    pub group: GroupKey,
    pub invite_drawer: DrawerId,
    pub submitted_at: Timestamp,
    pub expires_at: Option<Timestamp>,
    pub notice: InviteNotice,
    pub outcome: Option<BidOutcome>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnboundRealm {
    pub group: GroupKey,
    pub steward: IndividualId,
    pub device: IndividualId,
    pub invite_drawer: DrawerId,
    pub invite_realm: DrawerId,
    pub bid_doc: DocId,
    pub invite_doc: DocId,
    pub bid_device: IndividualId,
    pub expires_at: Option<Timestamp>,
    pub nonce: [u8; 32],
    pub invite_commitment: [u8; 32],
}
```

## big_cabinet::keyline_drawers::titles

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DrawerText {
    pub title: Option<String>,
    pub description: Option<String>,
}
```

## big_cabinet::schema

```rust
#[derive(Debug, Clone)]
pub struct SchemaHandle { /* private fields */ }
impl SchemaHandle {
    pub fn datum_tag(&self) -> &str;
    pub fn lexicon(&self) -> &Value;
    pub fn compiled(&self) -> &CompiledSchema;
    pub fn sidecar(&self) -> Option<Bundle<'_>>;
}

pub struct SchemaRegistration {
    pub datum_tag: String,
    pub lexicon: Value,
    pub supplement: Option<Value>,
}
impl SchemaRegistration {
    pub fn new(datum_tag: impl Into<String>, lexicon: Value) -> Self;
    pub fn with_supplement(mut self, supplement: Value) -> Self;
}

pub struct SchemaRegistrationGroup<'a> {
    pub sidecar: Option<Bundle<'a>>,
    pub registrations: Vec<SchemaRegistration>,
    pub carried_lexicons: Vec<Value>,
}
impl<'a> SchemaRegistrationGroup<'a> {
    pub fn new(
        sidecar: Option<Bundle<'a>>,
        registrations: impl IntoIterator<Item = SchemaRegistration>,
        carried_lexicons: Vec<Value>,
    ) -> Self;
}

#[derive(Debug)]
pub struct SchemaRepo { /* private fields */ }
impl SchemaRepo {
    pub fn open<'a>(
        groups: impl IntoIterator<Item = SchemaRegistrationGroup<'a>>,
    ) -> Result<Self, SchemaRepoError>;
    pub fn with_groups<'a>(
        &self,
        groups: impl IntoIterator<Item = SchemaRegistrationGroup<'a>>,
    ) -> Result<Self, SchemaRepoError>;
    pub fn register(
        &self,
        owner: &str,
        group: SchemaRegistrationGroup<'_>,
    ) -> Result<(), SchemaRepoError>;
    pub fn retire(&self, owner: &str);
    pub fn schemas(&self) -> Vec<SchemaHandle>;
    pub fn is_boot_schema(&self, datum_tag: &str) -> bool;
    pub fn resolve_for_read(&self, datum_tag: &str) -> Option<SchemaHandle>;
    pub fn reference_tags(&self) -> Vec<String>;
    pub fn require_for_write(
        &self,
        datum_tag: &str,
    ) -> Result<SchemaHandle, SchemaRepoError>;
}

#[derive(Debug, Error)]
pub enum SchemaRepoError {
    EmptyDatumTag,
    DuplicateDatumTag(String),
    ConflictingDefs(String),
    SidecarInvalid { source: UniverseError },
    Admission { tag: String, source: Box<LexiconAdmissionError> },
    UnknownDatum { tag: String },
}
```
