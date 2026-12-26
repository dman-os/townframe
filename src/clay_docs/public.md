# Public API of `clay_docs`

Written by `cargo x guardrails api --package clay_docs --bless`.

External crates in signatures: `serde`, `serde_json`, `tokio`.

## clay_docs

```rust
#[derive(Clone)]
pub struct DocumentAccess { /* private fields */ }
impl DocumentAccess {
    pub fn watch(
        &self,
        selection: WatchSelection,
    ) -> Result<DocumentWatch, AccessError>;
    pub fn mutate(
        &self,
        route: FacetRoute,
        mutation: FacetMutation,
    ) -> Result<Operation, AccessError>;
    pub fn document(
        &self,
        document: String,
        branch: String,
    ) -> Result<DocumentRef, AccessError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DocumentError {
    Access(AccessError),
    SubscriptionLagged,
}

pub struct DocumentGrant {
    pub document: String,
    pub branch: String,
    pub facets: Vec<FacetAccess>,
}

#[derive(Clone)]
pub struct DocumentRef { /* private fields */ }
impl DocumentRef {
    pub fn document_id(&self) -> &str;
    pub fn branch(&self) -> &str;
    pub fn access(&self) -> DocumentAccess;
    pub fn mutate(
        &self,
        tag: String,
        key_id: String,
        mutation: FacetMutation,
    ) -> Result<Operation, AccessError>;
    pub fn facet<T: serde::de::DeserializeOwned + serde::Serialize>(
        &self,
        tag: String,
        key_id: String,
    ) -> Result<Facet<T>, AccessError>;
}

#[derive(Clone)]
pub struct DocumentService { /* private fields */ }
impl DocumentService {
    pub fn new(capacity: usize) -> Self;
    pub async fn durable<St: OrderedStore + 'static>(
        store: Arc<St>,
        capacity: usize,
    ) -> Result<(Self, impl Future<Output = ()> + use<St>), StoreError>;
    pub fn persisted(&self) -> impl Future<Output = ()> + use<>;
    pub fn close_persistence(&self);
    pub fn grant_config(
        &self,
        host: &Host,
        instance: &Instance,
        binding: &str,
        acl: Vec<FacetAccess>,
    ) -> Result<DocumentRef, AccessError>;
    pub fn mock_documents(&self) -> MockDocuments;
    pub fn grant_documents(
        &self,
        host: &Host,
        instance: &Instance,
        grants: Vec<DocumentGrant>,
    ) -> Result<DocumentAccess, AccessError>;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DocumentSnapshot {
    pub revision: u64,
    pub facets: BTreeMap<FacetRoute, FacetValue>,
    pub pending: BTreeSet<u64>,
    pub freshness: Freshness,
    pub revoked: bool,
}

#[derive(Clone)]
pub struct DocumentWatch { /* private fields */ }
impl DocumentWatch {
    pub fn current(&self) -> Result<DocumentSnapshot, AccessError>;
    pub async fn next(
        &self,
        after_revision: u64,
    ) -> Result<DocumentSnapshot, DocumentError>;
    pub fn subscribe(&self) -> Result<watch::Receiver<DocumentSnapshot>, AccessError>;
    pub fn read(&self, route: &FacetRoute) -> Result<FacetValue, AccessError>;
    pub fn refresh(&self) -> Result<DocumentSnapshot, AccessError>;
    pub fn select(&self, selection: WatchSelection) -> Result<(), AccessError>;
    pub fn close(&self);
}

#[derive(Clone)]
pub struct Facet<T> {
    pub watch: DocumentWatch,
    /* private fields */
}
impl<T: serde::de::DeserializeOwned + serde::Serialize> Facet<T> {
    pub fn state(&self, snapshot: &DocumentSnapshot) -> FacetValue<T>;
    pub fn value(&self, snapshot: &DocumentSnapshot) -> Option<T>;
    pub fn write(&self, value: T) -> Result<Operation, AccessError>;
}
impl<T> PartialEq for Facet<T>;

#[derive(Clone, Debug, Default)]
pub struct FacetAccess {
    pub tag: String,
    pub key_id: Option<String>,
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub delete: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FacetMutation {
    Write(Value),
    Create(Value),
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct FacetRoute {
    pub document: String,
    pub branch: String,
    pub tag: String,
    pub key_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FacetSelection {
    Tags(BTreeSet<String>),
    Keys(BTreeSet<(String, String)>),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FacetValue<T = Value> {
    Loading,
    Absent,
    Present(T),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Freshness {
    Cached,
    Refreshing,
    Current,
}

#[derive(Clone)]
pub struct MockDocuments { /* private fields */ }
impl MockDocuments {
    pub fn bind_config(&self, binding: String, document: String, branch: String);
    pub fn get(&self, route: &FacetRoute) -> Option<Value>;
    pub fn seed(&self, route: FacetRoute, value: Value);
    pub fn complete(&self, id: u64, outcome: Result<(), OperationError>);
    pub fn settle(&self, accept: bool);
    pub fn external_change(&self, route: FacetRoute, value: Option<Value>);
    pub fn hold_refreshes(&self, hold: bool);
    pub fn complete_refreshes(&self);
    pub fn reads(&self) -> Vec<FacetRoute>;
    pub fn cached_routes(&self) -> BTreeSet<FacetRoute>;
    pub fn pending_refreshes(&self) -> usize;
}

#[derive(Clone)]
pub struct Operation { /* private fields */ }
impl Operation {
    pub fn id(&self) -> u64;
    pub fn current(&self) -> OperationReceipt;
    pub fn subscribe(&self) -> watch::Receiver<OperationReceipt>;
    pub async fn next(
        &self,
        after_revision: u64,
    ) -> Result<Option<OperationReceipt>, DocumentError>;
}
impl std::fmt::Debug for Operation;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
pub enum OperationError {
    Rejected { message: String },
    Transport { message: String, outcome_unknown: bool },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationReceipt {
    pub id: u64,
    pub revision: u64,
    pub status: OperationStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OperationStatus {
    LocallyApplied,
    Accepted,
    RolledBack(OperationError),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WatchSelection {
    pub documents: BTreeSet<String>,
    pub branch: String,
    pub facets: FacetSelection,
}
```
