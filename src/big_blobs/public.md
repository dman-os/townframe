# Public API of `big_blobs`

Written by `cargo x guardrails api --package big_blobs --bless`.

External crates in signatures: `automerge`, `bytes`, `futures`, `iroh`, `iroh_blobs`, `keyhive_crypto`, `serde_json`, `tokio`.

## big_blobs

```rust
pub use service::BlobService;
pub use service::Blobs;
pub use service::Config;
pub use service::Storage;
pub use service::boot;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Coverage {
    pub gaps: Vec<CoverageGap>,
}
impl Coverage {
    pub fn is_complete(&self) -> bool;
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CoverageGap {
    UnselectedRoot,
    UnsupportedSelfDoc,
    Metadata { drawer: DocId, selection: InventorySelection },
    InventoryMissing { drawer: DocId, selection: InventorySelection },
    InventoryUnreadable { inventory: DocId },
    PinsIncomplete { inventory: DocId },
    ObjectMissing { inventory: DocId, digest: BlobId },
    BytesMissing { inventory: DocId, digest: BlobId },
    PublicationPending { inventory: DocId, digest: BlobId },
}

#[derive(Clone)]
pub struct InventoryMirrors { /* private fields */ }
impl InventoryMirrors {
    pub fn subscribe_changes(&self) -> watch::Receiver<u64>;
    pub async fn select_drawer(
        &self,
        drawer: DocId,
        selection: Option<InventorySelection>,
    ) -> Res<()>;
    pub async fn override_drawer_inventory(
        &self,
        drawer: DocId,
        selection: Option<InventorySelection>,
    ) -> Res<()>;
    pub async fn coverage(&self, root: &DocId) -> Res<Coverage>;
    pub async fn select_inventory(&self, inventory: DocId, owner: String) -> Res<()>;
    pub async fn deselect_inventory(&self, inventory: DocId, owner: String) -> Res<()>;
    pub async fn drive_routes(&self, sink: &impl RouteSink) -> Res<()>;
    pub fn restrict_mirror(&self, local: Identifier);
    pub fn permit_mirror(
        &self,
        local: Identifier,
        reservation: Option<PinReservation>,
        mut sources: Vec<Connection>,
        slot: Arc<Semaphore>,
    );
    pub async fn pin_reservation(
        &self,
        inventory: &DocId,
        objects: u32,
        bytes: u64,
    ) -> Res<Option<PinReservation>>;
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct InventorySelection {
    pub root: MetaRoot,
    pub name: String,
}

pub trait RouteSink {
    fn update(
        &self,
        peer: PeerKey,
        update: RouteUpdate,
    ) -> impl Future<Output = Res<()>>;
    fn remove_peer(&self, peer: PeerKey) -> impl Future<Output = Res<()>>;
}
```

## big_blobs::documents

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DeferralReason {
    Document { doc_id: DocId, error: DocsError },
    DatumUnavailable { doc_id: DocId, datum_key: DatumKey },
    BytesUnavailable { plaintext: BlobId, ciphertext: Option<BlobId> },
    UnsupportedEncoding { content_encoding: String },
    UnsupportedReference,
    UnsupportedKey,
    RepresentationMismatch,
}

#[derive(Clone)]
pub struct DocumentBlobs { /* private fields */ }
impl DocumentBlobs {
    pub fn new(
        docs: Client<DocsProtocol>,
        capability: tokio::sync::watch::Receiver<CapId>,
        store: Store,
        provider: Arc<CipherBlobProvider>,
        roots: PairRoots,
    ) -> Self;
    pub async fn claims(
        &self,
        context: &RequestContext,
        doc_id: &DocId,
    ) -> Res<DocumentClaims>;
    pub async fn reconcile(
        &self,
        context: &RequestContext,
        doc_id: &DocId,
    ) -> Res<DocumentReconcile>;
}

#[derive(Debug, Default)]
pub struct DocumentClaims {
    pub heads: Vec<ChangeHash>,
    pub representations: BTreeMap<BlobId, u64>,
    pub pins: BTreeMap<BlobId, u64>,
    pub deferred: Vec<DocumentDeferral>,
}
impl DocumentClaims {
    pub fn is_claimed(&self, id: &BlobId) -> Option<bool>;
    pub fn release_candidates(&self, previous: &BTreeSet<BlobId>) -> BTreeSet<BlobId>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentDeferral {
    pub datum_key: Option<DatumKey>,
    pub reason: DeferralReason,
}

#[derive(Debug, Default)]
pub struct DocumentReconcile {
    pub heads: Vec<ChangeHash>,
    pub retained: Vec<RetainedRepresentation>,
    pub claims: DocumentClaims,
    pub deferred: Vec<DocumentDeferral>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetainedRepresentation {
    pub blob_key: DatumKey,
    pub cipher_key: DatumKey,
    pub plaintext: BlobId,
    pub ciphertext: BlobId,
    pub length_octets: u64,
}
```

## big_blobs::encrypt

```rust
pub const CONTENT_ENCODING_AES128GCM: &str = "aes128gcm";
pub const DEFAULT_PADDING: Padding = _;
pub const PROVIDER_NAME: &str = "daybook-cipherblob-v1";
pub const RECORD_SIZE: u64 = _;
pub const TAG_CT_PREFIX: &str = "ct:";
pub const TAG_PT_PREFIX: &str = "pt:";

pub struct CipherBlobProvider { /* private fields */ }
impl CipherBlobProvider {
    pub fn remove(&self, ciphertext: &Hash);
    pub fn new() -> Self;
    pub async fn register_pair(
        &self,
        store: &Store,
        roots: &PairRoots,
        c_hash: Hash,
        key: &MasterKey,
        p_hash: Hash,
        encoding: EncodingParams,
    ) -> Res<()>;
    pub async fn register_pair_with_provenance(
        &self,
        store: &Store,
        roots: &PairRoots,
        c_hash: Hash,
        key: &MasterKey,
        p_hash: Hash,
        encoding: EncodingParams,
        doc_id: &str,
        branch_path: &str,
    ) -> Res<()>;
    pub async fn install(
        &self,
        store: &Store,
        roots: &PairRoots,
        key: &MasterKey,
        p_hash: Hash,
        encoding: EncodingParams,
    ) -> Res<Hash>;
    pub async fn install_with_provenance(
        &self,
        store: &Store,
        roots: &PairRoots,
        key: &MasterKey,
        p_hash: Hash,
        encoding: EncodingParams,
        doc_id: &str,
        branch_path: &str,
    ) -> Res<Hash>;
    pub fn register(
        self: &Arc<Self>,
        virtuals: &iroh_blobs::store::virtual_blob::VirtualProviders,
    ) -> std::io::Result<()>;
}
impl Default for CipherBlobProvider;
impl iroh_blobs::store::virtual_blob::Provider for CipherBlobProvider;

pub trait CipherKeySource: Send + Sync {
    async fn key_for(&self, c: &Hash) -> Res<MasterKey>;
    async fn encoding_for(&self, _c: &Hash) -> Res<EncodingParams> { .. }
}

pub struct CipherReader { /* private fields */ }
impl CipherReader {
    pub async fn open(
        store: &Store,
        keys: &dyn CipherKeySource,
        ct_hash: Hash,
        p_len: u64,
    ) -> Res<Option<Self>>;
    pub fn plaintext_len(&self) -> u64;
    pub fn read_plaintext_at(&self, offset: u64, size: usize) -> Res<Bytes>;
}

pub trait DownloadLedger: Send + Sync {
    async fn meta(&self, c_hash: &Hash) -> Res<Option<(HeaderFacts, Padding)>>;
    async fn set_meta(
        &self,
        c_hash: &Hash,
        facts: HeaderFacts,
        padding: Padding,
    ) -> Res<()>;
    async fn spill_len(&self, c_hash: &Hash) -> Res<u64>;
    async fn open_spill(&self, c_hash: &Hash, keep: Option<u64>) -> Res<Box<dyn Spill>>;
    fn read_spill(&self, c_hash: &Hash) -> SpillStream;
    async fn clear(&self, c_hash: &Hash) -> Res<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncodingParams {
    pub record_size: u64,
    pub padding: Padding,
}
impl EncodingParams {
    pub const DEFAULT: Self = _;
    pub fn new(record_size: u64, padding: Padding) -> Res<Self>;
    pub fn from_encoding_parameters(
        content_encoding: &str,
        parameters: &serde_json::Value,
    ) -> Res<Self>;
    pub fn to_encoding_parameters(&self) -> serde_json::Value;
}
impl Default for EncodingParams;

#[derive(Clone, Copy, Debug)]
pub struct HeaderFacts {
    pub salt: [u8; SALT_LEN],
    pub rs: u32,
    pub idlen: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct JwkOct {
    pub kty: String,
    pub k: String,
}
impl JwkOct {
    pub fn from_master_key(key: &MasterKey) -> Self;
    pub fn to_master_key(&self) -> Res<MasterKey>;
}

#[derive(Clone, Default)]
pub struct MapKeySource(pub HashMap<Hash, MasterKey>);
impl CipherKeySource for MapKeySource;

#[derive(Clone, PartialEq, Eq)]
pub struct MasterKey(_);
impl MasterKey {
    pub fn random() -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum Padding {
    Padme,
}

pub type Res<T> = eyre::Result<T>;

pub trait Spill: Send {
    async fn append(&mut self, bytes: bytes::Bytes) -> std::io::Result<()>;
    async fn finish(self: Box<Self>) -> std::io::Result<()>;
}

pub type SpillStream = std::pin::Pin<
    Box<dyn futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + Sync>,
>;

pub async fn add_encrypted(
    store: &Store,
    provider: &CipherBlobProvider,
    roots: &PairRoots,
    key: &MasterKey,
    encoding: EncodingParams,
    plaintext: &[u8],
) -> Res<(Hash, Hash)>;
pub async fn add_encrypted_stream<S>(
    store: &Store,
    provider: &CipherBlobProvider,
    roots: &PairRoots,
    key: &MasterKey,
    encoding: EncodingParams,
    p_stream: S,
) -> Res<(Hash, Hash)>
where
    S: futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + Sync + 'static;
pub async fn download_encrypted(
    store: &Store,
    provider: &CipherBlobProvider,
    roots: &PairRoots,
    conn: impl GetStreamPair,
    c_hash: Hash,
    keys: &dyn CipherKeySource,
    ledger: Option<&dyn DownloadLedger>,
) -> Res<Hash>;
pub async fn drop_pair_tags(store: &Store, c_hash: Hash) -> Res<()>;
pub async fn ensure_stored<S>(
    store: &Store,
    p_stream: S,
) -> Res<(iroh_blobs::api::TempTag, Hash)>
where
    S: futures::Stream<Item = std::io::Result<bytes::Bytes>> + Send + Sync + 'static;
pub async fn get_decrypted(
    store: &Store,
    keys: &dyn CipherKeySource,
    ct_hash: Hash,
) -> Res<Vec<u8>>;
pub async fn has_pair_tags(store: &Store, c_hash: Hash) -> Res<bool>;
pub fn decrypt_bytes(key: &MasterKey, ciphertext: impl AsRef<[u8]>) -> Res<Vec<u8>>;
pub fn encrypt_bytes(key: &MasterKey, plaintext: &[u8]) -> Vec<u8>;
pub fn encrypt_with_rs(
    key: &MasterKey,
    plaintext: &[u8],
    rs: u64,
    padding: Padding,
) -> Vec<u8>;
```

## big_blobs::pair_roots

```rust
#[derive(Clone)]
pub struct PairRoots { /* private fields */ }
impl PairRoots {
    pub async fn boot(sql: Database) -> Res<Self>;
    pub async fn record_before_root(&self, c_hash: Hash) -> Res<()>;
    pub async fn record_before_root_with_provenance(
        &self,
        c_hash: Hash,
        doc_id: &str,
        branch_path: &str,
    ) -> Res<()>;
    pub async fn clear(&self, c_hash: Hash) -> Res<()>;
    pub async fn unresolved(&self) -> Res<Vec<UnresolvedPair>>;
}

pub struct UnresolvedPair {
    pub cipher_hash: Hash,
    pub claimed_by: Option<(String, String)>,
}
```

## big_blobs::parts

```rust
pub static BLOBS_NAMESPACE: std::sync::LazyLock<Namespace> = _;

#[derive(Debug, Clone, Copy)]
pub struct BlobPolicy;
impl<X: QueryExecutor> AccessPolicy<X> for BlobPolicy;

#[derive(Clone)]
pub struct Parts { /* private fields */ }
impl Parts {
    pub async fn open(hive: &Hive) -> Self;
    pub fn namespace(&self) -> &HivePartStore<Database>;
}
```

## big_blobs::projection

```rust
#[derive(Clone)]
pub struct BlobProjection { /* private fields */ }
impl BlobProjection {
    pub async fn new(sql: Database) -> Res<Self>;
    pub fn rearm(&self);
    pub async fn query_digest(&self, blob_id: &BlobId) -> Res<Vec<DatumRoute>>;
    pub async fn query_doc(&self, doc_id: &DocId) -> Res<Vec<BlobReference>>;
    pub async fn source_revision(&self) -> Res<u64>;
    pub async fn open(
        &self,
        after: u64,
    ) -> Result<
        KeyedFrontierRevisionReader<'_, DatumRoute, BlobReference>,
        KeyedFrontierError,
    >;
    pub async fn run(
        &self,
        datum_set: Arc<DatumSetStore>,
        docs: Client<DocsProtocol>,
        capability: watch::Receiver<CapId>,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Res<()>;
}
impl RevisionedStore for BlobProjection;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobReference {
    pub route: DatumRoute,
    pub blob_id: BlobId,
    pub length_octets: u64,
}
```

## big_blobs::schema

```rust
pub fn registration() -> SchemaRegistrationGroup<'static>;
```

## big_blobs::service

```rust
pub const DEFAULT_UPLOAD_HOLD_GRACE: std::time::Duration = _;

pub struct BlobService {
    pub provider: Arc<CipherBlobProvider>,
    pub roots: PairRoots,
    /* private fields */
}
impl BlobService {
    pub fn store(&self) -> &Store;
    pub async fn reach(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob_id: BlobId,
    ) -> Result<Reached, BlobsError>;
    pub async fn retracted(&self, context: &RequestContext, handle: CapId) -> Res<()>;
    pub fn spawner(&self) -> &service_utils_rs::Spawner;
    pub async fn stat(&self, blob_id: &BlobId) -> Res<Option<BlobInfo>>;
    pub async fn read_all(
        &self,
        blob_id: &BlobId,
        max_octets: u64,
    ) -> Res<Option<Vec<u8>>>;
    pub async fn announce(&self, blob_id: BlobId) -> Res<()>;
    pub async fn availability_revision(&self) -> Res<u64>;
    pub async fn open_availability(
        &self,
        after: u64,
    ) -> Res<KeyedFrontierRevisionReader<'_, BlobId, BlobInfo>>;
    pub async fn import_stream<S>(&self, stream: S) -> Res<ImportedBlob>
    where
        S: Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static;
    pub async fn adopt_import(
        &self,
        imported: &ImportedBlob,
        document: &big_cabinet_core::DocId,
    ) -> Res<()>;
    pub async fn release_import(&self, imported: &ImportedBlob) -> Res<()>;
}
#[cfg(not(unix))]
impl Handler<ImportFile> for BlobService;
#[cfg(unix)]
impl Handler<ImportFile> for BlobService;
impl Handler<MintBlobsCapability> for BlobService;
impl Handler<PutBlob> for BlobService;
impl Handler<ReadBlob> for BlobService;
impl Handler<StatBlob> for BlobService;

pub struct Blobs {
    pub service: Arc<BlobService>,
    pub host: Arc<Host<Arc<BlobService>>>,
    pub client: Client<BlobsProtocol>,
}
impl Blobs {
    pub fn lost_at_boot(&self) -> &[iroh_blobs::Hash];
    pub fn lost_digests(&self) -> &std::collections::HashSet<BlobId>;
    pub async fn put(
        &self,
        context: RequestContext,
        capability: CapId,
        body: ByteBody,
    ) -> Result<BlobInfo, ClientError<BlobsError>>;
    #[cfg(unix)]
    pub async fn import_file(
        &self,
        context: RequestContext,
        capability: CapId,
        descriptors: Vec<std::os::fd::OwnedFd>,
    ) -> Result<Vec<ImportFileResult>, ClientError<BlobsError>>;
    pub async fn read(
        &self,
        context: RequestContext,
        capability: CapId,
        blob_id: BlobId,
        range: Option<method_core::ByteRange>,
    ) -> Result<ByteBody, ClientError<BlobsError>>;
}

pub struct Config {
    pub upload_hold_grace: Option<std::time::Duration>,
    pub storage: Storage,
    pub sql: Database,
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
}

#[cfg(unix)]
pub type DescriptorImport = fn(std::os::fd::OwnedFd) -> Result<ByteBody, BlobsError>;

#[derive(Clone)]
pub struct ImportedBlob {
    pub info: BlobInfo,
    /* private fields */
}
impl std::fmt::Debug for ImportedBlob;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reached {
    pub handle: CapId,
    pub info: BlobInfo,
}

pub struct Storage { /* private fields */ }
impl Storage {
    pub fn new(
        store: Store,
        virtuals: &iroh_blobs::store::virtual_blob::VirtualProviders,
    ) -> Res<Self>;
    pub fn memory() -> Res<Self>;
    pub fn with_lost(mut self, lost: Vec<iroh_blobs::Hash>) -> Self;
    pub fn keep_alive(mut self, guard: impl std::any::Any + Send + Sync) -> Self;
    #[cfg(unix)]
    pub fn with_descriptor_import(mut self, import: DescriptorImport) -> Self;
}

pub async fn boot(config: Config) -> Res<(Blobs, StopToken)>;
```

## big_blobs::sync

```rust
#[derive(Clone)]
pub struct BlobSyncBackend { /* private fields */ }
impl BlobSyncBackend {
    pub fn new(
        mirrors: InventoryMirrors,
        endpoint: iroh::Endpoint,
        address_lookup: iroh::address_lookup::MemoryLookup,
    ) -> Self;
    pub fn register_pair(
        &self,
        key: PeerKey,
        ours: Identifier,
        session: big_hive::Connection,
        addr: iroh::EndpointAddr,
    );
    pub fn register_peer_addr(&self, peer_id: PeerKey, addr: iroh::EndpointAddr);
    pub fn unregister_peer_addr(&self, peer_id: PeerKey);
    pub fn active_peer_ids(&self) -> Vec<PeerKey>;
    pub fn for_peer(&self, peer: PeerKey) -> PeerBlobs;
}

#[derive(Clone)]
pub struct PeerBlobs { /* private fields */ }
impl SyncBackend for PeerBlobs;

#[derive(Clone, PartialEq, Eq)]
pub struct PinReservation { /* private fields */ }
impl PinReservation {
    pub fn bytes(&self) -> u64;
}
```

## big_blobs::workers

```rust
pub struct BlobWorkers {
    pub projection: Arc<BlobProjection>,
    pub parts: Parts,
    pub mirrors: crate::admission::InventoryMirrors,
    pub follower_passes: Arc<std::sync::atomic::AtomicU64>,
}

pub type MintCapability = Arc<
    dyn Fn(
        big_cabinet_core::doc::DocScope,
    ) -> BoxFuture<'static, Result<CapId, ClientError<DocsError>>> + Send + Sync,
>;

pub struct WorkerConfig {
    pub sql: Database,
    pub service: Arc<BlobService>,
    pub docs: Client<DocsProtocol>,
    pub mint: MintCapability,
    pub drawers: Arc<KeylineDrawers>,
    pub datum_set: Arc<DatumSetStore>,
    pub parts: Parts,
    pub hive: Arc<Hive>,
    pub acting: Acting,
}

pub async fn boot(config: WorkerConfig) -> Res<(BlobWorkers, StopToken)>;
pub async fn mirrored_inventories(
    sql: &Database,
    drawer: &DocId,
) -> Res<Option<BTreeMap<String, DocId>>>;
pub fn inventory_part(document: &DocId) -> PartKey;
```
