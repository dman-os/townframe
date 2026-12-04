use crate::encrypt::CipherBlobProvider;
use crate::ownership::ByteOwnership;
use crate::pair_roots::PairRoots;
use big_blobs_core::BlobId;
use big_blobs_core::protocol::*;
use big_cabinet::authority::DomainAuthority;
use big_cabinet::capability::DomainCapabilities;
use big_cabinet_core::authority::AuthorityProtocol;
use big_cabinet_core::authority::AuthorityServiceError;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Capability;
use big_cabinet_core::authority::Namespace;
use big_cabinet_core::authority::Rights;
use big_sync_core::keyed_frontier::KeyedFrontier;
use big_sync_core::keyed_frontier::KeyedFrontierTransaction;
use big_sync_core::revisioned_store::KeyedFrontierRevisionReader;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader as _;
use bytes::Bytes;
use futures::Stream;
use futures::StreamExt;
use iroh_blobs::Hash;
use iroh_blobs::api::Store;
use iroh_blobs::api::TempTag;
use iroh_blobs::api::proto::BlobStatus;
use keyed_frontier_sqlite::SqliteFrontierCodec;
use keyed_frontier_sqlite::SqliteFrontierSelector;
use keyed_frontier_sqlite::SqliteKeyedFrontier;
use method_core::ByteBody;
use method_core::ByteSpan;
use method_core::ContextError;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::Transport;
use service_utils_rs::Body;
use service_utils_rs::CallOrigin;
use service_utils_rs::ClientError;
use service_utils_rs::Envelope;
use service_utils_rs::Handler;
use service_utils_rs::Host;
use service_utils_rs::HttpMetadata;
use service_utils_rs::RequestContext;
use service_utils_rs::ResponseEnvelope;
use service_utils_rs::StopToken;
use sqlite_rs::Database;
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncSeekExt;
use tokio::sync::Notify;
use utils_rs::prelude::Res;

#[derive(Clone)]
pub struct ImportedBlob {
    pub info: BlobInfo,
    staging_id: [u8; 32],
}

impl ImportedBlob {
    pub(crate) fn new(info: BlobInfo) -> Self {
        Self {
            info,
            staging_id: rand::random(),
        }
    }

    pub(crate) fn owner(&self) -> String {
        format!(
            "upload:{}",
            data_encoding::HEXLOWER.encode(&self.staging_id)
        )
    }
}

impl std::fmt::Debug for ImportedBlob {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ImportedBlob")
            .field("info", &self.info)
            .finish_non_exhaustive()
    }
}

/// The blob store a node is handed. The service opens no location itself: the composition root
/// builds the store ([`Storage::memory`] here, the filesystem one in `big_blobs_native`, the
/// browser's in `big_blobs_web`) and passes it in.
pub struct Storage {
    store: Store,
    provider: Arc<CipherBlobProvider>,
    /// What must live as long as the store: a filesystem store's exclusive owner lock.
    keep_alive: Vec<Box<dyn std::any::Any + Send + Sync>>,
    /// Blobs the store held when it was last open and no longer has (a browser evicted their
    /// files): see [`Storage::with_lost`].
    lost: Vec<iroh_blobs::Hash>,
    #[cfg(unix)]
    descriptor_import: Option<DescriptorImport>,
}

/// Turns a descriptor an `ImportFile` call carries into the bytes to put, refusing what is not a
/// regular file. It is the native composition's: reading a descriptor needs `pread`, which the
/// portable core does not link.
#[cfg(unix)]
pub type DescriptorImport = fn(std::os::fd::OwnedFd) -> Result<ByteBody, BlobsError>;

impl Storage {
    /// A store built by a composition, with the virtual-blob registry its constructor returned
    /// (`new_with_virtuals`): the cipher provider is registered there.
    pub fn new(
        store: Store,
        virtuals: &iroh_blobs::store::virtual_blob::VirtualProviders,
    ) -> Res<Self> {
        let provider = Arc::new(CipherBlobProvider::new());
        provider.register(virtuals)?;
        Ok(Self {
            store,
            provider,
            keep_alive: Vec::new(),
            lost: Vec::new(),
            #[cfg(unix)]
            descriptor_import: None,
        })
    }

    /// A store that lives and dies with the process. Must be called inside a tokio runtime.
    pub fn memory() -> Res<Self> {
        let (memory, virtuals) =
            iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
        Self::new(Store::from(memory), &virtuals)
    }

    /// The blobs the store lost between runs, which a durable store reports when it opens (a browser
    /// may evict OPFS). The node still believes it holds them: whoever boots the node's workers asks
    /// [`Blobs::lost_at_boot`] and reconciles its claims. Not a second constructor: a store that
    /// loses nothing never calls this.
    #[must_use]
    pub fn with_lost(mut self, lost: Vec<iroh_blobs::Hash>) -> Self {
        self.lost = lost;
        self
    }

    /// Keeps `guard` alive as long as the store lives: a filesystem store's owner lock.
    #[must_use]
    pub fn keep_alive(mut self, guard: impl std::any::Any + Send + Sync) -> Self {
        self.keep_alive.push(Box::new(guard));
        self
    }

    /// How this store imports a descriptor (`ImportFile`). Without it the call is refused.
    #[cfg(unix)]
    #[must_use]
    pub fn with_descriptor_import(mut self, import: DescriptorImport) -> Self {
        self.descriptor_import = Some(import);
        self
    }
}

/// How long an upload nothing references keeps its bytes by default (ADR 042 §6): a client that
/// goes offline between putting and recording what it put (a laptop closed mid-capture) still
/// finds its uploads the next working day, and one that needs longer puts again, which is cheap
/// because a put is idempotent. A node overrides it with `blobs.upload_hold_grace_secs` in
/// `node.json`.
pub const DEFAULT_UPLOAD_HOLD_GRACE: std::time::Duration =
    std::time::Duration::from_secs(24 * 60 * 60);

pub struct Config {
    /// How long an unreferenced upload keeps its bytes; `None` is [`DEFAULT_UPLOAD_HOLD_GRACE`].
    pub upload_hold_grace: Option<std::time::Duration>,
    pub storage: Storage,
    pub sql: Database,
    pub authority: Client<AuthorityProtocol>,
    pub namespace: Namespace,
}

/// The prefix of every capability object this domain mints; the scope follows it as JSON.
const SCOPE_PREFIX: &str = "big_blobs/scope/v1/";

#[derive(Clone)]
struct AvailabilityCodec;

impl SqliteFrontierCodec for AvailabilityCodec {
    type Key = BlobId;
    type Value = BlobInfo;

    fn encode_key(&self, key: &BlobId) -> Vec<u8> {
        key.to_bytes32().to_vec()
    }

    fn decode_key(&self, bytes: &[u8]) -> Result<BlobId, Box<dyn std::error::Error + Send + Sync>> {
        Ok(BlobId::new(bytes.try_into()?))
    }

    fn encode_value(&self, value: &BlobInfo) -> Vec<u8> {
        serde_json::to_vec(value).expect("blob info serializes")
    }

    fn decode_value(
        &self,
        bytes: &[u8],
    ) -> Result<BlobInfo, Box<dyn std::error::Error + Send + Sync>> {
        Ok(serde_json::from_slice(bytes)?)
    }
}

pub struct BlobService {
    store: Store,
    /// Spawns the tasks that follow handles materialized into a mount, and any a composition
    /// hangs on the service (see [`BlobService::spawner`]).
    tasks: service_utils_rs::Spawner,
    pub provider: Arc<CipherBlobProvider>,
    pub roots: PairRoots,
    pub(crate) ownership: ByteOwnership,
    capabilities: DomainCapabilities,
    sql: Database,
    availability: SqliteKeyedFrontier<AvailabilityCodec>,
    pub(crate) upload_hold_grace: std::time::Duration,
    _keep_alive: Vec<Box<dyn std::any::Any + Send + Sync>>,
    lost: Vec<iroh_blobs::Hash>,
    /// The digests those hashes stand for ([`ByteOwnership::lost_digests`]), computed at boot.
    pub(crate) lost_digests: std::collections::HashSet<BlobId>,
    #[cfg(unix)]
    descriptor_import: Option<DescriptorImport>,
}

service_utils_rs::bind_service_protocol! {
    pub struct BlobsBinding for BlobsProtocol => BlobsMessage {
        unary {
            MintBlobsCapability(MintBlobsCapability),
            PutBlob(PutBlob),
            ImportFile(ImportFile),
            ReadBlob(ReadBlob),
            StatBlob(StatBlob)
        }
        stream {}
    }
}

/// What [`BlobService::reach`] answers: the handle that authorized the read, and the blob it reaches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reached {
    pub handle: CapId,
    pub info: BlobInfo,
}

pub struct Blobs {
    pub service: Arc<BlobService>,
    pub host: Arc<Host<Arc<BlobService>>>,
    pub client: Client<BlobsProtocol>,
}

impl Blobs {
    /// The blobs the store held at its last run and lost since (see [`Storage::with_lost`]). The
    /// node's claims and advertisements for them are stale until reconciled.
    pub fn lost_at_boot(&self) -> &[iroh_blobs::Hash] {
        &self.service.lost
    }

    /// The digests the lost hashes stand for: what the node's workers mark as having no bytes.
    pub fn lost_digests(&self) -> &std::collections::HashSet<BlobId> {
        &self.service.lost_digests
    }

    /// [`PutBlob`] through the in-process client, whose envelope carries the byte `body`.
    pub async fn put(
        &self,
        context: RequestContext,
        capability: CapId,
        body: ByteBody,
    ) -> Result<BlobInfo, ClientError<BlobsError>> {
        self.client
            .call_with_metadata(
                Envelope::new(context, PutBlob { capability }).with_body(Body::Bytes(body)),
            )
            .await
            .map(|response| response.output)
    }

    /// Imports descriptors through the in-process descriptor body. The native fd socket uses the
    /// same method contract and dispatch path, but constructs this body at the edge.
    #[cfg(unix)]
    pub async fn import_file(
        &self,
        context: RequestContext,
        capability: CapId,
        descriptors: Vec<std::os::fd::OwnedFd>,
    ) -> Result<Vec<ImportFileResult>, ClientError<BlobsError>> {
        self.client
            .call_with_metadata(Envelope::new(context, ImportFile { capability }).with_body(
                Body::Descriptors(service_utils_rs::descriptor::DescriptorBody::from_fds(
                    descriptors,
                )),
            ))
            .await
            .map(|response| response.output.results)
    }

    /// [`ReadBlob`] through the in-process client: the blob's bytes as a stream, or the part of
    /// them `range` selects.
    pub async fn read(
        &self,
        context: RequestContext,
        capability: CapId,
        blob_id: BlobId,
        range: Option<method_core::ByteRange>,
    ) -> Result<ByteBody, ClientError<BlobsError>> {
        self.client
            .call_with_metadata(Envelope::with_metadata(
                context,
                HttpMetadata {
                    range,
                    ..Default::default()
                },
                ReadBlob {
                    capability,
                    blob_id,
                },
            ))
            .await
            .map(|response| response.output)
    }
}

pub async fn boot(config: Config) -> Res<(Blobs, StopToken)> {
    let Storage {
        store,
        provider,
        keep_alive,
        lost,
        #[cfg(unix)]
        descriptor_import,
    } = config.storage;
    let prepared = async {
        let roots = PairRoots::boot(config.sql.clone()).await?;
        provider.restore(&store, &roots).await?;
        let availability = SqliteKeyedFrontier::new(
            config.sql.clone(),
            "big-blobs-availability-v1",
            AvailabilityCodec,
            Arc::new(Notify::new()),
        )
        .await?;
        let (ownership, ownership_stop) =
            ByteOwnership::boot(config.sql.clone(), store.clone(), Arc::clone(&provider)).await?;
        let lost_digests = ownership.lost_digests(&lost).await?;
        Ok::<_, utils_rs::prelude::eyre::Report>((
            roots,
            ownership,
            availability,
            ownership_stop,
            lost_digests,
        ))
    }
    .await;
    let (roots, ownership, availability, ownership_stop, lost_digests) = match prepared {
        Ok(value) => value,
        Err(error) => {
            store.shutdown().await?;
            return Err(error);
        }
    };
    let (store_stop, tasks) = StopToken::new();
    let service = Arc::new(BlobService {
        store,
        tasks: tasks.clone(),
        provider,
        roots,
        ownership,
        capabilities: DomainCapabilities::new(config.authority, config.namespace, SCOPE_PREFIX),
        sql: config.sql,
        availability,
        upload_hold_grace: config
            .upload_hold_grace
            .unwrap_or(DEFAULT_UPLOAD_HOLD_GRACE),
        _keep_alive: keep_alive,
        lost,
        lost_digests,
        #[cfg(unix)]
        descriptor_import,
    });
    let shutdown = Arc::clone(&service);
    let cancellation = tasks.clone();
    tasks
        .spawn(async move {
            cancellation.cancelled().await;
            shutdown
                .store
                .shutdown()
                .await
                .expect("blob store shutdown failed");
        })
        .expect("store shutdown task starts before shutdown");
    let (host, host_stop) = Host::new(Arc::clone(&service));
    let client = Client::new(Transport::direct(
        BlobsBinding::new(Arc::clone(&host)),
        CallOrigin::LocalNode,
    ));
    Ok((
        Blobs {
            service,
            host,
            client,
        },
        host_stop.then(ownership_stop).then(store_stop),
    ))
}

impl BlobService {
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Resolves `capability` to the scope its handle was minted with and requires `permits` to
    /// hold of it, answering that scope. Only a handle this domain minted resolves: an identity,
    /// or a capability from any other namespace, is `Denied`, and so is one bound to an actor other
    /// than the request's presenter ([`DomainCapabilities::resolve`]).
    async fn authorize(
        &self,
        context: &RequestContext,
        metadata: &HttpMetadata,
        capability: CapId,
        permits: impl FnOnce(&BlobsScope) -> bool,
    ) -> Result<BlobsScope, BlobsError> {
        let invocation = self
            .capabilities
            .resolve::<BlobsScope>(context, metadata, capability)
            .await
            .map_err(authority_error)?;
        let DomainAuthority::Scoped(scope) = invocation.authority else {
            unreachable!("resolving a bare handle yields its scope, never an identity")
        };
        if permits(&scope) {
            Ok(scope)
        } else {
            Err(BlobsError::Denied)
        }
    }

    /// Requires that `scope` reaches `blob_id` for reading: it is named in `scope.read`, or it
    /// is pinned in a blob inventory of a drawer `scope` reaches at `Read` or more. The drawer
    /// check is exact: the digest must be pinned in an inventory the drawer's descriptor names,
    /// whatever the inventory is named (a drawer holds several), so a handle never reads a blob some other drawer, or no drawer, holds.
    async fn authorize_read(&self, scope: &BlobsScope, blob_id: &BlobId) -> Result<(), BlobsError> {
        if scope.read.contains(blob_id) {
            return Ok(());
        }
        for drawer in scope.reading_drawers() {
            let held = crate::admission::sqlite::queries::drawer_holds_blob(
                &self.sql,
                drawer.to_string(),
                blob_id.to_string(),
            )
            .await
            .map_err(storage_error)?;
            if !held.is_empty() {
                return Ok(());
            }
        }
        Err(BlobsError::Denied)
    }

    /// Authorizes `authorization` to read `blob_id` and waits until this node holds it whole, the
    /// first half of putting a blob where a workload reads it (ADR 051 §2; the placement is the
    /// native composition's, see `big_blobs_native`).
    ///
    /// The authority is the blobs handle `authorization.authority`, exactly as for a read: it must
    /// be live, bound to the presenting actor (`authorization.signer`) and reach the blob, and
    /// nothing else is consulted. A blob this node does not hold yet is waited for on the
    /// availability feed (the blob workers fetch what an inventory pins), until the call's
    /// deadline or cancellation, so what is placed is only ever whole.
    pub async fn reach(
        &self,
        context: &RequestContext,
        authorization: Authorization,
        blob_id: BlobId,
    ) -> Result<Reached, BlobsError> {
        let invocation = self
            .capabilities
            .source::<BlobsScope>(context, authorization)
            .await
            .map_err(authority_error)?;
        let DomainAuthority::Scoped(scope) = invocation.authority else {
            return Err(BlobsError::Denied);
        };
        self.authorize_read(&scope, &blob_id).await?;
        let info = self.local(context, &blob_id).await?;
        Ok(Reached {
            handle: invocation.handle,
            info,
        })
    }

    /// Resolves when `handle` is retracted (at once when it is already dead). A host that placed
    /// something on behalf of the handle follows it with this, on a task it spawns on
    /// [`Self::spawner`].
    pub async fn retracted(&self, context: &RequestContext, handle: CapId) -> Res<()> {
        Ok(self.capabilities.retracted(context, handle).await?)
    }

    /// Where tasks that must stop with the service are spawned.
    pub fn spawner(&self) -> &service_utils_rs::Spawner {
        &self.tasks
    }

    /// The blob's info once the node holds it whole: now, or when the availability feed announces
    /// it. The feed's position is read before the first look, so an announcement between the two
    /// is replayed.
    async fn local(
        &self,
        context: &RequestContext,
        blob_id: &BlobId,
    ) -> Result<BlobInfo, BlobsError> {
        let head = self.availability_revision().await.map_err(storage_error)?;
        if let Some(info) = self.stat(blob_id).await.map_err(storage_error)? {
            return Ok(info);
        }
        // A pin is waited for: the workers fetch it again. What only an upload holds is not coming back.
        if self.lost_and_held(blob_id).await? {
            return Err(BlobsError::Lost);
        }
        let mut feed = self.open_availability(head).await.map_err(storage_error)?;
        loop {
            let read = tokio::select! {
                biased;
                () = context.cancellation.cancelled() => {
                    return Err(ContextError::Cancelled.into());
                }
                () = context.expired() => {
                    return Err(ContextError::DeadlineExceeded.into());
                }
                read = feed.next(RevisionReadLimits::default()) => read.map_err(storage_error)?,
            };
            let RevisionRead::Entries { entries, .. } = read else {
                continue;
            };
            if let Some(info) = entries
                .into_iter()
                .find_map(|entry| (entry.key == *blob_id).then_some(entry.value).flatten())
            {
                return Ok(info);
            }
        }
    }

    /// Whether `blob_id` was lost from the store and something that cannot fetch it again holds it.
    async fn lost_and_held(&self, blob_id: &BlobId) -> Result<bool, BlobsError> {
        Ok(self.lost_digests.contains(blob_id)
            && self
                .ownership
                .held_outside_inventories(*blob_id)
                .await
                .map_err(storage_error)?)
    }

    pub async fn stat(&self, blob_id: &BlobId) -> Res<Option<BlobInfo>> {
        Ok(
            match self
                .store
                .blobs()
                .status(Hash::from(blob_id.to_bytes32()))
                .await?
            {
                BlobStatus::Complete { size } => {
                    let hash = Hash::from(blob_id.to_bytes32());
                    use iroh_blobs::store::virtual_blob::Provider as _;
                    if self.store.blobs().sync_reader(hash).await?.is_some()
                        || self.provider.reader_for(&hash).is_some()
                    {
                        Some(BlobInfo {
                            blob_id: *blob_id,
                            length_octets: size,
                        })
                    } else {
                        None
                    }
                }
                BlobStatus::NotFound | BlobStatus::Partial { .. } => None,
            },
        )
    }

    /// The whole of a complete local blob, or `None` while it is not (or not readable) here.
    /// In-process only, for hosts that need the bytes themselves in one buffer: `ReadBlob`
    /// streams them. A blob longer than `max_octets` is an error rather than a truncation, so a
    /// caller never holds a partial blob and the allocation is bounded by the caller's cap.
    pub async fn read_all(&self, blob_id: &BlobId, max_octets: u64) -> Res<Option<Vec<u8>>> {
        let Some(info) = self.stat(blob_id).await? else {
            return Ok(None);
        };
        utils_rs::prelude::eyre::ensure!(
            info.length_octets <= max_octets,
            "blob {blob_id} is {} octets, over the {max_octets} octet cap",
            info.length_octets
        );
        let reader = self.store.blobs().reader(Hash::from(blob_id.to_bytes32()));
        let read = async move {
            let mut reader = reader;
            let mut bytes = Vec::with_capacity(info.length_octets as usize);
            reader.read_to_end(&mut bytes).await?;
            utils_rs::prelude::eyre::Ok(bytes)
        };
        // The store's reader holds a stream that is not `Send` in a browser, where the one thread
        // makes that safe (`SendWrapper` panics on a use from any other).
        #[cfg(target_arch = "wasm32")]
        let read = send_wrapper::SendWrapper::new(read);
        Ok(Some(read.await?))
    }

    pub async fn announce(&self, blob_id: BlobId) -> Res<()> {
        let info = self
            .stat(&blob_id)
            .await?
            .ok_or_else(|| utils_rs::prelude::eyre::eyre!("cannot announce an incomplete blob"))?;
        let mut tx = self.availability.begin().await?;
        if tx.get(&blob_id).await?.as_ref() != Some(&info) {
            tx.put(blob_id, info).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// The availability feed's current revision: a reader opened `after` it sees only blobs
    /// announced from now on.
    pub async fn availability_revision(&self) -> Res<u64> {
        Ok(self.availability.latest_revision().await?)
    }

    pub async fn open_availability(
        &self,
        after: u64,
    ) -> Res<KeyedFrontierRevisionReader<'_, BlobId, BlobInfo>> {
        Ok(KeyedFrontierRevisionReader::new(
            self.availability
                .open(SqliteFrontierSelector::All { after })
                .await?,
        ))
    }

    pub async fn import_stream<S>(&self, stream: S) -> Res<ImportedBlob>
    where
        S: Stream<Item = std::io::Result<Bytes>> + Send + Sync + 'static,
    {
        let (tag, hash) = crate::encrypt::ensure_stored(&self.store, stream).await?;
        self.stage_stored(tag, hash).await
    }

    /// Takes the upload hold on bytes `ensure_stored` just stored, and announces them.
    async fn stage_stored(&self, tag: TempTag, hash: Hash) -> Res<ImportedBlob> {
        let blob_id = BlobId::new(*hash.as_bytes());
        let imported = ImportedBlob::new(
            self.stat(&blob_id)
                .await?
                .expect("an imported blob is complete"),
        );
        self.ownership.stage(imported.clone(), tag).await?;
        self.announce(blob_id).await?;
        Ok(imported)
    }

    /// Puts what a descriptor holds, read the way this node's composition reads one. The size a
    /// stat of the descriptor gives is only an early bound, so the body's length is left unknown
    /// and `put` counts the octets actually streamed: a file may change before or during the
    /// reads, and a stale declared length must not affect the stored result.
    #[cfg(unix)]
    async fn import_descriptor(
        &self,
        descriptor: std::os::fd::OwnedFd,
    ) -> Result<BlobInfo, BlobsError> {
        let import = self
            .descriptor_import
            .ok_or_else(|| BlobsError::InvalidInput {
                reason: "this node does not import descriptors".to_owned(),
            })?;
        self.put(import(descriptor)?, MAX_PUT_OCTETS).await
    }

    /// Reads `body` into the store, whatever it is, and returns what the store now holds: the id
    /// is the one this hashes, never one the caller says, and putting what the store already
    /// holds is a cheap no-op that returns the same [`BlobInfo`] and adds an upload hold (the
    /// previous ones, if any, expire on their own). An item over `limit` octets is
    /// [`BlobsError::TooLarge`], counted as it streams in so a body of unknown length is refused
    /// as soon as it is seen to be too long.
    async fn put(&self, body: ByteBody, limit: u64) -> Result<BlobInfo, BlobsError> {
        let too_large = BlobsError::TooLarge {
            limit_octets: limit,
        };
        if body.length.is_some_and(|length| length > limit) {
            return Err(too_large);
        }
        // What stopped the body, if it stopped early. The store's importer never finishes when
        // its source yields an error (it keeps waiting for the end of a stream that has already
        // failed), so a body that fails or runs over the limit ends the stream instead, and what
        // was stored of it is dropped here without ever being held or announced.
        let stopped = Arc::new(std::sync::Mutex::new(None));
        let counted = body.scan((0u64, Arc::clone(&stopped)), move |(seen, cause), chunk| {
            std::future::ready(match chunk {
                Ok(chunk) => {
                    *seen += chunk.len() as u64;
                    if *seen > limit {
                        *cause.lock().expect("cause lock") = Some(too_large.clone());
                        None
                    } else {
                        Some(Ok(chunk))
                    }
                }
                Err(error) => {
                    *cause.lock().expect("cause lock") = Some(BlobsError::Unreadable {
                        reason: error.to_string(),
                    });
                    None
                }
            })
        });
        let (tag, hash) = crate::encrypt::ensure_stored(&self.store, counted)
            .await
            .map_err(storage_error)?;
        if let Some(cause) = stopped.lock().expect("cause lock").take() {
            drop(tag);
            return Err(cause);
        }
        Ok(self
            .stage_stored(tag, hash)
            .await
            .map_err(storage_error)?
            .info)
    }

    pub async fn adopt_import(
        &self,
        imported: &ImportedBlob,
        document: &big_cabinet_core::DocId,
    ) -> Res<()> {
        self.ownership
            .adopt(imported, &format!("document:retention:{document}"))
            .await
    }

    pub async fn release_import(&self, imported: &ImportedBlob) -> Res<()> {
        self.ownership.release_import(imported).await
    }
}

fn authority_error(error: ClientError<AuthorityServiceError>) -> BlobsError {
    match error {
        ClientError::Method(AuthorityServiceError::Context(error)) => error.into(),
        ClientError::Method(
            AuthorityServiceError::InvalidCapability
            | AuthorityServiceError::Unauthorized
            | AuthorityServiceError::UnrecognizedActor
            | AuthorityServiceError::Escalation,
        ) => BlobsError::Denied,
        other => storage_error(other),
    }
}

fn storage_error(error: impl std::fmt::Display) -> BlobsError {
    BlobsError::Storage {
        reason: error.to_string(),
    }
}

impl Handler<MintBlobsCapability> for BlobService {
    async fn call(
        &self,
        request: Envelope<MintBlobsCapability>,
    ) -> Result<ResponseEnvelope<Capability>, BlobsError> {
        let params = request.params;
        let caller = self
            .capabilities
            .minter::<BlobsScope>(&request.context, &request.metadata, params.capability)
            .await
            .map_err(authority_error)?;
        if !caller.rights.contains(Rights::USE) {
            return Err(BlobsError::Denied);
        }
        // The operator's root capability mints any scope; a scoped handle only a subset of its
        // own. Any other identity is nobody this service knows. The rights subset and `NARROW` checks
        // are `DomainCapabilities::mint`'s.
        match &caller.authority {
            DomainAuthority::Operator => {}
            DomainAuthority::Identity(_) => return Err(BlobsError::Denied),
            DomainAuthority::Scoped(scope) if !scope.covers(&params.scope) => {
                return Err(BlobsError::Denied);
            }
            DomainAuthority::Scoped(_) => {}
        }
        Ok(self
            .capabilities
            .mint(
                &request.context,
                &caller,
                params.subject,
                params.scope,
                params.rights,
                Vec::new(),
            )
            .await
            .map_err(authority_error)?
            .into())
    }
}

impl Handler<PutBlob> for BlobService {
    async fn call(
        &self,
        mut request: Envelope<PutBlob>,
    ) -> Result<ResponseEnvelope<BlobInfo>, BlobsError> {
        self.authorize(
            &request.context,
            &request.metadata,
            request.params.capability,
            |scope| scope.put,
        )
        .await?;
        let body = request
            .take_body()
            .and_then(|body| match body {
                Body::Bytes(body) => Some(body),
                _ => None,
            })
            .expect("a bytes-input method is called with its byte body");
        Ok(self.put(body, MAX_PUT_OCTETS).await?.into())
    }
}

/// A platform without file descriptors (a browser) has none to import: the call is refused, and the
/// body a descriptor call carries does not exist off unix.
#[cfg(not(unix))]
impl Handler<ImportFile> for BlobService {
    async fn call(
        &self,
        _request: Envelope<ImportFile>,
    ) -> Result<ResponseEnvelope<ImportFileOutput>, BlobsError> {
        Err(BlobsError::InvalidInput {
            reason: "this node does not import descriptors".to_owned(),
        })
    }
}

#[cfg(unix)]
impl Handler<ImportFile> for BlobService {
    async fn call(
        &self,
        mut request: Envelope<ImportFile>,
    ) -> Result<ResponseEnvelope<ImportFileOutput>, BlobsError> {
        self.authorize(
            &request.context,
            &request.metadata,
            request.params.capability,
            |scope| scope.put,
        )
        .await?;
        let body = request
            .take_body()
            .and_then(|body| match body {
                Body::Descriptors(body) => Some(body),
                _ => None,
            })
            .expect("a descriptor-input method is called with its descriptor body");
        let mut results = Vec::with_capacity(body.len());
        for descriptor in body.into_fds() {
            results.push(match self.import_descriptor(descriptor).await {
                Ok(info) => ImportFileResult::Imported { info },
                Err(error) => ImportFileResult::Refused {
                    error: error.into(),
                },
            });
        }
        Ok(ImportFileOutput { results }.into())
    }
}

/// How many octets a read pulls from the store at a time, which is the chunk a reader sees.
const READ_CHUNK_OCTETS: usize = 64 * 1024;

impl Handler<ReadBlob> for BlobService {
    async fn call(
        &self,
        request: Envelope<ReadBlob>,
    ) -> Result<ResponseEnvelope<ByteBody>, BlobsError> {
        let params = request.params;
        let scope = self
            .authorize(
                &request.context,
                &request.metadata,
                params.capability,
                |_| true,
            )
            .await?;
        self.authorize_read(&scope, &params.blob_id).await?;
        let Some(info) = self.stat(&params.blob_id).await.map_err(storage_error)? else {
            return Err(if self.lost_and_held(&params.blob_id).await? {
                BlobsError::Lost
            } else {
                BlobsError::NotFound
            });
        };
        // Any byte range of a local blob, which the store's reader seeks to (ADR 042 §2). A
        // range reaching past the end is cut at it, and one that selects nothing is refused.
        let (start, length, span) = match request.metadata.range {
            None => (0, info.length_octets, None),
            Some(range) => {
                let (start, length) =
                    range
                        .resolve(info.length_octets)
                        .ok_or(BlobsError::RangeNotSatisfiable {
                            total_octets: info.length_octets,
                        })?;
                (
                    start,
                    length,
                    Some(ByteSpan {
                        start,
                        total: info.length_octets,
                    }),
                )
            }
        };
        let hash = Hash::from(params.blob_id.to_bytes32());
        use iroh_blobs::store::virtual_blob::Provider as _;
        // A virtual blob (the ciphertext of a document's blob, computed from its plaintext on demand)
        // has no bytes in the store: the store's async reader fails on it with an I/O error, so it is
        // read through its provider's source, the same random-access view the store exports it from.
        if self
            .store
            .blobs()
            .sync_reader(hash)
            .await
            .map_err(storage_error)?
            .is_none()
            && let Some(source) = self.provider.reader_for(&hash)
        {
            use bao_tree::io::mixed::ReadBytesAt as _;
            let chunks = futures::stream::try_unfold(
                (source, start, length),
                |(source, offset, remaining)| async move {
                    if remaining == 0 {
                        return Ok::<_, std::io::Error>(None);
                    }
                    let size = remaining.min(READ_CHUNK_OCTETS as u64) as usize;
                    // The source reads synchronously (a pread on the filesystem store, or the virtual
                    // blob's computation), so native hands it to the blocking pool; a browser has none
                    // and its sources read without blocking (the same split as `documents.rs`).
                    #[cfg(not(target_arch = "wasm32"))]
                    let chunk = {
                        let window = Arc::clone(&source);
                        tokio::task::spawn_blocking(move || window.read_bytes_at(offset, size))
                            .await
                            .map_err(std::io::Error::other)??
                    };
                    #[cfg(target_arch = "wasm32")]
                    let chunk = source.read_bytes_at(offset, size)?;
                    let read = chunk.len() as u64;
                    if read == 0 {
                        return Err(std::io::ErrorKind::UnexpectedEof.into());
                    }
                    Ok(Some((chunk, (source, offset + read, remaining - read))))
                },
            );
            // the browser's one thread makes the unsend source safe, as for the store's reader below
            #[cfg(target_arch = "wasm32")]
            let chunks = send_wrapper::SendWrapper::new(chunks);
            let body = ByteBody::new(chunks).with_length(length);
            return Ok(match span {
                Some(span) => body.with_span(span),
                None => body,
            }
            .into());
        }
        let reader = self.store.blobs().reader(hash);
        // The store's reader holds a stream that is not `Send` in a browser, where the one thread
        // makes that safe: `SendWrapper` panics on a use from any other instead. The reader, the
        // seek and the chunk stream below are wrapped, so the handler's future stays `Send`.
        #[cfg(target_arch = "wasm32")]
        let mut reader = send_wrapper::SendWrapper::new(reader);
        #[cfg(not(target_arch = "wasm32"))]
        let mut reader = reader;
        let seek = reader.seek(std::io::SeekFrom::Start(start));
        #[cfg(target_arch = "wasm32")]
        let seek = send_wrapper::SendWrapper::new(seek);
        seek.await.map_err(storage_error)?;
        // Pulled chunk by chunk as the consumer reads, never the blob in one buffer. A blob
        // that ends before the length `stat` promised is an error mid-stream, which a transport
        // reports as a broken response, not a short success.
        let chunks =
            futures::stream::try_unfold((reader, length), |(mut reader, remaining)| async move {
                if remaining == 0 {
                    return Ok::<_, std::io::Error>(None);
                }
                let mut chunk = vec![0; remaining.min(READ_CHUNK_OCTETS as u64) as usize];
                reader.read_exact(&mut chunk).await?;
                let read = chunk.len() as u64;
                Ok(Some((Bytes::from(chunk), (reader, remaining - read))))
            });
        #[cfg(target_arch = "wasm32")]
        let chunks = send_wrapper::SendWrapper::new(chunks);
        let body = ByteBody::new(chunks).with_length(length);
        Ok(match span {
            Some(span) => body.with_span(span),
            None => body,
        }
        .into())
    }
}

impl Handler<StatBlob> for BlobService {
    async fn call(
        &self,
        request: Envelope<StatBlob>,
    ) -> Result<ResponseEnvelope<BlobStat>, BlobsError> {
        let scope = self
            .authorize(
                &request.context,
                &request.metadata,
                request.params.capability,
                |_| true,
            )
            .await?;
        self.authorize_read(&scope, &request.params.blob_id).await?;
        Ok(BlobStat {
            info: self
                .stat(&request.params.blob_id)
                .await
                .map_err(storage_error)?,
        }
        .into())
    }
}

#[cfg(test)]
pub(crate) mod tests;
