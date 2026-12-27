use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::part_store::LogRoutes;
use big_automata::part_store::LogSelector;
use big_automata::rev::Cursor;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use big_blobs_core::Blob;
use big_blobs_core::BlobId;
use big_blobs_core::BlobPin;
use big_blobs_core::CipherBlob;
use big_blobs_core::Jwk;
use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use big_cabinet::index::DatumSetStore;
use big_cabinet::keyline_drawers::host::HostError;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::ReadDatums;
use big_cabinet_core::query::DatumSelection;
use big_cabinet_core::query::Predicate;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use futures::future::BoxFuture;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use service_client_core_rs::transport::Client;
use service_utils_rs::ClientError;
use service_utils_rs::RequestContext;
use service_utils_rs::StopToken;
use sqlite_rs::Database;
use tokio::sync::watch;
use utils_rs::prelude::Res;

use crate::documents::DeferralReason;
use crate::documents::DocumentBlobs;
use crate::drawers::Follower;
use crate::parts::Parts;
use crate::projection::BlobProjection;
use crate::retention::Retention;
use crate::service::BlobService;
use crate::tail::Tail;
use crate::work_queue::WorkQueue;

mod sqlite;

#[cfg(test)]
mod tests;

/// Mints a docs capability for a scope, as the node itself (the operator's mint). The workers
/// hold no capability of their own: one per inventory doc they read or write, and the content
/// capability the drawer follower keeps over the drawers they maintain blobs for.
pub type MintCapability = Arc<
    dyn Fn(
            big_cabinet_core::doc::DocScope,
        ) -> BoxFuture<'static, Result<CapId, ClientError<DocsError>>>
        + Send
        + Sync,
>;

#[derive(Clone)]
pub(crate) struct MetadataCapabilities {
    mint: MintCapability,
    policy: watch::Receiver<u64>,
    revision: u64,
    capabilities: BTreeMap<(DocId, bool), CapId>,
}

impl MetadataCapabilities {
    pub(crate) fn new(mint: MintCapability, policy: watch::Receiver<u64>) -> Self {
        Self {
            mint,
            policy,
            revision: 0,
            capabilities: BTreeMap::new(),
        }
    }

    pub(crate) async fn call<T, F: Future<Output = Result<T, ClientError<DocsError>>>>(
        &mut self,
        document: &DocId,
        write: bool,
        operation: impl FnOnce(CapId) -> F,
    ) -> Result<T, ClientError<DocsError>> {
        let key = (document.clone(), write);
        let revision = *self.policy.borrow();
        if self.revision != revision {
            self.revision = revision;
            self.capabilities.clear();
        }
        let capability = if let Some(capability) = self.capabilities.get(&key) {
            *capability
        } else {
            let capability = (self.mint)(big_cabinet_core::doc::DocScope {
                read: big_cabinet_core::doc::DocScope::read_all([document.clone()]),
                write: if write {
                    std::collections::BTreeMap::from([(
                        document.clone(),
                        big_cabinet_core::doc::DatumKinds::All,
                    )])
                } else {
                    std::collections::BTreeMap::new()
                },
                ..Default::default()
            })
            .await?;
            self.capabilities.insert(key.clone(), capability);
            capability
        };
        let result = operation(capability).await;
        if matches!(
            result,
            Err(ClientError::Method(
                DocsError::Denied | DocsError::Access(_) | DocsError::AuthorityUnavailable(_)
            ))
        ) {
            self.capabilities.remove(&key);
        }
        result
    }
}

pub struct WorkerConfig {
    pub sql: Database,
    pub service: Arc<BlobService>,
    pub docs: Client<DocsProtocol>,
    pub mint: MintCapability,
    /// The drawer host: the workers maintain blobs for the docs of every drawer the acting
    /// individual stands in, and follow drawers appearing and leaving through its listing.
    pub drawers: Arc<KeylineDrawers>,
    pub datum_set: Arc<DatumSetStore>,
    /// The blobs namespace of the hive's part store (`Parts::open`), which the hive serves to peers.
    pub parts: Parts,
    /// The node's hive, which says who stands over an inventory and holds the heads and access
    /// feeds the workers wake on.
    pub hive: Arc<Hive>,
    pub acting: Acting,
}

/// The docs capability the workers read and write content docs with. It is minted again (and
/// published here) whenever the set of followed drawers changes, so a read takes the current one.
pub(crate) type Content = watch::Receiver<CapId>;

pub struct BlobWorkers {
    pub projection: Arc<BlobProjection>,
    pub parts: Parts,
    pub mirrors: crate::admission::InventoryMirrors,
    /// How many passes the drawer follower has made: it passes when the listing moves or a followed
    /// drawer's descriptor does, so a count that climbs without either is a spin.
    pub follower_passes: Arc<std::sync::atomic::AtomicU64>,
}

/// The work queue progress key of the node-wide frontier reader that wakes parked documents.
const MATERIALIZATION_SOURCE: &str = "materialization";

pub fn inventory_part(document: &DocId) -> PartKey {
    let digest = blake3::derive_key(
        "townframe.big_blobs.inventory.v1",
        document.to_string().as_bytes(),
    );
    PartKey::new(&digest)
}

/// The inventory docs the blob workers currently mirror in `sql` for `drawer`, or `None` when the
/// drawer has not yet been mirrored.
pub async fn mirrored_inventories(
    sql: &Database,
    drawer: &DocId,
) -> Res<Option<BTreeMap<String, DocId>>> {
    crate::drawers::inventories_of(sql, drawer).await
}

/// The retention of the blobs the documents pin: who may write an inventory is the realm device of the
/// drawer that names it, decided by what the graph says it may do there.
async fn retention(config: &WorkerConfig, metadata: &MetadataCapabilities) -> Res<Retention> {
    let writable_hive = Arc::clone(&config.hive);
    let writable_drawers = Arc::clone(&config.drawers);
    let named_drawers = Arc::clone(&config.drawers);
    Retention::new(
        config.sql.clone(),
        Arc::clone(&config.service),
        config.docs.clone(),
        metadata.clone(),
        Arc::new(move |inventory: DocId| {
            let hive = Arc::clone(&writable_hive);
            let drawers = Arc::clone(&writable_drawers);
            Box::pin(async move {
                // the node writes an inventory as its realm device in the drawer that names it
                let Some(drawer) = drawers.inventory_drawer(&inventory).await? else {
                    return Ok(false);
                };
                // Dismissal forgets the realm independently of the inventory listing.
                // Even a previously queued inventory has no local writer once it is gone.
                let writer = match drawers.realm(drawer).await {
                    Ok(realm) => realm.device,
                    Err(HostError::NoRealm(_)) => return Ok(false),
                    Err(error) => return Err(error.into()),
                };
                let inventory = Identifier::from_bytes(inventory.to_bytes32()?)?;
                Ok(hive
                    .agent_access_on(Identifier::from(writer), inventory)
                    .await
                    .is_some_and(|power| power >= Power::Edit))
            })
        }),
        // the drawer whose descriptor names the inventory (one indexed lookup)
        Arc::new(move |inventory: DocId| {
            let drawers = Arc::clone(&named_drawers);
            Box::pin(async move { Ok(drawers.inventory_drawer(&inventory).await?) })
        }),
        config.parts.clone(),
    )
    .await
}

pub async fn boot(config: WorkerConfig) -> Res<(BlobWorkers, StopToken)> {
    let projection = Arc::new(BlobProjection::new(config.sql.clone()).await?);
    let queue = WorkQueue::new(config.sql.clone()).await?;
    queue.rearm().await?;
    for unresolved in config.service.roots.unresolved().await? {
        if let Some((document, _)) = unresolved.claimed_by {
            queue.enqueue(&document.parse()?).await?;
        }
    }
    config
        .sql
        .apply_migrations(
            sqlite::queries::MIGRATION_TABLE,
            sqlite::queries::MIGRATIONS,
        )
        .await?;
    let policy = config.drawers.listing().subscribe();
    let metadata = MetadataCapabilities::new(Arc::clone(&config.mint), policy.clone());
    let retention = retention(&config, &metadata).await?;
    let (mirrors, mirror_stop) = crate::admission::InventoryMirrors::boot(
        config.sql.clone(),
        Arc::clone(&config.service),
        config.parts.clone(),
        Arc::clone(&config.hive),
        config.acting.clone(),
        queue.clone(),
    )
    .await?;
    let follower_passes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let started = start_follower(&config, &queue, &mirrors, Arc::clone(&follower_passes)).await;
    let (follower, capability) = match started {
        Ok(started) => started,
        Err(error) => {
            // The mirrors' projection already runs, and holds the hive and the blob service.
            mirror_stop.stop().await;
            return Err(error);
        }
    };
    let workers = BlobWorkers {
        projection: Arc::clone(&projection),
        parts: config.parts.clone(),
        mirrors: mirrors.clone(),
        follower_passes,
    };
    let (stop, tasks) = StopToken::new();
    // INSTR: every task of this node's blob workers runs in this span so a two-node log separates
    let node = tracing::info_span!("blob_node", reader = ?config.acting.identity()); // INSTR
    let follower_span = node.clone(); // INSTR
    let cancel = tasks.clone();
    tasks
        .spawn(async move {
            let run = follower.run(cancel.cancelled());
            tracing::Instrument::instrument(run, follower_span)
                .await
                .unwrap(); // INSTR
        })
        .expect("the drawer follower starts before shutdown");
    let content_polled = capability.clone();
    let content_docs = config.docs.clone();
    let content_queue = queue.clone();
    let content_policy = policy.clone();
    let cancel = tasks.clone();
    let poll_span = node.clone(); // INSTR
    tasks
        .spawn(async move {
            let poll = poll_content(
                content_docs,
                content_polled,
                content_queue,
                content_policy,
                cancel.cancelled(),
            );
            tracing::Instrument::instrument(poll, poll_span)
                .await
                .unwrap(); // INSTR
        })
        .expect("the content poll starts before shutdown");
    let adapter = DocumentBlobs::new(
        config.docs.clone(),
        capability.clone(),
        config.service.store().clone(),
        Arc::clone(&config.service.provider),
        config.service.roots.clone(),
    );
    mirrors.start_discovery(
        &tasks,
        Arc::clone(&config.datum_set),
        config.sql.clone(),
        policy.clone(),
    );
    let cancel = tasks.clone();
    let permissions_hive = Arc::clone(&config.hive);
    let permissions_queue = queue.clone();
    let permissions_sql = config.sql.clone();
    let permissions_mirrors = mirrors.clone();
    tasks
        .spawn(async move {
            crate::permissions::run(
                permissions_hive,
                permissions_sql,
                permissions_queue,
                permissions_mirrors,
                cancel.cancelled(),
            )
            .await
            .unwrap();
        })
        .expect("permission ingress starts before shutdown");
    let cancel = tasks.clone();
    let source = Arc::clone(&config.datum_set);
    let docs = config.docs.clone();
    let projected = Arc::clone(&projection);
    let projection_capability = capability.clone();
    tasks
        .spawn(async move {
            projected
                .run(source, docs, projection_capability, cancel.cancelled())
                .await
                .unwrap();
        })
        .expect("projection starts before shutdown");
    let worker = WorkerParts {
        hive: Arc::clone(&config.hive),
        reader: config.acting.identity(),
        sql: config.sql.clone(),
        service: Arc::clone(&config.service),
        docs: config.docs.clone(),
        capability,
        metadata,
        mirrors,
        policy,
    };
    spawn_worker(&tasks, worker, queue, retention, adapter, projection, node);
    Ok((workers, stop.then(mirror_stop)))
}

/// Settle what the admission and the listing say before any worker runs on them.
async fn start_follower(
    config: &WorkerConfig,
    queue: &WorkQueue,
    mirrors: &crate::admission::InventoryMirrors,
    passes: Arc<std::sync::atomic::AtomicU64>,
) -> Res<(Follower, watch::Receiver<CapId>)> {
    // What the store lost between runs is not held: the pairs that had it retract, and the workers
    // fetch again the ones an inventory still pins.
    let lost: Vec<_> = config.service.lost_digests.iter().copied().collect();
    mirrors.admission.bytes_lost(&lost).await?;
    // The drawers the individual stands in are mirrored before any worker runs: the content
    // capability they all read with reaches exactly those drawers.
    Follower::start(
        config.sql.clone(),
        Arc::clone(&config.drawers),
        Arc::clone(&config.hive),
        queue.clone(),
        mirrors.clone(),
        Arc::clone(&config.mint),
        passes,
    )
    .await
}

/// The document a row of the heads part is of ([`big_hive::heads::doc`]: the key is the bare document id).
fn heads_document(obj: &ObjKey) -> DocId {
    big_cabinet::hive::doc_id(
        big_hive::heads::doc(obj).expect("the heads part lists only heads objects"),
    )
}

fn spawn_worker(
    tasks: &service_utils_rs::Spawner,
    config: WorkerParts,
    queue: WorkQueue,
    mut retention: Retention,
    adapter: DocumentBlobs,
    projection: Arc<BlobProjection>,
    node: tracing::Span, // INSTR
) {
    let cancel = tasks.clone();
    let inventory_tasks = tasks.clone();
    tasks
        .spawn(async move {
            let config = &config;
            let mut metadata = config.metadata.clone();
            let run = async {
            let mut polled = BTreeSet::new();
            let mut availability = config.service.open_availability(queue.progress("availability").await?).await?;
            let mut policy = config.policy.clone();
            // A parked document is waiting for its content to materialize locally (a doc the drawer
            // listing names before its bytes sync in). None of the other
            // wake sources fires when that content lands, so one node-wide reader over the
            // Automerge frontier (the same AFW-backed stream the facet-set index parks on)
            // re-dirties the parked rows whose documents changed. The durable cursor keeps
            // content that arrived while the node was down from being missed.
            let mut materialized = Tail::new(
                config.hive.automerge_heads_part_store(),
                LogSelector::Routes(LogRoutes {
                    parts: [(big_hive::heads::all_part(), Cursor::whole(0))].into_iter().collect(),
                    objects: Default::default(),
                }),
                queue.progress(MATERIALIZATION_SOURCE).await?,
            );
            poll_writer_documents(&inventory_tasks, config, &queue, &mut polled, None).await?;
            loop {
                if cancel.is_cancelled() { return Ok::<_, utils_rs::prelude::eyre::Report>(()); }
                for inventory in retention.flush().await? { queue.enqueue(&inventory).await?; }
                if let Some((document, generation)) = queue.next().await? {
                    tracing::info!(%document, generation, "INSTR blob worker next"); // INSTR
                    let context = RequestContext::root();
                     let inventory_doc = retention.is_inventory(&document).await?
                         || config.mirrors.admission.inventory(&inventory_part(&document)).await?.is_some();
                    let content_capability = *config.capability.borrow();
                    let read = if inventory_doc {
                        metadata.call(&document, false, |capability| config.docs.call(context.child(), ReadDatums {
                            capability, doc_id: document.clone(), at: At::Current, datums: None, optimistic: false,
                        })).await
                    } else {
                        config.docs.call(context.child(), ReadDatums {
                            capability: content_capability, doc_id: document.clone(), at: At::Current, datums: None, optimistic: false,
                        }).await
                    };
                    let (pairs, pins, waiting) = match read {
                        Ok(read) => {
                            let mut pins = BTreeMap::new();
                            let mut pending = false;
                            if inventory_doc {
                                for (key, datum) in read.datums {
                                    if key.tag().as_str() != BlobPin::ID { continue; }
                                    match datum {
                                        DatumRead::Accepted { value, .. } => {
                                            let pin: BlobPin = serde_json::from_value(value)?;
                                            if let Ok(id) = pin_id(&key) { pins.insert(id, pin.length_octets); }
                                        }
                                        DatumRead::Pending { .. } | DatumRead::Rejected { .. } | DatumRead::Undecodable { .. } => pending = true,
                                        _ => (),
                                    }
                                }
                            }
                            if inventory_doc {
                                (Vec::new(), pins, pending)
                            } else {
                                let report = adapter.reconcile(&context, &document).await?;

                                if !report.deferred.is_empty() { tracing::info!(%document, deferred = ?report.deferred.iter().map(|deferred| format!("{:?}", deferred.reason)).collect::<Vec<_>>(), retained = report.retained.len(), "INSTR blob worker deferred"); } // INSTR
                                let denied = report.deferred.iter().any(|deferred| matches!(deferred.reason, DeferralReason::Document { error: DocsError::Denied, .. }));
                                // A doc we cannot currently read must not shrink
                                // retention (ADR 026 §5): park it and keep every row
                                // until an observed removal says otherwise.
                                if denied { (Vec::new(), BTreeMap::new(), true) }
                                else { (report.retained, pins, pending || !report.deferred.is_empty()) }
                            }
                        }
                        Err(ClientError::Method(error @ (DocsError::Denied | DocsError::Access(_)))) => {
                            // INSTR: who was refused which doc, and what the graph and the mirror say about it
                            let reader = config.reader;
                            let standing = match Identifier::from_bytes(document.to_bytes32()?) {
                                Ok(resource) => config.hive.agent_access_on(Identifier::from(reader), resource).await,
                                Err(_) => None,
                            };
                            let drawers: Vec<String> = crate::drawers::drawers_listing(&config.sql, &document).await?;
                            tracing::info!(%document, ?error, inventory_doc, reader = ?reader, ?standing, listed_in = ?drawers, content_capability = ?content_capability, "INSTR blob worker read denied; parking");
                            (Vec::new(), BTreeMap::new(), true)
                        }
                        Err(ClientError::Method(error @ (DocsError::DocNotFound { .. } | DocsError::Pending { .. } | DocsError::UnknownHeads { .. } | DocsError::AuthorityUnavailable(_)))) => {
                            tracing::info!(%document, ?error, inventory_doc, "INSTR blob worker read not ready; parking"); // INSTR
                            queue.finish(&document, generation, true).await?;
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    };
                    tracing::info!(%document, inventory_doc, waiting, pins = pins.len(), retained = pairs.len(), "INSTR blob worker processed"); // INSTR
                    retention.replace(&document, &pairs, pins.clone(), waiting).await?;
                    poll_writer_documents(&inventory_tasks, config, &queue, &mut polled, Some(&document)).await?;
                    for inventory in retention.flush().await? { queue.enqueue(&inventory).await?; }
                    if inventory_doc {
                         config.mirrors.reconcile(&document, generation, &pins, !waiting).await?;
                    }
                    if !waiting {
                        for unresolved in config.service.roots.unresolved().await? {
                            if unresolved.claimed_by.as_ref().is_some_and(|(doc, _)| doc == &document.to_string()) {
                                let id = BlobId::new(*unresolved.cipher_hash.as_bytes());
                                config.service.ownership.resolve_pair(&id).await?;
                            }
                        }
                    }
                    queue.finish(&document, generation, waiting).await?;
                    continue;
                }
                tokio::select! {
                    _ = cancel.cancelled() => return Ok(()),
                    _ = queue.changed.notified() => (),
                    read = availability.next(RevisionReadLimits::default()) => {
                        if let RevisionRead::Entries { revision, .. } = read? {
                            queue.ingest("availability", revision, BTreeSet::new(), true).await?;
                             projection.rearm();
                             config.mirrors.admission.rearm().await?;

                        }
                    }
                    page = materialized.next() => {
                        // Every row of the heads part is a hint that a document moved (a removed row
                        // included: waking a parked document it does not matter to is only a recheck).
                        let (revision, objects) = page?;
                        let documents = objects.iter().map(heads_document).collect::<BTreeSet<_>>();
                        queue.wake_materialized(MATERIALIZATION_SOURCE, revision, documents).await?;
                    }
                    changed = policy.changed() => {
                        changed.expect("drawer policy outlives blob workers");
                        tracing::info!("INSTR blob worker policy changed: rearm all"); // INSTR
                         queue.rearm().await?;
                         projection.rearm();
                         config.mirrors.refresh_policy().await?;

                    }
                }
            }
            };
            tracing::Instrument::instrument(run, node).await.unwrap(); // INSTR
        })
        .expect("blob worker starts before shutdown");
}

struct WorkerParts {
    hive: Arc<Hive>,
    /// The individual the workers read as (INSTR).
    reader: keyhive_core::principal::individual::id::IndividualId,
    sql: Database,
    service: Arc<BlobService>,
    docs: Client<DocsProtocol>,
    capability: Content,
    metadata: MetadataCapabilities,
    mirrors: crate::admission::InventoryMirrors,
    policy: watch::Receiver<u64>,
}

fn blob_tags() -> BTreeSet<DatumTag> {
    [Blob::ID, CipherBlob::ID, BlobPin::ID, Jwk::ID]
        .into_iter()
        .map(|tag| DatumTag::new(tag).expect("a blob tag is well formed"))
        .collect()
}

/// The queue progress key of the content poll.
pub(crate) const CONTENT_SOURCE: &str = "poll:content";

/// Poll the node's index for blob-bearing docs (ADR 026 §9). The question is node-wide (a blob tag
/// anywhere); the docs service answers a scope that reaches drawers with only the docs those
/// drawers list and the scope reaches, so the poll covers exactly the drawers the content
/// capability was minted for ([`crate::drawers`]). The cursor is the work queue's per-source
/// progress, so a restart resumes instead of replaying the index.
pub(crate) async fn poll_content(
    docs: Client<DocsProtocol>,
    content: Content,
    queue: WorkQueue,
    mut policy: watch::Receiver<u64>,
    shutdown: impl Future<Output = ()>,
) -> Res<()> {
    let mut after = queue.progress(CONTENT_SOURCE).await?;
    let predicate = Predicate::Or {
        clauses: blob_tags()
            .into_iter()
            .map(|tag| Predicate::HasTag { tag })
            .collect(),
    };
    let datums = DatumSelection::Of {
        tags: blob_tags(),
        keys: BTreeSet::new(),
    };
    tokio::pin!(shutdown);
    loop {
        let capability = *content.borrow();
        let page = tokio::select! {
            biased;
            _ = &mut shutdown => return Ok(()),
            page = docs.call(RequestContext::root(), big_cabinet_core::doc::PollDatums {
                capability,
                predicate: predicate.clone(),
                datums: datums.clone(),
                after,
                limit: 0,
                hold_ms: 5_000,
            }) => page,
        };
        let page = match page {
            Ok(page) => page,
            // The node's standing in the drawer moved under the poll. The drawer follower stops this
            // poll when the drawer was left; otherwise the next listing change retries it.
            Err(ClientError::Method(DocsError::Denied | DocsError::Access(_))) => {
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    changed = policy.changed() => changed.expect("the listing outlives drawer polls"),
                }
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        let documents: BTreeSet<DocId> = page
            .events
            .iter()
            .map(|event| match event {
                big_cabinet_core::doc::DatumEvent::Datum { doc_id, .. }
                | big_cabinet_core::doc::DatumEvent::Leave { doc_id, .. } => doc_id.clone(),
            })
            .collect();
        // A JWK change can flip which cipherBlob a slot resolves to, so parked docs
        // re-reconcile with it, as the old frontier reader rearmed on JWK entries.
        let rearm = page.events.iter().any(|event| match event {
            big_cabinet_core::doc::DatumEvent::Datum { datum_key, .. } => {
                datum_key.tag().as_str() == Jwk::ID
            }
            big_cabinet_core::doc::DatumEvent::Leave { .. } => false,
        });
        tracing::info!(
            events = page.events.len(),
            documents = documents.len(),
            rearm,
            after,
            through = page.through,
            "INSTR blob poll_content page"
        ); // INSTR
        queue
            .ingest(CONTENT_SOURCE, page.through, documents, rearm)
            .await?;
        after = page.through;
    }
}

async fn poll_document(
    docs: Client<DocsProtocol>,
    mut metadata: MetadataCapabilities,
    queue: WorkQueue,
    document: DocId,
    mut policy: watch::Receiver<u64>,
    shutdown: impl Future<Output = ()>,
) -> Res<()> {
    let source = format!("poll-document:{document}");
    let mut after = queue.progress(&source).await?;
    let predicate = Predicate::IsDoc {
        doc_id: document.clone(),
    };
    let datums = DatumSelection::All;
    tokio::pin!(shutdown);
    loop {
        let page = tokio::select! {
            biased;
            _ = &mut shutdown => return Ok(()),
            page = metadata.call(&document, false, |capability| docs.call(RequestContext::root(), big_cabinet_core::doc::PollDatums {
                capability,
                predicate: predicate.clone(),
                datums: datums.clone(),
                after,
                limit: 0,
                hold_ms: 5_000,
            })) => page,
        };
        let page = match page {
            Ok(page) => page,
            Err(ClientError::Method(
                DocsError::Denied
                | DocsError::DocNotFound { .. }
                | DocsError::Pending { .. }
                | DocsError::UnknownHeads { .. }
                | DocsError::AuthorityUnavailable(_)
                | DocsError::Access(_),
            )) => {
                tokio::select! {
                    _ = &mut shutdown => return Ok(()),
                    changed = policy.changed() => changed.expect("drawer policy outlives inventory polls"),
                }
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        // Every row of an inventory doc is a pin of the inventory itself, which the worker re-reads whole.
        let documents = if page.events.is_empty() {
            BTreeSet::new()
        } else {
            BTreeSet::from([document.clone()])
        };
        tracing::info!(%document, events = page.events.len(), tags = ?page.events.iter().filter_map(|event| match event { big_cabinet_core::doc::DatumEvent::Datum { datum_key, .. } => Some(datum_key.tag().as_str().to_owned()), _ => None }).collect::<BTreeSet<_>>(), enqueued = documents.len(), polled_itself = documents.contains(&document), "INSTR blob poll_document page"); // INSTR
        queue
            .ingest(&source, page.through, documents, false)
            .await?;
        after = page.through;
    }
}

async fn poll_writer_documents(
    tasks: &service_utils_rs::Spawner,
    config: &WorkerParts,
    queue: &WorkQueue,
    polled: &mut BTreeSet<DocId>,
    document: Option<&DocId>,
) -> Res<()> {
    let rows =
        sqlite::queries::writer_documents(&config.sql, document.map(ToString::to_string)).await?;
    for row in rows {
        let document = row.document;
        let inventory = row.inventory;
        let document: DocId = document.parse()?;
        if !polled.insert(document.clone()) {
            continue;
        }
        if inventory {
            config.mirrors.refresh_authorization(&document).await?;
        }
        let docs = config.docs.clone();
        let metadata = config.metadata.clone();
        let queue = queue.clone();
        let policy = config.policy.clone();
        let cancel = tasks.clone();
        if tasks
            .spawn(async move {
                poll_document(docs, metadata, queue, document, policy, cancel.cancelled())
                    .await
                    .unwrap();
            })
            .is_none()
        {
            return Ok(());
        }
    }
    Ok(())
}

fn pin_id(key: &DatumKey) -> Res<BlobId> {
    Ok(std::str::from_utf8(key.slot_bytes())?.parse()?)
}
