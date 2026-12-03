//! The blob workers and the node's blob transfer.
//!
//! [`boot`] starts the workers over the drawer host: they keep blobs for the docs of every drawer
//! the node's individual stands in, pin them into the drawers' inventories (docs the descriptors
//! name, rooted in the drawer's Meta node) and publish each inventory as a part of blobs' own part
//! store (`big_blobs::parts`). That store is a [`SqlitePartStore`](big_automata_sqlite::SqlitePartStore)
//! on a database of its own (`Config::blob_parts`): the part store's tables are named by its
//! migrations, so the hive's database cannot hold a second one.
//!
//! [`BlobTransfer`] is the network half the peers service attaches: it serves that store to peers
//! as a second part-store service on the node's router (its own ALPN, its own policy: a peer reads
//! an inventory's part iff its Keyline standing over the inventory doc is at least Read, so nothing
//! of the hive's policy knows blobs), and runs one sync driver per connected peer that pulls the
//! inventory parts this node wants. A driver only *observes* what the peer holds
//! ([`BlobSyncBackend`]); the bytes move over iroh-blobs, which the admission state machine
//! schedules from those observations.

use super::*;
use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::kit::Clock;
use big_automata::kit::Rng;
use big_automata_rpc_core::PeerKey;
use big_automata_sqlite::SqlitePeerCursors;
use big_blobs::InventoryMirrors;
use big_blobs::parts::Parts;
use big_blobs::sync::BlobSyncBackend;
use big_blobs::workers::MintCapability;
use big_blobs::workers::WorkerConfig;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet::hive::Hive;
use big_hive_iroh::IrohHive;
use big_hive_iroh::PartStoreClient;
use big_hive_iroh::PartStoreHost;
use keyhive_crypto::identifier::Identifier;
use std::collections::HashMap;

/// The ALPN the blob part store is served on, beside the hive's own part store.
pub(crate) const BLOB_PARTS_ALPN: &[u8] = b"townframe/blob-parts/1";

/// The mint the workers hold: the node's blobs actor mints docs capabilities for the scopes it
/// asks, which the docs service checks against the node individual's own standing (Keyline), so
/// the workers reach exactly what the node itself may.
fn mint(docs: &DocsRepo, signer: CapId) -> MintCapability {
    let docs = docs.client.clone();
    Arc::new(move |scope: DocScope| {
        let docs = docs.clone();
        Box::pin(async move {
            docs.call_with(
                RequestContext::root(),
                Authorization::identity(signer).metadata(),
                MintDocCapability {
                    capability: None,
                    scope,
                    rights: Rights::USE,
                    subject: None,
                },
            )
            .await
            .map(|issued| issued.capability_id)
        })
    })
}

/// What the workers are wired from.
pub(super) struct BlobBoot<'a> {
    pub sql: Database,
    /// The database of the blob part store.
    pub parts: Database,
    pub hive: &'a Arc<Hive>,
    pub acting: Acting,
    pub blobs: &'a big_blobs::Blobs,
    pub docs: &'a DocsRepo,
    pub drawers: &'a DrawerHost,
    pub indexes: &'a Indexes,
    /// The capability of the actor the workers mint docs capabilities as.
    pub signer: CapId,
}

/// Starts the blob workers and stages their stop (before the docs service they read through).
pub(super) async fn boot(
    config: BlobBoot<'_>,
    stop: &mut StopToken,
) -> Res<big_blobs::workers::BlobWorkers> {
    let clock: Clock = Arc::new(web_time::Instant::now);
    let parts = Parts::open(
        config.parts,
        config.sql.clone(),
        Arc::clone(config.hive),
        clock,
        Rng::os(),
    )
    .await?;
    let (workers, workers_stop) = big_blobs::workers::boot(WorkerConfig {
        sql: config.sql,
        service: Arc::clone(&config.blobs.service),
        docs: config.docs.client.clone(),
        mint: mint(config.docs, config.signer),
        drawers: Arc::clone(&config.drawers.drawers),
        datum_set: Arc::clone(&config.indexes.datum_set),
        parts,
        hive: Arc::clone(config.hive),
        acting: config.acting,
    })
    .await?;
    stop.stages.push(Stage::Service(workers_stop));
    Ok(workers)
}

/// The sync drivers of the blob part store, one per connected peer: the sink of
/// [`InventoryMirrors::drive_routes`].
pub(crate) struct BlobRoutes {
    iroh: Arc<IrohHive<Database>>,
    backend: BlobSyncBackend,
    parts: Parts,
    /// The database of the part store, which holds the drivers' cursors.
    db: Database,
    ours: Identifier,
    facts: Facts,
    tasks: service_utils_rs::Spawner,
    drivers: tokio::sync::Mutex<HashMap<PeerKey, PeerDriver<PartStoreClient>>>,
}

impl BlobRoutes {
    /// The driver of `peer`, started on first use at the address the backend knows the peer by.
    async fn driver(&self, peer: &PeerKey) -> Res<PeerDriver<PartStoreClient>> {
        let mut drivers = self.drivers.lock().await;
        if let Some(driver) = drivers.get(peer) {
            return Ok(driver.clone());
        }
        let addr = self
            .backend
            .peer_addr(peer)
            .expect("a peer is routed only while its address is registered");
        let theirs = Identifier::from_bytes(peer.as_bytes().try_into()?)?;
        let (driver, run) = PeerDriver::start(
            DriverConfig::new(peer.clone(), "blobs", Rng::os()),
            Arc::new(web_time::Instant::now),
            self.facts.clone(),
            self.backend.for_peer(peer.clone()),
            SqlitePeerCursors::new(self.db.clone()),
            self.parts.store().clone(),
        );
        self.tasks
            .spawn(run)
            .expect("a blob driver starts before the peers service stops");
        driver.connect(self.iroh.part_store_rpc(BLOB_PARTS_ALPN, addr, self.ours, theirs));
        drivers.insert(peer.clone(), driver.clone());
        Ok(driver)
    }
}

impl big_blobs::RouteSink for BlobRoutes {
    async fn update(&self, peer: PeerKey, update: RouteUpdate) -> Res<()> {
        self.driver(&peer).await?.update_routes(update).await;
        Ok(())
    }

    async fn remove_peer(&self, peer: PeerKey) -> Res<()> {
        // The driver ends with its last handle.
        self.drivers.lock().await.remove(&peer);
        Ok(())
    }
}

/// What the peers service holds of the blob transfer.
pub(crate) struct BlobTransfer {
    /// How the blob downloader and the sync drivers reach the peers the service has connected.
    pub backend: BlobSyncBackend,
    /// The part store as a service on the router, under [`BLOB_PARTS_ALPN`].
    pub host: PartStoreHost,
}

impl BlobTransfer {
    /// Serves the blob part store as `individual` and starts keeping the drivers' routes told
    /// which inventory parts to pull. `lookup` is the endpoint's address book, which the
    /// downloader dials peers through.
    pub(crate) fn start(
        workers: &big_blobs::workers::BlobWorkers,
        iroh: &Arc<IrohHive<Database>>,
        individual: Identifier,
        endpoint: iroh::Endpoint,
        lookup: iroh::address_lookup::MemoryLookup,
        parts_db: Database,
        tasks: &service_utils_rs::Spawner,
    ) -> Self {
        let host = iroh.serve_part_store(individual, workers.parts.store().clone());
        let backend = BlobSyncBackend::new(workers.mirrors.clone(), endpoint, lookup);
        let routes = BlobRoutes {
            iroh: Arc::clone(iroh),
            backend: backend.clone(),
            parts: workers.parts.clone(),
            db: parts_db,
            ours: individual,
            facts: Facts::new(),
            tasks: tasks.clone(),
            drivers: tokio::sync::Mutex::default(),
        };
        let mirrors: InventoryMirrors = workers.mirrors.clone();
        let cancelled = tasks.clone();
        tasks
            .spawn(async move {
                tokio::select! {
                    biased;
                    () = cancelled.cancelled() => (),
                    routed = mirrors.drive_routes(&routes) => routed.unwrap(),
                }
            })
            .expect("the blob routes start before the peers service stops");
        Self { backend, host }
    }
}
