//! The blob workers and the node's blob transfer.
//!
//! [`boot`] starts the workers over the drawer host: they keep blobs for the docs of every drawer
//! the node's individual stands in, pin them into the drawers' inventories (docs the descriptors
//! name, rooted in the drawer's Meta node) and publish each inventory as a part of the
//! `org.townframe.blobs` namespace (`big_blobs::parts`), which they hold in the hive's own part
//! store: the node's database, where the blob service's tables are too.
//!
//! [`BlobTransfer`] is the network half the peers service attaches. Nothing more is served for it:
//! the hive's endpoint answers a request for any namespace its store holds, under that
//! namespace's policy (a peer reads an inventory's part iff its Keyline standing over the
//! inventory doc is at least Read, so nothing of the hive's policy knows blobs). What it runs is
//! one sync driver per connected peer, which pulls the inventory parts this node wants from the
//! peer's hive endpoint, naming the namespace in each request. A driver only *observes* what the
//! peer holds ([`BlobSyncBackend`]); the bytes move over iroh-blobs, which the admission state
//! machine schedules from those observations.
//!
//! **A driver calls its peer as the individual of ours whose session with the peer it is.** A node
//! serves several individuals (its identity, and the device of each realm it holds), a peer is one
//! individual of another node, and a session is a pair of them. The peer answers a part-store
//! request only for a pair with a standing session, and judges the read by the caller's own
//! Keyline standing over the inventory: a drawer's inventory is read by the realm's device, which
//! is the individual that has a session with the peer's device, and the node's identity holds
//! nothing over it. So the caller is not one individual per node: it is the local end of the
//! session ([`BlobTransfer::connected`]).

use super::*;
use big_automata::driver::DriverConfig;
use big_automata::driver::Facts;
use big_automata::driver::PeerDriver;
use big_automata::driver::RouteUpdate;
use big_automata::kit::Rng;
use big_automata_rpc_core::PeerKey;
use big_blobs::InventoryMirrors;
use big_blobs::parts::Parts;
use big_blobs::sync::BlobSyncBackend;
use big_blobs::workers::MintCapability;
use big_blobs::workers::WorkerConfig;
use big_cabinet::hive::Hive;
use big_cabinet_core::authority::Authorization;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_hive_iroh::IrohHive;
use big_hive_iroh::PartStoreClient;
use keyhive_crypto::identifier::Identifier;
use std::collections::HashMap;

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
    /// The node's database, which is the hive's: the blob service's tables and the blobs
    /// namespace of the hive's part store are both in it.
    pub sql: Database,
    pub hive: &'a Arc<Hive>,
    pub acting: Acting,
    pub blobs: &'a big_blobs::Blobs,
    pub docs: &'a DocsRepo,
    pub drawers: &'a Drawers,
    pub indexes: &'a Indexes,
    /// The capability of the actor the workers mint docs capabilities as.
    pub signer: CapId,
}

/// Starts the blob workers and stages their stop (before the docs service they read through).
pub(super) async fn boot(
    config: BlobBoot<'_>,
    stop: &mut StopToken,
) -> Res<big_blobs::workers::BlobWorkers> {
    // The hive is open, so its store takes the blobs namespace now; the hive's endpoint, which
    // the peers service boots after this, serves it from its first request.
    let parts = Parts::open(config.hive).await;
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

/// The session with each connected peer, as the blob sync needs it: the individual of ours that
/// holds it, which is who the peer is called as, and where the peer's node is.
type Sessions = Arc<std::sync::Mutex<HashMap<PeerKey, (Identifier, iroh::EndpointAddr)>>>;

/// The sync drivers of the blobs namespace, one per connected peer: the sink of
/// [`InventoryMirrors::drive_routes`].
pub(crate) struct BlobRoutes {
    iroh: Arc<IrohHive<Database>>,
    backend: BlobSyncBackend,
    parts: Parts,
    sessions: Sessions,
    facts: Facts,
    tasks: service_utils_rs::Spawner,
    /// Each peer's driver, with the individual of ours it calls the peer as.
    drivers: tokio::sync::Mutex<HashMap<PeerKey, (Identifier, PeerDriver<PartStoreClient>)>>,
}

impl BlobRoutes {
    /// The driver of `peer`, started on first use and calling the peer as the individual of ours
    /// that holds the session with it. `None` if the peer left since its routes were computed:
    /// the routes are computed from a snapshot of the connected peers, and the peer's removal
    /// follows ([`big_blobs::RouteSink::remove_peer`]).
    async fn driver(&self, peer: &PeerKey) -> Res<Option<PeerDriver<PartStoreClient>>> {
        let Some((ours, addr)) = self
            .sessions
            .lock()
            .expect("never held across a panic")
            .get(peer)
            .cloned()
        else {
            return Ok(None);
        };
        let theirs = Identifier::from_bytes(peer.as_bytes().try_into()?)?;
        let mut drivers = self.drivers.lock().await;
        if let Some((called_as, driver)) = drivers.get_mut(peer) {
            if *called_as != ours {
                // A newer connection to the peer is held by another individual of ours: the
                // driver pulls its routes again through that pair's session.
                driver.connect(self.iroh.part_store_rpc(addr, ours, theirs));
                *called_as = ours;
            }
            return Ok(Some(driver.clone()));
        }
        // The namespace the driver is configured with goes in the body of each of its requests,
        // which is how the peer's hive endpoint knows the request is for its blob parts.
        let (driver, run) = PeerDriver::start(
            DriverConfig::new(
                peer.clone(),
                big_blobs::parts::BLOBS_NAMESPACE.clone(),
                "blobs",
                Rng::os(),
            ),
            Arc::new(web_time::Instant::now),
            self.facts.clone(),
            self.backend.for_peer(peer.clone()),
            self.parts.namespace().peer_cursors(),
            self.parts.namespace().clone(),
        );
        self.tasks
            .spawn(run)
            .expect("a blob driver starts before the peers service stops");
        driver.connect(self.iroh.part_store_rpc(addr, ours, theirs));
        drivers.insert(peer.clone(), (ours, driver.clone()));
        Ok(Some(driver))
    }
}

impl big_blobs::RouteSink for BlobRoutes {
    async fn update(&self, peer: PeerKey, update: RouteUpdate) -> Res<()> {
        if let Some(driver) = self.driver(&peer).await? {
            driver.update_routes(update).await;
        }
        Ok(())
    }

    async fn remove_peer(&self, peer: PeerKey) -> Res<()> {
        // The driver ends with its last handle.
        self.drivers.lock().await.remove(&peer);
        Ok(())
    }
}

/// What the peers service holds of the blob transfer: it tells it of each peer that connects and
/// leaves.
pub(crate) struct BlobTransfer {
    /// How the blob downloader reaches the connected peers, and what says which peers the routes
    /// are driven for.
    backend: BlobSyncBackend,
    /// What the sync drivers call each connected peer through.
    sessions: Sessions,
}

impl BlobTransfer {
    /// Starts keeping the drivers' routes told which inventory parts to pull. `lookup` is the
    /// endpoint's address book, which the downloader dials peers through.
    pub(crate) fn start(
        workers: &big_blobs::workers::BlobWorkers,
        iroh: &Arc<IrohHive<Database>>,
        endpoint: iroh::Endpoint,
        lookup: iroh::address_lookup::MemoryLookup,
        tasks: &service_utils_rs::Spawner,
    ) -> Self {
        let backend = BlobSyncBackend::new(workers.mirrors.clone(), endpoint, lookup);
        let sessions = Sessions::default();
        let routes = BlobRoutes {
            iroh: Arc::clone(iroh),
            backend: backend.clone(),
            parts: workers.parts.clone(),
            sessions: Arc::clone(&sessions),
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
        Self { backend, sessions }
    }

    /// A session with `peer` stands, held by `ours` (an individual served here), at the node
    /// `addr` locates: the peer's inventory parts are pulled as `ours` from now on, and its bytes
    /// are downloaded from `addr`. A newer connection to a peer already connected replaces what
    /// was known of it.
    pub(crate) fn connected(&self, peer: Identifier, ours: Identifier, addr: iroh::EndpointAddr) {
        let peer = PeerKey::new(&peer.to_bytes());
        // The session is known before the routes hear of the peer, which is what starts its driver.
        self.sessions
            .lock()
            .expect("never held across a panic")
            .insert(peer.clone(), (ours, addr.clone()));
        self.backend.register_peer_addr(peer, addr);
    }

    /// The session with `peer` ended: nothing is pulled or downloaded from it.
    pub(crate) fn disconnected(&self, peer: Identifier) {
        let peer = PeerKey::new(&peer.to_bytes());
        self.backend.unregister_peer_addr(peer.clone());
        self.sessions
            .lock()
            .expect("never held across a panic")
            .remove(&peer);
    }
}
