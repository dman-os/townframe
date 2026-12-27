use std::collections::BTreeMap;
use std::sync::Arc;

use big_automata::driver::ObjJob;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::part::ObjPayload;
use big_blobs_core::BlobId;
use keyhive_crypto::identifier::Identifier;
use tokio::sync::watch;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::InventoryMirrors;

mod hosting;
pub use hosting::PinReservation;

#[derive(Clone)]
pub(crate) struct DownloadPeers {
    pub endpoint: iroh::Endpoint,
    pub lookup: iroh::address_lookup::MemoryLookup,
    pub addresses: BTreeMap<PeerKey, iroh::EndpointAddr>,
    sessions: BTreeMap<PeerKey, (Identifier, big_hive::Connection)>,
    controlled: BTreeMap<Identifier, Option<Arc<hosting::Grant>>>,
}

impl DownloadPeers {
    pub(crate) fn fetch(
        self,
        store: iroh_blobs::api::Store,
        attempt: crate::admission::Attempt,
        length: u64,
        changes: watch::Receiver<Option<Self>>,
        hive: Arc<big_cabinet::hive::Hive>,
    ) -> futures::future::BoxFuture<
        'static,
        (
            crate::admission::Attempt,
            Res<Vec<iroh_blobs::api::TempTag>>,
        ),
    > {
        Box::pin(async move {
            let transfer = async {
                let _slot = match self.grant(&attempt.peer) {
                    Some(g) => Some(g.acquire().await),
                    None => None,
                };
                eyre::ensure!(
                    self.permits(
                        &hive,
                        &attempt.peer,
                        &attempt.inventory,
                        Some((attempt.digest, length))
                    )
                    .await,
                    "inventory standing lost"
                );
                let address = self
                    .addresses
                    .get(&attempt.peer)
                    .expect("download peer was selected from registered addresses");
                let hash = iroh_blobs::Hash::from(attempt.digest.to_bytes32());
                let guard = store
                    .tags()
                    .temp_tag(iroh_blobs::HashAndFormat::raw(hash))
                    .await?;
                // The convenience downloader accepts the provider's size. Check
                // the raw GET header *before* opening a bounded Bao import.
                use iroh_blobs::get::fsm::BlobContentNext;
                use iroh_blobs::get::fsm::ConnectedNext;
                use iroh_blobs::get::fsm::{self};
                let connection = self
                    .endpoint
                    .connect(address.clone(), iroh_blobs::ALPN)
                    .await?;
                let request = iroh_blobs::protocol::GetRequest::blob(hash);
                let connected = fsm::start(connection, request, Default::default())
                    .next()
                    .await?;
                let ConnectedNext::StartRoot(root) = connected.next().await? else {
                    eyre::bail!("missing raw blob");
                };
                let (mut content, size) = root.next().next().await?;
                eyre::ensure!(size == length, "GET size disagrees with pin");
                if let Some(size) = std::num::NonZeroU64::new(size) {
                    let import = store.blobs().import_bao(hash, size, 4).await?;
                    let write = async move {
                        let tx = import.tx;
                        while let BlobContentNext::More((next, item)) = content.next().await {
                            tx.send(item?).await?;
                            content = next;
                        }
                        eyre::Ok(())
                    };
                    let finish = async move {
                        import.rx.await??;
                        eyre::Ok(())
                    };
                    tokio::try_join!(write, finish)?;
                } else {
                    eyre::ensure!(hash == iroh_blobs::Hash::EMPTY, "invalid empty blob");
                    content.drain().await?;
                }
                let reader =
                    store.blobs().sync_reader(hash).await?.ok_or_else(|| {
                        eyre::eyre!("download did not produce complete stored bytes")
                    })?;
                eyre::ensure!(
                    reader.len() == length,
                    "download length disagrees with inventory pin"
                );
                eyre::ensure!(
                    self.permits(
                        &hive,
                        &attempt.peer,
                        &attempt.inventory,
                        Some((attempt.digest, length))
                    )
                    .await,
                    "inventory standing lost"
                );
                Ok(vec![guard])
            };
            let result = tokio::select! {
                biased;
                ()=self.retired(&attempt.peer,changes)=>Err(eyre::eyre!("transfer route retired")),
                result=transfer=>result,
            };
            (attempt, result)
        })
    }
}

#[derive(Clone)]
pub struct BlobSyncBackend {
    mirrors: InventoryMirrors,
    peers: watch::Sender<Option<DownloadPeers>>,
}

impl BlobSyncBackend {
    pub fn new(
        mirrors: InventoryMirrors,
        endpoint: iroh::Endpoint,
        address_lookup: iroh::address_lookup::MemoryLookup,
    ) -> Self {
        let peers = mirrors.downloads.clone();
        peers.send_replace(Some(DownloadPeers {
            endpoint,
            lookup: address_lookup,
            addresses: BTreeMap::new(),
            sessions: BTreeMap::new(),
            controlled: BTreeMap::new(),
        }));
        Self { mirrors, peers }
    }

    pub fn register_pair(
        &self,
        key: PeerKey,
        ours: Identifier,
        session: big_hive::Connection,
        addr: iroh::EndpointAddr,
    ) {
        self.peers.send_modify(|peers| {
            let peers = peers.as_mut().unwrap();
            peers.sessions.insert(key.clone(), (ours, session));
            peers.lookup.add_endpoint_info(addr.clone());
            peers.addresses.insert(key, addr);
        });
    }

    pub fn register_peer_addr(&self, peer_id: PeerKey, addr: iroh::EndpointAddr) {
        self.peers.send_modify(|peers| {
            let peers = peers.as_mut().expect("blob transport is configured");
            peers.lookup.add_endpoint_info(addr.clone());
            peers.addresses.insert(peer_id, addr);
        });
    }

    pub fn unregister_peer_addr(&self, peer_id: PeerKey) {
        self.peers.send_modify(|peers| {
            let peers = peers.as_mut().expect("blob transport is configured");
            peers.addresses.remove(&peer_id);
            peers.sessions.remove(&peer_id);
        });
    }

    pub fn active_peer_ids(&self) -> Vec<PeerKey> {
        self.peers
            .borrow()
            .as_ref()
            .expect("blob transport is configured")
            .addresses
            .keys()
            .cloned()
            .collect()
    }

    async fn observe(
        &self,
        peer: PeerKey,
        object: &ObjKey,
        parts: &[big_automata_rpc_core::PartKey],
        payload: Option<&ObjPayload>,
        present: bool,
    ) -> Res<()> {
        let digest = BlobId::try_from(object)
            .wrap_err_with(|| format!("blob object key is not a blob digest: {object}"))?;
        for part in parts {
            let inventory = self
                .mirrors
                .admission
                .inventory(part)
                .await?
                .ok_or_else(|| {
                    eyre::eyre!("blob observation names an unregistered inventory part")
                })?;
            tracing::info!(target: "instr", %inventory, %digest, ?peer, present, "INSTR inventory object observed at a peer"); // INSTR
            self.mirrors
                .admission
                .observe(&inventory, digest, &peer, 0, present, payload)
                .await?;
        }
        Ok(())
    }
}

/// A peer's replay of an inventory part names the digests it holds: what this backend does with
/// one is **observe** it (the admission machine decides which peer to fetch from, and the bytes
/// move over iroh-blobs, not through the part sync), so a job is settled at once and never asks
/// for a fetch. A job's `add` and `remove` are notifications that the peer's part gained or lost
/// the object, which is exactly what an observation records.
/// One peer's blobs backend: the driver runs one backend per (peer, backend), and a job does not
/// name the peer it came from, so the peer is part of the backend.
#[derive(Clone)]
pub struct PeerBlobs {
    backend: BlobSyncBackend,
    peer: PeerKey,
}

impl BlobSyncBackend {
    /// The backend of `peer`'s sync driver.
    pub fn for_peer(&self, peer: PeerKey) -> PeerBlobs {
        PeerBlobs {
            backend: self.clone(),
            peer,
        }
    }
}

impl SyncBackend for PeerBlobs {
    async fn record(&self, job: ObjJob) -> Res<Settle> {
        self.backend
            .observe(
                self.peer.clone(),
                &job.obj,
                &job.add,
                job.payload.as_ref(),
                true,
            )
            .await?;
        self.backend
            .observe(self.peer.clone(), &job.obj, &job.remove, None, false)
            .await?;
        Ok(Settle::Done)
    }

    async fn fetch(&self, _job: ObjJob) -> Res<()> {
        unreachable!("the blobs backend settles every job on record and never asks for a fetch")
    }
}

#[cfg(test)]
mod access_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod transfer_tests;
