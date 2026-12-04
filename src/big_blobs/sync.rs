use crate::InventoryMirrors;
use crate::interlude::*;
use big_automata::driver::ObjJob;
use big_automata::driver::Settle;
use big_automata::driver::SyncBackend;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PeerKey;
use big_automata_rpc_core::part::ObjPayload;
use big_blobs_core::BlobId;
use std::collections::BTreeMap;
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct DownloadPeers {
    pub endpoint: iroh::Endpoint,
    pub lookup: iroh::address_lookup::MemoryLookup,
    pub addresses: BTreeMap<PeerKey, iroh::EndpointAddr>,
}

impl DownloadPeers {
    pub(crate) fn fetch(
        self,
        store: iroh_blobs::api::Store,
        attempt: crate::admission::Attempt,
        length: u64,
    ) -> futures::future::BoxFuture<
        'static,
        (
            crate::admission::Attempt,
            Res<Vec<iroh_blobs::api::TempTag>>,
        ),
    > {
        Box::pin(async move {
            let result = async {
                let address = self
                    .addresses
                    .get(&attempt.peer)
                    .expect("download peer was selected from registered addresses");
                let hash = iroh_blobs::Hash::from(attempt.digest.to_bytes32());
                let guard = store
                    .tags()
                    .temp_tag(iroh_blobs::HashAndFormat::raw(hash))
                    .await?;
                store
                    .downloader(&self.endpoint)
                    .download(hash, vec![address.id])
                    .await
                    .map_err(|error| eyre::eyre!("inventory byte transfer failed: {error:?}"))?;
                let reader =
                    store.blobs().sync_reader(hash).await?.ok_or_else(|| {
                        eyre::eyre!("download did not produce complete stored bytes")
                    })?;
                eyre::ensure!(
                    reader.len() == length,
                    "download length disagrees with inventory pin"
                );
                Ok(vec![guard])
            }
            .await;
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
        }));
        Self { mirrors, peers }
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
            peers
                .as_mut()
                .expect("blob transport is configured")
                .addresses
                .remove(&peer_id);
        });
    }

    /// The address `peer` is registered under, if it is.
    pub fn peer_addr(&self, peer: &PeerKey) -> Option<iroh::EndpointAddr> {
        self.peers
            .borrow()
            .as_ref()
            .expect("blob transport is configured")
            .addresses
            .get(peer)
            .cloned()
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
