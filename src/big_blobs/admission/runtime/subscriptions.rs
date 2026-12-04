use super::*;
use big_automata::driver::RouteUpdate;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;
use std::collections::HashSet;

/// Where the parts this node wants from a peer are sent: the embedder's per-peer sync drivers
/// (`big_automata::driver::PeerDriver::routes`), which apply an update incrementally.
pub trait RouteSink {
    fn update(&self, peer: PeerKey, update: RouteUpdate) -> impl Future<Output = Res<()>>;
    /// The peer is gone: its driver is ended.
    fn remove_peer(&self, peer: PeerKey) -> impl Future<Output = Res<()>>;
}

impl InventoryMirrors {
    /// Keeps `sink` told which inventory parts to pull from each registered peer: every selected
    /// inventory this node may read, as parts of the blobs backend. Runs until the admission
    /// state and the transport are gone.
    pub async fn drive_routes(&self, sink: &impl RouteSink) -> Res<()> {
        let mut changes = self.admission.subscribe_changes();
        let mut transport = self.downloads.subscribe();
        let mut previous_parts = HashSet::new();
        let mut previous_peers = HashSet::new();
        loop {
            changes.borrow_and_update();
            let peers: HashSet<_> = transport
                .borrow_and_update()
                .as_ref()
                .map(|peers| peers.addresses.keys().cloned().collect())
                .unwrap_or_default();
            let mut parts: HashSet<PartKey> = HashSet::new();
            for inventory in self.admission.selected_inventories().await? {
                if self.projection.readable(&inventory).await? {
                    parts.insert(crate::workers::inventory_part(&inventory));
                }
            }
            for peer in previous_peers.difference(&peers) {
                sink.remove_peer(peer.clone()).await?;
            }
            for peer in &peers {
                // A peer new to us takes every part; a known one only what changed.
                let update = if previous_peers.contains(peer) {
                    RouteUpdate {
                        added_parts: parts.difference(&previous_parts).cloned().collect(),
                        removed_parts: previous_parts.difference(&parts).cloned().collect(),
                        ..Default::default()
                    }
                } else {
                    RouteUpdate {
                        added_parts: parts.iter().cloned().collect(),
                        ..Default::default()
                    }
                };
                if !update.added_parts.is_empty() || !update.removed_parts.is_empty() {
                    tracing::info!(target: "instr", ?peer, added = update.added_parts.len(), removed = update.removed_parts.len(), "INSTR inventory part routes of a peer"); // INSTR
                    sink.update(peer.clone(), update).await?;
                }
            }
            previous_parts = parts;
            previous_peers = peers;
            tokio::select! {
                changed = changes.changed() => if changed.is_err() { return Ok(()); },
                changed = transport.changed() => if changed.is_err() { return Ok(()); },
            }
        }
    }
}
