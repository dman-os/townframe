use std::collections::HashSet;

use big_automata::driver::RouteUpdate;
use big_automata_rpc_core::PartKey;
use big_automata_rpc_core::PeerKey;

use super::*;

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
        let mut previous_parts = std::collections::HashMap::<PeerKey, HashSet<PartKey>>::new();
        loop {
            changes.borrow_and_update();
            let snapshot = transport.borrow_and_update().clone();
            let mut current = std::collections::HashMap::new();
            if let Some(routes) = snapshot {
                let inventories = self.admission.selected_inventories().await?;
                for peer in routes.addresses.keys() {
                    let mut parts = HashSet::new();
                    for inventory in &inventories {
                        if routes
                            .permits(&self.projection.hive, peer, inventory, None)
                            .await
                            && self.projection.readable(inventory).await?
                        {
                            parts.insert(crate::workers::inventory_part(inventory));
                        }
                    }
                    let old = previous_parts.remove(peer).unwrap_or_default();
                    let update = RouteUpdate {
                        added_parts: parts.difference(&old).cloned().collect(),
                        removed_parts: old.difference(&parts).cloned().collect(),
                        ..Default::default()
                    };
                    if !update.added_parts.is_empty() || !update.removed_parts.is_empty() {
                        sink.update(peer.clone(), update).await?;
                    }
                    current.insert(peer.clone(), parts);
                }
            }
            for peer in previous_parts.into_keys() {
                sink.remove_peer(peer).await?;
            }
            previous_parts = current;
            tokio::select! {
                changed = changes.changed() => if changed.is_err() { return Ok(()); },
                changed = transport.changed() => if changed.is_err() { return Ok(()); },
            }
        }
    }
}
