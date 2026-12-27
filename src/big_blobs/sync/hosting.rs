//! Admission for explicitly hosted inventories. A pair key names the local
//! caller as well as the remote principal, including in cursors and source rows.
use big_cabinet_core::DocId;
use big_hive::Connection;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use tokio::sync::Semaphore;

use super::*;

#[derive(Clone, PartialEq, Eq)]
pub struct PinReservation {
    inventory: DocId,
    pins: BTreeMap<BlobId, u64>,
    bytes: u64,
}
impl PinReservation {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
}

pub(super) struct Grant {
    reservation: PinReservation,
    sources: Vec<Connection>,
    slot: Arc<Semaphore>,
}

impl InventoryMirrors {
    /// Install a closed gate before the device is served. No gate is
    /// ordinary operation, distinct from a gate without a live source.
    pub fn restrict_mirror(&self, local: Identifier) {
        self.downloads.send_modify(|peers| {
            peers.as_mut().unwrap().controlled.insert(local, None);
        });
    }

    pub fn permit_mirror(
        &self,
        local: Identifier,
        reservation: Option<PinReservation>,
        mut sources: Vec<Connection>,
        slot: Arc<Semaphore>,
    ) {
        sources.sort_by_key(|c| c.peer);
        self.downloads.send_if_modified(|peers| {
            let gate = peers
                .as_mut()
                .unwrap()
                .controlled
                .get_mut(&local)
                .expect("restricted before serving");
            if gate.as_ref().map(|g| &g.reservation) == reservation.as_ref()
                && gate.as_ref().is_none_or(|g| g.sources == sources)
            {
                return false;
            }
            *gate = reservation.map(|reservation| {
                Arc::new(Grant {
                    reservation,
                    sources,
                    slot,
                })
            });
            true
        });
    }
}

impl DownloadPeers {
    pub(super) fn grant(&self, key: &PeerKey) -> Option<&Arc<Grant>> {
        let (local, _) = self.sessions.get(key)?;
        self.controlled.get(local)?.as_ref()
    }

    pub(crate) async fn permits(
        &self,
        hive: &big_cabinet::hive::Hive,
        key: &PeerKey,
        inventory: &DocId,
        pin: Option<(BlobId, u64)>,
    ) -> bool {
        let Some((local, session)) = self.sessions.get(key) else {
            return self.addresses.contains_key(key);
        };
        if session.is_closed() {
            return false;
        }
        if let Some(gate) = self.controlled.get(local) {
            let Some(grant) = gate else { return false };
            if grant.reservation.inventory != *inventory
                || !grant.sources.contains(session)
                || pin
                    .is_some_and(|(digest, len)| grant.reservation.pins.get(&digest) != Some(&len))
            {
                return false;
            }
        }
        let Ok(doc) = big_cabinet::hive::document_id(inventory) else {
            return false;
        };
        hive.standing(doc.into(), &[*local, session.peer])
            .await
            .iter()
            .all(|p| *p >= Some(Power::Read))
    }

    pub(super) async fn retired(&self, key: &PeerKey, mut changes: watch::Receiver<Option<Self>>) {
        let Some((_, session)) = self.sessions.get(key) else {
            return std::future::pending().await;
        };
        loop {
            {
                let current = changes.borrow_and_update();
                let Some(current) = current.as_ref() else {
                    return;
                };
                if current.sessions.get(key) != self.sessions.get(key)
                    || !match (self.grant(key), current.grant(key)) {
                        (None, None) => true,
                        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                        _ => false,
                    }
                {
                    return;
                }
            }
            tokio::select! {_ = session.ended()=>return, changed = changes.changed()=>if changed.is_err(){return}}
        }
    }
}

impl Grant {
    pub(super) async fn acquire(&self) -> tokio::sync::SemaphorePermit<'_> {
        self.slot.acquire().await.unwrap()
    }
}

impl InventoryMirrors {
    pub async fn pin_reservation(
        &self,
        inventory: &DocId,
        objects: u32,
        bytes: u64,
    ) -> Res<Option<PinReservation>> {
        let rows = self
            .admission
            .pin_lengths(inventory.clone(), objects)
            .await?;
        if rows.len() > objects as usize {
            return Ok(None);
        }
        let mut remaining = bytes;
        let mut pins = BTreeMap::new();
        for (digest, length) in rows {
            let Some(next) = remaining.checked_sub(length) else {
                return Ok(None);
            };
            remaining = next;
            pins.insert(digest.parse()?, length);
        }
        Ok(Some(PinReservation {
            inventory: inventory.clone(),
            pins,
            bytes: bytes - remaining,
        }))
    }
}
