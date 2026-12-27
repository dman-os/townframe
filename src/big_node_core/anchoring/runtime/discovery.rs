//! Read-only discovery on the administrative session. The device is a route
//! for ordinary replication; nothing here admits a peer or opens a session.
use big_cabinet_core::anchoring::HostedDevices;

use super::*;
use crate::anchoring::MAX_HOSTED_DEVICES;

impl Runtime {
    pub(super) async fn discover(&self, caller: [u8; 32]) -> Result<HostedDevices, Error> {
        let caller = Identifier::from_bytes(caller).map_err(|_| Error::Denied)?;
        // watch_authority tracks the flattened membership of each root,
        // including indirect readers. Use it only as a hint: a removal can
        // precede the next policy wake. Never scan or truncate the caller's
        // unrelated grant history to find the currently hosted drawers.
        let mut cards = BTreeMap::new();
        for work in self
            .realms
            .values()
            .filter(|w| w.authority.contains(&caller.to_bytes()))
        {
            if cards.len() == MAX_HOSTED_DEVICES {
                break;
            }
            let device = work.local();
            for (row, coverage) in work.reasons.values() {
                if row.phase != Phase::Active
                    || row.deadline <= now_ms()
                    || !matches!(coverage, Coverage::Active { .. } | Coverage::Held(_))
                {
                    continue;
                }
                // All sponsors in this realm back the same drawer and device.
                // Check both principals in one snapshot. Relay is the only
                // standing below Read; a missing or elevated device fails shut.
                let root = Identifier::from_bytes(row.request.reference.drawer.node().0)
                    .expect("verified drawer root");
                let standing = self.hive.standing(root, &[caller, device]).await;
                if !matches!(standing.as_slice(), [Some(reader), Some(relay)]
                    if reader.is_reader() && !relay.is_reader())
                {
                    break;
                }
                // A durable withdrawal may still be queued behind this query.
                // Never return a cached reason that has since been replaced.
                if self.current_row(key(row)).await?.as_ref() == Some(row)
                    && row.deadline > now_ms()
                {
                    cards.insert(device, work.offer.card.clone());
                    break;
                }
            }
        }
        Ok(HostedDevices {
            cards: cards.into_values().collect(),
        })
    }
}
