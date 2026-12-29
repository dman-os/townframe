//! Throwaway drawers use the same signed request, restricted grant and placement
//! workers as long-lived drawers. The envelope needs the assigned device card,
//! not the administrative card used to request hosting.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use big_cabinet_core::DatumReference;
use big_cabinet_core::anchoring::Limits;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteBootstrap;

use super::*;
use crate::keyline_drawers::anchoring::Store;

pub(super) const LIMITS: Limits = Limits {
    bytes: 512 * 1024,
    objects: 64,
    concurrent: 2,
};

/// How long issuing or opening an invite waits for its mother node. A busy one hosts agreements one
/// at a time, so its answer is late rather than missing: the wait is long, and the same at both ends.
pub(in crate::keyline_drawers) const HOST_WAIT: Duration = Duration::from_secs(60);

/// [`HOST_WAIT`], or what is left of a term that ends sooner.
fn wait(expires: Timestamp) -> Duration {
    let left = expires.as_millisecond() - Timestamp::now().as_millisecond();
    Duration::from_millis(left.max(0) as u64).min(HOST_WAIT)
}

type Selections = BTreeMap<DrawerId, Vec<(DatumReference, Demand)>>;

#[derive(Default)]
pub(in crate::keyline_drawers) struct Collection {
    selected: Mutex<Selections>,
    changed: tokio::sync::Notify,
}

impl Collection {
    pub(in crate::keyline_drawers) fn replace<'a>(
        &self,
        drawer: DrawerId,
        selected: impl Iterator<Item = &'a (DatumReference, Demand)>,
        wake: &tokio::sync::Notify,
    ) {
        let next = selected.take(32).cloned().collect::<Vec<_>>();
        let mut map = self.selected.lock().unwrap();
        if map.get(&drawer).map(Vec::as_slice).unwrap_or_default() == next {
            return;
        }
        if next.is_empty() {
            map.remove(&drawer);
        } else {
            map.insert(drawer, next);
        }
        self.changed.notify_waiters();
        wake.notify_one();
    }

    fn live(&self, drawer: DrawerId) -> Vec<(DatumReference, Contact)> {
        let now = Timestamp::now();
        self.selected
            .lock()
            .unwrap()
            .get(&drawer)
            .into_iter()
            .flatten()
            .filter(|(_, d)| d.expires_at.is_none_or(|exp| exp > now))
            .map(|(via, d)| (via.clone(), d.contact.clone()))
            .collect()
    }

    pub(super) fn nodes(&self, drawer: DrawerId) -> Vec<NodeTicket> {
        self.live(drawer)
            .into_iter()
            .map(|(_, c)| document::node(&c.card, &c.addresses))
            .collect()
    }

    /// The first anchor of `target` to announce itself. An invite made before that would send
    /// its bidders to this node to collect, which may be offline by then. Subscribe before
    /// reading: announcement indexing and agreement activation are independent.
    pub(super) async fn announced(
        &self,
        target: DrawerId,
        expires: Timestamp,
    ) -> Result<Vec<NodeTicket>, InviteHostError> {
        n0_future::time::timeout(wait(expires), async {
            loop {
                let changed = self.changed.notified();
                let nodes = self.nodes(target);
                if !nodes.is_empty() {
                    return nodes;
                }
                changed.await;
            }
        })
        .await
        .map_err(|_| InviteHostError::MotherUnavailable)
    }

    pub(super) fn bootstrap(
        &self,
        drawer: DrawerId,
        host: &Contact,
        card: &[u8],
    ) -> Option<InviteBootstrap> {
        let (via, _) = self
            .live(drawer)
            .into_iter()
            .find(|(_, c)| c.addresses.iter().any(|a| host.addresses.contains(a)))?;
        Some(InviteBootstrap {
            via,
            contact_card: encode_b64url(card),
            extra: Default::default(),
        })
    }

    pub(super) fn resolve(&self, drawer: DrawerId, bootstrap: &InviteBootstrap) -> Option<Contact> {
        let (_, mut contact) = self
            .live(drawer)
            .into_iter()
            .find(|(via, _)| via == &bootstrap.via)?;
        contact.card = decode_b64url(&bootstrap.contact_card).ok()?;
        Some(contact)
    }
}

pub(super) fn failed(e: impl std::fmt::Display) -> InviteHostError {
    InviteHostError::Failed(e.to_string())
}

impl KeylineDrawers {
    pub(in crate::keyline_drawers) async fn host_temporary(
        self: &Arc<Self>,
        owner: Realm,
        reference: &DrawerRef,
        host: &Contact,
        expires: Timestamp,
    ) -> Result<([u8; 16], [u8; 32]), HostError> {
        let card = ContactCard::from_bytes(&host.card).map_err(failed)?;
        self.realms().remember_founder(owner).await?;
        let mut request = [0; 16];
        rand08::rngs::OsRng.fill_bytes(&mut request);
        Store::for_drawers(self)
            .request_via(
                &card,
                &host.addresses,
                RequestAnchoring {
                    request,
                    reference: reference.clone(),
                    introducer: owner.device.to_bytes(),
                    limits: LIMITS,
                    expires_at_ms: expires.as_millisecond(),
                },
            )
            .await
            .map_err(failed)?;
        Ok((request, card.id().to_bytes()))
    }

    /// Whether a host has been asked to keep `drawer`, or is about to be, so that an anchor of it
    /// is due.
    pub(super) async fn anchor_due(self: &Arc<Self>, drawer: DrawerId) -> Result<bool, HostError> {
        let now = Timestamp::now();
        let mut asked = Store::for_drawers(self)
            .records()
            .await
            .map_err(failed)?
            .into_iter()
            .filter(|(_, record)| record.side == Side::Requester && record.drawer.drawer == drawer)
            .peekable();
        // Nobody asks twice, so a drawer whose agreement ended is not asked for again.
        if asked.peek().is_some() {
            return Ok(asked.any(|(_, record)| {
                matches!(record.status, Status::Requested | Status::Active)
                    && record.expires_at > now
            }));
        }
        Ok(self.invite_net().keeps_owned_drawers()
            && !self.entry(drawer).await?.realm_default
            && self.standing_in(drawer).await? == Some(Standing::Owner))
    }

    /// The observer owns retries. Bound the caller's wait independently of the
    /// agreement lifetime; activation is not proof the host has the content.
    /// A caller that gets no answer gives its drawer up, so the request ends with the wait: it
    /// would otherwise be retried for the whole term and take up room at the host.
    pub(in crate::keyline_drawers) async fn link_card(
        self: &Arc<Self>,
        key: ([u8; 16], [u8; 32]),
        expires: Timestamp,
    ) -> Result<Vec<u8>, HostError> {
        let store = Store::for_drawers(self);
        let mut changes = self.hive().moves();
        let answered = n0_future::time::timeout(wait(expires), async {
            loop {
                let record = store
                    .get(key.0, key.1, Side::Requester)
                    .await
                    .map_err(failed)?
                    .ok_or_else(|| failed("missing invitation agreement"))?;
                match record.status {
                    Status::Active => {
                        return decode_b64url(
                            record
                                .device_card
                                .as_deref()
                                .expect("active request has a device"),
                        )
                        .map_err(failed);
                    }
                    Status::Requested => changes.changed().await.map_err(failed)?,
                    _ => return Err(failed("the mother node declined to host the invite")),
                }
            }
        })
        .await;
        if let Ok(answered) = answered {
            return answered.map_err(Into::into);
        }
        let record = store
            .get(key.0, key.1, Side::Requester)
            .await
            .map_err(failed)?
            .ok_or_else(|| failed("missing invitation agreement"))?;
        match store.advance(key.0, &record, Status::Ended, None).await {
            // The host's answer came in meanwhile and the record has moved on. The host drops an
            // offer nobody completes, and an agreement nobody uses holds one empty drawer.
            Ok(()) | Err(crate::keyline_drawers::anchoring::Error::Conflict) => {
                Err(InviteHostError::MotherUnavailable.into())
            }
            Err(error) => Err(failed(error).into()),
        }
    }
}
