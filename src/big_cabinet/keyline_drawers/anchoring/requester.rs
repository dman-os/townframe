//! The private contact is recorded *before* granting. Keyline is the journal of
//! the grant itself: a crash between commits cannot leave an untracked seat.
use super::Error;
use super::Intent;
use super::Store;
use crate::keyline_drawers::dialer::Contact;
use crate::keyline_drawers::dialer::Demand;
use crate::keyline_drawers::host::HostError;
use crate::keyline_drawers::host::KeylineDrawers;
use crate::keyline_drawers::listing::sqlite;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::Reservation;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::RoleKind;
use big_hive::MembershipBatch;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::group::id::GroupId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use serde::Deserialize;
use serde::Serialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Sponsorship {
    pub id: [u8; 16],
    pub proxy: GroupKey,
    relays: GroupKey,
    card: Vec<u8>,
    address: DnodeAddress,
    pub outcome: Outcome,
}

impl Sponsorship {
    pub async fn load(drawers: &KeylineDrawers, intent: &Intent) -> Result<Option<Self>, Error> {
        let req = &intent.request;
        Ok(sqlite::anchor_binding(
            &drawers.realms().db,
            intent.host.to_vec(),
            req.allowance.to_vec(),
            req.request.to_vec(),
        )
        .await?
        .map(|v| serde_json::from_str(&v).unwrap()))
    }

    /// Query independently of the remote outcome, including after a refusal.
    pub async fn grant_stands(&self, drawers: &KeylineDrawers) -> bool {
        let role = Identifier::from_bytes(self.relays.0).unwrap();
        let proxy = Identifier::from_bytes(self.proxy.0).unwrap();
        let hive = drawers.hive();
        hive.agent_access_on(proxy, role).await == Some(Power::Read)
            && hive.delegations_about(&[role]).await[&role]
                .iter()
                .any(|edge| {
                    edge.audience == proxy
                        && edge.power == Power::Read
                        && edge.conveys == Some(Power::Read)
                })
    }

    async fn save(
        &self,
        drawers: &KeylineDrawers,
        intent: &Intent,
        previous: Option<&Self>,
    ) -> Result<(), Error> {
        let req = &intent.request;
        let until = match &self.outcome {
            Outcome::Active {
                id, terms, service, ..
            } => {
                if *id != self.id || terms != req || crate::hive::document_id(service).is_err() {
                    return Err(Error::Conflict);
                }
                req.expires_at_ms
            }
            Outcome::Pending => req.expires_at_ms,
            Outcome::Expired | Outcome::Withdrawn | Outcome::Blocked => 0,
        };
        if previous == Some(self) {
            return Ok(());
        }
        let result = sqlite::put_anchor_binding(
            &drawers.realms().db,
            serde_json::to_string(self).unwrap(),
            until,
            intent.host.to_vec(),
            req.allowance.to_vec(),
            req.request.to_vec(),
            serde_json::to_string(intent).unwrap(),
            previous.map(|old| serde_json::to_string(old).unwrap()),
        )
        .await?;
        if result.rows_affected == 0 && Self::load(drawers, intent).await?.as_ref() != Some(self) {
            return Err(Error::Conflict);
        }
        drawers.dialer_wake.notify_one();
        Ok(())
    }

    pub async fn observe(
        &self,
        drawers: &KeylineDrawers,
        intent: &Intent,
        outcome: Outcome,
    ) -> Result<(), Error> {
        if matches!(self.outcome, Outcome::Expired | Outcome::Withdrawn) && outcome != self.outcome
        {
            return Err(Error::Conflict);
        }
        if let Outcome::Active {
            service, version, ..
        } = &self.outcome
        {
            match &outcome {
                Outcome::Pending => return Err(Error::Conflict),
                Outcome::Active {
                    service: new,
                    version: v,
                    ..
                } if new != service || v < version => return Err(Error::Conflict),
                _ => {}
            }
        }
        Self {
            outcome,
            ..self.clone()
        }
        .save(drawers, intent, Some(self))
        .await
    }

    /// Called only after welcoming the offer's device proof. Recheck the binding
    /// and owner authority here, and fence the final write at the observed version.
    pub async fn admit(
        drawers: &KeylineDrawers,
        intent: &Intent,
        reservation: &Reservation,
        card: &ContactCard,
        address: DnodeAddress,
    ) -> Result<(), Error> {
        let req = &intent.request;
        let offer = reservation.offer.as_ref().ok_or(Error::Terms)?;
        if reservation.terms != *req
            || reservation.deadline <= Timestamp::now().as_millisecond()
            || !matches!(
                reservation.outcome,
                Outcome::Pending | Outcome::Active { .. }
            )
        {
            return Err(Error::Terms);
        }
        let drawer = drawers.get(req.reference.clone()).await.map_err(Box::new)?;
        let hive = drawer.hive();
        let proxy = Identifier::from_bytes(offer.group.0).map_err(|_| Error::Terms)?;
        if drawer.acting().device.to_bytes() != req.introducer
            || hive.agent_access_on(card.id().into(), proxy).await != Some(Power::Edit)
        {
            return Err(Error::Standing);
        }
        let relays = drawer
            .administered(RoleKind::Relays)
            .await
            .map_err(|_| Error::Denied)?;
        let role = Identifier::from_bytes(relays.0).map_err(|_| Error::Terms)?;
        let binding = Self {
            id: reservation.id,
            proxy: offer.group,
            relays,
            card: card.to_bytes().to_vec(),
            address,
            outcome: reservation.outcome.clone(),
        };
        Store::for_drawers(drawers).remember(intent).await?;
        if let Some(old) = Self::load(drawers, intent).await? {
            if old.id != binding.id
                || old.proxy != binding.proxy
                || old.relays != relays
                || ContactCard::from_bytes(&old.card).unwrap().id() != card.id()
            {
                return Err(Error::Conflict);
            }
            old.observe(drawers, intent, binding.outcome.clone())
                .await?;
        } else {
            binding.save(drawers, intent, None).await?;
        }
        let version = hive.certificate_version().await;
        if binding.grant_stands(drawers).await {
            return Ok(());
        }
        // Never turn a revoked or lapsed grant back on, even for a replay of
        // the original Pending response or a concurrent change while signing.
        if !matches!(binding.outcome, Outcome::Pending)
            || hive.agent_access_on(proxy, role).await.is_some()
            || hive.delegations_about(&[role]).await[&role]
                .iter()
                .any(|edge| edge.audience == proxy)
        {
            return Err(Error::Standing);
        }
        let mut batch = MembershipBatch::new();
        batch
            .add(proxy, GroupId::from(role), Power::Read)
            .annotate_at(version, |_| Box::pin(async { Some(vec![]) }));
        drawer
            .commit(drawer.acting().steward, batch)
            .await
            .map_err(HostError::from)
            .map_err(Box::new)?;
        drawers.dialer_wake.notify_one();
        Ok(())
    }
}

pub(in crate::keyline_drawers) async fn demands(
    drawers: &KeylineDrawers,
    now: Timestamp,
) -> Result<Vec<Demand>, HostError> {
    let mut demands = Vec::new();
    for row in sqlite::anchor_contacts(&drawers.realms().db, now.as_millisecond()).await? {
        let intent: Intent = serde_json::from_str(&row.intent).unwrap();
        let binding: Sponsorship = serde_json::from_str(&row.binding).unwrap();
        let request = intent.request;
        if !binding.grant_stands(drawers).await
            || !drawers
                .realms()
                .get(request.reference.drawer)
                .await?
                .is_some_and(|realm| realm.device.to_bytes() == request.introducer)
        {
            continue;
        }
        demands.push(Demand {
            id: format!(
                "anchor:{:?}:{:?}:{:?}",
                intent.host, request.allowance, request.request
            ),
            local: GroupKey(request.introducer),
            contact: Contact {
                addresses: vec![binding.address],
                card: binding.card,
            },
            expires_at: Some(Timestamp::from_millisecond(request.expires_at_ms).unwrap()),
        });
    }
    Ok(demands)
}
