//! Requester-side facts. The user write has no networking side effects. A
//! binding is durable before we grant; Keyline itself journals the grant.
use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::anchoring::Accepts;
use big_cabinet_core::anchoring::AnchorOffer;
use big_cabinet_core::anchoring::Anchorship;
use big_cabinet_core::anchoring::Contact;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Side;
use big_cabinet_core::anchoring::Status;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::RoleKind;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::encode_b64url;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use serde_json::to_value;

use super::Error;
use super::Store;
use crate::keyline_drawers::dialer::Contact as DialContact;
use crate::keyline_drawers::dialer::Demand;

const RESERVATION_DEADLINE: &str = "reservationDeadline";

impl Store {
    /// A throwaway founder has normal authority in its drawer, but is deliberately
    /// absent from the user's drawer list. Only the requester needs its locator.
    pub async fn requester_drawer(
        &self,
        record: &Anchorship,
    ) -> Result<crate::keyline_drawers::members::OpenDrawer, Error> {
        let reference = record.drawer.clone();
        let drawers = &self.drawers;
        match drawers.get(reference.clone()).await {
            Ok(open) => Ok(open),
            Err(crate::keyline_drawers::host::HostError::NoRealm(_)) => {
                let founder = drawers
                    .realms()
                    .founder(reference.drawer)
                    .await
                    .map_err(|e| Error::Host(Box::new(e.into())))?
                    .ok_or(Error::Standing)?;
                if founder.device.to_bytes() != record.introducer.0 {
                    return Err(Error::Standing);
                }
                drawers.register_steward(founder.steward);
                crate::keyline_drawers::members::OpenDrawer::open(
                    drawers.hive(),
                    founder,
                    reference,
                )
                .await
                .map_err(|e| Error::Host(Box::new(e.into())))
            }
            Err(e) => Err(Error::Host(Box::new(e))),
        }
    }

    pub async fn request(
        &self,
        card: &ContactCard,
        address: DnodeAddress,
        request: RequestAnchoring,
    ) -> Result<(), Error> {
        self.request_via(card, std::slice::from_ref(&address), request)
            .await
    }

    pub(in crate::keyline_drawers) async fn request_via(
        &self,
        card: &ContactCard,
        addresses: &[DnodeAddress],
        request: RequestAnchoring,
    ) -> Result<(), Error> {
        if addresses.is_empty() || addresses.len() > 8 {
            return Err(Error::Terms);
        }
        let host = card.id().to_bytes();
        let id = request.request;
        let now = Timestamp::now();
        let expires_at =
            Timestamp::from_millisecond(request.expires_at_ms).map_err(|_| Error::Terms)?;
        if expires_at <= now {
            return Err(Error::Terms);
        }
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        let slot = encode_b64url(&host);
        let node_key = DatumKey::from_text(NodeTicket::ID, &slot).unwrap();
        let contact_key = DatumKey::from_text(Contact::ID, &slot).unwrap();
        let offer_key = DatumKey::from_text(AnchorOffer::ID, &slot).unwrap();
        let contact = Some(DatumReference::new(
            ReferenceDocId::SelfDoc,
            contact_key.clone(),
        ));
        let nodes = vec![DatumReference::new(
            ReferenceDocId::SelfDoc,
            node_key.clone(),
        )];
        let mut values = Vec::new();
        if let Some(existing) = self.get(id, host, Side::Requester).await? {
            if existing.drawer != request.reference
                || existing.expires_at != expires_at
                || existing.limits != request.limits
                || existing.introducer.0 != request.introducer
            {
                return Err(Error::Conflict);
            }
        } else {
            // An agreement made before the drawer was the node's own stands until it is ended.
            self.drawers
                .realms()
                .require_shareable(request.reference.drawer)
                .await
                .map_err(|error| Error::Host(Box::new(error.into())))?;
            let record = Anchorship {
                side: Side::Requester,
                contact: contact.clone(),
                nodes: nodes.clone(),
                counterparty: GroupKey(host),
                drawer: request.reference,
                member: None,
                status: Status::Requested,
                limits: request.limits,
                requested_at: now,
                expires_at,
                introducer: GroupKey(request.introducer),
                device_card: None,
                extra: Default::default(),
            };
            values.push((
                Store::key(id, host, Side::Requester),
                to_value(record).unwrap(),
            ));
        }
        let mut node = self
            .read::<NodeTicket>(&node_key)
            .await?
            .unwrap_or_else(|| NodeTicket {
                contact_card: encode_b64url(&card.to_bytes()),
                addresses: vec![],
                extra: Default::default(),
            });
        node.contact_card = encode_b64url(&card.to_bytes());
        // Preserve the supplied preference order while keeping older backup routes.
        for address in addresses.iter().rev() {
            let address = address.to_string();
            node.addresses.retain(|old| old != &address);
            node.addresses.insert(0, address);
        }
        node.addresses.truncate(8);
        values.push((node_key, to_value(node).unwrap()));
        if self.read::<Contact>(&contact_key).await?.is_none() {
            let value = Contact {
                petname: slot,
                identities: vec![],
                nodes: nodes.clone(),
                extra: Default::default(),
            };
            values.push((contact_key, to_value(value).unwrap()));
        }
        if self.read::<AnchorOffer>(&offer_key).await?.is_none() {
            let offer = AnchorOffer {
                contact,
                nodes,
                accepts: Accepts::Anyone,
                limits: request.limits,
                extra: Default::default(),
            };
            values.push((offer_key, to_value(offer).unwrap()));
        }
        self.write_locked(values).await
    }

    /// Never follow arbitrary shared documents as private administrative input.
    /// A moved address cannot replace the authenticated counterparty.
    pub async fn addresses(
        &self,
        record: &Anchorship,
    ) -> Result<Vec<(ContactCard, DnodeAddress)>, Error> {
        let private = self.document().await?;
        let local =
            |r: &DatumReference| r.heads().is_empty() && r.document().resolve(&private) == private;
        let mut refs = record.nodes.clone();
        if let Some(contact) = &record.contact
            && local(contact)
            && contact.key().tag().as_str() == Contact::ID
            && let Some(contact) = self.read::<Contact>(contact.key()).await?
        {
            refs.extend(contact.nodes);
        }
        let mut result = vec![];
        let mut visited = std::collections::BTreeSet::new();
        for r in &refs {
            if !local(r) || r.key().tag().as_str() != NodeTicket::ID || !visited.insert(r.key()) {
                continue;
            }
            let Some(value) = self.read::<NodeTicket>(r.key()).await? else {
                continue;
            };
            let Ok(bytes) = decode_b64url(&value.contact_card) else {
                continue;
            };
            let Ok(card) = ContactCard::from_bytes(&bytes) else {
                continue;
            };
            if card.id().to_bytes() == record.counterparty.0 {
                result.extend(
                    value
                        .addresses
                        .into_iter()
                        .filter_map(|s| s.parse().ok())
                        .map(|a| (card.clone(), a)),
                );
            }
        }
        Ok(result)
    }

    /// Compare with the current signed value after every remote await. An old
    /// reply cannot reopen an ended agreement or substitute a second proxy.
    /// Bind the offered group and device with the host's reservation deadline (Unix ms).
    pub async fn advance(
        &self,
        id: [u8; 16],
        before: &Anchorship,
        status: Status,
        offer: Option<(&crate::keyline_drawers::host::Admission, i64)>,
    ) -> Result<(), Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        if before.side != Side::Requester
            || !matches!(
                (&before.status, &status),
                (
                    Status::Requested,
                    Status::Requested | Status::Active | Status::Ended
                ) | (Status::Active, Status::Ended)
            )
            || (status == Status::Requested) != offer.is_some()
            || self
                .get(id, before.counterparty.0, Side::Requester)
                .await?
                .as_ref()
                != Some(before)
        {
            return Err(Error::Conflict);
        }
        let mut after = before.clone();
        after.status = status;
        if let Some((admission, deadline_ms)) = offer {
            let deadline = Timestamp::from_millisecond(deadline_ms).map_err(|_| Error::Terms)?;
            let member = admission.group;
            let card = &admission.card;
            let proxy = Identifier::from_bytes(member.0).map_err(|_| Error::Terms)?;
            let drawer = self.requester_drawer(before).await?;
            let realm = drawer.acting();
            if before.member.is_some()
                || realm.device.to_bytes() != before.introducer.0
                || before.expires_at.min(deadline) <= Timestamp::now()
            {
                return Err(Error::Standing);
            }
            // Fence the proof import as well as the binding. A withdrawal can
            // win during the RPC; only a current offer may change either graph.
            let hive = drawer.hive();
            for who in [realm.device, realm.steward] {
                hive.welcome_keyhive_events(who, proxy, card.id().into(), &admission.proof)
                    .await
                    .map_err(|e| Error::Identity(e.to_string()))?;
            }
            if hive.agent_access_on(card.id().into(), proxy).await != Some(Power::Edit) {
                return Err(Error::Standing);
            }
            after.member = Some(member);
            after.device_card = Some(encode_b64url(&card.to_bytes()));
            after
                .extra
                .insert(RESERVATION_DEADLINE.into(), deadline.to_string().into());
        }
        if after.status == Status::Active && after.member.is_none() {
            return Err(Error::Conflict);
        }
        self.write_locked(vec![(
            Self::key(id, before.counterparty.0, Side::Requester),
            to_value(after).unwrap(),
        )])
        .await
    }

    pub fn forget_request(&self, host: [u8; 32], id: [u8; 16]) {
        self.drawers
            .anchor_demands
            .replace(Self::key(id, host, Side::Requester).to_string(), None);
    }

    pub fn reservation_deadline(record: &Anchorship) -> Option<Timestamp> {
        record
            .extra
            .get(RESERVATION_DEADLINE)?
            .as_str()?
            .parse()
            .ok()
    }

    /// Establish the restricted grant once. On every later hint check it is
    /// still live before projecting a realm-device dial reason.
    pub async fn place_request(
        &self,
        id: [u8; 16],
        record: &Anchorship,
        addresses: Vec<DnodeAddress>,
    ) -> Result<Identifier, Error> {
        let _writer = self.drawers.agreement_writer.acquire().await.unwrap();
        let host = record.counterparty.0;
        if self.get(id, host, Side::Requester).await?.as_ref() != Some(record)
            || record.expires_at <= Timestamp::now()
            || !matches!(record.status, Status::Requested | Status::Active)
        {
            return Err(Error::Conflict);
        }
        let proxy = Identifier::from_bytes(record.member.ok_or(Error::Terms)?.0)
            .map_err(|_| Error::Terms)?;
        let bytes = decode_b64url(record.device_card.as_deref().ok_or(Error::Terms)?)
            .map_err(|_| Error::Terms)?;
        let card = ContactCard::from_bytes(&bytes).map_err(|_| Error::Terms)?;
        let drawer = self.requester_drawer(record).await?;
        let hive = drawer.hive();
        // Refuse an unverifiable directory before granting a new seat.
        if drawer.sensitive_meta_doc().is_none()
            || drawer.acting().device.to_bytes() != record.introducer.0
            || hive.agent_access_on(card.id().into(), proxy).await != Some(Power::Edit)
        {
            return Err(Error::Standing);
        }
        let role = drawer
            .role_node(RoleKind::Relays)
            .map_err(|_| Error::Standing)?;
        let role = Identifier::from_bytes(role.0).map_err(|_| Error::Terms)?;
        let standing = async || {
            hive.agent_access_on(proxy, role).await == Some(Power::Read)
                && hive.delegations_about(&[role]).await[&role]
                    .iter()
                    .any(|edge| {
                        edge.audience == proxy
                            && edge.power == Power::Read
                            && edge.conveys == Some(Power::Read)
                    })
        };
        // A previous attempt or another sponsor may already have established the
        // seat. Only creating it needs a live reservation and owner authority.
        if !standing().await {
            let deadline = Self::reservation_deadline(record).ok_or(Error::Standing)?;
            if record.status != Status::Requested
                || deadline.min(record.expires_at) <= Timestamp::now()
            {
                return Err(Error::Standing);
            }
            // add_relay checks for revoked seats against the version it commits.
            drawer.add_relay(proxy).await.map_err(|error| match error {
                crate::keyline_drawers::members::DrawerError::Denied { .. } => Error::Standing,
                other => Error::Host(Box::new(other.into())),
            })?;
        }
        let device = card.id().into();
        super::identity::verify_relay(&drawer, proxy, device, None).await?;
        let id = Self::key(id, host, Side::Requester).to_string();
        self.drawers.anchor_demands.replace(
            id.clone(),
            Some(Demand {
                discover_devices: false,
                id,
                local: record.introducer,
                contact: DialContact {
                    addresses,
                    card: bytes,
                },
                expires_at: Some(record.expires_at),
            }),
        );
        Ok(device)
    }
}
