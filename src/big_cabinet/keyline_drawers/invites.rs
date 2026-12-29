//! Keyhive-native drawer invites (ADR 077): issuing shareable invite links through single-purpose
//! invite drawers and ushers, opening links with transient reader unserve, submitting
//! per-invitee bid drawers with fresh unbound target proxies (`G''`), and reviewing/admitting bids
//! in `ManagerMeta`.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::DatumKey;
use big_cabinet_core::anchoring::AnchorOffer;
use big_cabinet_core::anchoring::NodeTicket;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedBidState;
use big_cabinet_core::drawer::service::SubmittedBidView;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::invite::Invite;
use big_cabinet_core::invite::InviteAdmission;
use big_cabinet_core::invite::InviteBid;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteKind;
use big_cabinet_core::invite::InviteLink;
use big_cabinet_core::invite::InviteLinkV1;
use big_cabinet_core::invite::InviteNotice;
use big_cabinet_core::invite::InviteNoticeTier;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteAdmissionStatus;
use big_cabinet_core::invite::KnownInviteKind;
use big_cabinet_core::invite::KnownInviteRecordStatus;
use big_cabinet_core::invite::SecretBytes;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::decode_b64url_32;
use big_cabinet_core::invite::drawer_invite_commitment;
use big_cabinet_core::invite::encode_b64url;
use big_cabinet_core::profile::IdentityScope;
use big_hive::PrekeyBundle;
use big_hive::Principal;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use rand08::RngCore;

use super::descriptor_doc;
use super::dialer::Contact;
use super::dialer::Demand;
use super::found::NewDrawer;
use super::found::Reserved;
use super::found::found_drawer;
use super::found::found_proxy_keys;
use super::found::key;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::members::DrawerError;
use super::members::OpenDrawer;
use super::realm::BidOutcome;
use super::realm::Realm;
use super::shared_reader::FetchError;
use super::shared_reader::SharedDoc;
use crate::hive::Founding;

pub(super) mod doc_ops;
use self::doc_ops::edit_hydrated;
use self::doc_ops::read_all_datums;
use self::doc_ops::read_datum;
use self::doc_ops::read_hydrated;
use self::doc_ops::stage_datum;
use self::doc_ops::write_datum;

pub(super) mod document;
use document::Routes;

mod hosting;
pub(super) use hosting::Collection;
pub(super) use hosting::HOST_WAIT;
use hosting::failed;

mod manage;
#[cfg(test)]
pub(super) mod tests;
mod usher;

pub type InviteFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport adapter for dialing `dnode:` addresses as a specific local individual and reporting
/// this node's reachable `dnode:` addresses.
pub trait InviteNetwork: Send + Sync {
    /// The `dnode:` addresses peers can dial to reach this node's endpoint. They are written into
    /// invites and bids that are dialed later, so this may wait briefly for the transport to learn
    /// them, and answers none when the node cannot be reached now.
    fn local_addresses(&self) -> InviteFuture<'_, Vec<DnodeAddress>>;

    /// The node that hosts an invite, or a presented profile, when nobody named one: this node's
    /// default mother, if it has one.
    fn default_host(&self) -> Option<NodeTicket> {
        None
    }

    /// Whether every drawer this node owns, other than its default one, is given to that mother to
    /// keep. The node does it on its own time, so a new drawer can be shared before it has.
    fn keeps_owned_drawers(&self) -> bool {
        false
    }

    /// Ask the host for the restricted devices available to this identity, then
    /// sync as that same identity. Direct-only transports have no host directory.
    fn review<'a>(
        &'a self,
        _addresses: &'a [DnodeAddress],
        _local: GroupKey,
        _peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async { Err("hosted discovery unavailable".into()) })
    }

    /// Dial the first reachable address in `addresses` as `local` against `peer_card`.
    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>>;

    /// Resolves once `local` has no session with the peer `peer_card` names; at once if it has none
    /// now. A transport that cannot tell never resolves, and its sessions are only checked at the
    /// Dialer's watch interval.
    fn session_ended<'a>(&'a self, _local: GroupKey, _peer_card: &'a [u8]) -> InviteFuture<'a, ()> {
        Box::pin(std::future::pending())
    }
}

/// Offline / in-memory network adapter used by unit tests that connect hives directly in memory.
pub struct NoopInviteNetwork;

impl InviteNetwork for NoopInviteNetwork {
    fn local_addresses(&self) -> InviteFuture<'_, Vec<DnodeAddress>> {
        Box::pin(async {
            vec![
                "dnode:iroh:in-memory.local"
                    .parse()
                    .expect("static dnode address is valid"),
            ]
        })
    }

    fn connect_individual<'a>(
        &'a self,
        _addresses: &'a [DnodeAddress],
        _local: GroupKey,
        _peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InviteHostError {
    #[error("invalid invite link: {0}")]
    InvalidLink(String),
    #[error("invite {0:?} was not found")]
    NotFound(DrawerId),
    #[error("the invite is closed")]
    Closed,
    #[error("the invite has expired")]
    Expired,
    #[error("the invite bid has already been decided")]
    DuplicateBid,
    #[error("the bid realm {0:?} roots more than one document")]
    AmbiguousBid(DrawerId),
    #[error("the mother node did not answer")]
    MotherUnavailable,
    #[error("invite operation failed: {0}")]
    Failed(String),
}

/// Provisional profile documents minted for admitted invites of `offered_group` in one drawer's
/// `ManagerMeta`. Removing the participant retires these direct document grants with the role
/// grant (ADR 086 §3, ADR 085 §7).
pub(super) async fn admitted_profile_docs(
    hive: &std::sync::Arc<crate::hive::Hive>,
    manager_meta: &big_cabinet_core::DocId,
    offered_group: Identifier,
) -> Result<Vec<big_cabinet_core::DocId>, InviteHostError> {
    let admissions = read_hydrated(hive, manager_meta, |doc| {
        read_all_datums::<InviteAdmission>(doc)
    })
    .await
    .map_err(|error| InviteHostError::Failed(format!("manager metadata read: {error}")))?
    .unwrap_or_default();
    let wanted = offered_group.to_bytes();
    Ok(admissions
        .into_iter()
        .filter_map(|(_, admission)| {
            (admission.status.known() == Some(KnownInviteAdmissionStatus::Admitted)
                && admission.offered_group.0 == wanted)
                .then_some(admission.profile_doc)
                .flatten()
        })
        .collect())
}

/// When an agreement made now ends if nobody named a term.
pub(super) fn default_expiry() -> Timestamp {
    Timestamp::now() + super::anchoring::DEFAULT_TERM
}

/// When a hosted invite ends: a host keeps nothing without a term.
fn hosted_until(asked: Option<Timestamp>) -> Result<Timestamp, HostError> {
    let end = asked.unwrap_or_else(default_expiry);
    if end <= Timestamp::now() {
        return Err(failed("a hosted invite needs a future expiry").into());
    }
    Ok(end)
}

impl KeylineDrawers {
    /// [`InviteNetwork::default_host`], as it is dialed.
    pub(super) fn default_host(&self) -> Result<Option<Contact>, HostError> {
        Ok(self
            .invite_net()
            .default_host()
            .as_ref()
            .map(document::contact)
            .transpose()
            .map_err(failed)?)
    }

    /// An invite, bid or profile drawer: a disposable founder and one isolated reader. The drawer
    /// itself may last. An invite can be open for months, and a profile has no end date.
    /// None is a user drawer, even after the host acquires a restricted seat.
    pub(super) async fn found_temporary(
        &self,
        owner_steward: keyhive_core::principal::individual::id::IndividualId,
        owner_device: keyhive_core::principal::individual::id::IndividualId,
        reader_card: &ContactCard,
    ) -> Result<OpenDrawer, HostError> {
        self.register_steward(owner_steward);
        self.serve_individual(owner_device).await;

        let reserved = Reserved::new(self.hive());
        let owner_realm = Realm {
            drawer: reserved.drawer(),
            group: reserved.proxy(),
            steward: owner_steward,
            device: owner_device,
        };
        let founded = found_drawer(
            self.hive(),
            reserved,
            &owner_realm,
            NewDrawer {
                realm_default: false,
                accepts: vec![DocKind::Owned],
            },
            descriptor_doc::stage,
        )
        .await?;
        let invite_open =
            OpenDrawer::open(self.hive(), owner_realm, founded.reference.clone()).await?;

        self.hive()
            .receive_keyhive_contact_card(owner_steward, reader_card)
            .await
            .map_err(|e| InviteHostError::Failed(format!("reader card: {e}")))?;
        invite_open
            .add_member(Identifier::from(reader_card.id()), MemberLevel::Read)
            .await?;

        Ok(invite_open)
    }

    /// `notice` with the drawer's own title, if its issuer stated none and chose to show one. An
    /// invitee has no access to the drawer yet, so the invite carries a copy.
    async fn titled(
        &self,
        mut notice: InviteNotice,
        drawer: DrawerId,
    ) -> Result<InviteNotice, HostError> {
        // An unknown tier may be a more private one, so it shows only what its issuer stated.
        let shows_title = matches!(
            notice.tier,
            InviteNoticeTier::Titled | InviteNoticeTier::Detailed
        );
        if shows_title && notice.title.is_none() {
            notice.title = self.drawer_text(drawer).await?.title;
        }
        Ok(notice)
    }

    async fn publish_temporary(
        self: &Arc<Self>,
        open: &OpenDrawer,
        host: Option<&Contact>,
        local: &[DnodeAddress],
        expiry: Option<Timestamp>,
    ) -> Result<Vec<u8>, HostError> {
        let node_card = if let Some(host) = host {
            let expires = expiry.expect("checked hosted term");
            let key = self
                .host_temporary(*open.acting(), open.reference(), host, expires)
                .await?;
            self.link_card(key, expires).await?
        } else {
            super::anchoring::announce(
                open,
                None,
                local.iter().map(ToString::to_string).collect(),
                // Jiff's MAX includes a fractional second beyond the range of
                // from_millisecond, which is how document dates are hydrated.
                expiry
                    .unwrap_or_else(|| Timestamp::from_second(Timestamp::MAX.as_second()).unwrap()),
            )
            .await
            .map_err(failed)?;
            self.hive()
                .local_keyhive_contact_card(open.acting().device)
                .await
                .to_bytes()
        };
        Ok(node_card)
    }

    /// Issue a shareable drawer invite link backed by a fresh single-purpose invite drawer and isolated
    /// invite usher, storing manager custody bundles in `ManagerMeta`.
    ///
    /// An invite that names no host is hosted by this node's default mother, if it has one, so that
    /// it can be opened and bid on while this node is offline. If the mother does not answer, no
    /// invite is made: one that works only while this node is online would look just the same.
    pub async fn issue_invite(
        self: &Arc<Self>,
        params: IssueInvite,
    ) -> Result<IssuedInvite, HostError> {
        let open = self.open_drawer(params.drawer).await?;
        open.require_manager().await?;
        self.realms().require_shareable(params.drawer).await?;

        let host = match &params.host {
            Some(host) => Some(document::contact(host).map_err(failed)?),
            None => self.default_host()?,
        };
        let expires_at = match host {
            Some(_) => Some(hosted_until(params.expires_at)?),
            None => params.expires_at,
        };
        let notice = self.titled(params.notice, params.drawer).await?;
        let mut collection = self.collection.nodes(params.drawer);
        if collection.is_empty()
            && let Some(expires) = expires_at.filter(|_| host.is_some())
            && self.anchor_due(params.drawer).await?
        {
            collection = self.collection.announced(params.drawer, expires).await?;
        }
        // Only a hosted invite to an anchored drawer never sends anybody here.
        let local = if host.is_some() && !collection.is_empty() {
            Vec::new()
        } else {
            let local = self.invite_net().local_addresses().await;
            if local.is_empty() {
                return Err(failed("no reachable invitation address").into());
            }
            local
        };
        // Nobody else keeps the drawer, so whoever is admitted collects it from this node.
        if collection.is_empty() {
            let card = self
                .hive()
                .local_keyhive_contact_card(open.acting().device)
                .await;
            collection.push(document::node(&card.to_bytes(), &local));
        }
        let addresses = host
            .as_ref()
            .map_or_else(|| local.clone(), |host| host.addresses.clone());
        let owner_steward_bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let owner_device_bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let reader_bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);
        let usher_bundle = PrekeyBundle::mint_single_prekey(&mut rand08::rngs::OsRng);

        let owner_steward = self
            .realms()
            .import_invite_individual(self.hive(), &owner_steward_bundle, true, false)
            .await?;
        let owner_device = self
            .realms()
            .import_invite_individual(self.hive(), &owner_device_bundle, true, true)
            .await?;
        let usher = self
            .realms()
            .import_invite_individual(self.hive(), &usher_bundle, true, true)
            .await?;
        self.serve_individual(usher).await;
        let reader_card = reader_bundle.contact_card();
        let invite_open = self
            .found_temporary(owner_steward, owner_device, &reader_card)
            .await?;
        let owner_realm = *invite_open.acting();
        let reference = invite_open.reference();
        let mut nonce = [0u8; 32];
        rand08::rngs::OsRng.fill_bytes(&mut nonce);
        let commitment = drawer_invite_commitment(params.drawer, &nonce);
        let usher_node = document::node(
            &usher_bundle.contact_card().to_bytes(),
            if host.is_some() { &[] } else { &local },
        );
        let invite_datum = Invite {
            kind: InviteKind::DrawerInvite,
            status: InviteDocStatus::Open,
            notice,
            usher: document::reference::<NodeTicket>("usher"),
            inbox_group: None,
            bid_at: host
                .iter()
                .map(|_| document::reference::<AnchorOffer>("bids"))
                .collect(),
            collect_at: document::collection_refs(&collection),
            expires_at,
            nonce: encode_b64url(&nonce),
            target_commitment: encode_b64url(&commitment),
            extra: Default::default(),
        };
        let history = document::bulletin(&invite_datum, usher_node, host.as_ref(), &collection)
            .map_err(failed)?;
        let invite_document = Founding::new()
            .rooted(vec![(
                Principal::Id(
                    Identifier::from_bytes(reference.drawer.node().0)
                        .expect("invite drawer key is valid"),
                ),
                Power::Edit,
            )])
            .with_history(history)
            .found(self.hive(), owner_device)
            .await?;
        invite_open.attest(invite_document).await?;
        let invite_doc = crate::hive::doc_id(invite_document);

        let node_card = self
            .publish_temporary(&invite_open, host.as_ref(), &local, expires_at)
            .await?;
        let record = InviteRecord {
            invite_drawer: reference.drawer.node(),
            invite_descriptor: reference.descriptor.clone(),
            invite_doc: invite_doc.clone(),
            kind: InviteKind::DrawerInvite,
            grant_role: params.grant_role.into(),
            status: InviteRecordStatus::Open,
            created_by: open.acting().group,
            created_at: Timestamp::now(),
            expires_at,
            nonce: encode_b64url(&nonce),
            target_commitment: encode_b64url(&commitment),
            usher_bundle: encode_b64url(usher_bundle.to_bytes().as_slice()),
            owner_group: owner_realm.group,
            owner_steward_bundle: encode_b64url(owner_steward_bundle.to_bytes().as_slice()),
            owner_device_bundle: encode_b64url(owner_device_bundle.to_bytes().as_slice()),
            reader_id: GroupKey(Identifier::from(reader_card.id()).to_bytes()),
            bootstrap: host
                .as_ref()
                .and_then(|host| self.collection.bootstrap(params.drawer, host, &node_card)),
            extra: Default::default(),
        };
        let slot = reference.drawer.to_string();
        edit_hydrated(
            self.hive(),
            open.manager_meta_doc(),
            open.acting().device,
            move |tx| write_datum(tx, &slot, &record),
        )
        .await?;

        let expires_at_ms = expires_at.and_then(|ts| u64::try_from(ts.as_millisecond()).ok());
        let link = InviteLink::V1(InviteLinkV1 {
            kind: KnownInviteKind::DrawerInvite.link_kind().to_owned(),
            invite_drawer: reference.clone(),
            invite_doc: invite_doc.clone(),
            reader_bundle: SecretBytes::from(reader_bundle.to_bytes().as_slice()),
            addresses,
            node_card,
            expires_at_ms,
        });
        let invite_link = link.encode_bare();
        let invite_url = params.base_url.as_deref().map(|base| link.encode_url(base));

        Ok(IssuedInvite {
            invite_drawer: reference.drawer,
            invite_doc,
            invite_link,
            invite_url,
        })
    }

    /// Decode an invite link, sync its read-only invite document as the shared invite reader, and
    /// immediately unserve/close the transient reader session so later invitees sharing `reader_id`
    /// are not starved by `conns[0]` routing on the serving node.
    pub async fn open_invite(&self, raw_link: &str) -> Result<OpenedInvite, HostError> {
        let InviteLink::V1(v1) =
            InviteLink::parse(raw_link).map_err(|e| InviteHostError::InvalidLink(e.to_string()))?;
        let reader_bundle = PrekeyBundle::from_bytes(v1.reader_bundle.as_slice())
            .map_err(|e| InviteHostError::InvalidLink(e.to_string()))?;
        ContactCard::from_bytes(&v1.node_card)
            .map_err(|e| InviteHostError::InvalidLink(e.to_string()))?;

        for doc in [&v1.invite_drawer.descriptor, &v1.invite_doc] {
            crate::hive::document_id(doc)
                .map_err(|_| InviteHostError::InvalidLink("invalid document id".into()))?;
        }
        SharedDoc {
            reader: &reader_bundle,
            drawer: v1.invite_drawer.drawer,
            descriptor: Some(&v1.invite_drawer.descriptor),
            doc: &v1.invite_doc,
            main: DatumKey::from_text(Invite::ID, "main").expect("the invite key is valid"),
            via: &[Contact {
                card: v1.node_card,
                addresses: v1.addresses,
            }],
            wait: HOST_WAIT,
        }
        .fetch(self)
        .await
        .map_err(|error| match error {
            FetchError::Host(error) => error,
            unreachable @ (FetchError::NoRoute | FetchError::Unreachable(_)) => {
                failed(unreachable).into()
            }
            FetchError::TimedOut => failed("timed out syncing invite document").into(),
        })?;
        let invite = read_hydrated(self.hive(), &v1.invite_doc, |doc| {
            read_datum::<Invite>(doc, "main")
        })
        .await?
        .flatten()
        .ok_or_else(|| failed("missing invitation"))?;
        Ok(OpenedInvite {
            invite_drawer: v1.invite_drawer.drawer,
            invite_doc: v1.invite_doc,
            invite,
        })
    }

    /// Found an isolated per-invitee bid drawer and fresh unbound target proxy `G''`, grant `Read`
    /// on the bid drawer to the invite usher, and publish the `InviteBid`.
    pub async fn submit_invite_bid(
        self: &Arc<Self>,
        params: SubmitInviteBid,
    ) -> Result<SubmittedInviteBid, HostError> {
        let opened = self.open_invite(&params.invite_link).await?;
        if opened.invite.kind.known() != Some(KnownInviteKind::DrawerInvite) {
            return Err(InviteHostError::InvalidLink(format!(
                "unsupported invite kind {}",
                opened.invite.kind.as_str()
            ))
            .into());
        }
        let nonce = decode_b64url_32(&opened.invite.nonce).map_err(failed)?;
        let commitment = decode_b64url_32(&opened.invite.target_commitment).map_err(failed)?;
        let invite = opened.invite;
        let notice = invite.notice.clone();
        let expires_at = invite.expires_at;
        let routes = read_hydrated(self.hive(), &opened.invite_doc, move |doc| {
            Routes::read(doc, &invite)
        })
        .await?
        .ok_or_else(|| failed("missing invitation"))?;
        let usher_card = ContactCard::from_bytes(&routes.usher.card).map_err(failed)?;
        let proxy_reservation = self.hive().reserve_group();
        let offered_group = key(proxy_reservation.id());
        // Before anything is minted for the bid: it can fail, and a retry starts over.
        let presented = if params.present_profile {
            if params.display_name.is_some() || params.identity.is_some() {
                return Err(failed("a bid that presents a profile states no other name").into());
            }
            let scope = IdentityScope::Bid {
                target_commitment: commitment,
                offered_group,
            };
            // The invite's host first: it just answered, and the managers dial it anyway.
            let host = match routes.hosts.first() {
                Some(host) => Some(host.clone()),
                None => self.default_host()?,
            };
            let host = host.map(|host| (host, expires_at.unwrap_or_else(default_expiry)));
            Some(self.present_own_profile(scope, host).await?)
        } else {
            None
        };

        let bid_steward = self
            .realms()
            .mint_invite_individual(self.hive(), false)
            .await?;
        let bid_device = self
            .realms()
            .mint_invite_individual(self.hive(), true)
            .await?;
        let bid_open = self
            .found_temporary(bid_steward, bid_device, &usher_card)
            .await?;
        let bid_founder = *bid_open.acting();
        let reference = bid_open.reference();
        let bid_doc_reservation = self.hive().reserve_doc();
        let bid_doc = crate::hive::doc_id(bid_doc_reservation.id());

        let unbound = self
            .realms()
            .mint_unbound(
                offered_group,
                opened.invite_drawer,
                reference.drawer,
                &bid_doc,
                &opened.invite_doc,
                bid_device,
                expires_at,
                nonce,
                commitment,
            )
            .await?;
        for who in [unbound.steward, unbound.device] {
            self.hive()
                .register_individual(who)
                .await
                .map_err(|_| crate::keyline_drawers::realm::RealmError::Unavailable)?;
        }
        self.register_steward(unbound.steward);
        self.serve_individual(unbound.device).await;
        found_proxy_keys(
            self.hive(),
            proxy_reservation,
            unbound.steward,
            unbound.device,
        )
        .await
        .map_err(HostError::Proxy)?;

        let device_card = self.hive().local_keyhive_contact_card(unbound.device).await;
        let proof = self
            .hive()
            .keyhive_events_of(
                unbound.steward,
                Identifier::from_bytes(offered_group.0).expect("offered group is a key"),
            )
            .await;
        // Hosted bidders collect outbound only.
        let addresses = if routes.hosts.is_empty() {
            self.invite_net().local_addresses().await
        } else {
            vec![]
        };
        let bid_history = document::bid(
            params,
            presented,
            offered_group,
            device_card,
            proof.iter().map(|ev| encode_b64url(ev)).collect(),
            expires_at,
            &addresses,
        )
        .map_err(failed)?;
        // Before the bid exists, so that nobody can answer one that is not on record.
        self.realms().record_submission(&unbound, &notice).await?;
        let bid_document = Founding::new()
            .rooted(vec![(
                Principal::Id(
                    Identifier::from_bytes(reference.drawer.node().0)
                        .expect("bid drawer key is valid"),
                ),
                Power::Edit,
            )])
            .with_history(bid_history)
            .reserved(&bid_doc_reservation)
            .found(self.hive(), bid_device)
            .await?;
        bid_open.attest(bid_document).await?;
        if let Some(host) = routes.hosts.first() {
            let expires = expires_at.expect("validated hosted invite");
            self.host_temporary(bid_founder, reference, host, expires)
                .await?;
        }

        // Submission is an owed demand (ADR 083 §5, ADR 085 §3): the follow driver dials the
        // invite usher under this bid realm device, retrying the same bid from the persisted
        // attempt instead of minting another. Wake it now that the bid document is attested.
        self.dialer_wake.notify_one();

        Ok(SubmittedInviteBid {
            invite_drawer: opened.invite_drawer,
            invite_realm: reference.drawer,
            bid_doc,
            offered_group,
        })
    }
}

impl KeylineDrawers {
    /// The bids this node made, newest first, with what it can know of each.
    pub async fn submitted_bids(&self) -> Result<Vec<SubmittedBidView>, HostError> {
        let mut views = Vec::new();
        for bid in self.realms().submitted_bids().await? {
            let state = match bid.outcome {
                Some(BidOutcome::Joined(drawer)) => SubmittedBidState::Joined { drawer },
                Some(BidOutcome::AlreadyHeld(drawer)) => SubmittedBidState::AlreadyHeld { drawer },
                Some(BidOutcome::Invalid) => SubmittedBidState::Invalid,
                None if bid.expires_at.is_some_and(|end| Timestamp::now() >= end) => {
                    SubmittedBidState::Expired
                }
                None => SubmittedBidState::Waiting,
            };
            views.push(SubmittedBidView {
                offered_group: bid.group,
                invite_drawer: bid.invite_drawer,
                notice: bid.notice,
                submitted_at: bid.submitted_at,
                expires_at: bid.expires_at,
                state,
            });
        }
        Ok(views)
    }

    /// Explicit checks use the same scoped contacts as automatic collection.
    /// A successful dial is not a receipt; only the follower can bind the proxy.
    pub async fn collect_pending_admissions(&self) -> Result<usize, HostError> {
        let mut dialed = 0;
        for attempt in self.realms().unbound_realms().await? {
            let mut error = None;
            for d in demands::pending(self, &attempt, false).await? {
                match self
                    .invite_net()
                    .connect_individual(&d.contact.addresses, d.local, &d.contact.card)
                    .await
                {
                    Ok(()) => {
                        dialed += 1;
                        error = None;
                        break;
                    }
                    Err(e) => error = Some(e),
                }
            }
            if let Some(e) = error {
                return Err(failed(e).into());
            }
        }
        Ok(dialed)
    }
}

mod demands;
pub(super) use demands::invite_demands;
