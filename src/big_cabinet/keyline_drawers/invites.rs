//! Keyhive-native drawer invites (ADR 077): issuing shareable invite links through isolated
//! throwaway invite drawers and ushers, opening links with transient reader unserve, submitting
//! per-invitee bid drawers with fresh unbound target proxies (`G''`), and reviewing/admitting bids
//! in `ManagerMeta`.

mod doc_ops;
mod manage;
#[cfg(test)]
mod tests;
mod usher;

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DocKind;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::IssueInvite;
use big_cabinet_core::drawer::service::IssuedInvite;
use big_cabinet_core::drawer::service::OpenedInvite;
use big_cabinet_core::drawer::service::SubmitInviteBid;
use big_cabinet_core::drawer::service::SubmittedInviteBid;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::invite::Invite;
use big_cabinet_core::invite::InviteBid;
use big_cabinet_core::invite::InviteDocStatus;
use big_cabinet_core::invite::InviteKind;
use big_cabinet_core::invite::InviteLink;
use big_cabinet_core::invite::InviteLinkV1;
use big_cabinet_core::invite::InviteRecord;
use big_cabinet_core::invite::InviteRecordStatus;
use big_cabinet_core::invite::KnownInviteKind;
use big_cabinet_core::invite::SecretBytes;
use big_cabinet_core::invite::decode_b64url;
use big_cabinet_core::invite::decode_b64url_32;
use big_cabinet_core::invite::drawer_invite_commitment;
use big_cabinet_core::invite::encode_b64url;
use big_hive::PrekeyBundle;
use big_hive::Principal;
use big_hive::Subject;
use jiff::Timestamp;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use rand08::RngCore;

use self::doc_ops::edit_hydrated;
use self::doc_ops::read_datum;
use self::doc_ops::read_hydrated;
use self::doc_ops::stage_datum;
use self::doc_ops::write_datum;
use super::descriptor_doc;
use super::found::NewDrawer;
use super::found::Reserved;
use super::found::found_drawer;
use super::found::found_proxy_keys;
use super::found::key;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::members::OpenDrawer;
use super::realm::Realm;
use crate::hive::Founding;

pub type InviteFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Transport adapter for dialing `dnode:` addresses as a specific local individual and reporting
/// this node's reachable `dnode:` addresses.
pub trait InviteNetwork: Send + Sync {
    /// Reachable `dnode:` addresses peers can dial to reach this node's endpoint.
    fn local_addresses(&self) -> Vec<DnodeAddress>;

    /// Dial the first reachable address in `addresses` as `local` against `peer_card`.
    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>>;
}

/// Offline / in-memory network adapter used by unit tests that connect hives directly in memory.
pub struct NoopInviteNetwork;

impl InviteNetwork for NoopInviteNetwork {
    fn local_addresses(&self) -> Vec<DnodeAddress> {
        vec![
            "dnode:https:in-memory.local"
                .parse()
                .expect("static dnode address is valid"),
        ]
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
    #[error("the invite has reached its maximum number of admissions")]
    Exhausted,
    #[error("the invite bid has already been decided")]
    DuplicateBid,
    #[error("the bid realm {0:?} roots more than one document")]
    AmbiguousBid(DrawerId),
    #[error("invite operation failed: {0}")]
    Failed(String),
}

impl KeylineDrawers {
    /// Issue a shareable drawer invite link backed by a fresh throwaway invite drawer and isolated
    /// invite usher, storing manager custody bundles in `ManagerMeta`.
    pub async fn issue_invite(&self, params: IssueInvite) -> Result<IssuedInvite, HostError> {
        let open = self.get(params.drawer.clone()).await?;
        open.require_manager().await?;

        let addresses = self.invite_net().local_addresses();
        if addresses.is_empty() {
            return Err(InviteHostError::Failed(
                "this node has no reachable dnode addresses".into(),
            )
            .into());
        }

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
        self.register_steward(owner_steward);
        self.serve_individual(owner_device).await;
        self.serve_individual(usher).await;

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

        let reader_card = reader_bundle.contact_card();
        self.hive()
            .receive_keyhive_contact_card(owner_steward, &reader_card)
            .await
            .map_err(|e| InviteHostError::Failed(format!("reader card: {e}")))?;
        invite_open
            .add_member(Identifier::from(reader_card.id()), MemberLevel::Read)
            .await?;

        let mut nonce = [0u8; 32];
        rand08::rngs::OsRng.fill_bytes(&mut nonce);
        let commitment = drawer_invite_commitment(params.drawer.drawer, &nonce);
        let usher_card_b64 = encode_b64url(&usher_bundle.contact_card().to_bytes());
        let bid_addresses: Vec<String> = addresses.iter().map(ToString::to_string).collect();

        let invite_datum = Invite {
            kind: InviteKind::DrawerInvite,
            status: InviteDocStatus::Open,
            notice: params.notice,
            usher_card: usher_card_b64.clone(),
            inbox_group: None,
            bid_addresses: bid_addresses.clone(),
            bid_node_card: usher_card_b64.clone(),
            expires_at: params.expires_at,
            nonce: encode_b64url(&nonce),
            invite_commitment: encode_b64url(&commitment),
            extra: Default::default(),
        };
        let history = stage_datum("main", &invite_datum).map_err(InviteHostError::Failed)?;
        let invite_document = Founding::new()
            .rooted(vec![(
                Principal::Id(
                    Identifier::from_bytes(founded.reference.drawer.node().0)
                        .expect("invite drawer key is valid"),
                ),
                Power::Edit,
            )])
            .with_history(history)
            .found(self.hive(), owner_device)
            .await?;
        invite_open.attest(invite_document).await?;
        let invite_doc = crate::hive::doc_id(invite_document);

        let record = InviteRecord {
            invite_drawer: founded.reference.drawer.node(),
            invite_descriptor: founded.reference.descriptor.clone(),
            invite_doc: invite_doc.clone(),
            kind: InviteKind::DrawerInvite,
            grant_role: params.grant_role.into(),
            status: InviteRecordStatus::Open,
            created_by: open.acting().group,
            created_at: Timestamp::now(),
            expires_at: params.expires_at,
            max_admissions: params.max_admissions,
            nonce: encode_b64url(&nonce),
            invite_commitment: encode_b64url(&commitment),
            usher_bundle: encode_b64url(usher_bundle.to_bytes().as_slice()),
            owner_group: owner_realm.group,
            owner_steward_bundle: encode_b64url(owner_steward_bundle.to_bytes().as_slice()),
            owner_device_bundle: encode_b64url(owner_device_bundle.to_bytes().as_slice()),
            reader_id: GroupKey(Identifier::from(reader_card.id()).to_bytes()),
            bid_addresses,
            bid_node_card: usher_card_b64,
            extra: Default::default(),
        };
        let slot = founded.reference.drawer.to_string();
        edit_hydrated(
            self.hive(),
            open.manager_meta_doc(),
            open.acting().device,
            move |tx| write_datum(tx, &slot, &record),
        )
        .await?;

        let expires_at_ms = params
            .expires_at
            .and_then(|ts| u64::try_from(ts.as_millisecond()).ok());
        let link = InviteLink::V1(InviteLinkV1 {
            kind: KnownInviteKind::DrawerInvite.link_kind().to_owned(),
            invite_drawer: founded.reference.clone(),
            invite_doc: invite_doc.clone(),
            reader_bundle: SecretBytes::from(reader_bundle.to_bytes().as_slice()),
            addresses,
            node_card: owner_device_bundle.contact_card().to_bytes(),
            expires_at_ms,
        });
        let invite_link = link.encode_bare();
        let invite_url = params.base_url.as_deref().map(|base| link.encode_url(base));

        Ok(IssuedInvite {
            invite_drawer: founded.reference,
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
        let node_card = ContactCard::from_bytes(&v1.node_card)
            .map_err(|e| InviteHostError::InvalidLink(e.to_string()))?;

        let reader_id = self
            .realms()
            .import_invite_individual(self.hive(), &reader_bundle, true, true)
            .await?;
        self.serve_individual(reader_id).await;

        let outcome = async {
            let desc_doc = crate::hive::document_id(&v1.invite_drawer.descriptor)
                .map_err(|_| InviteHostError::InvalidLink("invalid descriptor doc id".into()))?;
            let content_doc = crate::hive::document_id(&v1.invite_doc)
                .map_err(|_| InviteHostError::InvalidLink("invalid invite doc id".into()))?;
            let _desc_interest = self
                .hive()
                .interest(reader_id, Subject::Document(desc_doc))
                .await
                .map_err(|_| InviteHostError::Failed("hive is draining".into()))?;
            let _doc_interest = self
                .hive()
                .interest(reader_id, Subject::Document(content_doc))
                .await
                .map_err(|_| InviteHostError::Failed("hive is draining".into()))?;

            let mut moves = self.hive().moves();
            if read_hydrated(self.hive(), &v1.invite_doc, |doc| {
                read_datum::<Invite>(doc, "main")
            })
            .await?
            .flatten()
            .is_none()
            {
                self.hive()
                    .receive_keyhive_contact_card(reader_id, &node_card)
                    .await
                    .map_err(|e| InviteHostError::Failed(format!("invite node card: {e}")))?;
                let local_key = GroupKey(Identifier::from(reader_id).to_bytes());
                self.invite_net()
                    .connect_individual(&v1.addresses, local_key, &v1.node_card)
                    .await
                    .map_err(InviteHostError::Failed)?;
            }

            let invite = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    if let Some(Some(invite)) = read_hydrated(self.hive(), &v1.invite_doc, |doc| {
                        read_datum::<Invite>(doc, "main")
                    })
                    .await?
                    {
                        return Ok::<Invite, HostError>(invite);
                    }
                    moves.changed().await.map_err(|_| {
                        InviteHostError::Failed("hive stopped while opening invite".into())
                    })?;
                }
            })
            .await
            .map_err(|_| {
                HostError::from(InviteHostError::Failed(
                    "timed out syncing invite document".into(),
                ))
            })??;

            Ok::<OpenedInvite, HostError>(OpenedInvite {
                invite_drawer: v1.invite_drawer,
                invite_doc: v1.invite_doc,
                invite,
            })
        }
        .await;

        let unregistered = self
            .realms()
            .set_invite_individual_served(reader_id, false)
            .await;
        self.unserve_individual(reader_id).await;
        unregistered?;
        outcome
    }

    /// Found an isolated per-invitee bid drawer and fresh unbound target proxy `G''`, grant `Read`
    /// on the bid drawer to the invite usher, and publish the `InviteBid`.
    pub async fn submit_invite_bid(
        &self,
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
        let nonce = decode_b64url_32(&opened.invite.nonce)
            .map_err(|e| InviteHostError::InvalidLink(format!("invite nonce: {e}")))?;
        let commitment = decode_b64url_32(&opened.invite.invite_commitment)
            .map_err(|e| InviteHostError::InvalidLink(format!("invite commitment: {e}")))?;
        let usher_card_bytes = decode_b64url(&opened.invite.usher_card)
            .map_err(|e| InviteHostError::InvalidLink(format!("usher card: {e}")))?;
        let usher_card = ContactCard::from_bytes(&usher_card_bytes)
            .map_err(|e| InviteHostError::InvalidLink(format!("usher card decode: {e}")))?;
        let bid_node_card_bytes = decode_b64url(&opened.invite.bid_node_card)
            .map_err(|e| InviteHostError::InvalidLink(format!("bid node card: {e}")))?;
        let bid_addresses: Vec<DnodeAddress> = opened
            .invite
            .bid_addresses
            .iter()
            .map(|raw| raw.parse())
            .collect::<Result<_, _>>()
            .map_err(|e| InviteHostError::InvalidLink(format!("bid address: {e}")))?;

        let bid_steward = self
            .realms()
            .mint_invite_individual(self.hive(), false)
            .await?;
        let bid_device = self
            .realms()
            .mint_invite_individual(self.hive(), true)
            .await?;
        self.register_steward(bid_steward);
        self.serve_individual(bid_device).await;

        let bid_reserved = Reserved::new(self.hive());
        let bid_founder = Realm {
            drawer: bid_reserved.drawer(),
            group: bid_reserved.proxy(),
            steward: bid_steward,
            device: bid_device,
        };
        let founded_bid = found_drawer(
            self.hive(),
            bid_reserved,
            &bid_founder,
            NewDrawer {
                realm_default: false,
                accepts: vec![DocKind::Owned],
            },
            descriptor_doc::stage,
        )
        .await?;
        let bid_open =
            OpenDrawer::open(self.hive(), bid_founder, founded_bid.reference.clone()).await?;
        self.hive()
            .receive_keyhive_contact_card(bid_steward, &usher_card)
            .await
            .map_err(|e| InviteHostError::Failed(format!("usher card ingest: {e}")))?;
        bid_open
            .add_member(Identifier::from(usher_card.id()), MemberLevel::Read)
            .await?;

        let proxy_reservation = self.hive().reserve_group();
        let offered_group = key(proxy_reservation.id());
        let bid_doc_reservation = self.hive().reserve_doc();
        let bid_doc = crate::hive::doc_id(bid_doc_reservation.id());

        let unbound = self
            .realms()
            .mint_unbound(
                offered_group,
                opened.invite_drawer.drawer,
                founded_bid.reference.drawer,
                &bid_doc,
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
        let invitee_addresses: Vec<String> = self
            .invite_net()
            .local_addresses()
            .into_iter()
            .map(|a| a.to_string())
            .collect();

        let bid_datum = InviteBid {
            kind: InviteKind::DrawerInvite,
            offered_group,
            device_card: encode_b64url(&device_card.to_bytes()),
            proof: proof.iter().map(|ev| encode_b64url(ev)).collect(),
            invitee_addresses,
            display_name: params.display_name,
            did_claim: params.did_claim,
            did_proof: params.did_proof,
            extra: Default::default(),
        };
        let bid_history = stage_datum("main", &bid_datum).map_err(InviteHostError::Failed)?;
        let bid_document = Founding::new()
            .rooted(vec![(
                Principal::Id(
                    Identifier::from_bytes(founded_bid.reference.drawer.node().0)
                        .expect("bid drawer key is valid"),
                ),
                Power::Edit,
            )])
            .with_history(bid_history)
            .reserved(&bid_doc_reservation)
            .found(self.hive(), bid_device)
            .await?;
        bid_open.attest(bid_document).await?;

        let local_bid_key = GroupKey(Identifier::from(bid_device).to_bytes());
        self.invite_net()
            .connect_individual(&bid_addresses, local_bid_key, &bid_node_card_bytes)
            .await
            .map_err(InviteHostError::Failed)?;

        Ok(SubmittedInviteBid {
            invite_drawer: opened.invite_drawer,
            invite_realm: founded_bid.reference,
            bid_doc,
            offered_group,
        })
    }
}
