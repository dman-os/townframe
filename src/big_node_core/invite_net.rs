//! [`InviteNetwork`] backed by the node's [`Peers`] attachment (ADR 077).

use std::sync::Arc;
use std::sync::OnceLock;

use big_cabinet::keyline_drawers::invites::InviteFuture;
use big_cabinet::keyline_drawers::invites::InviteNetwork;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::invite::encode_b64url;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;

use crate::peers::NodeTicket;
use crate::peers::Peers;

#[derive(Default)]
pub(crate) struct PeersInviteNetwork {
    peers: OnceLock<Peers>,
}

impl PeersInviteNetwork {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn attach(&self, peers: Peers) {
        assert!(
            self.peers.set(peers).is_ok(),
            "the peers service attaches once"
        );
    }
}

impl InviteNetwork for PeersInviteNetwork {
    fn local_addresses(&self) -> InviteFuture<'_, Vec<DnodeAddress>> {
        Box::pin(async move {
            let Some(peers) = self.peers.get() else {
                return Vec::new();
            };
            let Some(addr) = peers.reachable_addr().await else {
                return Vec::new();
            };
            let ticket = iroh_tickets::endpoint::EndpointTicket::from(addr).to_string();
            vec![
                DnodeAddress::iroh(ticket)
                    .expect("an iroh endpoint ticket formats as printable ASCII"),
            ]
        })
    }

    fn default_host(&self) -> Option<big_cabinet_core::anchoring::NodeTicket> {
        let mother = &self.peers.get()?.default_mother()?.ticket;
        Some(big_cabinet_core::anchoring::NodeTicket {
            contact_card: encode_b64url(&mother.card.to_bytes()),
            addresses: vec![mother.dnode_address().to_string()],
            extra: Default::default(),
        })
    }

    fn keeps_owned_drawers(&self) -> bool {
        self.peers
            .get()
            .and_then(Peers::default_mother)
            .is_some_and(|mother| mother.auto_anchor)
    }

    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async move { self.connect(addresses, local, peer_card).await.map(|_| ()) })
    }

    fn review<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let routes = &addresses[..addresses.len().min(8)];
            let (peers, local, host) = self.connect(routes, local, peer_card).await?;
            let cards = peers
                .discover_hosted_devices(&host, local, crate::anchoring::ANSWER_WAIT)
                .await
                .map_err(|error| format!("hosted discovery failed: {error:#}"))?;
            if cards.is_empty() {
                return Err("no hosted device available".into());
            }
            // One dial at a time within this Dialer slot, only at the endpoint
            // we just authenticated. A stale device must not starve later ones.
            let mut result = Ok(());
            for card in cards {
                if let Err(error) = peers.connect_realm(host.addr.clone(), local, card).await {
                    result = Err(format!("hosted device dial failed: {error:#}"));
                }
            }
            result
        })
    }

    fn session_ended<'a>(&'a self, local: GroupKey, peer_card: &'a [u8]) -> InviteFuture<'a, ()> {
        Box::pin(async move {
            let peers = self.peers.get().expect("a session needs an attachment");
            let peer = ContactCard::from_bytes(peer_card)
                .expect("the card was dialed")
                .id();
            let ours = Identifier::from_bytes(local.0).expect("the key was dialed as");
            // An error means the peers service stopped, which ends every session it held.
            peers
                .live_pairs()
                .wait_for(|pairs| !pairs.contains_key(&(ours, peer.into())))
                .await
                .map(drop)
                .unwrap_or_default();
        })
    }
}

impl PeersInviteNetwork {
    async fn connect(
        &self,
        addresses: &[DnodeAddress],
        local: GroupKey,
        peer_card: &[u8],
    ) -> Result<(&Peers, IndividualId, NodeTicket), String> {
        let Some(peers) = self.peers.get() else {
            return Err("the node has no peers attachment".to_owned());
        };
        let verifying = ed25519_dalek::VerifyingKey::from_bytes(&local.0)
            .map_err(|error| format!("invalid local individual key: {error}"))?;
        let local = IndividualId::try_from(verifying)
            .map_err(|error| format!("invalid local individual id: {error}"))?;
        let card = ContactCard::from_bytes(peer_card)
            .map_err(|error| format!("invalid peer contact card: {error}"))?;
        tracing::debug!(%local, "dialing for a drawer");
        let mut last_error = None;
        for DnodeAddress::Iroh(ticket) in addresses {
            let parsed = match ticket.parse::<iroh_tickets::endpoint::EndpointTicket>() {
                Ok(parsed) => parsed,
                Err(error) => {
                    last_error = Some(format!("invalid iroh endpoint ticket: {error}"));
                    continue;
                }
            };
            let addr = parsed.endpoint_addr().clone();
            match peers.connect_realm(addr.clone(), local, card.clone()).await {
                Ok(_) => return Ok((peers, local, NodeTicket { addr, card })),
                Err(error) => last_error = Some(format!("iroh dial failed: {error:#}")),
            }
        }
        Err(last_error.unwrap_or_else(|| "invite carries no dialable dnode address".to_owned()))
    }
}
