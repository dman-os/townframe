//! [`InviteNetwork`] backed by the node's [`Peers`] attachment (ADR 077).

use std::sync::Arc;
use std::sync::OnceLock;

use big_cabinet::keyline_drawers::invites::InviteFuture;
use big_cabinet::keyline_drawers::invites::InviteNetwork;
use big_cabinet_core::dnode::DnodeAddress;
use big_cabinet_core::drawer::GroupKey;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::individual::id::IndividualId;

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
    fn local_addresses(&self) -> Vec<DnodeAddress> {
        let Some(peers) = self.peers.get() else {
            return Vec::new();
        };
        let ticket = iroh_tickets::endpoint::EndpointTicket::from(peers.addr()).to_string();
        vec![
            DnodeAddress::iroh(ticket).expect("an iroh endpoint ticket formats as printable ASCII"),
        ]
    }

    fn connect_individual<'a>(
        &'a self,
        addresses: &'a [DnodeAddress],
        local: GroupKey,
        peer_card: &'a [u8],
    ) -> InviteFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let Some(peers) = self.peers.get() else {
                return Err("the node has no peers attachment".to_owned());
            };
            let verifying = ed25519_dalek::VerifyingKey::from_bytes(&local.0)
                .map_err(|error| format!("invalid local individual key: {error}"))?;
            let local = IndividualId::try_from(verifying)
                .map_err(|error| format!("invalid local individual id: {error}"))?;
            let card = ContactCard::from_bytes(peer_card)
                .map_err(|error| format!("invalid peer contact card: {error}"))?;
            let mut last_error: Option<String> = None;
            for address in addresses {
                match address {
                    DnodeAddress::Iroh(ticket) => {
                        let parsed = match ticket.parse::<iroh_tickets::endpoint::EndpointTicket>()
                        {
                            Ok(parsed) => parsed,
                            Err(error) => {
                                last_error = Some(format!("invalid iroh endpoint ticket: {error}"));
                                continue;
                            }
                        };
                        match peers
                            .connect_realm(parsed.endpoint_addr().clone(), local, card.clone())
                            .await
                        {
                            Ok(_) => {
                                // The session the invite needed is the session the realm keeps:
                                // recording it here is what lets a restart reopen it without the
                                // invite, and a lost standing forgets it (RealmServing::forgotten).
                                peers
                                    .remember_realm_dial(
                                        parsed.endpoint_addr().clone(),
                                        local,
                                        card,
                                    )
                                    .await
                                    .map_err(|error| {
                                        format!("recording the realm dial failed: {error:#}")
                                    })?;
                                return Ok(());
                            }
                            Err(error) => {
                                last_error = Some(format!("iroh dial failed: {error:#}"));
                            }
                        }
                    }
                }
            }
            Err(last_error.unwrap_or_else(|| "invite carries no dialable dnode address".to_owned()))
        })
    }
}
