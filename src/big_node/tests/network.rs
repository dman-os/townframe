//! Joins two e2e nodes through their peers attachments (`big_node::peers`), the way an embedder
//! would: the dialer holds the listener's node ticket, and the listener, which is only dialed, is
//! introduced to the dialer's contact card so it can run a keyhive round back.

use big_node_core::peers::PeersConfig;
use keyhive_crypto::identifier::Identifier;

use super::*;

/// The network attachment of an e2e node: loopback only and no dial list, so nodes meet only when
/// a test links them. The node binds `port` for as long as its directory exists, so an address a
/// peer stored before a restart still names it after one.
pub(crate) fn peers(port: u16) -> Option<PeersConfig> {
    Some(PeersConfig {
        loopback_only: true,
        listen_port: Some(port),
        ..Default::default()
    })
}

/// A port no node of this process holds yet, for a cluster to number its nodes' ports from.
pub(crate) fn free_port() -> u16 {
    let probe = std::net::UdpSocket::bind((std::net::Ipv4Addr::LOCALHOST, 0)).unwrap();
    probe.local_addr().unwrap().port()
}

/// Joins `dialer` to `listener`: both hold the other's contact card and have registered the
/// connection when it returns.
pub(crate) async fn link(dialer: &BigNode, listener: &BigNode) {
    let dialer_peers = dialer
        .core
        .peers
        .as_ref()
        .expect("the dialer has a peers attachment");
    let listener_peers = listener
        .core
        .peers
        .as_ref()
        .expect("the listener has a peers attachment");
    let dialer_key = Identifier::from(dialer.core.contact_card().await.id());
    let listener_key = Identifier::from(listener.core.contact_card().await.id());
    // A connection the listener still holds for a dialer that went away is replaced only once its
    // end is seen; dialing before that would be answered by the stale one.
    listener_peers.wait_disconnected(&dialer_key).await;
    listener_peers
        .introduce(dialer.core.contact_card().await)
        .await
        .unwrap();
    let mut events = listener_peers.subscribe();
    let connected = dialer_peers
        .connect(listener_peers.node_ticket())
        .await
        .unwrap();
    assert_eq!(connected, listener_key);
    if !listener_peers
        .connected()
        .await
        .unwrap()
        .contains(&dialer_key)
    {
        loop {
            if let big_node_core::peers::PeersEvent::Connected { peer, .. } =
                events.recv().await.unwrap()
                && peer == dialer_key
            {
                break;
            }
        }
    }
}
