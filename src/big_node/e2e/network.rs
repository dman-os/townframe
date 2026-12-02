//! Joins two e2e nodes through their peers attachments (`big_node::peers`), the way an embedder
//! would: the dialer holds the listener's node ticket, and the listener, which is only dialed, is
//! introduced to the dialer's contact card so it can run a keyhive round back.

use super::*;
use crate::peers::PeersConfig;
use keyhive_crypto::identifier::Identifier;

/// The network attachment of an e2e node: loopback only and no dial list, so nodes meet only when
/// a test links them.
pub(crate) fn peers() -> Option<PeersConfig> {
    Some(PeersConfig {
        loopback_only: true,
        ..Default::default()
    })
}

/// A connection `dialer` opened to `listener`. Both nodes hold the other's contact card and have
/// registered the connection when [`link`] returns.
pub(crate) struct Link {
    pub dialer: Identifier,
    pub listener: Identifier,
}

pub(crate) async fn link(dialer: &BigNode, listener: &BigNode) -> Link {
    let dialer_peers = dialer
        .peers
        .as_ref()
        .expect("the dialer has a peers attachment");
    let listener_peers = listener
        .peers
        .as_ref()
        .expect("the listener has a peers attachment");
    let dialer_key = Identifier::from(dialer.contact_card().await.id());
    let listener_key = Identifier::from(listener.contact_card().await.id());
    // A connection the listener still holds for a dialer that went away is replaced only once its
    // end is seen; dialing before that would be answered by the stale one.
    listener_peers.wait_disconnected(&dialer_key).await;
    listener_peers
        .introduce(dialer.contact_card().await)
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
            if let crate::peers::PeersEvent::Connected { peer, .. } = events.recv().await.unwrap()
                && peer == dialer_key
            {
                break;
            }
        }
    }
    Link {
        dialer: dialer_key,
        listener: listener_key,
    }
}
