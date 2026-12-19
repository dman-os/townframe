//! [`Connection`], what a node's [`connect`](super::ServingNode::connect) and
//! [`accept`](super::ServingNode::accept) make, and the end signal it carries ([`Ended`]).

use keyhive_crypto::identifier::Identifier;
use tokio::sync::watch;

use crate::keyhive_boundary::SessionId;

/// One connection of a node to a peer: what [`ServingNode::connect`](super::ServingNode::connect)
/// and [`accept`](super::ServingNode::accept) make, and what
/// [`ServingNode::close_connection`](super::ServingNode::close_connection) closes. A peer may have
/// several at once (a reconnect that lands before the old one is torn down): the newest is the one
/// the node speaks over, and each ends on its own.
///
/// It is also the hive's word on whether the connection's **session** still stands, which the
/// transport's own end does not tell: subduction can drop a session while its transport stays up
/// ([`Ended::SessionDropped`]). [`ended`](Self::ended) resolves when the session is over for any
/// reason and [`is_closed`](Self::is_closed) asks without waiting. Clones watch the same
/// connection, and two connections are equal when they are the same one (ids are unique across
/// the hive), which is how a caller holding the current connection of a peer tells the late end
/// of a replaced one from its own.
#[derive(Debug, Clone)]
pub struct Connection {
    /// The peer, which is whoever signed the handshake.
    pub peer: Identifier,
    pub(super) id: SessionId,
    /// Set once, by the node's loop, when the session ends. Its sender is the connection's
    /// `ConnEnd`, held by the transport; a sender dropped unset is a node that is gone.
    pub(super) over: watch::Receiver<Option<Ended>>,
}

impl PartialEq for Connection {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for Connection {}

/// Why a connection's session is over ([`Connection::ended`]). The first cause the node's loop
/// applies is the one reported; a connection ends once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Ended {
    /// The transport failed or was disconnected under the session; the text is the transport's.
    Transport(String),
    /// Subduction dropped the session (a handler failed, say) with the transport still up. The
    /// hive does **not** close the transport: it is the embedder's, and an embedder that leaves
    /// it up leaves a link nothing is served over.
    SessionDropped,
    /// [`ServingNode::replace`](super::ServingNode::replace) made another connection of the peer
    /// its current one. This one's transport is still up and is the embedder's to close.
    Replaced,
    /// [`ServingNode::close_connection`](super::ServingNode::close_connection) closed it, and its
    /// transport with it.
    Closed,
    /// The node stopped.
    Shutdown,
}

impl Connection {
    /// Resolves once, when this connection (and not another of the peer) is over, with why. It
    /// resolves at once for one that already is.
    pub async fn ended(&self) -> Ended {
        let mut over = self.over.clone();
        match over.wait_for(Option::is_some).await {
            Ok(state) => state.clone().expect("waited for a set state"),
            // the node dropped the connection's end without applying one: it is gone
            Err(_) => Ended::Shutdown,
        }
    }

    /// Whether the connection's session is over: it has ended, or the node is gone.
    pub fn is_closed(&self) -> bool {
        self.over.borrow().is_some() || self.over.has_changed().is_err()
    }
}
