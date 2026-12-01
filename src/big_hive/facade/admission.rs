//! The bound on the connections a node accepts: how many peers may hold or be making a connection
//! to one node ([`AcceptLimits`]), checked where a connection can be refused cheapest.
//!
//! A node is one individual on one endpoint of its own, and a peer's identity is the key it signs
//! subduction's handshake with, so two things bound an endpoint, and each is checked at the
//! earliest point that can name what it counts:
//!
//! - **The total** is counted from [`ServingNode::admit`], which the embedder calls when the
//!   transport's connection arrives and **before it reads a byte of it**: a connection that
//!   exceeds it is refused with nothing spent on it, no stream accepted and no handshake run.
//!   A connection mid-handshake counts, so a flood of peers that never finish one is bounded too.
//! - **Each remote node** is counted from the handshake: the peer is whoever signed it, which
//!   is known only then ([`ServingNode::accept`]). A peer over its limit has its transport dropped
//!   before a session, a keyhive session or a Hub peer exists, so the connections that peer
//!   already has stand untouched.
//!
//! Both are held by an [`Admission`], which lives with the connection (the node's loop holds it
//! until the connection's end is applied) and releases its place when it goes, on any path.
//! Only connections the node **accepts** are counted: those it dials are the embedder's own
//! choice and are bounded by its own policy (the Hub's session caps).
//!
//! The refusal is [`NetError::AcceptLimit`], which the embedder turns into whatever its transport
//! says to a peer that is turned away (iroh closes the QUIC connection with an application code).
//! A peer that redials before its old connection's end is seen (a replacement, which the node
//! allows to coexist with the old) needs room for both, which is what the per-peer default leaves.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use super::net::NetError;

/// How many connections a node accepts ([`Config::accept`](super::Config::accept)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AcceptLimits {
    /// Connections the node holds or is making, from all peers. The default is a safe ceiling for
    /// one endpoint, not a tuned figure: an embedder with a known audience sets its own.
    pub total: usize,
    /// Connections one remote node (the key that signed the handshake) holds with the node at
    /// once. More than one is a redial that lands before the old connection is torn down, which
    /// coexist until the embedder replaces one ([`ServingNode::replace`](super::ServingNode::replace)).
    pub per_peer: usize,
}

impl Default for AcceptLimits {
    fn default() -> Self {
        Self {
            total: 256,
            per_peer: 4,
        }
    }
}

/// What the node has admitted: a count, and a count by remote node once the handshake names it.
pub(super) struct Gate {
    limits: AcceptLimits,
    held: Mutex<Held>,
}

#[derive(Default)]
struct Held {
    total: usize,
    by_peer: BTreeMap<[u8; 32], usize>,
}

impl Gate {
    pub(super) fn new(limits: AcceptLimits) -> Arc<Self> {
        Arc::new(Self {
            limits,
            held: Mutex::default(),
        })
    }

    /// Take a place under the total, for a connection that has not named its peer yet.
    pub(super) fn admit(self: &Arc<Self>) -> Result<Admission, NetError> {
        let mut held = self.held.lock().expect("never held across a panic");
        if held.total >= self.limits.total {
            return Err(NetError::AcceptLimit(format!(
                "the node already holds {} connections",
                self.limits.total
            )));
        }
        held.total += 1;
        Ok(Admission {
            gate: Arc::clone(self),
            peer: None,
        })
    }
}

/// A connection's place under the node's [`AcceptLimits`], from [`ServingNode::admit`]. Held by the
/// connection until it ends; dropping it (a refused handshake, a caller that gave up, the
/// connection's end) gives the place back.
#[must_use = "an admission is the place its connection holds"]
pub struct Admission {
    gate: Arc<Gate>,
    /// The remote node the place is counted against, once the handshake named it.
    peer: Option<[u8; 32]>,
}

impl Admission {
    /// The handshake named `peer`: count the place against it, or refuse if it holds its limit.
    pub(super) fn bind(&mut self, peer: [u8; 32]) -> Result<(), NetError> {
        assert!(self.peer.is_none(), "a connection names its peer once");
        let mut held = self.gate.held.lock().expect("never held across a panic");
        let limit = self.gate.limits.per_peer;
        let count = held.by_peer.get(&peer).copied().unwrap_or(0);
        if count >= limit {
            return Err(NetError::AcceptLimit(format!(
                "the peer already holds {limit} connections"
            )));
        }
        held.by_peer.insert(peer, count + 1);
        self.peer = Some(peer);
        Ok(())
    }
}

impl Drop for Admission {
    fn drop(&mut self) {
        let mut held = self.gate.held.lock().expect("never held across a panic");
        held.total -= 1;
        if let Some(peer) = self.peer {
            let count = held
                .by_peer
                .get_mut(&peer)
                .expect("a bound admission is counted");
            *count -= 1;
            if *count == 0 {
                held.by_peer.remove(&peer);
            }
        }
    }
}
