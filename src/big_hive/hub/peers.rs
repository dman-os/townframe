//! The Hub's connections and routes: the wiring of `Interest` and `Sessions` (see the "Sessions
//! and routes" section of the [parent](super)).

use std::collections::BTreeMap;
use std::fmt::Debug;

use big_automata::kit::Instant;
use big_automata::sessions::interest::Command as Routed;
use big_automata::sessions::interest::Tier;
use big_automata::sessions::session::Command as Dialed;

use super::Command;
use super::Hub;
use super::Plant;
use super::Subject;
use super::rounds::Connection;
use super::rounds::PeerRound;
use crate::document::CallId;

impl<P, L> Hub<P, L>
where
    P: Ord + Clone + Debug,
    L: Ord + Clone + Debug,
{
    /// A peer connected as our principal `principal` (an individual of the hive that is served),
    /// over connection `connection` (named by the node, unique across the hive): the session
    /// `(peer, principal)` exists toward it whatever anyone needs. One peer may be connected as
    /// several of our principals, each with a round and sessions of its own (P9).
    ///
    /// A peer that is already connected as `principal` and connects again, over another
    /// connection (a reconnect that lands before the old one's end is reported), **replaces** it
    /// as the current connection and nothing else changes: the session and the round carry on, and
    /// the replaced connection stays until it ends, when its end changes nothing (old `hub.rs`
    /// `handle_connection_established`, `:2614-2657`, which inserted the new registration without
    /// a loss of the old). Before this the Hub panicked on a peer's second connection.
    pub fn peer_connected(&mut self, peer: P, principal: L, connection: Connection) {
        if self.life != super::Life::Open {
            // draining: no session is dialed, and no round started
            return;
        }
        let key = (peer, principal);
        if let Some(round) = self.peers.get_mut(&key) {
            round.replace(connection);
            return;
        }
        self.sessions.peer_connected(key.0.clone(), key.1.clone());
        self.peers.insert(key, PeerRound::new(connection));
    }

    /// The embedder chose `connection`, one of the peer's standing connections as `principal`, as
    /// its current one (law 17): the session and the round carry on over it, with no moment at
    /// which the peer has no connection, and the connection it displaces stays until it ends,
    /// when its end changes nothing. Promoting a connection the Hub does not hold is a bug of the
    /// embedder, which reports a promotion only for a connection it holds.
    pub fn peer_promoted(&mut self, peer: &P, principal: &L, connection: Connection) {
        if self.life != super::Life::Open {
            return;
        }
        self.peers
            .get_mut(&(peer.clone(), principal.clone()))
            .expect("a promoted connection's peer is connected")
            .promote(connection);
    }

    /// A connection of the peer as `principal` ended. Only the **current** connection's end takes
    /// the peer down, and then only if no other connection stands: the newest of those is the
    /// current one from then on (old `close_connection_async`'s promotion of the survivor,
    /// `hub.rs:1700-1733`, and `deregister_connection`'s `Arc::ptr_eq` gate, `:2640`). The end of
    /// a replaced connection, and of one the Hub never heard of, changes nothing.
    pub fn peer_disconnected(&mut self, peer: &P, principal: &L, connection: Connection) {
        let key = (peer.clone(), principal.clone());
        let Some(round) = self.peers.get_mut(&key) else {
            return;
        };
        let held = round.holds(connection);
        let gone = round.end(connection);
        // (planted: the end of a replaced connection takes the peer down too)
        if !gone && !self.planted(Plant::StaleLoss) {
            if held {
                self.restart_round(&key);
            }
            return;
        }
        if self.life == super::Life::Open {
            self.sessions.peer_disconnected(peer, principal);
        }
        self.drop_rounds(peer, principal);
    }

    /// Which `(peer, principal)` sessions may serve the subject: those whose peer and whose
    /// principal both stand at Relay or above on it, computed by the caller from Keyline. The
    /// full replacement; empty when standing is revoked. Ignored for a subject nobody holds
    /// interest in, so the caller sends it after [`Hub::interest_acquired`].
    /// Returns whether it changed anything: callers repeat what they said on every hint.
    pub fn standing(&mut self, subject: Subject, eligible: BTreeMap<(P, L), Tier>) -> bool {
        if self.planted(Plant::IgnoreRevoke) && eligible.is_empty() {
            return false;
        }
        self.interest.standing(&subject, eligible)
    }

    /// The remote refused the subject on the session.
    pub fn refused(&mut self, subject: Subject, session: (P, L)) {
        self.interest.refused(&subject, &session);
    }

    /// The sessions the subject is routed on now: what a caller reads to say whether anything is
    /// being asked of a peer for it.
    pub fn routed(&self, subject: &Subject) -> Vec<(P, L)> {
        self.interest
            .routes(subject)
            .map(|sessions| sessions.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// The outcome of a [`Command::Dial`].
    pub fn dialed(&mut self, now: Instant, call: CallId, ok: bool) {
        let session = self
            .dials
            .remove(&call)
            .expect("an outcome for a dial that is not out");
        self.sessions.dialed(now, call, ok);
        if ok {
            self.interest.session_opened(session);
        }
    }

    /// An open session was lost, not closed by us.
    pub fn session_lost(&mut self, now: Instant, peer: P, principal: L) {
        self.interest
            .session_closed(&(peer.clone(), principal.clone()));
        self.sessions.closed(now, peer, principal);
    }

    pub(super) fn sessions_quiet(&self) -> bool {
        self.dials.is_empty()
    }

    /// Carry what `Interest` and `Sessions` say to each other and to the driver, until neither
    /// says anything more.
    pub(super) fn wire_sessions(&mut self, now: Instant) {
        loop {
            let mut quiet = true;
            let mut routed = vec![];
            self.interest.flush(now, &mut routed);
            for command in routed {
                quiet = false;
                match command {
                    Routed::AddRoute {
                        object,
                        session: (peer, principal),
                    } => self.pending.push(Command::AddRoute {
                        subject: object,
                        peer,
                        principal,
                    }),
                    Routed::RemoveRoute {
                        object,
                        session: (peer, principal),
                    } => self.pending.push(Command::RemoveRoute {
                        subject: object,
                        peer,
                        principal,
                    }),
                    Routed::NeedSession {
                        session: (peer, principal),
                    } => self.sessions.need(peer, principal),
                    Routed::ReleaseSession {
                        session: (peer, principal),
                    } => self.sessions.release(peer, principal),
                }
            }
            let mut dialed = vec![];
            self.sessions.flush(now, &mut dialed);
            for command in dialed {
                quiet = false;
                match command {
                    Dialed::Dial {
                        call,
                        peer,
                        principal,
                    } => {
                        self.dials.insert(call, (peer.clone(), principal.clone()));
                        self.pending.push(Command::Dial {
                            call,
                            peer,
                            principal,
                        });
                    }
                    Dialed::Close { peer, principal } => {
                        self.interest
                            .session_closed(&(peer.clone(), principal.clone()));
                        self.pending.push(Command::Close { peer, principal });
                    }
                }
            }
            if quiet {
                return;
            }
        }
    }
}
