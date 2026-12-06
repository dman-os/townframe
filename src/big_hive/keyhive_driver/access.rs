//! The hive's keyhive as `subduction_keyhive` sees it: a [`KeyhiveAccess`] over the keyhive
//! driver's [`Handle`], so the fork's `KeyhiveProtocol` runs a round with a peer against the one
//! keyhive instance the driver owns and never against a second one.
//!
//! # Which calls it makes
//!
//! - **Reads** (`total_ops`, `events_for_agent`, `all_agent_events`, `is_known_agent`,
//!   `sign_bytes`, ...) are [`Handle::serve`] requests, one [`ServeRequest`] variant each, under
//!   the shared lock like a decryption: a round reads committed rows and loads no document.
//! - **Ingest** is [`Handle::ingest`], a locked operation: one transaction in which keyhive
//!   applies the events and the stores write what it reported. When it returns `Ok` the events
//!   are durable, which is why the protocol is given [`NoStorage`](subduction_keyhive::NoStorage):
//!   the hive's database is its own durable copy, and a second one would only disagree with it.
//!   The events that keyhive keeps waiting for their dependencies are the driver's to keep and
//!   replay (it stores them in the same transaction), so the answer's `pending` is always empty:
//!   the protocol only logs it.
//! - **Cards** are [`Handle::receive_contact_card`], also locked and durable.
//!
//! `to_archive` and `ingest_archive` are not served (an archive is a second serialization of the
//! whole keyhive including this replica's secret keys, see the machine's `serve` module), and the
//! protocol only calls them when it is configured with an archive threshold, which the hive does
//! not set.
//!
//! # An individual's keyhive identity is its node's subduction principal
//!
//! A subduction [`Session`](subduction_core::peer::session::Session) is `(remote, local)` where
//! `remote` is the peer's Ed25519 verifying key, and a [`KeyhivePeerId`] is that same key. The
//! hive derives an individual's keyhive signer *and* its subduction signer from the one seed the
//! embedder holds for it ([`Embedder::seed`](crate::Embedder::seed)), so the key that signs a
//! handshake and a sedimentree commit is the key keyhive knows the individual by. This access
//! relies on it twice: a peer's [`KeyhivePeerId`] is the [`Identifier`] of the individual whose
//! events it may be sent, and a contact card names the session it came from by its individual's
//! id. Every node serves as a registered individual of the hive ([`BigHive::serve`](crate::BigHive::serve)),
//! with the keyhive instance, prekeys and secrets of any other: a relay is an individual that
//! holds only `Relay` standing, not a different kind of node.
//!
//! # Sessions
//!
//! The driver names a connection by a [`SessionId`] (the machine's source of an event, and the
//! unit a card is held for), and the protocol names it by the peer. [`Sessions`] is the table
//! between them: the Hub's dial opens a session ([`Sessions::open`], which also tells the
//! driver), its close ends it. An ingest or a card from a peer with no open session is refused
//! ([`AccessError::NoSession`]): the connection went away while the frame was in flight, and the
//! frame's events reach us at the next session's round.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use dupe::Dupe;
use future_form::Sendable;
use keyhive_codec::traits::Decode;
use keyhive_codec::traits::Encode;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::contact_card::ContactCardError;
use keyhive_core::event::Event;
use keyhive_core::event::static_event::StaticEvent;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use subduction_keyhive::AgentEventIndex;
use subduction_keyhive::ArchiveBytes;
use subduction_keyhive::KeyhiveAccess;
use subduction_keyhive::KeyhivePeerId;
use subduction_keyhive::NotIngested;
use subduction_keyhive::Undecodable;

use super::Handle;
use super::MembershipError;
use super::Ref;
use crate::cipher::Refused;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;

/// Why a call of a round's keyhive did not complete.
#[derive(Debug, thiserror::Error)]
pub enum AccessError {
    /// Keyhive refused (it could not sign, or it does not accept what it was given).
    #[error("keyhive refused")]
    Refused,
    /// The driver ended: the hive is being torn down (a store fault is the supervisor's panic).
    #[error("the hive is draining")]
    Draining,
    /// The frame names a peer that has no open session (the connection was lost meanwhile).
    #[error("no open session with {0}")]
    NoSession(KeyhivePeerId),
    /// The card does not decode.
    #[error("a contact card that does not decode: {0}")]
    Card(#[from] ContactCardError),
}

impl From<Refused> for AccessError {
    fn from(Refused: Refused) -> Self {
        Self::Refused
    }
}

impl From<MembershipError> for AccessError {
    fn from(error: MembershipError) -> Self {
        match error {
            MembershipError::Refused => Self::Refused,
            MembershipError::Draining => Self::Draining,
            MembershipError::NotAProof => {
                unreachable!("only a welcome proof is refused as no proof")
            }
        }
    }
}

/// The open sessions by the peer they reach. Clones share the table. The allocation of
/// [`SessionId`]s is shared with every [`sibling`](Self::sibling), because the driver names a
/// connection by its id alone: the nodes serving one hive (one per identity) each keep a table
/// of their own peers, and no two of their sessions may share an id.
#[derive(Debug, Clone, Default)]
pub struct Sessions {
    ids: Arc<AtomicU64>,
    /// Written by the node's loop (a connection made or ended) and read from the subduction
    /// protocol's own tasks, through [`Access`] (which peer a session is, whose card to hold),
    /// and from the node's standing reads: the loop is not the only reader, so the table is shared.
    /// Every use is a few non-await statements over plain maps, so a `std` mutex. (The old
    /// runtime shared its per-peer connection tables the same way,
    /// `big_repo/runtime2/native.rs:1600-1620`.)
    inner: Arc<Mutex<SessionTable>>,
}

/// What ending one of a peer's sessions left ([`Sessions::close`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closed {
    /// It was the peer's only session: the peer is no longer reachable.
    Last,
    /// It was the current one and an older session remains, which is current now (old
    /// `close_connection_async` promoted the survivor, `hub.rs:1700-1733`).
    Promoted(SessionId),
    /// It had been replaced by a newer one, which is untouched.
    Superseded,
}

#[derive(Debug, Default)]
struct SessionTable {
    /// A peer's open sessions, oldest first: the last is the current one, the one frames are
    /// ingested under and cards are held for.
    by_peer: BTreeMap<[u8; 32], Vec<SessionId>>,
}

impl Sessions {
    /// A table of its own whose ids come from the same sequence as this one's.
    pub fn sibling(&self) -> Self {
        Self {
            ids: Arc::clone(&self.ids),
            inner: Arc::default(),
        }
    }

    /// Open a session with the peer that signs as `peer`: a new [`SessionId`] (a reconnect gets
    /// another, which is how the machine keeps "once per connection"), told to the driver with
    /// the peer's principal. A peer may have several at once: a reconnect that lands before the
    /// old session ended (the old transport is still being torn down) **replaces** it as the
    /// current one, as the old hub's registration did (`hub.rs:2614-2657`), and the replaced one
    /// stays until it ends, so its end changes nothing of the peer's.
    pub fn open(&self, handle: &Handle, peer: &KeyhivePeerId, who: IndividualId) -> SessionId {
        let mut table = self.inner.lock().expect("never held across a panic");
        let session = self.ids.fetch_add(1, Ordering::Relaxed) + 1;
        let key = *peer.verifying_key();
        table.by_peer.entry(key).or_default().push(session);
        handle.session_opened(
            session,
            Identifier::from_bytes(key).expect("a peer's identity is a valid key"),
            who,
        );
        session
    }

    /// End `session`: the peer's key and what its end left of the peer ([`Closed`]), or `None` if
    /// it was not open (it ended already: an end reported twice is not a second end).
    pub fn close(&self, handle: &Handle, session: SessionId) -> Option<([u8; 32], Closed)> {
        let mut table = self.inner.lock().expect("never held across a panic");
        let (key, open) = table
            .by_peer
            .iter_mut()
            .find(|(_, open)| open.contains(&session))?;
        let key = *key;
        let was_current = open.last() == Some(&session);
        open.retain(|held| *held != session);
        let closed = match open.last() {
            None => Closed::Last,
            Some(next) if was_current => Closed::Promoted(*next),
            Some(_) => Closed::Superseded,
        };
        if closed == Closed::Last {
            table.by_peer.remove(&key);
        }
        handle.session_closed(session);
        Some((key, closed))
    }

    /// Make the open `session` its peer's current one: the others stay open, in the order they
    /// were, and an end of the one it displaces changes nothing of the peer's
    /// ([`Closed::Superseded`]). For an embedder's choice of which connection of a peer the node
    /// speaks over; frames and cards are the current session's. A session that is not open is a
    /// bug of the caller, which holds only open ones.
    pub fn promote(&self, session: SessionId) {
        let mut table = self.inner.lock().expect("never held across a panic");
        let open = table
            .by_peer
            .values_mut()
            .find(|open| open.contains(&session))
            .expect("only an open session is promoted");
        open.retain(|held| *held != session);
        open.push(session);
    }

    /// The peer that signs as the key of an open `session`, if it is still open.
    pub fn peer_of(&self, session: SessionId) -> Option<[u8; 32]> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .iter()
            .find_map(|(key, open)| open.contains(&session).then_some(*key))
    }

    /// Every open session with the peer that signs as `key`, oldest first.
    pub fn all_of(&self, key: &[u8; 32]) -> Vec<SessionId> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .get(key)
            .cloned()
            .unwrap_or_default()
    }

    /// The keys of the peers a session is open with.
    pub fn peers(&self) -> Vec<[u8; 32]> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .keys()
            .copied()
            .collect()
    }

    /// The current session with the peer that signs as `key`: the newest that is open.
    pub fn of(&self, key: &[u8; 32]) -> Option<SessionId> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .get(key)
            .and_then(|open| open.last().copied())
    }
}

/// The keyhive driver as a [`KeyhiveAccess`]. Clones share the driver and the session table
/// (it is [`Dupe`], as the protocol requires).
#[derive(Clone)]
pub struct Access {
    handle: Handle,
    sessions: Sessions,
    /// The individual of ours whose keyhive instance this node's reads and operations are of.
    who: IndividualId,
    /// Wakes a [`HubHandle`](crate::hub::driver::HubHandle) whose keyhive round with an unacquainted peer parked
    /// in `NoContactCard` once that peer's wire contact card commits.
    on_card: Option<Arc<dyn Fn([u8; 32]) + Send + Sync>>,
}

impl Dupe for Access {}

impl Access {
    /// The access of the node that serves as `who`, one of our individuals.
    pub fn new(handle: Handle, sessions: Sessions, who: IndividualId) -> Self {
        Self {
            handle,
            sessions,
            who,
            on_card: None,
        }
    }

    /// Register a callback invoked with the peer's verifying-key bytes after an incoming wire
    /// [`ContactCard`] durably commits.
    pub fn on_card(mut self, on_card: impl Fn([u8; 32]) + Send + Sync + 'static) -> Self {
        self.on_card = Some(Arc::new(on_card));
        self
    }

    /// Our own contact card, as it is now (nothing is rotated).
    pub async fn contact_card(&self) -> Vec<u8> {
        let Served::ContactCard(card) = self
            .serve(ServeRequest::ContactCard)
            .await
            .expect("a card is served")
        else {
            panic!("ContactCard answers ContactCard");
        };
        card
    }

    async fn serve(&self, request: ServeRequest) -> Result<Served, AccessError> {
        Ok(self.handle.serve(self.who, request).await?)
    }

    fn session_of(&self, peer: &KeyhivePeerId) -> Result<SessionId, AccessError> {
        self.sessions
            .of(peer.verifying_key())
            .ok_or_else(|| AccessError::NoSession(peer.clone()))
    }
}

/// A serve answers the variant that names its request.
macro_rules! answer {
    ($served:expr, $variant:ident) => {
        match $served {
            Served::$variant(value) => value,
            other => panic!(
                "{} answers {}, not {other:?}",
                stringify!($variant),
                stringify!($variant)
            ),
        }
    };
}

impl KeyhiveAccess<Sendable> for Access {
    type Error = AccessError;

    fn total_ops(&self) -> futures::future::BoxFuture<'_, Result<u64, AccessError>> {
        Box::pin(async move { Ok(answer!(self.serve(ServeRequest::TotalOps).await?, TotalOps)) })
    }

    fn pending_event_hashes(
        &self,
    ) -> futures::future::BoxFuture<'_, Result<Vec<[u8; 32]>, AccessError>> {
        Box::pin(async move {
            Ok(answer!(
                self.serve(ServeRequest::PendingEventHashes).await?,
                PendingEventHashes
            ))
        })
    }

    fn is_known_agent(
        &self,
        id: Identifier,
    ) -> futures::future::BoxFuture<'_, Result<bool, AccessError>> {
        Box::pin(async move {
            Ok(answer!(
                self.serve(ServeRequest::IsKnownAgent(id.to_bytes()))
                    .await?,
                IsKnownAgent
            ))
        })
    }

    fn events_for_agent<'a>(
        &'a self,
        id: Identifier,
        within: Option<&'a BTreeSet<[u8; 32]>>,
    ) -> futures::future::BoxFuture<'a, Result<BTreeMap<[u8; 32], Vec<u8>>, AccessError>> {
        Box::pin(async move {
            Ok(answer!(
                self.serve(ServeRequest::EventsForAgent {
                    agent: id.to_bytes(),
                    within: within.cloned(),
                })
                .await?,
                EventsForAgent
            ))
        })
    }

    fn event_hashes_for_agent(
        &self,
        id: Identifier,
    ) -> futures::future::BoxFuture<'_, Result<BTreeSet<[u8; 32]>, AccessError>> {
        Box::pin(async move {
            Ok(answer!(
                self.serve(ServeRequest::EventHashesForAgent(id.to_bytes()))
                    .await?,
                EventHashesForAgent
            ))
        })
    }

    fn all_agent_events<'a>(
        &'a self,
        skip: &'a BTreeSet<[u8; 32]>,
    ) -> futures::future::BoxFuture<'a, Result<AgentEventIndex, AccessError>> {
        Box::pin(async move {
            let events = answer!(
                self.serve(ServeRequest::AllAgentEvents { skip: skip.clone() })
                    .await?,
                AllAgentEvents
            );
            Ok(AgentEventIndex {
                events: events.events,
                agent_hashes: events.agent_hashes,
            })
        })
    }

    fn sign_bytes(
        &self,
        payload: Vec<u8>,
    ) -> futures::future::BoxFuture<'_, Result<Vec<u8>, AccessError>> {
        Box::pin(async move {
            Ok(answer!(
                self.serve(ServeRequest::SignBytes(payload)).await?,
                SignBytes
            ))
        })
    }

    fn ingest_events(
        &self,
        from: Option<&KeyhivePeerId>,
        events: Vec<Vec<u8>>,
    ) -> futures::future::BoxFuture<'_, Result<NotIngested, AccessError>> {
        let from = from.cloned();
        Box::pin(async move {
            // storage recovery has no source, and the hive's protocol has no storage to recover
            // from (`NoStorage`)
            let from = from.expect("the hive's protocol replays no storage, so events have a peer");
            let session = self.session_of(&from)?;
            let mut decoded = Vec::with_capacity(events.len());
            let mut undecodable = Vec::new();
            for bytes in events {
                match StaticEvent::<Ref>::decode(&bytes) {
                    Ok(event) => decoded.push(event),
                    Err(_) => undecodable.push(bytes),
                }
            }
            self.handle
                .ingest(self.who, session, *from.verifying_key(), &decoded)
                .await?;
            Ok(NotIngested {
                pending: Vec::new(),
                undecodable,
            })
        })
    }

    fn receive_contact_card<'a>(
        &'a self,
        card: &'a [u8],
    ) -> futures::future::BoxFuture<'a, Result<Vec<u8>, AccessError>> {
        Box::pin(async move {
            let card = ContactCard::from_bytes(card)?;
            // the card's individual is the peer that sent it (see "The hive's keyhive identity")
            let peer = card.id().to_bytes();
            let session = self
                .sessions
                .of(&peer)
                .ok_or_else(|| AccessError::NoSession(KeyhivePeerId::from_bytes(peer)))?;
            self.handle
                .receive_contact_card(self.who, session, &card)
                .await?;
            if let Some(on_card) = &self.on_card {
                on_card(peer);
            }
            Ok(StaticEvent::from(Event::<Ref>::from(card.op().clone()))
                .encode()
                .into_bytes())
        })
    }

    fn to_archive(&self) -> futures::future::BoxFuture<'_, Result<ArchiveBytes, AccessError>> {
        unimplemented!("an archive is not served (see the module docs)")
    }

    fn is_current_archive(&self, _archive: &[u8]) -> Result<bool, AccessError> {
        unimplemented!("an archive is not served (see the module docs)")
    }

    fn ingest_archive<'a>(
        &'a self,
        _archive: &'a [u8],
    ) -> futures::future::BoxFuture<'a, Result<Result<(), Undecodable>, AccessError>> {
        unimplemented!("an archive is not served (see the module docs)")
    }
}
