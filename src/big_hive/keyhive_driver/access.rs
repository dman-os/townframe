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
//! # The hive's keyhive identity is the node's subduction principal
//!
//! A subduction [`Session`](subduction_core::peer::session::Session) is `(remote, local)` where
//! `remote` is the peer's Ed25519 verifying key, and a [`KeyhivePeerId`] is that same key. The
//! hive derives its keyhive individual *and* its subduction signer from the one
//! [`Config::identity_seed`](crate::Config::identity_seed), so for any hive the key that
//! signs a handshake and a sedimentree commit is the key keyhive knows it by. This access relies
//! on it twice: a peer's [`KeyhivePeerId`] is the [`Identifier`] of the individual whose events
//! it may be sent, and a contact card names the session it came from by its individual's id.
//!
//! That holds for the node serving as the hive's own identity ([`BigHive::serve`](crate::BigHive::serve)).
//! A node serving another identity ([`BigHive::serve_as`](crate::BigHive::serve_as), how a relay is
//! hosted) signs as a key that is no keyhive individual of this hive and holds no keyhive secret:
//! its access ([`Access::serving_as`]) signs the protocol's frames with that key and introduces
//! itself by a card of its own, and is the keyhive's for everything else, so it runs the same
//! rounds. A relay is delegated `Relay` only, which keyhive does not make a CGKA member.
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
use keyhive_crypto::bytes::Bytes;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::signer::memory::MemorySigner;
use keyhive_crypto::verified::Verified;
use subduction_keyhive::AgentEventIndex;
use subduction_keyhive::ArchiveBytes;
use subduction_keyhive::KeyhiveAccess;
use subduction_keyhive::KeyhivePeerId;
use subduction_keyhive::NotIngested;
use subduction_keyhive::Undecodable;

use super::Handle;
use super::LockedError;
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
    /// The driver ended: the store failed and the hive is being torn down.
    #[error("the keyhive driver trapped")]
    Trapped,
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

impl From<LockedError> for AccessError {
    fn from(error: LockedError) -> Self {
        match error {
            LockedError::Refused => Self::Refused,
            LockedError::Trapped => Self::Trapped,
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
    inner: Arc<Mutex<SessionTable>>,
}

#[derive(Debug, Default)]
struct SessionTable {
    by_peer: BTreeMap<[u8; 32], SessionId>,
}

impl Sessions {
    /// A table of its own whose ids come from the same sequence as this one's.
    pub fn sibling(&self) -> Self {
        Self {
            ids: Arc::clone(&self.ids),
            inner: Arc::default(),
        }
    }

    /// Open the session with the peer that signs as `peer`: a new [`SessionId`] (a reconnect gets
    /// another, which is how the machine keeps "once per connection"), told to the driver with
    /// the peer's principal. One session per peer at a time.
    pub fn open(&self, handle: &Handle, peer: &KeyhivePeerId, who: IndividualId) -> SessionId {
        let mut table = self.inner.lock().expect("never held across a panic");
        let session = self.ids.fetch_add(1, Ordering::Relaxed) + 1;
        let key = *peer.verifying_key();
        let previous = table.by_peer.insert(key, session);
        assert!(previous.is_none(), "a peer has one session at a time");
        handle.session_opened(
            session,
            Identifier::from_bytes(key).expect("a peer's identity is a valid key"),
            who,
        );
        session
    }

    /// End the session with `peer`. Returns its id, or `None` if there was none.
    pub fn close(&self, handle: &Handle, peer: &KeyhivePeerId) -> Option<SessionId> {
        let session = self
            .inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .remove(peer.verifying_key())?;
        handle.session_closed(session);
        Some(session)
    }

    /// The peer that signs as the key of an open `session`, if it is still open.
    pub fn peer_of(&self, session: SessionId) -> Option<[u8; 32]> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .iter()
            .find_map(|(key, open)| (*open == session).then_some(*key))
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

    /// The session open with the peer that signs as `key`.
    pub fn of(&self, key: &[u8; 32]) -> Option<SessionId> {
        self.inner
            .lock()
            .expect("never held across a panic")
            .by_peer
            .get(key)
            .copied()
    }
}

/// What an identity other than the keyhive's own speaks the protocol with: a signing key and a
/// contact card, and no keyhive secret (see [`Access::serving_as`]).
struct Serving {
    signer: MemorySigner,
    card: Vec<u8>,
}

/// The keyhive driver as a [`KeyhiveAccess`]. Clones share the driver and the session table
/// (it is [`Dupe`], as the protocol requires).
#[derive(Clone)]
pub struct Access {
    handle: Handle,
    sessions: Sessions,
    /// The individual of ours whose keyhive instance this node's reads and operations are of.
    who: IndividualId,
    /// Who the protocol signs and introduces itself as, if not the keyhive the driver owns.
    serving: Option<Arc<Serving>>,
}

impl Dupe for Access {}

impl Access {
    /// The access of the node that serves as `who`, one of our individuals.
    pub fn new(handle: Handle, sessions: Sessions, who: IndividualId) -> Self {
        Self {
            handle,
            sessions,
            who,
            serving: None,
        }
    }

    /// The access of a node that serves as another identity, `seed`'s, over the same keyhive: the
    /// events it exchanges are the keyhive's, and the identity it signs its frames with and
    /// introduces itself by ([`contact_card`](Self::contact_card)) is its own. The protocol asks
    /// of the node's own identity exactly two things: a signature over each frame, and the card
    /// it attaches to the first. A serving identity needs no more than that to run rounds: no
    /// prekey secret (it joins no CGKA, so nothing is ever encrypted to it) and no individual in
    /// the keyhive's active set. Its card is the one [`serving_card`] makes.
    pub async fn serving_as(
        handle: Handle,
        sessions: Sessions,
        who: IndividualId,
        seed: &[u8; 32],
    ) -> Self {
        let card = serving_card(seed).await.to_bytes();
        Self {
            handle,
            sessions,
            who,
            serving: Some(Arc::new(Serving {
                signer: MemorySigner(ed25519_dalek::SigningKey::from_bytes(seed)),
                card,
            })),
        }
    }

    /// Our own contact card, as it is now (nothing is rotated).
    pub async fn contact_card(&self) -> Vec<u8> {
        if let Some(serving) = &self.serving {
            return serving.card.clone();
        }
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
            if let Some(serving) = &self.serving {
                // the frame `Keyhive::sign_bytes` makes, under this identity's key
                let signed = Verified::sign::<Sendable, _>(&Bytes::from(payload), &serving.signer)
                    .await
                    .map_err(|_| AccessError::Refused)?;
                return Ok(signed.signed().as_ref().encode().into_bytes());
            }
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
            self.handle.ingest(self.who, session, &decoded).await?;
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
            let session = self.sessions.of(&card.id().to_bytes()).ok_or_else(|| {
                AccessError::NoSession(KeyhivePeerId::from_bytes(card.id().to_bytes()))
            })?;
            self.handle
                .receive_contact_card(self.who, session, &card)
                .await?;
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

/// A contact card for an identity that holds no keyhive secrets: the signed prekey operation that
/// makes the identity a known agent to a keyhive that takes it, so that it can be delegated to
/// and run rounds as. The prekey's secret is generated and dropped here, so the card carries a key
/// nobody holds, and a delegation of `Read` to it would add a leaf to a CGKA group that nothing
/// can decrypt for. Only delegate [`Relay`](keyline::power::Power::Relay) to it, which keyhive
/// does not add to a CGKA group (it adds the readers, `Read` and above).
pub(crate) async fn serving_card(seed: &[u8; 32]) -> ContactCard {
    let signer = MemorySigner(ed25519_dalek::SigningKey::from_bytes(seed));
    let share_key =
        keyhive_crypto::share_key::ShareSecretKey::generate(&mut rand08::rngs::OsRng).share_key();
    let op = Verified::sign::<Sendable, _>(
        &keyhive_core::principal::individual::op::add_key::AddKeyOp { share_key },
        &signer,
    )
    .await
    .expect("a memory signer signs");
    ContactCard::from(keyhive_core::principal::individual::op::KeyOp::Add(op))
}
