//! Ephemeral topics: fire-and-forget pub/sub between the hives that are connected to each other,
//! over subduction's `subduction_ephemeral`. It is a feature for the users of a hive (presence,
//! cursors, typing indicators), not part of the sync machinery: [`sync`](crate::sync) never uses
//! it to learn that something changed, and nothing here is persisted.
//!
//! # The surface
//!
//! [`Ephemeral::publish`] sends a payload on a [`Topic`] (an opaque 32 bytes);
//! [`Ephemeral::subscribe`] opens a [`Subscription`] on a [`Filter`], which is a topic and
//! optionally one sender, and yields the matching [`Event`]s. A sender is the peer that signed
//! the message, not the peer that relayed it, and the signature is verified before anything is
//! delivered. Our own publications are never delivered back to us.
//!
//! A hive's callers reach it through [`ServingNode::ephemeral`](crate::ServingNode::ephemeral),
//! which is a [`NodeEphemeral`](crate::NodeEphemeral) over the one [`Ephemeral`] the node runs.
//! It lives on the serving node and not on [`BigHive`](crate::BigHive) because ephemeral rides the
//! connections of a node, and a hive that is opened and not served has none: it has no peers to
//! publish to and nothing to subscribe at. A hive that serves several identities has a node per
//! identity and each speaks as its own, so the node is also the only place that can say who a
//! publication is signed by.
//!
//! # Who may publish and receive: [`KeylineEphemeralPolicy`]
//!
//! The rule is a type parameter of [`Ephemeral`] (`P`, subduction's `EphemeralPolicy`), asked
//! when a peer subscribes, when a publication arrives from it, and again before every fan-out
//! (which is what makes a revocation stop delivery on connections that stay up). The hive runs
//! [`KeylineEphemeralPolicy`]; [`OpenEphemeralPolicy`] (`big_repo`'s rule: any authenticated peer
//! on any topic) is the other one the type admits.
//!
//! A topic **names a document when it is the document's sedimentree id** ([`DocNames::tree`](
//! crate::translate::DocNames), which is what `Topic::from(SedimentreeId)` makes), so a caller
//! publishes on a document with `Topic::from(names.tree)` (or [`NodeEphemeral::document_topic`](
//! crate::NodeEphemeral::document_topic), which is that). For such a topic a peer may subscribe,
//! publish and be fanned out to only while its **current** standing over the document in our
//! Keyline is [`serves`](crate::sync::serves)-level: the one floor sync serves a tree at, asked
//! of the same effective power, so a revocation counts. A topic that names no document of this
//! hive (any other 32 bytes, or a document this hive has not learned of yet) is open to every
//! authenticated peer, because there is nothing to be a member of.
//!
//! Three consequences a caller should know:
//!
//! - The floor is `Relay`, not `Read`: a relay may subscribe to a document's topic as it may
//!   fetch its tree, to forward what it carries. What it carries on a document's topic is
//!   **sealed** (see "Sealing" below), so it forwards what it cannot read.
//! - A subscribe is judged when it arrives, and again when the document's epoch or readers move
//!   here. A peer whose grant has not reached us yet (the keyhive round that carries it is still
//!   running) is refused, remembered as refused, and admitted when the grant lands
//!   ([`EphemeralHandler::reevaluate`](subduction_ephemeral::handler::EphemeralHandler::reevaluate)),
//!   so it need not subscribe again. A document we have not learned of is open until we do, and
//!   the fan-out check covers the gap.
//! - Publishing is not checked at the publisher; its peers refuse what its standing does not
//!   allow, so a non-member's publication is dropped by every hive that knows the document.
//!
//! # Sealing
//!
//! [`Ephemeral`] itself moves bytes. [`NodeEphemeral`](crate::NodeEphemeral), which is what a caller
//! holds, seals every payload on a document's topic for the document's members before it is
//! handed to [`Ephemeral::publish`], and opens it before a subscriber sees it; a relay, which is
//! not in the document's CGKA group, holds no key and carries ciphertext. The key is keyhive's
//! *ephemeral key* of the document's current epoch ([`Handle::epoch_key`](crate::keyhive_driver::Handle::epoch_key)):
//! derived from the group secret under a context of its own, so it is no content block's key,
//! and named by the epoch (the secret's hash and the update that made it) that travels in the
//! clear in front of the sealed bytes. A receiver derives the key of the epoch a message names, so
//! a message sealed in an epoch that has since moved still opens; a message of an epoch whose
//! secret it cannot derive (it never held it, or the update has not arrived) is dropped, like one
//! that does not authenticate. A payload is bound to its topic and epoch, salted, and padded to a
//! multiple of 256 bytes.
//!
//! A message is **not a CGKA operation**: sealing reads the current secret and rotates nothing, so
//! presence costs no more than a lookup (the loop keeps the key of an epoch it has read, and
//! forgets the current one whenever the document's epoch or readers may have moved, so a revoked
//! member is never sealed to again). The consequence is the limit a caller must know: right after a
//! membership change of the document the group secret is not derivable until a member writes the
//! document (the write is what rotates it), and until then [`NodeEphemeral::publish`](crate::NodeEphemeral::publish)
//! answers [`PublishError::NoKey`] and sends nothing. Presence on a document is therefore absent
//! from a membership change to the next content write, and **never in the clear**. (A publish
//! that triggered the one reconciling write itself was considered and not built: that write is a
//! CGKA operation committed with a transaction, which a read of the key cannot make.)
//!
//! # Delivery
//!
//! Delivery is fire-and-forget and best effort, as subduction's design has it: a publication
//! reaches the peers that have subscribed to its topic *at that moment* and is dropped silently
//! for the rest, and [`Ephemeral::publish`] says nothing of whether anyone heard it. In
//! particular a subscription reaches a peer as a message of its own: a peer connected a moment
//! ago may not have processed ours yet, and a publication it receives first is dropped. There is
//! no retry here and production code must not add one (an ephemeral message is stale by the time
//! a retry would land); a caller that needs delivery wants sync, not this.
//!
//! A peer handles the frames of a connection concurrently, except that the subscription frames
//! (subscribe, unsubscribe, rejection) of one session are handled one after another in the order
//! they were sent (`Handler::is_ordered`), so a listener that is dropped and replaced at once
//! leaves the peer subscribed. Publications are not ordered with them: one sent right after a
//! subscribe can still be handled first and dropped, as above.
//!
//! Only directly connected peers are told of a publication, with one relaying rule of
//! subduction's: a hive that has *itself* subscribed to a topic forwards what it receives on it
//! to the other peers that subscribed to it at that hive, never back to the peer it came from
//! nor to the peer that signed it, and a nonce cache drops a message already seen. A hive that
//! has not subscribed forwards nothing, and a subscription is never passed on to our other
//! peers. A hive that has itself subscribed to a topic also publishes its own messages on it to
//! every connection it has, not only to the peers that subscribed at it.
//!
//! # Wiring
//!
//! Ephemeral messages share the connection with sync and keyhive messages, so the node speaks
//! `subduction_composed`'s `Wire` (the envelope of the three families) and its handler is a
//! `WireHandler` of the sync handler, the keyhive handler and the ephemeral one, built inside
//! `SubductionBuilder::build_composed` (which hands out the sync handler's `connections`, the
//! map the ephemeral handler fans out over):
//!
//! 1. the node builds an [`EphemeralHandler`] over the connections, the policy,
//!    [`EphemeralConfig::default`] and [`WallClock`], and slots it into the `WireHandler`;
//! 2. [`Ephemeral::new`] over that handler, the node's signer and the handler's events returns
//!    the handle and the future that routes events to subscriptions: the node spawns it with its
//!    other tasks and aborts it when it stops;
//! 3. after every `add_connection`, [`Ephemeral::peer_connected`] with the new session, which
//!    sends that peer our current subscriptions.
//!
//! # Shutdown
//!
//! The routing future ends when the handler's event channel closes or every handle is dropped, or
//! when its owner aborts it (a node does, since a [`Subscription`] a caller still holds keeps the
//! command channel open). A [`Subscription`] unsubscribes its topic by command to that future when
//! dropped, so one that outlives the future has nothing left to tell, which is not an error, and
//! its `recv` answers `None`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use async_channel::Receiver;
use async_channel::Sender;
use future_form::Sendable;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::select_biased;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::symmetric_key::SymmetricKey;
use keyline::contract::Keyline;
use nonempty::nonempty;
use sedimentree_core::id::SedimentreeId;
use subduction_core::connection::Connection;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::spawn::Spawn;
use subduction_core::timestamp::TimestampSeconds;
use subduction_crypto::signed::Signed;
use subduction_crypto::signer::memory::MemorySigner;
use subduction_ephemeral::clock::Clock;
pub use subduction_ephemeral::config::EphemeralConfig;
use subduction_ephemeral::config::EphemeralEvent;
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_ephemeral::message::EphemeralMessage;
use subduction_ephemeral::message::EphemeralPayload;
use subduction_ephemeral::policy::EphemeralPolicy;
pub use subduction_ephemeral::policy::OpenEphemeralPolicy;
pub use subduction_ephemeral::topic::Topic;
use subduction_keyhive::policy::peer_identifier;
use tokio::sync::oneshot;

use crate::keyhive_driver::EpochId;
use crate::keyhive_driver::EpochKey;
use crate::translate::Directory;

/// What a subscriber hears: one publication, from the peer that signed it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    pub topic: Topic,
    pub sender: PeerId,
    /// The publisher's dedup nonce, for an application that orders by it.
    pub nonce: u64,
    pub payload: Vec<u8>,
}

/// What a subscription listens to: a topic, from anyone or from one sender.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Filter {
    pub topic: Topic,
    pub sender: Option<PeerId>,
}

impl Filter {
    #[must_use]
    pub const fn new(topic: Topic) -> Self {
        Self {
            topic,
            sender: None,
        }
    }

    #[must_use]
    pub const fn from_sender(mut self, sender: PeerId) -> Self {
        self.sender = Some(sender);
        self
    }

    fn matches(&self, event: &Event) -> bool {
        self.topic == event.topic && self.sender.is_none_or(|sender| sender == event.sender)
    }
}

/// The wall clock (seconds since the Unix epoch) that the embedder injects: the ephemeral handler
/// stamps and checks message ages with it, and a handshake carries its time. Unlike the
/// monotonic [`Clock`](big_automata::kit::Clock) the machines read, it is the one thing a peer
/// compares with its own, so a simulation gives each node its own skew here. Clones are the same
/// clock.
#[derive(Clone)]
pub struct WallClock(Arc<dyn Fn() -> u64 + Send + Sync>);

impl WallClock {
    /// A clock that reads `seconds`.
    pub fn new(seconds: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self(Arc::new(seconds))
    }

    /// The system clock. It is `web_time`'s, because `std::time::SystemTime` panics on
    /// `wasm32-unknown-unknown`.
    pub fn system() -> Self {
        Self::new(|| {
            web_time::SystemTime::now()
                .duration_since(web_time::UNIX_EPOCH)
                .expect("the system clock is after the Unix epoch")
                .as_secs()
        })
    }

    /// Seconds since the Unix epoch.
    pub fn secs(&self) -> u64 {
        (self.0)()
    }

    /// Milliseconds since the Unix epoch, derived from [`Self::secs`] so wasm builds stay on
    /// `web_time`.
    pub fn now_ms(&self) -> i64 {
        i64::try_from(self.secs().saturating_mul(1000)).unwrap_or(i64::MAX)
    }
}

impl std::fmt::Debug for WallClock {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("WallClock(..)")
    }
}

impl Clock for WallClock {
    fn now(&self) -> TimestampSeconds {
        TimestampSeconds::new((self.0)())
    }
}

/// Why a peer was refused a topic: it holds no [`serves`](crate::sync::serves)-level standing
/// over the document the topic names (or is not a valid identifier at all).
#[derive(Debug, thiserror::Error)]
#[error("{peer:?} holds no standing over the document of topic {topic}")]
pub struct NoStanding {
    pub peer: PeerId,
    pub topic: Topic,
}

/// The hive's ephemeral rule, decided from its Keyline (see the module docs): a topic that is a
/// document's sedimentree id is the document's members' (peers whose *effective* power over it
/// is [`serves`](crate::sync::serves)-level, so a revocation counts), and every other topic is
/// open to an authenticated peer. It is the same query [`KeylinePolicy`](crate::sync::KeylinePolicy)
/// asks of a fetch, over the same Keyline handle and document registry.
#[derive(Clone)]
pub struct KeylineEphemeralPolicy<K, N> {
    keyline: K,
    docs: N,
    /// The individual of ours the node serves as: a topic of a document is the members', and a
    /// node whose individual is not one of them takes no part in it, whoever asks.
    local: Identifier,
}

impl<K, N> KeylineEphemeralPolicy<K, N> {
    pub fn new(keyline: K, docs: N, local: Identifier) -> Self {
        Self {
            keyline,
            docs,
            local,
        }
    }
}

impl<K, N> KeylineEphemeralPolicy<K, N>
where
    K: Keyline<Sendable>,
    K::Error: std::fmt::Debug,
    N: Directory,
{
    /// The peers of `peers` that may take part in `topic`, in order.
    ///
    /// A failed Keyline query is a storage failure of the hive's database, which traps (as in
    /// [`KeylinePolicy`](crate::sync::KeylinePolicy)'s filtering) rather than reading as "no
    /// standing": a broken store must not look like a revocation.
    async fn admitted(&self, topic: Topic, peers: impl IntoIterator<Item = PeerId>) -> Vec<PeerId> {
        let peers = peers.into_iter();
        let Some(keyhive) = self.docs.document_of(SedimentreeId::from(topic)) else {
            return peers.collect();
        };
        let subject = keyhive.into();
        let standing = async |audience: Identifier| {
            let power = self
                .keyline
                .effective_power(subject, audience)
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "a keyline query failed while authorizing {audience:?} on {topic}: {error:?}"
                    )
                });
            crate::sync::serves(power.value)
        };
        if !standing(self.local).await {
            return Vec::new();
        }
        let mut admitted = Vec::with_capacity(peers.size_hint().0);
        for peer in peers {
            let Ok(audience) = peer_identifier(peer) else {
                continue;
            };
            if standing(audience).await {
                admitted.push(peer);
            }
        }
        admitted
    }

    async fn authorize(&self, peer: PeerId, topic: Topic) -> Result<(), NoStanding> {
        if self.admitted(topic, [peer]).await.is_empty() {
            Err(NoStanding { peer, topic })
        } else {
            Ok(())
        }
    }
}

impl<K, N> EphemeralPolicy<Sendable> for KeylineEphemeralPolicy<K, N>
where
    K: Keyline<Sendable> + Send + Sync,
    K::Error: std::fmt::Debug,
    N: Directory + Send + Sync,
{
    type SubscribeDisallowed = NoStanding;
    type PublishDisallowed = NoStanding;

    fn authorize_subscribe(
        &self,
        peer: PeerId,
        id: Topic,
    ) -> BoxFuture<'_, Result<(), NoStanding>> {
        self.authorize(peer, id).boxed()
    }

    fn authorize_publish(&self, peer: PeerId, id: Topic) -> BoxFuture<'_, Result<(), NoStanding>> {
        self.authorize(peer, id).boxed()
    }

    fn filter_authorized_subscribers(
        &self,
        id: Topic,
        peers: Vec<PeerId>,
    ) -> BoxFuture<'_, Vec<PeerId>> {
        self.admitted(id, peers).boxed()
    }
}

/// What a document topic's payload is on the wire: the epoch it is sealed in, then the sealed
/// bytes (see [`seal`]).
const ENVELOPE_VERSION: u8 = 1;

/// A sealed payload is padded to a multiple of this, so the ciphertext's length says the payload
/// is "a few hundred bytes" and no more (a cursor and a typing indicator are alike).
const PAD_TO: usize = 256;

/// The bytes the sealed payload is bound to: a payload moved to another topic or another epoch
/// does not open.
fn associated_data(topic: Topic, epoch: EpochId) -> Vec<u8> {
    let mut data = Vec::with_capacity(32 + EpochId::LEN);
    data.extend_from_slice(topic.as_bytes());
    data.extend_from_slice(epoch.as_bytes());
    data
}

/// Seal `payload` for the members of the document `topic` names, under `keyed`, the key of its
/// current epoch: `version(1) ‖ epoch(64) ‖ nonce(24) ‖ ciphertext ‖ tag(16)`. What is sealed is
/// a random `salt` (the caller's draw), the payload's length and the payload, zero padded to a
/// multiple of [`PAD_TO`]. The salt makes two sealings of one payload differ, which the cipher's
/// synthetic nonce (derived from what it seals) would not.
pub(crate) fn seal(topic: Topic, keyed: &EpochKey, payload: &[u8], salt: [u8; 16]) -> Vec<u8> {
    let length = u32::try_from(payload.len()).expect("a payload is under 4 GiB");
    let mut plain = Vec::with_capacity(16 + 4 + payload.len() + PAD_TO);
    plain.extend_from_slice(&salt);
    plain.extend_from_slice(&length.to_le_bytes());
    plain.extend_from_slice(payload);
    plain.resize(plain.len().next_multiple_of(PAD_TO), 0);
    let sealed = keyed
        .key
        .try_seal(&plain, &associated_data(topic, keyed.epoch))
        .expect("sealing under a fresh key does not fail");
    let mut envelope = Vec::with_capacity(1 + EpochId::LEN + sealed.len());
    envelope.push(ENVELOPE_VERSION);
    envelope.extend_from_slice(keyed.epoch.as_bytes());
    envelope.extend_from_slice(&sealed);
    envelope
}

/// The epoch an envelope says it is sealed in, or `None` if it is not an envelope. Nothing is
/// authenticated yet: the id is what names the key [`open`] needs.
pub(crate) fn epoch_of(envelope: &[u8]) -> Option<EpochId> {
    let (&version, rest) = envelope.split_first()?;
    if version != ENVELOPE_VERSION {
        return None;
    }
    let epoch = rest.get(..EpochId::LEN)?;
    Some(EpochId::from_bytes(
        epoch.try_into().expect("a slice of the epoch's length"),
    ))
}

/// The payload `envelope` seals, opened with `key`, the key of the epoch [`epoch_of`] named; or
/// `None` if it does not authenticate under it for this topic, or is not one [`seal`] made.
pub(crate) fn open(
    topic: Topic,
    epoch: EpochId,
    key: &SymmetricKey,
    envelope: &[u8],
) -> Option<Vec<u8>> {
    let sealed = envelope.get(1 + EpochId::LEN..)?;
    let plain = key.try_open(sealed, &associated_data(topic, epoch)).ok()?;
    let length = u32::from_le_bytes(plain.get(16..20)?.try_into().ok()?);
    let payload = plain.get(20..20 + usize::try_from(length).ok()?)?;
    Some(payload.to_vec())
}

/// Why a payload on a document's topic was not sent.
#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    /// This hive holds no key for the document's current epoch, so a payload cannot be sealed
    /// for its members, and one is never sent in the clear. A hive that has just been through a
    /// membership change of the document has none until someone writes the document again (the
    /// write is what rotates the group secret); a hive that has not joined the document has none
    /// either. Publishing is best effort and not retried: try again after the next write.
    #[error("no key for the current epoch of the document of topic {topic}")]
    NoKey { topic: Topic },
}

enum Command {
    Register {
        id: u64,
        filter: Filter,
        events: Sender<Event>,
        registered: oneshot::Sender<()>,
    },
    Unregister {
        id: u64,
    },
}

/// The handle: publish, subscribe, and tell it about new connections. Cheap to clone.
pub struct Ephemeral<C: Clone + 'static, P: EphemeralPolicy<Sendable>, Sp> {
    handler: EphemeralHandler<Sendable, C, P, WallClock, Sp>,
    signer: MemorySigner,
    commands: Sender<Command>,
    next_id: Arc<AtomicU64>,
    /// The stamp of a published message, and where its dedup nonce comes from.
    wall: WallClock,
    rng: big_automata::kit::Rng,
}

impl<C, P, Sp> Clone for Ephemeral<C, P, Sp>
where
    C: Clone + 'static,
    P: EphemeralPolicy<Sendable> + Clone,
    Sp: Clone,
{
    fn clone(&self) -> Self {
        Self {
            handler: self.handler.clone(),
            signer: self.signer.clone(),
            commands: self.commands.clone(),
            next_id: Arc::clone(&self.next_id),
            wall: self.wall.clone(),
            rng: self.rng.clone(),
        }
    }
}

impl<C, P, Sp> Ephemeral<C, P, Sp>
where
    C: Connection<Sendable, EphemeralMessage> + Clone + Send + Sync + 'static,
    P: EphemeralPolicy<Sendable> + Clone + Send + Sync + 'static,
    P::SubscribeDisallowed: Send + 'static,
    P::PublishDisallowed: Send + 'static,
    <C as Connection<Sendable, EphemeralMessage>>::SendError: Send + 'static,
    Sp: Spawn<Sendable> + Clone + Send + Sync + 'static,
{
    /// The handle over `handler` (which signs as `signer`, the node's own signer, so a
    /// subscriber's sender filter names this node's `PeerId`), and the future that routes the
    /// handler's `events` to subscriptions. The caller spawns the future and owns its lifetime.
    pub fn new(
        handler: EphemeralHandler<Sendable, C, P, WallClock, Sp>,
        signer: MemorySigner,
        events: Receiver<EphemeralEvent>,
        wall: WallClock,
        rng: big_automata::kit::Rng,
    ) -> (Self, impl Future<Output = ()> + Send + use<C, P, Sp>) {
        let (commands, command_rx) = async_channel::unbounded();
        let router = route(handler.clone(), events, command_rx);
        let this = Self {
            handler,
            signer,
            commands,
            next_id: Arc::new(AtomicU64::new(0)),
            wall,
            rng,
        };
        (this, router)
    }

    /// Send `payload` to the peers subscribed to `topic`. Nothing says whether any heard it.
    pub async fn publish(&self, topic: Topic, payload: Vec<u8>) {
        let payload = EphemeralPayload {
            id: topic,
            nonce: self.rng.u64(),
            timestamp: self.wall.now(),
            payload,
        };
        let signed = Signed::seal::<Sendable, _>(&self.signer, payload).await;
        self.handler
            .publish(EphemeralMessage::Ephemeral(Box::new(signed.into_signed())))
            .await;
    }

    /// Listen to `filter`. Once this returns, the subscription has been registered with the
    /// router and a subscribe has been sent to every connected peer (a peer that connects later
    /// is sent it by [`peer_connected`](Self::peer_connected)).
    pub async fn subscribe(&self, filter: Filter) -> Subscription {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (events, events_rx) = async_channel::unbounded();
        let (registered, registered_rx) = oneshot::channel();
        self.commands
            .send(Command::Register {
                id,
                filter,
                events,
                registered,
            })
            .await
            .expect("the ephemeral router outlives its handles");
        registered_rx
            .await
            .expect("the ephemeral router answers a registration");
        Subscription {
            id,
            commands: self.commands.clone(),
            events: events_rx,
        }
    }

    /// Judge again the inbound subscriptions to `topics` that the policy refused (see
    /// [`EphemeralHandler::reevaluate`]).
    pub async fn reevaluate(&self, topics: Vec<Topic>) {
        self.handler.reevaluate(topics).await;
    }

    /// Send the newly connected `session` our current subscriptions, so that it relays to us.
    pub async fn peer_connected(&self, session: Session) {
        self.handler.subscribe_peer(session).await;
    }
}

/// A subscription: the events of one [`Filter`]. Dropping it unsubscribes.
pub struct Subscription {
    id: u64,
    commands: Sender<Command>,
    events: Receiver<Event>,
}

impl Subscription {
    /// The next matching event, or `None` once the router has ended.
    pub async fn recv(&self) -> Option<Event> {
        self.events.recv().await.ok()
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // The router ends first at shutdown (see "Shutdown" in the module docs), and then there
        // is nothing to unsubscribe from.
        self.commands
            .try_send(Command::Unregister { id: self.id })
            .ok();
    }
}

/// The router: owns the listeners, subscribes the handler to a topic when its first listener
/// arrives and unsubscribes when its last one leaves, and delivers each event to the listeners
/// whose filter it matches. Events come first when both are ready, so a registration never
/// overtakes an event that was already delivered to the node.
async fn route<C, P, Sp>(
    handler: EphemeralHandler<Sendable, C, P, WallClock, Sp>,
    events: Receiver<EphemeralEvent>,
    commands: Receiver<Command>,
) where
    C: Connection<Sendable, EphemeralMessage> + Clone + Send + Sync + 'static,
    P: EphemeralPolicy<Sendable> + Send + Sync,
{
    let mut listeners: BTreeMap<u64, (Filter, Sender<Event>)> = BTreeMap::new();
    let mut topics: BTreeMap<Topic, usize> = BTreeMap::new();
    loop {
        let mut gone = BTreeSet::new();
        select_biased! {
            event = events.recv().fuse() => {
                let Ok(event) = event else { return };
                let event = Event {
                    topic: event.id,
                    sender: event.sender,
                    nonce: event.nonce,
                    payload: event.payload,
                };
                for (id, (filter, tx)) in &listeners {
                    // A closed receiver is a subscription dropped before its `Unregister` was
                    // handled: that is the signal to forget it.
                    if filter.matches(&event) && tx.try_send(event.clone()).is_err() {
                        gone.insert(*id);
                    }
                }
            }
            command = commands.recv().fuse() => {
                match command {
                    Err(_) => return,
                    Ok(Command::Register { id, filter, events, registered }) => {
                        let count = topics.entry(filter.topic).or_default();
                        *count += 1;
                        let first = *count == 1;
                        listeners.insert(id, (filter, events));
                        if first {
                            handler.subscribe(nonempty![filter.topic]).await;
                        }
                        registered
                            .send(())
                            .expect("a subscriber waits for its registration");
                    }
                    Ok(Command::Unregister { id }) => {
                        gone.insert(id);
                    }
                }
            }
        }
        for id in gone {
            let Some((filter, _)) = listeners.remove(&id) else {
                continue;
            };
            let count = topics
                .get_mut(&filter.topic)
                .expect("a listener's topic is counted");
            *count -= 1;
            if *count == 0 {
                topics.remove(&filter.topic);
                handler.unsubscribe(nonempty![filter.topic]).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keyed(byte: u8, epoch: u8) -> EpochKey {
        EpochKey {
            epoch: EpochId::from_bytes([epoch; EpochId::LEN]),
            key: SymmetricKey::from([byte; 32]),
        }
    }

    #[test]
    fn a_payload_opens_with_the_key_of_the_epoch_it_names_and_only_there() {
        let topic = Topic::new([7; 32]);
        let keyed = keyed(1, 2);
        let envelope = seal(topic, &keyed, b"cursor at 12", [0; 16]);

        let epoch = epoch_of(&envelope).expect("an envelope names its epoch");
        assert_eq!(epoch, keyed.epoch);
        assert_eq!(
            open(topic, epoch, &keyed.key, &envelope).as_deref(),
            Some(&b"cursor at 12"[..])
        );
        assert_eq!(
            open(topic, epoch, &SymmetricKey::from([9; 32]), &envelope),
            None,
            "another epoch's key does not open it"
        );
        assert_eq!(
            open(Topic::new([8; 32]), epoch, &keyed.key, &envelope),
            None,
            "a payload moved to another topic does not open"
        );
        assert_eq!(
            open(
                topic,
                EpochId::from_bytes([3; EpochId::LEN]),
                &keyed.key,
                &envelope
            ),
            None,
            "nor does one that claims another epoch"
        );
    }

    #[test]
    fn a_tampered_or_truncated_envelope_does_not_open() {
        let topic = Topic::new([7; 32]);
        let keyed = keyed(1, 2);
        let envelope = seal(topic, &keyed, b"typing", [0; 16]);
        for at in 1 + EpochId::LEN..envelope.len() {
            let mut altered = envelope.clone();
            altered[at] ^= 1;
            assert_eq!(open(topic, keyed.epoch, &keyed.key, &altered), None, "{at}");
        }
        assert_eq!(
            open(
                topic,
                keyed.epoch,
                &keyed.key,
                &envelope[..envelope.len() - 1]
            ),
            None
        );
        assert_eq!(epoch_of(&[]), None);
        assert_eq!(epoch_of(&[ENVELOPE_VERSION; 10]), None, "too short");
        let mut other_version = envelope;
        other_version[0] = 2;
        assert_eq!(epoch_of(&other_version), None);
    }

    #[test]
    fn payloads_are_padded_and_salted_and_say_nothing_of_their_content() {
        let topic = Topic::new([7; 32]);
        let keyed = keyed(1, 2);
        let short = seal(topic, &keyed, b"a", [0; 16]);
        let longer = seal(topic, &keyed, &[b'a'; 200], [0; 16]);
        assert_eq!(
            short.len(),
            longer.len(),
            "two payloads of a few bytes are the same size"
        );
        assert_eq!(
            (short.len() - 1 - EpochId::LEN - 24 - 16) % PAD_TO,
            0,
            "the sealed plaintext is a whole number of pads"
        );
        assert_ne!(
            seal(topic, &keyed, b"a", [1; 16]),
            short,
            "the same payload sealed twice differs"
        );
        assert!(
            !longer.windows(8).any(|w| w == [b'a'; 8]),
            "the payload is not in the envelope"
        );
        let empty = seal(topic, &keyed, b"", [0; 16]);
        assert_eq!(
            open(topic, keyed.epoch, &keyed.key, &empty).as_deref(),
            Some(&b""[..])
        );
    }
}
