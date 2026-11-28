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
//!   fetch its tree, and payloads are **not encrypted**, so they are readable by a relay.
//!   Anything a reader alone should see does not belong in a payload.
//! - A subscribe is judged when it arrives. A peer whose grant has not reached us yet (the
//!   keyhive round that carries it is still running) is refused, and the subscriber is not told
//!   to try again: it resubscribes (drops its [`Subscription`] and opens another) once it holds
//!   the grant. A document we have not learned of is open until we do, and the fan-out check
//!   covers the gap.
//! - Publishing is not checked at the publisher; its peers refuse what its standing does not
//!   allow, so a non-member's publication is dropped by every hive that knows the document.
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
//! A peer handles each frame of a connection as a task of its own, so frames are not handled in
//! the order they were sent. A listener that is dropped and replaced at once sends an unsubscribe
//! and a subscribe that can be handled the other way round, which leaves the peer unsubscribed
//! and the new listener deaf; one that waits a moment between the two (longer than a peer takes
//! to handle a frame) is safe. This is subduction's dispatch, not something this module can undo.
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
use subduction_ephemeral::config::EphemeralEvent;
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_ephemeral::message::EphemeralMessage;
use subduction_ephemeral::message::EphemeralPayload;
use subduction_ephemeral::policy::EphemeralPolicy;
use subduction_keyhive::policy::peer_identifier;
use tokio::sync::oneshot;

use crate::translate::Directory;

pub use subduction_ephemeral::config::EphemeralConfig;
pub use subduction_ephemeral::policy::OpenEphemeralPolicy;
pub use subduction_ephemeral::topic::Topic;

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

/// The wall clock the ephemeral handler stamps and checks message ages with. It is `web_time`'s,
/// because `std::time::SystemTime` panics on `wasm32-unknown-unknown`.
#[derive(Debug, Clone, Copy)]
pub struct WallClock;

impl Clock for WallClock {
    fn now(&self) -> TimestampSeconds {
        let since_epoch = web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .expect("the system clock is after the Unix epoch");
        TimestampSeconds::new(since_epoch.as_secs())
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
}

impl<K, N> KeylineEphemeralPolicy<K, N> {
    pub fn new(keyline: K, docs: N) -> Self {
        Self { keyline, docs }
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
        let Some(doc) = self.docs.doc_of(SedimentreeId::from(topic)) else {
            return peers.collect();
        };
        let subject = self.docs.names(doc).keyhive.into();
        let mut admitted = Vec::with_capacity(peers.size_hint().0);
        for peer in peers {
            let Ok(audience) = peer_identifier(peer) else {
                continue;
            };
            let power = self
                .keyline
                .effective_power(subject, audience)
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "a keyline query failed while authorizing {peer:?} on {topic}: {error:?}"
                    )
                });
            if crate::sync::serves(power.value) {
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
    ) -> (Self, impl Future<Output = ()> + Send + use<C, P, Sp>) {
        let (commands, command_rx) = async_channel::unbounded();
        let router = route(handler.clone(), events, command_rx);
        let this = Self {
            handler,
            signer,
            commands,
            next_id: Arc::new(AtomicU64::new(0)),
        };
        (this, router)
    }

    /// Send `payload` to the peers subscribed to `topic`. Nothing says whether any heard it.
    pub async fn publish(&self, topic: Topic, payload: Vec<u8>) {
        let payload = EphemeralPayload {
            id: topic,
            nonce: rand08::random(),
            timestamp: WallClock.now(),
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
