//! Ephemeral topics: fire-and-forget pub/sub between the hives that are connected to each other,
//! over subduction's `subduction_ephemeral`. It is a feature for the users of a hive (presence,
//! cursors, typing indicators), not part of the sync machinery: [`sync`](crate::sync) never uses
//! it to learn that something changed, and nothing here is persisted.
//!
//! # The surface
//!
//! [`Ephemeral::publish`] sends a payload on a [`Topic`] (an opaque 32 bytes, not tied to any
//! document); [`Ephemeral::subscribe`] opens a [`Subscription`] on a [`Filter`], which is a topic
//! and optionally one sender, and yields the matching [`Event`]s. A sender is the peer that
//! signed the message, not the peer that relayed it, and the signature is verified before
//! anything is delivered. Our own publications are never delivered back to us.
//!
//! # Who may publish and receive: the same rule as `big_repo`
//!
//! `big_repo` ran its ephemeral handler with `OpenEphemeralPolicy` and nothing else: there was no
//! check tied to a document's members. The hive keeps that rule, so the answer is: **any peer
//! that holds an authenticated connection to us may subscribe to and publish on any topic**, and
//! a connection itself is gated only by [`KeylinePolicy::authorize_connect`](crate::sync::KeylinePolicy)
//! (any valid identifier). The rule is a type parameter of [`Ephemeral`] (`P`,
//! subduction's `EphemeralPolicy`), asked when a peer subscribes and again before every fan-out,
//! so a stricter rule is one more policy and not a change here; [`OpenEphemeralPolicy`] is the
//! one the hive runs today. Because a topic names no document, a Keyline standing cannot be
//! asked of it without first deciding what a topic is, which is not decided here.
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
//! # Wiring
//!
//! Ephemeral messages share the connection with sync messages, so the node speaks [`Wire`], an
//! envelope of the two, and its handler is a [`ComposedHandler`] of the sync handler and the
//! ephemeral one, built inside `SubductionBuilder::build_composed` (which hands out the sync
//! handler's `connections`, the map the ephemeral handler fans out over):
//!
//! 1. `build_composed` with `|sync| { let (handler, events) = EphemeralHandler::new(
//!    sync.connections(), policy, EphemeralConfig::default(), WallClock, spawner); (Arc::new(
//!    ComposedHandler::new(Shared(sync), handler.clone())), (handler, events)) }`;
//! 2. [`Ephemeral::new`] over that handler, the node's signer and the events, which returns the
//!    handle and the future that routes events to subscriptions: the embedder spawns it, as it
//!    does the node's listener and manager futures (this crate owns no runtime);
//! 3. after every `add_connection`, [`Ephemeral::peer_connected`] with the new session, which
//!    sends that peer our current subscriptions (the Hub's session wiring calls it).
//!
//! # Shutdown
//!
//! The routing future ends when the handler's event channel closes or every handle is dropped. A
//! [`Subscription`] unsubscribes its topic by command to that future when dropped, so one that
//! outlives the future has nothing left to tell, which is not an error.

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
use futures::select_biased;
use nonempty::nonempty;
use sedimentree_core::codec::decode::Decode;
use sedimentree_core::codec::encode::Encode;
use sedimentree_core::codec::error::DecodeError;
use sedimentree_core::codec::error::InvalidSchema;
use sedimentree_core::id::SedimentreeId;
use subduction_core::authenticated::Authenticated;
use subduction_core::connection::Connection;
use subduction_core::connection::message::BatchSyncResponse;
use subduction_core::connection::message::MESSAGE_SCHEMA;
use subduction_core::connection::message::SyncMessage;
use subduction_core::connection::message::TryAsBatchSyncResponse;
use subduction_core::connection::message::TryAsSubscribeRequest;
use subduction_core::handler::Handler;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::remote_heads::RemoteHeads;
use subduction_core::remote_heads::RemoteHeadsNotifier;
use subduction_core::spawn::Spawn;
use subduction_core::timestamp::TimestampSeconds;
use subduction_crypto::signed::Signed;
use subduction_crypto::signer::memory::MemorySigner;
use subduction_ephemeral::clock::Clock;
use subduction_ephemeral::config::EphemeralEvent;
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_ephemeral::message::EPHEMERAL_SCHEMA;
use subduction_ephemeral::message::EphemeralMessage;
use subduction_ephemeral::message::EphemeralPayload;
use subduction_ephemeral::policy::EphemeralPolicy;
use tokio::sync::oneshot;

pub use subduction_ephemeral::composed::ComposedHandler;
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

/// The two message families a hive's connection carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Wire {
    Sync(Box<SyncMessage>),
    Ephemeral(EphemeralMessage),
}

impl From<SyncMessage> for Wire {
    fn from(message: SyncMessage) -> Self {
        Self::Sync(Box::new(message))
    }
}

impl From<EphemeralMessage> for Wire {
    fn from(message: EphemeralMessage) -> Self {
        Self::Ephemeral(message)
    }
}

impl TryAsBatchSyncResponse for Wire {
    fn try_as_batch_sync_response(&self) -> Option<&BatchSyncResponse> {
        match self {
            Self::Sync(message) => message.try_as_batch_sync_response(),
            Self::Ephemeral(_) => None,
        }
    }
}

impl TryAsSubscribeRequest for Wire {
    fn try_as_subscribe_request(&self) -> Option<SedimentreeId> {
        match self {
            Self::Sync(message) => message.try_as_subscribe_request(),
            Self::Ephemeral(_) => None,
        }
    }
}

impl Encode for Wire {
    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Sync(message) => Encode::encode(message.as_ref()),
            Self::Ephemeral(message) => message.encode(),
        }
    }

    fn encoded_size(&self) -> usize {
        match self {
            Self::Sync(message) => message.encoded_size(),
            Self::Ephemeral(message) => message.encoded_size(),
        }
    }
}

impl Decode for Wire {
    /// The schema (4 bytes) and the total size (4 bytes).
    const MIN_SIZE: usize = 8;

    fn try_decode(buf: &[u8]) -> Result<Self, DecodeError> {
        let schema: [u8; 4] = buf
            .get(0..4)
            .and_then(|schema| schema.try_into().ok())
            .ok_or(DecodeError::MessageTooShort {
                type_name: "Wire schema",
                need: 4,
                have: buf.len(),
            })?;
        match schema {
            MESSAGE_SCHEMA => SyncMessage::try_decode(buf).map(Self::from),
            EPHEMERAL_SCHEMA => EphemeralMessage::try_decode(buf).map(Self::from),
            got => Err(InvalidSchema {
                expected: MESSAGE_SCHEMA,
                got,
            }
            .into()),
        }
    }
}

impl subduction_ephemeral::composed::WireEnvelope for Wire {
    fn dispatch(self) -> subduction_ephemeral::composed::Dispatched {
        match self {
            Self::Sync(message) => subduction_ephemeral::composed::Dispatched::Sync(message),
            Self::Ephemeral(message) => {
                subduction_ephemeral::composed::Dispatched::Ephemeral(message)
            }
        }
    }
}

/// The sync handler `build_composed` hands out is an `Arc`, which is not itself a `Handler`: this
/// is the `Handler` that [`ComposedHandler`] can hold.
pub struct Shared<H>(pub Arc<H>);

impl<H, C> Handler<Sendable, C> for Shared<H>
where
    H: Handler<Sendable, C, Message = SyncMessage> + Send + Sync,
    C: Clone + 'static,
{
    type Message = SyncMessage;
    type HandlerError = H::HandlerError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<C, Sendable>,
        message: SyncMessage,
    ) -> <Sendable as future_form::FutureForm>::Future<'a, Result<(), Self::HandlerError>> {
        self.0.handle(conn, message)
    }

    fn on_peer_disconnect(
        &self,
        session: Session,
    ) -> <Sendable as future_form::FutureForm>::Future<'_, ()> {
        self.0.on_peer_disconnect(session)
    }
}

impl<H: RemoteHeadsNotifier> RemoteHeadsNotifier for Shared<H> {
    fn notify_remote_heads(&self, id: SedimentreeId, peer: PeerId, heads: RemoteHeads) {
        self.0.notify_remote_heads(id, peer, heads);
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
