//! The hive's serving nodes: a subduction node over the hive's stores, the keyhive protocol running on it
//! over the one keyhive instance the driver owns, and the Hub's keyhive rounds ([`NetRounds`])
//! that drive the protocol.
//!
//! # Opening a hive is not serving it
//!
//! [`BigHive::open`] starts no node: a hive opened and never served reads, writes and queries its
//! own documents with no network, no identity beyond its keyhive individuals, no rounds and no
//! peers (a checkout that is not the one that syncs, in the words of the multiprocessing entry of
//! the dev log). A node is a separate start with its own shutdown, over the one store and Keyline
//! graph, and each runs on an endpoint of its own: **never more than one node identity on one
//! endpoint**.
//!
//! - [`BigHive::serve`] is the node of one registered individual of the hive
//!   ([`BigHive::register_individual`]), whose key is also the subduction principal its sessions
//!   sign as. It runs everything below: the keyhive rounds, the content path and the Hub's
//!   peering and standing, for the individual's views of documents. The policy serves a request
//!   only when the requestor and the individual both hold [`serves`](crate::sync::serves)-level
//!   standing over the document. Any number run at once, one per individual.
//!   **A relay is such an individual**, one that holds only `Relay` standing: it stores and
//!   forwards the ciphertext its peers publish (the tree objects it replays carry sedimentree
//!   heads, which need no key) and never starts a Document for what it cannot read. It is an
//!   individual like any other, with keyhive secrets of its own. One peer may connect to several
//!   individuals of a hive at once (P9): the Hub keys connections, rounds and sessions by
//!   `(peer, principal)`, so each is independent of the others.
//!
//! # What the embedder brings: a transport, at connect and accept only
//!
//! [`ServingNode::connect`] and [`ServingNode::accept`] take one byte transport (subduction's
//! `Transport`) already open to the peer, run subduction's signed handshake over it as the node's
//! principal, and make the result a session. Nothing else of the hive names a transport: it is
//! erased there ([`Link`]) so the hive, its handler stack and its handles stay one type whatever
//! the embedder connects over (iroh, a websocket, an in-process channel in tests).
//!
//! The embedder also asks the node before it reads an arriving connection ([`ServingNode::admit`]),
//! which bounds the connections a node accepts ([`AcceptLimits`](super::AcceptLimits), see the
//! `admission` module): the total before the handshake, each remote node after it.
//!
//! # One handler stack
//!
//! The hive's own node is `SubductionBuilder::build_composed` over the hive's sedimentree store, served by
//! [`KeylinePolicy`], with a [`WireHandler`] of three families: sync, keyhive and ephemeral. The
//! keyhive handler runs the fork's `KeyhiveProtocol` over [`Access`], the keyhive driver's
//! [`KeyhiveAccess`], with [`NoStorage`]: the hive's database is the durable copy of what a round
//! ingests, so the protocol keeps no second one. The ephemeral handler runs the
//! [`KeylineEphemeralPolicy`] and its [`Ephemeral`] handle is [`ServingNode::ephemeral`]: it is
//! per node because it rides the node's connections and signs as the node's identity, and the
//! node tells each new session our subscriptions ([`Ephemeral::peer_connected`]).
//!
//! # Sessions and introductions
//!
//! A connection is one keyhive session ([`Sessions`], which also tells the driver) and one Hub
//! peer (the subduction peer id; the principal is always ours, the node's). An embedder can take
//! a peer's keyhive card out of band with [`BigHive::receive_keyhive_contact_card`], before or after
//! connecting. It is taken under [`OUT_OF_BAND`], a session no connection has. A wire card is
//! taken under its peer's live session and wakes the hive's rounds only after it commits.
//!
//! **A connection that Subduction holds has its keyhive session registered.** The keyhive handler's
//! table of sessions is what a reply, and a round we start, are sent through, and a frame that finds
//! none is a dispatch error, which makes Subduction drop the connection with its transport up (and
//! nothing connects it again). The orders that can break it are the peer's frame arriving between
//! Subduction taking the connection and the registration in `Lifecycle::established`, and a report of
//! the session's earlier connection ending arriving between a new connection and its registration.
//! The handler registers a connected session on any frame, and removes one only if, under the lock
//! of Subduction's connection map, it has no connection. Pinned by
//! `tests::nodes::sim::tests::a_round_before_the_acceptors_registration_is_answered_on_the_simulated_network`
//! (a gate holds the registration while the peer's first round arrives).
//!
//! # The rounds
//!
//! The Hub starts a round with a peer when the peer connects and whenever our keyhive committed
//! events the peer may be interested in ([`Notice::Notify`](crate::keyhive_driver::Notice), forwarded
//! by the notice pump as [`HubHandle::keyhive_changed`]). [`NetRounds::round`] is one:
//!
//! 1. a peer we hold no card of fails the round without sending anything. Keyhive's own answer to
//!    a peer it does not know is to ask it for its card, and the cards are the embedder's;
//! 2. otherwise the protocol starts a full round ([`SyncMode::Full`]) with the peer, and the round
//!    is over when the peer's reply has landed and its events are ingested
//!    ([`MessageOutcome::answered`], which the handler's observer, [`Waits`], hears);
//! 3. a frame of the peer's that fails in the handler fails the round that was waiting on it.
//!
//! A round covers no admission yet (the hive has no admission stream, so it ends `Done(0)`).
//!
//! # One loop owns the connections
//!
//! A connection is made a session, ended, or closed only by the node's own loop (`node_pump`), one
//! [`Command`] at a time: [`ServingNode::connect`], [`accept`](ServingNode::accept) and
//! [`close_connection`](ServingNode::close_connection) send the loop a command and wait for its
//! answer, and a link that reports its end sends one too. So an end reported while its connection
//! is still being registered is applied after the registration and not into it, with no lock to
//! order the two, and the loop owns what the registration builds (the content drivers, the
//! connection handles) without sharing it.
//!
//! # Connection management is the layer above's
//!
//! The hive makes sessions of the connections it is handed and reports their ends; it does not
//! decide how many transports a peer should have, nor close one on its own account. (The old
//! `big_repo` closed connections inside the hub because it had no protocol for replacing one;
//! that is not ported. The operator's ruling: connections are managed by a layer above the hive,
//! with per-peer replacement in the API, and closing does not happen inside it.) The API is
//! [`ServingNode::connections`], [`ServingNode::replace`] and [`ServingNode::close_connection`],
//! and the laws:
//!
//! 1. **Who closes a transport.** The hive closes a connection's transport only when the caller
//!    asks for exactly that ([`ServingNode::close_connection`], ended [`Ended::Closed`], and
//!    [`ServingNode::shutdown`], which disconnects what it still holds). Every other end
//!    ([`Ended::Transport`], [`Ended::SessionDropped`], [`Ended::Replaced`]) leaves the transport as
//!    it is: it is the embedder's, and `ended` is the cue to close it. A zombie (a transport up
//!    with no session over it) is prevented by the embedder closing on `ended`, as
//!    `big_hive_iroh` does.
//! 2. **A session drop is reported, not acted on.** Subduction dropping a session with the
//!    transport up ends every connection of the peer with [`Ended::SessionDropped`], and the
//!    transport stays up.
//! 3. **Replacement leaves no gap.** [`ServingNode::replace`] `(old, new)` makes `new` the peer's
//!    current connection (the Hub's session and the content driver move to it, the new driver
//!    starting before the old stops) and only then ends `old` with [`Ended::Replaced`]. At no
//!    moment does the peer have no session, whichever of the two was the newer.
//! 4. **The hive chooses nothing.** A new connection of a peer becomes current on arrival and
//!    ends no other (see [`Lifecycle::established`]: two nodes that dial each other at once see
//!    the pair finish in orders of their own, so any rule the hive applied to "the older" would
//!    have each side end what the other kept). Which connection should stand, and the closing of
//!    the others, is the embedder's, through [`ServingNode::connections`] (the current one last)
//!    and [`ServingNode::replace`].
//!
//! # Losing a peer
//!
//! The composed handler is wrapped in [`Hooked`], which tells the notice pump which session
//! subduction dropped. The pump ends the keyhive session and tells the Hub the peer is gone,
//! unless the session already connected again.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use big_automata::sessions::interest::Tier;
use big_automata_rpc_core::ObjKey;
use big_automata_rpc_core::PartKey;
use dupe::Dupe;
use future_form::Sendable;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::stream::AbortHandle;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;
use subduction_composed::Shared;
use subduction_composed::WireHandler;
use subduction_core::authenticated::Authenticated;
use subduction_core::effects::config::Config as NodeConfig;
use subduction_core::handler::Handler;
use subduction_core::handler::sync::SyncHandler;
use subduction_core::handshake;
use subduction_core::handshake::Handshake;
use subduction_core::handshake::audience::Audience;
use subduction_core::peer::id::PeerId;
use subduction_core::peer::session::Session;
use subduction_core::remote_heads::RemoteHeads;
use subduction_core::remote_heads::RemoteHeadsNotifier;
use subduction_core::subduction::QueueCapacities;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::transport::Transport;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::nonce::Nonce;
use subduction_crypto::signer::memory::MemorySigner as SubductionSigner;
use subduction_ephemeral::clock::Clock as _;
use subduction_ephemeral::handler::EphemeralHandler;
use subduction_keyhive::KeyhiveAccess;
use subduction_keyhive::KeyhivePeerId;
use subduction_keyhive::MessageOutcome;
use subduction_keyhive::NoStorage;
use subduction_keyhive::SyncMode;
use subduction_keyhive::handler::KeyhiveHandler;
use subduction_keyhive::handler::OutcomeObserver;
use tokio::sync::watch;

use super::BigHive;
use super::connection::Connection;
use super::connection::Ended;
use super::content::Backoff;
use super::content::Content;
use super::content::Drivers;
use super::content::PeerRpc;
use super::directory::DocDirectory;
use super::directory::NodeDocs;
use crate::GroupPartPolicy;
use crate::HIVE_DOCS;
use crate::HivePartStore;
use crate::coordinator::DocId;
use crate::ephemeral;
use crate::ephemeral::Ephemeral;
use crate::ephemeral::EphemeralConfig;
use crate::ephemeral::Filter;
use crate::ephemeral::KeylineEphemeralPolicy;
use crate::ephemeral::PublishError;
use crate::ephemeral::Subscription;
use crate::ephemeral::Topic;
use crate::ephemeral::WallClock;
use crate::facade::spawn::NodeSpawn;
use crate::hub::RoundFailure;
use crate::hub::Subject;
use crate::hub::driver::HubHandle;
use crate::hub::driver::Network;
use crate::hub::driver::Peering;
use crate::hub::driver::Rounds;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;
use crate::keyhive_driver::Access;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::KeyUnavailable;
use crate::keyhive_driver::MembershipError;
use crate::keyhive_driver::Sessions;
use crate::keyhive_driver::WeakHandle;
use crate::sedimentree::SedimentreeStore;
use crate::sync::KeylinePolicy;
use crate::sync::Timer;
use crate::translate::Directory as _;

/// The session a contact card taken out of band is held under: no connection has it
/// ([`Sessions`] counts from 1).
pub(super) const OUT_OF_BAND: SessionId = 0;

/// How far a peer's clock may be from ours at a handshake.
const MAX_DRIFT: Duration = Duration::from_secs(600);

/// Bound and decode welcome proof events before handing them to the keyhive driver.
fn decode_welcome_events<'a>(
    events: impl IntoIterator<Item = &'a [u8]>,
) -> Result<
    Vec<keyhive_core::event::static_event::StaticEvent<crate::keyhive_driver::Ref>>,
    MembershipError,
> {
    /// An event is a signed delegation, CGKA operation, or prekey operation, well under this.
    const MAX_EVENT_BYTES: usize = 16 * 1024;
    let mut decoded = Vec::new();
    for bytes in events {
        if decoded.len() == crate::keyhive_driver::WELCOME_MAX_EVENTS
            || bytes.len() > MAX_EVENT_BYTES
        {
            return Err(MembershipError::NotAProof);
        }
        decoded.push(
            <keyhive_core::event::static_event::StaticEvent<crate::keyhive_driver::Ref> as keyhive_codec::traits::Decode>::decode(bytes)
                .map_err(|_| MembershipError::NotAProof)?,
        );
    }
    Ok(decoded)
}

/// Why a connection was not made.
#[derive(Debug, thiserror::Error)]
pub enum NetError {
    /// The handshake failed: the transport broke, or the peer is not who the dial named, or the
    /// peer refused us.
    #[error("the handshake failed: {0}")]
    Handshake(String),
    /// The node refused the connection (its policy does not accept the peer).
    #[error("the connection was refused: {0}")]
    Refused(String),
    /// The node accepts no more connections: its total, or this peer's, is held ([`AcceptLimits`](super::AcceptLimits)).
    /// The peer is turned away, and the connections already standing are untouched.
    #[error("the connection was refused, the node is at its limit: {0}")]
    AcceptLimit(String),
}

/// Why [`ServingNode::replace`] changed nothing: a connection it names is over already, which is
/// a race with the transport or the node and not a bug of the caller.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[error("the connection to be replaced or its replacement is over already")]
pub struct ReplaceError;

/// A transport's failure, which is all that is kept of it once the transport is erased.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct LinkError(String);

/// What a [`Link`] erases: `Transport`, with its errors as text.
trait Wires: Send + Sync {
    fn send(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), LinkError>>;
    fn recv(&self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>>;
    fn disconnect(&self) -> BoxFuture<'_, Result<(), LinkError>>;
}

impl<T> Wires for T
where
    T: Transport<Sendable> + Send + Sync,
{
    fn send(&self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), LinkError>> {
        async move {
            self.send_bytes(&bytes)
                .await
                .map_err(|error| LinkError(error.to_string()))
        }
        .boxed()
    }

    fn recv(&self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>> {
        async move {
            self.recv_bytes()
                .await
                .map_err(|error| LinkError(error.to_string()))
        }
        .boxed()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), LinkError>> {
        async move {
            Transport::disconnect(self)
                .await
                .map_err(|error| LinkError(error.to_string()))
        }
        .boxed()
    }
}

/// What a node's pump is told of its connections: they are made, ended and closed on the pump,
/// one at a time, so an end that a link reports while its connection is still being made (the
/// keyhive session, the node, the content driver, the Hub) is applied after it and not into it.
/// The old runtime ran its connection lifecycle on its hub's loop the same way: `ConnEstablished`
/// and `ConnLost` were events the hub handled one at a time (`big_repo/runtime2/messages.rs:397-402`,
/// `close_connection_async` at `runtime2/hub.rs:1702`).
pub(super) enum Command {
    /// One connection ended, by its id: its transport failed or was disconnected. Subduction
    /// says nothing of a connection that is not its peer's last, so the node tells it itself
    /// ([`ConnEnd`]). The text is the transport's own account of why.
    Lost(SessionId, String),
    /// Subduction dropped its last connection with a peer (which it also does for a handler's
    /// failure, with the transport still up): every connection of the session is gone.
    PeerLost(Session),
    /// A frame of a peer's brought keyhive events in (a round's reply, or the events of a round
    /// the peer started): what a peer stands over, in our Keyline, may have moved, so the
    /// subjects the node's individual wants are judged again ([`Waits`]).
    Ingested,
    Select {
        peer: PeerId,
        id: SessionId,
        docs: std::collections::BTreeSet<[u8; 32]>,
        done: oneshot::Sender<bool>,
    },
    /// Make a handshaken connection a session ([`ServingNode::connect`], [`ServingNode::accept`]).
    Establish(Box<Establish>),
    /// Close one connection ([`ServingNode::close_connection`]); answered once its end is applied.
    Close {
        id: SessionId,
        done: oneshot::Sender<()>,
    },
    /// Make `new` the peer's current connection and end `old` ([`ServingNode::replace`]).
    Replace {
        old: SessionId,
        new: SessionId,
        done: oneshot::Sender<Result<(), ReplaceError>>,
    },
    /// The standing connections of a peer ([`ServingNode::connections`]).
    Connections {
        peer: [u8; 32],
        done: oneshot::Sender<Vec<Connection>>,
    },
}

/// A connection to make a session, and where its caller waits for the result.
pub(super) struct Establish {
    authenticated: Authenticated<Conn, Sendable>,
    /// The place under the node's accept limits the connection holds, if the node accepted it.
    admission: Option<super::Admission>,
    rpc: Arc<dyn PeerRpc>,
    end: Arc<ConnEnd>,
    done: oneshot::Sender<Result<Connection, NetError>>,
}

/// How one connection tells the node it ended. It is made before the handshake and named when
/// the connection becomes a session ([`identify`](Self::identify)): a transport that fails in
/// between is reported then. The first failure or disconnect of the [`Link`] ends the connection,
/// and the report is once, whatever fails after.
///
/// It also holds the end the hive applies to the connection ([`finish`](Self::finish), by the
/// node's loop) which the connection's [`Connection::ended`] watches.
pub(super) struct ConnEnd {
    /// Which session this connection is, and why its link failed if it has. The link marks it on
    /// whatever task its transport runs on and the node's loop names it: two sides, each use a
    /// few non-await statements, so a `std` mutex.
    link: Mutex<LinkEnd>,
    lost: async_channel::Sender<Command>,
    over: watch::Sender<Option<Ended>>,
}

#[derive(Default)]
struct LinkEnd {
    id: Option<SessionId>,
    /// Why the link failed or was disconnected, set by the first report.
    failed: Option<String>,
}

impl ConnEnd {
    fn new(lost: async_channel::Sender<Command>) -> Arc<Self> {
        Arc::new(Self {
            link: Mutex::new(LinkEnd::default()),
            lost,
            over: watch::channel(None).0,
        })
    }

    fn tell(&self, id: SessionId, why: String) {
        // the pump holds the receiver until the node's connections have ended
        self.lost
            .try_send(Command::Lost(id, why))
            .expect("the notice pump outlives the node");
    }

    /// The link failed or was disconnected, for `why`. Only the first report is told.
    fn mark(&self, why: impl FnOnce() -> String) {
        let mut link = self.link.lock().expect("never held across a panic");
        if link.failed.is_some() {
            return;
        }
        let why = why();
        link.failed = Some(why.clone());
        if let Some(id) = link.id {
            self.tell(id, why);
        }
    }

    /// The connection is the session `id`. A link that ended before this is reported now.
    fn identify(&self, id: SessionId) {
        let mut link = self.link.lock().expect("never held across a panic");
        assert!(link.id.replace(id).is_none(), "a connection is named once");
        if let Some(why) = &link.failed {
            self.tell(id, why.clone());
        }
    }

    /// The session is over, for `why`: whoever holds the [`Connection`] is told.
    fn finish(&self, why: Ended) {
        self.over.send_if_modified(|state| {
            let first = state.is_none();
            if first {
                *state = Some(why);
            }
            first
        });
    }
}

/// The embedder's transport, erased, which is what the node's connections are made of. Two links
/// are equal when they are clones of one transport.
#[derive(Clone)]
pub(super) struct Link {
    wires: Arc<dyn Wires>,
    end: Arc<ConnEnd>,
}

impl Link {
    fn new(transport: impl Transport<Sendable> + Send + Sync + 'static, end: Arc<ConnEnd>) -> Self {
        Self {
            wires: Arc::new(transport),
            end,
        }
    }
}

impl PartialEq for Link {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.wires, &other.wires)
    }
}

impl fmt::Debug for Link {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link").finish_non_exhaustive()
    }
}

impl Transport<Sendable> for Link {
    type SendError = LinkError;
    type RecvError = LinkError;
    type DisconnectionError = LinkError;

    fn send_bytes(&self, bytes: &[u8]) -> BoxFuture<'_, Result<(), LinkError>> {
        let send = self.wires.send(bytes.to_vec());
        async move {
            let sent = send.await;
            if let Err(error) = &sent {
                self.end.mark(|| error.to_string());
            }
            sent
        }
        .boxed()
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>> {
        let recv = self.wires.recv();
        async move {
            let received = recv.await;
            if let Err(error) = &received {
                self.end.mark(|| error.to_string());
            }
            received
        }
        .boxed()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), LinkError>> {
        let disconnect = self.wires.disconnect();
        async move {
            let result = disconnect.await;
            self.end
                .mark(|| "the transport was disconnected".to_owned());
            result
        }
        .boxed()
    }
}

/// The handshake's view of a transport: the same bytes, before the node's framing starts.
struct Hand(Link);

impl Handshake<Sendable> for Hand {
    type Error = LinkError;

    fn send(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<(), LinkError>> {
        async move { self.0.send_bytes(&bytes).await }.boxed()
    }

    fn recv(&mut self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>> {
        self.0.recv_bytes()
    }
}

type Trees<D> = SedimentreeStore<D, CountLeadingZeroBytes>;
type Effects<D> = NodeConfig<
    Trees<D>,
    KeylinePolicy<keyline_sqlite::SqliteKeyline<(), D>, DocDirectory<D>>,
    SubductionSigner,
    Timer,
    NodeSpawn,
    Trees<D>,
>;
type Conn = MessageTransport<Link>;
type KeyhiveStack = KeyhiveHandler<Sendable, Access, NoStorage, Conn, Waits>;
type EphemeralPolicy<D> =
    KeylineEphemeralPolicy<keyline_sqlite::SqliteKeyline<(), D>, DocDirectory<D>>;
type EphemeralStack<D> = EphemeralHandler<Sendable, Conn, EphemeralPolicy<D>, WallClock, NodeSpawn>;
type Composed<D> = WireHandler<
    Shared<SyncHandler<Sendable, Effects<D>, Conn, CountLeadingZeroBytes>>,
    KeyhiveStack,
    EphemeralStack<D>,
>;
type Stack<D> = Hooked<Composed<D>>;
pub(super) type Node<D> =
    Subduction<'static, Sendable, Effects<D>, Conn, Stack<D>, CountLeadingZeroBytes>;

/// The handler stack with a report of each session subduction drops, to the notice pump.
pub(super) struct Hooked<H> {
    inner: H,
    lost: async_channel::Sender<Command>,
}

impl<H: RemoteHeadsNotifier> RemoteHeadsNotifier for Hooked<H> {
    fn notify_remote_heads(&self, id: SedimentreeId, peer: PeerId, heads: RemoteHeads) {
        self.inner.notify_remote_heads(id, peer, heads);
    }
}

impl<H, C> Handler<Sendable, C> for Hooked<H>
where
    H: Handler<Sendable, C> + Send + Sync,
    C: Clone + 'static,
{
    type Message = <H as Handler<Sendable, C>>::Message;
    type HandlerError = <H as Handler<Sendable, C>>::HandlerError;

    fn handle<'a>(
        &'a self,
        conn: &'a Authenticated<C, Sendable>,
        message: Self::Message,
    ) -> BoxFuture<'a, Result<(), Self::HandlerError>> {
        self.inner.handle(conn, message)
    }

    /// The node's own wrapper must say what the handler under it says: the listener asks the
    /// outermost handler, and an answer that is not forwarded leaves ordering off, which is how
    /// a listener dropped and replaced at once came to be deaf one time in three.
    fn is_ordered(&self, message: &Self::Message) -> bool {
        self.inner.is_ordered(message)
    }

    fn on_peer_disconnect(&self, session: Session) -> BoxFuture<'_, ()> {
        async move {
            self.inner.on_peer_disconnect(session).await;
            // the pump holds the receiver until the node has stopped
            self.lost
                .send(Command::PeerLost(session))
                .await
                .expect("the notice pump outlives the node");
        }
        .boxed()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Round {
    Waiting,
    Answered,
    Failed,
}

/// The rounds waiting for their peer's answer, by the peer. The keyhive handler's observer: it
/// hears the outcome of every frame it handled.
///
/// Shared between the Hub's round futures (which register a wait and drop it) and the
/// subduction handler's tasks (which settle it): two sides on different tasks with no loop
/// between them, and each use is an insert, a remove or one `send_if_modified` with no await, so
/// a `std` mutex. (The old runtime kept its keyhive sync waiters in the hub's own state,
/// `big_repo/runtime2/native.rs:69`, because its rounds ran on the hub's loop.)
///
/// It also tells the node's loop when a frame ingested keyhive events, which no round of ours
/// may have asked for (a peer's round with us ingests them on the serving side): the standing of
/// a peer over a subject we want may be in them ([`Command::Ingested`]).
#[derive(Clone)]
pub(super) struct Waits {
    rounds: Arc<Mutex<BTreeMap<[u8; 32], watch::Sender<Round>>>>,
    commands: async_channel::Sender<Command>,
}

impl Waits {
    fn new(commands: async_channel::Sender<Command>) -> Self {
        Self {
            rounds: Arc::default(),
            commands,
        }
    }

    /// Wait for the answer of the round about to start with `peer`. The Hub runs one round per
    /// peer at a time, and dropping the wait (a cancelled round) ends it.
    fn expect(&self, peer: PeerId) -> Pending<'_> {
        let (tx, rx) = watch::channel(Round::Waiting);
        let previous = self
            .rounds
            .lock()
            .expect("never held across a panic")
            .insert(*peer.as_bytes(), tx);
        assert!(
            previous.is_none(),
            "the Hub runs one round per peer at a time"
        );
        Pending {
            waits: self,
            peer: *peer.as_bytes(),
            answer: rx,
        }
    }

    /// The first outcome of the peer's round stands; a frame that arrives for a peer with no
    /// round waiting (the peer's own request) is not about one.
    fn settle(&self, session: Session, outcome: Round) {
        if let Some(wait) = self
            .rounds
            .lock()
            .expect("never held across a panic")
            .get(session.remote().as_bytes())
        {
            wait.send_if_modified(|state| {
                let waiting = *state == Round::Waiting;
                if waiting {
                    *state = outcome;
                }
                waiting
            });
        }
    }
}

impl OutcomeObserver for Waits {
    fn on_outcome(&self, session: Session, outcome: MessageOutcome) {
        if outcome.ingested {
            // the pump holds the receiver until the node has stopped
            self.commands
                .try_send(Command::Ingested)
                .expect("the notice pump outlives the node");
        }
        if outcome.answered {
            self.settle(session, Round::Answered);
        }
    }

    fn on_failure(&self, session: Session) {
        self.settle(session, Round::Failed);
    }
}

struct Pending<'a> {
    waits: &'a Waits,
    peer: [u8; 32],
    answer: watch::Receiver<Round>,
}

impl Pending<'_> {
    async fn settled(&mut self) -> Round {
        *self
            .answer
            .wait_for(|state| *state != Round::Waiting)
            .await
            .expect("the sender stays in the table until this wait is dropped")
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.waits
            .rounds
            .lock()
            .expect("never held across a panic")
            .remove(&self.peer);
    }
}

/// The Hub's keyhive rounds, run by the node's keyhive protocol. See the [module docs](self).
pub(super) struct NetRounds {
    handler: KeyhiveStack,
    access: Access,
    waits: Waits,
}

impl NetRounds {
    /// A keyhive round with `peer`, over the node this runs for.
    pub(super) async fn round(&self, peer: PeerId) -> Result<u64, RoundFailure> {
        let id = Identifier::from_bytes(*peer.as_bytes())
            .expect("a peer that signed a handshake has a valid key");
        match self.access.is_known_agent(id).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!("no keyhive round: we hold no contact card of the peer");
                return Err(RoundFailure::NoContactCard);
            }
            Err(error) => {
                tracing::warn!(%error, "no keyhive round: keyhive could not be asked");
                return Err(RoundFailure::Unavailable);
            }
        }
        let mut pending = self.waits.expect(peer);
        if let Err(error) = self
            .handler
            .primary()
            .sync_with_peer(&KeyhivePeerId::from_bytes(*peer.as_bytes()), SyncMode::Full)
            .await
        {
            tracing::warn!(%error, "a keyhive round could not be started");
            return Err(RoundFailure::NotStarted);
        }
        match pending.settled().await {
            Round::Answered => Ok(0),
            Round::Failed => Err(RoundFailure::PeerFailed),
            Round::Waiting => unreachable!("settled waits for an outcome"),
        }
    }
}

/// What the hive's network-facing parts (the Hub's [`Network`] and [`Rounds`], and the notice
/// pump's forwarding) reach the running nodes through. A hive opens with no node and the slot
/// empty, which is a hive with no peers: nothing is connected, a dial is refused, a round fails,
/// and what the keyhive driver would tell a node has no one to be told to. A node that serves an
/// individual ([`BigHive::serve`](super::BigHive::serve)) fills an entry of it, one per
/// individual, and empties it when it shuts down.
pub(super) struct Slot<D: SqliteDb> {
    /// Filled and emptied by `serve` and `shutdown` (callers' tasks), read by the Hub driver's
    /// network and rounds, the keyhive driver's notice forwarding and `sync_doc_with_peer`: no
    /// one loop owns it, and each use is a short scan of a `Vec` with no await (a `try_send`
    /// to an unbounded channel at most), so a `std` mutex. Emptying under it is what makes
    /// [`tell`](Self::tell) never find a closed pump.
    nodes: Mutex<Vec<Active<D>>>,
    /// The sequence every node's keyhive session ids are drawn from: the keyhive driver names a
    /// connection by its id alone, so two nodes of one hive may not share one.
    pub(super) sessions: Sessions,
}

/// What the hive's parts reach of a node that is running.
struct Active<D: SqliteDb> {
    /// The individual the node serves as: the principal of its sessions.
    principal: PeerId,
    node: Arc<Node<D>>,
    rounds: Arc<NetRounds>,
    /// The node's content path, which a caller's pull of a document goes through
    /// ([`BigHive::sync_doc_with_peer`]).
    content: Arc<Content<D>>,
    /// What the keyhive driver told the hive that the node follows: the node's own pump reads it.
    events: async_channel::Sender<Event>,
}

/// What the keyhive driver tells the node of.
#[derive(Clone)]
pub(super) enum Event {
    /// The documents whose key epoch or readers moved: who may serve them may have changed.
    Standing(Vec<DocId>),
    /// The documents whose members may have changed: the ephemeral subscriptions refused on their
    /// topics are judged again. Every node hears it, each has its own ephemeral handler.
    Reevaluate(Vec<DocId>),
    /// Events were committed that the peer of the session may be interested in.
    Notified(SessionId),
    /// The subjects the node's individual holds interest in changed, or who may serve them may
    /// have: the Hub is told again (see [`Peers::standing_subjects`]).
    Subjects,
    /// Ask `peer` for `part`, besides our own, or stop asking: the Hub routed an interest in a
    /// part to the session, or took the route away.
    Route {
        peer: PeerId,
        part: PartKey,
        wanted: bool,
    },
    /// Ask `peer` for the tree object `obj`, or stop asking: the Hub routed an interest in a
    /// document (`subject`, either of its two names) to the session, or took the route away.
    ObjectRoute {
        peer: PeerId,
        obj: ObjKey,
        subject: Subject,
        wanted: bool,
    },
    /// Confirm `part` against `peer`'s head again ([`Drivers::verify`]).
    Verify { peer: PeerId, part: PartKey },
}

impl<D: SqliteDb> Slot<D> {
    pub(super) fn empty() -> Arc<Self> {
        Arc::new(Self {
            nodes: Mutex::new(Vec::new()),
            sessions: Sessions::default(),
        })
    }

    fn fill(&self, active: Active<D>) {
        let mut nodes = self.nodes.lock().expect("never held across a panic");
        assert!(
            nodes.iter().all(|node| node.principal != active.principal),
            "an individual serves on one node at a time: shut the running one down first"
        );
        nodes.push(active);
    }

    fn empty_out(&self, principal: PeerId) {
        let mut nodes = self.nodes.lock().expect("never held across a panic");
        let at = nodes
            .iter()
            .position(|node| node.principal == principal)
            .expect("the node that empties the slot filled it");
        nodes.remove(at);
    }

    /// Tell the running nodes. The channel is unbounded and a node's pump holds its receiver until
    /// the node has emptied its entry, which is done under this lock, so the send cannot find it
    /// closed. What a standing event says replaces the whole of a subject's eligible sessions, so
    /// only the node of the subject's individual may say it; which documents stand to a node is the
    /// node's to tell (it knows its individual), and which node a session belongs to likewise (it knows its
    /// sessions), so every node hears the notification.
    pub(super) fn tell(&self, event: Event) {
        for active in self.nodes.lock().expect("never held across a panic").iter() {
            active
                .events
                .try_send(event.clone())
                .expect("the node's pump holds the receiver while the slot is filled");
        }
    }

    /// Tell the node serving as `principal`, if one runs. A route is the node's own to make: its
    /// drivers belong to its loop.
    pub(super) fn tell_node(&self, principal: PeerId, event: Event) {
        if let Some(active) = self
            .nodes
            .lock()
            .expect("never held across a panic")
            .iter()
            .find(|active| active.principal == principal)
        {
            active
                .events
                .try_send(event)
                .expect("the node's pump holds the receiver while the slot is filled");
        }
    }

    /// The node serving as `principal`, the one a session of the Hub as that principal is on.
    fn node(&self, principal: PeerId) -> Option<Arc<Node<D>>> {
        self.nodes
            .lock()
            .expect("never held across a panic")
            .iter()
            .find(|active| active.principal == principal)
            .map(|active| Arc::clone(&active.node))
    }

    /// The content path of the node serving as `principal`.
    pub(super) fn content(&self, principal: PeerId) -> Option<Arc<Content<D>>> {
        self.nodes
            .lock()
            .expect("never held across a panic")
            .iter()
            .find(|active| active.principal == principal)
            .map(|active| Arc::clone(&active.content))
    }

    /// The rounds of the node serving as `principal`: a connection is of one node, and the Hub
    /// names it by `(peer, principal)`.
    fn rounds(&self, principal: PeerId) -> Option<Arc<NetRounds>> {
        self.nodes
            .lock()
            .expect("never held across a panic")
            .iter()
            .find(|active| active.principal == principal)
            .map(|active| Arc::clone(&active.rounds))
    }
}

/// The Hub's network over the node's connections. The embedder makes them ([`ServingNode::connect`]), so
/// a session the Hub dials is open when its connection is, and one the Hub closes is only the Hub
/// letting go of it: the connection is the embedder's, carries the keyhive protocol, and ends when
/// the peer is lost or the node stops. Routes are subsumed by the part route the connection starts.
/// With no node running there is no session to dial.
pub(super) struct Connections<D: SqliteDb>(pub(super) Arc<Slot<D>>);

impl<D: SqliteDb> Connections<D> {
    /// Tell the node serving as `principal` what the Hub's route of `subject` to `peer` asks of
    /// it, or that it no longer does.
    fn route(&self, subject: Subject, peer: PeerId, principal: PeerId, wanted: bool) {
        let event = match subject {
            Subject::Part { part, .. } => Event::Route {
                peer,
                part: PartKey::new(&part),
                wanted,
            },
            Subject::Doc { doc, .. } => {
                let Some(content) = self.0.content(principal) else {
                    return;
                };
                Event::ObjectRoute {
                    peer,
                    obj: content.object_of(doc),
                    subject,
                    wanted,
                }
            }
            Subject::Absent { doc, .. } => Event::ObjectRoute {
                peer,
                obj: ObjKey::new(&doc),
                subject,
                wanted,
            },
            Subject::Group { .. } => return,
        };
        self.0.tell_node(principal, event);
    }
}

impl<D: SqliteDb> Network<PeerId, PeerId> for Connections<D> {
    async fn dial(&self, peer: PeerId, principal: PeerId) -> bool {
        let Some(node) = self.0.node(principal) else {
            return false;
        };
        node.get_connection(&Session::new(peer, principal))
            .await
            .is_some()
    }

    fn close(&self, _: PeerId, _: PeerId) {}

    /// A group's route is the part route a connection starts (see the content module docs): what
    /// a group governs reaches us in our own part. The part of another principal is a route of
    /// its own, and a document's is its tree object's route.
    fn add_route(&self, subject: Subject, peer: PeerId, principal: PeerId) {
        self.route(subject, peer, principal, true);
    }

    fn remove_route(&self, subject: Subject, peer: PeerId, principal: PeerId) {
        self.route(subject, peer, principal, false);
    }

    fn synced(&self, subject: &Subject, peer: &PeerId, principal: &PeerId) -> bool {
        let Some(content) = self.0.content(*principal) else {
            return false;
        };
        let part = match subject {
            Subject::Part { part, .. } => PartKey::new(part),
            Subject::Group { .. } => content.ours().clone(),
            Subject::Doc { .. } | Subject::Absent { .. } => {
                unreachable!("the Hub asks of a document, whose readiness is its own")
            }
        };
        content.synced(&big_automata_rpc_core::PeerKey::new(peer.as_bytes()), &part)
    }

    fn verify(&self, subject: &Subject, peer: &PeerId, principal: &PeerId) {
        let Some(content) = self.0.content(*principal) else {
            return;
        };
        let part = match subject {
            Subject::Part { part, .. } => PartKey::new(part),
            Subject::Group { .. } => content.ours().clone(),
            Subject::Doc { .. } | Subject::Absent { .. } => {
                unreachable!("the Hub verifies a part, not a document")
            }
        };
        // marked before the node is told, so no read in between finds the old fact
        content.verifying(&big_automata_rpc_core::PeerKey::new(peer.as_bytes()), &part);
        self.0
            .tell_node(*principal, Event::Verify { peer: *peer, part });
    }
}

/// The Hub's rounds, run by the node the peer is connected to; a peer of no node is a failed
/// round.
pub(super) struct SlotRounds<D: SqliteDb>(pub(super) Arc<Slot<D>>);

impl<D: SqliteDb> Rounds<PeerId, PeerId> for SlotRounds<D> {
    async fn round(&self, peer: PeerId, principal: PeerId) -> Result<u64, RoundFailure> {
        match self.0.rounds(principal) {
            Some(rounds) => {
                let done = rounds.round(peer).await;
                // what the round ingested may give a peer standing over a group or a part an
                // individual wants, which no document's epoch move says
                self.0.tell_node(principal, Event::Subjects);
                done
            }
            // the node ended between the Hub's start of the round and now
            None => Err(RoundFailure::NotStarted),
        }
    }
}

/// What the hive keeps of its node: enough to make a connection a session, and to follow one
/// that is lost. Clones share everything.
pub(super) struct Peers<D: SqliteDb> {
    /// The individual the node serves as, as the principal of its sessions.
    us: PeerId,
    node: Arc<Node<D>>,
    handler: KeyhiveStack,
    sessions: Sessions,
    keyhive: Handle,
    /// The individual of ours the node's keyhive sessions are of.
    me: IndividualId,
    access: Access,
    signer: SubductionSigner,
    content: Arc<Content<D>>,
    keyline: keyline_sqlite::SqliteKeyline<(), D>,
    directory: DocDirectory<D>,
    parts: HivePartStore<D>,
    ephemeral: Ephemeral<Conn, EphemeralPolicy<D>, NodeSpawn>,
    /// The node's own loop ([`node_pump`]): where a connection's [`Link`] reports its end,
    /// subduction its last connection's, and where connections are made and closed.
    commands: async_channel::Sender<Command>,
    /// What the individuals of the hive hold interest in: the node tells the Hub who may serve
    /// each of its own individual's.
    interests: Arc<super::interest::Interests>,
    /// The embedder's wall clock, which a handshake is stamped with and a peer's is checked
    /// against, and its entropy, which draws a handshake's nonce.
    wall: WallClock,
    rng: big_automata::kit::Rng,
}

impl<D: SqliteDb> Clone for Peers<D> {
    fn clone(&self) -> Self {
        Self {
            us: self.us,
            node: Arc::clone(&self.node),
            handler: self.handler.clone(),
            sessions: self.sessions.clone(),
            keyhive: self.keyhive.clone(),
            me: self.me,
            access: self.access.dupe(),
            signer: self.signer.clone(),
            content: Arc::clone(&self.content),
            keyline: self.keyline.clone(),
            directory: self.directory.clone(),
            parts: self.parts.clone(),
            ephemeral: self.ephemeral.clone(),
            commands: self.commands.clone(),
            interests: Arc::clone(&self.interests),
            wall: self.wall.clone(),
            rng: self.rng.clone(),
        }
    }
}

/// A node's own tasks, which end when it is shut down.
pub(super) struct NodeTasks {
    tasks: Vec<n0_future::task::JoinHandle<()>>,
    /// The ephemeral router, which is not ended by the node's shutdown: a [`Subscription`] a caller
    /// still holds keeps its command channel open, so it is aborted.
    router: Option<AbortHandle>,
    /// Every task the node's subduction and ephemeral handler spawned.
    #[cfg(test)]
    spawner: NodeSpawn,
}

impl NodeTasks {
    /// Run the ephemeral router until [`stop`](Self::stop) aborts it.
    fn route(&mut self, router: impl Future<Output = ()> + Send + 'static) {
        let (router, abort) = futures::future::abortable(router);
        self.router = Some(abort);
        // an abort is how the router ends
        self.tasks.push(n0_future::task::spawn(async move {
            router.await.ok();
        }));
    }

    /// Abort every task the node runs, the router and the ones its subduction spawned among them.
    #[cfg(test)]
    fn crash(self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Some(router) = self.router {
            router.abort();
        }
        self.spawner.abort_all();
    }

    /// End the ephemeral router, which a node's shutdown does before its connections go.
    fn stop_router(&mut self) {
        self.router
            .take()
            .expect("the router runs until the node stops")
            .abort();
    }

    /// Run a node's listener and its connection manager, which both end when it shuts down.
    fn spawn(
        &mut self,
        listener: impl Future<Output = Result<(), impl fmt::Debug>> + Send + 'static,
        manager: impl Future<Output = Result<(), impl fmt::Debug>> + Send + 'static,
    ) {
        self.tasks.push(n0_future::task::spawn(async move {
            listener.await.expect("the node's listener ended cleanly");
        }));
        self.tasks.push(n0_future::task::spawn(async move {
            manager.await.expect("the node's manager ended cleanly");
        }));
    }
}

impl<D: SqliteDb> Peers<D> {
    /// Build the node over the hive's stores and the keyhive driver, and start its tasks.
    /// Returns the Hub's rounds, and the receiver of the sessions the node drops. `signer` is
    /// individual `me`'s, and `access` and the node's policy serve as it.
    #[expect(clippy::too_many_arguments, reason = "the pieces of one node")]
    pub(super) async fn start(
        signer: SubductionSigner,
        access: Access,
        sessions: Sessions,
        db: D,
        parts: HivePartStore<D>,
        clock: big_automata::kit::Clock,
        wall: WallClock,
        rng: big_automata::kit::Rng,
        backoff: Backoff,
        trees: Trees<D>,
        directory: DocDirectory<D>,
        keyhive: Handle,
        me: IndividualId,
        hub: HubHandle<super::Output, PeerId, PeerId>,
        interests: Arc<super::interest::Interests>,
    ) -> (Self, NetRounds, NodeTasks, async_channel::Receiver<Command>) {
        let us = PeerId::from(signer.verifying_key());
        let policy = KeylinePolicy::new(
            keyline_sqlite::SqliteKeyline::new(db.clone()),
            directory.clone(),
            Identifier::from(me),
        );
        let selection = policy.selection.clone();
        let mut trees = trees;
        trees.selection = selection.clone();
        let protocol = Arc::new(subduction_keyhive::KeyhiveProtocol::new(
            // The one async mutex that stays: the fork's `KeyhiveProtocol::new` takes its access as
            // an `Arc<async_lock::Mutex<_>>`. The fork takes the guard to copy the handle out (it is
            // a cheap `Dupe`) and does not hold it across a call into it (audit F2, lane 162: one
            // peer's ingest, an exclusive operation of the driver, no longer queues the reads of
            // every other peer behind it); the driver does its own serializing, so this guards
            // nothing of the hive's. (The old runtime handed the protocol its keyhive directly,
            // `big_repo/runtime2/native.rs:2198-2203`.)
            Arc::new(async_lock::Mutex::new(access.dupe())),
            NoStorage,
            KeyhivePeerId::from_bytes(*us.as_bytes()),
            access.contact_card().await,
        ));
        let (commands, commands_rx) = async_channel::unbounded();
        let waits = Waits::new(commands.clone());
        let lost = commands.clone();
        let ephemeral_policy = KeylineEphemeralPolicy::new(
            keyline_sqlite::SqliteKeyline::new(db.clone()),
            directory.clone(),
            Identifier::from(me),
        );
        let spawner = NodeSpawn::default();
        let (node, listener, manager, (handler, ephemeral, ephemeral_events)) =
            SubductionBuilder::new()
                .signer(signer.clone())
                .storage(trees.clone(), Arc::new(policy))
                .minimized_tree_store(trees.clone())
                // A queue's whole ring is allocated when the node is built, and the hive builds one
                // node per individual (per device, per context), so these sizes are the
                // per-individual heap floor: subduction's defaults (4096 messages, 8192
                // responses, 1024 ephemeral events) cost 2.2 MB together, 96% of a served
                // individual's heap (`docs/scratch/big-hive-cost-census.md` section 1). A full queue
                // backpressures the connection readers and never drops a message; a node has a
                // handful of peers, each waiting on its reply before its next request, so a few
                // hundred slots bound what is outstanding. Ephemeral events are droppable.
                .queue_capacities(QueueCapacities {
                    messages: 256,
                    responses: 256,
                })
                // the node's own draws (request-id starts, every sync round's fingerprint seed) come
                // from the embedder, as the hive's do: a seed fixes the order the missing commits are
                // sent in, so an OS-seeded one makes two runs of one simulated seed two runs
                .entropy(subduction_core::entropy::Entropy::new({
                    let rng = rng.clone();
                    move |buf| rng.fill(buf)
                }))
                .spawner(spawner.clone())
                .timer(Timer)
                .build_composed::<Sendable, Conn, Stack<D>, _>(|sync| {
                    let keyhive_handler: KeyhiveStack =
                        KeyhiveHandler::new(protocol, sync.connections(), waits.clone());
                    let (ephemeral_handler, events) = EphemeralHandler::new(
                        sync.connections(),
                        ephemeral_policy,
                        EphemeralConfig {
                            channel_capacity: 128,
                            ..EphemeralConfig::default()
                        },
                        wall.clone(),
                        spawner.clone(),
                    );
                    (
                        Arc::new(Hooked {
                            inner: WireHandler::new(
                                Shared(sync),
                                keyhive_handler.clone(),
                                ephemeral_handler.clone(),
                            ),
                            lost,
                        }),
                        (keyhive_handler, ephemeral_handler, events),
                    )
                });
        let (ephemeral, router) = Ephemeral::new(
            ephemeral,
            signer.clone(),
            ephemeral_events,
            wall.clone(),
            rng.clone(),
        );
        let mut tasks = NodeTasks {
            tasks: Vec::new(),
            router: None,
            #[cfg(test)]
            spawner,
        };
        tasks.spawn(listener, manager);
        tasks.route(router);
        let content = Content::start(
            db.clone(),
            parts.clone(),
            clock,
            rng.clone(),
            NodeDocs {
                directory: directory.clone(),
            },
            Arc::clone(&node),
            trees,
            us,
            PartKey::new(us.as_bytes()),
            keyhive.clone(),
            hub,
            selection,
            backoff,
        );
        let rounds = NetRounds {
            handler: handler.clone(),
            access: access.dupe(),
            waits,
        };
        (
            Self {
                us,
                node,
                handler,
                sessions,
                keyhive,
                me,
                access,
                signer,
                content: Arc::new(content),
                keyline: keyline_sqlite::SqliteKeyline::new(db),
                directory,
                parts,
                ephemeral,
                commands,
                interests,
                wall,
                rng,
            },
            rounds,
            tasks,
            commands_rx,
        )
    }

    /// Ask the node's loop to make `authenticated` a session ([`Lifecycle::established`]) and wait
    /// for the connection. A caller that drops this wait leaves no connection behind: the loop
    /// ends what it made for nobody.
    async fn establish(
        &self,
        authenticated: Authenticated<Conn, Sendable>,
        rpc: Arc<dyn PeerRpc>,
        end: Arc<ConnEnd>,
        admission: Option<super::Admission>,
    ) -> Result<Connection, NetError> {
        let (done, answer) = oneshot::channel();
        self.commands
            .send(Command::Establish(Box::new(Establish {
                authenticated,
                admission,
                rpc,
                end,
                done,
            })))
            .await
            .expect(
                "the node's loop runs until the node is shut down, and shutdown needs the node",
            );
        answer
            .await
            .expect("the node's loop answers every connection it is asked for")
    }

    /// Ask the node's loop to close connection `id` ([`Lifecycle::close_connection`]) and wait
    /// until its end is applied.
    async fn close_connection(&self, id: SessionId) {
        let (done, closed) = oneshot::channel();
        self.commands
            .send(Command::Close { id, done })
            .await
            .expect(
                "the node's loop runs until the node is shut down, and shutdown needs the node",
            );
        closed
            .await
            .expect("the node's loop answers every close it is asked for");
    }

    /// Ask the node's loop to replace connection `old` by `new` ([`Lifecycle::replace`]).
    async fn replace(&self, old: SessionId, new: SessionId) -> Result<(), ReplaceError> {
        let (done, replaced) = oneshot::channel();
        self.commands
            .send(Command::Replace { old, new, done })
            .await
            .expect(
                "the node's loop runs until the node is shut down, and shutdown needs the node",
            );
        replaced
            .await
            .expect("the node's loop answers every replace it is asked for")
    }

    /// Ask the node's loop for the standing connections of `peer` ([`Lifecycle::connections`]).
    async fn connections(&self, peer: [u8; 32]) -> Vec<Connection> {
        let (done, connections) = oneshot::channel();
        self.commands
            .send(Command::Connections { peer, done })
            .await
            .expect(
                "the node's loop runs until the node is shut down, and shutdown needs the node",
            );
        connections
            .await
            .expect("the node's loop answers every question it is asked")
    }

    /// Tell the Hub which connected peers may serve each of `docs` as this node's individual (the
    /// ones among them it stands over at [`serves`](crate::sync::serves) level, a Keyline question
    /// asked here and not recorded per individual; another's are its own node's to tell): those
    /// peers whose current standing in our Keyline is of the same level, the floor the serving
    /// policy uses. It is the full replacement the Hub asks for, so a peer that lost its standing
    /// is absent, and a document this individual no longer stands over receives an empty replacement.
    pub(super) async fn standing(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        docs: &[DocId],
    ) {
        if docs.is_empty() {
            return;
        }
        let me = Identifier::from(self.me);
        let by = me.to_bytes();
        let asks: Vec<(Identifier, Identifier)> = docs
            .iter()
            .map(|doc| (me, self.directory.names(*doc).keyhive.into()))
            .collect();
        let ours = self
            .keyline
            .effective_powers(&asks)
            .await
            .expect("Keyline answers an effective power");
        let mut asked = Vec::new();
        for (doc, power) in docs.iter().copied().zip(ours) {
            let subject = Subject::Doc { by, doc };
            if crate::sync::serves(power) {
                asked.push((subject, self.directory.names(doc).keyhive.into()));
            } else {
                hub.peering(Peering::Standing {
                    subject,
                    eligible: BTreeMap::new(),
                });
            }
        }
        if !asked.is_empty() {
            self.eligible(hub, asked).await;
        }
    }

    /// Tell the Hub which connected peers may serve each subject the node's individual holds
    /// interest in: documents the hive already holds go through [`standing`](Self::standing)
    /// (because the Hub ignores earlier `Peering::Standing` sent before a lease existed), and
    /// absent documents, groups and parts use the peer's standing over the principal the subject
    /// names.
    pub(super) async fn standing_subjects(&self, hub: &HubHandle<super::Output, PeerId, PeerId>) {
        let me = Identifier::from(self.me).to_bytes();
        let mut docs = Vec::new();
        let mut asked = Vec::new();
        for subject in self.interests.of(self.me) {
            let named = match subject {
                Subject::Doc { by, doc } => {
                    debug_assert_eq!(by, me);
                    docs.push(doc);
                    continue;
                }
                Subject::Absent { doc, .. } => doc,
                Subject::Group { group, .. } => group,
                Subject::Part { part, .. } => part,
            };
            debug_assert!(matches!(
                subject,
                Subject::Absent { by, .. } | Subject::Group { by, .. } | Subject::Part { by, .. }
                    if by == me
            ));
            asked.push((
                subject,
                Identifier::from_bytes(named).expect("a subject names a valid key"),
            ));
        }
        if !docs.is_empty() {
            self.standing(hub, &docs).await;
        }
        if !asked.is_empty() {
            self.eligible(hub, asked).await;
        }
    }

    /// The Hub's full replacement of the eligible sessions of each subject asked, one grid of
    /// (connected peer, subject) in one Keyline snapshot.
    async fn eligible(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        asked: Vec<(Subject, Identifier)>,
    ) {
        let us = PeerId::from(self.signer.verifying_key());
        let mut eligible: Vec<BTreeMap<(PeerId, PeerId), Tier>> =
            vec![BTreeMap::new(); asked.len()];
        // every connected peer over every subject, as one grid in one snapshot
        let peers = self.sessions.peers();
        let asks: Vec<(Identifier, Identifier)> = peers
            .iter()
            .flat_map(|key| {
                let audience =
                    Identifier::from_bytes(*key).expect("a peer's identity is a valid key");
                asked.iter().map(move |(_, named)| (audience, *named))
            })
            .collect();
        let powers = self
            .keyline
            .effective_powers(&asks)
            .await
            .expect("Keyline answers an effective power");
        let mut powers = powers.into_iter();
        for key in peers {
            for eligible in &mut eligible {
                let power = powers.next().expect("one answer per ask");
                if crate::sync::serves(power) {
                    eligible.insert((PeerId::new(key), us), Tier::Default);
                }
            }
        }
        for ((subject, _), eligible) in asked.into_iter().zip(eligible) {
            hub.peering(Peering::Standing { subject, eligible });
        }
    }

    /// Judge again the subscriptions to the topics of `docs` that the policy refused: a grant that
    /// had not reached us when the peer subscribed has now, and the peer is not told to ask again.
    async fn reevaluate(&self, docs: &[DocId]) {
        let topics: Vec<Topic> = docs
            .iter()
            .map(|doc| Topic::from(self.directory.names(*doc).tree))
            .collect();
        self.ephemeral.reevaluate(topics).await;
    }

    /// Our keyhive committed events the keyhive driver judged the peer of `session` may be
    /// interested in: the Hub should run a round with it. A session that is gone is stale news.
    pub(super) fn notified(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        session: SessionId,
    ) {
        if let Some(peer) = self.sessions.peer_of(session) {
            hub.keyhive_changed(PeerId::new(peer), self.us);
        }
    }

    /// Disconnect every peer and stop the node's tasks, waiting for them to end.
    pub(super) async fn stop(self, mut tasks: NodeTasks, drivers: Drivers<D>) {
        tasks.stop_router();
        drivers.stop().await;
        if let Err(error) = self.node.disconnect_all().await {
            tracing::warn!(%error, "a peer could not be disconnected cleanly at shutdown");
        }
        self.content.selection.drain().await;
        self.node.shutdown();
        for task in tasks.tasks {
            task.await.expect("a node task ended cleanly");
        }
    }
}

/// What the node's own loop ([`node_pump`]) owns of its connections, beside the [`Peers`] it
/// shares: the content drivers of its peers and the handle each connection is disconnected by.
/// Connections are made, ended and closed here and nowhere else, one command at a time, so an
/// end that its link reports while the connection is still being registered (keyhive session,
/// node, content driver, Hub) is applied after the registration and not into it, and none of
/// this is locked.
struct Lifecycle<D: SqliteDb> {
    peers: Peers<D>,
    hub: HubHandle<super::Output, PeerId, PeerId>,
    drivers: Drivers<D>,
    /// The node's connections by id, for [`ServingNode::close_connection`]: the handle subduction
    /// disconnects exactly this one by.
    links: BTreeMap<SessionId, (Authenticated<Conn, Sendable>, Arc<ConnEnd>)>,
    /// The places the accepted connections hold under the accept limits, until their end is
    /// applied.
    admissions: BTreeMap<SessionId, super::Admission>,
}

impl<D: SqliteDb> Lifecycle<D> {
    /// Make `authenticated` a session: open the keyhive session before the node can deliver a
    /// frame of it, then register it with the node and the keyhive handler, and tell the Hub the
    /// peer is connected and that its keyhive is wanted.
    ///
    /// A peer that connects again before the old connection's end is reported **replaces** it as the
    /// peer's current connection, and the old one **stands** until its own end: no connection is
    /// ended by another's arrival (see [`Sessions::open`], [`Drivers::attach`],
    /// [`Hub::peer_connected`](crate::hub::Hub::peer_connected)). Two nodes that dial each other at
    /// once each see the two connections finish in an order of their own, so ending "the older" at
    /// the arrival of a newer would have each side close the connection the other kept and leave the
    /// pair with no session; coexisting connections cannot. The Hub keeps the newest that remains as
    /// current when one ends, and an embedder that wants one transport per peer
    /// replaces the extra ([`ServingNode::replace`])
    /// This is the case that used to panic ("a peer has one session at a time"). `end` is the
    /// connection's [`Link`] end, which the session names here.
    async fn established(
        &mut self,
        authenticated: Authenticated<Conn, Sendable>,
        rpc: Arc<dyn PeerRpc>,
        end: Arc<ConnEnd>,
        admission: Option<super::Admission>,
    ) -> Result<Connection, NetError> {
        let peers = &self.peers;
        let peer = authenticated.peer_id();
        let session = authenticated.session();
        let ours = session.local();
        let id = peers.sessions.open(
            &peers.keyhive,
            &KeyhivePeerId::from_bytes(*peer.as_bytes()),
            peers.me,
        );
        // an end that was reported before this is applied after it, as the next command
        end.identify(id);
        if let Err(error) = peers.node.add_connection(authenticated.clone()).await {
            peers.sessions.close(&peers.keyhive, id);
            return Err(NetError::Refused(format!("{error:?}")));
        }
        self.links.insert(id, (authenticated, Arc::clone(&end)));
        if let Some(admission) = admission {
            self.admissions.insert(id, admission);
        }
        #[cfg(test)]
        if let Some(gate) = crate::tests::registration_gate(&ours) {
            gate.notified().await;
        }
        // The connection is Subduction's, and read, from `add_connection`: a frame of the peer can
        // arrive before this registration, and the keyhive handler registers the session on any
        // frame, so it is answered (a refused frame drops the connection with its transport up).
        // This registration is for the rounds we start: the Hub's first one is begun by the
        // `Peering::Connected` below, after it. The registration is not made before the connection:
        // a stale report of the session's earlier connection ending could then remove it, as the
        // handler removes a session that has no connection, and the connection would come after.
        peers
            .handler
            .add_peer(session)
            .await
            .expect("the keyhive handler speaks for the node's principal");
        peers.ephemeral.peer_connected(session).await;
        self.drivers.attach(peer, id, rpc).await;
        self.hub.peering(Peering::Connected {
            peer,
            default_principal: ours,
            connection: id,
        });
        peers.standing(&self.hub, &peers.directory.lookups()).await;
        peers.standing_subjects(&self.hub).await;
        self.hub.keyhive_changed(peer, peers.us);
        Ok(Connection {
            peer: Identifier::from_bytes(*peer.as_bytes())
                .expect("a handshake verified the peer's key"),
            id,
            over: end.over.subscribe(),
        })
    }

    /// Connection `id` ended, by its transport or by a close: end its keyhive session, stop
    /// the content driver that was on it (another connection of the peer, if one stands, takes
    /// over), and tell the Hub, which takes the peer down only if it was its last. An end of a
    /// connection that already ended is no second end.
    ///
    /// `why` is what the connection's holders are told, **after** the end is applied (the session,
    /// the driver and the Hub have let go of it), so a holder that reacts to it finds the hive
    /// already without the connection.
    async fn ended(&mut self, id: SessionId, why: Ended) {
        let peers = &self.peers;
        let Some((key, _closed)) = peers.sessions.close(&peers.keyhive, id) else {
            return;
        };
        let peer = PeerId::new(key);
        let (_, end) = self
            .links
            .remove(&id)
            .expect("an open session has its link");
        self.admissions.remove(&id);
        self.drivers.detach(peer, id).await;
        self.hub.peering(Peering::Disconnected {
            peer,
            principal: peers.us,
            connection: id,
        });
        end.finish(why);
    }

    /// Subduction dropped its last connection of `session`: every connection of the peer is gone,
    /// whether or not its link reported it (a handler's failure drops a connection with its
    /// transport up).
    ///
    /// The hive **closes no transport** for this: the connection reports [`Ended::SessionDropped`]
    /// and its transport is the embedder's to close (see the "Who closes a transport" law of the
    /// module docs).
    async fn lost(&mut self, session: Session) {
        for id in self.peers.sessions.all_of(session.remote().as_bytes()) {
            self.ended(id, Ended::SessionDropped).await;
        }
    }

    /// Close one connection: disconnect exactly its transport and apply its end **before this
    /// returns**, so a sync issued the instant it does cannot start a round against the
    /// connection that was closed (the old `CloseConn`, `hub.rs:866-900`, deregistered before it
    /// resolved the caller). Closing a replaced connection leaves the one that replaced it. This
    /// is the one place the hive closes a transport on its own account, because the caller asked
    /// for exactly that; the transport is left alone when subduction no longer holds the
    /// connection to disconnect it by (a session it dropped), where the embedder owns it as for
    /// any end.
    async fn close_connection(&mut self, id: SessionId) {
        if let Some((link, _)) = self.links.get(&id)
            && let Err(error) = self.peers.node.disconnect(link).await
        {
            tracing::warn!(%error, "a connection could not be disconnected cleanly");
        }
        self.ended(id, Ended::Closed).await;
    }

    /// The standing connections of the peer that signs as `peer`, the current one last.
    fn connections(&self, peer: &PeerId) -> Vec<Connection> {
        self.peers
            .sessions
            .all_of(peer.as_bytes())
            .into_iter()
            .map(|id| {
                let (authenticated, end) = &self.links[&id];
                Connection {
                    peer: Identifier::from_bytes(*authenticated.peer_id().as_bytes())
                        .expect("a handshake verified the peer's key"),
                    id,
                    over: end.over.subscribe(),
                }
            })
            .collect()
    }

    /// Make `new` the current connection of its peer and end `old` with [`Ended::Replaced`], its
    /// transport untouched. In this order, each step finished before the next: the Hub moves the
    /// peer's session to `new` ([`Hub::peer_promoted`](crate::hub::Hub::peer_promoted)), the
    /// content driver moves to `new`'s RPC (the new driver starts before the old stops), and only
    /// then does `old` end, by which time it is no longer current, so the Hub and the drivers
    /// treat its end as a replaced connection's (law 14) and the peer has a session throughout.
    ///
    /// Both must be standing and of the one peer. A connection that is over already is a race
    /// the caller is told of; connections of two peers, or replacing a connection by itself, are
    /// bugs of the caller.
    async fn replace(&mut self, old: SessionId, new: SessionId) -> Result<(), ReplaceError> {
        let (Some((old_link, _)), Some((new_link, _))) =
            (self.links.get(&old), self.links.get(&new))
        else {
            return Err(ReplaceError);
        };
        assert!(old != new, "a connection is not replaced by itself");
        let peer = new_link.peer_id();
        assert!(
            old_link.peer_id() == peer,
            "a connection is replaced by one of the same peer"
        );
        self.peers.sessions.promote(new);
        self.hub.peering(Peering::Promoted {
            peer,
            principal: self.peers.us,
            connection: new,
        });
        self.drivers.promote(peer, new).await;
        self.ended(old, Ended::Replaced).await;
        Ok(())
    }
    /// The node stops: every connection still standing is over, as far as its holders are told.
    fn shutdown(&mut self) {
        for (_, end) in std::mem::take(&mut self.links).into_values() {
            end.finish(Ended::Shutdown);
        }
        self.admissions.clear();
    }
}

#[cfg(test)]
impl<D: SqliteDb> BigHive<D> {
    /// Deliver the tree half of a sync without a Keyhive round, as when the
    /// transport breaks between receiving the ciphertext and its key update.
    pub(crate) async fn receive_tree_only(&self, from: &Self, doc: DocumentId) {
        let tree = from.tree_of(doc);
        assert_eq!(self.tree_of(doc), tree);
        let items = from
            .trees
            .unseen(tree, &Default::default(), &Default::default())
            .await
            .unwrap();
        self.trees
            .apply(
                tree,
                crate::sedimentree::Mutation::Save {
                    commits: items.commits.into_iter().map(Into::into).collect(),
                    fragments: items.fragments.into_iter().map(Into::into).collect(),
                },
            )
            .await
            .unwrap();
    }

    /// The sedimentree the hive keeps `doc` in.
    pub(crate) fn tree_of(
        &self,
        doc: keyhive_core::principal::document::id::DocumentId,
    ) -> SedimentreeId {
        let doc = self
            .directory
            .lookup(doc)
            .expect("the hive holds the document");
        self.directory.names(doc).tree
    }

    /// The tree objects `by`'s node asks `peer` for now, as routes of document interest. Empty
    /// when the node is not running.
    pub(crate) fn object_routes(&self, by: IndividualId, peer: Identifier) -> Vec<ObjKey> {
        let principal = PeerId::new(Identifier::from(by).to_bytes());
        self.slot
            .content(principal)
            .map(|content| {
                let peer = PeerId::new(peer.to_bytes());
                if content.selection.restricted() {
                    content
                        .selection
                        .selected(peer)
                        .iter()
                        .map(|doc| ObjKey::new(doc))
                        .collect()
                } else {
                    content.object_routes_of(&peer)
                }
            })
            .unwrap_or_default()
    }
}

impl<D: SqliteDb> BigHive<D> {
    /// The contact card of `of`, an individual of the hive, which a peer takes
    /// ([`receive_keyhive_contact_card`]) before it can give `of` access to anything or run a
    /// keyhive round with it. Handing it over is the embedder's. It needs no node.
    ///
    /// [`receive_keyhive_contact_card`]: Self::receive_keyhive_contact_card
    pub async fn local_keyhive_contact_card(&self, of: IndividualId) -> ContactCard {
        let Served::ContactCard(card) = self
            .keyhive
            .serve(self.acting(of), ServeRequest::ContactCard)
            .await
            .expect("keyhive serves")
        else {
            panic!("ContactCard answers ContactCard");
        };
        ContactCard::from_bytes(&card).expect("our own contact card decodes")
    }

    /// The signed keyhive events that establish `agent` (a group or an individual) as `of` knows it:
    /// its founding and delegations, and the prekey events of the individuals they name. They verify
    /// themselves, so they are a proof a holder can hand to a node that does not know the agent yet
    /// (an invitation carrying the invitee's group), which takes them in with
    /// [`Self::welcome_keyhive_events`].
    pub async fn keyhive_events_of(&self, of: IndividualId, agent: Identifier) -> Vec<Vec<u8>> {
        let Served::EventsForAgent(events) = self
            .keyhive
            .serve(
                self.acting(of),
                ServeRequest::EventsForAgent {
                    agent: agent.to_bytes(),
                    within: None,
                },
            )
            .await
            .expect("keyhive serves")
        else {
            panic!("EventsForAgent answers EventsForAgent");
        };
        events.into_values().collect()
    }

    /// The signed keyhive events that establish a freshly founded member document `doc` as `of`
    /// knows it: `doc`'s root edges (`issuer == doc && subject == doc`), its CGKA operations, and
    /// the prekey events of the individuals they name. Taken in on another node with
    /// [`Self::welcome_doc_events`].
    ///
    /// Queries `of`'s own event set rather than `doc`: keyhive's
    /// `cgka_ops_reachable_by_agent(doc)` removes `doc` from its own standing
    /// (`standing_over_subjects`), so querying `doc` directly returns no CGKA operations.
    pub async fn keyhive_doc_events_of(&self, of: IndividualId, doc: Identifier) -> Vec<Vec<u8>> {
        let raw = self.keyhive_events_of(of, Identifier::from(of)).await;
        let mut by_digest = std::collections::BTreeMap::new();
        let mut decoded = Vec::with_capacity(raw.len());
        for bytes in raw {
            let event =
                <keyhive_core::event::static_event::StaticEvent<crate::keyhive_driver::Ref> as keyhive_codec::traits::Decode>::decode(&bytes)
                    .expect("our own keyhive serves events that decode");
            by_digest.insert(event.digest(), bytes);
            decoded.push(event);
        }
        crate::keyhive_driver::filter_doc_events(doc, decoded)
            .into_iter()
            .map(|event| {
                by_digest
                    .remove(&event.digest())
                    .expect("filtered event came from raw")
            })
            .collect()
    }

    /// The single self-signed root edge that establishes `subject` as `of` knows it
    /// (`issuer == subject && delegation.subject == subject`). Taken in on another node with
    /// [`Self::welcome_root_edge`] so that node can name `subject` as a root audience when founding
    /// a document without receiving any authority over `subject` or its members.
    pub async fn keyhive_root_edge_of(
        &self,
        of: IndividualId,
        subject: Identifier,
    ) -> Option<Vec<u8>> {
        let raw = self.keyhive_events_of(of, Identifier::from(of)).await;
        for bytes in raw {
            let event =
                <keyhive_core::event::static_event::StaticEvent<crate::keyhive_driver::Ref> as keyhive_codec::traits::Decode>::decode(&bytes)
                    .expect("our own keyhive serves events that decode");
            if crate::keyhive_driver::is_root_edge_of(subject, &event) {
                return Some(bytes);
            }
        }
        None
    }

    /// Take in the proof of `group` an invitation carried, as `by`: events from [`Self::keyhive_events_of`]
    /// that establish the group. Keyhive verifies each event; the closure filter that judges what a
    /// peer offers does not (these came with an invitation, not from a peer), but the proof is a
    /// remote node's, so only the establishment of `group` is taken (its own delegations and the
    /// prekeys of the individuals they name) and a proof of anything else, one that does not decode,
    /// or one past the bounds of a group's establishment is refused whole
    /// ([`MembershipError::NotAProof`]) and changes nothing.
    pub async fn welcome_keyhive_events(
        &self,
        by: IndividualId,
        group: Identifier,
        device: Identifier,
        events: &[Vec<u8>],
    ) -> Result<(), MembershipError> {
        let decoded = decode_welcome_events(events.iter().map(Vec::as_slice))?;
        self.keyhive
            .welcome(self.acting(by), group, device, &decoded)
            .await
    }

    /// Take in the proof of a freshly founded member document `doc` carried out of band, as `by`:
    /// events from [`Self::keyhive_doc_events_of`]. Keyhive verifies each event; the closure
    /// filter does not run, so only `doc`'s root edges (`(proxy, Edit)` and `(shared, Read)`
    /// signed by `doc`), its founding CGKA operations, and the prekeys of the individuals they
    /// name are taken. Anything else, an event that does not decode, or a batch past the welcome
    /// bounds is refused whole ([`MembershipError::NotAProof`]) and changes nothing.
    pub async fn welcome_doc_events(
        &self,
        by: IndividualId,
        doc: Identifier,
        proxy: Identifier,
        shared: Identifier,
        events: &[Vec<u8>],
    ) -> Result<(), MembershipError> {
        let decoded = decode_welcome_events(events.iter().map(Vec::as_slice))?;
        self.keyhive
            .welcome_doc(self.acting(by), doc, proxy, shared, &decoded)
            .await
    }

    /// Take in the single self-signed root edge of `subject` carried out of band, as `by`: an
    /// event from [`Self::keyhive_root_edge_of`]. Only a single delegation signed by `subject`
    /// about `subject` to a distinct audience is taken; anything else or an event past the welcome
    /// size bound is refused ([`MembershipError::NotAProof`]) and changes nothing.
    pub async fn welcome_root_edge(
        &self,
        by: IndividualId,
        subject: Identifier,
        event: &[u8],
    ) -> Result<(), MembershipError> {
        let decoded = decode_welcome_events(std::iter::once(event))?;
        self.keyhive
            .welcome_root(self.acting(by), subject, &decoded[0])
            .await
    }

    /// Take a peer's contact card as `by`, durably, whether or not the peer is connected. Keyhive
    /// rounds with the peer, and giving it access to a document, need it. The prekey operation
    /// the card carries is public, and so every individual of the hive knows the peer from now
    /// on; `by` is the one whose keyhive ran the operation.
    pub async fn receive_keyhive_contact_card(
        &self,
        by: IndividualId,
        card: &ContactCard,
    ) -> Result<(), MembershipError> {
        let by = self.acting(by);
        self.keyhive
            .receive_contact_card(by, OUT_OF_BAND, card)
            .await?;
        // A round with the peer that failed for want of this card (`RoundFailure::NoContactCard`)
        // is not retried on a backoff: it waits for the card, and this is what it waits for. A
        // notification of the peer starts a round if it is connected, and is dropped if it is not.
        self.hub.keyhive_changed(
            PeerId::new(Identifier::from(card.id()).to_bytes()),
            PeerId::new(Identifier::from(by).to_bytes()),
        );
        // The card is the hive's, not `by`'s: a sibling's round with the peer that failed for want
        // of it waits for it just the same.
        self.hub
            .card_received(PeerId::new(Identifier::from(card.id()).to_bytes()));
        Ok(())
    }

    /// The power `agent` effectively holds over `resource` (a document or group, by its
    /// identifier) in this hive's keyhive, through every path (direct, group, document), with
    /// revocations counted: `None` if it holds none. A public observable of what this hive has
    /// learned, `big_repo`'s `agent_access_on`. The Keyline is shared by every individual, so no
    /// one is named.
    pub async fn agent_access_on(&self, agent: Identifier, resource: Identifier) -> Option<Power> {
        self.keyline
            .effective_powers(&[(agent, resource)])
            .await
            .expect("Keyline answers an effective power")
            .remove(0)
    }

    /// Start a node that serves as `as_`, an individual of the hive: the keyhive individual it
    /// acts as, whose key is also the subduction principal its sessions sign as. It runs the
    /// subduction node, the keyhive rounds, the content path pulling parts and trees, and the
    /// Hub's peering and standing for `as_`'s views, on an endpoint of its own over this hive's
    /// stores. At most one runs per individual, and a peer connects to one endpoint.
    ///
    /// A hive opened and never served has no network at all: it reads, writes and queries its
    /// own documents.
    ///
    /// **A relay is a node whose individual holds only
    /// [`Relay`](keyline::power::Power::Relay) standing**, and the hive does not know what a
    /// relay is beyond the standing: the individual serves a document only if both the requestor
    /// and it hold [`serves`](crate::sync::serves)-level standing over it
    /// ([`KeylinePolicy`](crate::sync::KeylinePolicy)), stores and forwards the ciphertext its
    /// peers publish, and never starts a Document for what it cannot read.
    ///
    /// [`KeyUnavailable`] if the embedder cannot give the individual's keys now.
    pub async fn serve(
        self: &Arc<Self>,
        as_: IndividualId,
    ) -> Result<ServingNode<D>, KeyUnavailable> {
        let me = self.acting(as_);
        let signer = self.keyring.signer(me).await?;
        let sessions = self.slot.sessions.sibling();
        let access = Access::new(self.keyhive.clone(), sessions.clone(), me).on_card({
            let hub = self.hub.clone();
            // Every full SyncRequest carries the sender's card, even between known peers.
            // Wake rounds blocked on that card; treating receipt as a change would make each
            // request start another full round in the opposite direction.
            move |peer| hub.card_received(PeerId::new(peer))
        });
        let (peers, rounds, tasks, commands) = Peers::start(
            signer,
            access,
            sessions,
            self.db.clone(),
            self.parts.clone(),
            Arc::clone(&self.clock),
            self.wall.clone(),
            self.rng.clone(),
            self.backoff,
            self.trees.clone(),
            self.directory.clone(),
            self.keyhive.clone(),
            me,
            self.hub.clone(),
            Arc::clone(&self.interests),
        )
        .await;
        let (events_tx, events) = async_channel::unbounded();
        self.slot.fill(Active {
            principal: peers.us,
            node: Arc::clone(&peers.node),
            rounds: Arc::new(rounds),
            content: Arc::clone(&peers.content),
            events: events_tx,
        });
        let (stop_pump, stopped) = oneshot::channel();
        let pump = n0_future::task::spawn(node_pump(
            self.hub.clone(),
            peers.clone(),
            events,
            commands,
            stopped,
        ));
        let card = ContactCard::from_bytes(&peers.access.contact_card().await)
            .expect("our own contact card decodes");
        Ok(ServingNode {
            hive: Arc::clone(self),
            peers,
            gate: super::admission::Gate::new(self.accept),
            card,
            tasks,
            stop_pump,
            pump,
        })
    }
}

/// What a node that serves as an individual of the hive reads: the keyhive driver's word of what
/// moved, and the sessions subduction drops, until it is told to stop.
async fn node_pump<D: SqliteDb>(
    hub: HubHandle<super::Output, PeerId, PeerId>,
    peers: Peers<D>,
    events: async_channel::Receiver<Event>,
    commands: async_channel::Receiver<Command>,
    stopped: oneshot::Receiver<()>,
) -> NodePumped<D> {
    let mut node = Lifecycle {
        drivers: Drivers::new(Arc::clone(&peers.content)),
        peers,
        hub,
        links: BTreeMap::new(),
        admissions: BTreeMap::new(),
    };
    let mut stopped = stopped.fuse();
    let mut facts = node.peers.content.facts().subscribe();
    let selection = node.peers.content.selection.clone();
    loop {
        // Biased: what the keyhive moved, then connection lifecycle, then the stop. Any order
        // is one the unbiased `select!` could have taken; it picks by a counter that two runs of
        // one input need not agree on.
        futures::select_biased! {
            event = events.recv().fuse() => match event.expect("the slot holds the sender until the pump has stopped") {
                Event::Standing(docs) => {
                    node.peers.standing(&node.hub, &docs).await;
                    node.peers.standing_subjects(&node.hub).await;
                }
                Event::Subjects => node.peers.standing_subjects(&node.hub).await,
                Event::Route { .. } | Event::ObjectRoute { .. } | Event::Verify { .. }
                    if node.peers.content.selection.restricted() => {},
                Event::Route { peer, part, wanted } => {
                    node.drivers.route(peer, part, wanted).await;
                }
                Event::ObjectRoute {
                    peer,
                    obj,
                    subject,
                    wanted,
                } => {
                    node.drivers.object_route(peer, obj, subject, wanted).await;
                }
                Event::Verify { peer, part } => {
                    node.drivers.verify(peer, part).await;
                    // the mark ended: a waiter on the group reads the fact again
                    node.hub.peering(Peering::NetworkMoved);
                }
                Event::Reevaluate(docs) => node.peers.reevaluate(&docs).await,
                Event::Notified(session) => node.peers.notified(&node.hub, session),
            },
            _ = selection.budget_changed().fuse() => node.drivers.budget_changed().await,
            // a part's sync fact moved: persist full-sync progress and let waiters look again
            event = facts.next().fuse() => {
                if event.fact == big_automata::driver::Fact::Synced
                    && let Ok(peer) = <[u8; 32]>::try_from(event.peer.as_bytes())
                {
                    let local_id = *node.peers.us.as_bytes();
                    let now_ms = node.peers.wall.now_ms();
                    super::sync::record_last_full_sync(
                        &node.peers.content.db,
                        peer,
                        local_id,
                        now_ms,
                    )
                    .await;
                }
                node.hub.peering(Peering::NetworkMoved);
            }
            command = commands.recv().fuse() => match command.expect("the node outlives the pump") {
                Command::Select { peer, id, docs, done } => {
                    let applied = node.drivers.select(peer, id, docs).await;
                    if done.send(applied).is_err() {
                        tracing::trace!("selection waiter cancelled");
                    }
                }
                Command::Lost(id, why) => node.ended(id, Ended::Transport(why)).await,
                Command::PeerLost(session) => node.lost(session).await,
                Command::Ingested => {
                    node.peers.standing_subjects(&node.hub).await;
                    // The certificates are in our Keyline now, and they can name documents this
                    // hive neither holds nor asked for: a host's grant over a drawer it is about
                    // to serve is one. No other input of the Hub follows from those, so whoever
                    // walks the certificate sequence would sleep on until something unrelated.
                    node.hub.peering(Peering::NetworkMoved);
                }
                Command::Establish(establish) => {
                    let Establish { authenticated, admission, rpc, end, done } = *establish;
                    let made = node.established(authenticated, rpc, end, admission).await;
                    // a caller that dropped its connect left nobody to hold the connection:
                    // it is closed, as it would be had the caller never asked
                    if let Err(Ok(connection)) = done.send(made) {
                        node.close_connection(connection.id).await;
                    }
                }
                Command::Close { id, done } => {
                    node.close_connection(id).await;
                    // a caller that dropped its close has nobody to tell: the end stands
                    if done.send(()).is_err() {
                        tracing::debug!("a connection's close was dropped by its caller after the end was applied");
                    }
                }
                Command::Replace { old, new, done } => {
                    let replaced = node.replace(old, new).await;
                    assert!(
                        done.send(replaced).is_ok(),
                        "a replace's caller waits for its answer"
                    );
                }
                Command::Connections { peer, done } => {
                    assert!(
                        done.send(node.connections(&PeerId::new(peer))).is_ok(),
                        "a question's caller waits for its answer"
                    );
                }
            },
            stopped = stopped => {
                stopped.expect("the node outlives the pump");
                node.shutdown();
                return NodePumped { events, commands, drivers: node.drivers };
            }
        }
    }
}

/// What the node's pump owned, handed back when it stops so that nothing is dropped before the
/// node's connections have ended.
struct NodePumped<D: SqliteDb> {
    /// Held so the slot's sender finds it open until the node stops.
    events: async_channel::Receiver<Event>,
    /// Held so the node's loss reports find it open until the node stops.
    commands: async_channel::Receiver<Command>,
    /// The content drivers, which the node's stop ends and joins.
    drivers: Drivers<D>,
}

/// A node's ephemeral topics (see [`ephemeral`](crate::ephemeral)): publish to the peers connected
/// to the node and listen to what they publish, as the identity the node serves as. Cheap to
/// clone. It is `big_repo`'s `BigEphemeral`, gated by the hive's Keyline: a topic that is a
/// document's [`document_topic`](Self::document_topic) is its members'.
pub struct NodeEphemeral<D: SqliteDb> {
    ephemeral: Ephemeral<Conn, EphemeralPolicy<D>, NodeSpawn>,
    directory: DocDirectory<D>,
    /// The individual the node serves as: the one its ephemeral messages are signed and keyed as.
    me: IndividualId,
    keyhive: WeakHandle,
    /// The salt of each sealed payload.
    rng: big_automata::kit::Rng,
}

impl<D: SqliteDb> Clone for NodeEphemeral<D> {
    fn clone(&self) -> Self {
        Self {
            ephemeral: self.ephemeral.clone(),
            directory: self.directory.clone(),
            me: self.me,
            keyhive: self.keyhive.clone(),
            rng: self.rng.clone(),
        }
    }
}

impl<D: SqliteDb> NodeEphemeral<D> {
    /// The topic of the document `doc`: its sedimentree id, which the hive's ephemeral policy
    /// reads as "the document's members only". `None` if the hive holds no such document.
    pub fn document_topic(&self, doc: DocumentId) -> Option<Topic> {
        let doc = self.directory.lookup(doc)?;
        Some(Topic::from(self.directory.names(doc).tree))
    }

    /// Send `payload` on `topic` to the connected peers subscribed to it. Nothing says whether
    /// any heard it.
    ///
    /// On a document's topic the payload is sealed for the document's members under the key of
    /// its current epoch before it leaves, so a relay (which may subscribe and forward) carries
    /// ciphertext it cannot open; if this hive holds no key for the epoch the payload is not sent
    /// ([`PublishError::NoKey`]) and never goes out in the clear. Any other topic is sent as is.
    pub async fn publish(&self, topic: Topic, payload: Vec<u8>) -> Result<(), PublishError> {
        let Some(keyhive) = self.directory.document_of(topic.into()) else {
            self.ephemeral.publish(topic, payload).await;
            return Ok(());
        };
        // a document's topic is never sent in the clear: an individual with no standing over the
        // document holds no key of it, whichever sibling does
        let doc = self
            .directory
            .lookup(keyhive)
            .ok_or(PublishError::NoKey { topic })?;
        let keyed = self
            .keyhive
            .epoch_key(doc, self.me)
            .await
            .ok_or(PublishError::NoKey { topic })?;
        self.ephemeral
            .publish(
                topic,
                ephemeral::seal(topic, &keyed, &payload, self.rng.bytes()),
            )
            .await;
        Ok(())
    }

    /// Publish `payload` exactly as given, as a peer that does not seal would (a modified relay
    /// that holds no key, say), to show that members drop it.
    #[cfg(test)]
    pub(crate) async fn publish_unsealed(&self, topic: Topic, payload: Vec<u8>) {
        self.ephemeral.publish(topic, payload).await;
    }

    /// Listen to `filter`: yields what peers publish on its topic (from its sender, if it names
    /// one) until dropped. On a document's topic a publication is opened with the key of the epoch
    /// it names, and one that does not open (no key for the epoch yet, or never; not sealed by a
    /// member; altered on the way) is dropped.
    pub async fn subscribe(&self, filter: Filter) -> NodeSubscription<D> {
        NodeSubscription {
            inner: self.ephemeral.subscribe(filter).await,
            directory: self.directory.clone(),
            me: self.me,
            keyhive: self.keyhive.clone(),
        }
    }
}

/// The events of one [`Filter`] at a node, document payloads opened (see
/// [`NodeEphemeral::subscribe`]). Dropping it unsubscribes.
pub struct NodeSubscription<D: SqliteDb> {
    inner: Subscription,
    directory: DocDirectory<D>,
    me: IndividualId,
    keyhive: WeakHandle,
}

impl<D: SqliteDb> NodeSubscription<D> {
    /// The next event that opens, or `None` once the router has ended.
    pub async fn recv(&self) -> Option<ephemeral::Event> {
        loop {
            let mut event = self.inner.recv().await?;
            // a topic that names no document of this hive is open (see the policy), and its
            // payload is what the sender made it
            let Some(keyhive) = self.directory.document_of(event.topic.into()) else {
                return Some(event);
            };
            let Some(doc) = self.directory.lookup(keyhive) else {
                tracing::debug!("dropped a payload of a document this hive does not hold");
                continue;
            };
            let Some(epoch) = ephemeral::epoch_of(&event.payload) else {
                tracing::debug!("dropped an unsealed payload on a document topic");
                continue;
            };
            let Some(key) = self.keyhive.epoch_key_for(doc, self.me, epoch).await else {
                tracing::debug!("dropped a payload of an epoch with no key here");
                continue;
            };
            let Some(payload) = ephemeral::open(event.topic, epoch, &key, &event.payload) else {
                tracing::debug!("dropped a payload that does not open");
                continue;
            };
            event.payload = payload;
            return Some(event);
        }
    }
}

/// A node serving as one individual of the hive ([`BigHive::serve`]): its endpoint. The embedder
/// makes the transports ([`connect`](Self::connect),
/// [`accept`](Self::accept)) and the node makes them sessions. Stop it with
/// [`shutdown`](Self::shutdown) before the hive.
pub struct ServingNode<D: SqliteDb> {
    hive: Arc<BigHive<D>>,
    /// What the node has admitted of the connections it accepts.
    gate: Arc<super::admission::Gate>,
    peers: Peers<D>,
    /// The identity's contact card, which a principal takes to know it as an agent.
    card: ContactCard,
    tasks: NodeTasks,
    stop_pump: oneshot::Sender<()>,
    pump: n0_future::task::JoinHandle<NodePumped<D>>,
}

impl<D: SqliteDb> ServingNode<D> {
    /// Opt a new serving identity out of all implicit replication before publishing it.
    /// Keyhive handshakes and grant exchange continue independently of content selection.
    pub fn restrict_replication(&mut self) {
        self.peers.content.selection.restrict();
    }

    /// Blob imports and history pulls share the same in-flight reservation.
    pub fn replication_slot(&self) -> Arc<tokio::sync::Semaphore> {
        self.peers.content.selection.slot()
    }

    /// Install a single retained signed-history ceiling across all incoming
    /// sources of this identity. An exhausted scope parks pulls until replaced.
    pub async fn replication_budget(
        &self,
        documents: &[DocumentId],
        bytes: u64,
    ) -> tokio::sync::watch::Receiver<bool> {
        self.peers
            .content
            .selection
            .budget(
                &self.hive.db,
                documents
                    .iter()
                    .map(|d| super::directory::names_of(*d).tree)
                    .collect(),
                bytes,
            )
            .await
    }

    /// Replace the live selection on this restricted connection. Both principals still
    /// need effective standing. Keep selecting agreed documents during a quota block:
    /// their held history remains readable, but only funded documents are pulled.
    /// Remove expired or withdrawn selections even if their budget is already blocked.
    /// Returns false for a stale session or an ordinary (uncontrolled) realm.
    pub async fn select_replication(
        &self,
        connection: &Connection,
        documents: &[DocumentId],
    ) -> bool {
        let (done, result) = oneshot::channel();
        let docs = documents
            .iter()
            .map(|doc| Identifier::from(*doc).to_bytes())
            .collect();
        self.peers
            .commands
            .send(Command::Select {
                peer: PeerId::new(connection.peer.to_bytes()),
                id: connection.id,
                docs,
                done,
            })
            .await
            .expect("a serving node owns its pump");
        result.await.expect("the pump applies each selection")
    }

    /// The individual the node serves as.
    pub fn individual(&self) -> IndividualId {
        self.peers.me
    }

    /// The card a principal takes ([`BigHive::receive_keyhive_contact_card`]) to know this
    /// individual as an agent, which it must before it can delegate to it or run a round with it.
    /// To make it a relay, delegate it [`Relay`](keyline::power::Power::Relay) only.
    pub fn contact_card(&self) -> &ContactCard {
        &self.card
    }

    /// The node's ephemeral topics: publish and subscribe to the peers connected to this node.
    /// A hive that is not served has none.
    pub fn ephemeral(&self) -> NodeEphemeral<D> {
        NodeEphemeral {
            ephemeral: self.peers.ephemeral.clone(),
            directory: self.peers.directory.clone(),
            me: self.peers.me,
            keyhive: self.peers.keyhive.downgrade(),
            rng: self.peers.rng.clone(),
        }
    }

    /// The hive's injected time, which an in-process server of this node's parts runs on.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn clock(&self) -> big_automata::kit::Clock {
        Arc::clone(&self.hive.clock)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn hive(&self) -> &Arc<BigHive<D>> {
        &self.hive
    }

    /// The part store, for the embedder to bind to its RPC server (`big_automata_rpc` hosts a
    /// `ReplayService` over it; a test hosts an `InProcessServer`): what a connected peer pulls our
    /// parts from. It is the hive's one store read as this individual: what it lists a peer is what
    /// the individual could also serve that peer ([`GroupPartPolicy`] is two-sided), so a peer of
    /// one individual learns nothing of the documents only a sibling holds. Only [`HIVE_DOCS`] is
    /// read as the individual: every other served namespace (one added with
    /// [`BigHive::add_namespace`]) keeps the policy it was registered with, whoever serves.
    pub fn part_store(&self) -> big_automata_sqlite::SqlitePartStore<D> {
        self.peers
            .parts
            .store()
            .with_policy_for(&HIVE_DOCS, GroupPartPolicy::serving(self.peers.me.into()))
    }

    /// Dial `peer` over `transport`, an open byte transport to it: sign the handshake as this node
    /// and, if `peer` is who answers, make the connection a session. Returns the peer. The Hub
    /// then runs the keyhive round with it, which needs its contact card
    /// ([`receive_keyhive_contact_card`](BigHive::receive_keyhive_contact_card)).
    pub async fn connect<T>(
        &self,
        transport: T,
        rpc: impl PeerRpc,
        peer: Identifier,
    ) -> Result<Connection, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let end = ConnEnd::new(self.peers.commands.clone());
        let link = Link::new(transport, Arc::clone(&end));
        let audience = Audience::known(PeerId::new(peer.to_bytes()));
        let (authenticated, ()) = handshake::initiate::<Sendable, _, _, _, _>(
            Hand(link),
            |hand, _| (MessageTransport::new(hand.0), ()),
            &self.peers.signer,
            audience,
            self.peers.wall.now(),
            Nonce::from_u128(self.peers.rng.u128()),
        )
        .await
        .map_err(|error| NetError::Handshake(format!("{error:?}")))?;
        self.peers
            .establish(authenticated, Arc::new(rpc), end, None)
            .await
    }

    /// Take a place under the node's [`AcceptLimits`](super::AcceptLimits) for a connection that has
    /// just arrived, before reading anything of it: the first of the two points a connection is
    /// refused. `Err` is the node at its total; the embedder turns the peer away (iroh closes the QUIC
    /// connection with an application code) having spent nothing on it, and the connections
    /// standing are untouched. Hand the [`Admission`](super::Admission) to [`accept`](Self::accept).
    pub fn admit(&self) -> Result<super::Admission, NetError> {
        self.gate.admit()
    }

    /// Accept a peer that dialed over `transport`: verify its signed handshake and make the
    /// connection a session. Returns the connection, whose peer is whoever signed. The second point
    /// a connection is refused is here: the handshake names the peer, and one that already holds its
    /// [`per_peer`](super::AcceptLimits::per_peer) connections is [`NetError::AcceptLimit`], with no
    /// session made, so the ones it holds stand. `admission` is from [`admit`](Self::admit) and goes
    /// with the connection until it ends.
    pub async fn accept<T>(
        &self,
        mut admission: super::Admission,
        transport: T,
        rpc: impl PeerRpc,
    ) -> Result<Connection, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let end = ConnEnd::new(self.peers.commands.clone());
        let link = Link::new(transport, Arc::clone(&end));
        let us = PeerId::from(self.peers.signer.verifying_key());
        let (authenticated, ()) = handshake::respond::<Sendable, _, _, _, _>(
            Hand(link),
            |hand, _| (MessageTransport::new(hand.0), ()),
            &self.peers.signer,
            self.peers.node.nonce_cache(),
            us,
            None,
            self.peers.wall.now(),
            MAX_DRIFT,
        )
        .await
        .map_err(|error| NetError::Handshake(format!("{error:?}")))?;
        admission.bind(*authenticated.peer_id().as_bytes())?;
        self.peers
            .establish(authenticated, Arc::new(rpc), end, Some(admission))
            .await
    }

    /// Close one connection of this node, and only it: its transport is disconnected and its end
    /// is applied **before this returns**, so a sync issued the instant it does cannot start a
    /// round against the connection that was closed. Closing a connection that a newer one of
    /// the same peer replaced leaves the newer one, and closing the current one promotes the
    /// newest that remains (old `close_connection`, `big_repo/lib.rs:1385-1430`, whose
    /// replacement gate was the connection's end flag). Closing a connection that already ended
    /// does nothing.
    pub async fn close_connection(&self, connection: &Connection) {
        self.peers.close_connection(connection.id).await;
    }

    /// The standing connections of `peer`, the **current** one last and the others oldest first:
    /// the one the node speaks over is the last. Empty for a peer with none.
    pub async fn connections(&self, peer: Identifier) -> Vec<Connection> {
        self.peers.connections(peer.to_bytes()).await
    }

    /// Make `new` the current connection of its peer and end `old` with [`Ended::Replaced`],
    /// leaving `old`'s transport up for the caller to close. See the module docs' laws on
    /// connection management: the peer has a session throughout, and the hive chooses nothing.
    /// `Err` if either connection is over already (the caller raced its end); both must be of one
    /// peer and distinct, or the call panics.
    pub async fn replace(&self, old: &Connection, new: &Connection) -> Result<(), ReplaceError> {
        self.peers.replace(old.id, new.id).await
    }

    /// [`BigHive::sync_doc_with_peer`] as this node's individual: a node *is* an individual, so
    /// this only fills in who acts.
    pub async fn sync_doc_with_peer(
        &self,
        doc: DocumentId,
        peer: Identifier,
    ) -> Result<super::SyncDocReceipt, super::SyncDocError> {
        self.hive
            .sync_doc_with_peer(self.individual(), doc, peer)
            .await
    }

    /// [`BigHive::sync_keyhive_with_peer`] as this node's individual.
    pub async fn sync_keyhive_with_peer(
        &self,
        peer: Identifier,
    ) -> Result<(), super::SyncKeyhiveError> {
        self.hive
            .sync_keyhive_with_peer(self.individual(), peer)
            .await
    }

    /// Stop the node: its pump, then its connections and the content path and the node's tasks. The
    /// hive stays open, and another node may serve it.
    pub async fn shutdown(self) {
        let Self {
            hive,
            peers,
            tasks,
            stop_pump,
            pump,
            ..
        } = self;
        stop_pump.send(()).expect("the pump outlives the node");
        let NodePumped {
            events,
            commands,
            drivers,
        } = pump.await.expect("the node's pump ended cleanly");
        // nothing tells the node of the keyhive driver's word from here on
        hive.slot.empty_out(peers.us);
        // the node's connections go, which reports each session lost to the receiver the pump
        // handed back, held until they have
        peers.stop(tasks, drivers).await;
        drop((events, commands));
    }

    /// The node is killed: its tasks end where they stand, with nothing told and nothing awaited,
    /// as a process that dies does. Its connections are not disconnected, and the transports it
    /// held are dropped with it, which is how a peer sees them go. What a task had in flight
    /// (a statement not yet committed, a frame half sent) is lost; what committed is in the
    /// database. The hive stays open: [`BigHive::crash`] ends it.
    #[cfg(test)]
    pub(crate) fn crash(self) {
        let Self { pump, tasks, .. } = self;
        pump.abort();
        tasks.crash();
    }

    /// How many commands wait for the node's loop, which runs only when the caller yields on a
    /// single-threaded runtime.
    #[cfg(test)]
    pub(crate) fn commands_queued(&self) -> usize {
        self.peers.commands.len()
    }

    /// Returns once the node's loop has applied every command sent before this: the loop is
    /// sequential, so a close of a connection nobody holds is answered after them.
    #[cfg(test)]
    pub(crate) async fn settled(&self) {
        self.peers.close_connection(SessionId::MAX).await;
    }

    /// What subduction tells the node when it drops its last connection with `peer` (a handler's
    /// failure does, with the transport still up), told to the node directly and applied before
    /// this returns. The transport is not touched. For tests of an embedder's reaction to
    /// [`Ended::SessionDropped`], which subduction's own handler failures are too indirect to
    /// cause on demand.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn drop_session(&self, peer: Identifier) {
        self.peers
            .commands
            .send(Command::PeerLost(Session::new(
                PeerId::new(peer.to_bytes()),
                self.peers.us,
            )))
            .await
            .expect("the node's loop runs");
        // the loop is sequential: a close of a connection nobody holds is answered after the drop
        self.peers.close_connection(SessionId::MAX).await;
    }

    /// Whether a keyhive session with `peer` is open.
    #[cfg(test)]
    pub(crate) fn has_session(&self, peer: Identifier) -> bool {
        self.peers.sessions.of(&peer.to_bytes()).is_some()
    }

    /// Every keyhive event this node's individual holds, in keyhive's encoding: what a peer would
    /// copy to replay this node's history.
    #[cfg(test)]
    pub(crate) async fn keyhive_events(&self) -> Vec<Vec<u8>> {
        self.peers
            .access
            .all_agent_events(&Default::default())
            .await
            .expect("keyhive serves")
            .events
            .into_iter()
            .map(|(_, bytes)| bytes)
            .collect()
    }

    /// A signed keyhive frame handed to this node's protocol the way a received one is (the keyhive
    /// handler calls `handle_message` with the verified sender), as if `from` sent it. The reply a handled message earns is sent over a connection the test does
    /// not hold, so an `Err` that is only that is not a refusal: the caller reads what the node
    /// holds.
    #[cfg(test)]
    pub(crate) async fn handle_keyhive_frame(
        &self,
        from: &KeyhivePeerId,
        signed: Vec<u8>,
    ) -> String {
        match self
            .peers
            .handler
            .primary()
            .handle_message(from, subduction_keyhive::SignedMessage::new(signed), None)
            .await
        {
            Ok(outcome) => format!("handled: {outcome:?}"),
            Err(error) => format!("{error:?}"),
        }
    }

    /// `payload` signed by this node's individual, as the keyhive protocol signs its messages.
    #[cfg(test)]
    pub(crate) async fn sign_keyhive(&self, payload: Vec<u8>) -> Vec<u8> {
        self.peers
            .access
            .sign_bytes(payload)
            .await
            .expect("keyhive signs")
    }
}
