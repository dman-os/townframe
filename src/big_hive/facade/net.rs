//! The hive's serving nodes: a subduction node over the hive's stores, the keyhive protocol running on it
//! over the one keyhive instance the driver owns, and the Hub's keyhive rounds ([`NetRounds`])
//! that drive the protocol.
//!
//! # Opening a hive is not serving it
//!
//! [`BigHive::open`] starts no node: a hive opened and never served reads, writes and queries its
//! own documents with no network, no identity beyond its keyhive individual, no rounds and no peers
//! (a checkout that is not the one that syncs, in the words of the multiprocessing entry of the
//! dev log). A node is a separate start with its own shutdown, over the one store and Keyline
//! graph, and each runs on an endpoint of its own: **never more than one node identity on one
//! endpoint**.
//!
//! - [`BigHive::serve`] is the node of the hive's own identity, the keyhive individual it reads and
//!   writes as ([`Config::identity_seed`](crate::Config::identity_seed)), whose key is also the
//!   subduction principal its sessions sign as. It runs everything below: the keyhive rounds, the
//!   content path and the Hub's peering and standing.
//! - [`BigHive::serve_relay`] is a node of a serving-only identity: a signing key and Keyline
//!   standing, no keyhive secrets, so no rounds, no pulls and no Hub peering (it pulls nothing).
//!   It answers sedimentree fetches addressed to it from the shared stores, when the requestor and
//!   it both hold [`serves`](crate::sync::serves)-level standing over the document. Any number run
//!   at once.
//!
//! # What the embedder brings: a transport, at connect and accept only
//!
//! [`ServingNode::connect`] and [`ServingNode::accept`] (and [`RelayNode::accept`]) take one byte transport (subduction's
//! `Transport`) already open to the peer, run subduction's signed handshake over it as the node's
//! principal, and make the result a session. Nothing else of the hive names a transport: it is
//! erased there ([`Link`]) so the hive, its handler stack and its handles stay one type whatever
//! the embedder connects over (iroh, a websocket, an in-process channel in tests).
//!
//! # One handler stack
//!
//! The hive's own node is `SubductionBuilder::build_composed` over the hive's sedimentree store, served by
//! [`KeylinePolicy`], with a [`WireHandler`] of three families: sync, keyhive and ephemeral. The
//! hive speaks the first two; the third is [`Ignore`], so a peer that sends an ephemeral frame
//! gets no answer. The keyhive handler runs the fork's `KeyhiveProtocol` over [`Access`], the
//! keyhive driver's [`KeyhiveAccess`], with [`NoStorage`]: the hive's database is the durable copy
//! of what a round ingests, so the protocol keeps no second one.
//!
//! # Sessions and introductions
//!
//! A connection is one keyhive session ([`Sessions`], which also tells the driver) and one Hub
//! peer (the subduction peer id; the principal is always ours, the node's). A peer's keyhive
//! contact card is out of band: [`BigHive::local_keyhive_contact_card`] is what the embedder
//! hands to a peer, and [`BigHive::receive_keyhive_contact_card`] takes the peer's, before or
//! after connecting. It is taken under [`OUT_OF_BAND`], a session no connection has, because the
//! card is not a frame of any connection.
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
//! # Losing a peer
//!
//! The composed handler is wrapped in [`Hooked`], which tells the notice pump which session
//! subduction dropped. The pump ends the keyhive session and tells the Hub the peer is gone,
//! unless the session already connected again.

use keyline::power::Power;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use crate::coordinator::DocId;
use crate::translate::Directory as _;
use big_automata::PartKey;
use big_automata::sessions::interest::Tier;
use big_automata_sqlite::SqlitePartStore;
use dupe::Dupe;
use future_form::Sendable;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::stream::AbortHandle;
use keyhive_core::contact_card::ContactCard;
use keyhive_crypto::identifier::Identifier;
use sedimentree_core::depth::CountLeadingZeroBytes;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;
use subduction_composed::Ignore;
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
use subduction_core::spawn::Spawn;
use subduction_core::subduction::Subduction;
use subduction_core::subduction::builder::SubductionBuilder;
use subduction_core::timestamp::TimestampSeconds;
use subduction_core::transport::Transport;
use subduction_core::transport::message::MessageTransport;
use subduction_crypto::nonce::Nonce;
use subduction_crypto::signer::memory::MemorySigner as SubductionSigner;
use subduction_ephemeral::message::EphemeralMessage;
use subduction_keyhive::KeyhiveAccess;
use subduction_keyhive::KeyhiveMessage;
use subduction_keyhive::KeyhivePeerId;
use subduction_keyhive::MessageOutcome;
use subduction_keyhive::NoStorage;
use subduction_keyhive::SyncMode;
use subduction_keyhive::handler::KeyhiveHandler;
use subduction_keyhive::handler::OutcomeObserver;
use tokio::sync::watch;

use super::BigHive;
use super::content::Backoff;
use super::content::Content;
use super::content::PeerRpc;
use super::directory::DocDirectory;
use crate::document::Outcome;
use crate::hub::driver::HubHandle;
use crate::hub::driver::Network;
use crate::hub::driver::Peering;
use crate::hub::driver::Rounds;
use crate::keyhive_boundary::ServeRequest;
use crate::keyhive_boundary::Served;
use crate::keyhive_boundary::SessionId;
use crate::keyhive_driver::Access;
use crate::keyhive_driver::Handle;
use crate::keyhive_driver::LockedError;
use crate::keyhive_driver::MemberHook;
use crate::keyhive_driver::Sessions;
use crate::sedimentree::SedimentreeStore;
use crate::sync::KeylinePolicy;
use crate::sync::Timer;

/// The session a contact card taken out of band is held under: no connection has it
/// ([`Sessions`] counts from 1).
pub(super) const OUT_OF_BAND: SessionId = 0;

/// How far a peer's clock may be from ours at a handshake.
const MAX_DRIFT: Duration = Duration::from_secs(600);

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
}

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

/// The embedder's transport, erased, which is what the node's connections are made of. Two links
/// are equal when they are clones of one transport.
#[derive(Clone)]
pub(super) struct Link(Arc<dyn Wires>);

impl Link {
    fn new(transport: impl Transport<Sendable> + Send + Sync + 'static) -> Self {
        Self(Arc::new(transport))
    }
}

impl PartialEq for Link {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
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
        self.0.send(bytes.to_vec())
    }

    fn recv_bytes(&self) -> BoxFuture<'_, Result<Vec<u8>, LinkError>> {
        self.0.recv()
    }

    fn disconnect(&self) -> BoxFuture<'_, Result<(), LinkError>> {
        self.0.disconnect()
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

/// Spawns what the node runs in the background (message dispatch, requests in flight).
#[derive(Clone, Copy, Default)]
pub(crate) struct NodeSpawn;

impl Spawn<Sendable> for NodeSpawn {
    fn spawn(&self, fut: BoxFuture<'static, ()>) -> AbortHandle {
        let (task, abort) = futures::future::abortable(fut);
        // aborting is how the node cancels a task, and it ends the task
        n0_future::task::spawn(async move { task.await.ok() });
        abort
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
type Composed<D> = WireHandler<
    Shared<SyncHandler<Sendable, Effects<D>, Conn, CountLeadingZeroBytes>>,
    KeyhiveStack,
    Ignore<EphemeralMessage>,
>;
type Stack<D> = Hooked<Composed<D>>;
pub(super) type Node<D> =
    Subduction<'static, Sendable, Effects<D>, Conn, Stack<D>, CountLeadingZeroBytes>;

/// What a serving-only identity's node runs: the same envelope as the hive's own, with the sync
/// family answered and the keyhive and ephemeral families dropped (it holds no keyhive secrets to
/// sign a round with, and publishes nothing).
type RelayStack<D> = WireHandler<
    Shared<SyncHandler<Sendable, Effects<D>, Conn, CountLeadingZeroBytes>>,
    Ignore<KeyhiveMessage>,
    Ignore<EphemeralMessage>,
>;
type RelayInner<D> =
    Subduction<'static, Sendable, Effects<D>, Conn, RelayStack<D>, CountLeadingZeroBytes>;

/// The handler stack with a report of each session subduction drops, to the notice pump.
pub(super) struct Hooked<H> {
    inner: H,
    lost: async_channel::Sender<Session>,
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

    fn on_peer_disconnect(&self, session: Session) -> BoxFuture<'_, ()> {
        async move {
            self.inner.on_peer_disconnect(session).await;
            // the pump holds the receiver until the node has stopped
            self.lost
                .send(session)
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
#[derive(Clone, Default)]
pub(super) struct Waits(Arc<Mutex<BTreeMap<[u8; 32], watch::Sender<Round>>>>);

impl Waits {
    /// Wait for the answer of the round about to start with `peer`. The Hub runs one round per
    /// peer at a time, and dropping the wait (a cancelled round) ends it.
    fn expect(&self, peer: PeerId) -> Pending<'_> {
        let (tx, rx) = watch::channel(Round::Waiting);
        let previous = self
            .0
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
            .0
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
            .0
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

impl Rounds<PeerId> for NetRounds {
    async fn round(&self, peer: PeerId) -> Outcome<u64> {
        let id = Identifier::from_bytes(*peer.as_bytes())
            .expect("a peer that signed a handshake has a valid key");
        match self.access.is_known_agent(id).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(%peer, "no keyhive round: we hold no contact card of the peer");
                return Outcome::Failed;
            }
            Err(error) => {
                tracing::warn!(%peer, %error, "no keyhive round: keyhive could not be asked");
                return Outcome::Failed;
            }
        }
        let mut pending = self.waits.expect(peer);
        if let Err(error) = self
            .handler
            .primary()
            .sync_with_peer(&KeyhivePeerId::from_bytes(*peer.as_bytes()), SyncMode::Full)
            .await
        {
            tracing::warn!(%peer, %error, "a keyhive round could not be started");
            return Outcome::Failed;
        }
        match pending.settled().await {
            Round::Answered => Outcome::Done(0),
            Round::Failed => Outcome::Failed,
            Round::Waiting => unreachable!("settled waits for an outcome"),
        }
    }
}

/// What the hive's network-facing parts (the Hub's [`Network`] and [`Rounds`], and the notice
/// pump's forwarding) reach the running node through. A hive opens with no node and the slot
/// empty, which is a hive with no peers: nothing is connected, a dial is refused, a round fails,
/// and what the keyhive driver would tell a node has no one to be told to. A node that serves
/// the hive's own identity ([`BigHive::serve`](super::BigHive::serve)) fills it and empties it
/// when it shuts down.
pub(super) struct Slot<D: SqliteDb>(Mutex<Option<Active<D>>>);

/// What the hive's parts reach of the node that is running.
struct Active<D: SqliteDb> {
    node: Arc<Node<D>>,
    rounds: Arc<NetRounds>,
    /// What the keyhive driver told the hive that the node follows: the node's own pump reads it.
    events: async_channel::Sender<Event>,
}

/// What the keyhive driver tells the node of.
pub(super) enum Event {
    /// The documents whose key epoch or readers moved: who may serve them may have changed.
    Standing(Vec<DocId>),
    /// Events were committed that the peer of the session may be interested in.
    Notified(SessionId),
}

impl<D: SqliteDb> Slot<D> {
    pub(super) fn empty() -> Arc<Self> {
        Arc::new(Self(Mutex::new(None)))
    }

    fn fill(&self, active: Active<D>) {
        let previous = self
            .0
            .lock()
            .expect("never held across a panic")
            .replace(active);
        assert!(
            previous.is_none(),
            "the hive's own identity serves on one node at a time: shut the running one down first"
        );
    }

    fn empty_out(&self) {
        self.0
            .lock()
            .expect("never held across a panic")
            .take()
            .expect("the node that empties the slot filled it");
    }

    /// Tell the running node, if any. The channel is unbounded and the node's pump holds its
    /// receiver until the node has emptied the slot, which is done under this lock, so the send
    /// cannot find it closed.
    pub(super) fn tell(&self, event: Event) {
        if let Some(active) = self.0.lock().expect("never held across a panic").as_ref() {
            active
                .events
                .try_send(event)
                .expect("the node's pump holds the receiver while the slot is filled");
        }
    }

    fn node(&self) -> Option<Arc<Node<D>>> {
        self.0
            .lock()
            .expect("never held across a panic")
            .as_ref()
            .map(|active| Arc::clone(&active.node))
    }

    fn rounds(&self) -> Option<Arc<NetRounds>> {
        self.0
            .lock()
            .expect("never held across a panic")
            .as_ref()
            .map(|active| Arc::clone(&active.rounds))
    }
}

/// The Hub's network over the node's connections. The embedder makes them ([`ServingNode::connect`]), so
/// a session the Hub dials is open when its connection is, and one the Hub closes is only the Hub
/// letting go of it: the connection is the embedder's, carries the keyhive protocol, and ends when
/// the peer is lost or the node stops. Routes are subsumed by the part route the connection starts.
/// With no node running there is no session to dial.
pub(super) struct Connections<D: SqliteDb>(pub(super) Arc<Slot<D>>);

impl<D: SqliteDb> Network<PeerId, PeerId> for Connections<D> {
    async fn dial(&self, peer: PeerId, principal: PeerId) -> bool {
        let Some(node) = self.0.node() else {
            return false;
        };
        node.get_connection(&Session::new(peer, principal))
            .await
            .is_some()
    }

    fn close(&self, _: PeerId, _: PeerId) {}

    /// A document's route is the part route a connection starts (see the content module docs).
    fn add_route(&self, _: DocId, _: PeerId, _: PeerId) {}

    fn remove_route(&self, _: DocId, _: PeerId, _: PeerId) {}
}

/// The Hub's rounds, run by whichever node is running; none is a failed round.
pub(super) struct SlotRounds<D: SqliteDb>(pub(super) Arc<Slot<D>>);

impl<D: SqliteDb> Rounds<PeerId> for SlotRounds<D> {
    async fn round(&self, peer: PeerId) -> Outcome<u64> {
        match self.0.rounds() {
            Some(rounds) => rounds.round(peer).await,
            None => Outcome::Failed,
        }
    }
}

/// What the hive keeps of its node: enough to make a connection a session, and to follow one
/// that is lost. Clones share everything.
pub(super) struct Peers<D: SqliteDb> {
    node: Arc<Node<D>>,
    handler: KeyhiveStack,
    sessions: Sessions,
    keyhive: Handle,
    access: Access,
    signer: SubductionSigner,
    members: Arc<MemberHook<D>>,
    content: Arc<Content<D>>,
    keyline: keyline_sqlite::SqliteKeyline<(), D>,
    directory: DocDirectory<D>,
    parts: SqlitePartStore<D>,
}

impl<D: SqliteDb> Clone for Peers<D> {
    fn clone(&self) -> Self {
        Self {
            node: Arc::clone(&self.node),
            handler: self.handler.clone(),
            sessions: self.sessions.clone(),
            keyhive: self.keyhive.clone(),
            access: self.access.dupe(),
            signer: self.signer.clone(),
            members: Arc::clone(&self.members),
            content: Arc::clone(&self.content),
            keyline: self.keyline.clone(),
            directory: self.directory.clone(),
            parts: self.parts.clone(),
        }
    }
}

/// A node's own tasks, which end when it is shut down.
pub(super) struct NodeTasks(Vec<n0_future::task::JoinHandle<()>>);

impl NodeTasks {
    /// Run a node's listener and its connection manager, which both end when it shuts down.
    fn spawn(
        &mut self,
        listener: impl Future<Output = Result<(), impl fmt::Debug>> + Send + 'static,
        manager: impl Future<Output = Result<(), impl fmt::Debug>> + Send + 'static,
    ) {
        self.0.push(n0_future::task::spawn(async move {
            listener.await.expect("the node's listener ended cleanly");
        }));
        self.0.push(n0_future::task::spawn(async move {
            manager.await.expect("the node's manager ended cleanly");
        }));
    }
}

impl<D: SqliteDb> Peers<D> {
    /// Build the node over the hive's stores and the keyhive driver, and start its tasks.
    /// Returns the Hub's rounds, and the receiver of the sessions the node drops.
    #[expect(clippy::too_many_arguments, reason = "the pieces of one node")]
    pub(super) async fn start(
        signer: SubductionSigner,
        db: D,
        parts: SqlitePartStore<D>,
        clock: big_automata::kit::Clock,
        backoff: Backoff,
        trees: Trees<D>,
        directory: DocDirectory<D>,
        keyhive: Handle,
        members: Arc<MemberHook<D>>,
    ) -> (Self, NetRounds, NodeTasks, async_channel::Receiver<Session>) {
        let sessions = Sessions::default();
        let access = Access::new(keyhive.clone(), sessions.clone());
        let us = PeerId::from(signer.verifying_key());
        let protocol = Arc::new(subduction_keyhive::KeyhiveProtocol::new(
            Arc::new(async_lock::Mutex::new(access.dupe())),
            NoStorage,
            KeyhivePeerId::from_bytes(*us.as_bytes()),
            access.contact_card().await,
        ));
        let waits = Waits::default();
        let (lost, lost_rx) = async_channel::unbounded();
        let (node, listener, manager, handler) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(
                trees.clone(),
                Arc::new(KeylinePolicy::new(
                    keyline_sqlite::SqliteKeyline::new(db.clone()),
                    directory.clone(),
                )),
            )
            .minimized_tree_store(trees)
            .spawner(NodeSpawn)
            .timer(Timer)
            .build_composed::<Sendable, Conn, Stack<D>, _>(|sync| {
                let keyhive_handler: KeyhiveStack =
                    KeyhiveHandler::new(protocol, sync.connections(), waits.clone());
                (
                    Arc::new(Hooked {
                        inner: WireHandler::new(
                            Shared(sync),
                            keyhive_handler.clone(),
                            Ignore::new(),
                        ),
                        lost,
                    }),
                    keyhive_handler,
                )
            });
        let mut tasks = NodeTasks(Vec::new());
        tasks.spawn(listener, manager);
        let (content, release) = Content::start(
            db.clone(),
            parts.clone(),
            clock,
            directory.clone(),
            Arc::clone(&node),
            us,
            PartKey::new(us.as_bytes()),
            backoff,
        )
        .await;
        members.bind(release);
        let rounds = NetRounds {
            handler: handler.clone(),
            access: access.dupe(),
            waits,
        };
        (
            Self {
                node,
                handler,
                sessions,
                keyhive,
                access,
                signer,
                members,
                content: Arc::new(content),
                keyline: keyline_sqlite::SqliteKeyline::new(db),
                directory,
                parts,
            },
            rounds,
            tasks,
            lost_rx,
        )
    }

    /// Make `authenticated` a session: open the keyhive session before the node can deliver a
    /// frame of it, then register it with the node and the keyhive handler, and tell the Hub the
    /// peer is connected and that its keyhive is wanted.
    async fn established(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        authenticated: Authenticated<Conn, Sendable>,
        rpc: Arc<dyn PeerRpc>,
    ) -> Result<PeerId, NetError> {
        let peer = authenticated.peer_id();
        let session = authenticated.session();
        let ours = session.local();
        self.sessions
            .open(&self.keyhive, &KeyhivePeerId::from_bytes(*peer.as_bytes()));
        if let Err(error) = self.node.add_connection(authenticated).await {
            self.sessions
                .close(&self.keyhive, &KeyhivePeerId::from_bytes(*peer.as_bytes()));
            return Err(NetError::Refused(format!("{error:?}")));
        }
        self.handler
            .add_peer(session)
            .await
            .expect("the keyhive handler speaks for the node's principal");
        self.content.attach(peer, rpc).await;
        hub.peering(Peering::Connected {
            peer,
            default_principal: ours,
        });
        let docs: Vec<DocId> = self
            .directory
            .documents()
            .into_iter()
            .filter_map(|doc| self.directory.lookup(doc))
            .collect();
        self.standing(hub, &docs).await;
        hub.keyhive_changed(peer);
        Ok(peer)
    }

    /// Subduction dropped `session`: end its keyhive session and tell the Hub, unless the peer
    /// connected again in between (a new connection is a new session of the same peer, which
    /// the node would have reported first).
    pub(super) async fn lost(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        session: Session,
    ) {
        if self.node.get_connection(&session).await.is_some() {
            return;
        }
        let peer = session.remote();
        let closed = self
            .sessions
            .close(&self.keyhive, &KeyhivePeerId::from_bytes(*peer.as_bytes()));
        if closed.is_some() {
            self.content.detach(peer);
            hub.peering(Peering::Disconnected(peer));
        }
    }

    /// Tell the Hub which connected peers may serve each of `docs`: those whose current standing
    /// in our Keyline is [`serves`](crate::sync::serves)-level, the floor the serving policy uses.
    /// It is the full replacement the Hub asks for, so a peer that lost its standing is absent.
    pub(super) async fn standing(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        docs: &[DocId],
    ) {
        if docs.is_empty() {
            return;
        }
        let subjects: Vec<Identifier> = docs
            .iter()
            .map(|doc| self.directory.names(*doc).keyhive.into())
            .collect();
        let us = PeerId::from(self.signer.verifying_key());
        let mut eligible: Vec<BTreeMap<(PeerId, PeerId), Tier>> = vec![BTreeMap::new(); docs.len()];
        for key in self.sessions.peers() {
            let audience = Identifier::from_bytes(key).expect("a peer's identity is a valid key");
            let powers = self
                .keyline
                .effective_powers(audience, &subjects)
                .await
                .expect("Keyline answers an effective power");
            for (power, eligible) in powers.into_iter().zip(&mut eligible) {
                if crate::sync::serves(power) {
                    eligible.insert((PeerId::new(key), us), Tier::Default);
                }
            }
        }
        for (doc, eligible) in docs.iter().zip(eligible) {
            hub.peering(Peering::Standing {
                doc: *doc,
                eligible,
            });
        }
    }

    /// Our keyhive committed events the keyhive driver judged the peer of `session` may be
    /// interested in: the Hub should run a round with it. A session that is gone is stale news.
    pub(super) fn notified(
        &self,
        hub: &HubHandle<super::Output, PeerId, PeerId>,
        session: SessionId,
    ) {
        if let Some(peer) = self.sessions.peer_of(session) {
            hub.keyhive_changed(PeerId::new(peer));
        }
    }

    /// Disconnect every peer and stop the node's tasks, waiting for them to end.
    pub(super) async fn stop(self, tasks: NodeTasks) {
        self.members.unbind();
        Arc::try_unwrap(self.content)
            .unwrap_or_else(|_| panic!("the content path outlived the hive's other holders"))
            .stop()
            .await;
        if let Err(error) = self.node.disconnect_all().await {
            tracing::warn!(%error, "a peer could not be disconnected cleanly at shutdown");
        }
        self.node.shutdown();
        for task in tasks.0 {
            task.await.expect("a node task ended cleanly");
        }
    }
}

#[cfg(test)]
impl<D: SqliteDb> BigHive<D> {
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
}

impl<D: SqliteDb> BigHive<D> {
    /// Our contact card, which a peer takes ([`receive_keyhive_contact_card`]) before it can
    /// give us access to anything or run a keyhive round with us. Handing it over is the
    /// embedder's. It is the hive's own, and needs no node.
    ///
    /// [`receive_keyhive_contact_card`]: Self::receive_keyhive_contact_card
    pub async fn local_keyhive_contact_card(&self) -> ContactCard {
        let Served::ContactCard(card) = self
            .keyhive
            .serve(ServeRequest::ContactCard)
            .await
            .expect("keyhive serves")
        else {
            panic!("ContactCard answers ContactCard");
        };
        ContactCard::from_bytes(&card).expect("our own contact card decodes")
    }

    /// Take a peer's contact card, durably, whether or not the peer is connected. Keyhive rounds
    /// with the peer, and giving it access to a document, need it.
    pub async fn receive_keyhive_contact_card(
        &self,
        card: &ContactCard,
    ) -> Result<(), LockedError> {
        self.keyhive.receive_contact_card(OUT_OF_BAND, card).await
    }

    /// The power `agent` effectively holds over `resource` (a document or group, by its
    /// identifier) in this hive's keyhive, through every path (direct, group, document), with
    /// revocations counted: `None` if it holds none. A public observable of what this hive has
    /// learned, `big_repo`'s `agent_access_on`.
    pub async fn agent_access_on(&self, agent: Identifier, resource: Identifier) -> Option<Power> {
        self.keyline
            .effective_powers(agent, &[resource])
            .await
            .expect("Keyline answers an effective power")
            .remove(0)
    }

    /// Start a node that serves as the hive's own identity: the keyhive individual it reads and
    /// writes as, whose key is also the subduction principal its sessions sign as. It runs the
    /// subduction node, the keyhive rounds, the content path and the Hub's peering and standing,
    /// over this hive's stores. At most one runs at a time.
    ///
    /// A hive opened and never served has no network at all: it reads, writes and queries its
    /// own documents.
    pub async fn serve(self: &Arc<Self>) -> ServingNode<D> {
        let signer = SubductionSigner::from_bytes(&self.identity_seed);
        let (peers, rounds, tasks, lost) = Peers::start(
            signer,
            self.db.clone(),
            self.parts.clone(),
            Arc::clone(&self.clock),
            self.backoff,
            self.trees.clone(),
            self.directory.clone(),
            self.keyhive.clone(),
            Arc::clone(&self.members),
        )
        .await;
        let (events_tx, events) = async_channel::unbounded();
        self.slot.fill(Active {
            node: Arc::clone(&peers.node),
            rounds: Arc::new(rounds),
            events: events_tx,
        });
        let (stop_pump, stopped) = oneshot::channel();
        let pump = n0_future::task::spawn(node_pump(
            self.hub.clone(),
            peers.clone(),
            events,
            lost,
            stopped,
        ));
        ServingNode {
            hive: Arc::clone(self),
            peers,
            tasks,
            stop_pump,
            pump,
        }
    }

    /// Start a node that serves as a **serving-only identity**: an identity of its own,
    /// `identity_seed`, that holds a signing key and standing in Keyline and nothing else. It has no
    /// keyhive secrets, so it decrypts nothing and hydrates no document; it only answers the
    /// sedimentree fetches addressed to it, from the hive's shared stores, and it serves a
    /// document only if both the requestor and this identity hold at least
    /// [`Relay`](keyline::power::Power::Relay) over it ([`KeylinePolicy`](crate::sync::KeylinePolicy)).
    ///
    /// Other principals delegate to it by its contact card ([`RelayNode::contact_card`]). Any
    /// number run at once, beside the hive's own node or without it, each on its own endpoint.
    pub async fn serve_relay(&self, identity_seed: [u8; 32]) -> RelayNode<D> {
        let signer = SubductionSigner::from_bytes(&identity_seed);
        let local = Identifier::from_bytes(*PeerId::from(signer.verifying_key()).as_bytes())
            .expect("a signing key is a valid identifier");
        let mut tasks = NodeTasks(Vec::new());
        let (node, listener, manager, ()) = SubductionBuilder::new()
            .signer(signer.clone())
            .storage(
                self.trees.clone(),
                Arc::new(
                    KeylinePolicy::new(
                        keyline_sqlite::SqliteKeyline::new(self.db.clone()),
                        self.directory.clone(),
                    )
                    .serving_as(local),
                ),
            )
            .minimized_tree_store(self.trees.clone())
            .spawner(NodeSpawn)
            .timer(Timer)
            .build_composed::<Sendable, Conn, RelayStack<D>, _>(|sync| {
                (
                    Arc::new(WireHandler::new(Shared(sync), Ignore::new(), Ignore::new())),
                    (),
                )
            });
        tasks.spawn(listener, manager);
        let card = serving_card(&identity_seed).await;
        RelayNode {
            signer,
            card,
            node,
            tasks,
        }
    }
}

/// A contact card for a serving-only identity: the signed prekey operation that makes the identity
/// a known agent to a hive that takes it, so that it can be delegated to. The prekey's secret is
/// generated and dropped here, so the card carries a key nobody holds: the identity holds no
/// keyhive secrets, and a delegation of `Read` to it would add a leaf to a CGKA group that
/// nothing can decrypt for. Only delegate [`Relay`](keyline::power::Power::Relay) to it, which
/// keyhive does not add to a CGKA group (it adds the readers, `Read` and above).
pub(crate) async fn serving_card(seed: &[u8; 32]) -> ContactCard {
    let signer =
        keyhive_crypto::signer::memory::MemorySigner(ed25519_dalek::SigningKey::from_bytes(seed));
    let share_key =
        keyhive_crypto::share_key::ShareSecretKey::generate(&mut rand08::rngs::OsRng).share_key();
    let op = keyhive_crypto::verified::Verified::sign::<Sendable, _>(
        &keyhive_core::principal::individual::op::add_key::AddKeyOp { share_key },
        &signer,
    )
    .await
    .expect("a memory signer signs");
    ContactCard::from(keyhive_core::principal::individual::op::KeyOp::Add(op))
}

/// What a node that serves as the hive's own identity reads: the keyhive driver's word of what
/// moved, and the sessions subduction drops, until it is told to stop.
async fn node_pump<D: SqliteDb>(
    hub: HubHandle<super::Output, PeerId, PeerId>,
    peers: Peers<D>,
    events: async_channel::Receiver<Event>,
    lost: async_channel::Receiver<Session>,
    stopped: oneshot::Receiver<()>,
) -> NodePumped {
    let mut stopped = stopped.fuse();
    loop {
        futures::select! {
            event = events.recv().fuse() => match event.expect("the slot holds the sender until the pump has stopped") {
                Event::Standing(docs) => peers.standing(&hub, &docs).await,
                Event::Notified(session) => peers.notified(&hub, session),
            },
            session = lost.recv().fuse() => {
                peers.lost(&hub, session.expect("the node outlives the pump")).await
            },
            stopped = stopped => {
                stopped.expect("the node outlives the pump");
                return NodePumped { events, lost };
            }
        }
    }
}

/// What the node's pump read from, handed back when it stops so that nothing is dropped before
/// the node's connections have ended.
struct NodePumped {
    #[expect(
        dead_code,
        reason = "held so the slot's sender finds it open until the node stops"
    )]
    events: async_channel::Receiver<Event>,
    #[expect(
        dead_code,
        reason = "held so the node's loss reports find it open until the node stops"
    )]
    lost: async_channel::Receiver<Session>,
}

/// A node serving as the hive's own identity ([`BigHive::serve`]): its endpoint. The embedder
/// makes the transports ([`connect`](Self::connect), [`accept`](Self::accept)) and the node makes
/// them sessions. Stop it with [`shutdown`](Self::shutdown) before the hive.
pub struct ServingNode<D: SqliteDb> {
    hive: Arc<BigHive<D>>,
    peers: Peers<D>,
    tasks: NodeTasks,
    stop_pump: oneshot::Sender<()>,
    pump: n0_future::task::JoinHandle<NodePumped>,
}

impl<D: SqliteDb> ServingNode<D> {
    /// The part store, for the embedder to bind to its RPC server (`big_automata_iroh` hosts a
    /// `ReplayService` over it; a test hosts an `InProcessServer`): what a connected peer pulls our
    /// parts from.
    pub fn part_store(&self) -> SqlitePartStore<D> {
        self.peers.parts.clone()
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
    ) -> Result<Identifier, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let link = Link::new(transport);
        let audience = Audience::known(PeerId::new(peer.to_bytes()));
        let (authenticated, ()) = handshake::initiate::<Sendable, _, _, _, _>(
            Hand(link),
            |hand, _| (MessageTransport::new(hand.0), ()),
            &self.peers.signer,
            audience,
            now(),
            Nonce::random(),
        )
        .await
        .map_err(|error| NetError::Handshake(format!("{error:?}")))?;
        let peer = self
            .peers
            .established(&self.hive.hub, authenticated, Arc::new(rpc))
            .await?;
        Ok(Identifier::from_bytes(*peer.as_bytes()).expect("a handshake verified the peer's key"))
    }

    /// Accept a peer that dialed over `transport`: verify its signed handshake and make the
    /// connection a session. Returns the peer, which is whoever signed.
    pub async fn accept<T>(&self, transport: T, rpc: impl PeerRpc) -> Result<Identifier, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let link = Link::new(transport);
        let us = PeerId::from(self.peers.signer.verifying_key());
        let (authenticated, ()) = handshake::respond::<Sendable, _, _, _, _>(
            Hand(link),
            |hand, _| (MessageTransport::new(hand.0), ()),
            &self.peers.signer,
            self.peers.node.nonce_cache(),
            us,
            None,
            now(),
            MAX_DRIFT,
        )
        .await
        .map_err(|error| NetError::Handshake(format!("{error:?}")))?;
        let peer = self
            .peers
            .established(&self.hive.hub, authenticated, Arc::new(rpc))
            .await?;
        Ok(Identifier::from_bytes(*peer.as_bytes()).expect("a handshake verified the peer's key"))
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
        } = self;
        stop_pump.send(()).expect("the pump outlives the node");
        let pumped = pump.await.expect("the node's pump ended cleanly");
        // nothing tells the node of the keyhive driver's word from here on
        hive.slot.empty_out();
        // the node's connections go, which reports each session lost to the receiver the pump
        // handed back, held until they have
        peers.stop(tasks).await;
        drop(pumped);
    }

    /// Whether a keyhive session with `peer` is open.
    #[cfg(test)]
    pub(crate) fn has_session(&self, peer: Identifier) -> bool {
        self.peers.sessions.of(&peer.to_bytes()).is_some()
    }
}

/// A node serving as a serving-only identity ([`BigHive::serve_relay`]): an endpoint that accepts
/// the sessions addressed to the identity and answers sedimentree fetches from the hive's shared
/// stores. It dials nothing, pulls nothing and runs no keyhive round: the identity holds no
/// keyhive secrets to sign one with, and it hydrates no document.
pub struct RelayNode<D: SqliteDb> {
    signer: SubductionSigner,
    card: ContactCard,
    node: Arc<RelayInner<D>>,
    tasks: NodeTasks,
}

impl<D: SqliteDb> RelayNode<D> {
    /// The identity, as peers and Keyline name it.
    pub fn identity(&self) -> Identifier {
        self.card.id().into()
    }

    /// The card a principal takes ([`BigHive::receive_keyhive_contact_card`]) to know this identity
    /// as an agent, which it must before it can delegate to it. Delegate it
    /// [`Relay`](keyline::power::Power::Relay) only: see [`serving_card`].
    pub fn contact_card(&self) -> &ContactCard {
        &self.card
    }

    /// Accept a peer that dialed over `transport` addressing this identity: verify its signed
    /// handshake and make the connection a session. Returns the peer, which is whoever signed.
    pub async fn accept<T>(&self, transport: T) -> Result<Identifier, NetError>
    where
        T: Transport<Sendable> + Send + Sync + 'static,
    {
        let link = Link::new(transport);
        let us = PeerId::from(self.signer.verifying_key());
        let (authenticated, ()) = handshake::respond::<Sendable, _, _, _, _>(
            Hand(link),
            |hand, _| (MessageTransport::new(hand.0), ()),
            &self.signer,
            self.node.nonce_cache(),
            us,
            None,
            now(),
            MAX_DRIFT,
        )
        .await
        .map_err(|error| NetError::Handshake(format!("{error:?}")))?;
        let peer = authenticated.peer_id();
        self.node
            .add_connection(authenticated)
            .await
            .map_err(|error| NetError::Refused(format!("{error:?}")))?;
        Ok(Identifier::from_bytes(*peer.as_bytes()).expect("a handshake verified the peer's key"))
    }

    /// Disconnect every peer and stop the node, waiting for its tasks to end.
    pub async fn shutdown(self) {
        if let Err(error) = self.node.disconnect_all().await {
            tracing::warn!(%error, "a peer could not be disconnected cleanly at shutdown");
        }
        self.node.shutdown();
        for task in self.tasks.0 {
            task.await.expect("a node task ended cleanly");
        }
    }
}

fn now() -> TimestampSeconds {
    TimestampSeconds::new(
        web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .expect("the clock is after the Unix epoch")
            .as_secs(),
    )
}
