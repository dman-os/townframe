//! The hive's peers: a subduction node over the hive's stores, the keyhive protocol running on it
//! over the one keyhive instance the driver owns, and the Hub's keyhive rounds ([`NetRounds`])
//! that drive the protocol.
//!
//! # What the embedder brings: a transport, at connect and accept only
//!
//! [`BigHive::connect`] and [`BigHive::accept`] take one byte transport (subduction's
//! `Transport`) already open to the peer, run subduction's signed handshake over it as the node's
//! principal, and make the result a session. Nothing else of the hive names a transport: it is
//! erased there ([`Link`]) so the hive, its handler stack and its handles stay one type whatever
//! the embedder connects over (iroh, a websocket, an in-process channel in tests).
//!
//! # One node, one handler stack
//!
//! The node is `SubductionBuilder::build_composed` over the hive's sedimentree store, served by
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
pub(super) struct NodeSpawn;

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

/// The Hub's network over the node's connections. The embedder makes them ([`BigHive::connect`]), so
/// a session the Hub dials is open when its connection is, and one the Hub closes is only the Hub
/// letting go of it: the connection is the embedder's, carries the keyhive protocol, and ends when
/// the peer is lost or the hive stops. Routes are subsumed by the part route the connection starts.
pub(super) struct Connections<D: SqliteDb>(pub(super) Peers<D>);

impl<D: SqliteDb> Network<PeerId, PeerId> for Connections<D> {
    async fn dial(&self, peer: PeerId, principal: PeerId) -> bool {
        self.0
            .node
            .get_connection(&Session::new(peer, principal))
            .await
            .is_some()
    }

    fn close(&self, _: PeerId, _: PeerId) {}

    /// A document's route is the part route a connection starts (see the content module docs).
    fn add_route(&self, _: DocId, _: PeerId, _: PeerId) {}

    fn remove_route(&self, _: DocId, _: PeerId, _: PeerId) {}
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

/// The node's own tasks, which end when it is shut down.
pub(super) struct NodeTasks {
    listener: n0_future::task::JoinHandle<()>,
    manager: n0_future::task::JoinHandle<()>,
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
        let tasks = NodeTasks {
            listener: n0_future::task::spawn(async move {
                listener.await.expect("the node's listener ended cleanly");
            }),
            manager: n0_future::task::spawn(async move {
                manager.await.expect("the node's manager ended cleanly");
            }),
        };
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

    /// The part store a peer pulls from.
    pub(super) fn serving(&self) -> SqlitePartStore<D> {
        self.parts.clone()
    }

    /// Our own contact card, as a peer would take it.
    pub(super) async fn contact_card(&self) -> ContactCard {
        ContactCard::from_bytes(&self.access.contact_card().await)
            .expect("our own contact card decodes")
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
        tasks
            .listener
            .await
            .expect("the listener task ended cleanly");
        tasks.manager.await.expect("the manager task ended cleanly");
    }
}

impl<D: SqliteDb> BigHive<D> {
    /// Our contact card, which a peer takes ([`receive_keyhive_contact_card`]) before it can
    /// give us access to anything or run a keyhive round with us. Handing it over is the
    /// embedder's.
    ///
    /// [`receive_keyhive_contact_card`]: Self::receive_keyhive_contact_card
    pub async fn local_keyhive_contact_card(&self) -> ContactCard {
        self.peers.contact_card().await
    }

    /// Take a peer's contact card, durably, whether or not the peer is connected. Keyhive rounds
    /// with the peer, and giving it access to a document, need it.
    pub async fn receive_keyhive_contact_card(
        &self,
        card: &ContactCard,
    ) -> Result<(), LockedError> {
        self.keyhive.receive_contact_card(OUT_OF_BAND, card).await
    }

    /// Dial `peer` over `transport`, an open byte transport to it: sign the handshake as this node
    /// and, if `peer` is who answers, make the connection a session. Returns the peer. The Hub
    /// then runs the keyhive round with it, which needs its contact card
    /// ([`receive_keyhive_contact_card`](Self::receive_keyhive_contact_card)).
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
            .established(&self.hub, authenticated, Arc::new(rpc))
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
            .established(&self.hub, authenticated, Arc::new(rpc))
            .await?;
        Ok(Identifier::from_bytes(*peer.as_bytes()).expect("a handshake verified the peer's key"))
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

impl<D: SqliteDb> BigHive<D> {
    /// The power `agent` effectively holds over `resource` (a document or group, by its
    /// identifier) in this hive's keyhive, through every path (direct, group, document), with
    /// revocations counted: `None` if it holds none. A public observable of what this hive has
    /// learned, `big_repo`'s `agent_access_on`.
    pub async fn agent_access_on(&self, agent: Identifier, resource: Identifier) -> Option<Power> {
        self.peers
            .keyline
            .effective_powers(agent, &[resource])
            .await
            .expect("Keyline answers an effective power")
            .remove(0)
    }
}

#[cfg(test)]
impl<D: SqliteDb> BigHive<D> {
    /// Whether a keyhive session with `peer` is open.
    pub(crate) fn has_session(&self, peer: Identifier) -> bool {
        self.peers.sessions.of(&peer.to_bytes()).is_some()
    }
}
