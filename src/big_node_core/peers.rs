//! The peers service (ADR 033 section 6): the node's attachment to other nodes, over
//! `big_hive_iroh`.
//!
//! This is the one place that builds the node's Iroh endpoint and its [`IrohHive`], adds the node's
//! individuals to it and runs the router.
//!
//! **One endpoint per node.** Its key is the node's own: generated once and kept in the node's
//! secrets, never any individual's. The node's individuals are added to the one [`IrohHive`], and
//! who a connection is comes from the subduction handshake, which names an individual on each side,
//! and not from the iroh key.
//!
//! What a connection carries is not this module's business: the hive decides, from keyhive
//! standing, which parts and documents a peer is served and pulls what it is admitted to, so there
//! is no peer policy to consult. This module keeps the connections up: it dials the configured
//! targets, redials them with a backoff when a connection ends, answers [`Peers::connect`] and
//! reports connections as [`PeersEvent`]s.
//!
//! **Per-session state** (the actor's `slots`, keyed by `(ours, peer)`):
//!
//! ```text
//!   (absent) --dial--> Dialing --connected--> Connected { conn } --conn.ended()--> (absent)
//!      ^                  | failed configured target: backoff doubles      |
//!      |                  v                                             | a configured target is
//!      +---------- (absent), redial due ---------------------------------+ redialed after a backoff
//! ```
//!
//! Keying `slots` by `(ours, peer)` allows distinct local individuals on one node (its identity,
//! realm devices, throwaway invite drawers, ushers, transient invite readers, and unbound proxies)
//! to hold independent Subduction sessions with peers without colliding. Only configured targets
//! acquire redial state: a failed one-shot connect or invite dial leaves it untouched. When an
//! individual is unserved (`Command::Unserve`), every standing connection held as `ours` is closed
//! through [`IrohHive::close`] *before* [`IrohHive::remove`] removes the individual from the
//! endpoint.

use crate::blob_boot::BlobTransfer;
use crate::realm_dials;
use big_cabinet::hive::Hive;
use big_hive::ServingNode;
use big_hive_iroh::IrohConnection;
use big_hive_iroh::IrohHive;
use big_hive_iroh::RouteLimits;
use iroh::protocol::AcceptError;
use iroh::protocol::ProtocolHandler;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use n0_future::time::Instant;
use sqlite_rs::Database;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;
use utils_rs::prelude::eyre::WrapErr;

#[derive(Clone)]
pub struct PeersConfig {
    /// Bind the endpoint to the loopback interface only, with relays off. For tests and for
    /// nodes that are only ever reached by an address handed to them.
    pub loopback_only: bool,
    /// The UDP port the endpoint binds, on every interface (IPv4 and IPv6), or on loopback with
    /// [`Self::loopback_only`]. `None` takes a free port at each start: the node's address, and so
    /// the ticket peers dial, then changes on every restart, which strands a peer that only holds
    /// the old ticket. A node others dial directly pins it.
    pub listen_port: Option<u16>,
    /// The relays the endpoint connects through. Empty leaves relays off (D53: public relays are
    /// off by default; a browser node or a relay-backed node names its own). Ignored when
    /// [`Self::loopback_only`] is set.
    pub relays: Vec<iroh::RelayUrl>,
    /// The sessions to keep connected: dialed at boot and redialed when a connection ends.
    pub dial: Vec<DialTarget>,
    /// The first redial delay of a dial target; each consecutive failure doubles it.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for PeersConfig {
    fn default() -> Self {
        Self {
            loopback_only: false,
            listen_port: None,
            relays: Vec::new(),
            dial: Vec::new(),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(60),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Incoming,
    Outgoing,
}

/// What the peers service reports.
#[derive(Debug, Clone)]
pub enum PeersEvent {
    Connected {
        peer: Identifier,
        direction: Direction,
    },
    Disconnected {
        peer: Identifier,
        reason: String,
    },
}

enum Command {
    Connect {
        ticket: NodeTicket,
        resp: oneshot::Sender<Res<Identifier>>,
    },
    Connected {
        resp: oneshot::Sender<Vec<Identifier>>,
    },
    Introduce {
        card: ContactCard,
        resp: oneshot::Sender<Res<()>>,
    },
    /// Dial a realm device at `addr` as one of this node's individuals (`local`).
    ConnectRealm {
        addr: iroh::EndpointAddr,
        local: IndividualId,
        card: ContactCard,
        resp: oneshot::Sender<Res<Identifier>>,
    },
    /// Take a realm's card for every individual of this node, without dialing.
    IntroduceRealm {
        card: ContactCard,
        resp: oneshot::Sender<Res<()>>,
    },
    /// Serve an individual on the endpoint.
    Serve {
        serving: Arc<ServingNode<Database>>,
        resp: oneshot::Sender<()>,
    },
    /// Close every session held as `individual` and stop serving it on the endpoint.
    Unserve {
        individual: IndividualId,
        resp: oneshot::Sender<()>,
    },
    /// Record `local`'s dial of the individual named by `card` at `addr`, and keep it dialed from
    /// now on: the durable half of a successful invite or admission dial.
    RememberDial {
        addr: iroh::EndpointAddr,
        local: IndividualId,
        card: ContactCard,
        resp: oneshot::Sender<Res<()>>,
    },
    /// Forget every recorded dial of `local`, or only its dial to `peer`. Configured targets are
    /// not recorded, so this never removes one of those.
    ForgetDial {
        local: IndividualId,
        peer: Option<Identifier>,
        resp: oneshot::Sender<Res<()>>,
    },
}

/// A node's dial ticket: its Iroh address and the keyhive contact card of its individual. The card
/// is what the hive needs to run a keyhive round with the node, so one string is all a peer holds
/// to dial it. The text form is the endpoint ticket of `iroh_tickets`, a `~`, and the card's bytes
/// in lowercase base32.
#[derive(Debug, Clone)]
pub struct NodeTicket {
    pub addr: iroh::EndpointAddr,
    pub card: ContactCard,
}

/// A session the peers service keeps connected.
#[derive(Debug, Clone)]
pub enum DialTarget {
    /// The node identity individual named by a node ticket.
    Node(NodeTicket),
    /// The individual named by `card` at `addr`, dialed as this node's individual `local`.
    Individual {
        local: IndividualId,
        addr: iroh::EndpointAddr,
        card: ContactCard,
    },
}

impl From<NodeTicket> for DialTarget {
    fn from(ticket: NodeTicket) -> Self {
        Self::Node(ticket)
    }
}

impl DialTarget {
    fn key(&self, individual: IndividualId) -> (Identifier, Identifier) {
        let (local, card) = match self {
            Self::Node(ticket) => (individual, &ticket.card),
            Self::Individual { local, card, .. } => (*local, card),
        };
        (Identifier::from(local), Identifier::from(card.id()))
    }
}

pub(crate) fn encode_contact_card(card: &ContactCard) -> String {
    data_encoding::BASE32_NOPAD
        .encode(&card.to_bytes())
        .to_lowercase()
}

pub(crate) fn decode_contact_card(card: &str) -> Res<ContactCard> {
    let bytes = data_encoding::BASE32_NOPAD
        .decode(card.to_uppercase().as_bytes())
        .wrap_err("the contact card is not base32")?;
    ContactCard::from_bytes(&bytes).wrap_err("the contact card is invalid")
}

impl std::fmt::Display for NodeTicket {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}~{}",
            iroh_tickets::endpoint::EndpointTicket::from(self.addr.clone()),
            encode_contact_card(&self.card)
        )
    }
}

impl std::str::FromStr for NodeTicket {
    type Err = eyre::Report;

    fn from_str(ticket: &str) -> Res<Self> {
        let (addr, card) = ticket
            .split_once('~')
            .ok_or_else(|| eyre::eyre!("`{ticket}` is not a node ticket: no contact card"))?;
        let addr = addr
            .parse::<iroh_tickets::endpoint::EndpointTicket>()
            .wrap_err_with(|| format!("`{addr}` is not an endpoint ticket"))?
            .endpoint_addr()
            .clone();
        Ok(Self {
            addr,
            card: decode_contact_card(card)?,
        })
    }
}

/// Parses a node ticket, the one spelling of a peer's address outside the process: what
/// [`Peers::ticket`] prints.
pub fn parse_ticket(ticket: &str) -> Res<NodeTicket> {
    ticket.parse()
}

/// Parses a relay URL for [`PeersConfig::relays`].
pub fn parse_relay_url(url: &str) -> Res<iroh::RelayUrl> {
    url.parse()
        .wrap_err_with(|| format!("`{url}` is not a relay URL"))
}

/// The handle to a running peers service.
#[derive(Clone)]
pub struct Peers {
    endpoint: iroh::Endpoint,
    card: ContactCard,
    events: broadcast::Sender<PeersEvent>,
    commands: mpsc::UnboundedSender<Command>,
}

impl Peers {
    /// This node's address: its key and the sockets it is reachable on. Handing it to another
    /// node's dial list (or [`Peers::connect`]) is how two nodes meet.
    pub fn addr(&self) -> iroh::EndpointAddr {
        self.endpoint.addr()
    }

    /// The lowercase hex id of this node's endpoint: the public half of its endpoint key.
    pub fn endpoint_id(&self) -> String {
        data_encoding::HEXLOWER.encode(self.addr().id.as_bytes())
    }

    /// [`Peers::addr`] with this node's contact card.
    pub fn node_ticket(&self) -> NodeTicket {
        NodeTicket {
            addr: self.addr(),
            card: self.card.clone(),
        }
    }

    /// [`Peers::node_ticket`] as the text [`parse_ticket`] reads back.
    pub fn ticket(&self) -> String {
        self.node_ticket().to_string()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<PeersEvent> {
        self.events.subscribe()
    }

    /// Dials `addr` once, outside the dial list (no redial), and answers when the peer is
    /// connected. A peer that is already connected or being connected answers at once.
    pub async fn connect(&self, ticket: NodeTicket) -> Res<Identifier> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Connect { ticket, resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while connecting"))?
    }

    /// Dials the individual named by `card`, at `addr`, as this node's individual `local` (once,
    /// no redial).
    pub async fn connect_realm(
        &self,
        addr: iroh::EndpointAddr,
        local: IndividualId,
        card: ContactCard,
    ) -> Res<Identifier> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::ConnectRealm {
                addr,
                local,
                card,
                resp,
            })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while connecting"))?
    }

    /// Takes a realm device's card for every individual of this node, which lets any of them run a
    /// keyhive round with it, without dialing: what the node that is dialed needs from its dialer.
    pub async fn introduce_realm(&self, card: ContactCard) -> Res<()> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::IntroduceRealm { card, resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while introducing"))?
    }

    /// Records one of this node's realm devices dialing `card`'s individual at `addr`, and keeps
    /// that session dialed across disconnects and restarts: the durable half of a successful
    /// invite or admission dial. Recording the same `(local, peer)` again refreshes its address.
    pub async fn remember_realm_dial(
        &self,
        addr: iroh::EndpointAddr,
        local: IndividualId,
        card: ContactCard,
    ) -> Res<()> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::RememberDial {
                addr,
                local,
                card,
                resp,
            })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while recording a dial"))?
    }

    /// Forgets every dial recorded for `local`, which is what losing its realm's standing means.
    /// The session, if one stands, is closed by [`Peers::unserve`]; this stops it returning.
    pub async fn forget_realm_dial(&self, local: IndividualId) -> Res<()> {
        self.forget_dial(local, None).await
    }

    /// Forgets `local`'s recorded dial to `peer` alone: the member left the realm, while the
    /// realm's sessions with the members that remain still stand.
    pub async fn forget_realm_session(&self, local: IndividualId, peer: Identifier) -> Res<()> {
        self.forget_dial(local, Some(peer)).await
    }

    async fn forget_dial(&self, local: IndividualId, peer: Option<Identifier>) -> Res<()> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::ForgetDial { local, peer, resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while forgetting a dial"))?
    }

    /// Serve an individual on the endpoint.
    pub(crate) async fn serve(&self, serving: Arc<ServingNode<Database>>) {
        let (resp, answer) = oneshot::channel();
        if self.commands.send(Command::Serve { serving, resp }).is_ok() {
            drop(answer.await);
        }
    }

    /// Close all connections held as `individual` and stop serving it on the endpoint.
    pub(crate) async fn unserve(&self, individual: IndividualId) {
        let (resp, answer) = oneshot::channel();
        if self
            .commands
            .send(Command::Unserve { individual, resp })
            .is_ok()
        {
            drop(answer.await);
        }
    }

    /// Takes the node ticket's card without dialing: what a node that is only ever dialed needs
    /// to run a keyhive round with its dialer.
    pub async fn introduce(&self, card: ContactCard) -> Res<()> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Introduce { card, resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while introducing"))?
    }

    /// The peers with a connection now.
    pub async fn connected(&self) -> Res<Vec<Identifier>> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Connected { resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while listing peers"))
    }

    /// Waits until `peer` has no connection (it may already have none).
    pub async fn wait_disconnected(&self, peer: &Identifier) {
        let mut events = self.subscribe();
        let mut connected = self
            .connected()
            .await
            .expect("peers are running")
            .contains(peer);
        while connected {
            match events.recv().await {
                Ok(PeersEvent::Disconnected { peer: found, .. }) if &found == peer => {
                    connected = false;
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => {
                    unreachable!("the service keeps its event sender while a handle exists")
                }
            }
        }
    }
}

/// Stops the service in reverse construction order. Built by [`boot`], run by the node's stop.
pub(crate) struct PeersStop {
    tasks: service_utils_rs::StopToken,
    router: iroh::protocol::Router,
    iroh: Arc<IrohHive<Database>>,
}

impl PeersStop {
    pub(crate) async fn stop(self) -> Res<()> {
        let Self {
            tasks,
            router,
            iroh,
        } = self;
        // The router first: no connection is accepted once it is down. Then the actor, which
        // closes every standing connection and removes every served individual from `iroh`; then
        // the part-store service of the iroh half, and last the endpoint.
        let endpoint = router.endpoint().clone();
        router.shutdown().await?;
        drop(router);
        tasks.stop().await;
        Arc::into_inner(iroh)
            .expect("the actor stopped before the iroh half")
            .stop()
            .await;
        endpoint.close().await;
        Ok(())
    }
}

/// What the peers service serves and what it is built over.
pub(crate) struct Node<'a> {
    pub hive: &'a Arc<Hive>,
    pub serving: &'a Arc<ServingNode<Database>>,
    /// The node's database, where recorded realm dials live.
    pub sql: &'a Database,
    pub blobs: &'a big_blobs::Blobs,
    pub blob_workers: &'a big_blobs::workers::BlobWorkers,
    /// The node's realm devices and served invite individuals, each served on the endpoint.
    pub realms: &'a Arc<crate::realm_serving::RealmServing>,
}

#[derive(Debug)]
struct ServeBlobs(iroh_blobs::BlobsProtocol);

impl ProtocolHandler for ServeBlobs {
    async fn accept(&self, connection: iroh::endpoint::Connection) -> Result<(), AcceptError> {
        ProtocolHandler::accept(&self.0, connection).await
    }
}

/// The keyring service holding the node's endpoint key.
pub(crate) const ENDPOINT_KEY_SERVICE: &str = "big_node.endpoint";

pub(crate) fn endpoint_key_name(node_id: &str) -> String {
    format!("key.{node_id}")
}

/// The node's endpoint key: 32 random bytes made on first use and kept in the node's secrets. It is
/// the node's own, no individual's.
pub async fn endpoint_key(secrets: &secret_utils_rs::SecretStore, node_id: &str) -> Res<[u8; 32]> {
    secrets
        .get_or_create_secret(ENDPOINT_KEY_SERVICE, &endpoint_key_name(node_id), 32)
        .await?
        .as_slice()
        .try_into()
        .map_err(|_| eyre::eyre!("the node's endpoint key is not 32 bytes"))
}

/// The node's Iroh endpoint, keyed by `seed`: on loopback only with relays off for
/// [`PeersConfig::loopback_only`], on every interface at a fixed port for
/// [`PeersConfig::listen_port`], and otherwise on the preset's transports at a free port, with
/// [`PeersConfig::relays`] when named. `lookup` is the address book the blob downloader dials
/// peers through.
async fn bind_endpoint(
    config: &PeersConfig,
    seed: [u8; 32],
    lookup: &iroh::address_lookup::MemoryLookup,
) -> Res<iroh::Endpoint> {
    let mut builder = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(iroh::SecretKey::from_bytes(&seed))
        .address_lookup(lookup.clone());
    // A browser has no sockets to bind: its endpoint reaches peers through the relay.
    #[cfg(target_arch = "wasm32")]
    eyre::ensure!(
        !config.loopback_only && config.listen_port.is_none() && !config.relays.is_empty(),
        "a browser node binds no sockets: peers require at least one relay, and loopback_only and listen_port are native settings"
    );
    if !config.loopback_only && !config.relays.is_empty() {
        builder = builder.relay_mode(iroh::RelayMode::custom(config.relays.clone()));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let port = config.listen_port.unwrap_or(0);
        if config.loopback_only {
            builder = builder
                .clear_ip_transports()
                .bind_addr((std::net::Ipv4Addr::LOCALHOST, port))?
                .relay_mode(iroh::RelayMode::Disabled);
        } else if config.listen_port.is_some() {
            builder = builder
                .clear_ip_transports()
                .bind_addr((std::net::Ipv4Addr::UNSPECIFIED, port))?
                .bind_addr((std::net::Ipv6Addr::UNSPECIFIED, port))?;
        }
    }
    let endpoint = builder.bind().await?;
    #[cfg(target_arch = "wasm32")]
    endpoint.online().await;
    Ok(endpoint)
}

pub(crate) async fn boot(
    node: Node<'_>,
    config: PeersConfig,
    seed: [u8; 32],
) -> Res<(Peers, PeersStop)> {
    // The recorded dials are merged before the actor starts, so the first sweep already knows
    // every session a previous boot had. Configuration wins on a shared key: it is the operator's
    // explicit choice, and the recorded row is only there to survive a restart.
    realm_dials::initialize(node.sql).await?;
    let lookup = iroh::address_lookup::MemoryLookup::new();
    let endpoint = bind_endpoint(&config, seed, &lookup).await?;
    let mut targets = config.dial;
    let mut recorded = HashSet::new();
    for dial in realm_dials::load(node.sql).await? {
        let target = DialTarget::Individual {
            local: dial.local,
            addr: dial.addr,
            card: dial.card,
        };
        let key = target.key(node.serving.individual());
        if targets
            .iter()
            .any(|held| held.key(node.serving.individual()) == key)
        {
            continue;
        }
        recorded.insert(key);
        targets.push(target);
    }
    let (incoming_tx, incoming_rx) = mpsc::unbounded_channel();
    let iroh = IrohHive::new(
        endpoint.clone(),
        Some(Arc::new(move |connection| {
            // The router outlives the actor's loop: the stop shuts the router down first.
            incoming_tx
                .send(connection)
                .expect("the peers actor outlives the router");
        })),
        RouteLimits::default(),
    );
    let (events, _) = broadcast::channel(1024);
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();
    let peers = Peers {
        endpoint: endpoint.clone(),
        card: node.serving.contact_card().clone(),
        events: events.clone(),
        commands: commands_tx,
    };
    let initial_realms = node.realms.attach(peers.clone()).await;
    let local = Identifier::from(node.serving.individual());
    let mut served = HashSet::from([local]);
    iroh.add(Arc::clone(node.serving));
    for serving in initial_realms {
        if served.insert(Identifier::from(serving.individual())) {
            iroh.add(serving);
        }
    }
    let iroh = Arc::new(iroh);
    let (stop, tasks) = service_utils_rs::StopToken::new();
    let blob = BlobTransfer::start(node.blob_workers, &iroh, endpoint.clone(), lookup, &tasks);
    let router = iroh
        .register(iroh::protocol::Router::builder(endpoint.clone()))
        .accept(
            iroh_blobs::ALPN,
            ServeBlobs(iroh_blobs::BlobsProtocol::new(
                node.blobs.service.store(),
                None,
            )),
        )
        .spawn();
    let (internal_tx, internal_rx) = mpsc::unbounded_channel();
    let actor = Actor {
        hive: Arc::clone(node.hive),
        iroh: Arc::clone(&iroh),
        endpoint,
        sql: node.sql.clone(),
        blob,
        individual: node.serving.individual(),
        events,
        internal_tx,
        tasks: tasks.clone(),
        served,
        slots: HashMap::new(),
        redial: HashMap::new(),
        targets,
        recorded,
        backoff: (config.initial_backoff, config.max_backoff),
    };
    tasks
        .spawn(async move {
            actor
                .run(commands_rx, incoming_rx, internal_rx)
                .await
                .unwrap()
        })
        .expect("a fresh stop token accepts tasks");
    Ok((
        peers,
        PeersStop {
            tasks: stop,
            router,
            iroh,
        },
    ))
}

/// Why a dial did not make a connection.
#[derive(Debug, thiserror::Error)]
enum DialFailure {
    #[error("the hive did not take the peer's contact card: {0}")]
    Card(big_hive::MembershipError),
    #[error(transparent)]
    Dial(#[from] big_hive_iroh::DialError),
}

enum Slot {
    /// A dial is in flight.
    Dialing,
    Connected(IrohConnection),
}

struct Redial {
    failures: u32,
    due: Instant,
}

enum Internal {
    Dialed {
        ours: Identifier,
        peer: Identifier,
        resp: Option<oneshot::Sender<Res<Identifier>>>,
        result: Result<IrohConnection, DialFailure>,
    },
    Ended {
        conn: IrohConnection,
        reason: String,
    },
}

struct Actor {
    hive: Arc<Hive>,
    iroh: Arc<IrohHive<Database>>,
    endpoint: iroh::Endpoint,
    /// The node's database, which holds the recorded realm dials across restarts.
    sql: Database,
    /// The blob transfer, told of each peer that connects and leaves.
    blob: BlobTransfer,
    individual: IndividualId,
    events: broadcast::Sender<PeersEvent>,
    internal_tx: mpsc::UnboundedSender<Internal>,
    tasks: service_utils_rs::Spawner,
    /// Every individual currently added to `iroh`.
    served: HashSet<Identifier>,
    /// Active or in-flight sessions keyed by `(ours, peer)`.
    slots: HashMap<(Identifier, Identifier), Slot>,
    /// The backoff state of each configured session that is not connected.
    redial: HashMap<(Identifier, Identifier), Redial>,
    targets: Vec<DialTarget>,
    /// The keys of `targets` that came from the dial table rather than configuration. Only these
    /// are removed when their realm is forgotten; configuration is the operator's.
    recorded: HashSet<(Identifier, Identifier)>,
    /// Initial and cap of the redial delay.
    backoff: (Duration, Duration),
}

impl Actor {
    fn emit(&self, event: PeersEvent) {
        // A broadcast channel has 0..N listeners; no receiver is not a failure.
        drop(self.events.send(event));
    }

    async fn endpoint_addr_of(&self, remote: iroh::EndpointId) -> iroh::EndpointAddr {
        match self.endpoint.remote_info(remote).await {
            Some(info) => iroh::EndpointAddr::from_parts(
                info.id(),
                info.into_addrs().map(|info| info.into_addr()),
            ),
            None => iroh::EndpointAddr::new(remote),
        }
    }

    /// Updates blob session state and emits [`PeersEvent::Disconnected`] once the last session to
    /// `peer` across all local individuals has ended.
    async fn settle_peer_after_disconnect(&mut self, peer: Identifier, reason: String) {
        let surviving = self.slots.iter().find_map(|((_, candidate), slot)| {
            if *candidate == peer
                && let Slot::Connected(conn) = slot
            {
                Some(conn.clone())
            } else {
                None
            }
        });
        if let Some(other) = surviving {
            let addr = self.endpoint_addr_of(other.remote()).await;
            self.blob.connected(peer, other.ours(), addr);
        } else {
            self.blob.disconnected(peer);
            self.emit(PeersEvent::Disconnected { peer, reason });
        }
    }

    async fn run(
        mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut incoming: mpsc::UnboundedReceiver<IrohConnection>,
        mut internal: mpsc::UnboundedReceiver<Internal>,
    ) -> Res<()> {
        let cancel = self.tasks.clone();
        let mut next_due = self.sweep();
        loop {
            let due = async {
                match next_due {
                    Some(due) => n0_future::time::sleep_until(due).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                () = cancel.cancelled() => break,
                Some(command) = commands.recv() => {
                    self.command(command).await;
                    // A command can add or remove a configured session, so the next due date and
                    // any immediately dialable target are recomputed.
                    next_due = self.sweep();
                }
                Some(connection) = incoming.recv() => self.connected(connection, Direction::Incoming).await,
                Some(message) = internal.recv() => {
                    self.internal(message).await;
                    next_due = self.sweep();
                }
                () = due => next_due = self.sweep(),
            }
        }
        // Close every standing connection before removing served individuals from `iroh`, because
        // `IrohHive::close` requires `conn.ours()` to still be hosted in `iroh`.
        for (_, slot) in std::mem::take(&mut self.slots) {
            if let Slot::Connected(conn) = slot {
                self.iroh.close(&conn).await;
            }
        }
        for who in std::mem::take(&mut self.served) {
            drop(self.iroh.remove(who).await);
        }
        Ok(())
    }

    /// Dials every configured target that is neither connected nor backing off. Answers when the
    /// earliest backing-off target is due, if any.
    fn sweep(&mut self) -> Option<Instant> {
        let now = Instant::now();
        let mut next: Option<Instant> = None;
        for target in self.targets.clone() {
            let key = target.key(self.individual);
            if key.0 == key.1 || self.slots.contains_key(&key) {
                continue;
            }
            let state = self.redial.entry(key).or_insert(Redial {
                failures: 0,
                due: now,
            });
            if state.due <= now {
                self.dial_target(target, None);
            } else {
                next = Some(next.map_or(state.due, |earliest| earliest.min(state.due)));
            }
        }
        next
    }

    async fn command(&mut self, command: Command) {
        match command {
            Command::Connect { ticket, resp } => self.dial(ticket, Some(resp)),
            Command::ConnectRealm {
                addr,
                local,
                card,
                resp,
            } => {
                self.dial_as(addr, card, local, Some(resp));
            }
            Command::IntroduceRealm { card, resp } => {
                let hive = Arc::clone(&self.hive);
                let spawned = self.tasks.spawn(async move {
                    let mut received = Ok(());
                    for who in hive.individuals() {
                        if let Err(error) = hive.receive_keyhive_contact_card(who, &card).await {
                            received = Err(eyre::Report::new(error));
                            break;
                        }
                    }
                    drop(resp.send(received));
                });
                assert!(
                    spawned.is_some() || self.tasks.is_cancelled(),
                    "a running actor's token accepts tasks"
                );
            }
            Command::Serve { serving, resp } => {
                let individual = serving.individual();
                if self.served.insert(Identifier::from(individual)) {
                    self.iroh.add(serving);
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%individual, "serve caller stopped waiting for its receipt");
                }
            }
            Command::Unserve { individual, resp } => {
                let ours = Identifier::from(individual);
                if self.served.remove(&ours) {
                    let keys: Vec<_> = self
                        .slots
                        .keys()
                        .filter(|(local, _)| *local == ours)
                        .copied()
                        .collect();
                    for key in keys {
                        if let Some(Slot::Connected(conn)) = self.slots.remove(&key) {
                            // Must close `conn` before `iroh.remove(ours)` so `IrohHive::close`
                            // resolves `ours` while still hosted and frees the peer's session slot.
                            self.iroh.close(&conn).await;
                            self.settle_peer_after_disconnect(
                                key.1,
                                "local individual unserved".to_owned(),
                            )
                            .await;
                        }
                    }
                    drop(self.iroh.remove(ours).await);
                }
                if resp.send(()).is_err() {
                    tracing::trace!(%individual, "unserve caller stopped waiting for its receipt");
                }
            }
            Command::Introduce { card, resp } => {
                let hive = Arc::clone(&self.hive);
                let individual = self.individual;
                let spawned = self.tasks.spawn(async move {
                    let received = hive.receive_keyhive_contact_card(individual, &card).await;
                    drop(resp.send(received.map_err(eyre::Report::new)));
                });
                assert!(
                    spawned.is_some() || self.tasks.is_cancelled(),
                    "a running actor's token accepts tasks"
                );
            }
            Command::RememberDial {
                addr,
                local,
                card,
                resp,
            } => {
                // Persist first: a target that a restart cannot see is not a persistent session,
                // and the in-memory list must never be wider than the table.
                let result = realm_dials::remember(&self.sql, local, &addr, &card).await;
                if result.is_ok() {
                    let target = DialTarget::Individual { local, addr, card };
                    let key = target.key(self.individual);
                    let configured = self
                        .targets
                        .iter()
                        .any(|held| held.key(self.individual) == key);
                    // A configured target already keeps this session; the record only has to
                    // survive a reboot. Marking it recorded would let losing the realm tear the
                    // operator's configuration down with it.
                    if !configured {
                        self.recorded.insert(key);
                        self.targets.push(target);
                        self.redial.insert(
                            key,
                            Redial {
                                failures: 0,
                                due: Instant::now(),
                            },
                        );
                    }
                }
                drop(resp.send(result));
            }
            Command::ForgetDial { local, peer, resp } => {
                let result = realm_dials::forget(&self.sql, local, peer).await;
                if result.is_ok() {
                    let ours = Identifier::from(local);
                    let keys: Vec<_> = self
                        .recorded
                        .iter()
                        .filter(|(held, to)| *held == ours && peer.is_none_or(|peer| *to == peer))
                        .copied()
                        .collect();
                    for key in keys {
                        self.recorded.remove(&key);
                        self.targets
                            .retain(|target| target.key(self.individual) != key);
                        self.redial.remove(&key);
                    }
                }
                drop(resp.send(result));
            }
            Command::Connected { resp } => {
                let mut connected: Vec<Identifier> = self
                    .slots
                    .iter()
                    .filter(|(_, slot)| matches!(slot, Slot::Connected(_)))
                    .map(|((_, peer), _)| *peer)
                    .collect();
                connected.sort();
                connected.dedup();
                // The asker may have gone; the answer is for nobody then.
                drop(resp.send(connected));
            }
        }
    }

    /// Reserves the peer's slot and opens the connection off the actor, so a dial that takes
    /// its time never holds up the other peers.
    fn dial(&mut self, ticket: NodeTicket, resp: Option<oneshot::Sender<Res<Identifier>>>) {
        self.dial_target(ticket.into(), resp);
    }

    fn dial_target(&mut self, target: DialTarget, resp: Option<oneshot::Sender<Res<Identifier>>>) {
        let (local, addr, card) = match target {
            DialTarget::Node(ticket) => (self.individual, ticket.addr, ticket.card),
            DialTarget::Individual { local, addr, card } => (local, addr, card),
        };
        self.dial_as(addr, card, local, resp);
    }

    /// [`Self::dial_target`] of the individual named by `card` at `addr`, as `local`.
    fn dial_as(
        &mut self,
        addr: iroh::EndpointAddr,
        card: ContactCard,
        local: IndividualId,
        resp: Option<oneshot::Sender<Res<Identifier>>>,
    ) {
        let ours = Identifier::from(local);
        let peer = Identifier::from(card.id());
        if peer == ours {
            if let Some(resp) = resp {
                drop(resp.send(Err(eyre::eyre!("a node does not connect to itself"))));
            }
            return;
        }
        if !self.served.contains(&ours) {
            if let Some(resp) = resp {
                drop(resp.send(Err(eyre::eyre!(
                    "local individual {ours} is not served on the endpoint"
                ))));
            }
            return;
        }
        let key = (ours, peer);
        if self.slots.contains_key(&key) {
            if let Some(resp) = resp {
                drop(resp.send(Ok(peer)));
            }
            return;
        }
        self.slots.insert(key, Slot::Dialing);
        let iroh = Arc::clone(&self.iroh);
        let hive = Arc::clone(&self.hive);
        let internal = self.internal_tx.clone();
        let cancel = self.tasks.clone();
        let spawned = self.tasks.spawn(async move {
            // the hive runs a keyhive round with a peer only once it holds its card
            let carded = hive.receive_keyhive_contact_card(local, &card).await;
            let result = match carded {
                Ok(()) => tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = iroh.dial(ours, addr, peer) => result.map_err(DialFailure::Dial),
                },
                Err(error) => Err(DialFailure::Card(error)),
            };
            if let Err(unsent) = internal.send(Internal::Dialed {
                ours,
                peer,
                resp,
                result,
            }) {
                // The actor left its loop: the service is stopping.
                assert!(cancel.is_cancelled(), "the actor outlives its dials");
                drop(unsent);
            }
        });
        if spawned.is_none() {
            // Stopping: the stop token is closed, the actor is about to leave its loop.
            self.slots.remove(&key);
        }
    }

    fn record_failed_dial(
        redial: &mut HashMap<(Identifier, Identifier), Redial>,
        targets: &[DialTarget],
        individual: IndividualId,
        key: (Identifier, Identifier),
        backoff: (Duration, Duration),
    ) {
        if !targets.iter().any(|target| target.key(individual) == key) {
            return;
        }
        let (initial, max) = backoff;
        let state = redial.entry(key).or_insert(Redial {
            failures: 0,
            due: Instant::now(),
        });
        state.failures += 1;
        let delay = initial
            .saturating_mul(2u32.saturating_pow(state.failures - 1))
            .min(max);
        state.due = Instant::now() + delay;
    }

    async fn internal(&mut self, message: Internal) {
        match message {
            Internal::Dialed {
                ours,
                peer,
                resp,
                result,
            } => {
                if !self.served.contains(&ours) {
                    self.slots.remove(&(ours, peer));
                    if let Some(resp) = resp {
                        drop(resp.send(Err(eyre::eyre!(
                            "local individual {ours} was unserved while dialing"
                        ))));
                    }
                    return;
                }
                let key = (ours, peer);
                let answer = match result {
                    Ok(conn) => {
                        self.redial.remove(&key);
                        self.connected(conn, Direction::Outgoing).await;
                        Ok(peer)
                    }
                    Err(error) => {
                        tracing::warn!(?error, "dialing the peer failed");
                        self.slots.remove(&key);
                        Self::record_failed_dial(
                            &mut self.redial,
                            &self.targets,
                            self.individual,
                            key,
                            self.backoff,
                        );
                        Err(eyre::Report::new(error))
                    }
                };
                if let Some(resp) = resp {
                    drop(resp.send(answer));
                }
            }
            Internal::Ended { conn, reason } => {
                let ours = conn.ours();
                let peer = conn.peer();
                let key = (ours, peer);
                // Only the end of the session's current connection counts: a superseded
                // connection's end is not the session leaving.
                let current = matches!(
                    self.slots.get(&key),
                    Some(Slot::Connected(held)) if held.hive() == conn.hive()
                );
                if !current {
                    return;
                }
                tracing::info!(%reason, "connection ended");
                self.slots.remove(&key);
                if self
                    .targets
                    .iter()
                    .any(|target| target.key(self.individual) == key)
                {
                    self.redial.insert(
                        key,
                        Redial {
                            failures: 0,
                            due: Instant::now() + self.backoff.0,
                        },
                    );
                }
                self.settle_peer_after_disconnect(peer, reason).await;
            }
        }
    }

    /// Makes `conn` the `(ours, peer)` slot and watches for its end.
    async fn connected(&mut self, conn: IrohConnection, direction: Direction) {
        let ours = conn.ours();
        if !self.served.contains(&ours) {
            return;
        }
        let peer = conn.peer();
        self.slots
            .insert((ours, peer), Slot::Connected(conn.clone()));
        let addr = self.endpoint_addr_of(conn.remote()).await;
        self.blob.connected(peer, ours, addr);
        self.hive.index_group_parts(&[peer]).await;
        let internal = self.internal_tx.clone();
        let cancel = self.tasks.clone();
        let spawned = self.tasks.spawn(async move {
            let ended = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                ended = conn.ended() => ended,
            };
            if internal
                .send(Internal::Ended {
                    conn,
                    reason: format!("{ended:?}"),
                })
                .is_err()
            {
                assert!(cancel.is_cancelled(), "the actor outlives its watchers");
            }
        });
        assert!(
            spawned.is_some() || self.tasks.is_cancelled(),
            "a running actor's token accepts tasks"
        );
        self.emit(PeersEvent::Connected { peer, direction });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_one_shot_dial_does_not_create_redial_state() {
        let ours = Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[1; 32]));
        let peer = Identifier::from(&ed25519_dalek::SigningKey::from_bytes(&[2; 32]));
        let mut redial = HashMap::new();

        Actor::record_failed_dial(
            &mut redial,
            &[],
            IndividualId::from(ours),
            (ours, peer),
            (Duration::from_millis(50), Duration::from_secs(1)),
        );

        assert!(redial.is_empty());
    }
}
