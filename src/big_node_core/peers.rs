//! The peers service (ADR 033 section 6): the node's attachment to other nodes, over
//! `big_hive_iroh`.
//!
//! This is the one place that builds the node's Iroh endpoint and its [`IrohHive`], adds the node's
//! individuals to it and runs the router.
//!
//! **One endpoint per node.** Its key is the node's own: generated once and kept in the node's
//! secrets, never any individual's. The node's individuals are added to the one [`IrohHive`]
//! (today exactly one), and who a connection is comes from the subduction handshake, which names an
//! individual on each side, and not from the iroh key.
//!
//! What a connection carries is not this module's business: the hive decides, from keyhive
//! standing, which parts and documents a peer is served and pulls what it is admitted to, so there
//! is no peer policy to consult. This module keeps the connections up: it dials the configured
//! targets, redials them with a backoff when a connection ends, answers [`Peers::connect`] and
//! reports connections as [`PeersEvent`]s.
//!
//! **Per-peer state** (the actor's `slots`):
//!
//! ```text
//!   (absent) --dial--> Dialing --connected--> Connected { conn } --conn.ended()--> (absent)
//!      ^                  | failed: backoff doubles                     |
//!      |                  v                                             | a configured target is
//!      +---------- (absent), redial due ---------------------------------+ redialed after a backoff
//! ```
//!
//! A peer dialed from the other side arrives through the hive's accept callback and goes straight
//! to `Connected`. The hive keeps one session per peer; when a redial lands while an older
//! connection is still standing, the newest connection is the slot and the older one's end is
//! ignored.
//!
//! A peer is an individual: whoever signed the subduction handshake ([`Identifier`]), which a
//! ticket names by its contact card.
//!
//! A dial needs the peer's keyhive contact card to have been received
//! ([`BigNode::receive_contact_card`](crate::BigNode::receive_contact_card)); how cards travel
//! between nodes outside tests is not settled.
//!
//! **Blob transfer** rides the same endpoint: the iroh-blobs protocol is served from the router so
//! peers can fetch, the hive's own part-store service answers for the blobs namespace its store
//! holds, and each connected peer has a blob sync driver (`blob_boot`). The actor tells the blob
//! backend where a peer is reached when its connection becomes the peer's slot, and withdraws it
//! when that connection ends.

use crate::blob_boot::BlobTransfer;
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
    /// The nodes to keep a connection to: dialed at boot and redialed when the connection ends.
    pub dial: Vec<NodeTicket>,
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
    /// Dial a realm device at `addr` as one of this node's realm devices (`local`), the pair of devices
    /// a drawer's sync session is held between.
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
    /// Serve a realm device on the endpoint.
    Serve { serving: Arc<ServingNode<Database>> },
    /// Stop serving a realm device on the endpoint.
    Unserve {
        individual: IndividualId,
        resp: oneshot::Sender<()>,
    },
}

/// A node's dial ticket: its Iroh address and the keyhive contact card of its individual. The card
/// is what the hive needs to run a keyhive round with the node, so one string is all a peer holds
/// to dial it (invites will carry the same ticket). The text form is the endpoint ticket of
/// `iroh_tickets`, a `~`, and the card's bytes in lowercase base32.
#[derive(Debug, Clone)]
pub struct NodeTicket {
    pub addr: iroh::EndpointAddr,
    pub card: ContactCard,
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

    /// Dials the realm device named by `card`, at `addr`, as this node's realm device `local` (once, no
    /// redial). The pair of devices is the sync session of one drawer; the node's identity individual
    /// is in neither.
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

    /// Serve a realm device on the endpoint.
    pub(crate) fn serve(&self, serving: Arc<ServingNode<Database>>) {
        self.commands
            .send(Command::Serve { serving })
            .expect("the peers service outlives the realms");
    }

    /// Stop serving a realm device on the endpoint.
    pub(crate) async fn unserve(&self, individual: IndividualId) {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Unserve { individual, resp })
            .expect("the peers service outlives the realms");
        answer.await.expect("the peers service answers an unserve");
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
    /// The individual added to `iroh`, removed before it stops.
    individual: IndividualId,
    /// The realm devices on `iroh`, removed with it.
    realms: Arc<crate::realm_serving::RealmServing>,
}

impl PeersStop {
    pub(crate) async fn stop(self) -> Res<()> {
        let Self {
            tasks,
            router,
            iroh,
            individual,
            realms,
        } = self;
        // The router first: no connection is accepted (and so no accept holds the serving node)
        // once it is down. Then the actor, which closes its connections; then the part-store
        // service of the iroh half, and last the endpoint.
        let endpoint = router.endpoint().clone();
        router.shutdown().await?;
        drop(router);
        tasks.stop().await;
        // the node is out of the endpoint's routing now; the node hive stage shuts it down
        drop(iroh.remove(Identifier::from(individual)).await);
        for serving in realms.all().await {
            drop(iroh.remove(Identifier::from(serving.individual())).await);
        }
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
    pub blobs: &'a big_blobs::Blobs,
    pub blob_workers: &'a big_blobs::workers::BlobWorkers,
    /// The node's realm devices, each served on the endpoint.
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
    let lookup = iroh::address_lookup::MemoryLookup::new();
    let endpoint = bind_endpoint(&config, seed, &lookup).await?;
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
    iroh.add(Arc::clone(node.serving));
    for serving in node.realms.all().await {
        iroh.add(serving);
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
    let (events, _) = broadcast::channel(1024);
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();
    let (internal_tx, internal_rx) = mpsc::unbounded_channel();
    let actor = Actor {
        hive: Arc::clone(node.hive),
        iroh: Arc::clone(&iroh),
        local: Identifier::from(node.serving.individual()),
        endpoint: endpoint.clone(),
        blob,
        individual: node.serving.individual(),
        events: events.clone(),
        internal_tx,
        tasks: tasks.clone(),
        slots: HashMap::new(),
        redial: HashMap::new(),
        targets: config.dial,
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
    let peers = Peers {
        endpoint,
        card: node.serving.contact_card().clone(),
        events,
        commands: commands_tx,
    };
    node.realms.attach(peers.clone());
    Ok((
        peers,
        PeersStop {
            realms: Arc::clone(node.realms),
            tasks: stop,
            router,
            iroh,
            individual: node.serving.individual(),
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
    /// The blob transfer, told of each peer that connects and leaves.
    blob: BlobTransfer,
    local: Identifier,
    individual: IndividualId,
    events: broadcast::Sender<PeersEvent>,
    internal_tx: mpsc::UnboundedSender<Internal>,
    tasks: service_utils_rs::Spawner,
    slots: HashMap<Identifier, Slot>,
    /// The backoff state of each configured target that is not connected.
    redial: HashMap<Identifier, Redial>,
    targets: Vec<NodeTicket>,
    /// Initial and cap of the redial delay.
    backoff: (Duration, Duration),
}

/// The individual a ticket names: its card's.
fn peer_of(ticket: &NodeTicket) -> Identifier {
    Identifier::from(ticket.card.id())
}

impl Actor {
    fn emit(&self, event: PeersEvent) {
        // A broadcast channel has 0..N listeners; no receiver is not a failure.
        drop(self.events.send(event));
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
                Some(command) = commands.recv() => self.command(command),
                Some(connection) = incoming.recv() => self.connected(connection, Direction::Incoming).await,
                Some(message) = internal.recv() => {
                    self.internal(message).await;
                    next_due = self.sweep();
                }
                () = due => next_due = self.sweep(),
            }
        }
        for (_, slot) in std::mem::take(&mut self.slots) {
            if let Slot::Connected(conn) = slot {
                self.iroh.close(&conn).await;
            }
        }
        Ok(())
    }

    /// Dials every configured target that is neither connected nor backing off. Answers when the
    /// earliest backing-off target is due, if any.
    fn sweep(&mut self) -> Option<Instant> {
        let now = Instant::now();
        let mut next: Option<Instant> = None;
        for ticket in self.targets.clone() {
            let peer = peer_of(&ticket);
            if peer == self.local || self.slots.contains_key(&peer) {
                continue;
            }
            let state = self.redial.entry(peer).or_insert(Redial {
                failures: 0,
                due: now,
            });
            if state.due <= now {
                self.dial(ticket, None);
            } else {
                next = Some(next.map_or(state.due, |earliest| earliest.min(state.due)));
            }
        }
        next
    }

    fn command(&mut self, command: Command) {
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
            Command::Serve { serving } => self.iroh.add(serving),
            Command::Unserve { individual, resp } => {
                let iroh = Arc::clone(&self.iroh);
                let spawned = self.tasks.spawn(async move {
                    drop(iroh.remove(Identifier::from(individual)).await);
                    if resp.send(()).is_err() {
                        tracing::debug!("caller dropped unserve waiter");
                    }
                });
                assert!(
                    spawned.is_some() || self.tasks.is_cancelled(),
                    "a running actor's token accepts tasks"
                );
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
            Command::Connected { resp } => {
                let connected = self
                    .slots
                    .iter()
                    .filter(|(_, slot)| matches!(slot, Slot::Connected(_)))
                    .map(|(peer, _)| *peer)
                    .collect();
                // The asker may have gone; the answer is for nobody then.
                drop(resp.send(connected));
            }
        }
    }

    /// Reserves the peer's slot and opens the connection off the actor, so a dial that takes
    /// its time never holds up the other peers.
    fn dial(&mut self, ticket: NodeTicket, resp: Option<oneshot::Sender<Res<Identifier>>>) {
        self.dial_as(ticket.addr, ticket.card, self.individual, resp);
    }

    /// [`Self::dial`] of the individual named by `card` at `addr`, as `local`.
    fn dial_as(
        &mut self,
        addr: iroh::EndpointAddr,
        card: ContactCard,
        local: IndividualId,
        resp: Option<oneshot::Sender<Res<Identifier>>>,
    ) {
        let peer = Identifier::from(card.id());
        if peer == self.local {
            if let Some(resp) = resp {
                drop(resp.send(Err(eyre::eyre!("a node does not connect to itself"))));
            }
            return;
        }
        if self.slots.contains_key(&peer) {
            if let Some(resp) = resp {
                drop(resp.send(Ok(peer)));
            }
            return;
        }
        self.slots.insert(peer, Slot::Dialing);
        let iroh = Arc::clone(&self.iroh);
        let hive = Arc::clone(&self.hive);
        let individual = local;
        let internal = self.internal_tx.clone();
        let cancel = self.tasks.clone();
        let spawned = self.tasks.spawn(async move {
            // the hive runs a keyhive round with a peer only once it holds its card
            let carded = hive.receive_keyhive_contact_card(individual, &card).await;
            let result = match carded {
                Ok(()) => tokio::select! {
                    biased;
                    () = cancel.cancelled() => return,
                    result = iroh.dial(Identifier::from(individual), addr, peer) => result.map_err(DialFailure::Dial),
                },
                Err(error) => Err(DialFailure::Card(error)),
            };
            if let Err(unsent) = internal.send(Internal::Dialed { peer, resp, result }) {
                // The actor left its loop: the service is stopping.
                assert!(cancel.is_cancelled(), "the actor outlives its dials");
                if let Internal::Dialed {
                    result: Ok(connection),
                    ..
                } = unsent.0
                {
                    iroh.close(&connection).await;
                }
            }
        });
        if spawned.is_none() {
            // Stopping: the stop token is closed, the actor is about to leave its loop.
            self.slots.remove(&peer);
        }
    }

    async fn internal(&mut self, message: Internal) {
        match message {
            Internal::Dialed { peer, resp, result } => {
                let answer = match result {
                    Ok(conn) => {
                        self.redial.remove(&peer);
                        self.connected(conn, Direction::Outgoing).await;
                        Ok(peer)
                    }
                    Err(error) => {
                        // The network said no: a failed dial is expected and is retried on a
                        // backoff.
                        tracing::warn!(?error, "dialing the peer failed");
                        self.slots.remove(&peer);
                        let (initial, max) = self.backoff;
                        let state = self.redial.entry(peer).or_insert(Redial {
                            failures: 0,
                            due: Instant::now(),
                        });
                        state.failures += 1;
                        let delay = initial
                            .saturating_mul(2u32.saturating_pow(state.failures - 1))
                            .min(max);
                        state.due = Instant::now() + delay;
                        Err(eyre::Report::new(error))
                    }
                };
                if let Some(resp) = resp {
                    drop(resp.send(answer));
                }
            }
            Internal::Ended { conn, reason } => {
                let peer = conn.peer();
                // Only the end of the peer's current connection counts: a superseded
                // connection's end is not the peer leaving.
                let current = matches!(
                    self.slots.get(&peer),
                    Some(Slot::Connected(held)) if held.hive() == conn.hive()
                );
                if !current {
                    return;
                }
                tracing::info!(%reason, "connection ended");
                self.slots.remove(&peer);
                self.blob.disconnected(peer);
                if self.targets.iter().any(|target| peer_of(target) == peer) {
                    self.redial.insert(
                        peer,
                        Redial {
                            failures: 0,
                            due: Instant::now() + self.backoff.0,
                        },
                    );
                }
                self.emit(PeersEvent::Disconnected { peer, reason });
            }
        }
    }

    /// Makes `conn` the peer's slot and watches for its end.
    async fn connected(&mut self, conn: IrohConnection, direction: Direction) {
        let peer = conn.peer();
        self.slots.insert(peer, Slot::Connected(conn.clone()));
        // The endpoint knows where the connection came from, which is what the blob downloader dials
        // the peer at; with no record (the connection already died) the bare id is all there is,
        // and dialing it later is the lookup's job.
        let remote = conn.remote();
        let addr = match self.endpoint.remote_info(remote).await {
            Some(info) => iroh::EndpointAddr::from_parts(
                info.id(),
                info.into_addrs().map(|info| info.into_addr()),
            ),
            None => iroh::EndpointAddr::new(remote),
        };
        self.blob.connected(peer, conn.ours(), addr);
        // A node pulls the part of its own principal from a peer, which serves it only if it declared
        // it: the embedder declares the part of every peer it is connected to, as the hive's own
        // iroh suite does on introducing one. The group-part worker derives it in the background and
        // it is served once ready.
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
