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
use big_cabinet::hive::Hive;
use big_hive::ServingNode;
use big_hive_iroh::IrohConnection;
use big_hive_iroh::IrohHive;
use big_hive_iroh::RouteLimits;
use iroh::Watcher;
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

/// Default ciphertext-hosting mother node (distinct from Iroh transport [`PeersConfig::relays`]).
#[derive(Debug, Clone)]
pub struct DefaultMotherConfig {
    /// The mother node's dial ticket (`endpoint...~<contact card>`).
    pub ticket: NodeTicket,
    /// Request hosting automatically for owned drawers on startup and creation (skipping
    /// `default_drawer`, `big_cabinet.configuration`, and non-owned drawers).
    pub auto_anchor: bool,
    /// Dial the mother's node principal on boot (and redial on disconnect) so an active mother
    /// session is visible even before any drawer is anchored.
    pub connect_on_boot: bool,
}

#[derive(Clone)]
pub struct PeersConfig {
    /// Mount the two hosting methods on the node principal. Requires explicit
    /// private allowances and never enables enrollment on a drawer principal.
    pub accept_anchoring: bool,
    /// Bind the endpoint to the loopback interface only, with relays off. For tests and for
    /// nodes that are only ever reached by an address handed to them.
    pub loopback_only: bool,
    /// The UDP port the endpoint binds, on every interface (IPv4 and IPv6), or on loopback with
    /// [`Self::loopback_only`]. `None` takes a free port at each start: the node's address, and so
    /// the ticket peers dial, then changes on every restart, which strands a peer that only holds
    /// the old ticket. A node others dial directly pins it.
    pub listen_port: Option<u16>,
    /// The relays the endpoint connects through. Empty uses iroh's built-in default relays
    /// ([`iroh::RelayMode::Default`]), which works on both native and browser nodes (supersedes
    /// D53). Ignored when [`Self::loopback_only`] is set.
    pub relays: Vec<iroh::RelayUrl>,
    /// Optional default ciphertext-hosting mother node. Ignored when [`Self::accept_anchoring`] is
    /// set or when it names this node's own principal.
    pub default_mother: Option<DefaultMotherConfig>,
    /// The sessions to keep connected: dialed at boot and redialed when a connection ends.
    pub dial: Vec<DialTarget>,
    /// The first redial delay of a dial target; each consecutive failure doubles it.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for PeersConfig {
    fn default() -> Self {
        Self {
            accept_anchoring: false,
            loopback_only: false,
            listen_port: None,
            relays: Vec::new(),
            default_mother: None,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerConnection {
    pub local: Identifier,
    pub peer: Identifier,
    pub direction: Direction,
}

enum Command {
    Connect {
        ticket: NodeTicket,
        resp: oneshot::Sender<Res<Identifier>>,
    },
    Connected {
        resp: oneshot::Sender<Vec<Identifier>>,
    },
    Connections {
        resp: oneshot::Sender<Vec<PeerConnection>>,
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
        .map(canonical_relay)
        .wrap_err_with(|| format!("`{url}` is not a relay URL"))
}

/// `url` without the dot that may end its host. `relay.example.` and `relay.example` are the same
/// server, and Iroh spells its own relays with the dot, but a page can't use that spelling
/// everywhere: Firefox drops a Content-Security-Policy source whose host ends in a dot, and with it
/// every connection to the relay.
///
/// Native nodes drop the dot too. Iroh tells relays apart by their URL, so an endpoint that knew one
/// relay under both spellings would connect to it twice, and the relay stops delivering to the older
/// of two connections from one endpoint.
fn canonical_relay(url: iroh::RelayUrl) -> iroh::RelayUrl {
    let Some(host) = url.host_str().and_then(|host| host.strip_suffix('.')) else {
        return url;
    };
    let mut canonical = (*url).clone();
    canonical
        .set_host(Some(host))
        .expect("a host is still one without its final dot");
    canonical.into()
}

/// `addr` with every relay spelled as this node spells them ([`canonical_relay`]): a ticket or an
/// invite carries the spelling of the node that made it.
fn canonical_addr(addr: iroh::EndpointAddr) -> iroh::EndpointAddr {
    let addrs = addr.addrs.into_iter().map(|transport| match transport {
        iroh::TransportAddr::Relay(url) => iroh::TransportAddr::Relay(canonical_relay(url)),
        other => other,
    });
    iroh::EndpointAddr::from_parts(addr.id, addrs)
}

/// The relays an endpoint connects through: the `configured` ones, or Iroh's own when there are none.
fn relay_map(configured: &[iroh::RelayUrl]) -> iroh::RelayMap {
    if !configured.is_empty() {
        return configured.iter().cloned().map(canonical_relay).collect();
    }
    iroh::RelayMode::Default
        .relay_map()
        .relays::<Vec<_>>()
        .into_iter()
        .map(|relay| {
            let mut relay = Arc::unwrap_or_clone(relay);
            relay.url = canonical_relay(relay.url);
            relay
        })
        .collect()
}

/// Live authenticated pairs, keyed by (local individual, remote individual). A connection
/// is its own generation token; two sessions at the same endpoint are independent.
pub type LivePairs = HashMap<(Identifier, Identifier), (Direction, big_hive::Connection)>;

/// How long [`Peers::reachable_addr`] waits for the relay: Iroh's own net report gives up after ten
/// seconds, so a relay that is not connected by now did not answer.
const RELAY_WAIT: Duration = Duration::from_secs(12);

/// The handle to a running peers service.
#[derive(Clone)]
pub struct Peers {
    pub(crate) endpoint: iroh::Endpoint,
    /// Others reach this node through a relay, so its address is incomplete until one is connected.
    relayed: bool,
    relays: Vec<String>,
    default_mother: Option<Arc<DefaultMotherConfig>>,
    card: ContactCard,
    pairs: tokio::sync::watch::Sender<LivePairs>,
    events: broadcast::Sender<PeersEvent>,
    commands: mpsc::UnboundedSender<Command>,
}

impl Peers {
    /// Configured Iroh transport relay URLs (empty when disabled or using Iroh's built-in defaults).
    pub(crate) fn relays(&self) -> &[String] {
        &self.relays
    }

    /// Configured default ciphertext-hosting mother node, if active for this node.
    pub(crate) fn default_mother(&self) -> Option<&DefaultMotherConfig> {
        self.default_mother.as_deref()
    }

    /// Snapshot and subsequent changes, including losing one local identity while another stays.
    pub fn live_pairs(&self) -> tokio::sync::watch::Receiver<LivePairs> {
        self.pairs.subscribe()
    }

    /// This node's address: its key and the sockets it is reachable on. Handing it to another
    /// node's dial list (or [`Peers::connect`]) is how two nodes meet.
    pub fn addr(&self) -> iroh::EndpointAddr {
        self.endpoint.addr()
    }

    /// Whether other nodes can dial [`Peers::addr`] now: a relay is connected, or none is
    /// configured.
    pub fn online(&self) -> bool {
        !self.relayed
            || self
                .endpoint
                .home_relay_status()
                .get()
                .iter()
                .any(iroh::endpoint::RelayStatus::is_connected)
    }

    /// Waits until [`Peers::online`]. Pends for as long as the relay is unreachable.
    pub async fn wait_online(&self) {
        if self.relayed {
            self.endpoint.online().await;
        }
    }

    /// The address to hand to someone who dials later, from anywhere. An address read before the
    /// relay is connected lacks the relay URL, which is all a browser can dial, so this waits a
    /// short while for it and answers `None` if the relay stays unreachable.
    pub(crate) async fn reachable_addr(&self) -> Option<iroh::EndpointAddr> {
        n0_future::time::timeout(RELAY_WAIT, self.wait_online())
            .await
            .ok()
            .map(|()| self.addr())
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

    /// Every active `(local, peer, direction)` session now, sorted by `(local, peer)`.
    pub(crate) async fn connections(&self) -> Res<Vec<PeerConnection>> {
        let (resp, answer) = oneshot::channel();
        self.commands
            .send(Command::Connections { resp })
            .map_err(|_| eyre::eyre!("the peers service is stopped"))?;
        answer
            .await
            .map_err(|_| eyre::eyre!("the peers service stopped while listing connections"))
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
    pub drawers: &'a Arc<big_cabinet::keyline_drawers::host::KeylineDrawers>,
    pub serving: &'a Arc<ServingNode<Database>>,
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
/// [`PeersConfig::listen_port`], and otherwise on the preset's transports at a free port, using
/// [`relay_map`] of [`PeersConfig::relays`] (unless [`PeersConfig::loopback_only`] is set). `lookup` is the address book the blob downloader dials
/// peers through.
async fn bind_endpoint(
    config: &PeersConfig,
    seed: [u8; 32],
    lookup: &iroh::address_lookup::MemoryLookup,
) -> Res<iroh::Endpoint> {
    let mut builder = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .secret_key(iroh::SecretKey::from_bytes(&seed))
        .address_lookup(lookup.clone());
    // A browser has no sockets to bind: its endpoint reaches peers through relays.
    #[cfg(target_arch = "wasm32")]
    eyre::ensure!(
        !config.loopback_only && config.listen_port.is_none(),
        "a browser node binds no sockets: loopback_only and listen_port are native settings"
    );
    if !config.loopback_only {
        builder = builder.relay_mode(iroh::RelayMode::Custom(relay_map(&config.relays)));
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
    // Boot never waits for a relay: a node reads and writes its own documents while the relay is
    // unreachable. What hands this node's address out waits instead ([`Peers::reachable_addr`]).
    Ok(builder.bind().await?)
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
    let local = Identifier::from(node.serving.individual());
    let relays = if config.loopback_only {
        Vec::new()
    } else {
        config.relays.iter().map(ToString::to_string).collect()
    };
    let default_mother = config.default_mother.filter(|mother| {
        if config.accept_anchoring {
            tracing::info!("ignoring default_mother because accept_anchoring is enabled");
            return false;
        }
        if Identifier::from(mother.ticket.card.id()) == local {
            tracing::info!("ignoring default_mother because it names this node");
            return false;
        }
        true
    });
    let mut targets = config.dial;
    if let Some(mother) = &default_mother
        && mother.connect_on_boot
    {
        let key = (local, Identifier::from(mother.ticket.card.id()));
        if !targets
            .iter()
            .any(|target| target.key(node.serving.individual()) == key)
        {
            targets.push(DialTarget::Node(mother.ticket.clone()));
        }
    }
    let (events, _) = broadcast::channel(1024);
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();
    let peers = Peers {
        endpoint: endpoint.clone(),
        relayed: !config.loopback_only,
        relays,
        default_mother: default_mother.clone().map(Arc::new),
        card: node.serving.contact_card().clone(),
        pairs: tokio::sync::watch::Sender::default(),
        events: events.clone(),
        commands: commands_tx,
    };
    let initial_realms = node.realms.attach(peers.clone()).await;
    let mut served = HashSet::from([local]);
    let iroh = Arc::new(iroh);
    let (stop, tasks) = service_utils_rs::StopToken::new();
    let blob = BlobTransfer::start(node.blob_workers, &iroh, endpoint.clone(), lookup, &tasks);
    let requester = crate::anchoring::start_requester(&node, peers.clone());
    let auto_anchor = default_mother
        .filter(|mother| mother.auto_anchor)
        .map(|mother| crate::anchoring::start_auto_anchor(&node, mother));
    let serving_stop = if config.accept_anchoring {
        Some(crate::anchoring::mount(&iroh, &node, &peers))
    } else {
        iroh.add(Arc::clone(node.serving));
        None
    };
    for serving in initial_realms {
        if served.insert(Identifier::from(serving.individual())) {
            iroh.add(serving);
        }
    }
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
        blob,
        individual: node.serving.individual(),
        events,
        internal_tx,
        tasks: tasks.clone(),
        served,
        pairs: peers.pairs.clone(),
        slots: HashMap::new(),
        redial: HashMap::new(),
        targets,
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
    let tasks = match serving_stop {
        Some(hosting) => hosting.then(stop),
        None => stop,
    };
    let tasks = requester.then(tasks);
    let tasks = match auto_anchor {
        Some(auto) => auto.then(tasks),
        None => tasks,
    };
    Ok((
        peers,
        PeersStop {
            tasks,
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
    /// The blob transfer, told of each peer that connects and leaves.
    blob: BlobTransfer,
    individual: IndividualId,
    pairs: tokio::sync::watch::Sender<LivePairs>,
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
    async fn settle_peer_after_disconnect(
        &mut self,
        ours: Identifier,
        peer: Identifier,
        reason: String,
    ) {
        self.blob.disconnected(peer, ours);
        if !self
            .slots
            .iter()
            .any(|((_, candidate), slot)| *candidate == peer && matches!(slot, Slot::Connected(_)))
        {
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
                Some(command) = commands.recv() => self.command(command).await,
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
        self.pairs.send_modify(HashMap::clear);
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
                            self.pairs.send_modify(|pairs| {
                                pairs.remove(&key);
                            });
                            // Must close `conn` before `iroh.remove(ours)` so `IrohHive::close`
                            // resolves `ours` while still hosted and frees the peer's session slot.
                            self.iroh.close(&conn).await;
                            self.settle_peer_after_disconnect(
                                ours,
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
            Command::Connections { resp } => {
                let mut connections: Vec<PeerConnection> = self
                    .pairs
                    .borrow()
                    .iter()
                    .map(|(&(local, peer), &(direction, _))| PeerConnection {
                        local,
                        peer,
                        direction,
                    })
                    .collect();
                connections.sort_by_key(|conn| (conn.local, conn.peer));
                drop(resp.send(connections));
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
        let addr = canonical_addr(addr);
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
                        // An inbound handshake may have replaced Dialing while this dial ran. The
                        // pair is then connected: a failure of ours must not back it off.
                        if matches!(self.slots.get(&key), Some(Slot::Dialing)) {
                            self.slots.remove(&key);
                            Self::record_failed_dial(
                                &mut self.redial,
                                &self.targets,
                                self.individual,
                                key,
                                self.backoff,
                            );
                        }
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
                self.pairs.send_modify(|pairs| {
                    pairs.remove(&key);
                });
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
                self.settle_peer_after_disconnect(ours, peer, reason).await;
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
        self.pairs.send_modify(|pairs| {
            pairs.insert((ours, peer), (direction, conn.hive().clone()));
        });
        let addr = self.endpoint_addr_of(conn.remote()).await;
        self.blob.connected(conn.hive().clone(), ours, addr);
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

    const DOTTED: &str = "https://relay.example./";
    const PLAIN: &str = "https://relay.example/";

    #[test]
    fn a_relay_has_one_spelling() {
        for (given, expected) in [
            (DOTTED, PLAIN),
            (PLAIN, PLAIN),
            ("http://relay.example.:7411/", "http://relay.example:7411/"),
            ("http://127.0.0.1:7411/", "http://127.0.0.1:7411/"),
        ] {
            assert_eq!(parse_relay_url(given).unwrap().as_str(), expected);
        }
    }

    #[test]
    fn irohs_own_relays_lose_the_dot_and_keep_their_settings() {
        let own = iroh::RelayMode::Default.relay_map();
        let ours = relay_map(&[]);
        assert_eq!(ours.len(), own.len());
        for relay in own.relays::<Vec<_>>() {
            let url = canonical_relay(relay.url.clone());
            assert!(!url.host_str().unwrap().ends_with('.'));
            assert_eq!(ours.get(&url).unwrap().quic, relay.quic);
        }
    }

    #[test]
    fn a_ticket_from_a_node_with_the_dotted_spelling_is_dialed_without_it() {
        let id = iroh::SecretKey::from_bytes(&[3; 32]).public();
        let socket = "127.0.0.1:0".parse().unwrap();
        let addr = |relay: &str| {
            iroh::EndpointAddr::new(id)
                .with_relay_url(relay.parse().unwrap())
                .with_ip_addr(socket)
        };
        assert_eq!(canonical_addr(addr(DOTTED)), addr(PLAIN));
    }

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
