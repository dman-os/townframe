# Public API of `big_node_core`

Written by `cargo x guardrails api --package big_node_core --bless`.

External crates in signatures: `iroh`, `keyhive_core`, `keyhive_crypto`, `tokio`.

## big_node_core

```rust
pub use big_dispatch_core::node::AnchorshipEntry;
pub use big_dispatch_core::node::Anchorships;
pub use big_dispatch_core::node::DefaultMotherInfo;
pub use big_dispatch_core::node::GET_ANCHORSHIP;
pub use big_dispatch_core::node::GET_NODE_INFO;
pub use big_dispatch_core::node::GetAnchorship;
pub use big_dispatch_core::node::GetAnchorshipOutput;
pub use big_dispatch_core::node::GetNodeInfo;
pub use big_dispatch_core::node::LIST_ANCHORSHIPS;
pub use big_dispatch_core::node::ListAnchorships;
pub use big_dispatch_core::node::NodeInfo;
pub use big_dispatch_core::node::NodeInfoError;
pub use big_dispatch_core::node::PeerConnectionInfo;
pub use big_dispatch_core::node::PeersInfo;
pub use big_dispatch_core::node::REQUEST_ANCHORING;
pub use big_dispatch_core::node::RealmInfo;
pub use big_dispatch_core::node::RequestAnchoringCall;

pub struct BlobsBackend {
    pub storage: big_blobs::Storage,
    pub upload_hold_grace: Option<std::time::Duration>,
}

pub struct Config {
    pub identity_seed: [u8; 32],
    pub hive: big_hive::Config,
    pub sql: Database,
    pub schemas: Arc<SchemaRepo>,
    pub secrets: Arc<SecretStore>,
    pub index_concurrency: NonZeroUsize,
    pub peers: Option<peers::PeersConfig>,
    pub allow_slot_takeover: bool,
    pub core_component: Arc<[u8]>,
}

pub struct CoreNode {
    pub node_id: String,
    pub hive: Arc<big_cabinet::hive::Hive>,
    pub acting: big_cabinet::hive::Acting,
    pub authority: Authority,
    pub docs_actor: OpenedActor,
    pub docs_namespace: Namespace,
    pub drawers_actor: OpenedActor,
    pub drawers_namespace: Namespace,
    pub blobs_actor: OpenedActor,
    pub blobs_namespace: Namespace,
    pub blobs: big_blobs::Blobs,
    pub blob_workers: big_blobs::workers::BlobWorkers,
    pub nodules_actor: OpenedActor,
    pub cartridges_actor: OpenedActor,
    pub dispatch_actor: OpenedActor,
    pub indexes: Arc<Indexes>,
    pub docs: DocsRepo,
    pub drawers: Drawers,
    pub default_drawer: DrawerRef,
    pub dispatch: Dispatch,
    pub executor: Arc<dyn NoduleExecutor>,
    pub nodules: Nodules,
    pub cartridges: Cartridges,
    pub core_component: Arc<[u8]>,
    pub peers: Option<peers::Peers>,
}
impl CoreNode {
    pub async fn realm_card(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> Res<keyhive_core::contact_card::ContactCard>;
    pub async fn realm_card_base32(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
    ) -> Res<String>;
    pub async fn introduce_realm_base32(&self, card: &str) -> Res<()>;
    pub async fn welcome_prepared_realm(
        &self,
        drawer: big_cabinet_core::drawer::node::DrawerId,
        peer_ticket: &str,
        prepared: &big_cabinet_core::drawer::service::PreparedAdmission,
    ) -> Res<()>;
    pub async fn welcome_group(
        &self,
        group: &big_cabinet_core::drawer::GroupKey,
        device: &keyhive_core::contact_card::ContactCard,
        proof: &[Vec<u8>],
    ) -> Res<()>;
    pub async fn contact_card(&self) -> keyhive_core::contact_card::ContactCard;
    pub async fn receive_contact_card(
        &self,
        card: &keyhive_core::contact_card::ContactCard,
    ) -> Res<()>;
    pub async fn boot(
        config: Config,
        mut composition: impl NodeComposition,
    ) -> Res<(Self, StopToken)>;
    pub async fn publish_fixture(&self, fixture: &FixtureCartridge) -> DatumPin;
}
impl crate::CoreNode {
    pub async fn request_anchoring(
        &self,
        ticket: NodeTicket,
        request: RequestAnchoring,
    ) -> Res<()>;
    pub async fn anchorship(
        &self,
        host: [u8; 32],
        id: [u8; 16],
    ) -> Res<Option<Anchorship>>;
    pub async fn wait_anchored(&self, host: [u8; 32], id: [u8; 16]) -> Res<Anchorship>;
}

pub struct ExecutorDeps {
    pub blobs: Arc<BlobService>,
    pub dispatch: service_client_core_rs::transport::Client<DispatchProtocol>,
    pub core_cartridge: CartridgeId,
    pub net_platform: big_nodule_exec::egress::NetPlatform,
}

pub type HostedExecutor = (Arc<dyn NoduleExecutor>, service_utils_rs::StopToken);

pub struct IdentityKeyring<'a>(pub &'a SecretStore);
impl IdentityKeyring<'_> {
    pub async fn store(&self, identity_seed: &[u8; 32]) -> Res<()>;
    pub async fn load(&self, node_id: &str) -> Res<[u8; 32]>;
}

pub trait NodeComposition: Send {
    fn net_platform(&self) -> big_nodule_exec::egress::NetPlatform;
    async fn boot_blobs(&mut self) -> Res<BlobsBackend>;
    async fn executor(&mut self, deps: ExecutorDeps) -> Res<HostedExecutor>;
}

#[derive(Default)]
pub struct StopToken { /* private fields */ }
impl StopToken {
    pub async fn stop(mut self) -> Res<()>;
}

pub async fn delete_secrets(
    secrets: &SecretStore,
    identity_seed: &[u8; 32],
    sql: Option<&Database>,
) -> Res<usize>;
pub fn node_id(identity_seed: &[u8; 32]) -> String;
pub fn schema_groups() -> Vec<
    (&'static str, big_cabinet::SchemaRegistrationGroup<'static>),
>;
```

## big_node_core::anchoring

```rust
pub const ANSWER_WAIT: std::time::Duration = _;

pub fn now_ms() -> i64;
```

## big_node_core::core_cartridge

```rust
pub const VERSION: &str = "0.3.2";

pub fn id(publisher: &str) -> CartridgeId;
```

## big_node_core::peers

```rust
#[derive(Debug, Clone)]
pub struct DefaultMotherConfig {
    pub ticket: NodeTicket,
    pub auto_anchor: bool,
    pub connect_on_boot: bool,
}

#[derive(Debug, Clone)]
pub enum DialTarget {
    Node(NodeTicket),
    Individual { local: IndividualId, addr: iroh::EndpointAddr, card: ContactCard },
}
impl From<NodeTicket> for DialTarget;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Incoming,
    Outgoing,
}

pub type LivePairs = HashMap<
    (Identifier, Identifier),
    (Direction, big_hive::Connection),
>;

#[derive(Debug, Clone)]
pub struct NodeTicket {
    pub addr: iroh::EndpointAddr,
    pub card: ContactCard,
}
impl std::fmt::Display for NodeTicket;
impl std::str::FromStr for NodeTicket;

#[derive(Clone)]
pub struct Peers { /* private fields */ }
impl Peers {
    pub async fn discover_hosted_devices(
        &self,
        to: &NodeTicket,
        local: keyhive_core::principal::individual::id::IndividualId,
        wait: std::time::Duration,
    ) -> Res<Vec<keyhive_core::contact_card::ContactCard>>;
    pub async fn anchor_request(
        &self,
        to: NodeTicket,
        request: RequestAnchoring,
    ) -> Result<Reservation, service_utils_rs::ClientError<AnchoringError>>;
    pub async fn anchor_complete(
        &self,
        to: NodeTicket,
        id: [u8; 16],
        wait: std::time::Duration,
    ) -> Res<Outcome>;
    pub fn live_pairs(&self) -> tokio::sync::watch::Receiver<LivePairs>;
    pub fn addr(&self) -> iroh::EndpointAddr;
    pub fn online(&self) -> bool;
    pub async fn wait_online(&self);
    pub fn endpoint_id(&self) -> String;
    pub fn node_ticket(&self) -> NodeTicket;
    pub fn ticket(&self) -> String;
    pub fn subscribe(&self) -> broadcast::Receiver<PeersEvent>;
    pub async fn connect(&self, ticket: NodeTicket) -> Res<Identifier>;
    pub async fn connect_realm(
        &self,
        addr: iroh::EndpointAddr,
        local: IndividualId,
        card: ContactCard,
    ) -> Res<Identifier>;
    pub async fn introduce_realm(&self, card: ContactCard) -> Res<()>;
    pub async fn introduce(&self, card: ContactCard) -> Res<()>;
    pub async fn connected(&self) -> Res<Vec<Identifier>>;
    pub async fn wait_disconnected(&self, peer: &Identifier);
}

#[derive(Clone)]
pub struct PeersConfig {
    pub accept_anchoring: bool,
    pub loopback_only: bool,
    pub listen_port: Option<u16>,
    pub relays: Vec<iroh::RelayUrl>,
    pub default_mother: Option<DefaultMotherConfig>,
    pub dial: Vec<DialTarget>,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}
impl Default for PeersConfig;

#[derive(Debug, Clone)]
pub enum PeersEvent {
    Connected { peer: Identifier, direction: Direction },
    Disconnected { peer: Identifier, reason: String },
}

pub async fn endpoint_key(
    secrets: &secret_utils_rs::SecretStore,
    node_id: &str,
) -> Res<[u8; 32]>;
pub fn parse_relay_url(url: &str) -> Res<iroh::RelayUrl>;
pub fn parse_ticket(ticket: &str) -> Res<NodeTicket>;
```
