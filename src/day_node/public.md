# Public API of `day_node`

Written by `cargo x guardrails api --package day_node --bless`.

External crates in signatures: `reqwest`.

## day_node

```rust
pub const CONNECT_DEADLINE: std::time::Duration = _;

pub struct Attached {
    pub http: reqwest::Client,
    pub role: Option<LockRole>,
    pub fd_socket: PathBuf,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobSettings {
    pub upload_hold_grace_secs: Option<u64>,
}

pub struct Booted { /* private fields */ }
impl Booted {
    pub async fn boot(
        dir: &NodeDir,
        mut lock: NodeLock,
        role: LockRole,
        schemas: Arc<big_cabinet::SchemaRepo>,
    ) -> Res<Self>;
    pub fn node(&self) -> &BigNode;
    pub async fn stop(self) -> Res<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DefaultMotherSettings {
    pub ticket: String,
    pub auto_anchor: bool,
    pub connect_on_boot: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DevSettings {
    pub allow_slot_takeover: bool,
}

pub struct HeldNode {
    pub node: BigNode,
    /* private fields */
}
impl HeldNode {
    pub async fn boot(
        root: &Path,
        settings: &NodeSettings,
        listeners: Listeners,
        attach_peers: bool,
        schemas: Arc<big_cabinet::SchemaRepo>,
    ) -> Res<Self>;
    pub async fn stop(self) -> Res<()>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenSettings {
    pub tcp: Option<std::net::SocketAddr>,
}

#[derive(Debug, Clone)]
pub struct LockHeld {
    pub pid: Option<u32>,
    pub socket: Option<PathBuf>,
    pub role: Option<LockRole>,
}
impl std::fmt::Display for LockHeld;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockRole {
    Serve,
    Command,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NetSettings {
    pub allow_host_loopback: bool,
}

#[derive(Debug, Clone)]
pub struct NodeDir { /* private fields */ }
impl NodeDir {
    pub fn default_root() -> Res<PathBuf>;
    pub fn new(root: PathBuf) -> Self;
    pub fn with_socket_dir(root: PathBuf, socket_dir: PathBuf) -> Self;
    pub async fn delete_secrets(&self, secrets: &SecretStore) -> Res<usize>;
    pub fn root(&self) -> &Path;
    pub fn run_dir(&self) -> PathBuf;
    pub fn socket_path(&self) -> Res<PathBuf>;
    #[cfg(unix)]
    pub fn fd_socket_path(&self) -> Res<PathBuf>;
    pub fn log_path(&self) -> PathBuf;
    pub fn is_initialized(&self) -> bool;
    pub async fn init(&self) -> Res<NodeSettings>;
    pub async fn migrate(&self, lock: &NodeLock) -> Res<()>;
    #[cfg(target_os = "linux")]
    pub async fn pin_credentials(
        &self,
        backend: secret_utils_rs::LinuxBackend,
    ) -> Res<()>;
    pub fn settings(&self) -> Res<NodeSettings>;
    pub async fn update_settings<T>(
        &self,
        change: impl FnOnce(&mut NodeSettings) -> Res<T>,
    ) -> Res<T>;
    pub fn ensure_run_dir(&self) -> Res<()>;
    pub async fn probe_socket(&self) -> Res<SocketState>;
    pub fn try_lock(&self, role: LockRole) -> Res<Result<NodeLock, LockHeld>>;
    pub fn try_lock_unserved(&self, role: LockRole) -> Res<Result<NodeLock, LockHeld>>;
    pub fn wait_for_lock_release(&self) -> Res<()>;
    pub fn wait_until_serving(&self) -> Res<()>;
    pub async fn find_or_hold(
        &self,
        role: LockRole,
        schemas: Arc<big_cabinet::SchemaRepo>,
        deadline: std::time::Duration,
    ) -> Res<Reached>;
}

#[derive(Debug)]
pub struct NodeLock { /* private fields */ }
impl NodeLock {
    pub fn serving(&mut self) -> Res<()>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeSettings {
    pub peers: Option<PeerSettings>,
    pub relay: bool,
    pub dev: DevSettings,
    pub net: NetSettings,
    pub blobs: BlobSettings,
    pub listen: ListenSettings,
    /* private fields */
}
impl NodeSettings {
    pub fn exists(root: &Path) -> bool;
    pub async fn create(root: &Path) -> Res<Self>;
    #[cfg(target_os = "linux")]
    pub fn backend(&self) -> Res<LinuxBackend>;
    pub async fn migrate(root: &Path, _lock: &NodeLock) -> Res<()>;
    pub fn load(root: &Path) -> Res<Self>;
    pub async fn seed(&self, secrets: &SecretStore) -> Res<[u8; 32]>;
    pub fn node_id(&self) -> String;
    pub fn via_keys(&self) -> Res<Vec<big_cabinet_core::dmeta::MultibaseKey>>;
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PeerSettings {
    pub bootstrap: Vec<String>,
    pub loopback_only: bool,
    pub listen_port: Option<u16>,
    pub relays: Vec<String>,
    pub accept_anchoring: bool,
    pub default_mother: Option<DefaultMotherSettings>,
}
impl PeerSettings {
    pub fn add_bootstrap(&mut self, ticket: &str) -> Res<bool>;
    pub fn add_relay(&mut self, url: &str) -> Res<bool>;
    pub fn peers_config(&self) -> Res<big_node_core::peers::PeersConfig>;
}

pub enum Reached {
    Held { booted: Box<Booted>, found: SocketState },
    Attached(Attached),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum SocketState {
    Live,
    Stale,
    Absent,
}
```
