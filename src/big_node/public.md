# Public API of `big_node`

Written by `cargo x guardrails api --package big_node --bless`.

External crates in signatures: none.

## big_node

```rust
pub struct BigNode {
    pub core: CoreNode,
    pub listeners: Listeners,
    pub unix_clients: Option<UnixClients>,
    #[cfg(unix)]
    pub fd_clients: Option<FdClients>,
}
impl BigNode {
    pub async fn boot(config: Config) -> Res<(Self, StopToken)>;
    pub async fn boot_with<H, Hosting>(config: Config, host: H) -> Res<(Self, StopToken)>
    where
        H: FnOnce(ExecutorDeps, Arc<big_blobs_native::WorkingMounts>) -> Hosting + Send
            + 'static,
        Hosting: Future<Output = Res<HostedExecutor>> + Send + 'static;
}

pub struct Bindings {
    pub sql: Database,
    pub blobs: big_blobs_native::NativeStorage,
}
impl Bindings {
    pub async fn in_directory(runtime: &SqliteRuntime, directory: &Path) -> Res<Self>;
}

pub struct Config {
    pub identity_seed: [u8; 32],
    pub hive: big_hive::Config,
    pub sql: Database,
    pub schemas: Arc<SchemaRepo>,
    pub secrets: Arc<SecretStore>,
    pub index_concurrency: NonZeroUsize,
    pub blob_storage: big_blobs_native::NativeStorage,
    pub listeners: Listeners,
    pub peers: Option<peers::PeersConfig>,
    pub allow_slot_takeover: bool,
    pub allow_host_loopback: bool,
    pub upload_hold_grace: Option<std::time::Duration>,
}

#[cfg(unix)]
pub struct FdClients { /* private fields */ }
#[cfg(unix)]
impl FdClients {
    pub async fn close_listener(&self) -> Res<()>;
    pub async fn wait_until_idle(&self) -> Res<()>;
    pub async fn drain(&self) -> Res<()>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listeners {
    pub unix_socket: Option<PathBuf>,
    #[cfg(unix)]
    pub fd_socket: Option<PathBuf>,
    pub tcp: Option<SocketAddr>,
}

pub struct StopToken { /* private fields */ }
impl StopToken {
    pub async fn stop(mut self) -> Res<()>;
}

pub struct UnixClients { /* private fields */ }
impl UnixClients {
    pub async fn close_listener(&self) -> Res<()>;
    pub async fn wait_until_idle(&self) -> Res<()>;
    pub async fn drain(&self) -> Res<()>;
}
```
