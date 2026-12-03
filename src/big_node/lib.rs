#![recursion_limit = "256"]
//! The native node: [`big_node_core`]'s services composed with what a process on a machine has,
//! a filesystem blob store, Unix-socket and TCP listeners, the wasmtime nodule executor and the
//! guest component its build script embeds. The browser composition is `big_node_web`.

mod listeners;

#[cfg(unix)]
pub use listeners::FdClients;
use listeners::Listener;
pub use listeners::Listeners;
pub use listeners::UnixClients;

use async_trait::async_trait;
use big_cabinet::SchemaRepo;
use big_cabinet_core::authority::Authorization;
use big_node_core::BlobsBackend;
use big_node_core::CoreNode;
use big_node_core::ExecutorDeps;
use big_node_core::HostedExecutor;
use big_node_core::NodeComposition;
use big_node_core::peers;
use secret_utils_rs::SecretStore;
use sqlite_rs::Database;
use sqlite_rs::SqliteRuntime;
use std::future::Future;
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use utils_rs::prelude::Res;

/// The micros nodule's component, built from `micros_nodule_guest` for `wasm32-wasip3` by this
/// crate's build script and embedded, so the core cartridge ships with the node and the GUI works
/// with no network (the registry is never asked for it).
const MICROS_COMPONENT: &[u8] =
    include_bytes!(concat!(env!("OUT_DIR"), "/micros_nodule_guest.wasm"));

/// What a node is configured with. Every storage resource in it is a binding the composition
/// root already opened (ADR 033 section 8): no service opens a path, so the node's place on disk,
/// in memory or in a shared pool is decided by whoever builds this value.
///
/// Two nodes may be handed the same `SqliteRuntime` (it is a pool of workers). `sql` is not
/// scoped (the hive's tables are in it), so each node needs a database of its own.
pub struct Config {
    /// The node identity seed, the node's one identity: the node id, its keyhive individual, its
    /// subduction signer and the issuer of its attribution certificates (the authority's node key) are
    /// this one key. The Iroh endpoint has a key of its own.  A database that holds another node key
    /// refuses to boot.
    pub identity_seed: [u8; 32],
    /// The hive's tuning. The node sets `actor_base` itself.
    pub hive: big_hive::Config,
    /// The node's own database: authority, blobs, cabinet, indexes, cartridges and nodules. One per
    /// node.
    pub sql: Database,
    pub schemas: Arc<SchemaRepo>,
    /// The node's secret store. Every entry a node keeps in it is named by the node's id
    /// ([`node_id`]), so several nodes on one machine share the platform keyring without sharing
    /// a key, and [`delete_secrets`] removes exactly one node's entries.
    pub secrets: Arc<SecretStore>,
    pub index_concurrency: NonZeroUsize,
    /// The blob store, opened by the composition root.
    pub blob_storage: big_blobs_native::NativeStorage,
    /// The database of the blob part store (what peers read of the node's inventories). Not `sql`: a
    /// part store's tables are named by its migrations, so the hive's database cannot hold a second
    /// one. One per node.
    pub blob_parts: Database,
    /// The attachments that serve the node's router. Empty is a complete node.
    pub listeners: Listeners,
    /// The network attachment: the Iroh endpoint and the peers service. `None` is a
    /// complete node that talks to no other node. The endpoint has a key of its own, kept in the
    /// node's secrets (see [`peers`]).
    pub peers: Option<peers::PeersConfig>,
    /// The dev takeover hook (`dev.allow_slot_takeover` in `node.json`, ADR 045 §5): whether the
    /// nodule service lets a dev build run as an installed cartridge, with its data and grants.
    /// Fixed at boot, so no nodule or runtime call can turn it on.
    pub allow_slot_takeover: bool,
    /// The machine-loopback switch (`net.allow_host_loopback` in `node.json`): whether a nodule
    /// that holds a `grant/net` for `host.daybook.internal:<port>` reaches that port on the
    /// machine's own loopback. A guest's own `127.0.0.1` and `localhost` never do. Fixed at
    /// boot, so no nodule or runtime call can turn it on.
    pub allow_host_loopback: bool,
    /// How long an upload nothing references keeps its bytes (`blobs.upload_hold_grace_secs` in
    /// `node.json`); `None` is [`big_blobs::service::DEFAULT_UPLOAD_HOLD_GRACE`].
    pub upload_hold_grace: Option<std::time::Duration>,
}

/// The storage bindings of "a node in a directory", for embedders that want exactly that. It is
/// the one place `big_node` opens locations, and it does so as a composition root would, handing
/// the results to the services through [`Config`]:
///
/// ```text
/// Config {
///     sql: bindings.sql,
///     blob_parts: bindings.blob_parts,
///     blob_storage: bindings.blobs,
///     ..
/// }
/// ```
pub struct Bindings {
    pub sql: Database,
    /// The database of the blob part store.
    pub blob_parts: Database,
    pub blobs: big_blobs_native::NativeStorage,
}

impl Bindings {
    /// Opens the node's databases and blob store under `directory`: `node.sqlite` (the hive's tables
    /// are in it), `blob-parts.sqlite` and `blobs/`.
    pub async fn in_directory(
        runtime: &SqliteRuntime,
        directory: &Path,
    ) -> Res<Self> {
        std::fs::create_dir_all(directory)?;
        Ok(Self {
            sql: runtime.database(directory.join("node.sqlite"), &[], "_sqlite_rs_migrations"),
            blob_parts: runtime.database(
                directory.join("blob-parts.sqlite"),
                &[],
                "_sqlite_rs_migrations",
            ),
            blobs: big_blobs_native::filesystem(directory.join("blobs")).await?,
        })
    }
}


/// A booted native node: the core's services and what the native composition attached to them.
pub struct BigNode {
    pub core: CoreNode,
    /// What the node listens on, as bound (a TCP port of `0` in the config is resolved here).
    pub listeners: Listeners,
    /// The Unix socket listener's connections, when it runs. A process that opened the node only
    /// to serve its own command drains them before it stops the node, so it never closes a
    /// client that is still connected.
    pub unix_clients: Option<UnixClients>,
    /// The descriptor socket's connections, when the node serves the native import transport.
    #[cfg(unix)]
    pub fd_clients: Option<FdClients>,
}

/// What stops a native node: its listeners first (nothing is served from a node that is coming
/// down), then the core's services in the reverse of their construction.
#[must_use]
pub struct StopToken {
    listeners: Vec<Listener>,
    core: big_node_core::StopToken,
}

impl StopToken {
    pub async fn stop(mut self) -> Res<()> {
        let mut failure: Option<utils_rs::prelude::eyre::Report> = None;
        while let Some(listener) = self.listeners.pop() {
            if let Err(error) = listener.stop().await {
                failure = Some(match failure {
                    Some(previous) => {
                        previous.wrap_err(format!("additional shutdown failure: {error:#}"))
                    }
                    None => error,
                });
            }
        }
        if let Err(error) = self.core.stop().await {
            failure = Some(match failure {
                Some(previous) => {
                    previous.wrap_err(format!("additional shutdown failure: {error:#}"))
                }
                None => error,
            });
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

type Host = Box<
    dyn FnOnce(ExecutorDeps, Arc<big_blobs_native::WorkingMounts>) -> Pin<Box<dyn Future<Output = Res<HostedExecutor>> + Send>>
        + Send,
>;

/// The native node's answers to [`NodeComposition`]: the filesystem blob store the config opened,
/// and the executor `host` builds.
struct NativeComposition {
    storage: Option<big_blobs::Storage>,
    /// The mounts beside the store, which the executor's workloads read blobs from.
    mounts: Arc<big_blobs_native::WorkingMounts>,
    parts: Option<Database>,
    upload_hold_grace: Option<std::time::Duration>,
    host: Option<Host>,
}

#[async_trait]
impl NodeComposition for NativeComposition {
    async fn boot_blobs(&mut self, node_sql: &Database) -> Res<BlobsBackend> {
        Ok(BlobsBackend {
            storage: self.storage.take().expect("blobs boot once"),
            sql: node_sql.clone(),
            parts: self.parts.take().expect("blobs boot once"),
            upload_hold_grace: self.upload_hold_grace,
        })
    }

    async fn executor(&mut self, deps: ExecutorDeps) -> Res<HostedExecutor> {
        (self.host.take().expect("the executor is built once"))(deps, Arc::clone(&self.mounts)).await
    }
}

impl BigNode {
    /// Boots a production node: its nodules' handlers are Wasm components.
    pub async fn boot(config: Config) -> Res<(Self, StopToken)> {
        let allow_host_loopback = config.allow_host_loopback;
        Self::boot_with(config, move |deps, mounts| async move {
            let (wasm, stop) =
                big_nodule_wasm::boot(deps.blobs, mounts, deps.dispatch, allow_host_loopback)
                    .await?;
            Ok((wasm as Arc<dyn big_nodule_exec::executor::NoduleExecutor>, stop))
        })
        .await
    }

    /// Boots a node whose nodules' handlers are hosted by the executor `host` builds. The
    /// executor goes through the same install, enable and grant flow as the wasm one; this is
    /// the seam a test harness supplies its own through. `host` runs once the services the
    /// executor calls exist (and gets the mounts beside the blob store), and the stop token it
    /// returns is stopped between the nodule service that calls it and the services it calls.
    pub async fn boot_with<H, Hosting>(config: Config, host: H) -> Res<(Self, StopToken)>
    where
        H: FnOnce(ExecutorDeps, Arc<big_blobs_native::WorkingMounts>) -> Hosting + Send + 'static,
        Hosting: Future<Output = Res<HostedExecutor>> + Send + 'static,
    {
        let composition = NativeComposition {
            storage: Some(config.blob_storage.storage),
            mounts: config.blob_storage.mounts,
            parts: Some(config.blob_parts),
            upload_hold_grace: config.upload_hold_grace,
            host: Some(Box::new(move |deps, mounts| Box::pin(host(deps, mounts)))),
        };
        let (core, core_stop) = CoreNode::boot(
            big_node_core::Config {
                identity_seed: config.identity_seed,
                hive: config.hive,
                sql: config.sql,
                schemas: config.schemas,
                secrets: config.secrets,
                index_concurrency: config.index_concurrency,
                peers: config.peers,
                allow_slot_takeover: config.allow_slot_takeover,
                core_component: Arc::from(MICROS_COMPONENT),
            },
            composition,
        )
        .await?;
        let mut stop = StopToken {
            listeners: Vec::new(),
            core: core_stop,
        };
        // The listeners come last in boot, so they stop first. Each is pushed as soon as it
        // runs, so one failing to bind still stops the earlier ones and the core.
        match attach_listeners(&core, config.listeners, &mut stop.listeners).await {
            Ok((listeners, unix_clients, fd_clients)) => Ok((
                Self {
                    core,
                    listeners,
                    unix_clients,
                    #[cfg(unix)]
                    fd_clients,
                },
                stop,
            )),
            Err(error) => {
                // The core stops only once nothing holds its services: the hive panics naming
                // the references left otherwise.
                drop(core);
                match stop.stop().await {
                    Ok(()) => Err(error),
                    Err(shutdown) => {
                        Err(error.wrap_err(format!("boot cleanup failed: {shutdown:#}")))
                    }
                }
            }
        }
    }
}

/// Starts the listeners the config asks for and returns what they bound. They come last in boot,
/// so they stop first: nothing is served from a node that is coming down. Each is pushed as soon
/// as it runs, so a later one failing to bind still stops the earlier ones.
async fn attach_listeners(
    node: &CoreNode,
    requested: Listeners,
    stop: &mut Vec<Listener>,
) -> Res<(Listeners, Option<UnixClients>, Option<FdClients>)> {
    let mut bound = Listeners::default();
    let mut clients = None;
    #[cfg(unix)]
    let mut fd_clients = None;
    if let Some(path) = requested.unix_socket {
        let (listener, connections) = Listener::unix(
            &path,
            node.dispatch.client.clone(),
            Authorization::identity(node.authority.root),
        )
        .await?;
        stop.push(listener);
        bound.unix_socket = Some(path.clone());
        clients = Some(connections);
        #[cfg(unix)]
        {
            let stem = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or("node");
            let fd_path = path.with_file_name(format!("{stem}.fd.sock"));
            let (listener, connections) = Listener::fd(
                &fd_path,
                node.dispatch.client.clone(),
                Authorization::identity(node.authority.root),
            )
            .await?;
            stop.push(listener);
            bound.fd_socket = Some(fd_path);
            fd_clients = Some(connections);
        }
    }
    if let Some(address) = requested.tcp {
        let (listener, address) = Listener::tcp(address, node.dispatch.client.clone()).await?;
        stop.push(listener);
        bound.tcp = Some(address);
    }
    Ok((bound, clients, fd_clients))
}


#[cfg(test)]
use big_cabinet_core::authority::Rights;
#[cfg(test)]
use service_utils_rs::RequestContext;

#[cfg(test)]
mod e2e;
