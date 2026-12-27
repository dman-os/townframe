#![recursion_limit = "256"]

//! The node-holding half of a Clay host's composition root (Clay on the node, sections 1 to 5).
//!
//! Native hosts with no second process (or serving the node socket) hold an in-process `big_node`
//! via [`NodeComposition`], while client-side or browser hosts connect to an operator XRPC port
//! and a guest-origin XRPC port via [`RemoteComposition`]. Both drive one portable
//! [`cartridge::CartridgeCatalog`] that loads enabled cartridge micros, follows
//! `micros.awaitHandles`, refines missing authority, grants newly created drawers at `Admin`, and
//! injects live `drawers` and `docs` handles on each micro's [`MicroEgress`].

use big_cabinet_core::authority::CapId;
use big_cartridges_core::Revision;
use clay_guest_session::egress::DispatchEgress;
use service_client_core_rs::transport::Client;
use service_client_core_rs::transport::RemoteXrpc;
use service_client_core_rs::transport::Transport;
use service_core_rs::HttpMetadata;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use utils_rs::prelude::Res;

#[cfg(not(target_arch = "wasm32"))]
use big_blobs_core::BlobsProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_blobs_core::BlobsScope;
#[cfg(not(target_arch = "wasm32"))]
use big_blobs_core::MintBlobsCapability;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::AuthorityProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::Authorization;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::OpenActor;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::OpenedActor;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::authority::Rights;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::doc::DocScope;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::doc::DocsProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::doc::DrawerReach;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::doc::MintDocCapability;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::drawer::DrawerAccess;
#[cfg(not(target_arch = "wasm32"))]
use big_cabinet_core::drawer::DrawerId;
#[cfg(not(target_arch = "wasm32"))]
use big_cartridges_core::protocol::CartridgesProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_dispatch_core::DispatchProtocol;
#[cfg(not(target_arch = "wasm32"))]
use big_dispatch_core::DispatchScope;
#[cfg(not(target_arch = "wasm32"))]
use big_nodule_core::protocol::NodulesProtocol;
#[cfg(not(target_arch = "wasm32"))]
use day_node::Booted;
#[cfg(not(target_arch = "wasm32"))]
use day_node::LockRole;
#[cfg(not(target_arch = "wasm32"))]
use day_node::NodeDir;
#[cfg(not(target_arch = "wasm32"))]
use day_node::NodeSettings;
#[cfg(not(target_arch = "wasm32"))]
use futures::StreamExt;
#[cfg(not(target_arch = "wasm32"))]
use method_core::ByteBody;
#[cfg(not(target_arch = "wasm32"))]
use service_client_core_rs::xrpc::HttpTransport;
#[cfg(not(target_arch = "wasm32"))]
use service_client_core_rs::xrpc::HttpTransportError;
#[cfg(not(target_arch = "wasm32"))]
use service_client_core_rs::xrpc::XrpcBody;
#[cfg(not(target_arch = "wasm32"))]
use service_client_core_rs::xrpc::XrpcRequest;
#[cfg(not(target_arch = "wasm32"))]
use service_client_core_rs::xrpc::XrpcResponse;
#[cfg(not(target_arch = "wasm32"))]
use service_utils_rs::RequestContext;
#[cfg(not(target_arch = "wasm32"))]
use std::collections::BTreeSet;
#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;
#[cfg(not(target_arch = "wasm32"))]
use std::path::PathBuf;
#[cfg(not(target_arch = "wasm32"))]
use tower::ServiceExt;
#[cfg(not(target_arch = "wasm32"))]
use utils_rs::prelude::ERROR_TOKIO;
#[cfg(not(target_arch = "wasm32"))]
use utils_rs::prelude::WrapErr;
#[cfg(not(target_arch = "wasm32"))]
use utils_rs::prelude::default;
#[cfg(not(target_arch = "wasm32"))]
use utils_rs::prelude::ferr;

mod cartridge;
use cartridge::CartridgeCatalog;
pub use cartridge::CartridgeMicro;
use cartridge::CompositionAuthority;
use cartridge::MicrosTransport;
use cartridge::OperatorControl;

mod egress;
use egress::GuestTransport;
pub use egress::MicroEgress;

mod operator;
pub use operator::CartridgeAccess;
pub use operator::Operator;

#[cfg(all(not(target_arch = "wasm32"), any(test, feature = "test-support")))]
pub mod test_support;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

/// What the composition holds for one installed micro.
struct Installed {
    egress: Arc<MicroEgress>,
    /// The install's configuration datum with `docCap` added: `(tag, key, value)`. Only an
    /// interim install has one.
    #[cfg(not(target_arch = "wasm32"))]
    config: Option<(String, String, serde_json::Value)>,
    state: Arc<MintedState>,
    /// The pinned revision of the cartridge a cartridge micro was loaded from; `None` for an
    /// interim install.
    revision: Option<Revision>,
}

/// What a micro's handles are, as the host reads them synchronously. A cartridge micro's are the
/// node's, bound by [`cartridge::HandlesFollower`]; an interim install's are minted once by the
/// composition.
struct MintedState {
    doc_capability: Mutex<Option<CapId>>,
    generation: tokio::sync::watch::Sender<u64>,
}

impl MintedState {
    fn new(doc_capability: Option<CapId>) -> Self {
        Self {
            doc_capability: Mutex::new(doc_capability),
            generation: tokio::sync::watch::channel(0).0,
        }
    }
}

/// A portable client-side composition over an operator XRPC transport and a guest-origin XRPC
/// transport (such as the two `MessagePort`s a browser page connects to `big_node_web`).
pub struct RemoteComposition {
    installed: BTreeMap<String, Installed>,
    catalog: CartridgeCatalog,
    operator: Operator,
}

impl RemoteComposition {
    pub fn open(operator: impl RemoteXrpc + 'static, guests: impl RemoteXrpc + 'static) -> Self {
        let operator: Arc<dyn RemoteXrpc> = Arc::new(operator);
        let guests: Arc<dyn RemoteXrpc> = Arc::new(guests);
        let cartridges = Client::new(Transport::Remote(Arc::clone(&operator)));
        let nodules = Client::new(Transport::Remote(Arc::clone(&operator)));
        let blobs = Client::new(Transport::Remote(Arc::clone(&operator)));
        let metadata = HttpMetadata::default();
        let authority = Arc::new(CompositionAuthority::new(nodules.clone(), metadata.clone()));
        let control = OperatorControl {
            cartridges,
            nodules,
            blobs,
            metadata,
            micros: MicrosTransport::Remote(Arc::clone(&operator)),
            guests: GuestTransport::Remote(guests),
            authority,
        };
        let operator = Operator::over(operator);
        Self {
            installed: BTreeMap::new(),
            catalog: CartridgeCatalog::start(control),
            operator,
        }
    }

    /// The operator of the node this composition is connected to: the host's own hand on it,
    /// never a guest's.
    pub fn operator(&self) -> Operator {
        self.operator.clone()
    }

    pub async fn sync_cartridge_micros(&mut self) -> Res<Vec<Res<CartridgeMicro>>> {
        self.catalog.sync(&mut self.installed).await
    }

    pub fn egress(&self, micro: &str) -> Option<Arc<dyn DispatchEgress>> {
        self.installed
            .get(micro)
            .map(|installed| Arc::clone(&installed.egress) as Arc<dyn DispatchEgress>)
    }

    pub fn doc_capability(&self, micro: &str) -> Option<CapId> {
        *self
            .installed
            .get(micro)?
            .state
            .doc_capability
            .lock()
            .expect("doc capability lock")
    }

    pub fn handles_changed(&self, micro: &str) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.installed.get(micro)?.state.generation.subscribe())
    }

    pub async fn stop(self) {
        let Self {
            installed,
            catalog,
            operator,
        } = self;
        catalog.stop().await;
        drop((installed, operator));
    }
}

/// One micro the composition installs, and what node access it is granted.
///
/// INTERIM, for micros that are in no cartridge only. A micro a cartridge contributes is minted
/// by the node's `micros` nodule ([`NodeComposition::sync_cartridge_micros`]), and this table
/// never applies to it.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct MicroInstall {
    pub micro: String,
    pub methods: BTreeSet<String>,
    pub drawers: Vec<(DrawerId, DrawerAccess)>,
    pub config: Option<InstallConfig>,
}

/// A micro's configuration datum as its install table states it. INTERIM, like [`MicroInstall`].
#[cfg(not(target_arch = "wasm32"))]
#[derive(Debug, Clone)]
pub struct InstallConfig {
    pub tag: String,
    pub key: String,
    pub value: serde_json::Map<String, serde_json::Value>,
    pub blob_drawers: Option<Vec<DrawerId>>,
}

#[cfg(not(target_arch = "wasm32"))]
pub struct NodeConfig {
    pub root: PathBuf,
    pub bootstrap: Vec<String>,
    pub schemas: Arc<big_cabinet::SchemaRepo>,
    pub installs: Vec<MicroInstall>,
    pub serve: bool,
}

/// A booted node and the micros installed on it.
#[cfg(not(target_arch = "wasm32"))]
pub struct NodeComposition {
    /// Declared first, dropped last: the node's tasks run on it. See [`Self::stop`].
    runtime: tokio::runtime::Runtime,
    installed: BTreeMap<String, Installed>,
    booted: Booted,
    minting: Minting,
    catalog: CartridgeCatalog,
}

#[cfg(not(target_arch = "wasm32"))]
impl NodeComposition {
    /// Boots the node in `config.root` and installs every micro in `config.installs`.
    pub async fn boot(config: NodeConfig) -> Res<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("clay-node")
            .enable_all()
            .build()?;
        let booted = runtime
            .spawn(async move {
                let NodeConfig {
                    root,
                    bootstrap,
                    schemas,
                    installs,
                    serve,
                } = config;
                let dir = NodeDir::new(root);
                prepare_settings(&dir, &bootstrap).await?;
                let lock = match serve {
                    true => dir.try_lock(LockRole::Serve)?,
                    false => dir.try_lock_unserved(LockRole::Serve)?,
                };
                let lock = lock.map_err(|held| {
                    ferr!(
                        "the node at {} is held by {held}; attaching to a running node is not implemented yet, so stop that process first",
                        dir.root().display()
                    )
                })?;
                let booted = Booted::boot(&dir, lock, LockRole::Serve, schemas).await?;
                let minting = Minting::of(booted.node());
                let catalog = CartridgeCatalog::start(minting.operator_control());
                match install_all(&minting, installs).await {
                    Ok(installed) => Ok((booted, installed, minting, catalog)),
                    Err(error) => {
                        catalog.stop().await;
                        match booted.stop().await {
                            Ok(()) => Err(error),
                            Err(stop) => Err(error
                                .wrap_err(format!("stopping the node also failed: {stop:#}"))),
                        }
                    }
                }
            })
            .await
            .expect(ERROR_TOKIO);
        match booted {
            Ok((booted, installed, minting, catalog)) => Ok(Self {
                runtime,
                installed,
                booted,
                minting,
                catalog,
            }),
            Err(error) => {
                runtime.shutdown_background();
                Err(error)
            }
        }
    }

    pub fn node(&self) -> &big_node::BigNode {
        self.booted.node()
    }

    pub async fn sync_cartridge_micros(&mut self) -> Res<Vec<Res<CartridgeMicro>>> {
        self.catalog.sync(&mut self.installed).await
    }

    pub fn egress(&self, micro: &str) -> Option<Arc<dyn DispatchEgress>> {
        self.installed
            .get(micro)
            .map(|installed| Arc::clone(&installed.egress) as Arc<dyn DispatchEgress>)
    }

    pub fn doc_capability(&self, micro: &str) -> Option<CapId> {
        *self
            .installed
            .get(micro)?
            .state
            .doc_capability
            .lock()
            .expect("doc capability lock")
    }

    pub fn handles_changed(&self, micro: &str) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.installed.get(micro)?.state.generation.subscribe())
    }

    pub fn config_datum(&self, micro: &str) -> Option<&(String, String, serde_json::Value)> {
        self.installed.get(micro)?.config.as_ref()
    }

    pub async fn install_micro(&mut self, install: MicroInstall) -> Res<()> {
        let micro = install.micro.clone();
        let installed = install_one(&self.minting, install).await?;
        self.installed.insert(micro, installed);
        Ok(())
    }

    /// The operator of the node this composition holds: the host's own hand on it, never a
    /// guest's.
    pub fn operator(&self) -> Operator {
        Operator::over(Arc::new(self.operator_transport()))
    }

    pub fn operator_transport(&self) -> OperatorTransport {
        let node = &self.booted.node().core;
        OperatorTransport {
            router: big_dispatch::xrpc_router(
                node.dispatch.client.clone(),
                big_dispatch::Anonymous::Acts(Authorization::identity(node.authority.root)),
                big_dispatch::Edge::Embedded,
            )
            .into_router(),
        }
    }

    pub fn address(&self) -> String {
        self.booted
            .node()
            .core
            .peers
            .as_ref()
            .expect("the composition attaches the peers service")
            .ticket()
    }

    pub async fn stop(self) -> Res<()> {
        let Self {
            runtime,
            installed,
            booted,
            minting,
            catalog,
        } = self;
        catalog.stop().await;
        drop((installed, minting));
        let stopped = runtime.spawn(booted.stop()).await.expect(ERROR_TOKIO);
        runtime.shutdown_background();
        stopped
    }
}

/// The node's own XRPC router, served in process as the node's operator.
#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct OperatorTransport {
    router: axum::Router,
}

#[cfg(not(target_arch = "wasm32"))]
const MAX_ANSWER_OCTETS: usize = 16 * 1024 * 1024;

#[cfg(not(target_arch = "wasm32"))]
impl HttpTransport for OperatorTransport {
    async fn send(&self, request: XrpcRequest) -> Result<XrpcResponse, HttpTransportError> {
        let failed = |error: &dyn std::fmt::Display| HttpTransportError {
            message: error.to_string(),
        };
        let mut builder = http::Request::builder()
            .method(request.method)
            .uri(format!("/{}", request.path.trim_start_matches('/')));
        *builder
            .headers_mut()
            .expect("a builder with a valid method and URI has headers") = request.headers;
        let body = match request.body {
            XrpcBody::Json(bytes) => axum::body::Body::from(bytes),
            XrpcBody::Bytes(stream) => axum::body::Body::from_stream(stream),
        };
        let response = self
            .router
            .clone()
            .oneshot(builder.body(body).map_err(|error| failed(&error))?)
            .await
            .unwrap_or_else(|never| match never {});
        let (parts, body) = response.into_parts();
        let content_type = parts
            .headers
            .get(http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let is_json = content_type
            .as_deref()
            .is_some_and(method_core::is_json_content_type);
        let body = if is_json {
            XrpcBody::json(
                axum::body::to_bytes(body, MAX_ANSWER_OCTETS)
                    .await
                    .map_err(|error| failed(&error))?,
            )
        } else {
            let mut stream = ByteBody::new(
                body.into_data_stream()
                    .map(|chunk| chunk.map_err(std::io::Error::other)),
            );
            if let Some(mime) = content_type {
                stream = stream.with_mime(mime);
            }
            if let Some(length) = parts
                .headers
                .get(http::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse().ok())
            {
                stream = stream.with_length(length);
            }
            XrpcBody::Bytes(stream)
        };
        Ok(XrpcResponse {
            status: parts.status,
            headers: parts.headers,
            body,
        })
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl RemoteXrpc for OperatorTransport {
    fn send(
        &self,
        request: XrpcRequest,
    ) -> futures::future::BoxFuture<'_, Result<XrpcResponse, HttpTransportError>> {
        Box::pin(HttpTransport::send(self, request))
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn prepare_settings(dir: &NodeDir, bootstrap: &[String]) -> Res<()> {
    if !NodeSettings::exists(dir.root()) {
        dir.init().await?;
    }
    dir.update_settings(|settings| {
        let peers = settings.peers.get_or_insert_with(default);
        for ticket in bootstrap {
            peers.add_bootstrap(ticket)?;
        }
        Ok(())
    })
    .await
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
struct Minting {
    authority: Client<AuthorityProtocol>,
    root: CapId,
    dispatch: Client<DispatchProtocol>,
    docs: Client<DocsProtocol>,
    blobs: Client<BlobsProtocol>,
    nodules: Client<NodulesProtocol>,
    cartridges: Client<CartridgesProtocol>,
}

#[cfg(not(target_arch = "wasm32"))]
impl Minting {
    fn of(node: &big_node::BigNode) -> Self {
        let node = &node.core;
        Self {
            authority: node.authority.client.clone(),
            root: node.authority.root,
            dispatch: node.dispatch.client.clone(),
            docs: node.docs.client.clone(),
            blobs: node.blobs.client.clone(),
            nodules: node.nodules.client.clone(),
            cartridges: node.cartridges.client.clone(),
        }
    }

    fn operator(&self) -> Authorization {
        Authorization::identity(self.root)
    }

    fn operator_control(&self) -> OperatorControl {
        let metadata = self.operator().metadata();
        let authority = Arc::new(CompositionAuthority::new(
            self.nodules.clone(),
            metadata.clone(),
        ));
        OperatorControl {
            cartridges: self.cartridges.clone(),
            nodules: self.nodules.clone(),
            blobs: self.blobs.clone(),
            metadata: metadata.clone(),
            micros: MicrosTransport::InProcess {
                dispatch: self.dispatch.clone(),
                metadata,
            },
            guests: GuestTransport::InProcess(self.dispatch.clone()),
            authority,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
async fn install_all(
    minting: &Minting,
    installs: Vec<MicroInstall>,
) -> Res<BTreeMap<String, Installed>> {
    let mut installed = BTreeMap::new();
    for install in installs {
        let micro = install.micro.clone();
        installed.insert(micro, install_one(minting, install).await?);
    }
    Ok(installed)
}

#[cfg(not(target_arch = "wasm32"))]
async fn install_one(minting: &Minting, install: MicroInstall) -> Res<Installed> {
    let MicroInstall {
        micro,
        methods,
        drawers,
        config,
    } = install;
    let actor = open_micro_actor(minting, &micro).await?;
    let egress = MicroEgress::install(
        minting.dispatch.clone(),
        minting.operator(),
        &actor,
        DispatchScope {
            operations: methods,
            ..DispatchScope::default()
        },
    )
    .await
    .wrap_err_with(|| format!("minting the capability of micro {micro}"))?;
    let granted_drawers: Vec<DrawerId> = drawers.iter().map(|(drawer, _)| drawer.clone()).collect();
    let doc_capability = if drawers.is_empty() {
        None
    } else {
        let scope = DocScope {
            drawers: drawers
                .into_iter()
                .map(|(drawer, access)| (drawer, DrawerReach::all_kinds(access)))
                .collect(),
            ..DocScope::default()
        };
        Some(mint_docs(minting, &actor, scope).await?)
    };
    egress.set_doc_capability(doc_capability);
    let blob_capability = match config
        .as_ref()
        .and_then(|config| config.blob_drawers.as_ref())
    {
        Some(blob_drawers) => {
            for drawer in blob_drawers {
                assert!(
                    granted_drawers.contains(drawer),
                    "micro {micro}'s blob drawer {drawer} is not among its granted drawers"
                );
            }
            let scope = BlobsScope {
                drawers: blob_drawers
                    .iter()
                    .map(|drawer| (drawer.clone(), DrawerAccess::Read))
                    .collect(),
                ..BlobsScope::default()
            };
            Some(
                minting
                    .blobs
                    .call_with(
                        RequestContext::root(),
                        minting.operator().metadata(),
                        MintBlobsCapability {
                            capability: None,
                            scope,
                            rights: Rights::USE,
                            subject: Some(actor.actor.actor_id),
                        },
                    )
                    .await
                    .wrap_err_with(|| format!("minting the blobs capability of micro {micro}"))?
                    .capability_id,
            )
        }
        None => None,
    };
    let config = config.map(
        |InstallConfig {
             tag,
             key,
             mut value,
             blob_drawers: _,
         }| {
            if let Some(capability) = doc_capability {
                value.insert(
                    "docCap".to_owned(),
                    serde_json::to_value(capability).expect("a capability id is JSON"),
                );
            }
            if let Some(capability) = blob_capability {
                value.insert(
                    "blobCap".to_owned(),
                    serde_json::to_value(capability).expect("a capability id is JSON"),
                );
            }
            (tag, key, serde_json::Value::Object(value))
        },
    );
    Ok(Installed {
        egress: Arc::new(egress),
        config,
        state: Arc::new(MintedState::new(doc_capability)),
        revision: None,
    })
}

#[cfg(not(target_arch = "wasm32"))]
async fn open_micro_actor(minting: &Minting, micro: &str) -> Res<OpenedActor> {
    let open = |parent, path: String, rights| {
        minting.authority.call(
            RequestContext::root(),
            OpenActor {
                parent,
                path,
                rights,
            },
        )
    };
    let micros = open(minting.root, "micros".into(), Rights::all())
        .await
        .wrap_err("opening the micros subsystem actor")?;
    open(
        micros.capability,
        format!("micros/{}", actor_segment(micro)),
        Rights::USE,
    )
    .await
    .wrap_err_with(|| format!("opening the actor of micro {micro}"))
}

#[cfg(not(target_arch = "wasm32"))]
async fn mint_docs(minting: &Minting, actor: &OpenedActor, scope: DocScope) -> Res<CapId> {
    Ok(minting
        .docs
        .call_with(
            RequestContext::root(),
            minting.operator().metadata(),
            MintDocCapability {
                capability: None,
                scope,
                rights: Rights::USE,
                subject: Some(actor.actor.actor_id),
            },
        )
        .await
        .wrap_err("minting a document capability")?
        .capability_id)
}

#[cfg(not(target_arch = "wasm32"))]
fn actor_segment(micro: &str) -> String {
    let (_, name) = micro
        .split_once('/')
        .unwrap_or_else(|| panic!("micro id {micro:?} is not `<did>/<name>`"));
    let digest = blake3::hash(micro.as_bytes()).to_hex();
    format!("{name}-{}", &digest.as_str()[..32])
}

#[cfg(not(target_arch = "wasm32"))]
pub fn read_tickets(path: &Path) -> Res<Vec<String>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error).wrap_err_with(|| format!("reading {}", path.display()));
        }
    };
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect())
}
