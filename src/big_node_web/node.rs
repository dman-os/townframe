//! The browser node: [`big_node_core`] booted in a dedicated worker over what a browser has, and
//! the entry the worker's script calls.
//!
//! The core owns the boot sequence and the reverse-order shutdown; this module only builds the
//! ports and hands them over:
//!
//! - the node's databases: sqlite_rs's OPFS databases (or memory ones for an ephemeral node);
//! - the secret store: [`SecretStore`] rows sealed by a non-extractable WebCrypto key;
//! - the blob store: [`big_blobs_web::opfs`], or [`big_blobs_web::memory`] only when the page asks
//!   for an ephemeral node (a durable node never silently falls back to it);
//! - the nodule executor: [`big_nodule_rt`] over [`wasm_rt_wcmp::web`] and
//!   [`big_nodule_blobs::handlers`];
//! - the network attachment (when the page names a relay): a relay-only [`big_node_core::peers`]
//!   endpoint whose own key lives in the WebCrypto-sealed [`SecretStore`].

use std::sync::Arc;

use async_trait::async_trait;
use big_blobs::Storage;
use big_cabinet::SchemaRepo;
use big_cabinet_core::authority::Authorization;
use big_dispatch_core::Invoke;
use big_node_core::BlobsBackend;
use big_node_core::Config;
use big_node_core::CoreNode;
use big_node_core::ExecutorDeps;
use big_node_core::GET_NODE_INFO;
use big_node_core::HostedExecutor;
use big_node_core::NodeComposition;
use big_node_core::StopToken;
use big_nodule_exec::executor::NoduleExecutor;
use secret_utils_rs::SecretStore;
use secret_utils_rs::WebCryptoKek;
use service_utils_rs::RequestContext;
use sqlite_rs::WebDb;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre::WrapErr as _;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsError;
use wasm_bindgen::JsValue;
use wasm_bindgen::prelude::wasm_bindgen;
use web_sys::DedicatedWorkerGlobalScope;

/// The OPFS directory of sqlite_rs's database pool, and how many files it keeps.
const POOL_DIRECTORY: &str = "big-node-web";
const POOL_CAPACITY: usize = 16;
/// The OPFS directory of the blob store's files.
const BLOBS_DIRECTORY: &str = "big-node-web-blobs";
/// The IndexedDB database holding the WebCrypto key that seals the secret rows.
const KEK_DATABASE: &str = "big-node-web-kek";
/// Where the one node of this origin keeps its identity seed in the secret store.
const IDENTITY_SERVICE: &str = "big_node_web";
const IDENTITY_NAME: &str = "identity-seed";

/// Whether this is the node's dedicated worker (the module also runs in the page, as the port client).
pub(crate) fn in_worker() -> bool {
    js_sys::global()
        .dyn_ref::<DedicatedWorkerGlobalScope>()
        .is_some()
}

/// Tells the page the worker is going down, and why.
pub(crate) fn failed(reason: &str) {
    let scope: DedicatedWorkerGlobalScope = js_sys::global().unchecked_into();
    scope
        .post_message(&JsValue::from_str(
            &serde_json::json!({ "failed": reason }).to_string(),
        ))
        .expect("the page takes a message");
}

/// The browser's answers to [`NodeComposition`]: the blob store opened in [`assemble`], and the
/// Wasm nodule executor over the worker's `WebAssembly` engine ([`wasm_rt_wcmp::web`]).
struct WebComposition {
    storage: Option<Storage>,
}

#[async_trait]
impl NodeComposition for WebComposition {
    fn net_platform(&self) -> big_nodule_exec::egress::NetPlatform {
        big_nodule_exec::egress::NetPlatform::Browser
    }

    async fn boot_blobs(&mut self) -> Res<BlobsBackend> {
        Ok(BlobsBackend {
            storage: self.storage.take().expect("blobs boot once"),
            upload_hold_grace: None,
        })
    }

    async fn executor(&mut self, deps: ExecutorDeps) -> Res<HostedExecutor> {
        // The engine's parts stay on this worker's thread, so they wait out the next await wrapped.
        let engine = send_wrapper::SendWrapper::new(
            wasm_rt_wcmp::web().map_err(|error| utils_rs::prelude::eyre::eyre!("{error}"))?,
        );
        // The last step that can fail: the follower it starts runs until its token stops it.
        let (handlers, handlers_stop) = big_nodule_blobs::handlers(deps.blobs).await?;
        let (runtime, driver) = engine.take();
        let (driver_done_tx, driver_done_rx) = futures::channel::oneshot::channel();
        wasm_bindgen_futures::spawn_local(async move {
            driver.run().await;
            driver_done_tx
                .send(())
                .expect("driver shutdown waiter outlives the polyfill driver");
        });
        let (driver_stop, driver_spawner) = service_utils_rs::StopToken::new();
        let runtime_stop = send_wrapper::SendWrapper::new(Arc::clone(&runtime));
        let driver_wait = driver_spawner.clone();
        driver_spawner
            .spawn(async move {
                driver_wait.cancelled().await;
                runtime_stop.shutdown();
                driver_done_rx
                    .await
                    .expect("the polyfill driver task completes on shutdown");
            })
            .expect("driver spawner is open");

        let executor = big_nodule_rt::boot(
            handlers,
            Arc::new(big_nodule_rt::DispatchEgress(deps.dispatch)),
            runtime as Arc<dyn wasm_rt::Runtime>,
            deps.net_platform,
            false,
            None,
        );
        let (exec_stop, exec_spawner) = service_utils_rs::StopToken::new();
        let exec_shutdown = Arc::clone(&executor);
        let exec_wait = exec_spawner.clone();
        exec_spawner
            .spawn(async move {
                exec_wait.cancelled().await;
                exec_shutdown.shutdown().await;
            })
            .expect("executor spawner is open");

        // Reverse of construction: unload workloads first, then shut down the polyfill driver and
        // join its local task, then stop the blob availability watcher.
        Ok((
            executor as Arc<dyn NoduleExecutor>,
            exec_stop.then(driver_stop).then(handlers_stop),
        ))
    }
}

/// A booted node and what stops it.
#[wasm_bindgen]
pub struct WebNode {
    core: CoreNode,
    secrets: Arc<SecretStore>,
    stop: StopToken,
    /// The ports the node serves, which end before the core stops (they hold its dispatch client).
    serving: Vec<futures::future::AbortHandle>,
}

fn js_error(error: impl std::fmt::Display) -> JsError {
    JsError::new(&format!("{error:#}"))
}

fn to_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("a string takes hex");
    }
    out
}

/// Boots the node of this origin. Must run in a dedicated worker that holds the origin's leader
/// lock (OPFS's synchronous handles exist only there, and one worker owns the files).
/// `ephemeral` is the page explicitly asking for a node that forgets everything on reload: memory
/// databases and blob store, and a seed that is not kept. `core_component` is the fetched
/// `micros_nodule_guest.wasm` asset for `<publisher>/core`. `relay_url` overrides the Iroh
/// transport relay URL; `default_mother_ticket` attaches a default ciphertext-hosting mother node
/// (using Iroh's built-in default relays when `relay_url` is `None`). Leaving both `None` keeps
/// `Config::peers` off.
#[wasm_bindgen]
pub async fn boot(
    ephemeral: bool,
    core_component: Vec<u8>,
    relay_url: Option<String>,
    default_mother_ticket: Option<String>,
) -> Result<WebNode, JsError> {
    assemble(ephemeral, core_component, relay_url, default_mother_ticket)
        .await
        .map_err(js_error)
}

async fn assemble(
    ephemeral: bool,
    core_component: Vec<u8>,
    relay_url: Option<String>,
    default_mother_ticket: Option<String>,
) -> Res<WebNode> {
    let kek = WebCryptoKek::open(KEK_DATABASE)
        .await
        .map_err(|error| utils_rs::prelude::eyre::eyre!("{error}"))
        .wrap_err("the browser's key store opens")?;
    let (node_sql, blob_db, secrets_db) = if ephemeral {
        (
            WebDb::open_memory("node")?,
            WebDb::open_memory("blobs")?,
            WebDb::open_memory("secrets")?,
        )
    } else {
        sqlite_rs::install_opfs_pool(POOL_DIRECTORY, POOL_CAPACITY)
            .await
            .wrap_err("the OPFS database pool installs")?;
        (
            WebDb::open_opfs("node.sqlite")?,
            WebDb::open_opfs("blobs.sqlite")?,
            WebDb::open_opfs("secrets.sqlite")?,
        )
    };
    let secrets = Arc::new(SecretStore::open(secrets_db, kek).await?);
    let identity_seed: [u8; 32] = secrets
        .get_or_create_secret(IDENTITY_SERVICE, IDENTITY_NAME, 32)
        .await?
        .try_into()
        .expect("the identity seed was made 32 bytes long");
    let storage = if ephemeral {
        big_blobs_web::memory()?
    } else {
        big_blobs_web::opfs(BLOBS_DIRECTORY, blob_db).await?
    };
    let default_mother = match default_mother_ticket {
        Some(ticket) => Some(big_node_core::peers::DefaultMotherConfig {
            ticket: big_node_core::peers::parse_ticket(&ticket)?,
            auto_anchor: true,
            connect_on_boot: true,
        }),
        None => None,
    };
    let peers = match (relay_url, default_mother) {
        (None, None) => None,
        (relay_url, default_mother) => {
            let relays = match relay_url {
                Some(url) => vec![big_node_core::peers::parse_relay_url(&url)?],
                None => Vec::new(),
            };
            Some(big_node_core::peers::PeersConfig {
                relays,
                default_mother,
                ..Default::default()
            })
        }
    };
    let (core, stop) = CoreNode::boot(
        Config {
            identity_seed,
            hive: Default::default(),
            sql: node_sql,
            schemas: Arc::new(SchemaRepo::open([daytxt_views::registration()])?),
            secrets: Arc::clone(&secrets),
            index_concurrency: std::num::NonZeroUsize::new(2).expect("two is not zero"),
            peers,
            allow_slot_takeover: false,
            core_component: Arc::from(core_component),
        },
        WebComposition {
            storage: Some(storage),
        },
    )
    .await?;
    Ok(WebNode {
        core,
        secrets,
        stop,
        serving: Vec::new(),
    })
}

#[wasm_bindgen]
impl WebNode {
    /// The node's facts, as JSON, asked the way any client asks: an `Invoke` of the node info
    /// query through dispatch's in-process client, as the node's operator.
    pub async fn node_info(&self) -> Result<String, JsError> {
        let output = self
            .core
            .dispatch
            .client
            .call_with(
                RequestContext::root(),
                Authorization::identity(self.core.authority.root).metadata(),
                Invoke::json(GET_NODE_INFO, serde_json::json!({}), Default::default()),
            )
            .await
            .map_err(|error| JsError::new(&format!("{error:?}")))?;
        Ok(output.body.into_json().to_string())
    }

    /// The lowercase hex id of this node's iroh endpoint, when `peers` is attached.
    pub fn endpoint_id(&self) -> Option<String> {
        self.core
            .peers
            .as_ref()
            .map(big_node_core::peers::Peers::endpoint_id)
    }

    /// Resolves once other nodes can reach this one through its relay. Pends while the relay is
    /// unreachable, and answers at once with no peers attached.
    pub async fn wait_online(&self) {
        if let Some(peers) = &self.core.peers {
            peers.wait_online().await;
        }
    }

    /// Test-only cleartext secrets from the WebCrypto-sealed [`SecretStore`], so the e2e suite can
    /// scan every OPFS file and prove neither the identity seed nor the endpoint key is stored in
    /// the clear.
    pub async fn audit_secrets(&self) -> Result<String, JsError> {
        let seed = self
            .secrets
            .get_secret(IDENTITY_SERVICE, IDENTITY_NAME)
            .await
            .map_err(js_error)?
            .ok_or_else(|| JsError::new("identity seed missing from secret store"))?;
        let endpoint_key = match &self.core.peers {
            Some(_) => Some(to_hex(
                &big_node_core::peers::endpoint_key(&self.secrets, &self.core.node_id)
                    .await
                    .map_err(js_error)?,
            )),
            None => None,
        };
        Ok(serde_json::json!({
            "identitySeed": to_hex(&seed),
            "endpointKey": endpoint_key,
        })
        .to_string())
    }

    /// Introduces the contact card inside `ticket` to this node so it accepts an incoming dial.
    pub async fn introduce_ticket(&self, ticket: &str) -> Result<(), JsError> {
        let parsed = big_node_core::peers::parse_ticket(ticket).map_err(js_error)?;
        self.core
            .receive_contact_card(&parsed.card)
            .await
            .map_err(js_error)
    }

    /// Dials `ticket` once through the relay and resolves once the peer connection stands.
    pub async fn connect_ticket(&self, ticket: &str) -> Result<(), JsError> {
        let parsed = big_node_core::peers::parse_ticket(ticket).map_err(js_error)?;
        let peers = self
            .core
            .peers
            .as_ref()
            .ok_or_else(|| JsError::new("the node has no peers attachment"))?;
        peers.connect(parsed).await.map(|_| ()).map_err(js_error)
    }

    /// Base32 contact card of this node's realm device in `drawer`.
    pub async fn realm_card(&self, drawer: &str) -> Result<String, JsError> {
        let drawer: big_cabinet_core::drawer::node::DrawerId = drawer.parse().map_err(js_error)?;
        self.core.realm_card_base32(drawer).await.map_err(js_error)
    }

    /// `drawer` as this node describes it to one that has never seen it: a JSON `DrawerRef`.
    pub async fn drawer_reference(&self, drawer: &str) -> Result<String, JsError> {
        let drawer: big_cabinet_core::drawer::node::DrawerId = drawer.parse().map_err(js_error)?;
        let reference = self.core.drawers.drawers.reference_of(drawer).await;
        serde_json::to_string(&reference.map_err(js_error)?).map_err(js_error)
    }

    /// Introduces a peer's base32 realm contact card to every individual of this node.
    pub async fn introduce_realm(&self, card_base32: &str) -> Result<(), JsError> {
        self.core
            .introduce_realm_base32(card_base32)
            .await
            .map_err(js_error)
    }

    /// Welcomes and dials a peer's prepared realm admission for `drawer`.
    pub async fn welcome_realm(
        &self,
        drawer: &str,
        peer_ticket: &str,
        prepared_json: &str,
    ) -> Result<(), JsError> {
        let drawer: big_cabinet_core::drawer::node::DrawerId = drawer.parse().map_err(js_error)?;
        let prepared: big_cabinet_core::drawer::service::PreparedAdmission =
            serde_json::from_str(prepared_json).map_err(js_error)?;
        self.core
            .welcome_prepared_realm(drawer, peer_ticket, &prepared)
            .await
            .map_err(js_error)
    }

    /// Stops the node: the core's services in the reverse of their construction.
    pub async fn stop(self) -> Result<(), JsError> {
        let Self {
            core,
            secrets,
            stop,
            serving,
        } = self;
        for serving in serving {
            serving.abort();
        }
        // the core stops only once nothing holds its services
        drop(core);
        drop(secrets);
        stop.stop().await.map_err(js_error)
    }
}

/// The worker's `tracing` events at `level` and above, written to the browser console so a spec
/// reads what the node did (`page.on("console")`). The worker has no other subscriber; the page
/// asks for a level with `?trace=<level>`.
struct ConsoleLayer;

struct Fields<'a>(&'a mut String);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        write!(self.0, " {}={value:?}", field.name()).expect("a string takes text");
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ConsoleLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _context: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut line = format!("{} {}", event.metadata().level(), event.metadata().target());
        event.record(&mut Fields(&mut line));
        web_sys::console::log_1(&line.into());
    }
}

#[wasm_bindgen]
pub fn trace_to_console(level: &str) {
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt as _;
    // The panic hook reports `Error().stack`, which V8 cuts at ten frames: too few to see who
    // reached a panic through the executor.
    js_sys::Error::set_stack_trace_limit(&JsValue::from_f64(200.0));
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(
            ConsoleLayer.with_filter(
                level
                    .parse::<tracing_subscriber::filter::LevelFilter>()
                    .expect("the trace level is a tracing level"),
            ),
        ),
    )
    .expect("the worker sets its subscriber once");
}

#[wasm_bindgen]
impl WebNode {
    /// Serves this node's XRPC to the page at the other end of `port`: the same router the socket
    /// listeners serve, stamped `Origin::Page`. A page of this origin acts as the node's operator
    /// (the v1 bootstrap of docs/scratch/browser-host-design.md §5.3: the app's own shell holds the
    /// operator credential); scoped page actors are the same seam, minted per page.
    pub fn serve_port(&mut self, port: web_sys::MessagePort) {
        let router = big_dispatch::xrpc_router(
            self.core.dispatch.client.clone(),
            big_dispatch::Anonymous::Acts(Authorization::identity(self.core.authority.root)),
            big_dispatch::Edge::Page,
        )
        .into_router();
        let (sink, stream) = service_port_rs::web::node_end(port);
        let (serve, abort) =
            futures::future::abortable(service_port_host_rs::serve_port(sink, stream, router));
        wasm_bindgen_futures::spawn_local(async move {
            // aborted when the node stops
            serve.await.ok();
        });
        self.serving.push(abort);
    }

    /// Serves this node's XRPC to a guest workload at the other end of `port`. Guest calls must
    /// present their own capability, and the edge stamps them `Origin::Remote`: a message port does
    /// not make a workload local to the node or let an anonymous call inherit the operator's root.
    pub fn serve_guest_port(&mut self, port: web_sys::MessagePort) {
        let router = big_dispatch::xrpc_router(
            self.core.dispatch.client.clone(),
            big_dispatch::Anonymous::Refused,
            big_dispatch::Edge::Tcp,
        )
        .into_router();
        let (sink, stream) = service_port_rs::web::node_end(port);
        let (serve, abort) =
            futures::future::abortable(service_port_host_rs::serve_port(sink, stream, router));
        wasm_bindgen_futures::spawn_local(async move {
            // aborted when the node stops
            serve.await.ok();
        });
        self.serving.push(abort);
    }
}
