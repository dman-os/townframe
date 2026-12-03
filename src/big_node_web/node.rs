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
//! - the nodule executor: none yet, see [`NoExecutor`].
//!
//! The node has no network attachment here (`Config::peers` is `None`): a complete node that
//! talks to no other. The relay-only iroh endpoint is a later port.

use std::sync::Arc;

use async_trait::async_trait;
use big_blobs::Storage;
use big_cabinet::SchemaRepo;
use big_cabinet_core::authority::Authorization;
use big_cartridges_core::CartridgeId;
use big_dispatch_core::Invoke;
use big_dispatch_core::Readiness;
use big_node_core::BlobsBackend;
use big_node_core::Config;
use big_node_core::CoreNode;
use big_node_core::ExecutorDeps;
use big_node_core::GET_NODE_INFO;
use big_node_core::HostedExecutor;
use big_node_core::NodeComposition;
use big_node_core::StopToken;
use big_nodule_exec::executor::HandlerSpec;
use big_nodule_exec::executor::Hosted;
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

/// The core cartridge's component. The native node embeds the guest its build script compiles for
/// `wasm32-wasip3`; the browser build has no such step yet, and with [`NoExecutor`] nothing runs
/// it, so this is the empty component, which the registry only digests.
const CORE_COMPONENT: &[u8] = b"\0asm\x0d\0\x01\0";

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

/// A nodule executor that hosts nothing: a browser has no wasmtime, and the component-model
/// polyfill's executor is not wired here yet. Every handler is reported as one the host cannot
/// run, which the nodule service treats as waiting (the trait's `ExecutorUnavailable`), not a fault.
struct NoExecutor;

#[async_trait]
impl NoduleExecutor for NoExecutor {
    fn kind(&self) -> &'static str {
        "browser-none"
    }

    async fn ensure(&self, _spec: &HandlerSpec) -> Hosted {
        Hosted::NotReady(Readiness::ExecutorUnavailable)
    }

    fn hosts(&self, _cartridge_id: &CartridgeId) -> bool {
        false
    }

    async fn retire(&self, _cartridge_id: &CartridgeId) {}
}

/// The browser's answers to [`NodeComposition`]: the blob store and databases opened in
/// [`assemble`], and [`NoExecutor`].
struct WebComposition {
    storage: Option<Storage>,
    parts: Option<WebDb>,
}

#[async_trait]
impl NodeComposition for WebComposition {
    async fn boot_blobs(&mut self, node_sql: &sqlite_rs::Database) -> Res<BlobsBackend> {
        Ok(BlobsBackend {
            storage: self.storage.take().expect("blobs boot once"),
            sql: node_sql.clone(),
            parts: self.parts.take().expect("blobs boot once"),
            upload_hold_grace: None,
        })
    }

    async fn executor(&mut self, _deps: ExecutorDeps) -> Res<HostedExecutor> {
        let (stop, _spawner) = service_utils_rs::StopToken::new();
        Ok((Arc::new(NoExecutor), stop))
    }
}

/// A booted node and what stops it.
#[wasm_bindgen]
pub struct WebNode {
    core: CoreNode,
    stop: StopToken,
    /// The ports the node serves, which end before the core stops (they hold its dispatch client).
    serving: Vec<futures::future::AbortHandle>,
}

/// Boots the node of this origin. Must run in a dedicated worker that holds the origin's leader
/// lock (OPFS's synchronous handles exist only there, and one worker owns the files).
/// `ephemeral` is the page explicitly asking for a node that forgets everything on reload: memory
/// databases and blob store, and a seed that is not kept.
#[wasm_bindgen]
pub async fn boot(ephemeral: bool) -> Result<WebNode, JsError> {
    assemble(ephemeral)
        .await
        .map_err(|error| JsError::new(&format!("{error:#}")))
}

async fn assemble(ephemeral: bool) -> Res<WebNode> {
    let kek = WebCryptoKek::open(KEK_DATABASE)
        .await
        .map_err(|error| utils_rs::prelude::eyre::eyre!("{error}"))
        .wrap_err("the browser's key store opens")?;
    let (node_sql, parts, blob_db, secrets_db) = if ephemeral {
        (
            WebDb::open_memory("node")?,
            WebDb::open_memory("blob-parts")?,
            WebDb::open_memory("blobs")?,
            WebDb::open_memory("secrets")?,
        )
    } else {
        sqlite_rs::install_opfs_pool(POOL_DIRECTORY, POOL_CAPACITY)
            .await
            .wrap_err("the OPFS database pool installs")?;
        (
            WebDb::open_opfs("node.sqlite")?,
            WebDb::open_opfs("blob-parts.sqlite")?,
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
    let (core, stop) = CoreNode::boot(
        Config {
            identity_seed,
            hive: Default::default(),
            sql: node_sql,
            schemas: Arc::new(schemas()?),
            secrets,
            index_concurrency: std::num::NonZeroUsize::new(2).expect("two is not zero"),
            peers: None,
            allow_slot_takeover: false,
            core_component: Arc::from(CORE_COMPONENT),
        },
        WebComposition {
            storage: Some(storage),
            parts: Some(parts),
        },
    )
    .await?;
    Ok(WebNode {
        core,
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

    /// Stops the node: the core's services in the reverse of their construction.
    pub async fn stop(self) -> Result<(), JsError> {
        let Self {
            core,
            stop,
            serving,
        } = self;
        for serving in serving {
            serving.abort();
        }
        // the core stops only once nothing holds its services
        drop(core);
        stop.stop()
            .await
            .map_err(|error| JsError::new(&format!("{error:#}")))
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
            drop(serve.await);
        });
        self.serving.push(abort);
    }
}

/// The datum type this test host registers so a page can write a document: a note with a string
/// value. A real shell registers its own schemas.
pub(crate) const NOTE: &str = "org.example.note";

fn schemas() -> Res<SchemaRepo> {
    Ok(SchemaRepo::open([
        big_cabinet::SchemaRegistrationGroup::new(
            None,
            [big_cabinet::SchemaRegistration::new(
                NOTE,
                serde_json::json!({
                    "lexicon": 1,
                    "id": NOTE,
                    "defs": {"main": {"type": "record", "key": "tid", "record": {
                        "type": "object",
                        "required": ["value"],
                        "properties": {"value": {"type": "string"}}
                    }}}
                }),
            )],
            Vec::new(),
        ),
    ])?)
}
