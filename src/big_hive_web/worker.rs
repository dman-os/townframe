//! The node's dedicated worker: a real [`BigHive`] on OPFS, answered by message.
//!
//! OPFS's synchronous access handles exist only in a dedicated worker, so the hive lives here and
//! the page (see `host`) talks to it with `postMessage` (ADR 039 decisions 4 and 5). This is a
//! small protocol on purpose, JSON text in both directions, which the hive's real API replaces
//! when a surface talks to the node:
//!
//! ```text
//! page -> worker   {"id": 1, "op": "create_doc"}
//!                  {"id": 2, "op": "write", "doc": "<hex>", "key": "k", "value": "v"}
//!                  {"id": 3, "op": "read",  "doc": "<hex>", "key": "k"}
//!                  {"id": 4, "op": "list"}
//!                  {"id": 5, "op": "race"}
//!                  {"id": 6, "op": "identity"}
//!                  {"id": 7, "op": "introduce", "card": "<hex>"}
//!                  {"id": 8, "op": "dial", "peer": "<endpoint id>"}
//!                  {"id": 9, "op": "grant", "doc": "<hex>", "to": "<endpoint id>"}
//!                  {"id": 10, "op": "sync_doc", "doc": "<hex>", "peer": "<endpoint id>"}
//!                  {"id": 11, "op": "subscribe", "doc": "<hex>"}
//!                  {"id": 12, "op": "publish", "doc": "<hex>", "text": "t"}
//!                  {"id": 13, "op": "audit_secrets"}   (test only)
//! worker -> page   {"ready": true}                       once the hive is open
//!                  {"id": 1, "doc": "<hex>"}             a founded document's identity
//!                  {"id": 2, "value": null}              a write; a read answers its value
//!                  {"id": 4, "docs": ["<hex>", ...]}     the documents the hive holds
//!                  {"id": 5, "value": "<summary>"}       a race that ended as it should
//!                  {"id": 6, "endpoint": "<id>", "card": "<hex>"}   this node's identity
//!                  {"heard": "t", "doc": "<hex>"}        an ephemeral message on a subscribed topic
//!                  {"id": 13, "seed": "<hex>", "kek": "<hex>"}   the secrets in the clear, for
//!                                                    the spec that looks for them in OPFS
//!                  {"id": 3, "error": "..."}             a request that cannot be served
//! ```
//!
//! # The network
//!
//! The worker binds one iroh endpoint, keyed by the node's seed and relay-only (a browser has no
//! UDP), through the relay named by `fixture.json` beside the worker script, and serves the node
//! on it with `big_hive_iroh`. The endpoint is keyed by the node's one individual, so one id names
//! both the endpoint and the identity a peer dials (`big_hive_iroh` does not require it: a webnode
//! hosting several individuals keys its endpoint by the node and dials each by its own id). A peer
//! is named by that id (its 64 hex digits), and `identity` reports it with the node's contact card, which a peer takes
//! (`introduce`) before it can grant this node access or dial it. `dial` opens a connection to a
//! peer through the relay; the peer's own handler accepts it. `grant` gives a peer `Edit`
//! standing over a document, `sync_doc` pulls a document from a connected peer and answers when
//! the hive has applied it (or knows it cannot), `subscribe` listens to a document's ephemeral
//! topic, and every message heard is posted unprompted as `heard`; `publish` sends one. A
//! publish is fire and forget: one sent before the peer's subscription landed is lost, and one a
//! hive cannot seal yet (it holds no key of the document's epoch) is refused, so a caller
//! republishes until it is heard.
//!
//! A document is named by its keyhive identity in lower-case hex; a key is a property of the
//! document's root map and a value is text. Requests are served one at a time, in arrival order;
//! `race` is the one request that makes the hive do several things at once (see [`race`]).
//! A storage fault or a refusal of the hive is a bug or a dead disk and panics the worker; only a
//! request the page got wrong (a document that is not hex, or that the hive does not hold) is
//! answered with an error.

use std::fmt::Write as _;
use std::sync::Arc;

use automerge::ROOT;
use automerge::ReadDoc as _;
use automerge::transaction::Transactable as _;
use big_hive::BigHive;
use big_hive::Config;
use big_hive::NewDoc;
use big_hive::OpenOptions;
use big_hive::ServingNode;
use big_hive::ephemeral::Filter;
use big_hive_iroh::IrohConnection;
use big_hive_iroh::IrohHive;
use keyhive_core::contact_card::ContactCard;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use keyline::power::Power;
use serde::Deserialize;
use serde::Serialize;
use sqlite_rs::WebDb;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
use web_sys::DedicatedWorkerGlobalScope;
use web_sys::MessageEvent;

use crate::embedder::BrowserEmbedder;

/// The pool's folder under the OPFS root, and the files it holds: a database and its journal
/// each take one (the hive's and the secrets'), so this is room for both with a few to spare.
const POOL_DIRECTORY: &str = "big-hive-web";
const POOL_CAPACITY: usize = 16;

/// The Web Lock the worker that owns the pool holds.
const LEADER_LOCK: &str = "big-hive-web";

#[derive(Deserialize)]
struct Request {
    id: u64,
    #[serde(flatten)]
    op: Op,
}

/// A request is a storage one or a network one, told apart by its `op`.
#[derive(Deserialize)]
#[serde(untagged)]
enum Op {
    Storage(StorageOp),
    Network(NetworkOp),
    Audit(AuditOp),
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum StorageOp {
    CreateDoc,
    Write {
        doc: String,
        key: String,
        value: String,
    },
    Read {
        doc: String,
        key: String,
    },
    List,
    Race,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum NetworkOp {
    Identity,
    Introduce { card: String },
    Dial { peer: String },
    Grant { doc: String, to: String },
    SyncDoc { doc: String, peer: String },
    Subscribe { doc: String },
    Publish { doc: String, text: String },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum AuditOp {
    AuditSecrets,
}

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Ready {
        ready: bool,
    },
    Created {
        id: u64,
        doc: String,
    },
    Value {
        id: u64,
        value: Option<String>,
    },
    Docs {
        id: u64,
        docs: Vec<String>,
    },
    Identity {
        id: u64,
        endpoint: String,
        card: String,
    },
    Heard {
        heard: String,
        doc: String,
    },
    Secrets {
        id: u64,
        seed: String,
        kek: String,
    },
    Refused {
        id: u64,
        error: String,
    },
}

fn post(scope: &DedicatedWorkerGlobalScope, reply: &Reply) {
    scope
        .post_message(
            &serde_json::to_string(reply)
                .expect("a reply is JSON")
                .into(),
        )
        .expect("the page takes a message");
}

fn to_hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut out, byte| {
        write!(out, "{byte:02x}").expect("a string takes text");
        out
    })
}

/// Bytes as the page sent them in hex, or what is wrong with the text.
fn bytes_of_hex(text: &str) -> Result<Vec<u8>, String> {
    if !text.len().is_multiple_of(2) || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("expected an even number of hex digits".to_owned());
    }
    Ok(text
        .as_bytes()
        .chunks(2)
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("ASCII"), 16).expect("hex digits")
        })
        .collect())
}

/// A document identity as the page sent it, or what is wrong with it.
fn from_hex(text: &str) -> Result<DocumentId, String> {
    let bytes: [u8; 32] = bytes_of_hex(text)?
        .try_into()
        .map_err(|_| "a document is 64 hex digits".to_owned())?;
    Identifier::from_bytes(bytes)
        .map(DocumentId::from)
        .map_err(|_| "a document is a valid public key".to_owned())
}

/// A peer as the page named it: the 64 hex digits of its endpoint id, which are its identity.
fn peer_of(text: &str) -> Result<(iroh::EndpointId, Identifier), String> {
    let endpoint: iroh::EndpointId = text
        .parse()
        .map_err(|_| "a peer is an endpoint id".to_owned())?;
    let identity = Identifier::from_bytes(*endpoint.as_bytes())
        .map_err(|_| "a peer is a valid public key".to_owned())?;
    Ok((endpoint, identity))
}

/// Wait until this worker is the one that owns the pool. A reload starts a new worker while the old
/// one is torn down, and the pool's files cannot be opened by two at once; the Web Lock is the
/// election (ADR 039 decision 4): it is granted to one worker at a time and held until that worker
/// ends, so a worker's turn comes when its predecessor is gone.
async fn lead(scope: &DedicatedWorkerGlobalScope) {
    let (granted, turn) = async_channel::bounded::<()>(1);
    let hold = Closure::once_into_js(move |_lock: wasm_bindgen::JsValue| {
        granted.try_send(()).expect("the worker waits for its turn");
        // never settles: the lock is held for the life of the worker
        js_sys::Promise::new(&mut |_, _| {})
    });
    // web-sys keeps the Web Locks API behind its unstable-API cfg, so it is called through js-sys.
    let locks = js_sys::Reflect::get(&scope.navigator(), &"locks".into())
        .expect("a worker navigator has locks");
    let request: js_sys::Function = js_sys::Reflect::get(&locks, &"request".into())
        .expect("locks has request")
        .unchecked_into();
    drop(
        request
            .call2(&locks, &LEADER_LOCK.into(), &hold)
            .expect("the lock request is made"),
    );
    turn.recv().await.expect("the lock is granted");
}

/// Documents founded and written at the same time as another document is read.
///
/// `WebDb` is one connection with no concurrent readers, so a task that holds a snapshot while it
/// waits for the writer stalls the hive for good (see sqlite_rs's web.rs). The requests are
/// served one at a time, so this is where the hive meets itself: two documents are held open for
/// the whole of it, and in one join, writes to both (each its own commit through the keyhive
/// driver's transaction path and the part store), reads of one of them while its writes are in
/// flight, two more foundings (locked operations that take the writer for their transaction) and
/// a listing. It returns only if every write is read back and every founding is listed.
async fn race(hive: &std::sync::Arc<BigHive<WebDb>>, me: IndividualId) -> String {
    const WRITES: usize = 8;
    let docs = [
        hive.create_doc(me, NewDoc::default())
            .await
            .expect("the hive founds a document"),
        hive.create_doc(me, NewDoc::default())
            .await
            .expect("the hive founds a document"),
    ];
    let mut held = Vec::new();
    for doc in docs {
        let handle = hive
            .get_doc(&doc, OpenOptions::default())
            .await
            .expect("the hive runs");
        held.push(handle);
    }
    let writes = futures::future::join_all((0..WRITES).flat_map(|i| {
        held.iter().map(move |handle| {
            handle.edit(
                me,
                big_hive::DocEdit::plain(move |tx| tx.put(ROOT, format!("k{i}"), format!("v{i}"))),
            )
        })
    }));
    let reads =
        futures::future::join_all((0..WRITES).map(|_| held[0].read(|doc| doc.keys(ROOT).count())));
    let founded = futures::future::join_all((0..2).map(|_| hive.create_doc(me, NewDoc::default())));
    let (writes, reads, founded) = futures::join!(writes, reads, founded);
    for write in writes {
        write.expect("the write commits");
    }
    for read in reads {
        let keys = read.expect("the document reads");
        assert!(keys <= WRITES, "a read sees no more than was written");
    }
    let founded: Vec<_> = founded
        .into_iter()
        .map(|made| made.expect("the hive founds a document"))
        .collect();
    for handle in &held {
        let keys = handle
            .read(|doc| doc.keys(ROOT).count())
            .await
            .expect("the document reads");
        assert_eq!(keys, WRITES, "every write was read back");
    }
    let listed = hive.doc_ids();
    for doc in docs.iter().chain(&founded) {
        assert!(listed.contains(doc), "a founded document is listed");
    }
    format!("race ok: {WRITES} writes on each of 2 documents, 2 more founded")
}

/// What the worker holds of the network: its endpoint's node, the iroh side of it and the peers it
/// dialed.
struct Net {
    scope: DedicatedWorkerGlobalScope,
    relay: iroh::RelayUrl,
    node: Arc<ServingNode<WebDb>>,
    iroh: IrohHive<WebDb>,
    endpoint: iroh::EndpointId,
    /// Kept so a connection's handle outlives the request that dialed it.
    dialed: std::cell::RefCell<Vec<IrohConnection>>,
}

impl Net {
    async fn answer(
        &self,
        hive: &std::sync::Arc<BigHive<WebDb>>,
        me: IndividualId,
        id: u64,
        op: NetworkOp,
    ) -> Reply {
        let net = self;
        match op {
            NetworkOp::Identity => Reply::Identity {
                id,
                endpoint: net.endpoint.to_string(),
                card: to_hex(&net.node.contact_card().to_bytes()),
            },
            NetworkOp::Introduce { card } => {
                let card = match bytes_of_hex(&card).and_then(|bytes| {
                    ContactCard::from_bytes(&bytes).map_err(|why| why.to_string())
                }) {
                    Ok(card) => card,
                    Err(error) => return Reply::Refused { id, error },
                };
                hive.receive_keyhive_contact_card(me, &card)
                    .await
                    .expect("a hive takes a card");
                // A node pulls the part of its own principal from a peer, which serves it only if it
                // indexed it, and once the group-part worker has derived it: introducing a peer
                // indexes its part, as `big_hive_iroh`'s two-hive e2e does. Without it the peer
                // never learns the grants made to it, and its pulls are refused for want of a
                // delegation.
                hive.index_group_parts(&[Identifier::from(card.id())]).await;
                hive.group_parts_ready().await;
                Reply::Value { id, value: None }
            }
            NetworkOp::Dial { peer } => {
                // a fixture peer's endpoint is keyed by its individual, so its id names both
                let (endpoint, to) = match peer_of(&peer) {
                    Ok(peer) => peer,
                    Err(error) => return Reply::Refused { id, error },
                };
                let addr = iroh::EndpointAddr::new(endpoint).with_relay_url(net.relay.clone());
                match net
                    .iroh
                    .dial(Identifier::from(net.node.individual()), addr, to)
                    .await
                {
                    Ok(connection) => {
                        net.dialed.borrow_mut().push(connection);
                        Reply::Value { id, value: None }
                    }
                    Err(error) => Reply::Refused {
                        id,
                        error: error.to_string(),
                    },
                }
            }
            NetworkOp::Grant { doc, to } => {
                let (doc, (_, to)) = match from_hex(&doc).and_then(|doc| Ok((doc, peer_of(&to)?))) {
                    Ok(parsed) => parsed,
                    Err(error) => return Reply::Refused { id, error },
                };
                hive.grant_doc_access(me, doc, to, Power::Edit)
                    .await
                    .expect("the grant commits");
                Reply::Value { id, value: None }
            }
            NetworkOp::SyncDoc { doc, peer } => {
                let (doc, (_, peer)) =
                    match from_hex(&doc).and_then(|doc| Ok((doc, peer_of(&peer)?))) {
                        Ok(parsed) => parsed,
                        Err(error) => return Reply::Refused { id, error },
                    };
                match net.node.sync_doc_with_peer(doc, peer).await {
                    Ok(receipt) => Reply::Value {
                        id,
                        value: Some(format!("{receipt:?}")),
                    },
                    Err(error) => Reply::Refused {
                        id,
                        error: format!("{error:?}"),
                    },
                }
            }
            NetworkOp::Subscribe { doc } => {
                let doc = match from_hex(&doc) {
                    Ok(doc) => doc,
                    Err(error) => return Reply::Refused { id, error },
                };
                let ephemeral = net.node.ephemeral();
                let Some(topic) = ephemeral.document_topic(doc) else {
                    return Reply::Refused {
                        id,
                        error: "the hive does not hold that document".to_owned(),
                    };
                };
                let subscription = ephemeral.subscribe(Filter::new(topic)).await;
                net.listen(subscription, doc);
                Reply::Value { id, value: None }
            }
            NetworkOp::Publish { doc, text } => {
                let doc = match from_hex(&doc) {
                    Ok(doc) => doc,
                    Err(error) => return Reply::Refused { id, error },
                };
                let ephemeral = net.node.ephemeral();
                let Some(topic) = ephemeral.document_topic(doc) else {
                    return Reply::Refused {
                        id,
                        error: "the hive does not hold that document".to_owned(),
                    };
                };
                match ephemeral.publish(topic, text.into_bytes()).await {
                    Ok(()) => Reply::Value { id, value: None },
                    Err(error) => Reply::Refused {
                        id,
                        error: error.to_string(),
                    },
                }
            }
        }
    }

    /// Post every message `subscription` hears to the page, for as long as the worker lives.
    fn listen(&self, subscription: big_hive::NodeSubscription<WebDb>, doc: DocumentId) {
        let scope = self.scope.clone();
        wasm_bindgen_futures::spawn_local(async move {
            let doc = to_hex(&doc.to_bytes());
            while let Some(event) = subscription.recv().await {
                post(
                    &scope,
                    &Reply::Heard {
                        heard: String::from_utf8(event.payload).expect("the page sent text"),
                        doc: doc.clone(),
                    },
                );
            }
        });
    }
}

async fn answer(
    hive: &std::sync::Arc<BigHive<WebDb>>,
    net: &Net,
    me: IndividualId,
    id: u64,
    op: Op,
) -> Reply {
    match op {
        Op::Network(op) => net.answer(hive, me, id, op).await,
        Op::Storage(op) => answer_storage(hive, me, id, op).await,
        Op::Audit(AuditOp::AuditSecrets) => unreachable!("the serve loop answers the audit"),
    }
}

async fn answer_storage(
    hive: &std::sync::Arc<BigHive<WebDb>>,
    me: IndividualId,
    id: u64,
    op: StorageOp,
) -> Reply {
    match op {
        StorageOp::CreateDoc => {
            let doc = hive
                .create_doc(me, NewDoc::default())
                .await
                .expect("the hive founds a document");
            Reply::Created {
                id,
                doc: to_hex(&doc.to_bytes()),
            }
        }
        StorageOp::Race => Reply::Value {
            id,
            value: Some(race(hive, me).await),
        },
        StorageOp::List => Reply::Docs {
            id,
            docs: hive
                .doc_ids()
                .into_iter()
                .map(|doc| to_hex(&doc.to_bytes()))
                .collect(),
        },
        StorageOp::Write { doc, key, value } => {
            let doc = match from_hex(&doc) {
                Ok(doc) => doc,
                Err(error) => return Reply::Refused { id, error },
            };
            let held = hive
                .get_doc(&doc, OpenOptions::default())
                .await
                .expect("the hive runs");
            // held, not `availability`: a just-founded document has no content yet, so it is
            // `Missing` there while the hive holds it.
            if !held.is_held().await {
                return Reply::Refused {
                    id,
                    error: "the hive does not hold that document".to_owned(),
                };
            }
            held.edit(
                me,
                big_hive::DocEdit::plain(move |tx| tx.put(ROOT, key, value)),
            )
            .await
            .expect("the write commits");
            Reply::Value { id, value: None }
        }
        StorageOp::Read { doc, key } => {
            let doc = match from_hex(&doc) {
                Ok(doc) => doc,
                Err(error) => return Reply::Refused { id, error },
            };
            let held = hive
                .get_doc(&doc, OpenOptions::default())
                .await
                .expect("the hive runs");
            // held, not `availability`: a just-founded document has no content yet, so it is
            // `Missing` there while the hive holds it.
            if !held.is_held().await {
                return Reply::Refused {
                    id,
                    error: "the hive does not hold that document".to_owned(),
                };
            }
            let value = held
                .read(move |doc| {
                    doc.get(ROOT, key)
                        .expect("a read of a key")
                        .map(|(value, _)| value.into_string().expect("a text value"))
                })
                .await
                .expect("the document reads");
            Reply::Value { id, value }
        }
    }
}

/// The relay the page's peers share: `fixture.json` beside the worker script, written by
/// `x/big-hive-web.ts` from the relay fixture's first line of output.
async fn fetch_relay() -> iroh::RelayUrl {
    #[derive(Deserialize)]
    struct Fixture {
        relay_url: iroh::RelayUrl,
    }
    let scope = js_sys::global().unchecked_into::<DedicatedWorkerGlobalScope>();
    let response = wasm_bindgen_futures::JsFuture::from(scope.fetch_with_str("fixture.json"))
        .await
        .expect("fetching fixture.json")
        .dyn_into::<web_sys::Response>()
        .expect("fetch resolves to a Response");
    assert!(response.ok(), "fixture.json: HTTP {}", response.status());
    let text = wasm_bindgen_futures::JsFuture::from(response.text().expect("a body"))
        .await
        .expect("reading fixture.json")
        .as_string()
        .expect("text() resolves to a string");
    serde_json::from_str::<Fixture>(&text)
        .expect("fixture.json is the fixture's output")
        .relay_url
}

pub async fn serve() {
    trace_to_console();
    let scope = js_sys::global().unchecked_into::<DedicatedWorkerGlobalScope>();
    lead(&scope).await;
    sqlite_rs::install_opfs_pool(POOL_DIRECTORY, POOL_CAPACITY)
        .await
        .expect("the OPFS pool installs");
    let embedder = std::sync::Arc::new(BrowserEmbedder::open().await);
    let me = embedder.me();
    let hive = BigHive::open(Arc::clone(&embedder), Config::default()).await;
    hive.register_individual(me)
        .await
        .expect("the browser holds the seed of its individual");

    let relay = fetch_relay().await;
    let endpoint = embedder.endpoint(relay.clone()).await;
    let node = Arc::new(hive.serve(me).await.expect("the browser holds its seed"));
    let iroh = IrohHive::new(
        endpoint.clone(),
        None,
        big_hive_iroh::RouteLimits::default(),
    );
    iroh.add(Arc::clone(&node));
    // the router and the endpoint live as long as the worker
    std::mem::forget(
        iroh.register(iroh::protocol::Router::builder(endpoint.clone()))
            .spawn(),
    );
    let net = Net {
        scope: scope.clone(),
        relay,
        node,
        iroh,
        endpoint: endpoint.id(),
        dialed: Default::default(),
    };

    let (inbox, requests) = async_channel::unbounded::<String>();
    let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        inbox
            .try_send(event.data().as_string().expect("the page sends text"))
            .expect("the loop below outlives the worker's messages");
    });
    scope.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    // the handler lives as long as the worker
    on_message.forget();
    post(&scope, &Reply::Ready { ready: true });

    while let Ok(text) = requests.recv().await {
        let request: Request = serde_json::from_str(&text).expect("a request the page built");
        if let Op::Audit(AuditOp::AuditSecrets) = request.op {
            let [seed, kek] = embedder.cleartext_for_audit().await;
            post(
                &scope,
                &Reply::Secrets {
                    id: request.id,
                    seed: to_hex(&*seed),
                    kek: to_hex(&*kek),
                },
            );
            continue;
        }
        post(
            &scope,
            &answer(&hive, &net, me, request.id, request.op).await,
        );
    }
}

/// The worker's `tracing` events at `INFO` and above, written to the browser console so a spec
/// reads what the hive did (`page.on("console")`). The worker has no other subscriber.
struct ConsoleLayer;

struct Fields<'a>(&'a mut String);

impl tracing::field::Visit for Fields<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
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

fn trace_to_console() {
    // The panic hook reports `Error().stack`, which V8 cuts at ten frames: too few to see who
    // reached a panic through the executor.
    js_sys::Error::set_stack_trace_limit(&wasm_bindgen::JsValue::from_f64(200.0));
    use tracing_subscriber::Layer as _;
    use tracing_subscriber::layer::SubscriberExt as _;
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry()
            .with(ConsoleLayer.with_filter(tracing_subscriber::filter::LevelFilter::INFO)),
    )
    .expect("the worker sets its subscriber once");
}
