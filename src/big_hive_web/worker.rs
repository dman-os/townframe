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
//! worker -> page   {"ready": true}                       once the hive is open
//!                  {"id": 1, "doc": "<hex>"}             a founded document's identity
//!                  {"id": 2, "value": null}              a write; a read answers its value
//!                  {"id": 4, "docs": ["<hex>", ...]}     the documents the hive holds
//!                  {"id": 5, "value": "<summary>"}       a race that ended as it should
//!                  {"id": 3, "error": "..."}             a request that cannot be served
//! ```
//!
//! A document is named by its keyhive identity in lower-case hex; a key is a property of the
//! document's root map and a value is text. Requests are served one at a time, in arrival order;
//! `race` is the one request that makes the hive do several things at once (see [`race`]).
//! A storage fault or a refusal of the hive is a bug or a dead disk and panics the worker; only a
//! request the page got wrong (a document that is not hex, or that the hive does not hold) is
//! answered with an error.

use std::fmt::Write as _;

use automerge::ROOT;
use automerge::ReadDoc as _;
use automerge::transaction::Transactable as _;
use big_hive::BigHive;
use big_hive::Config;
use big_hive::DocLookup;
use big_hive::NewDoc;
use big_hive::OpenOptions;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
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

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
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

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Ready { ready: bool },
    Created { id: u64, doc: String },
    Value { id: u64, value: Option<String> },
    Docs { id: u64, docs: Vec<String> },
    Refused { id: u64, error: String },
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

fn to_hex(doc: DocumentId) -> String {
    doc.to_bytes().iter().fold(String::new(), |mut out, byte| {
        write!(out, "{byte:02x}").expect("a string takes text");
        out
    })
}

/// A document identity as the page sent it, or what is wrong with it.
fn from_hex(text: &str) -> Result<DocumentId, String> {
    if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err("a document is 64 hex digits".to_owned());
    }
    let mut bytes = [0u8; 32];
    for (byte, pair) in bytes.iter_mut().zip(text.as_bytes().chunks(2)) {
        *byte =
            u8::from_str_radix(std::str::from_utf8(pair).expect("ASCII"), 16).expect("hex digits");
    }
    Identifier::from_bytes(bytes)
        .map(DocumentId::from)
        .map_err(|_| "a document is a valid public key".to_owned())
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
        let DocLookup::Ready(handle) = hive
            .get_doc(me, &doc, OpenOptions::default())
            .await
            .expect("the hive runs")
        else {
            panic!("a document just founded is ready");
        };
        held.push(handle);
    }
    let writes = futures::future::join_all((0..WRITES).flat_map(|i| {
        held.iter().map(move |handle| {
            handle.with_document(move |tx| tx.put(ROOT, format!("k{i}"), format!("v{i}")))
        })
    }));
    let reads = futures::future::join_all(
        (0..WRITES).map(|_| held[0].with_document_read(|doc| doc.keys(ROOT).count())),
    );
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
            .with_document_read(|doc| doc.keys(ROOT).count())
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

async fn answer(hive: &std::sync::Arc<BigHive<WebDb>>, me: IndividualId, id: u64, op: Op) -> Reply {
    match op {
        Op::CreateDoc => {
            let doc = hive
                .create_doc(me, NewDoc::default())
                .await
                .expect("the hive founds a document");
            Reply::Created {
                id,
                doc: to_hex(doc),
            }
        }
        Op::Race => Reply::Value {
            id,
            value: Some(race(hive, me).await),
        },
        Op::List => Reply::Docs {
            id,
            docs: hive.doc_ids().into_iter().map(to_hex).collect(),
        },
        Op::Write { doc, key, value } => {
            let doc = match from_hex(&doc) {
                Ok(doc) => doc,
                Err(error) => return Reply::Refused { id, error },
            };
            let DocLookup::Ready(held) = hive
                .get_doc(me, &doc, OpenOptions::default())
                .await
                .expect("the hive runs")
            else {
                return Reply::Refused {
                    id,
                    error: "the hive does not hold that document".to_owned(),
                };
            };
            held.with_document(move |tx| tx.put(ROOT, key, value))
                .await
                .expect("the write commits");
            Reply::Value { id, value: None }
        }
        Op::Read { doc, key } => {
            let doc = match from_hex(&doc) {
                Ok(doc) => doc,
                Err(error) => return Reply::Refused { id, error },
            };
            let DocLookup::Ready(held) = hive
                .get_doc(me, &doc, OpenOptions::default())
                .await
                .expect("the hive runs")
            else {
                return Reply::Refused {
                    id,
                    error: "the hive does not hold that document".to_owned(),
                };
            };
            let value = held
                .with_document_read(move |doc| {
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

pub async fn serve() {
    let scope = js_sys::global().unchecked_into::<DedicatedWorkerGlobalScope>();
    lead(&scope).await;
    sqlite_rs::install_opfs_pool(POOL_DIRECTORY, POOL_CAPACITY)
        .await
        .expect("the OPFS pool installs");
    let embedder = std::sync::Arc::new(BrowserEmbedder::open().await);
    let me = embedder.me();
    let hive = BigHive::open(embedder, Config::default()).await;
    hive.register_individual(me)
        .await
        .expect("the browser holds the seed of its individual");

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
        post(&scope, &answer(&hive, me, request.id, request.op).await);
    }
}
