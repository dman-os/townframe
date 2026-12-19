//! The node's dedicated worker: OPFS-backed databases, answered by message.
//!
//! OPFS's synchronous access handles exist only in a dedicated worker, so the databases live here
//! and the page (see `host`) talks to them with `postMessage` (ADR 039 decisions 4 and 5). This is
//! the smoke's protocol, small on purpose: JSON text in both directions.
//!
//! ```text
//! page -> worker   {"id": 1, "op": "write", "db": "hive-a", "key": "k", "value": "v"}
//!                  {"id": 2, "op": "read",  "db": "hive-a", "key": "k"}
//! worker -> page   {"ready": true}                       once the pool is installed
//!                  {"id": 1, "value": null}              a write; a read answers its value
//!                  {"id": 2, "error": "..."}             a request that cannot be served
//! ```
//!
//! One pool holds every database; a database is opened (and migrated to the schema of the hive's
//! four stores) the first time a message names it. Requests are served one at a time, in arrival
//! order, so a name is never opened twice. A storage fault is a bug or a dead disk and panics the
//! worker; only a request the page got wrong (an empty name) is answered with an error.

use std::collections::HashMap;

use serde::Deserialize;
use serde::Serialize;
use sqlite_rs::Executor;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqlError;
use sqlite_rs::SqliteDb;
use sqlite_rs::WebDb;
use wasm_bindgen::JsCast;
use wasm_bindgen::closure::Closure;
use web_sys::DedicatedWorkerGlobalScope;
use web_sys::MessageEvent;

/// The pool's folder under the OPFS root, and the files it holds: a database and its journal
/// each take one, so this is room for several databases.
const POOL_DIRECTORY: &str = "big-hive-web";
const POOL_CAPACITY: usize = 16;

/// The Web Lock the worker that owns the pool holds.
const LEADER_LOCK: &str = "big-hive-web";

#[derive(Deserialize)]
struct Request {
    id: u64,
    #[serde(flatten)]
    op: Op,
    db: String,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum Op {
    Write { key: String, value: String },
    Read { key: String },
}

#[derive(Serialize)]
#[serde(untagged)]
enum Reply {
    Ready { ready: bool },
    Done { id: u64, value: Option<String> },
    Refused { id: u64, error: &'static str },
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

/// Open `name` in the pool, bring it to the hive's schema and give it the smoke's table.
async fn open(name: &str) -> WebDb {
    let db = WebDb::open_opfs(name).expect("the database opens");
    crate::host::migrate(&db).await;
    db.write(|tx| {
        Box::pin(async move {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)",
            )?;
            Ok::<_, SqlError>(())
        })
    })
    .await
    .expect("the table is created");
    db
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

pub async fn serve() {
    let scope = js_sys::global().unchecked_into::<DedicatedWorkerGlobalScope>();
    lead(&scope).await;
    sqlite_rs::install_opfs_pool(POOL_DIRECTORY, POOL_CAPACITY)
        .await
        .expect("the OPFS pool installs");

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

    let mut databases = HashMap::<String, WebDb>::new();
    while let Ok(text) = requests.recv().await {
        let request: Request = serde_json::from_str(&text).expect("a request the page built");
        let reply = if request.db.is_empty() {
            Reply::Refused {
                id: request.id,
                error: "a database has a name",
            }
        } else {
            if !databases.contains_key(&request.db) {
                let db = open(&request.db).await;
                databases.insert(request.db.clone(), db);
            }
            let db = &databases[&request.db];
            let value = match request.op {
                Op::Write { key, value } => {
                    db.write(|tx| {
                        Box::pin(async move {
                            tx.execute(
                                "INSERT INTO kv (k, v) VALUES (?1, ?2) \
                                 ON CONFLICT (k) DO UPDATE SET v = excluded.v",
                                (key, value),
                            )
                            .await?;
                            Ok::<_, SqlError>(())
                        })
                    })
                    .await
                    .expect("the write commits");
                    None
                }
                Op::Read { key } => {
                    let snapshot = db.begin_read().await.expect("a snapshot opens");
                    let rows = snapshot
                        .query("SELECT v FROM kv WHERE k = ?1", (key,))
                        .await
                        .expect("the snapshot reads");
                    WebDb::end_read(snapshot).await.expect("the snapshot ends");
                    rows.rows
                        .first()
                        .map(|row| row.get::<String>("v").expect("a text value"))
                }
            };
            Reply::Done {
                id: request.id,
                value,
            }
        };
        post(&scope, &reply);
    }
}
