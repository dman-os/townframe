//! The store's dedicated worker: the durable blob store on OPFS, driven through one scenario that
//! spans a close, a reopen and (when the page reloads and starts this worker again) a restart.
//!
//! The first run finds no store and writes one; every later run finds the tag the first one set and
//! checks what survived. Each step that passes is posted to the page as `{"step": ...}`, and the
//! run ends with `{"done": true}`. A failed assertion panics the worker, which the page reports.
//! Storage faults and refusals panic too: they are bugs or a dead disk, never a quiet wrong answer.
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bao_tree::ChunkRanges;
use bytes::Bytes;
use iroh_blobs::api::Store;
use iroh_blobs::api::Tag;
use iroh_blobs::api::blobs::BlobStatus;
use iroh_blobs::protocol::ChunkRangesExt;
use iroh_blobs::store::mem::MemStore;
use iroh_blobs::store::mem::Options;
use iroh_blobs_opfs::Opened;
use iroh_blobs_opfs::OpfsFiles;
use n0_future::StreamExt;
use n0_future::task::AbortOnDropHandle;
use n0_future::time::sleep;
use sqlite_rs::WebDb;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;
use web_sys::DedicatedWorkerGlobalScope;

/// The Web Lock the worker that owns the OPFS files holds (the node worker's leader lock).
const LEADER_LOCK: &str = "iroh-blobs-opfs-web";
const KEEP: &str = "keep";
const BIG: usize = 3 * 1024 * 1024;
const PARTIAL: usize = 1024 * 1024;

fn scope() -> DedicatedWorkerGlobalScope {
    js_sys::global().unchecked_into()
}

fn post(message: serde_json::Value) {
    scope()
        .post_message(&JsValue::from_str(&message.to_string()))
        .expect("the page takes a message");
}

fn passed(step: &str) {
    post(serde_json::json!({ "step": step }));
}

/// Tells the page the worker is going down, and why.
pub fn failed(reason: &str) {
    post(serde_json::json!({ "failed": reason }));
}

fn test_data(size: usize, salt: usize) -> Bytes {
    (0..size)
        .map(|i| ((i * 7 + salt) % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

/// Waits until this worker is the one that owns the files: a reload starts a new worker while the
/// old one is torn down, and exclusive access handles cannot be opened by two. Same election as
/// `big_hive_web` (ADR 039 decision 4).
async fn lead() {
    let (granted, turn) = async_channel::bounded::<()>(1);
    let hold = Closure::once_into_js(move |_lock: JsValue| {
        granted.try_send(()).expect("the worker waits for its turn");
        // never settles: the lock is held for the life of the worker
        js_sys::Promise::new(&mut |_, _| {})
    });
    // web-sys keeps the Web Locks API behind its unstable-API cfg, so it is called through js-sys.
    let locks = js_sys::Reflect::get(&scope().navigator(), &"locks".into())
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

async fn open_store(files: &OpfsFiles, db: &WebDb) -> Opened<OpfsFiles> {
    iroh_blobs_opfs::open(files.clone(), db.clone(), Options::default())
        .await
        .expect("the store opens")
}

async fn has_keep_tag(store: &Store) -> bool {
    store
        .tags()
        .list()
        .await
        .expect("tags list")
        .any(|tag| tag.expect("a tag").name == Tag::from(KEEP))
        .await
}

/// The blob a download of which a restart interrupts, and the source that has all of it.
async fn partial_source() -> (MemStore, iroh_blobs::Hash, ChunkRanges, ChunkRanges) {
    let source = MemStore::new();
    let hash = source
        .add_bytes(test_data(PARTIAL, 3))
        .await
        .expect("the source imports")
        .hash;
    let first = ChunkRanges::bytes(0..PARTIAL as u64 / 2);
    let rest = ChunkRanges::all() - first.clone();
    (source, hash, first, rest)
}

pub async fn serve() {
    lead().await;
    passed("the worker holds the leader lock");
    sqlite_rs::install_opfs_pool("iroh-blobs-opfs-test-pool", 8)
        .await
        .expect("the OPFS pool installs");
    let db = WebDb::open_opfs("blobs.sqlite").expect("the database opens");
    let files = OpfsFiles::open("iroh-blobs-opfs-test")
        .await
        .expect("OPFS opens in a dedicated worker");
    // asked, recorded, and not required: a headless browser usually answers no
    passed(&format!(
        "storage.persist() asked (persisted: {})",
        files.persisted()
    ));

    let opened = open_store(&files, &db).await;
    let big = test_data(BIG, 1);
    let big_hash = iroh_blobs::Hash::new(&big);
    let (source, partial_hash, first, rest) = partial_source().await;

    if has_keep_tag(&opened.store).await {
        assert!(
            opened.dropped.is_empty(),
            "nothing was lost: {:?}",
            opened.dropped
        );
        assert_eq!(
            opened
                .store
                .get_bytes(big_hash)
                .await
                .expect("the blob is there"),
            big
        );
        passed("the blob and its tag are there after a reload");
        let BlobStatus::Partial { .. } = opened.store.status(partial_hash).await.expect("status")
        else {
            panic!("the interrupted download is partial after a reload");
        };
        let part = source
            .export_bao(partial_hash, rest.clone())
            .bao_to_vec()
            .await
            .expect("the source exports");
        opened
            .store
            .import_bao_bytes(partial_hash, rest, part)
            .await
            .expect("the download resumes");
        assert_eq!(
            opened
                .store
                .get_bytes(partial_hash)
                .await
                .expect("the blob is whole"),
            test_data(PARTIAL, 3)
        );
        passed("the partial download resumed after a reload and completed");
        post(serde_json::json!({ "done": true }));
        return;
    }

    // Timers must keep firing while a large import hashes (iroh-blobs #323/#339).
    let ticks = Arc::new(AtomicUsize::new(0));
    let ticker = AbortOnDropHandle::new(n0_future::task::spawn({
        let ticks = Arc::clone(&ticks);
        async move {
            loop {
                sleep(Duration::from_millis(5)).await;
                ticks.fetch_add(1, Ordering::Relaxed);
            }
        }
    }));
    let parts = big
        .chunks(256 * 1024)
        .map(|part| Ok::<_, std::io::Error>(Bytes::copy_from_slice(part)))
        .collect::<Vec<_>>();
    let tag = opened
        .store
        .add_stream(n0_future::stream::iter(parts))
        .await
        .temp_tag()
        .await
        .expect("the stream imports");
    assert_eq!(tag.hash(), big_hash);
    assert!(
        ticks.load(Ordering::Relaxed) > 0,
        "timers fired during the import"
    );
    drop(ticker);
    passed("a 3 MiB stream imported while timers kept firing");
    opened
        .store
        .tags()
        .set(KEEP, tag.hash_and_format())
        .await
        .expect("the tag sets");
    passed("a tag was set");

    let part = source
        .export_bao(partial_hash, first.clone())
        .bao_to_vec()
        .await
        .expect("the source exports");
    opened
        .store
        .import_bao_bytes(partial_hash, first, part)
        .await
        .expect("half the blob imports");
    passed("half of a second blob imported");

    // close: every change durable, the store gone, its handles released
    opened.store.sync_db().await.expect("the store syncs");
    opened.store.shutdown().await.expect("the store stops");
    drop(tag);
    drop(opened);
    sleep(Duration::from_millis(100)).await;
    passed("the store closed");

    let opened = open_store(&files, &db).await;
    assert!(
        opened.dropped.is_empty(),
        "nothing was lost: {:?}",
        opened.dropped
    );
    assert_eq!(
        opened
            .store
            .get_bytes(big_hash)
            .await
            .expect("the blob is there"),
        big
    );
    assert!(has_keep_tag(&opened.store).await, "the tag is there");
    let BlobStatus::Partial { .. } = opened.store.status(partial_hash).await.expect("status")
    else {
        panic!("the interrupted download is partial after a reopen");
    };
    passed("the store reopened with its blob, tag and partial blob");
    post(serde_json::json!({ "done": true }));
}
