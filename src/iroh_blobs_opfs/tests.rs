//! The persistent store against the plain mem store (one conformance scenario run over both), and
//! the crash tests: a store that dies at any point must come back claiming only bytes it has.
use std::io;
use std::sync::Arc;

use bao_tree::ChunkRanges;
use bytes::Bytes;
use iroh_blobs::Hash;
use iroh_blobs::api::Store;
use iroh_blobs::api::blobs::BlobStatus;
use iroh_blobs::protocol::ChunkRangesExt;
use iroh_blobs::store::mem::MemStore;
use iroh_blobs::store::mem::Options;
use iroh_blobs::store::mem::Persistence;
use iroh_blobs::store::virtual_blob::DynVirtualSource;
use iroh_blobs::store::virtual_blob::Provider;
use iroh_blobs::store::virtual_blob::VirtualProviders;
use n0_future::StreamExt;
use sqlite_rs::SqliteRuntime;
use testresult::TestResult;

use super::*;

fn test_data(size: usize) -> Bytes {
    (0..size)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>()
        .into()
}

fn database() -> (SqliteRuntime, Db) {
    let runtime = SqliteRuntime::new(Default::default());
    let db = runtime.ephemeral(&[]).expect("an in-memory database");
    (runtime, db)
}

struct FixedProvider(Bytes);

impl Provider for FixedProvider {
    fn reader_for(&self, _hash: &Hash) -> Option<DynVirtualSource> {
        Some(Arc::new(self.0.clone()))
    }
}

/// Everything a node asks of a blob store that a restart is not needed for. It must behave the same
/// over the mem store and over the persistent one.
async fn conformance(store: &Store, providers: &VirtualProviders) -> TestResult<()> {
    // bytes
    let small = test_data(1000);
    let hash = store.add_bytes(small.clone()).temp_tag().await?;
    assert_eq!(store.get_bytes(hash.hash()).await?, small);
    let big = test_data(300_000);
    let big_tag = store.add_bytes(big.clone()).temp_tag().await?;
    assert_eq!(
        store.status(big_tag.hash()).await?,
        BlobStatus::Complete {
            size: big.len() as u64
        }
    );

    // a stream
    let streamed = test_data(1_500_000);
    let parts = streamed
        .chunks(200_000)
        .map(|part| Ok::<_, io::Error>(Bytes::copy_from_slice(part)))
        .collect::<Vec<_>>();
    let streamed_hash = store
        .add_stream(n0_future::stream::iter(parts))
        .await
        .await?
        .hash;
    assert_eq!(streamed_hash, Hash::new(&streamed));
    assert_eq!(store.get_bytes(streamed_hash).await?, streamed);

    // bao in two halves, observed
    let source = MemStore::new();
    let wanted = test_data(600_000);
    let wanted_hash = source.add_bytes(wanted.clone()).await?.hash;
    let first = ChunkRanges::bytes(0..300_000);
    let rest = ChunkRanges::all() - first.clone();
    let part = source
        .export_bao(wanted_hash, first.clone())
        .bao_to_vec()
        .await?;
    store
        .import_bao_bytes(wanted_hash, first.clone(), part)
        .await?;
    let BlobStatus::Partial { .. } = store.status(wanted_hash).await? else {
        panic!("half a blob is partial");
    };
    assert!(store.observe(wanted_hash).await?.ranges.is_superset(&first));
    let part = source
        .export_bao(wanted_hash, rest.clone())
        .bao_to_vec()
        .await?;
    store.import_bao_bytes(wanted_hash, rest, part).await?;
    assert_eq!(store.get_bytes(wanted_hash).await?, wanted);
    // exports verify
    let exported = store
        .export_bao(wanted_hash, ChunkRanges::bytes(1000..250_000))
        .bao_to_vec()
        .await?;
    let check = MemStore::new();
    check
        .import_bao_bytes(wanted_hash, ChunkRanges::bytes(1000..250_000), exported)
        .await?;

    // tags
    let value = big_tag.hash_and_format();
    store.tags().set("a/1", value).await?;
    store.tags().set("a/2", value).await?;
    store.tags().set("b", value).await?;
    store.tags().rename("b", "c").await?;
    assert_eq!(store.tags().delete_prefix("a/").await?, 2);
    let names = store
        .tags()
        .list()
        .await?
        .map(|tag| tag.map(|tag| tag.name))
        .collect::<Vec<_>>()
        .await;
    let names = names.into_iter().collect::<Result<Vec<_>, _>>()?;
    // adding a blob without a temp tag leaves an auto tag; the named ones are what is asserted
    let named = names
        .into_iter()
        .filter(|name| !name.as_ref().starts_with(b"auto-"))
        .collect::<Vec<_>>();
    assert_eq!(named, vec![iroh_blobs::api::Tag::from("c")]);
    let auto = store.tags().create(value).await?;
    assert!(store.tags().delete(auto).await? == 1);

    // a sync reader reads the stored data
    let reader = store
        .sync_reader(big_tag.hash())
        .await?
        .expect("stored data");
    assert_eq!(reader.len(), big.len() as u64);
    assert_eq!(
        bao_tree::io::mixed::ReadBytesAt::read_bytes_at(&reader, 100, 50)?,
        big.slice(100..150)
    );

    // a virtual blob
    let secret = test_data(200_000);
    let stream = n0_future::stream::iter(vec![Ok::<_, io::Error>(secret.clone())]);
    let virtual_tag = store.build_outboard(stream).await.temp_tag().await?;
    store.add_virtual(virtual_tag.hash(), "provider").await?;
    providers.register("provider", Arc::new(FixedProvider(secret.clone())))?;
    let exported = store
        .export_bao(virtual_tag.hash(), ChunkRanges::all())
        .bao_to_vec()
        .await?;
    let check = MemStore::new();
    check
        .import_bao_bytes(virtual_tag.hash(), ChunkRanges::all(), exported)
        .await?;
    assert_eq!(check.get_bytes(virtual_tag.hash()).await?, secret);
    assert!(store.sync_reader(virtual_tag.hash()).await?.is_none());
    Ok(())
}

#[tokio::test]
async fn conformance_mem_store() -> TestResult<()> {
    let (store, providers) = MemStore::new_with_virtuals(Options::default());
    conformance(&store, &providers).await
}

#[tokio::test]
async fn conformance_persistent_over_mem_files() -> TestResult<()> {
    let (_runtime, db) = database();
    let opened = open(MemFiles::default(), db, Options::default()).await?;
    conformance(&opened.store, &opened.providers).await
}

#[cfg(unix)]
#[tokio::test]
async fn conformance_persistent_over_a_directory() -> TestResult<()> {
    let (_runtime, db) = database();
    let dir = tempfile::tempdir()?;
    let opened = open(DirFiles::new(dir.path()), db, Options::default()).await?;
    conformance(&opened.store, &opened.providers).await
}

/// What a restart must keep, over a directory: the files are really on disk.
#[cfg(unix)]
#[tokio::test]
async fn directory_store_restarts() -> TestResult<()> {
    let (_runtime, db) = database();
    let dir = tempfile::tempdir()?;
    let data = test_data(400_000);
    let hash = {
        let opened = open(DirFiles::new(dir.path()), db.clone(), Options::default()).await?;
        let tag = opened.store.add_bytes(data.clone()).temp_tag().await?;
        opened
            .store
            .tags()
            .set("keep", tag.hash_and_format())
            .await?;
        opened.store.sync_db().await?;
        opened.store.shutdown().await?;
        tag.hash()
    };
    let opened = open(DirFiles::new(dir.path()), db, Options::default()).await?;
    assert!(opened.dropped.is_empty());
    assert_eq!(opened.store.get_bytes(hash).await?, data);
    assert_eq!(opened.store.tags().list().await?.count().await, 1);
    Ok(())
}

#[tokio::test]
async fn missing_files_drop_the_entry_and_orphans_are_swept() -> TestResult<()> {
    let (_runtime, db) = database();
    let files = MemFiles::default();
    let data = test_data(100_000);
    let hash = {
        let opened = open(files.clone(), db.clone(), Options::default()).await?;
        let tag = opened.store.add_bytes(data).temp_tag().await?;
        opened.store.sync_db().await?;
        opened.store.shutdown().await?;
        tag.hash()
    };
    // the browser evicted the data file, and a crash left a file nobody references
    let listed = files.list().await?;
    let (id, _) = *listed.first().expect("the import has files");
    files.remove(id, FileKind::Data).await?;
    files.open(999, FileKind::Data).await?;

    let opened = open(files.clone(), db, Options::default()).await?;
    assert_eq!(opened.dropped, vec![hash]);
    assert_eq!(opened.store.status(hash).await?, BlobStatus::NotFound);
    assert!(files.list().await?.is_empty(), "every leftover is swept");
    Ok(())
}

#[tokio::test]
async fn crash_files_lose_what_was_not_flushed() -> TestResult<()> {
    let files = CrashFiles::new(MemFiles::default());
    let file = files.open(1, FileKind::Data).await?;
    file.write_at(0, b"hello")?;
    assert_eq!(file.size()?, 5);
    let mut buf = [0u8; 5];
    assert_eq!(file.read_at(0, &mut buf)?, 5);
    assert_eq!(&buf, b"hello", "a read sees a write that was not flushed");
    file.flush()?;
    file.write_at(5, b" world")?;
    files.crash(|_| false)?;
    assert_eq!(file.size()?, 5, "the unflushed write is gone");
    file.write_at(5, b"!")?;
    files.crash(|_| true)?;
    assert_eq!(file.size()?, 6, "a write may survive a crash anyway");
    Ok(())
}

const STEP: u64 = 128 * 1024;
const STEPS: u64 = 8;

/// A download is stopped by a crash at every step of the way, with the writer having applied
/// nothing, something or everything of what it was told, and with unflushed writes lost or
/// surviving in part. Whatever the reopened store claims must verify, and the download must resume
/// from it to the whole blob.
#[tokio::test]
async fn a_crash_never_leaves_a_claim_the_files_do_not_back() -> TestResult<()> {
    let data = test_data((STEP * STEPS) as usize);
    let source = MemStore::new();
    let hash = source.add_bytes(data.clone()).await?.hash;

    for crash_after in 0..=STEPS {
        for writer_progress in 0..3 {
            for torn in [false, true] {
                let (_runtime, db) = database();
                let files = CrashFiles::new(MemFiles::default());
                let opened = open(files.clone(), db.clone(), Options::default()).await?;
                for step in 0..crash_after {
                    let ranges = ChunkRanges::bytes(step * STEP..(step + 1) * STEP);
                    let part = source.export_bao(hash, ranges.clone()).bao_to_vec().await?;
                    opened.store.import_bao_bytes(hash, ranges, part).await?;
                }
                match writer_progress {
                    0 => {}
                    1 => {
                        for _ in 0..8 {
                            tokio::task::yield_now().await;
                        }
                    }
                    _ => opened.persistence.sync().await?,
                }
                opened.persistence.crash().await;
                let mut keep = false;
                files.crash(|_| {
                    keep = !keep;
                    torn && keep
                })?;
                drop(opened);

                let opened = open(files, db, Options::default()).await?;
                let store = &opened.store;
                let claimed = match store.status(hash).await? {
                    BlobStatus::NotFound => ChunkRanges::empty(),
                    BlobStatus::Complete { .. } => ChunkRanges::all(),
                    BlobStatus::Partial { .. } => store.observe(hash).await?.ranges,
                };
                if writer_progress == 2 && crash_after > 0 && !torn {
                    assert!(
                        claimed.is_superset(&ChunkRanges::bytes(0..crash_after * STEP)),
                        "synced progress is kept: crash after {crash_after}"
                    );
                }
                // every claimed byte verifies against the hash
                if !claimed.is_empty() {
                    let part = store.export_bao(hash, claimed.clone()).bao_to_vec().await?;
                    let check = MemStore::new();
                    check.import_bao_bytes(hash, claimed.clone(), part).await?;
                }
                // and the download resumes
                let rest = ChunkRanges::all() - claimed;
                let part = source.export_bao(hash, rest.clone()).bao_to_vec().await?;
                store.import_bao_bytes(hash, rest, part).await?;
                assert_eq!(
                    store.get_bytes(hash).await?,
                    data,
                    "crash after {crash_after}, writer {writer_progress}, torn {torn}"
                );
            }
        }
    }
    Ok(())
}

/// A whole-blob import that a crash interrupts is there complete or not at all.
#[tokio::test]
async fn an_interrupted_import_is_whole_or_absent() -> TestResult<()> {
    let data = test_data(700_000);
    for writer_progress in 0..3 {
        let (_runtime, db) = database();
        let files = CrashFiles::new(MemFiles::default());
        let opened = open(files.clone(), db.clone(), Options::default()).await?;
        let hash = opened.store.add_bytes(data.clone()).await?.hash;
        match writer_progress {
            0 => {}
            1 => {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
            _ => opened.persistence.sync().await?,
        }
        opened.persistence.crash().await;
        files.crash(|_| false)?;
        drop(opened);
        let opened = open(files, db, Options::default()).await?;
        match opened.store.status(hash).await? {
            BlobStatus::NotFound => assert_ne!(writer_progress, 2, "a synced import is kept"),
            BlobStatus::Complete { .. } => assert_eq!(opened.store.get_bytes(hash).await?, data),
            BlobStatus::Partial { .. } => panic!("an import is not partial"),
        }
    }
    Ok(())
}
