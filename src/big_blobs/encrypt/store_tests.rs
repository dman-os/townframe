use std::io;
use std::sync::Arc;

use bao_tree::io::mixed::ReadBytesAt;
use bao_tree::io::outboard::PreOrderMemOutboard;
use iroh_blobs::store::virtual_blob::DynVirtualSource;
use iroh_blobs::store::virtual_blob::Provider;

use super::*;

#[tokio::test(flavor = "multi_thread")]
async fn prepared_outboard_installs_without_rereading_plaintext() -> Res<()> {
    let (memory, _) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let source = Store::from(memory);
    let plain = vec![0x3C; 3 * 4096 + 123];
    let tag = source.blobs().add_bytes(plain.clone()).temp_tag().await?;
    let key = MasterKey::random();
    let encoding = EncodingParams::new(4096, crate::encrypt::Padding::Padme)?;
    let expected =
        crate::encrypt::encrypt_with_rs(&key, &plain, encoding.record_size, encoding.padding);
    let prepared = prepare_virtual_encrypted(&source, &key, tag.hash(), encoding).await?;
    let cipher = prepared.hash;
    assert_eq!(cipher, Hash::new(&expected));
    assert!(!source.blobs().has(cipher).await?);
    source.shutdown().await?;

    let (memory, _) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let destination = Store::from(memory);
    assert!(!destination.blobs().has(tag.hash()).await?);
    let _installed = prepared.install(&destination).await?;
    assert!(matches!(
        destination.blobs().status(cipher).await?,
        iroh_blobs::api::proto::BlobStatus::Complete { size } if size == expected.len() as u64
    ));
    assert!(destination.sync_reader(cipher).await?.is_none());
    destination.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_install_rejects_wrong_size_and_malformed_outboards() -> Res<()> {
    let (memory, _) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(memory);
    let tag = store
        .blobs()
        .add_bytes(b"stored".as_slice())
        .temp_tag()
        .await?;
    let absent = Hash::new(b"absent");
    for (hash, length, outboard) in [
        (tag.hash(), 7, vec![]),
        (tag.hash(), 6, vec![1]),
        (absent, 6, vec![1]),
    ] {
        let prepared = PreparedCiphertext {
            hash,
            length,
            outboard,
        };
        assert!(prepared.install(&store).await.is_err());
    }
    assert!(!store.blobs().has(absent).await?);
    store.shutdown().await?;
    Ok(())
}

// Interrupt a real import after its first verified leaf.
pub(crate) async fn import_prefix(store: &Store, bytes: &[u8]) -> Res<Hash> {
    use bao_tree::io::BaoContentItem;
    use bao_tree::io::mixed::EncodedItem;
    use futures::StreamExt;
    use iroh_blobs::api::proto::BlobStatus;

    let (memory, _) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let source = Store::from(memory);
    let length = bytes.len() as u64;
    let tag = source.blobs().add_bytes(bytes.to_vec()).temp_tag().await?;
    let hash = tag.hash();
    let import = store
        .blobs()
        .import_bao(hash, length.try_into()?, 4)
        .await?;
    let mut items = source
        .blobs()
        .export_bao(hash, bao_tree::ChunkRanges::all())
        .stream();
    while let Some(item) = items.next().await {
        match item {
            EncodedItem::Size(_) => continue,
            EncodedItem::Parent(parent) => import.tx.send(BaoContentItem::Parent(parent)).await?,
            EncodedItem::Leaf(leaf) => {
                import.tx.send(BaoContentItem::Leaf(leaf)).await?;
                break;
            }
            other => panic!("missing first leaf: {other:?}"),
        }
    }
    drop(import.tx);
    import.rx.await??;
    assert!(matches!(
        store.blobs().status(hash).await?,
        BlobStatus::Partial { .. }
    ));
    source.shutdown().await?;
    Ok(hash)
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_install_cannot_count_a_partial_file_as_stored() -> Res<()> {
    use iroh_blobs::api::proto::BlobStatus;
    use iroh_blobs::store::fs::FsStore;
    use iroh_blobs::store::fs::options::Options;

    let dir = tempfile::tempdir()?;
    let (fs, _) =
        FsStore::load_with_virtuals(dir.path().join("blobs.db"), Options::new(dir.path())).await?;
    let store = Store::from(fs);
    let bytes = vec![0x91; 40_000];
    let hash = import_prefix(&store, &bytes).await?;
    let length = bytes.len() as u64;
    let ob = PreOrderMemOutboard::create(&bytes, iroh_blobs::store::IROH_BLOCK_SIZE);
    let prepared = || PreparedCiphertext {
        hash,
        length,
        outboard: ob.data.clone(),
    };
    assert!(prepared().install(&store).await?.is_none());
    assert!(matches!(
        store.blobs().status(hash).await?,
        BlobStatus::Partial { .. }
    ));
    let completed = store.blobs().add_bytes(bytes).temp_tag().await?;
    let installed = prepared().install(&store).await?.unwrap();
    assert_eq!(installed.hash(), completed.hash());
    assert_eq!(store.sync_reader(hash).await?.unwrap().len(), length);
    store.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn prepared_install_replaces_a_memory_prefix_with_a_complete_virtual_source() -> Res<()> {
    // Unlike FsStore, MemStore allows a virtual entry to replace a partial
    // download. Only the provider serving the full ciphertext makes it usable.
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let roots = PairRoots::boot(runtime.ephemeral(&[])?).await?;
    let (memory, virtuals) =
        iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(memory);
    let provider = Arc::new(CipherBlobProvider::new());
    provider.register(&virtuals)?;
    let plain = vec![0x79; 40_000];
    let key = MasterKey::random();
    let encoding = EncodingParams::DEFAULT;
    let bytes =
        crate::encrypt::encrypt_with_rs(&key, &plain, encoding.record_size, encoding.padding);
    let hash = import_prefix(&store, &bytes).await?;
    let source = store.blobs().add_bytes(plain).temp_tag().await?;
    let installed = provider
        .install(&store, &roots, &key, source.hash(), encoding)
        .await?;
    assert_eq!(installed, hash);
    assert!(store.sync_reader(hash).await?.is_none());
    assert_eq!(store.get_bytes(hash).await?.as_ref(), bytes.as_slice());
    store.shutdown().await?;
    Ok(())
}

/// Provider name for the mid-stream-error source below. Deliberately not
/// [`PROVIDER_NAME`] so this test's entry can never be served by real
/// cipherblob machinery.
const FAILING_SOURCE: &str = "test-failing-source";

/// A virtual source that serves the first leaf window (offset 0) with the
/// real bytes and fails every later window read. `export_bao` surfaces
/// that as `Size` .. `Leaf` .. `Error` mid-stream - leaf 0 must serve
/// correctly, or its bao validation would fail before any leaf item is
/// emitted. Exactly the early producer exit that used to park the
/// install's spawned consumer on an EOF that could only arrive after the
/// join: the `c_tx`-ownership deadlock.
struct FailsAfterFirstLeaf {
    plain: Vec<u8>,
}

impl ReadBytesAt for FailsAfterFirstLeaf {
    fn read_bytes_at(&self, offset: u64, size: usize) -> io::Result<bytes::Bytes> {
        if offset == 0 && size > 0 {
            let end = size.min(self.plain.len());
            return Ok(bytes::Bytes::copy_from_slice(&self.plain[..end]));
        }
        Err(io::Error::other("mid-stream failure"))
    }
}

impl Provider for FailsAfterFirstLeaf {
    fn reader_for(&self, _hash: &Hash) -> Option<DynVirtualSource> {
        Some(Arc::new(FailsAfterFirstLeaf {
            plain: self.plain.clone(),
        }))
    }
}

/// The install producer must own its pipe writer: when the plaintext
/// export fails *mid-stream* (here: a virtual source that errors on the
/// second leaf read), every exit path from the producer future drops the
/// writer, the spawned consumer sees EOF and finishes, and
/// [`prepare_virtual_encrypted`] returns the export error promptly. With
/// the writer merely borrowed, the consumer parked on it until this
/// function returned - after the join - and the install hung forever.
/// The timeout is only a hang tripwire, generously bounded; the
/// assertion under test is a prompt `Err` naming the export failure.
#[tokio::test(flavor = "multi_thread")]
async fn install_fails_promptly_when_export_errors_mid_stream() -> Res<()> {
    let (mem, virtuals) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(mem);

    // 40_000 octets = more than the two 16 KiB bao leaves the scenario
    // needs (leaf 0 serves, a later leaf read errors mid-stream).
    const PLAIN_LEN: usize = 40_000;
    let plain = vec![0x11u8; PLAIN_LEN];
    let ob = PreOrderMemOutboard::create(&plain, iroh_blobs::store::IROH_BLOCK_SIZE);
    let p_hash: Hash = ob.root.into();
    store
        .blobs()
        .add_virtual_with_outboard(p_hash, plain.len() as u64, ob.data, FAILING_SOURCE)
        .await?;
    virtuals
        .register(
            FAILING_SOURCE,
            Arc::new(FailsAfterFirstLeaf {
                plain: plain.clone(),
            }),
        )
        .expect("registering the test provider cannot fail");

    let key = MasterKey::random();
    match tokio::time::timeout(
        std::time::Duration::from_secs(60),
        prepare_virtual_encrypted(&store, &key, p_hash, EncodingParams::DEFAULT),
    )
    .await
    {
        Err(_) => panic!(
            "install hung when the export failed mid-stream; \
                 this is the c_tx-ownership deadlock"
        ),
        Ok(Err(err)) => assert!(
            err.to_string().contains("export of"),
            "the failure must be the producer's export bail, not a different error: {err}"
        ),
        Ok(Ok(prepared)) => panic!(
            "a mid-stream export failure must not prepare a ciphertext: {}",
            prepared.hash
        ),
    }
    Ok(())
}
