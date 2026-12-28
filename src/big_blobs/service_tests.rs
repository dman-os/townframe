use big_cabinet_core::authority::AuthorityMessage;
use big_cabinet_core::dmeta::Uuid7;
use futures::StreamExt;
use futures::future::BoxFuture;
use iroh_blobs::HashAndFormat;
use iroh_blobs::store::virtual_blob::Provider as _;
use service_client_core_rs::transport::InlineRoute;
use service_client_core_rs::transport::Transport;
use service_utils_rs::CallOrigin;

use super::*;
use crate::encrypt::EncodingParams;
use crate::encrypt::MasterKey;
use crate::encrypt::Padding;
use crate::encrypt::encrypt_with_rs;
use crate::encrypt::has_pair_tags;
use crate::pair_roots::VirtualPair;

struct UnusedAuthority;

impl InlineRoute<AuthorityProtocol> for UnusedAuthority {
    fn route_inline(self: Arc<Self>, _: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async { panic!("local provenance recovery must not read remote metadata") })
    }
}

/// A filesystem store as a composition builds one, without the owner lock `big_blobs_native` adds:
/// what the restart tests here need is a store that outlives a service, not the lock.
pub(crate) async fn filesystem_storage(root: std::path::PathBuf) -> Res<Storage> {
    tokio::fs::create_dir_all(&root).await?;
    let (filesystem, virtuals) = iroh_blobs::store::fs::FsStore::load_with_virtuals(
        root.join("blobs.db"),
        iroh_blobs::store::fs::options::Options::new(&root),
    )
    .await?;
    Storage::new(Store::from(filesystem), &virtuals)
}

async fn reopen(
    runtime: &sqlite_rs::SqliteRuntime,
    directory: &std::path::Path,
) -> Res<(Blobs, StopToken, Database)> {
    let sql = runtime.database(directory.join("local.sqlite"), &[], "test_migrations");
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: filesystem_storage(directory.join("store")).await?,
        sql: sql.clone(),
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    Ok((blobs, stop, sql))
}

async fn ciphertext(store: &Store, hash: Hash) -> Res<Vec<u8>> {
    let mut export = store
        .blobs()
        .export_bao(hash, bao_tree::ChunkRanges::all())
        .stream();
    let mut bytes = Vec::new();
    while let Some(item) = export.next().await {
        match item {
            bao_tree::io::mixed::EncodedItem::Leaf(leaf) => bytes.extend_from_slice(&leaf.data),
            bao_tree::io::mixed::EncodedItem::Error(error) => {
                utils_rs::prelude::eyre::bail!("virtual ciphertext export failed: {error:?}");
            }
            _ => {}
        }
    }
    Ok(bytes)
}

/// A put streams its body into the store and answers the id the node hashed (ADR 042 §6): the
/// same one for the same bytes however they are chunked, a no-op when the node already holds
/// them, and a typed `TooLarge` when the body is over the limit, whether it says so up front or
/// only shows it while it streams.
#[tokio::test]
async fn a_put_is_authoritative_idempotent_and_refuses_an_item_over_the_limit() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: Storage::memory().unwrap(),
        sql: runtime.ephemeral(&[])?,
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    let chunked = |chunks: &[&'static [u8]]| {
        ByteBody::new(futures::stream::iter(
            chunks
                .iter()
                .map(|chunk| Ok(Bytes::from_static(chunk)))
                .collect::<Vec<_>>(),
        ))
    };
    let first = blobs
        .service
        .put(chunked(&[b"hello ", b"world"]), 64)
        .await
        .unwrap();
    assert_eq!(first.length_octets, 11);
    // The same bytes in one piece, and again: the same answer, no earlier `stat` needed.
    let whole = blobs
        .service
        .put(ByteBody::from_bytes(Bytes::from_static(b"hello world")), 64)
        .await
        .unwrap();
    assert_eq!(whole, first);
    assert_eq!(
        blobs.service.stat(&first.blob_id).await?,
        Some(first.clone())
    );

    let too_large = BlobsError::TooLarge { limit_octets: 10 };
    // A body that states its length is refused before it is read...
    let stated = ByteBody::from_bytes(Bytes::from_static(b"hello world"));
    assert_eq!(blobs.service.put(stated, 10).await.unwrap_err(), too_large);
    // ...and one that does not is refused once it has gone over.
    let unstated = chunked(&[b"hello ", b"world"]);
    assert_eq!(
        blobs.service.put(unstated, 10).await.unwrap_err(),
        too_large
    );
    // A body that fails mid-stream is that item's refusal, and nothing of it is held: the
    // store's importer waits forever on a failed source, so the service ends the stream itself.
    let failing = ByteBody::new(futures::stream::iter([
        Ok(Bytes::from_static(b"partial")),
        Err(std::io::Error::other("connection reset")),
    ]));
    let Err(BlobsError::Unreadable { reason }) = blobs.service.put(failing, 64).await else {
        panic!("a failed body is refused as unreadable");
    };
    assert!(reason.contains("connection reset"), "{reason}");
    assert!(
        blobs
            .service
            .stat(&BlobId::new(*iroh_blobs::Hash::new(b"partial").as_bytes()))
            .await?
            .is_none()
            || !blobs
                .service
                .ownership
                .contains(&BlobId::new(*iroh_blobs::Hash::new(b"partial").as_bytes()))
                .await?,
        "the partial body is not held"
    );
    // The service is released by `stop`, which waits for no handle to outlive it.
    drop(blobs);
    stop.stop().await;
    Ok(())
}

#[tokio::test]
async fn shutdown_recovers_pending_effects_after_service_handles_drop() -> Res<()> {
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    for storage in [
        Storage::memory().unwrap(),
        filesystem_storage(directory.path().join("store")).await?,
    ] {
        let sql = runtime.ephemeral(&[])?;
        let (blobs, stop) = boot(Config {
            upload_hold_grace: None,
            storage,
            sql: sql.clone(),
            authority: Client::new(Transport::direct(
                Arc::new(UnusedAuthority),
                CallOrigin::LocalNode,
            )),
            namespace: Namespace {
                namespace_id: Uuid7::new(),
                capability: CapId::from_bytes([7; 16]),
            },
        })
        .await?;
        let imported = blobs
            .service
            .import_stream(futures::stream::iter([Ok(Bytes::from_static(
                b"shutdown recovery",
            ))]))
            .await?;
        let id = imported.info.blob_id;
        let hash = Hash::from(id.to_bytes32());
        let ownership = blobs.service.ownership.clone();
        let store = blobs.service.store.clone();
        let service = Arc::downgrade(&blobs.service);
        sql.execute_batch(
            "CREATE TRIGGER fail_shutdown_effect_ack BEFORE DELETE ON big_blobs_byte_effects
             BEGIN SELECT RAISE(FAIL, 'injected shutdown effect ack failure'); END;",
        )
        .await?;
        let error = ownership.claim("mirror:shutdown", &[id]).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected shutdown effect ack failure")
        );
        sql.execute("DROP TRIGGER fail_shutdown_effect_ack", ())
            .await?;
        store.tags().delete(format!("owned:{hash}")).await?;
        assert!(store.tags().get(format!("owned:{hash}")).await?.is_none());
        assert_eq!(
            sql.query("SELECT digest FROM big_blobs_byte_effects", ())
                .await?
                .all::<String>()?,
            vec![id.to_string()]
        );
        drop(blobs);
        assert!(service.upgrade().is_some());
        assert!(store.blobs().has(hash).await?);
        stop.stop().await;
        assert!(service.upgrade().is_none());
        assert!(
            sql.query("SELECT digest FROM big_blobs_byte_effects", ())
                .await?
                .all::<String>()?
                .is_empty()
        );
        assert!(store.blobs().has(hash).await.is_err());
    }
    Ok(())
}

#[tokio::test]
async fn shutdown_drains_cancelled_publication_before_closing_store() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    // A publication writes through the hive's part store, so the service is on the hive's database.
    let hive = crate::test_hive::TestHive::open(&runtime, 108).await;
    let sql = hive.sql.clone();
    let parts = hive.parts().await;
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: Storage::memory().unwrap(),
        sql: sql.clone(),
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    let imported = blobs
        .service
        .import_stream(futures::stream::iter([Ok(Bytes::from_static(
            b"cancelled shutdown",
        ))]))
        .await?;
    let id = imported.info.blob_id;
    let hash = Hash::from(id.to_bytes32());
    let owner = imported.owner();
    let ownership = blobs.service.ownership.clone();
    let store = blobs.service.store.clone();
    let service = Arc::downgrade(&blobs.service);
    let (started, entered) = tokio::sync::oneshot::channel();
    let (resume, waiting) = tokio::sync::oneshot::channel();
    let mut publishing = Box::pin(ownership.publish(move |publication| {
        Box::pin(async move {
            started.send(()).unwrap();
            waiting.await?;
            publication
                .transaction(&parts, move |tx| {
                    Box::pin(async move { tx.release(&owner).await })
                })
                .await
        })
    }));
    assert!(futures::poll!(publishing.as_mut()).is_pending());
    entered.await?;
    drop((publishing, blobs));
    let mut stopping = Box::pin(stop.stop());
    assert!(futures::poll!(stopping.as_mut()).is_pending());
    assert!(service.upgrade().is_some());
    assert!(store.tags().get(format!("owned:{hash}")).await?.is_some());
    resume.send(()).unwrap();
    stopping.await;
    assert!(service.upgrade().is_none());
    assert!(
        sql.query("SELECT digest FROM big_blobs_byte_owners", ())
            .await?
            .all::<String>()?
            .is_empty()
    );
    assert!(
        sql.query("SELECT digest FROM big_blobs_byte_effects", ())
            .await?
            .all::<String>()?
            .is_empty()
    );
    assert!(store.blobs().has(hash).await.is_err());
    hive.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn complete_virtual_outboard_is_unavailable_after_final_owner_release() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[])?;
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: Storage::memory().unwrap(),
        sql: sql.clone(),
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    let service = &blobs.service;
    let (cipher, plain) = crate::encrypt::add_encrypted(
        &service.store,
        &service.provider,
        &service.roots,
        &MasterKey::random(),
        EncodingParams::DEFAULT,
        b"virtual availability is not outboard completeness",
    )
    .await?;
    let id = BlobId::new(*cipher.as_bytes());
    let plain_id = BlobId::new(*plain.as_bytes());
    service.ownership.claim("document:virtual", &[id]).await?;
    service.ownership.resolve_pair(&id).await?;
    service.ownership.claim("inventory:virtual", &[id]).await?;
    let info = service.stat(&id).await?.unwrap();
    service.ownership.release("document:virtual").await?;
    assert!(service.ownership.contains(&id).await?);
    assert!(service.ownership.contains(&plain_id).await?);
    assert_eq!(service.stat(&id).await?, Some(info.clone()));
    service.ownership.release("inventory:virtual").await?;
    assert!(!service.ownership.contains(&id).await?);
    assert!(!service.ownership.contains(&plain_id).await?);
    assert!(matches!(
        service.store.blobs().status(cipher).await?,
        BlobStatus::Complete { size } if size == info.length_octets
    ));
    assert!(service.store.blobs().sync_reader(cipher).await?.is_none());
    assert!(service.provider.reader_for(&cipher).is_none());
    assert!(!has_pair_tags(&service.store, cipher).await?);
    assert!(service.roots.virtual_pairs().await?.is_empty());
    assert!(service.roots.unresolved().await?.is_empty());
    assert!(service.stat(&id).await?.is_none());
    assert!(service.announce(id).await.is_err());
    assert!(service.stat(&plain_id).await?.is_some());
    service.ownership.recover().await?;
    assert!(service.stat(&id).await?.is_none());
    assert!(service.provider.reader_for(&cipher).is_none());
    stop.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn filesystem_provenance_restores_identical_ciphertext_until_last_owner_releases() -> Res<()>
{
    for padding in [Padding::Padme] {
        filesystem_provenance_restart_case(padding, false).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn filesystem_restart_installs_committed_provenance_before_final_release() -> Res<()> {
    for padding in [Padding::Padme] {
        filesystem_provenance_restart_case(padding, true).await?;
    }
    Ok(())
}

async fn filesystem_provenance_restart_case(
    padding: Padding,
    interrupted_install: bool,
) -> Res<()> {
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
    let plain = vec![0x5A; 3 * 4096 + 123];
    let plaintext = Hash::new(&plain);
    let tag = blobs
        .service
        .store
        .blobs()
        .add_bytes(plain.clone())
        .temp_tag()
        .await?;
    let key = MasterKey::random();
    let encoding = EncodingParams::new(4096, padding)?;
    let expected = encrypt_with_rs(&key, &plain, encoding.record_size, padding);
    let cipher = Hash::new(&expected);
    let id = BlobId::new(*cipher.as_bytes());
    let plain_id = BlobId::new(*plaintext.as_bytes());
    let source = serde_json::json!({
        "kind": "accepted-cipher-blob",
        "document": "fixture-document",
        "datum": "fixture-cipher",
        "heads": ["accepted-head"],
        "inventory": "selected-inventory",
    })
    .to_string();
    let pair = VirtualPair {
        cipher,
        plaintext,
        key,
        encoding,
        source: source.clone(),
        claimed_by: Some(("fixture-document".into(), "main".into())),
    };
    blobs
        .service
        .ownership
        .claim("document:plaintext", &[plain_id])
        .await?;
    let (blobs, stop, sql) = if interrupted_install {
        assert!(blobs.service.roots.record_virtual(&pair).await?);
        assert!(!blobs.service.store.blobs().has(cipher).await?);
        assert!(blobs.service.provider.reader_for(&cipher).is_none());
        assert!(!has_pair_tags(&blobs.service.store, cipher).await?);
        assert_eq!(blobs.service.roots.unresolved().await?.len(), 1);
        drop(tag);
        stop.stop().await;
        drop((blobs, sql));
        let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
        assert!(blobs.service.store.blobs().has(cipher).await?);
        assert!(blobs.service.provider.reader_for(&cipher).is_some());
        assert_eq!(ciphertext(&blobs.service.store, cipher).await?, expected);
        assert_eq!(blobs.service.roots.unresolved().await?.len(), 1);
        (blobs, stop, sql)
    } else {
        blobs
            .service
            .provider
            .register_local_pair(&blobs.service.store, &blobs.service.roots, pair)
            .await?
            .expect("the fixture's claim describes its own pair");
        drop(tag);
        (blobs, stop, sql)
    };
    blobs.service.ownership.claim("mirror:first", &[id]).await?;
    blobs
        .service
        .ownership
        .claim("mirror:second", &[id])
        .await?;
    blobs.service.ownership.resolve_pair(&id).await?;
    assert!(blobs.service.roots.unresolved().await?.is_empty());
    assert!(blobs.service.store.sync_reader(cipher).await?.is_none());
    assert_eq!(ciphertext(&blobs.service.store, cipher).await?, expected);
    assert_eq!(
        sql.query("SELECT source FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<String>()?,
        source
    );
    stop.stop().await;
    drop((blobs, sql));

    let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
    assert!(blobs.service.provider.reader_for(&cipher).is_some());
    assert!(blobs.service.roots.unresolved().await?.is_empty());
    assert!(blobs.service.store.sync_reader(cipher).await?.is_none());
    assert_eq!(ciphertext(&blobs.service.store, cipher).await?, expected);
    assert_eq!(
        sql.query("SELECT source FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<String>()?,
        source
    );
    blobs.service.ownership.release("mirror:first").await?;
    assert_eq!(ciphertext(&blobs.service.store, cipher).await?, expected);
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<i64>()?,
        1
    );
    blobs.service.ownership.release("mirror:second").await?;
    assert!(blobs.service.provider.reader_for(&cipher).is_none());
    assert!(blobs.service.stat(&id).await?.is_none());
    assert!(!has_pair_tags(&blobs.service.store, cipher).await?);
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<i64>()?,
        0
    );
    assert!(blobs.service.ownership.contains(&plain_id).await?);
    assert_eq!(
        blobs
            .service
            .store
            .blobs()
            .get_bytes(plaintext)
            .await?
            .as_ref(),
        plain
    );
    blobs
        .service
        .store
        .tags()
        .set(format!("ct:{cipher}"), HashAndFormat::raw(cipher))
        .await?;
    blobs
        .service
        .store
        .tags()
        .set(format!("pt:{cipher}"), HashAndFormat::raw(plaintext))
        .await?;
    stop.stop().await;
    drop((blobs, sql));

    let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
    assert!(blobs.service.provider.reader_for(&cipher).is_none());
    assert!(ciphertext(&blobs.service.store, cipher).await.is_err());
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<i64>()?,
        0
    );
    assert_eq!(
        blobs
            .service
            .store
            .blobs()
            .get_bytes(plaintext)
            .await?
            .as_ref(),
        plain
    );
    blobs
        .service
        .ownership
        .release("document:plaintext")
        .await?;
    stop.stop().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn filesystem_boot_discards_provenance_after_committed_last_release_before_effects() -> Res<()>
{
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
    let tag = blobs
        .service
        .store
        .blobs()
        .add_bytes(b"release pending on restart".as_slice())
        .temp_tag()
        .await?;
    let plain = tag.hash();
    let cipher = blobs
        .service
        .provider
        .install(
            &blobs.service.store,
            &blobs.service.roots,
            &MasterKey::random(),
            plain,
            EncodingParams::DEFAULT,
        )
        .await?;
    let id = BlobId::new(*cipher.as_bytes());
    blobs
        .service
        .ownership
        .claim("document:retention:restart", &[id])
        .await?;
    blobs.service.ownership.resolve_pair(&id).await?;
    drop(tag);
    stop.stop().await;
    drop(blobs);
    let tx = sql.begin_write().await?;
    tx.execute(
        "INSERT INTO big_blobs_byte_effects (digest) VALUES (?)",
        (id.to_string(),),
    )
    .await?;
    tx.execute(
        "DELETE FROM big_blobs_byte_owners WHERE digest = ?",
        (id.to_string(),),
    )
    .await?;
    tx.commit().await?;
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<i64>()?,
        1
    );
    sql.execute_batch(
        "CREATE TRIGGER require_provenance_drain_before_ownership_recovery
         BEFORE DELETE ON big_blobs_byte_dependencies
         WHEN EXISTS (SELECT 1 FROM big_blobs_virtual_pairs WHERE digest = OLD.digest)
         BEGIN
             SELECT RAISE(ABORT, 'ownership recovery preceded provenance drain');
         END;",
    )
    .await?;
    drop(sql);

    let (blobs, stop, sql) = reopen(&runtime, directory.path()).await?;
    assert!(blobs.service.provider.reader_for(&cipher).is_none());
    assert!(!has_pair_tags(&blobs.service.store, cipher).await?);
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
            .await?
            .one::<i64>()?,
        0
    );
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_byte_dependencies", ())
            .await?
            .one::<i64>()?,
        0
    );
    assert_eq!(
        sql.query("SELECT count(*) FROM big_blobs_byte_effects", ())
            .await?
            .one::<i64>()?,
        0
    );
    stop.stop().await;
    Ok(())
}

/// A drawer reach reads exactly the blobs pinned in an inventory the drawer names: any of its
/// inventories, whatever they are named, and nothing else.
#[tokio::test]
async fn a_drawer_reach_reads_exactly_the_blobs_its_inventories_pin() -> Res<()> {
    use big_cabinet_core::drawer::DrawerAccess;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[])?;
    crate::drawers::migrate(&sql).await?;
    let (admission, admission_stop) = crate::admission::Admission::boot(sql.clone()).await?;
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: Storage::memory().unwrap(),
        sql: sql.clone(),
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    let drawer = big_cabinet_core::DocId::new([1; 32]);
    let other_drawer = big_cabinet_core::DocId::new([2; 32]);
    let blob = |byte: u8| BlobId::new([byte; 32]);
    // Three inventories on `drawer` (the founding one and two named later) and one on `other_drawer`.
    for (owner, name, inventory, pinned) in [
        (&drawer, "main", [11; 32], blob(21)),
        (&drawer, "plaintext", [12; 32], blob(22)),
        (&drawer, "intxt-bob", [13; 32], blob(23)),
        (&other_drawer, "main", [14; 32], blob(24)),
    ] {
        let inventory = big_cabinet_core::DocId::new(inventory);
        sql.execute(
            "INSERT INTO big_blobs_drawer_inventories (drawer_id, name, doc_id) VALUES (?, ?, ?)",
            (owner.to_string(), name, inventory.to_string()),
        )
        .await?;
        admission
            .pins(
                &inventory,
                1,
                &std::collections::BTreeMap::from([(pinned, 5)]),
                true,
            )
            .await?;
    }
    // A doc the drawer does not name as an inventory pins nothing a handle may read.
    admission
        .pins(
            &big_cabinet_core::DocId::new([15; 32]),
            1,
            &std::collections::BTreeMap::from([(blob(25), 5)]),
            true,
        )
        .await?;

    let scope = |drawer_access: &[(&big_cabinet_core::DocId, DrawerAccess)]| BlobsScope {
        drawers: drawer_access
            .iter()
            .map(|(drawer, access)| ((*drawer).clone(), *access))
            .collect(),
        ..Default::default()
    };
    let reading = scope(&[(&drawer, DrawerAccess::Read)]);
    for held in [21, 22, 23] {
        blobs
            .service
            .authorize_read(&reading, &blob(held))
            .await
            .unwrap();
    }
    // Another drawer's blob, a blob of a doc no drawer names as an inventory, and an uninventoried blob.
    for refused in [24, 25, 99] {
        assert_eq!(
            blobs.service.authorize_read(&reading, &blob(refused)).await,
            Err(BlobsError::Denied),
            "blob {refused}"
        );
    }
    // A reach below `Read` reads nothing, and a named blob is read whatever the drawers.
    let relay = scope(&[(&drawer, DrawerAccess::Relay)]);
    assert_eq!(
        blobs.service.authorize_read(&relay, &blob(21)).await,
        Err(BlobsError::Denied)
    );
    let named = BlobsScope {
        read: std::collections::BTreeSet::from([blob(24)]),
        ..relay
    };
    blobs
        .service
        .authorize_read(&named, &blob(24))
        .await
        .unwrap();
    // Reaching both drawers reads both.
    let both = scope(&[
        (&drawer, DrawerAccess::Write),
        (&other_drawer, DrawerAccess::Read),
    ]);
    blobs
        .service
        .authorize_read(&both, &blob(24))
        .await
        .unwrap();

    drop(blobs);
    stop.stop().await;
    admission_stop.stop().await;
    Ok(())
}

/// A blob the node does not hold yet is waited for, and the wait ends with the call's deadline.
#[tokio::test]
async fn a_blob_that_is_not_local_is_waited_for_until_it_arrives_or_the_call_expires() -> Res<()> {
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let (blobs, stop, _sql) = reopen(&runtime, directory.path()).await?;
    let service = Arc::clone(&blobs.service);
    let bytes = b"arrives after the call began".to_vec();
    let blob_id = BlobId::new(*Hash::new(&bytes).as_bytes());

    let expiring = RequestContext::root().with_time_budget(std::time::Duration::from_millis(50));
    assert_eq!(
        service.local(&expiring, &blob_id).await.unwrap_err(),
        BlobsError::Context(method_core::ContextError::DeadlineExceeded)
    );

    let waiting = tokio::spawn({
        let service = Arc::clone(&service);
        async move { service.local(&RequestContext::root(), &blob_id).await }
    });
    // Whether the put lands before or after the waiter looks, it is found: the waiter reads the
    // feed's position before its first look.
    let info = service
        .put(ByteBody::from_bytes(Bytes::from(bytes)), MAX_PUT_OCTETS)
        .await
        .unwrap();
    assert_eq!(waiting.await.unwrap().unwrap(), info);

    drop(blobs);
    drop(service);
    stop.stop().await;
    Ok(())
}

/// A store that lost the bytes of an upload between runs (a browser evicted them): the upload
/// cannot be fetched again, so reading it answers `Lost` and not a plain absence. A blob the store
/// lost that nothing but a pin could want is an ordinary absence the workers fill.
#[tokio::test]
async fn an_upload_the_store_lost_answers_lost() -> Res<()> {
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let (blobs, stop, _) = reopen(&runtime, directory.path()).await?;
    let staged = blobs
        .service
        .put(
            ByteBody::from_bytes(Bytes::from_static(b"staged bytes")),
            64,
        )
        .await
        .unwrap();
    let held = Hash::from(staged.blob_id.to_bytes32());
    stop.stop().await;
    drop(blobs);

    // The second run has an empty store that reports the upload's hash (and one nobody holds) lost.
    let unheld = Hash::new(b"nobody holds this");
    let sql = runtime.database(
        directory.path().join("local.sqlite"),
        &[],
        "test_migrations",
    );
    let (blobs, stop) = boot(Config {
        upload_hold_grace: None,
        storage: Storage::memory()?.with_lost(vec![held, unheld]),
        sql,
        authority: Client::new(Transport::direct(
            Arc::new(UnusedAuthority),
            CallOrigin::LocalNode,
        )),
        namespace: Namespace {
            namespace_id: Uuid7::new(),
            capability: CapId::from_bytes([7; 16]),
        },
    })
    .await?;
    assert_eq!(blobs.lost_at_boot(), &[held, unheld]);
    assert_eq!(
        blobs.lost_digests(),
        &std::collections::HashSet::from([staged.blob_id, BlobId::new(*unheld.as_bytes())])
    );
    assert!(blobs.service.stat(&staged.blob_id).await?.is_none());
    assert_eq!(
        blobs
            .service
            .local(&RequestContext::root(), &staged.blob_id)
            .await
            .unwrap_err(),
        BlobsError::Lost,
        "the staged upload is not coming back"
    );
    // Nothing but a pin could hold the other: the call waits for the workers, as for any blob not
    // here yet, and so runs out its deadline.
    let expiring = RequestContext::root().with_time_budget(std::time::Duration::from_millis(50));
    assert!(matches!(
        blobs
            .service
            .local(&expiring, &BlobId::new(*unheld.as_bytes()))
            .await
            .unwrap_err(),
        BlobsError::Context(_)
    ));
    // Putting the bytes again is the owner re-putting: the blob is here and reads as any blob does.
    let again = blobs
        .service
        .put(
            ByteBody::from_bytes(Bytes::from_static(b"staged bytes")),
            64,
        )
        .await
        .unwrap();
    assert_eq!(again.blob_id, staged.blob_id);
    assert!(
        blobs
            .service
            .local(&RequestContext::root(), &staged.blob_id)
            .await
            .is_ok()
    );
    stop.stop().await;
    Ok(())
}

struct ScopedReadAuthority {
    namespace_id: Uuid7,
    actor_id: Uuid7,
    capability: CapId,
    scope: std::sync::Mutex<BlobsScope>,
}

impl InlineRoute<AuthorityProtocol> for ScopedReadAuthority {
    fn route_inline(self: Arc<Self>, message: AuthorityMessage) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            match message {
                AuthorityMessage::InspectCapability(message) => {
                    let answer = if message.inner.params.capability == self.capability {
                        let scope = self.scope.lock().expect("scope lock").clone();
                        let bound = serde_json::json!({
                            "scope": scope,
                            "originatingActor": null,
                        });
                        Ok(Capability {
                            capability_id: self.capability,
                            object: format!("{SCOPE_PREFIX}{bound}"),
                            rights: Rights::USE,
                            issuer_id: self.namespace_id,
                            subject: Some(self.actor_id),
                        }
                        .into())
                    } else {
                        Err(AuthorityServiceError::InvalidCapability)
                    };
                    message.tx.send(answer).await.unwrap();
                }
                AuthorityMessage::ResolveActor(message) => {
                    let answer = if message.inner.params.actor_id == self.actor_id {
                        Ok(big_cabinet_core::authority::Actor {
                            actor_id: self.actor_id,
                            url: "actor://test".to_owned(),
                            public_key: big_cabinet_core::dmeta::MultibaseKey::try_from(
                                [3u8; 32].as_slice(),
                            )
                            .expect("32-byte test key"),
                            certificate: big_cabinet_core::dmeta::Bytes::default(),
                            parent_actor_id: None,
                        }
                        .into())
                    } else {
                        Err(AuthorityServiceError::ActorNotFound)
                    };
                    message.tx.send(answer).await.unwrap();
                }
                AuthorityMessage::RetractCapability(message) => {
                    message.tx.send(Ok(().into())).await.unwrap();
                }
                _ => panic!("ReadBlob authorization only inspects capabilities and actors"),
            }
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_chunk_stored_and_virtual_blobs_stream_and_slice_in_read_chunks() -> Res<()> {
    let directory = tempfile::tempdir()?;
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let tail = 137_913usize;
    let stored_len = 2 * READ_CHUNK_OCTETS + tail;
    let stored_bytes: Vec<u8> = (0..stored_len)
        .map(|index| ((index.wrapping_mul(31) ^ (index >> 11)) & 0xff) as u8)
        .collect();
    let plain_bytes: Vec<u8> = (0..(2 * READ_CHUNK_OCTETS + 49_151))
        .map(|index| ((index.wrapping_mul(17) ^ (index >> 9) ^ 0x5a) & 0xff) as u8)
        .collect();

    for (case, storage) in [
        ("memory", Storage::memory()?),
        (
            "filesystem",
            filesystem_storage(directory.path().join("store")).await?,
        ),
    ] {
        let sql = runtime.ephemeral(&[])?;
        let namespace_id = Uuid7::new();
        let capability = CapId::from_bytes([19; 16]);
        let authority = Arc::new(ScopedReadAuthority {
            namespace_id,
            actor_id: Uuid7::new(),
            capability,
            scope: std::sync::Mutex::new(BlobsScope::default()),
        });
        let (blobs, stop) = boot(Config {
            upload_hold_grace: None,
            storage,
            sql,
            authority: Client::new(Transport::direct(
                Arc::clone(&authority),
                CallOrigin::LocalNode,
            )),
            namespace: Namespace {
                namespace_id,
                capability: CapId::from_bytes([7; 16]),
            },
        })
        .await?;

        let stored = blobs
            .service
            .put(
                ByteBody::from_bytes(Bytes::from(stored_bytes.clone())),
                MAX_PUT_OCTETS,
            )
            .await
            .unwrap();
        assert_eq!(stored.length_octets, stored_bytes.len() as u64, "{case}");

        let (plain_tag, plain_hash) = crate::encrypt::ensure_stored(
            &blobs.service.store,
            futures::stream::iter([Ok::<_, std::io::Error>(Bytes::from(plain_bytes.clone()))]),
        )
        .await?;
        let plain_id = BlobId::new(*plain_hash.as_bytes());
        blobs
            .service
            .ownership
            .claim("document:plaintext", &[plain_id])
            .await?;
        let key = MasterKey::random();
        let padding = Padding::Padme;
        let encoding = EncodingParams::new(4096, padding)?;
        let expected_cipher = encrypt_with_rs(&key, &plain_bytes, encoding.record_size, padding);
        assert!(expected_cipher.len() > 2 * READ_CHUNK_OCTETS, "{case}");
        let cipher_hash = Hash::new(&expected_cipher);
        let cipher_id = BlobId::new(*cipher_hash.as_bytes());
        let pair = VirtualPair {
            cipher: cipher_hash,
            plaintext: plain_hash,
            key,
            encoding,
            source: serde_json::json!({
                "kind": "accepted-cipher-blob",
                "document": "fixture-document",
                "datum": "fixture-cipher",
                "heads": ["accepted-head"],
                "inventory": "selected-inventory",
            })
            .to_string(),
            claimed_by: Some(("fixture-document".into(), "main".into())),
        };
        blobs
            .service
            .provider
            .register_local_pair(&blobs.service.store, &blobs.service.roots, pair)
            .await?
            .expect("the fixture's claim describes its own pair");
        drop(plain_tag);
        assert!(
            blobs
                .service
                .store
                .blobs()
                .sync_reader(cipher_hash)
                .await?
                .is_none(),
            "{case}: virtual ciphertext holds no raw stored bytes"
        );
        assert!(
            blobs.service.provider.reader_for(&cipher_hash).is_some(),
            "{case}"
        );

        authority.scope.lock().expect("scope lock").read =
            std::collections::BTreeSet::from([stored.blob_id, cipher_id]);

        for (label, blob_id, expected) in [
            ("stored", stored.blob_id, stored_bytes.as_slice()),
            ("virtual", cipher_id, expected_cipher.as_slice()),
        ] {
            // `read_all` enforces `max_octets` and reads multi-chunk stored and virtual blobs whole.
            assert!(
                blobs
                    .service
                    .read_all(&blob_id, (expected.len() - 1) as u64)
                    .await
                    .is_err(),
                "{case}/{label}"
            );
            assert_eq!(
                blobs
                    .service
                    .read_all(&blob_id, expected.len() as u64)
                    .await?
                    .as_deref(),
                Some(expected),
                "{case}/{label}"
            );

            // Full `ReadBlob` streams `READ_CHUNK_OCTETS` chunks plus the trailing remainder.
            let mut body = blobs
                .read(RequestContext::root(), capability, blob_id, None)
                .await
                .unwrap();
            assert_eq!(body.length, Some(expected.len() as u64), "{case}/{label}");
            assert_eq!(body.span, None, "{case}/{label}");
            let mut chunks = Vec::new();
            while let Some(chunk) = body.next().await {
                chunks.push(chunk?);
            }
            let mut expected_sizes = vec![READ_CHUNK_OCTETS; expected.len() / READ_CHUNK_OCTETS];
            if expected.len() % READ_CHUNK_OCTETS != 0 {
                expected_sizes.push(expected.len() % READ_CHUNK_OCTETS);
            }
            assert_eq!(
                chunks.iter().map(Bytes::len).collect::<Vec<_>>(),
                expected_sizes,
                "{case}/{label}"
            );
            let mut assembled = Vec::with_capacity(expected.len());
            for chunk in &chunks {
                assembled.extend_from_slice(chunk);
            }
            assert_eq!(assembled, expected, "{case}/{label}");

            // Byte-range `ReadBlob` across chunk and record boundaries streams exact window slices.
            let start = (READ_CHUNK_OCTETS - 4_321) as u64;
            let range_len = READ_CHUNK_OCTETS + 8_765;
            let end = start + range_len as u64 - 1;
            let mut ranged = blobs
                .read(
                    RequestContext::root(),
                    capability,
                    blob_id,
                    Some(method_core::ByteRange::Between { start, end }),
                )
                .await
                .unwrap();
            assert_eq!(ranged.length, Some(range_len as u64), "{case}/{label}");
            assert_eq!(
                ranged.span,
                Some(ByteSpan {
                    start,
                    total: expected.len() as u64,
                }),
                "{case}/{label}"
            );
            let mut range_chunks = Vec::new();
            while let Some(chunk) = ranged.next().await {
                range_chunks.push(chunk?);
            }
            assert_eq!(
                range_chunks.iter().map(Bytes::len).collect::<Vec<_>>(),
                vec![READ_CHUNK_OCTETS, 8_765],
                "{case}/{label}"
            );
            let mut range_assembled = Vec::with_capacity(range_len);
            for chunk in &range_chunks {
                range_assembled.extend_from_slice(chunk);
            }
            assert_eq!(
                range_assembled,
                &expected[start as usize..=end as usize],
                "{case}/{label}"
            );
        }

        drop(blobs);
        stop.stop().await;
    }
    Ok(())
}
