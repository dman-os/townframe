use super::*;

use crate::encrypt::RECORD_SIZE;
use crate::encrypt::encrypt_with_rs;

use crate::encrypt::Padding;

#[tokio::test(flavor = "multi_thread")]
async fn prepared_pair_keeps_and_roots_ciphertext_downloaded_before_install() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let roots = PairRoots::boot(runtime.ephemeral(&[])?).await?;
    let (memory, virtuals) =
        iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(memory);
    let provider = Arc::new(CipherBlobProvider::new());
    provider.register(&virtuals)?;
    let plain = vec![0x37; 40_000];
    let key = MasterKey::random();
    let encoding = EncodingParams::new(4096, Padding::Padme)?;
    let expected = encrypt_with_rs(&key, &plain, 4096, Padding::Padme);
    let source = store.blobs().add_bytes(plain).temp_tag().await?;
    let plaintext = source.hash();
    let prepared = prepare_virtual_encrypted(&store, &key, plaintext, encoding).await?;
    let cipher = prepared.hash;
    assert!(!store.blobs().has(cipher).await?);
    // Inventory finishes after preparation but before the document claim is installed.
    let download = store.blobs().add_bytes(expected.clone()).temp_tag().await?;
    assert_eq!(download.hash(), cipher);
    let pair = VirtualPair {
        cipher,
        plaintext,
        key,
        encoding,
        source: serde_json::json!({"kind": "local"}).to_string(),
        claimed_by: None,
    };
    provider
        .register_prepared_pair(&store, &roots, pair, Some(prepared))
        .await?
        .unwrap();
    drop((source, download));
    for (prefix, hash) in [("ct", cipher), ("pt", plaintext)] {
        assert_eq!(
            store
                .tags()
                .get(format!("{prefix}:{cipher}"))
                .await?
                .unwrap()
                .hash,
            hash
        );
    }
    assert!(
        store.sync_reader(cipher).await?.is_some(),
        "must remain stored, not virtual"
    );
    assert_eq!(store.get_bytes(cipher).await?.as_ref(), expected.as_slice());
    assert!(provider.pairs.read().unwrap().contains_key(&cipher));
    store.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn provenance_failure_never_registers_or_roots_a_virtual_pair() -> Res<()> {
    for rejected_table in ["big_blobs_virtual_pairs", "blob_pair_root"] {
        let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
        let sql = runtime.ephemeral(&[])?;
        let roots = PairRoots::boot(sql.clone()).await?;
        sqlite_rs::Sql::new("CREATE TRIGGER reject_virtual_provenance BEFORE INSERT ON ")
            .ident(rejected_table)
            .push(" BEGIN SELECT RAISE(ABORT, 'rejected local provenance'); END;")
            .execute(&sql)
            .await?;
        let (memory, virtuals) =
            iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
        let store = Store::from(memory);
        let provider = Arc::new(CipherBlobProvider::new());
        provider.register(&virtuals)?;
        let tag = store
            .blobs()
            .add_bytes(b"local durable provenance".as_slice())
            .temp_tag()
            .await?;
        let key = MasterKey::random();
        let expected = encrypt_with_rs(&key, b"local durable provenance", 4096, Padding::Padme);
        let cipher = Hash::new(&expected);
        let encoding = EncodingParams::new(4096, Padding::Padme)?;
        for path in ["accepted", "local", "local-document"] {
            let result = match path {
                "accepted" => {
                    provider
                        .register_pair_with_provenance(
                            &store,
                            &roots,
                            cipher,
                            &key,
                            tag.hash(),
                            encoding,
                            "accepted-document",
                            "main",
                        )
                        .await
                }
                "local" => provider
                    .install(&store, &roots, &key, tag.hash(), encoding)
                    .await
                    .map(|_| ()),
                "local-document" => provider
                    .install_with_provenance(
                        &store,
                        &roots,
                        &key,
                        tag.hash(),
                        encoding,
                        "local-document",
                        "main",
                    )
                    .await
                    .map(|_| ()),
                _ => unreachable!(),
            };
            let error = result.unwrap_err();
            assert!(error.to_string().contains("rejected local provenance"));
            assert!(
                !store.blobs().has(cipher).await?,
                "{path} installed before provenance"
            );
            assert!(!provider.pairs.read().unwrap().contains_key(&cipher));
            assert!(!crate::encrypt::has_pair_tags(&store, cipher).await?);
            assert!(roots.unresolved().await?.is_empty());
            assert_eq!(
                sql.query("SELECT count(*) FROM big_blobs_virtual_pairs", ())
                    .await?
                    .one::<i64>()?,
                0
            );
        }
        store.shutdown().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn accepted_digest_mismatch_never_installs_or_records_a_virtual_pair() -> Res<()> {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[])?;
    let roots = PairRoots::boot(sql).await?;
    let (memory, virtuals) =
        iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(memory);
    let provider = Arc::new(CipherBlobProvider::new());
    provider.register(&virtuals)?;
    let plain = b"accepted digest mismatch";
    let tag = store.blobs().add_bytes(plain.as_slice()).temp_tag().await?;
    let key = MasterKey::random();
    let encoding = EncodingParams::new(4096, Padding::Padme)?;
    let actual = Hash::new(encrypt_with_rs(
        &key,
        plain,
        encoding.record_size,
        encoding.padding,
    ));
    let accepted = Hash::new(b"different accepted ciphertext");
    let error = provider
        .register_pair_with_provenance(
            &store,
            &roots,
            accepted,
            &key,
            tag.hash(),
            encoding,
            "accepted-document",
            "main",
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("differs from accepted digest"));
    assert!(!store.blobs().has(actual).await?);
    assert!(!store.blobs().has(accepted).await?);
    assert!(provider.pairs.read().unwrap().is_empty());
    assert!(roots.virtual_pairs().await?.is_empty());
    assert!(roots.unresolved().await?.is_empty());
    store.shutdown().await?;
    Ok(())
}

/// The store's bao leaf size: the granularity its export path reads the
/// ciphertext at, and therefore the reads a server actually issues.
/// `iroh_blobs::store::IROH_BLOCK_SIZE` is chunk-log 4, so 2^14 octets.
const BAO_LEAF_SIZE: usize = 16 * 1024;

/// Serving must not re-encrypt what it just encrypted: bao leaf reads are
/// 16 KiB against 64 KiB records, so consecutive leaf reads land in the
/// record just encrypted. Without the cache every leaf read re-encrypts
/// each record it overlaps and re-reads its plaintext - 4x the encryption
/// work and 4x the plaintext I/O for the same window. Pinned by counting
/// the encryptions the pair actually performs.
#[tokio::test(flavor = "multi_thread")]
async fn record_cache_avoids_re_encrypting() -> Res<()> {
    let (store, _virtuals) =
        iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    let store = Store::from(store);
    let key = MasterKey::random();
    // Spans three records, so record 1 is a full, non-final frame under
    // both padding policies.
    let plain = vec![0x5Au8; 2 * (RECORD_SIZE as usize) + 17];
    let p_hash = Hash::new(&plain);
    let _p_tag = store.blobs().add_bytes(plain.clone()).temp_tag().await?;
    let reader = store
        .sync_reader(p_hash)
        .await?
        .expect("the stored plaintext has a reader");
    let encryptions = |p: &PlainPair| p.encryptions.load(Ordering::Relaxed);

    for padding in [Padding::Padme] {
        let expected = encrypt_with_rs(&key, &plain, RECORD_SIZE, padding);
        let rec_len = RECORD_SIZE as usize;
        let start = HEADER_LEN + rec_len;

        // One entry is enough because reads arrive in offset order, so the
        // cache must never change the bytes it serves.
        let encoding = EncodingParams {
            padding,
            ..EncodingParams::DEFAULT
        };
        let pair = PlainPair::new(&key, p_hash, reader.clone(), encoding);
        assert_eq!(pair.record(1)?, &expected[start..start + rec_len]);
        assert_eq!(encryptions(&pair), 1);
        assert_eq!(
            pair.record(1)?,
            &expected[start..start + rec_len],
            "a repeat read must be the cached bytes"
        );
        assert_eq!(encryptions(&pair), 1, "a repeat read must not re-encrypt");
        // Reading another record evicts; the evicted record is recomputed
        // when it is asked for again.
        let _evictor = pair.record(0)?;
        assert_eq!(encryptions(&pair), 2);
        assert_eq!(pair.record(1)?, &expected[start..start + rec_len]);
        assert_eq!(encryptions(&pair), 3);

        // Sweep the whole ciphertext in store-sized bao leaves: every
        // record is encrypted exactly once, however many leaves it spans.
        let pair = Arc::new(PlainPair::new(&key, p_hash, reader.clone(), encoding));
        let src = CipherSource {
            pair: Arc::clone(&pair),
        };
        let total = expected.len() as u64;
        let mut off = 0;
        while off < total {
            let got = src.read_window(off, BAO_LEAF_SIZE)?;
            assert_eq!(
                got.as_ref(),
                &expected[off as usize..off as usize + got.len()],
                "leaf read at {off} under {padding:?}"
            );
            assert!(!got.is_empty());
            off += got.len() as u64;
        }
        assert_eq!(
            encryptions(&pair),
            pair.n_records,
            "serving must encrypt each record once, not once per leaf read"
        );
    }
    Ok(())
}
