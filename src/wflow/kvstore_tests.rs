use sqlite_rs::QueryExecutor;
use wflow_core::kvstore::tests::test_kv_store_concurrency;
use wflow_core::kvstore::tests::test_kv_store_impl;

use super::*;

#[tokio::test]
async fn test_sqlite_kvstore() -> Res<()> {
    let db = sqlite_rs::test_support::db(&[])?;
    let factory = SqliteKvFactory::boot(db.clone()).await?;
    let store = factory.open_store("test_kv").await?;
    let store_dyn = Arc::new(store);
    test_kv_store_impl(Arc::clone(&store_dyn) as _).await?;
    test_kv_store_concurrency(store_dyn).await
}

#[tokio::test]
async fn old_values_and_quoted_tables() -> Res<()> {
    let db = sqlite_rs::test_support::db(&[])?;
    let factory = SqliteKvFactory::boot(db.clone()).await?;
    let first = factory.open_store("test-kv").await?;
    let second = factory.open_store("select").await?;
    let reopened = factory.open_store("test-kv").await?;
    drop(factory);

    let key: Arc<[u8]> = b"'\0; DROP TABLE test_kv; --".as_slice().into();
    let value: Arc<[u8]> = b"\0\xff'value".as_slice().into();
    let empty: Arc<[u8]> = [].as_slice().into();
    assert_eq!(first.del(&key).await?, None);
    assert_eq!(first.set(Arc::clone(&key), Arc::clone(&value)).await?, None);
    assert_eq!(second.get(&key).await?, None);
    assert_eq!(reopened.get(&key).await?, Some(Arc::clone(&value)));
    assert_eq!(
        reopened.set(Arc::clone(&key), Arc::clone(&empty)).await?,
        Some(value)
    );
    assert_eq!(first.del(&key).await?, Some(empty));
    assert_eq!(reopened.get(&key).await?, None);
    assert_eq!(reopened.del(&key).await?, None);
    Ok(())
}

#[tokio::test]
async fn increment_errors_preserve_value_and_version() -> Res<()> {
    let db = sqlite_rs::test_support::db(&[])?;
    let factory = SqliteKvFactory::boot(db.clone()).await?;
    let store = factory.open_store("test_kv").await?;
    let key: Arc<[u8]> = b"counter".as_slice().into();
    for (value, delta, expected_error) in [
        (vec![1, 2, 3], 1, "value is not a i64: byte len 3 != 8"),
        (
            i64::MAX.to_le_bytes().to_vec(),
            1,
            "i64 overflow in increment",
        ),
        (
            i64::MIN.to_le_bytes().to_vec(),
            -1,
            "i64 overflow in increment",
        ),
    ] {
        assert_eq!(
            store.set(Arc::clone(&key), value.as_slice().into()).await?,
            None
        );
        let guard = store.new_cas(&key).await?;
        let error = store.increment(&key, delta).await.unwrap_err();
        assert_eq!(error.to_string(), expected_error);
        assert_eq!(
            db.query(
                "SELECT value, version FROM test_kv WHERE key = ?",
                (key.as_ref(),)
            )
            .await?
            .one::<(Vec<u8>, i64)>()?,
            (value, 1)
        );
        guard.swap(0_i64.to_le_bytes().as_slice().into()).await??;
        assert_eq!(store.increment(&key, 1).await?, 1);
        assert_eq!(
            store.del(&key).await?,
            Some(1_i64.to_le_bytes().as_slice().into())
        );
    }
    Ok(())
}

#[tokio::test]
async fn failed_writes_roll_back_changes_and_release_transaction() -> Res<()> {
    let db = sqlite_rs::test_support::db(&[])?;
    let factory = SqliteKvFactory::boot(db.clone()).await?;
    let store = factory.open_store("test_kv").await?;
    let key: Arc<[u8]> = b"counter".as_slice().into();
    let value: Arc<[u8]> = 7_i64.to_le_bytes().as_slice().into();
    assert_eq!(store.set(Arc::clone(&key), Arc::clone(&value)).await?, None);
    db.execute_batch(
        "CREATE TABLE audit (operation TEXT NOT NULL);
             CREATE TRIGGER fail_insert AFTER INSERT ON test_kv BEGIN
                 INSERT INTO audit VALUES ('insert');
                 SELECT RAISE(FAIL, 'forced write failure');
             END;
             CREATE TRIGGER fail_update AFTER UPDATE ON test_kv BEGIN
                 INSERT INTO audit VALUES ('update');
                 SELECT RAISE(FAIL, 'forced write failure');
             END;
             CREATE TRIGGER fail_delete AFTER DELETE ON test_kv BEGIN
                 INSERT INTO audit VALUES ('delete');
                 SELECT RAISE(FAIL, 'forced write failure');
             END;",
    )
    .await?;

    #[derive(Debug)]
    enum Operation {
        Set,
        Delete,
        Increment,
        SwapExisting,
        SwapMissing,
    }
    for operation in [
        Operation::Set,
        Operation::Delete,
        Operation::Increment,
        Operation::SwapExisting,
        Operation::SwapMissing,
    ] {
        let result = match operation {
            Operation::Set => store
                .set(Arc::clone(&key), b"replacement".as_slice().into())
                .await
                .map(|_| ()),
            Operation::Delete => store.del(&key).await.map(|_| ()),
            Operation::Increment => store.increment(&key, 1).await.map(|_| ()),
            Operation::SwapExisting => store
                .new_cas(&key)
                .await?
                .swap(b"replacement".as_slice().into())
                .await
                .map(|_| ()),
            Operation::SwapMissing => store
                .new_cas(b"missing")
                .await?
                .swap(b"replacement".as_slice().into())
                .await
                .map(|_| ()),
        };
        let error = result.unwrap_err();
        assert!(
            error.to_string().contains("forced write failure"),
            "{operation:?}: {error}"
        );
        let tx = db.begin_write().await?;
        assert_eq!(
            tx.query("SELECT key, value, version FROM test_kv", ())
                .await?
                .all::<(Vec<u8>, Vec<u8>, i64)>()?,
            vec![(key.to_vec(), value.to_vec(), 1)],
            "{operation:?}"
        );
        assert_eq!(
            tx.query("SELECT count(*) FROM audit", ())
                .await?
                .one::<i64>()?,
            0,
            "{operation:?}"
        );
        tx.commit().await?;
    }

    db.execute_batch(
        "DROP TRIGGER fail_insert; DROP TRIGGER fail_update; DROP TRIGGER fail_delete;",
    )
    .await?;
    store
        .new_cas(&key)
        .await?
        .swap(Arc::clone(&value))
        .await??;
    assert_eq!(store.increment(&key, 1).await?, 8);
    assert_eq!(
        store.del(&key).await?,
        Some(8_i64.to_le_bytes().as_slice().into())
    );
    store
        .new_cas(&key)
        .await?
        .swap(Arc::clone(&value))
        .await??;
    assert_eq!(store.get(&key).await?, Some(value));
    Ok(())
}

#[tokio::test]
async fn shared_database_factories_serialize_increment_and_cas() -> Res<()> {
    let db = sqlite_rs::test_support::db(&[])?;
    let first_factory = SqliteKvFactory::boot(db.clone()).await?;
    let second_factory = SqliteKvFactory::boot(db.clone()).await?;
    let first = first_factory.open_store("test_kv").await?;
    let second = second_factory.open_store("test_kv").await?;
    drop(first_factory);
    drop(second_factory);

    let increment = |store: SqliteKvStore| async move {
        for _ in 0..32 {
            store.increment(b"counter", 1).await?;
        }
        eyre::Ok(())
    };
    tokio::try_join!(increment(first.clone()), increment(second.clone()))?;
    assert_eq!(
        first.get(b"counter").await?,
        Some(64_i64.to_le_bytes().as_slice().into())
    );
    assert_eq!(
        db.query(
            "SELECT version FROM test_kv WHERE key = ?",
            (b"counter".as_slice(),)
        )
        .await?
        .one::<i64>()?,
        64
    );

    let key: Arc<[u8]> = b"cas".as_slice().into();
    for expected in [None, Some(b"winner".as_slice().into())] {
        let first_guard = first.new_cas(&key).await?;
        let second_guard = second.new_cas(&key).await?;
        assert_eq!(first_guard.current(), expected);
        assert_eq!(second_guard.current(), expected);
        let (first_result, second_result) = tokio::try_join!(
            first_guard.swap(b"winner".as_slice().into()),
            second_guard.swap(b"winner".as_slice().into()),
        )?;
        let refreshed = match (first_result, second_result) {
            (Ok(()), Err(CasError::CasFailed(guard)))
            | (Err(CasError::CasFailed(guard)), Ok(())) => guard,
            results => panic!("expected one CAS winner, got {results:?}"),
        };
        assert_eq!(refreshed.current(), Some(b"winner".as_slice().into()));
        refreshed.swap(b"winner".as_slice().into()).await??;
    }
    let guard = first.new_cas(&key).await?;
    assert_eq!(second.del(&key).await?, Some(b"winner".as_slice().into()));
    let Err(CasError::CasFailed(refreshed)) = guard.swap(b"stale".as_slice().into()).await? else {
        panic!("expected CAS failure after deletion");
    };
    assert_eq!(refreshed.current(), None);
    refreshed.swap(b"recreated".as_slice().into()).await??;
    assert_eq!(
        second.get(&key).await?,
        Some(b"recreated".as_slice().into())
    );
    Ok(())
}
