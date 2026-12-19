//! A row that is kept again: what the `INSERT ... ON CONFLICT` sites of the store do with a
//! conflict. A value kept under its digest must carry the bytes that are held, and a key kept
//! again for content must be the key that is held; anything else is a bug in the caller and fails
//! loudly rather than keeping either side.

use std::sync::Arc;

use futures::executor::block_on;
use sqlite_rs::Executor;
use sqlite_rs::IntoValue;
use sqlite_rs::QueryExecutor;
use sqlite_rs::SqlValue;

use super::POOL;
use super::Store;
use super::content_key;
use super::fresh_store;
use crate::session::UPSERT_CGKA_OP;
use crate::session::UPSERT_PENDING_EVENT;
use crate::session::UPSERT_PREKEY_OP;

async fn total_changes(tx: &impl QueryExecutor) -> i64 {
    tx.query("SELECT total_changes()", ())
        .await
        .unwrap()
        .one()
        .unwrap()
}

fn blobs<const N: usize>(values: [Vec<u8>; N]) -> Vec<SqlValue> {
    values.into_iter().map(IntoValue::into_value).collect()
}

/// Keep `values` under the statement of a store site, as a caller whose digest does not identify
/// its bytes would.
async fn forge(
    tx: &impl Executor,
    table: &str,
    columns: &str,
    upsert: &str,
    values: Vec<SqlValue>,
) {
    let marks = (1..=values.len())
        .map(|n| format!("?{n}"))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("INSERT INTO {table} ({columns}) VALUES ({marks}){upsert}");
    tx.execute(&sql, values.as_slice()).await.unwrap();
}

async fn forged_conflict_fails(
    tx: &impl Executor,
    table: &str,
    columns: &str,
    upsert: &str,
    held: (Vec<u8>, Vec<u8>, Vec<u8>),
) {
    let (key, digest, bytes) = held;
    let marks = "?1, ?2, ?3";
    let mut other = bytes.clone();
    other.push(0);
    let sql = format!("INSERT INTO {table} ({columns}) VALUES ({marks}){upsert}");
    let err = tx
        .execute(&sql, blobs([key.clone(), digest.clone(), other]).as_slice())
        .await
        .expect_err("a digest kept again with different bytes is refused");
    assert!(
        err.to_string().contains("different bytes"),
        "{table}: {err}"
    );
    // The same bytes again are fine, and the row is what it was.
    forge(tx, table, columns, upsert, blobs([key, digest, bytes])).await;
}

#[test]
fn a_value_kept_again_with_its_own_bytes_writes_nothing() {
    block_on(async {
        let (db, store) = fresh_store();
        let pool = &*POOL;
        let ops: Vec<_> = pool.key_ops.iter().map(|(_, op)| Arc::clone(op)).collect();
        let cgka: Vec<_> = pool.cgka_ops.iter().map(|(_, op)| Arc::clone(op)).collect();
        let tx = db.begin_write().await.unwrap();
        let s = store.session(&tx);
        s.append_prekey_ops(pool.individuals[0], &ops)
            .await
            .unwrap();
        s.append_cgka_ops(pool.docs[0], &cgka[..1]).await.unwrap();
        s.put_pending_events(&pool.events).await.unwrap();
        let epoch = s.doc_epoch(pool.docs[0]).await.unwrap();
        let count = s.total_op_count().await.unwrap();
        let before = total_changes(&tx).await;

        s.append_prekey_ops(pool.individuals[0], &ops)
            .await
            .unwrap();
        s.append_cgka_ops(pool.docs[0], &cgka[..1]).await.unwrap();
        s.put_pending_events(&pool.events).await.unwrap();

        assert_eq!(total_changes(&tx).await, before, "a re-keep wrote a row");
        assert_eq!(s.doc_epoch(pool.docs[0]).await.unwrap(), epoch);
        assert_eq!(s.total_op_count().await.unwrap(), count);
    });
}

#[test]
fn a_digest_kept_again_with_different_bytes_is_refused() {
    block_on(async {
        let (db, store) = fresh_store();
        let pool = &*POOL;
        let tx = db.begin_write().await.unwrap();
        let s = store.session(&tx);
        let (_, op) = &pool.key_ops[0];
        s.append_prekey_ops(pool.individuals[0], std::slice::from_ref(op))
            .await
            .unwrap();
        let (_, cgka) = &pool.cgka_ops[0];
        s.append_cgka_ops(pool.docs[0], std::slice::from_ref(cgka))
            .await
            .unwrap();
        s.put_pending_events(&pool.events[..1]).await.unwrap();

        let held = |sql: &'static str| {
            let tx = &tx;
            async move {
                let row: (Vec<u8>, Vec<u8>, Vec<u8>) =
                    tx.query(sql, ()).await.unwrap().one().unwrap();
                row
            }
        };
        forged_conflict_fails(
            &tx,
            "kh_prekey_op",
            "individual_id, digest, signed",
            UPSERT_PREKEY_OP,
            held("SELECT individual_id, digest, signed FROM kh_prekey_op").await,
        )
        .await;
        forged_conflict_fails(
            &tx,
            "kh_cgka_op",
            "doc_id, digest, signed",
            UPSERT_CGKA_OP,
            held("SELECT doc_id, digest, signed FROM kh_cgka_op").await,
        )
        .await;
        forged_conflict_fails(
            &tx,
            "kh_pending_event",
            "individual_id, digest, event",
            UPSERT_PENDING_EVENT,
            held("SELECT individual_id, digest, event FROM kh_pending_event").await,
        )
        .await;
    });
}

#[test]
fn a_key_pair_kept_again_keeps_the_held_row_and_reads_back() {
    block_on(async {
        let (db, store) = fresh_store();
        let pool = &*POOL;
        let tx = db.begin_write().await.unwrap();
        let s = store.session(&tx);
        s.put_key_pairs(&pool.key_pairs).await.unwrap();
        let held: Vec<Vec<u8>> = tx
            .query("SELECT nonce FROM kh_key_pair ORDER BY public_key", ())
            .await
            .unwrap()
            .all()
            .unwrap();
        // Sealing draws a fresh nonce, so the second put's rows differ in bytes and are ignored.
        s.put_key_pairs(&pool.key_pairs).await.unwrap();
        let after: Vec<Vec<u8>> = tx
            .query("SELECT nonce FROM kh_key_pair ORDER BY public_key", ())
            .await
            .unwrap()
            .all()
            .unwrap();
        assert_eq!(held, after);
        assert_eq!(
            s.load_key_pairs().await.unwrap().len(),
            pool.key_pairs.len()
        );
    });
}

#[test]
#[should_panic(expected = "does not derive it")]
fn a_public_key_given_with_a_foreign_secret_is_refused() {
    block_on(async {
        let (db, store) = fresh_store();
        let pool = &*POOL;
        let tx = db.begin_write().await.unwrap();
        let pair = (pool.key_pairs[0].0, pool.key_pairs[1].1.clone());
        store.session(&tx).put_key_pairs(&[pair]).await.unwrap();
    });
}

async fn recache_same_then_other(store: &Store, tx: &sqlite_rs::Tx, learned: bool) {
    let s = store.session(tx);
    let (doc, content) = (POOL.docs[0], &POOL.refs[0]);
    let cache = |key| {
        let s = &s;
        async move {
            if learned {
                s.cache_learned_content_key(doc, content, &key).await
            } else {
                s.cache_content_key(doc, content, &key).await
            }
        }
    };
    cache(content_key(0, 0)).await.unwrap();
    cache(content_key(0, 0)).await.unwrap();
    // A key is a function of the content: another one for it is a bug, not a second version.
    cache(content_key(1, 1)).await.unwrap();
}

#[test]
#[should_panic(expected = "kh_content_key: a key was cached again")]
fn a_content_key_cached_again_with_another_key_is_refused() {
    block_on(async {
        let (db, store) = fresh_store();
        let tx = db.begin_write().await.unwrap();
        recache_same_then_other(&store, &tx, false).await;
    });
}

#[test]
#[should_panic(expected = "kh_learned_key: a key was cached again")]
fn a_learned_key_cached_again_with_another_key_is_refused() {
    block_on(async {
        let (db, store) = fresh_store();
        let tx = db.begin_write().await.unwrap();
        recache_same_then_other(&store, &tx, true).await;
    });
}
