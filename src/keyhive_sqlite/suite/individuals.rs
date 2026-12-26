//! Several individuals in one database: each reads and writes its own secrets, and the public
//! tables are one copy for all of them.

use std::sync::Arc;

use future_form::Local;
use futures::executor::block_on;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_core::store::KeyhiveStore;
use keyhive_crypto::identifier::Identifier;
use keyhive_crypto::share_key::ShareKey;
use keyhive_crypto::share_key::ShareSecretKey;
use sqlite_rs::Database;
use sqlite_rs::SqliteDb;

use super::Keks;
use super::POOL;
use super::Ref;
use super::Store;
use super::content_key;
use super::fresh_db;
use super::individual;
use crate::Error;
use crate::Kek;
use crate::SecretFault;
use crate::sqlite::queries;

/// A `KeyhiveStore` call, on the future form the suites use.
macro_rules! kv {
    ($method:ident($($arg:expr),*)) => {
        KeyhiveStore::<Local, Ref>::$method($($arg),*)
    };
}

/// A and B over one database, under different key-encryption keys.
fn two() -> (Database, Store, Store) {
    let db = fresh_db();
    let a = Store::new(db.clone(), individual(0), Kek::new(1, [7; 32]));
    let b = Store::new(db.clone(), individual(1), Kek::new(1, [8; 32]));
    (db, a, b)
}

/// The key pairs of the pool that individual `n` of two holds: disjoint halves.
fn pairs(n: usize) -> Vec<(ShareKey, ShareSecretKey)> {
    let half = POOL.key_pairs.len() / 2;
    POOL.key_pairs[n * half..(n + 1) * half].to_vec()
}

fn bytes(id: IndividualId) -> Vec<u8> {
    Identifier::from(id).to_bytes().to_vec()
}

/// A key learned through a descendant is kept apart from the cached content keys: caching a
/// content key does not make a learned one, and one individual's does not open for another.
#[test]
fn a_learned_key_is_its_own_row_and_its_individuals_alone() {
    block_on(async {
        let (db, a, b) = two();
        let (doc, content) = (POOL.docs[0], &POOL.refs[0]);
        let tx = db.begin_write().await.unwrap();
        a.session(&tx)
            .cache_content_key(doc, content, &content_key(0, 0))
            .await
            .unwrap();
        assert_eq!(
            a.session(&tx)
                .get_learned_content_key(doc, content)
                .await
                .unwrap(),
            None,
            "a content key is not a learned key"
        );
        a.session(&tx)
            .cache_learned_content_key(doc, content, &content_key(0, 1))
            .await
            .unwrap();
        Database::commit(tx).await.unwrap();

        let read = db.begin_read().await.unwrap();
        assert_eq!(
            a.session(&read)
                .get_learned_content_key(doc, content)
                .await
                .unwrap(),
            Some(content_key(0, 1))
        );
        assert_eq!(
            b.session(&read)
                .get_learned_content_key(doc, content)
                .await
                .unwrap(),
            None,
            "a key one individual learned does not open content for another"
        );
        Database::end_read(read).await.unwrap();
    });
}

#[test]
fn an_individual_reads_none_of_anothers_secrets() {
    block_on(async {
        let (_, a, b) = two();
        let (doc, content) = (POOL.docs[0], &POOL.refs[0]);
        kv!(put_key_pairs(&a, &pairs(0))).await.unwrap();
        kv!(cache_content_key(&a, doc, content, &content_key(0, 0)))
            .await
            .unwrap();
        kv!(put_pending_events(&a, &POOL.events[..4]))
            .await
            .unwrap();

        // B holds nothing, and nothing of A's is reachable by any read of B's.
        assert!(kv!(load_key_pairs(&b)).await.unwrap().is_empty());
        assert_eq!(
            kv!(get_cached_content_key(&b, doc, content)).await.unwrap(),
            None,
            "a key one individual cached does not open content for another"
        );
        assert!(kv!(load_pending_events(&b)).await.unwrap().is_empty());

        // B's own secrets do not reach A's either, including a key at A's own address.
        kv!(put_key_pairs(&b, &pairs(1))).await.unwrap();
        kv!(cache_content_key(&b, doc, content, &content_key(1, 1)))
            .await
            .unwrap();
        kv!(put_pending_events(&b, &POOL.events[2..6]))
            .await
            .unwrap();
        let mut expected = pairs(0);
        expected.sort_by_key(|(public, _)| *public);
        assert_eq!(
            kv!(load_key_pairs(&a))
                .await
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            kv!(get_cached_content_key(&a, doc, content)).await.unwrap(),
            Some(content_key(0, 0))
        );
        assert_eq!(
            kv!(get_cached_content_key(&b, doc, content)).await.unwrap(),
            Some(content_key(1, 1))
        );

        // A waiting event one drops is not dropped from the other, though both hold it.
        let held_by_both = [POOL.events[2].digest(), POOL.events[3].digest()];
        kv!(drop_pending_events(&b, &held_by_both)).await.unwrap();
        assert_eq!(kv!(load_pending_events(&a)).await.unwrap().len(), 4);
        assert_eq!(kv!(load_pending_events(&b)).await.unwrap().len(), 2);
    });
}

#[test]
fn a_secret_row_copied_to_another_individual_does_not_open() {
    block_on(async {
        // Both individuals under the same key-encryption key, so only what binds a row to its
        // individual can refuse the copy.
        let db = fresh_db();
        let kek = || Kek::new(1, [7; 32]);
        let a = Store::new(db.clone(), individual(0), kek());
        let b = Store::new(db.clone(), individual(1), kek());
        kv!(put_key_pairs(&a, &pairs(0))).await.unwrap();
        kv!(cache_content_key(
            &a,
            POOL.docs[0],
            &POOL.refs[0],
            &content_key(0, 0)
        ))
        .await
        .unwrap();
        let (from, to) = (bytes(individual(0)), bytes(individual(1)));

        // The rows alone: B has no DEK for them.
        queries::move_key_pair_rows(&db, to.clone(), from.clone())
            .await
            .unwrap();
        let Err(Error::Secret { source, .. }) = kv!(load_key_pairs(&b)).await.map(|_| ()) else {
            panic!("a copied row opened");
        };
        assert!(matches!(source, SecretFault::NoDek { .. }), "{source}");

        // With the DEKs copied as well (the wrap is bound to A too), the seal still refuses.
        queries::copy_deks_to_individual(&db, to.clone(), from.clone())
            .await
            .unwrap();
        let Err(Error::Secret { source, .. }) = kv!(load_key_pairs(&b)).await.map(|_| ()) else {
            panic!("a copied row and DEK opened");
        };
        assert!(matches!(source, SecretFault::Open), "{source}");

        // Content keys, likewise.
        queries::move_content_keys(&db, to, from).await.unwrap();
        let Err(Error::Secret { source, .. }) =
            kv!(get_cached_content_key(&b, POOL.docs[0], &POOL.refs[0])).await
        else {
            panic!("a copied content key opened");
        };
        assert!(matches!(source, SecretFault::Open), "{source}");
    });
}

#[test]
fn an_individuals_rows_do_not_open_under_anothers_key_encryption_key() {
    block_on(async {
        let (_, a, _) = two();
        kv!(put_key_pairs(&a, &pairs(0))).await.unwrap();
        // A's handle, given B's key-encryption key.
        let wrong = a.for_individual(individual(0), Kek::new(1, [8; 32]));
        let Err(Error::Secret { source, .. }) = kv!(load_key_pairs(&wrong)).await.map(|_| ())
        else {
            panic!("another individual's key opened the rows");
        };
        assert!(matches!(source, SecretFault::Open), "{source}");
    });
}

#[test]
fn the_public_tables_are_one_copy_for_every_individual() {
    block_on(async {
        let (_, a, b) = two();
        let pool = &*POOL;
        let ops: Vec<_> = pool
            .key_ops
            .iter()
            .filter(|(i, _)| *i == 2)
            .map(|(_, op)| Arc::clone(op))
            .collect();
        let cgka: Vec<_> = pool
            .cgka_ops
            .iter()
            .filter(|(d, _)| *d == 0)
            .map(|(_, op)| Arc::clone(op))
            .collect();
        kv!(append_prekey_ops(&a, pool.individuals[2], &ops))
            .await
            .unwrap();
        kv!(append_cgka_ops(&a, pool.docs[0], &cgka)).await.unwrap();
        kv!(put_content_heads(&a, pool.docs[0], &pool.refs[..2]))
            .await
            .unwrap();

        // The other sees what the first wrote, and one count.
        assert_eq!(
            kv!(load_prekey_ops(&b, pool.individuals[2]))
                .await
                .unwrap()
                .len(),
            ops.len()
        );
        assert_eq!(
            kv!(load_cgka_ops(&b, pool.docs[0])).await.unwrap().len(),
            cgka.len()
        );
        assert_eq!(
            kv!(load_content_heads(&b, pool.docs[0])).await.unwrap(),
            Some(pool.refs[..2].to_vec())
        );
        assert_eq!(
            kv!(total_op_count(&a)).await.unwrap(),
            kv!(total_op_count(&b)).await.unwrap()
        );
        assert_eq!(
            kv!(list_individuals(&a)).await.unwrap(),
            kv!(list_individuals(&b)).await.unwrap()
        );
    });
}

#[test]
fn a_kek_rotation_rewraps_only_the_individual_that_rotates() {
    block_on(async {
        let (db, a, b) = two();
        kv!(put_key_pairs(&a, &pairs(0))).await.unwrap();
        kv!(put_key_pairs(&b, &pairs(1))).await.unwrap();
        kv!(cache_content_key(
            &a,
            POOL.docs[0],
            &POOL.refs[0],
            &content_key(0, 0)
        ))
        .await
        .unwrap();

        // A holds two DEKs (key pairs, content keys), B one; A moves to a new key.
        let rotated = a.for_individual(
            individual(0),
            Keks(vec![Kek::new(1, [7; 32]), Kek::new(2, [9; 32])]),
        );
        let tx = db.begin_write().await.unwrap();
        assert_eq!(rotated.session(&tx).rewrap_deks().await.unwrap(), 2);
        Database::commit(tx).await.unwrap();

        // B is untouched: its key-encryption key is still version 1, and its DEK is unchanged.
        let unrotated = queries::deks_at_kek_version(&db, bytes(individual(1)), 1)
            .await
            .unwrap();
        assert_eq!(unrotated, 1);
        assert_eq!(kv!(load_key_pairs(&b)).await.unwrap().len(), pairs(1).len());
        // A reads under the new key alone.
        let only_new = a.for_individual(individual(0), Kek::new(2, [9; 32]));
        assert_eq!(
            kv!(load_key_pairs(&only_new)).await.unwrap().len(),
            pairs(0).len()
        );
    });
}

#[test]
fn an_individual_is_listed_once_however_often_it_is_registered() {
    block_on(async {
        let (db, a, b) = two();
        assert!(listed(&db, &a).await.is_empty());
        for store in [&a, &b, &a] {
            let tx = db.begin_write().await.unwrap();
            store.session(&tx).register_individual().await.unwrap();
            Database::commit(tx).await.unwrap();
        }
        let mut expected = vec![individual(0), individual(1)];
        expected.sort_by_key(|id| bytes(*id));
        assert_eq!(listed(&db, &b).await, expected);
    });
}

async fn listed(db: &Database, store: &Store) -> Vec<IndividualId> {
    let read = db.begin_read().await.unwrap();
    let registered = store.session(&read).registered_individuals().await.unwrap();
    Database::end_read(read).await.unwrap();
    registered
}

/// Forgetting an individual ends only the listing: the rows it left stay, so a store attached to
/// it again still reads its secrets, while a host listing the database no longer counts it.
#[test]
fn a_forgotten_individual_is_no_longer_listed_but_keeps_its_rows() {
    block_on(async {
        let (db, a, b) = two();
        for store in [&a, &b] {
            let tx = db.begin_write().await.unwrap();
            store.session(&tx).register_individual().await.unwrap();
            Database::commit(tx).await.unwrap();
        }
        kv!(put_key_pairs(&a, &pairs(0))).await.unwrap();

        Store::forget_individual(&db, individual(0)).await.unwrap();

        assert_eq!(listed(&db, &b).await, vec![individual(1)]);
        // The rows are the individual's, not its registration's: attaching to it again reads
        // them, and a listing with no handle counts the same one it did before.
        assert_eq!(kv!(load_key_pairs(&a)).await.unwrap().len(), pairs(0).len());
        assert_eq!(
            Store::registered_individuals(&db).await.unwrap(),
            vec![individual(1)]
        );
    });
}
