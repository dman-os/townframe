//! The certificate sequence (migration 003): what `seq` and the counter beside it promise a
//! walker that pages the set past a cursor.

use std::collections::BTreeMap;

use future_form::Local;
use futures::executor::block_on;
use keyline::certificate::CertificateId;
use keyline::certificate::VerifiedCertificate;
use keyline::contract::Keyline;
use keyline::power::Power;
use keyline::test_utils::conformance::ALICE;
use keyline::test_utils::conformance::BOB;
use keyline::test_utils::conformance::CAROL;
use keyline::test_utils::conformance::DOC;
use keyline::test_utils::conformance::OWNERS;
use keyline::test_utils::conformance::d;
use keyline::test_utils::conformance::r;
use proptest::prelude::*;
use sqlite_rs::Database;
use sqlite_rs::QueryExecutor;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb;

use super::RUNTIME;
use super::fresh_db;
use super::sign;
use crate::Entry;
use crate::MIGRATIONS;
use crate::SqliteKeyline;
use crate::Touched;

type Store = SqliteKeyline<(), Database>;

fn fresh() -> (Database, Store) {
    let db = fresh_db();
    let store = Store::new(db.clone());
    (db, store)
}

/// Delegations, and a revocation among them, none of which depends on another being present
/// first: a set is the same in any order and in any batching.
fn pool() -> Vec<VerifiedCertificate<()>> {
    let bob = d(ALICE, BOB, DOC, Power::Edit);
    vec![
        sign(d(DOC, OWNERS, DOC, Power::Admin)),
        sign(d(OWNERS, ALICE, OWNERS, Power::Admin)),
        sign(bob),
        sign(d(ALICE, CAROL, DOC, Power::Read)),
        sign(r::<()>(ALICE, &bob)),
        sign(d(ALICE, CAROL, DOC, Power::Edit)),
    ]
}

/// Every certificate past `after`, read in pages of `limit`, with the head each page saw.
async fn walk(store: &Store, after: u64, limit: usize) -> (Vec<Entry>, Vec<u64>) {
    let (mut entries, mut heads) = (Vec::new(), Vec::new());
    let mut cursor = after;
    loop {
        let page = store.certificates_after(cursor, limit).await.unwrap();
        assert!(page.entries.len() <= limit, "a page past its limit");
        heads.push(page.head);
        let short = page.entries.len() < limit;
        if let Some(last) = page.entries.last() {
            cursor = last.seq;
        }
        entries.extend(page.entries);
        if short {
            return (entries, heads);
        }
    }
}

async fn seqs(store: &Store) -> BTreeMap<CertificateId, u64> {
    walk(store, 0, 1000)
        .await
        .0
        .into_iter()
        .map(|entry| (entry.id, entry.seq))
        .collect()
}

async fn head(db: &impl QueryExecutor) -> u64 {
    Store::head_in(db).await.unwrap()
}

#[test]
fn new_certificates_take_increasing_seqs_in_batch_order() {
    block_on(async {
        let (db, store) = fresh();
        let pool = pool();
        assert_eq!(head(&db).await, 0, "an empty set has no head");
        Keyline::<Local>::insert(&store, pool[..3].to_vec())
            .await
            .unwrap();
        Keyline::<Local>::insert(&store, pool[3..].to_vec())
            .await
            .unwrap();
        let (entries, _) = walk(&store, 0, 1000).await;
        assert_eq!(
            entries.iter().map(|entry| entry.seq).collect::<Vec<_>>(),
            (1..=6).collect::<Vec<u64>>()
        );
        assert_eq!(
            entries.iter().map(|entry| entry.id).collect::<Vec<_>>(),
            pool.iter().map(|cert| cert.id()).collect::<Vec<_>>()
        );
        assert_eq!(head(&db).await, 6);
    });
}

#[test]
fn a_duplicate_keeps_its_seq_and_wastes_its_ordinal() {
    block_on(async {
        let (db, store) = fresh();
        let pool = pool();
        Keyline::<Local>::insert(&store, pool[..3].to_vec())
            .await
            .unwrap();
        let before = seqs(&store).await;
        // two it holds, among two it does not
        let mixed = vec![
            pool[1].clone(),
            pool[3].clone(),
            pool[0].clone(),
            pool[4].clone(),
        ];
        Keyline::<Local>::insert(&store, mixed).await.unwrap();
        let after = seqs(&store).await;
        for (id, seq) in &before {
            assert_eq!(after[id], *seq, "a certificate kept its seq");
        }
        // the ordinals of the batch were 4, 5, 6, 7: the duplicates' 4 and 6 are wasted
        assert_eq!(after[&pool[3].id()], 5);
        assert_eq!(after[&pool[4].id()], 7);
        assert_eq!(head(&db).await, 7);
        // a batch of nothing new moves nothing
        Keyline::<Local>::insert(&store, pool[..3].to_vec())
            .await
            .unwrap();
        assert_eq!(head(&db).await, 7);
    });
}

#[test]
fn a_rolled_back_batch_leaves_the_counter_and_the_next_batch_reuses_its_seqs() {
    block_on(async {
        let (db, store) = fresh();
        let pool = pool();
        Keyline::<Local>::insert(&store, pool[..2].to_vec())
            .await
            .unwrap();
        let tx = db.begin_write().await.unwrap();
        let staged = store.insert_in(&tx, pool[2..].to_vec()).await.unwrap();
        assert_eq!(head(&tx).await, 6, "the transaction reads its own counter");
        assert_eq!(head(&db).await, 2, "nobody else does");
        Database::rollback(tx).await.unwrap();
        drop(staged);
        assert_eq!(head(&db).await, 2);
        Keyline::<Local>::insert(&store, pool[2..].to_vec())
            .await
            .unwrap();
        assert_eq!(seqs(&store).await[&pool[2].id()], 3);
    });
}

#[test]
fn a_reader_sees_a_prefix_of_the_sequence() {
    block_on(async {
        let (db, store) = fresh();
        let pool = pool();
        Keyline::<Local>::insert(&store, pool[..3].to_vec())
            .await
            .unwrap();
        let snapshot = db.begin_read().await.unwrap();
        Keyline::<Local>::insert(&store, pool[3..].to_vec())
            .await
            .unwrap();
        // the snapshot predates the second batch: every seq up to its head, none above
        let page = Store::certificates_after_in(&snapshot, 0, 1000)
            .await
            .unwrap();
        assert_eq!(page.head, 3);
        assert_eq!(
            page.entries
                .iter()
                .map(|entry| entry.seq)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        let fresh = Store::certificates_after_in(&db, 3, 1000).await.unwrap();
        assert_eq!(fresh.head, 6);
        assert_eq!(fresh.entries.len(), 3);
    });
}

#[test]
fn last_revocation_is_the_largest_seq_of_a_revocation() {
    block_on(async {
        let (db, store) = fresh();
        let pool = pool();
        assert_eq!(Store::last_revocation_in(&db).await.unwrap(), 0);
        Keyline::<Local>::insert(&store, pool[..4].to_vec())
            .await
            .unwrap();
        assert_eq!(Store::last_revocation_in(&db).await.unwrap(), 0, "none yet");
        // the revocation is the second of the batch, so its ordinal is 6
        Keyline::<Local>::insert(&store, vec![pool[5].clone(), pool[4].clone()])
            .await
            .unwrap();
        assert_eq!(Store::last_revocation_in(&db).await.unwrap(), 6);
        // a duplicate of it, and more delegations, leave it
        Keyline::<Local>::insert(&store, vec![pool[4].clone()])
            .await
            .unwrap();
        assert_eq!(Store::last_revocation_in(&db).await.unwrap(), 6);
    });
}

#[test]
fn an_entry_says_what_its_certificate_touched() {
    block_on(async {
        let (_, store) = fresh();
        let pool = pool();
        Keyline::<Local>::insert(&store, pool.clone())
            .await
            .unwrap();
        let (entries, _) = walk(&store, 0, 1000).await;
        let bob = d(ALICE, BOB, DOC, Power::Edit);
        assert_eq!(
            entries[2].touched,
            Touched::Delegation {
                subject: keyline::test_utils::id(DOC),
                audience: keyline::test_utils::id(BOB),
            }
        );
        assert_eq!(
            entries[4].touched,
            Touched::Revocation {
                revoked: CertificateId::Delegation(bob.digest()),
                subject: Some(keyline::test_utils::id(DOC)),
            }
        );
    });
}

/// The migration over a set that exists already: `1..n` in `(kind, digest)` order, the counter
/// past them, and the largest revocation found.
#[test]
fn the_migration_numbers_existing_rows_in_identity_order() {
    block_on(async {
        let db = RUNTIME
            .ephemeral(&MIGRATIONS[..2])
            .expect("a database at migration 002");
        // A digest is 32 bytes: the number, then zeros.
        let digest_of = |digest: u8| {
            let mut bytes = vec![0_u8; 32];
            bytes[0] = digest;
            bytes
        };
        let row = |kind: u8, digest: u8| {
            let mut sql = Sql::new(
                "INSERT INTO keyline_certificates (kind, digest, issuer, audience, subject, power, revoke, signed) VALUES (",
            );
            sql.bind(i64::from(kind))
                .push(", ")
                .bind(digest_of(digest))
                .push(", zeroblob(32), ");
            sql.push(if kind == 0 {
                "zeroblob(32), zeroblob(32), 1, NULL"
            } else {
                "NULL, NULL, NULL, zeroblob(32)"
            });
            sql.push(", x'00')");
            sql
        };
        for (kind, digest) in [(1, 9), (0, 7), (0, 3), (1, 1)] {
            row(kind, digest).execute(&db).await.unwrap();
        }
        db.execute_batch(MIGRATIONS[2].sql).await.unwrap();
        let seq = |kind: u8, digest: u8| {
            let db = db.clone();
            let mut sql = Sql::new("SELECT seq FROM keyline_certificates WHERE kind = ");
            sql.bind(i64::from(kind))
                .push(" AND digest = ")
                .bind(digest_of(digest));
            async move { sql.query(&db).await.unwrap().one::<i64>().unwrap() }
        };
        // delegations first (kind 0), each kind by digest
        assert_eq!(
            (
                seq(0, 3).await,
                seq(0, 7).await,
                seq(1, 1).await,
                seq(1, 9).await
            ),
            (1, 2, 3, 4)
        );
        assert_eq!(head(&db).await, 4);
        assert_eq!(Store::last_revocation_in(&db).await.unwrap(), 4);
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    /// Any batching of any sub-multiset of the pool: a certificate keeps the seq it first got,
    /// seqs are unique and a new one is past everything stored, and the pages of any limit are
    /// the listing in seq order, each page's head no smaller than its entries.
    #[test]
    fn seqs_are_stable_unique_increasing_and_paged_exactly(
        batches in proptest::collection::vec(proptest::collection::vec(0..6usize, 0..6), 1..6),
        limit in 1..8usize,
    ) {
        block_on(async {
            let (db, store) = fresh();
            let pool = pool();
            let mut known: BTreeMap<CertificateId, u64> = BTreeMap::new();
            for batch in batches {
                let certs: Vec<_> = batch.iter().map(|&at| pool[at].clone()).collect();
                let top = known.values().copied().max().unwrap_or(0);
                Keyline::<Local>::insert(&store, certs).await.unwrap();
                let now = seqs(&store).await;
                for (id, seq) in &known {
                    prop_assert_eq!(now[id], *seq, "a certificate kept its seq");
                }
                for (id, seq) in &now {
                    if !known.contains_key(id) {
                        prop_assert!(*seq > top, "a new seq is past everything stored");
                    }
                }
                let mut unique: Vec<_> = now.values().copied().collect();
                unique.sort_unstable();
                unique.dedup();
                prop_assert_eq!(unique.len(), now.len(), "seqs are unique");
                known = now;
                let (paged, heads) = walk(&store, 0, limit).await;
                let whole = walk(&store, 0, 1000).await.0;
                prop_assert_eq!(&paged, &whole);
                prop_assert!(paged.windows(2).all(|pair| pair[0].seq < pair[1].seq));
                let stored_head = head(&db).await;
                prop_assert!(heads.iter().all(|seen| *seen == stored_head));
                prop_assert!(paged.iter().all(|entry| entry.seq <= stored_head));
            }
            Ok::<(), TestCaseError>(())
        })?;
    }
}
