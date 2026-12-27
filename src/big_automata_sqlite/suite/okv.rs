//! The okv laws, the stream laws and the differential against the oracle, over SQLite; then
//! what SQLite adds to okv: tables that share a transaction with the part store.

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use big_automata::okv::Mutation;
use big_automata::okv::OkvStore;
use big_automata::okv::Selector;
use big_automata::okv::laws::Backend;
use big_automata::okv::laws::Bytes;
use big_automata::okv::laws::OkvStreams;
use big_automata::okv::laws::{self};
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::Cursor;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::laws::limits;
use big_automata::rev::laws::{self as stream_laws};
use big_automata_rpc_core::PartKey;
use futures::executor::block_on;
use proptest::prelude::*;
use sqlite_rs::Database;
use utils_rs::prelude::Res;
use utils_rs::prelude::async_trait;
use utils_rs::prelude::futures;

use super::Store;
use super::config;
use super::fresh;
use crate::*;

/// Every table of every database gets a name nobody else has.
static TABLES: AtomicU64 = AtomicU64::new(0);

#[derive(Clone)]
pub(crate) struct SqliteOkvBackend;

#[async_trait]
impl Backend for SqliteOkvBackend {
    type Db = Store;
    type Store = SqliteOkv<Database>;

    async fn open(&self) -> Res<Store> {
        fresh().await
    }

    async fn table(&self, db: &Store) -> Res<Self::Store> {
        let name = format!("table-{}", TABLES.fetch_add(1, Ordering::Relaxed));
        SqliteOkv::open(db.store(), &name).await
    }

    async fn begin(&self, db: &Store) -> Res<SqlitePartTx<Database>> {
        db.begin().await
    }

    async fn commit(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.commit().await?;
        Ok(())
    }

    async fn rollback(&self, tx: SqlitePartTx<Database>) -> Res<()> {
        tx.rollback().await
    }
}

macro_rules! okv_laws {
    ($($law:ident),+ $(,)?) => {$(
        #[test]
        fn $law() -> Res<()> {
            block_on(laws::$law(&SqliteOkvBackend))
        }
    )+};
}

okv_laws!(
    collapse,
    tombstones,
    revs_strictly_increase,
    rollback_leaves_no_trace,
    wakeups_follow_commit,
    hard_limits,
    large_revision,
    get_reads_your_writes,
    tables_commit_together,
    consumer_cursors,
    prune_by_lowest_cursor,
);

#[test]
#[should_panic(expected = "an empty mutation batch has no rows to stamp")]
fn empty_batch_panics() {
    block_on(laws::empty_batch_panics(&SqliteOkvBackend)).expect("the law panics before returning");
}

#[test]
#[should_panic(expected = "past the committed rev")]
fn report_past_the_latest_rev_panics() {
    block_on(laws::report_past_the_latest_rev_panics(&SqliteOkvBackend))
        .expect("the law panics before returning");
}

#[test]
#[should_panic(expected = "unregistered consumer")]
fn report_unregistered_panics() {
    block_on(laws::report_unregistered_panics(&SqliteOkvBackend))
        .expect("the law panics before returning");
}

#[test]
fn okv_stream_commit_during_replay() -> Res<()> {
    block_on(stream_laws::stream_commit_during_replay(&OkvStreams(
        SqliteOkvBackend,
    )))
}

#[test]
fn okv_stream_overwrite_of_unread_key() -> Res<()> {
    block_on(stream_laws::stream_overwrite_of_unread_key(&OkvStreams(
        SqliteOkvBackend,
    )))
}

#[test]
fn okv_stream_commit_during_read() -> Res<()> {
    block_on(stream_laws::stream_commit_during_read(&OkvStreams(
        SqliteOkvBackend,
    )))
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn okv_differential(ops in laws::ops()) {
        block_on(laws::differential(&SqliteOkvBackend, ops))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }

    #[test]
    fn okv_stream_follows(script in stream_laws::stream_scripts()) {
        block_on(stream_laws::stream_follows(&OkvStreams(SqliteOkvBackend), script))
            .map_err(|err| TestCaseError::fail(format!("{err:?}")))?;
    }
}

/// An okv batch and a part store write in one transaction commit together and roll back
/// together: the point of sharing the database.
#[test]
fn okv_and_part_store_share_a_transaction() -> Res<()> {
    block_on(async {
        let store = fresh().await?;
        let table = SqliteOkv::open(store.store(), "wants").await?;
        let part = PartKey::new(&[1]);
        let put = |value: &[u8]| {
            vec![Mutation::Put {
                key: b"k".to_vec(),
                value: value.to_vec(),
            }]
        };

        let mut tx = store.begin().await?;
        store
            .ensure_parts(&mut tx, std::slice::from_ref(&part))
            .await?;
        table.apply(&mut tx, put(b"lost")).await?;
        tx.rollback().await?;
        assert_eq!(table.latest_rev().await?, 0);

        let mut tx = store.begin().await?;
        table.apply(&mut tx, put(b"kept")).await?;
        let seen: Option<Bytes> = table.get(&mut tx, &b"k".to_vec()).await?;
        assert_eq!(seen.as_deref(), Some(&b"kept"[..]));
        tx.commit().await?;
        assert_eq!(table.latest_rev().await?, 1);

        // A second handle on the same name sees the committed table.
        let reopened = SqliteOkv::open(store.store(), "wants").await?;
        assert_eq!(reopened.latest_rev().await?, 1);
        Ok(())
    })
}

/// A key set far past SQLite's variable limit is one bound parameter, and selects exactly its
/// members: the live ones, the tombstones among them, and nothing for keys never written.
#[test]
fn a_key_set_past_the_variable_limit_selects_its_members() -> Res<()> {
    const KEYS: u32 = 40_000;
    block_on(async {
        let db = SqliteOkvBackend.open().await?;
        let table = SqliteOkvBackend.table(&db).await?;
        let key = |index: u32| index.to_be_bytes().to_vec();
        let mut tx = SqliteOkvBackend.begin(&db).await?;
        let puts = (0..KEYS)
            .map(|index| Mutation::Put {
                key: key(index),
                value: key(index),
            })
            .collect();
        table.apply(&mut tx, puts).await?;
        table
            .apply(&mut tx, vec![Mutation::Delete { key: key(2) }])
            .await?;
        SqliteOkvBackend.commit(tx).await?;

        // Every even key, and as many again that were never written.
        let asked = (0..KEYS)
            .step_by(2)
            .chain(KEYS..KEYS + KEYS / 2)
            .map(key)
            .collect();
        let mut page = Page::default();
        table
            .read(
                &Selector::Keys(asked),
                &Cursor::whole(0),
                2,
                limits(usize::MAX / 2, None),
                &mut page,
            )
            .await?;
        assert_eq!(page.through, Cursor::whole(2));
        assert_eq!(page.entries.len(), usize::try_from(KEYS / 2)?);
        // Revision 1 holds the puts in key order, then revision 2 the tombstone.
        let tombstone = page.entries.last().expect("a tombstone");
        assert_eq!((tombstone.key.as_slice(), tombstone.rev), (&key(2)[..], 2));
        assert_eq!(tombstone.value, None);
        assert!(
            page.entries[..page.entries.len() - 1]
                .iter()
                .all(|entry| entry.rev == 1 && entry.value.as_ref() == Some(&entry.key))
        );
        Ok(())
    })
}
