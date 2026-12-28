use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use big_sync_core::keyed_frontier::FrontierRead;
use big_sync_core::keyed_frontier::FrontierReadLimits;
use big_sync_core::keyed_frontier::FrontierRevision;
use big_sync_core::keyed_frontier::KeyedFrontier;
use big_sync_core::keyed_frontier::KeyedFrontierError;
use big_sync_core::keyed_frontier::KeyedFrontierReader;
use big_sync_core::keyed_frontier::KeyedFrontierResult;
use big_sync_core::keyed_frontier::KeyedFrontierTransaction;
use big_sync_core::keyed_frontier::TransactionIsolation;
use utils_rs::prelude::async_trait;

use super::*;

struct MemoryContractHarness {
    frontier: MemoryKeyedFrontier<u64, u64>,
}

impl contract::KeyedFrontierContractHarness for MemoryContractHarness {
    type Key = u64;
    type Value = u64;
    type Frontier = MemoryKeyedFrontier<u64, u64>;

    fn frontier(&self) -> &Self::Frontier {
        &self.frontier
    }

    fn key(&self, index: u64) -> u64 {
        index
    }

    fn value(&self, index: u64) -> u64 {
        index
    }

    fn all_selector(&self, after: FrontierRevision) -> MemoryKeySelector<u64> {
        MemoryKeySelector::All { after }
    }

    fn keys_selector(&self, bounds: BTreeMap<u64, FrontierRevision>) -> MemoryKeySelector<u64> {
        MemoryKeySelector::Keys(bounds)
    }
}

#[tokio::test]
async fn memory_keyed_frontier_contract() {
    contract::assert_keyed_frontier_contract(&MemoryContractHarness {
        frontier: MemoryKeyedFrontier::default(),
    })
    .await;
}

struct SqliteContextProbe;

struct SqliteContextProbeTransaction {
    transaction: Option<sqlite_rs::Tx>,
}

#[async_trait]
impl KeyedFrontierTransaction<u64, u64> for SqliteContextProbeTransaction {
    type Context = sqlite_rs::Tx;

    fn isolation(&self) -> TransactionIsolation {
        TransactionIsolation::Serializable
    }

    fn context_mut(&mut self) -> &mut Self::Context {
        self.transaction
            .as_mut()
            .expect("probe transaction present")
    }

    async fn revision(&mut self) -> KeyedFrontierResult<FrontierRevision> {
        Ok(0)
    }

    async fn get(&mut self, _key: &u64) -> KeyedFrontierResult<Option<u64>> {
        Err(KeyedFrontierError::Backend(Box::new(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "probe does not implement frontier operations",
        ))))
    }

    async fn put(&mut self, _key: u64, _value: u64) -> KeyedFrontierResult<()> {
        self.get(&_key).await.map(|_| ())
    }

    async fn delete(&mut self, _key: u64) -> KeyedFrontierResult<()> {
        self.get(&_key).await.map(|_| ())
    }

    async fn commit(mut self) -> KeyedFrontierResult<FrontierRevision> {
        self.transaction
            .take()
            .expect("probe transaction present")
            .commit()
            .await
            .map_err(|error| KeyedFrontierError::Backend(Box::new(error)))?;
        Ok(0)
    }

    async fn rollback(mut self) -> KeyedFrontierResult<()> {
        self.transaction
            .take()
            .expect("probe transaction present")
            .rollback()
            .await
            .map_err(|error| KeyedFrontierError::Backend(Box::new(error)))
    }
}

#[async_trait]
impl KeyedFrontier<u64, u64> for SqliteContextProbe {
    type Selector = MemoryKeySelector<u64>;
    type Context<'a> = sqlite_rs::Tx;
    type Transaction<'a> = SqliteContextProbeTransaction;

    async fn begin<'a>(&'a self) -> KeyedFrontierResult<Self::Transaction<'a>> {
        Err(KeyedFrontierError::Backend(Box::new(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "probe requires caller-owned transaction",
        ))))
    }

    async fn begin_with_context<'a>(
        &'a self,
        context: Self::Context<'a>,
    ) -> KeyedFrontierResult<Self::Transaction<'a>> {
        Ok(SqliteContextProbeTransaction {
            transaction: Some(context),
        })
    }

    async fn open(
        &self,
        _selector: Self::Selector,
    ) -> KeyedFrontierResult<Box<dyn KeyedFrontierReader<u64, u64> + '_>> {
        Err(KeyedFrontierError::Backend(Box::new(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "probe does not implement reads",
        ))))
    }
}

#[tokio::test]
async fn gat_context_round_trips_a_real_sqlite_transaction() {
    let runtime = sqlite_rs::SqliteRuntime::new(Default::default());
    let sql = runtime.ephemeral(&[]).expect("create sqlite database");
    let transaction = sql.begin_write().await.expect("begin sqlite transaction");
    let probe = SqliteContextProbe;
    let mut transaction = probe
        .begin_with_context(transaction)
        .await
        .expect("adapt caller-owned sqlite transaction");
    sqlite_rs::Sql::new("CREATE TABLE context_probe (value INTEGER NOT NULL)")
        .execute(transaction.context_mut())
        .await
        .expect("use caller-owned sqlite transaction");
    transaction
        .rollback()
        .await
        .expect("rollback sqlite transaction");
    let mut check =
        sqlite_rs::Sql::new("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ");
    check.bind("context_probe");
    let table_count: i64 = check
        .query(&sql)
        .await
        .and_then(sqlite_rs::ResultSet::one)
        .expect("verify rollback through database");
    assert_eq!(table_count, 0);
}

#[tokio::test]
async fn bounded_replay_never_splits_an_atomic_revision_and_then_follows() {
    let frontier = MemoryKeyedFrontier::<u64, &'static str>::default();
    let mut tx = frontier.begin().await.unwrap();
    tx.put(1, "one").await.unwrap();
    tx.put(2, "two").await.unwrap();
    tx.put(3, "three").await.unwrap();
    assert_eq!(tx.commit().await.unwrap(), 1);

    let mut reader = frontier
        .open(MemoryKeySelector::All { after: 0 })
        .await
        .unwrap();
    let FrontierRead::Entries { entries, through } = reader
        .next(FrontierReadLimits {
            max_entries: NonZeroUsize::new(2).expect("literal is non-zero"),
        })
        .await
        .unwrap()
    else {
        panic!("expected entries");
    };
    assert_eq!(entries.len(), 3);
    assert_eq!(through, 1);
    assert_eq!(
        reader.next(FrontierReadLimits::default()).await.unwrap(),
        FrontierRead::ReplayComplete { through: 1 }
    );

    let mut tx = frontier.begin().await.unwrap();
    tx.delete(2).await.unwrap();
    assert_eq!(tx.commit().await.unwrap(), 2);
    let FrontierRead::Entries { entries, through } =
        reader.next(FrontierReadLimits::default()).await.unwrap()
    else {
        panic!("expected following entries");
    };
    assert_eq!(through, 2);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].value, None);
}

#[tokio::test]
async fn replay_pages_are_bounded_across_revisions() {
    let frontier = MemoryKeyedFrontier::<u64, u64>::default();
    for key in 1..=3 {
        let mut tx = frontier.begin().await.unwrap();
        tx.put(key, key).await.unwrap();
        let _revision = tx.commit().await.unwrap();
    }
    let mut reader = frontier
        .open(MemoryKeySelector::All { after: 0 })
        .await
        .unwrap();
    let FrontierRead::Entries { entries, through } = reader
        .next(FrontierReadLimits {
            max_entries: NonZeroUsize::new(2).expect("literal is non-zero"),
        })
        .await
        .unwrap()
    else {
        panic!("expected first page");
    };
    assert_eq!(entries.len(), 2);
    assert_eq!(through, 2);
    let FrontierRead::Entries { entries, through } = reader
        .next(FrontierReadLimits {
            max_entries: NonZeroUsize::new(2).expect("literal is non-zero"),
        })
        .await
        .unwrap()
    else {
        panic!("expected second page");
    };
    assert_eq!(entries.len(), 1);
    assert_eq!(through, 3);
    assert_eq!(
        reader.next(FrontierReadLimits::default()).await.unwrap(),
        FrontierRead::ReplayComplete { through: 3 }
    );
}

#[tokio::test]
async fn commits_during_replay_follow_the_captured_boundary() {
    let frontier = MemoryKeyedFrontier::<u64, u64>::default();
    for key in 1..=2 {
        let mut tx = frontier.begin().await.unwrap();
        tx.put(key, key).await.unwrap();
        let _revision = tx.commit().await.unwrap();
    }
    let mut reader = frontier
        .open(MemoryKeySelector::All { after: 0 })
        .await
        .unwrap();

    let FrontierRead::Entries { entries, through } = reader
        .next(FrontierReadLimits {
            max_entries: NonZeroUsize::new(1).expect("literal is non-zero"),
        })
        .await
        .unwrap()
    else {
        panic!("expected first replay page");
    };
    assert_eq!(
        entries.iter().map(|entry| entry.key).collect::<Vec<_>>(),
        [1]
    );
    assert_eq!(through, 1);

    let mut tx = frontier.begin().await.unwrap();
    tx.put(3, 3).await.unwrap();
    assert_eq!(tx.commit().await.unwrap(), 3);

    let FrontierRead::Entries { entries, through } = reader
        .next(FrontierReadLimits {
            max_entries: NonZeroUsize::new(1).expect("literal is non-zero"),
        })
        .await
        .unwrap()
    else {
        panic!("expected second replay page");
    };
    assert_eq!(
        entries.iter().map(|entry| entry.key).collect::<Vec<_>>(),
        [2]
    );
    assert_eq!(through, 2);
    assert_eq!(
        reader.next(FrontierReadLimits::default()).await.unwrap(),
        FrontierRead::ReplayComplete { through: 2 }
    );

    let FrontierRead::Entries { entries, through } =
        reader.next(FrontierReadLimits::default()).await.unwrap()
    else {
        panic!("expected following page");
    };
    assert_eq!(
        entries.iter().map(|entry| entry.key).collect::<Vec<_>>(),
        [3]
    );
    assert_eq!(through, 3);
}

/// A `RevisionedStore` backed by a `MemoryKeyedFrontier`, exercising the
/// `KeyedFrontierRevisionReader` adapter against the revisioned-store
/// contract suite.
struct MemoryRevisionedStore {
    frontier: MemoryKeyedFrontier<u64, u64>,
    latest: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[async_trait]
impl big_sync_core::revisioned_store::RevisionedStore for MemoryRevisionedStore {
    type Revision = u64;
    type Entry = big_sync_core::keyed_frontier::FrontierEntry<u64, u64>;
    type Selector = MemoryKeySelector<u64>;
    type Error = big_sync_core::keyed_frontier::KeyedFrontierError;
    type Reader<'a>
        = big_sync_core::revisioned_store::KeyedFrontierRevisionReader<'a, u64, u64>
    where
        Self: 'a;

    async fn latest_revision(&self) -> Result<Self::Revision, Self::Error> {
        Ok(self.latest.load(std::sync::atomic::Ordering::SeqCst))
    }

    async fn open<'a>(
        &'a self,
        selector: Self::Selector,
        _after: u64,
    ) -> Result<Self::Reader<'a>, Self::Error> {
        let reader = self.frontier.open(selector).await?;
        Ok(big_sync_core::revisioned_store::KeyedFrontierRevisionReader::new(reader))
    }
}

struct MemoryRevisionedStoreHarness {
    frontier: MemoryKeyedFrontier<u64, u64>,
    latest: std::sync::Arc<std::sync::atomic::AtomicU64>,
    store: MemoryRevisionedStore,
}

impl Default for MemoryRevisionedStoreHarness {
    fn default() -> Self {
        let frontier = MemoryKeyedFrontier::default();
        let latest = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        Self {
            store: MemoryRevisionedStore {
                frontier: frontier.clone(),
                latest: std::sync::Arc::clone(&latest),
            },
            frontier,
            latest,
        }
    }
}

#[async_trait]
impl big_sync_core::revisioned_store::contract::RevisionedStoreContractHarness
    for MemoryRevisionedStoreHarness
{
    type Store = MemoryRevisionedStore;

    fn store(&self) -> &Self::Store {
        &self.store
    }

    async fn commit(
        &self,
        entry: <Self::Store as big_sync_core::revisioned_store::RevisionedStore>::Entry,
    ) -> Result<u64, <Self::Store as big_sync_core::revisioned_store::RevisionedStore>::Error> {
        let mut tx = self
            .frontier
            .begin()
            .await
            .expect("begin frontier transaction");
        tx.put(entry.key, entry.value.expect("committed entry has a value"))
            .await
            .expect("stage frontier put");
        let revision = tx.commit().await.expect("commit frontier transaction");
        self.latest
            .store(revision, std::sync::atomic::Ordering::SeqCst);
        Ok(revision)
    }

    fn entry(
        &self,
        index: u64,
    ) -> <Self::Store as big_sync_core::revisioned_store::RevisionedStore>::Entry {
        big_sync_core::keyed_frontier::FrontierEntry {
            key: index,
            revision: 0,
            value: Some(index),
        }
    }

    fn entries_match(
        &self,
        expected: &<Self::Store as big_sync_core::revisioned_store::RevisionedStore>::Entry,
        actual: &<Self::Store as big_sync_core::revisioned_store::RevisionedStore>::Entry,
    ) -> bool {
        // The reader stamps the delivered revision into the entry; the
        // harness's expected entries carry a placeholder revision.
        expected.key == actual.key && expected.value == actual.value
    }

    fn all_selector(&self, after: u64) -> MemoryKeySelector<u64> {
        MemoryKeySelector::All { after }
    }
}

#[tokio::test]
async fn memory_revisioned_store_contract() {
    big_sync_core::revisioned_store::contract::assert_revisioned_store_contract(
        &MemoryRevisionedStoreHarness::default(),
    )
    .await;
}
