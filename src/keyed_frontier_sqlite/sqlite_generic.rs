use std::collections::BTreeMap;
use std::sync::Arc;

use big_sync_core::keyed_frontier::FrontierEntry;
use big_sync_core::keyed_frontier::FrontierRevision;
use big_sync_core::keyed_frontier::KeyedFrontier;
use big_sync_core::keyed_frontier::KeyedFrontierError;
use big_sync_core::keyed_frontier::KeyedFrontierReader;
use big_sync_core::keyed_frontier::KeyedFrontierResult;
use big_sync_core::keyed_frontier::KeyedFrontierTransaction;
use big_sync_core::keyed_frontier::TransactionIsolation;
use sqlite_rs::Sql;
use sqlite_rs::SqliteDb as _;
use sqlite_rs::Tx;
use tokio::sync::Notify;
use utils_rs::prelude::async_trait;

use super::sqlite_read::SqliteReadError;
use super::sqlite_read::SqliteReadSource;
use super::sqlite_read::open_sqlite_reader;
use crate::db::Database;
use crate::sqlite::queries;

pub trait SqliteFrontierCodec: Clone + Send + Sync + 'static {
    type Key: Ord + Clone + Send + Sync + 'static;
    type Value: Clone + Send + Sync + 'static;
    fn encode_key(&self, key: &Self::Key) -> Vec<u8>;
    fn decode_key(
        &self,
        bytes: &[u8],
    ) -> Result<Self::Key, Box<dyn std::error::Error + Send + Sync>>;
    fn encode_value(&self, value: &Self::Value) -> Vec<u8>;
    fn decode_value(
        &self,
        bytes: &[u8],
    ) -> Result<Self::Value, Box<dyn std::error::Error + Send + Sync>>;
    fn namespace(&self, _key: &Self::Key) -> Option<Vec<u8>> {
        None
    }
}

#[derive(Debug, Clone)]
pub enum SqliteFrontierSelector<K> {
    All { after: FrontierRevision },
    Keys(BTreeMap<K, FrontierRevision>),
    Namespaces(BTreeMap<Vec<u8>, FrontierRevision>),
}

#[derive(Debug, Clone)]
pub(crate) struct GenericRow {
    key: Vec<u8>,
    revision: FrontierRevision,
    value: Option<Vec<u8>>,
}

/// A conservative per-row byte cost for the replay read-ahead budget.
///
/// The estimate is the row header plus the stored key and payload, which is what a page
/// materializes. It deliberately over-counts rather than under-counts: a page that comes in
/// under the budget costs a round trip, while one that overruns it materializes a payload the
/// read-ahead asked it not to.
fn row_byte_cost(row: &GenericRow) -> usize {
    const ENTRY_BYTE_OVERHEAD: usize = 32;
    ENTRY_BYTE_OVERHEAD + row.key.len() + row.value.as_ref().map_or(0, Vec::len)
}

#[derive(Clone)]
pub struct SqliteKeyedFrontier<C: SqliteFrontierCodec> {
    pub(crate) sql: Database,
    pub(crate) frontier_id: Arc<str>,
    pub(crate) changed: Arc<Notify>,
    pub(crate) codec: C,
}

impl<C: SqliteFrontierCodec> SqliteKeyedFrontier<C> {
    pub async fn new(
        database: Database,
        frontier_id: impl Into<Arc<str>>,
        codec: C,
        changed: Arc<Notify>,
    ) -> KeyedFrontierResult<Self> {
        let frontier_id: Arc<str> = frontier_id.into();
        // sqlite_rs gap 1: `apply_migrations` is an inherent method of each database type, not
        // of `SqliteDb`.
        database
            .apply_migrations(queries::MIGRATION_TABLE, queries::MIGRATIONS)
            .await
            .map_err(backend)?;
        let init_id = frontier_id.to_string();
        database
            .write(|tx| {
                Box::pin(async move { queries::frontier_init(tx, init_id).await.map(drop) })
            })
            .await
            .map_err(backend)?;
        Ok(Self {
            sql: database,
            frontier_id,
            changed,
            codec,
        })
    }

    pub async fn begin(&self) -> KeyedFrontierResult<SqliteKeyedFrontierTransaction<C>> {
        let tx = self.sql.begin_write().await.map_err(backend)?;
        Ok(self.begin_with_context(tx))
    }

    pub async fn latest_revision(&self) -> KeyedFrontierResult<FrontierRevision> {
        let id = self.frontier_id.to_string();
        let revision = self
            .sql
            .read(|read| Box::pin(queries::frontier_revision(read, id)))
            .await
            .map_err(backend)?;
        u64::try_from(revision).map_err(backend)
    }

    pub fn begin_with_context(&self, transaction: Tx) -> SqliteKeyedFrontierTransaction<C> {
        SqliteKeyedFrontierTransaction {
            transaction: Some(transaction),
            frontier_id: Arc::clone(&self.frontier_id),
            codec: self.codec.clone(),
            changed: Arc::clone(&self.changed),
            staged: BTreeMap::new(),
            reserved_revision: None,
        }
    }

    /// Apply a mutation batch inside a caller-owned SQLite transaction. This
    /// is the projection adapter used when a keyed frontier and another
    /// durable state machine must commit as one unit.
    pub async fn apply_in_context(
        &self,
        tx: &mut Tx,
        mutations: impl IntoIterator<Item = (C::Key, Option<C::Value>)>,
    ) -> KeyedFrontierResult<FrontierRevision> {
        let mutations: Vec<_> = mutations.into_iter().collect();
        let frontier_id = Arc::clone(&self.frontier_id);
        let revision = queries::frontier_next_revision(tx, frontier_id.to_string())
            .await
            .map_err(backend)?;
        for (key, value) in mutations {
            queries::frontier_upsert_entry(
                tx,
                frontier_id.to_string(),
                self.codec.namespace(&key),
                self.codec.encode_key(&key),
                revision,
                value.map(|value| self.codec.encode_value(&value)),
            )
            .await
            .map_err(backend)?;
        }
        u64::try_from(revision).map_err(backend)
    }

    /// Notify readers after a caller-owned transaction has committed.
    pub fn notify_changed(&self) {
        self.changed.notify_waiters();
    }
}

impl<C: SqliteFrontierCodec> SqliteReadSource for SqliteKeyedFrontier<C> {
    type Selector = SqliteFrontierSelector<C::Key>;
    type Row = GenericRow;
    type Key = C::Key;
    type Value = C::Value;
    fn changed(&self) -> &Notify {
        &self.changed
    }
    fn fetch_rows_with_byte_budget<'a>(
        &'a self,
        selector: &'a Self::Selector,
        after: FrontierRevision,
        through: FrontierRevision,
        max_entries: usize,
        max_bytes: usize,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<(Vec<GenericRow>, FrontierRevision), SqliteReadError>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            if max_entries == 0 {
                return Ok((Vec::new(), through));
            }
            // The entry limit selects the candidates; the byte budget then decides how far into
            // them the page may go. Both are satisfied by the same re-read as the unbounded path:
            // a page may stop in the middle of one atomic revision, so the revision the budget
            // lands on is re-read in full and the page ends there.
            let candidates = self
                .fetch_rows(selector, after, through, None, Some(max_entries))
                .await?;
            let mut bytes = 0usize;
            let mut cutoff = None;
            for row in &candidates {
                bytes = bytes.saturating_add(row_byte_cost(row));
                cutoff = Some(row.revision);
                if bytes >= max_bytes {
                    break;
                }
            }
            let Some(cutoff) = cutoff else {
                return Ok((Vec::new(), through));
            };
            let rows = self.fetch_rows(selector, after, cutoff, None, None).await?;
            Ok((rows, cutoff))
        })
    }
    fn initial_after(&self, selector: &Self::Selector) -> FrontierRevision {
        match selector {
            SqliteFrontierSelector::All { after } => *after,
            SqliteFrontierSelector::Keys(_) | SqliteFrontierSelector::Namespaces(_) => 0,
        }
    }
    fn row_revision(&self, row: &GenericRow) -> FrontierRevision {
        row.revision
    }
    fn committed_revision(
        &self,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<FrontierRevision, SqliteReadError>> + Send + '_,
        >,
    > {
        let database = self.sql.clone();
        let id = Arc::clone(&self.frontier_id);
        Box::pin(async move {
            let id = id.to_string();
            let v = database
                .read(|read| Box::pin(queries::frontier_revision(read, id)))
                .await
                .map_err(|e| Box::new(e) as SqliteReadError)?;
            Ok(u64::try_from(v).expect("revision non-negative"))
        })
    }
    fn fetch_rows<'a>(
        &'a self,
        selector: &'a Self::Selector,
        after: FrontierRevision,
        through: FrontierRevision,
        exact: Option<FrontierRevision>,
        limit: Option<usize>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Vec<GenericRow>, SqliteReadError>> + Send + 'a>,
    > {
        let id = Arc::clone(&self.frontier_id);
        let database = self.sql.clone();
        let codec = self.codec.clone();
        let selector = selector.clone();
        Box::pin(async move {
            let mut q = Sql::new(
                "SELECT key, revision, value FROM generic_frontier_entries WHERE frontier_id = ",
            );
            q.bind(id.as_ref());
            q.push(" AND revision > ");
            q.bind(i64::try_from(after).expect("revision fits SQLite"));
            q.push(" AND revision <= ");
            q.bind(i64::try_from(through).expect("revision fits SQLite"));
            if let Some(r) = exact {
                q.push(" AND revision = ");
                q.bind(i64::try_from(r).expect("revision fits SQLite"));
            }
            match selector {
                SqliteFrontierSelector::All { after: bound } => {
                    if bound > after {
                        q.push(" AND revision > ");
                        q.bind(i64::try_from(bound).expect("revision fits SQLite"));
                    }
                }
                SqliteFrontierSelector::Keys(keys) => {
                    if keys.is_empty() {
                        return Ok(Vec::new());
                    }
                    q.push(" AND (");
                    let mut first = true;
                    for (k, bound) in keys {
                        if !first {
                            q.push(" OR ");
                        }
                        first = false;
                        q.push("(key = ");
                        q.bind(codec.encode_key(&k));
                        q.push(" AND revision > ");
                        q.bind(i64::try_from(bound).expect("revision fits SQLite"));
                        q.push(")");
                    }
                    q.push(")");
                }
                SqliteFrontierSelector::Namespaces(namespaces) => {
                    if namespaces.is_empty() {
                        return Ok(Vec::new());
                    }
                    q.push(" AND (");
                    let mut first = true;
                    for (namespace, bound) in namespaces {
                        if !first {
                            q.push(" OR ");
                        }
                        first = false;
                        q.push("(namespace = ");
                        q.bind(namespace);
                        q.push(" AND revision > ");
                        q.bind(i64::try_from(bound).expect("revision fits SQLite"));
                        q.push(")");
                    }
                    q.push(")");
                }
            }
            q.push(" ORDER BY revision, key");
            if let Some(n) = limit {
                q.push(" LIMIT ");
                q.bind(i64::try_from(n).expect("limit fits SQLite"));
            }
            let rows = database
                .read(move |read| Box::pin(async move { q.query(read).await }))
                .await
                .map_err(|e| Box::new(e) as SqliteReadError)?
                .rows;
            rows.into_iter()
                .map(|r| {
                    Ok(GenericRow {
                        key: r.get("key")?,
                        revision: u64::try_from(r.get::<i64>("revision")?)
                            .expect("revision non-negative"),
                        value: r.get("value")?,
                    })
                })
                .collect()
        })
    }
    fn decode_row(
        &self,
        row: GenericRow,
    ) -> Result<Option<FrontierEntry<Self::Key, Self::Value>>, SqliteReadError> {
        Ok(Some(FrontierEntry {
            key: self.codec.decode_key(&row.key)?,
            revision: row.revision,
            // Older frontier rows may encode a deletion as an empty BLOB
            // rather than SQL NULL. Both represent an absent value.
            value: row
                .value
                .filter(|value| !value.is_empty())
                .map(|value| self.codec.decode_value(&value))
                .transpose()?,
        }))
    }
}

#[async_trait]
impl<C: SqliteFrontierCodec> KeyedFrontier<C::Key, C::Value> for SqliteKeyedFrontier<C> {
    type Selector = SqliteFrontierSelector<C::Key>;
    type Context<'a>
        = Tx
    where
        Self: 'a;
    type Transaction<'a>
        = SqliteKeyedFrontierTransaction<C>
    where
        Self: 'a;
    async fn begin<'a>(&'a self) -> KeyedFrontierResult<Self::Transaction<'a>> {
        SqliteKeyedFrontier::begin(self).await
    }
    async fn begin_with_context<'a>(
        &'a self,
        context: Self::Context<'a>,
    ) -> KeyedFrontierResult<Self::Transaction<'a>> {
        Ok(self.begin_with_context(context))
    }
    async fn open(
        &self,
        selector: Self::Selector,
    ) -> KeyedFrontierResult<Box<dyn KeyedFrontierReader<C::Key, C::Value> + '_>> {
        open_sqlite_reader(self.clone(), selector).await
    }
}

pub struct SqliteKeyedFrontierTransaction<C: SqliteFrontierCodec> {
    transaction: Option<Tx>,
    frontier_id: Arc<str>,
    codec: C,
    changed: Arc<Notify>,
    staged: BTreeMap<C::Key, Option<C::Value>>,
    reserved_revision: Option<FrontierRevision>,
}

fn backend<E: std::error::Error + Send + Sync + 'static>(e: E) -> KeyedFrontierError {
    KeyedFrontierError::Backend(Box::new(e))
}

impl<C: SqliteFrontierCodec> SqliteKeyedFrontierTransaction<C> {
    fn tx(&mut self) -> KeyedFrontierResult<&mut Tx> {
        self.transaction
            .as_mut()
            .ok_or_else(|| backend(std::io::Error::other("sqlite frontier transaction missing")))
    }
    async fn current_revision(&mut self) -> KeyedFrontierResult<FrontierRevision> {
        let frontier_id = self.frontier_id.to_string();
        let v = queries::frontier_revision(self.tx()?, frontier_id)
            .await
            .map_err(backend)?;
        u64::try_from(v).map_err(backend)
    }
}

#[async_trait]
impl<C: SqliteFrontierCodec> KeyedFrontierTransaction<C::Key, C::Value>
    for SqliteKeyedFrontierTransaction<C>
{
    type Context = Tx;
    fn context_mut(&mut self) -> &mut Self::Context {
        self.transaction
            .as_mut()
            .expect("sqlite frontier transaction present")
    }
    async fn revision(&mut self) -> KeyedFrontierResult<FrontierRevision> {
        if let Some(r) = self.reserved_revision {
            return Ok(r);
        }
        let frontier_id = self.frontier_id.to_string();
        let v = queries::frontier_next_revision(self.tx()?, frontier_id)
            .await
            .map_err(backend)?;
        let r = u64::try_from(v).map_err(backend)?;
        self.reserved_revision = Some(r);
        Ok(r)
    }
    fn isolation(&self) -> TransactionIsolation {
        TransactionIsolation::Serializable
    }
    async fn get(&mut self, key: &C::Key) -> KeyedFrontierResult<Option<C::Value>> {
        if let Some(v) = self.staged.get(key) {
            return Ok(v.clone());
        }
        let frontier_id = self.frontier_id.to_string();
        let encoded_key = self.codec.encode_key(key);
        let raw = queries::frontier_entry_value(self.tx()?, frontier_id, encoded_key)
            .await
            .map_err(backend)?
            .flatten();
        raw.map(|v| {
            self.codec
                .decode_value(&v)
                .map_err(KeyedFrontierError::Backend)
        })
        .transpose()
    }
    async fn put(&mut self, key: C::Key, value: C::Value) -> KeyedFrontierResult<()> {
        self.staged.insert(key, Some(value));
        Ok(())
    }
    async fn delete(&mut self, key: C::Key) -> KeyedFrontierResult<()> {
        self.staged.insert(key, None);
        Ok(())
    }
    async fn commit(mut self) -> KeyedFrontierResult<FrontierRevision> {
        let changed = !self.staged.is_empty() || self.reserved_revision.is_some();
        let revision = if changed {
            self.revision().await?
        } else {
            self.current_revision().await?
        };
        let frontier_id = Arc::clone(&self.frontier_id);
        let codec = self.codec.clone();
        let staged = std::mem::take(&mut self.staged);
        let revision_i64 = i64::try_from(revision).map_err(backend)?;
        for (key, value) in staged {
            queries::frontier_upsert_entry(
                self.tx()?,
                frontier_id.to_string(),
                codec.namespace(&key),
                codec.encode_key(&key),
                revision_i64,
                value.map(|value| codec.encode_value(&value)),
            )
            .await
            .map_err(backend)?;
        }
        Database::commit(
            self.transaction
                .take()
                .expect("sqlite frontier transaction present"),
        )
        .await
        .map_err(backend)?;
        if changed {
            self.changed.notify_waiters();
        }
        Ok(revision)
    }
    async fn rollback(mut self) -> KeyedFrontierResult<()> {
        Database::rollback(
            self.transaction
                .take()
                .expect("sqlite frontier transaction present"),
        )
        .await
        .map_err(backend)
    }
}

#[cfg(test)]
#[path = "sqlite_generic_tests.rs"]
mod tests;
