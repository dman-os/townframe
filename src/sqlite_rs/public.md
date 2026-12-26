# Public API of `sqlite_rs`

Written by `cargo x guardrails api --package sqlite_rs --bless`.

External crates in signatures: `color_eyre`, `serde`.

## sqlite_rs

```rust
pub use native::test_support;

macro_rules! impl_wit_sqlite_backend {
    ($connection:ty, $transaction:ty, $read_transaction:ty, $types:ident $(,)?);
    (@ statements $resource:ty);
}

pub static INSTR_SQL: [std::sync::atomic::AtomicU64; 5] = _;
pub static INSTR_SQL_CALLERS: StdMutex<Option<std::collections::HashMap<String, u64>>> = _;
pub static INSTR_WRITE_HOLD: [std::sync::atomic::AtomicU64; 3] = _;

pub struct Arm { /* private fields */ }
impl Arm {
    pub fn on(
        when: impl Fn(&[String]) -> bool + Send + Sync + 'static,
        fault: Fault,
    ) -> Self;
    pub fn writing(needle: &'static str, fault: Fault) -> Self;
    pub fn after(mut self, n: usize) -> Self;
}

#[derive(Clone, Copy)]
pub struct BackendRef<'a, B: ?Sized>(_);
impl<'a, B: ?Sized> BackendRef<'a, B> {
    pub fn new(backend: &'a B) -> Self;
    pub async fn query(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>
    where
        B: SqliteReadBackend;
    pub async fn execute(
        &self,
        sql: impl Into<String>,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>
    where
        B: SqliteBackend;
    pub async fn execute_batch(&self, sql: impl Into<String>) -> SqlResult<ExecuteResult>
    where
        B: SqliteBackend;
}
impl<B: SqliteBackend + ?Sized> Executor for BackendRef<'_, B>;
impl<B: SqliteReadBackend + ?Sized> QueryExecutor for BackendRef<'_, B>;

pub trait BindTuple {
    fn bind_tuple(self, sql: &mut Sql);
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type Database = WebDb;
#[derive(Clone)]
pub struct Database { /* private fields */ }
impl Database {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>;
    pub fn supports_concurrent_readers(&self) -> bool;
    pub async fn drain_workers(&self);
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult>;
    pub async fn begin_write(&self) -> SqlResult<Tx>;
    pub async fn begin_read(&self) -> SqlResult<ReadTx>;
    pub async fn migrate(&self) -> SqlResult<()>;
    pub async fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> SqlResult<()>;
    pub async fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>>;
    pub async fn evict_idle(&self);
}
impl std::fmt::Debug for Database;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExecuteResult {
    pub rows_affected: u64,
    pub last_insert_rowid: i64,
    pub result_set: ResultSet,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Execution {
    Pool,
    Inline,
}

pub trait Executor: QueryExecutor {
    fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> impl Future<Output = SqlResult<ExecuteResult>> + Send;
    fn execute_batch(
        &self,
        sql: &str,
    ) -> impl Future<Output = SqlResult<ExecuteResult>> + Send;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    FailBeforeCommit,
    FailAfterCommit,
    CrashBeforeCommit,
    CrashAfterCommit,
}

pub struct FaultyDb<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> FaultyDb<D> {
    pub fn new(inner: D) -> Self;
    pub fn inner(&self) -> &D;
    pub fn arm(&self, arm: Arm);
    pub fn crashed(&self) -> bool;
    pub fn injected(&self) -> u64;
    pub fn commits(&self) -> u64;
    pub fn recover(&self);
    pub fn on_crash(&self, hook: impl FnOnce() + Send + 'static);
    pub fn arm_statement(&self, at: usize, how: Statement);
    pub fn disarm(&self);
    pub fn writes(&self) -> usize;
    pub fn reached(&self) -> impl Future<Output = ()> + Send + '_;
}
impl<D: SqliteDb> Clone for FaultyDb<D>;
impl<D: SqliteDb> SqliteDb for FaultyDb<D>;

pub struct FaultyRead<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> QueryExecutor for FaultyRead<D>;

pub struct FaultyWrite<D: SqliteDb> { /* private fields */ }
impl<D: SqliteDb> Executor for FaultyWrite<D>;
impl<D: SqliteDb> QueryExecutor for FaultyWrite<D>;

pub trait FromRow: Sized {
    fn from_row(row: &Row) -> SqlResult<Self>;
}

pub trait FromValue: Sized {
    fn from_value(value: &SqlValue, column: &str) -> SqlResult<Self>;
}

pub trait IntoParams: Send {
    fn into_params(self) -> Vec<SqlValue>;
}

pub trait IntoValue {
    fn into_value(self) -> SqlValue;
}

#[derive(Clone, Debug, PartialEq)]
pub struct Json<T>(pub T);
impl<T: serde::Serialize> Json<T> {
    pub fn into_value(self) -> SqlResult<SqlValue>;
}
impl<T: serde::de::DeserializeOwned> FromRow for Json<T>;
impl<T: serde::de::DeserializeOwned> FromValue for Json<T>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Migration<'sql> {
    pub version: i64,
    pub name: &'sql str,
    pub sql: &'sql str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationState {
    Applied,
    Pending,
}

pub trait QueryExecutor: Sync {
    fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> impl Future<Output = SqlResult<ResultSet>> + Send;
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type ReadTx = WebRead;
pub struct ReadTx(_);
impl ReadTx {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn rollback(self) -> SqlResult<()>;
}

pub enum Reader<D: SqliteDb> {
    Snapshot(D::Read),
    Shared(Arc<D::Write>),
}
impl<D: SqliteDb> Reader<D> {
    pub async fn snapshot(db: &D) -> SqlResult<Self>;
    pub async fn end(self) -> SqlResult<()>;
}
impl<D: SqliteDb> QueryExecutor for Reader<D>;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResultSet {
    pub columns: Arc<[String]>,
    pub rows: Vec<Row>,
}
impl ResultSet {
    pub fn one<T: FromRow>(self) -> SqlResult<T>;
    pub fn optional<T: FromRow>(self) -> SqlResult<Option<T>>;
    pub fn all<T: FromRow>(self) -> SqlResult<Vec<T>>;
    pub fn one_with<T>(self, decode: impl Fn(&Row) -> SqlResult<T>) -> SqlResult<T>;
    pub fn optional_with<T>(
        self,
        decode: impl Fn(&Row) -> SqlResult<T>,
    ) -> SqlResult<Option<T>>;
    pub fn all_with<T>(
        self,
        decode: impl Fn(&Row) -> SqlResult<T>,
    ) -> SqlResult<Vec<T>>;
}

#[derive(Clone, Debug, PartialEq)]
pub struct Row { /* private fields */ }
impl Row {
    pub fn from_values(columns: Arc<[String]>, values: Vec<SqlValue>) -> Self;
    pub fn into_values(self) -> Vec<SqlValue>;
    pub fn get<T: FromValue>(&self, column: &str) -> SqlResult<T>;
    pub fn value_at(&self, index: usize) -> Option<&SqlValue>;
    pub fn get_at<T: FromValue>(&self, index: usize) -> SqlResult<T>;
    pub fn require_width(&self, expected: usize) -> SqlResult<()>;
}
impl FromRow for Row;

#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    pub execution: Execution,
    pub workers: usize,
    pub max_readers_per_db: usize,
    pub idle_timeout: Duration,
    pub cache_size_kib: i64,
    pub statement_cache_size: usize,
    pub statement_delay: Duration,
    pub web_rules: bool,
}
impl Default for RuntimeConfig;

pub struct Savepoint<'parent> { /* private fields */ }
impl Savepoint<'_> {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>;
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult>;
    pub async fn savepoint(&mut self, name: &str) -> SqlResult<Savepoint<'_>>;
    pub async fn release(self) -> SqlResult<()>;
    pub async fn rollback(self) -> SqlResult<()>;
}
impl Drop for Savepoint<'_>;

pub type ScopedFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub struct SharedTx<W> { /* private fields */ }
impl<W: Send + Sync + 'static> SharedTx<W> {
    pub async fn reader<D: SqliteDb<Write = W>>(&self, db: &D) -> SqlResult<Reader<D>>;
}
impl<W> SharedTx<W> {
    pub fn new() -> Self;
    pub fn open(&self, tx: W);
    pub fn close(&self) -> W;
    pub fn current(&self) -> Option<Arc<W>>;
    pub fn is_open(&self) -> bool;
}
impl<W> Clone for SharedTx<W>;
impl<W> Default for SharedTx<W>;

#[derive(Clone, Debug, Default)]
pub struct Sql { /* private fields */ }
impl Sql {
    pub fn new(text: impl Into<String>) -> Self;
    pub fn push(&mut self, text: &str) -> &mut Self;
    pub fn bind(&mut self, value: impl IntoValue) -> &mut Self;
    pub fn ident(&mut self, name: &str) -> &mut Self;
    pub fn bind_list<T: IntoValue>(
        &mut self,
        values: impl IntoIterator<Item = T>,
    ) -> &mut Self;
    pub fn bind_tuples<T: BindTuple>(
        &mut self,
        rows: impl IntoIterator<Item = T>,
    ) -> &mut Self;
    pub fn as_parts(&self) -> (&str, &[SqlValue]);
    pub async fn query(&self, executor: &impl QueryExecutor) -> SqlResult<ResultSet>;
    pub async fn execute(&self, executor: &impl Executor) -> SqlResult<ExecuteResult>;
}

#[derive(Debug, thiserror::Error)]
pub enum SqlError {
    InvalidParams(String),
    InvalidQuery(String),
    Decode { column: String, message: String },
    NoRows,
    TooManyRows,
    Busy(String),
    Closed,
    Unexpected(String),
}
impl From<rusqlite::Error> for SqlError;

pub type SqlResult<T> = Result<T, SqlError>;

#[derive(Clone, Debug, PartialEq)]
pub enum SqlValue {
    Null,
    Integer(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}
impl FromValue for SqlValue;
impl IntoValue for SqlValue;

pub trait SqliteBackend: SqliteReadBackend {
    fn execute(
        &self,
        sql: String,
        params: Vec<SqlValue>,
    ) -> impl std::future::Future<Output = SqlResult<ExecuteResult>> + Send;
    fn execute_batch(
        &self,
        sql: String,
    ) -> impl std::future::Future<Output = SqlResult<ExecuteResult>> + Send;
}

pub trait SqliteDb: Clone + Send + Sync + 'static {
    type Write: Executor + Send + 'static;
    type Read: QueryExecutor + Send + 'static;
    fn begin_write(&self) -> impl Future<Output = SqlResult<Self::Write>> + Send;
    fn begin_read(&self) -> impl Future<Output = SqlResult<Self::Read>> + Send;
    fn commit(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send;
    fn rollback(tx: Self::Write) -> impl Future<Output = SqlResult<()>> + Send;
    fn end_read(tx: Self::Read) -> impl Future<Output = SqlResult<()>> + Send;
    fn supports_concurrent_readers(&self) -> bool;
    fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> impl Future<Output = SqlResult<()>> + Send { .. }
    fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> impl Future<Output = SqlResult<Vec<(Migration<'sql>, MigrationState)>>> + Send { .. }
    fn write<T, E, F>(&self, body: F) -> impl Future<Output = Result<T, E>> + Send
    where
        T: Send,
        E: From<SqlError> + Send,
        F: for<'t> FnOnce(&'t mut Self::Write) -> ScopedFuture<'t, Result<T, E>> + Send { .. }
    fn read<T, E, F>(&self, body: F) -> impl Future<Output = Result<T, E>> + Send
    where
        T: Send,
        E: From<SqlError> + Send,
        F: for<'t> FnOnce(&'t Self::Read) -> ScopedFuture<'t, Result<T, E>> + Send { .. }
}

pub trait SqliteReadBackend: Sync {
    fn query(
        &self,
        sql: String,
        params: Vec<SqlValue>,
    ) -> impl std::future::Future<Output = SqlResult<ResultSet>> + Send;
}

pub struct SqliteRuntime { /* private fields */ }
impl SqliteRuntime {
    pub fn new(cfg: RuntimeConfig) -> Self;
    pub fn database(
        &self,
        path: impl Into<PathBuf>,
        migrations: &[Migration<'static>],
        migration_table: &str,
    ) -> Database;
    pub fn ephemeral(&self, migrations: &[Migration<'static>]) -> Res<Database>;
    pub fn live_database_count(&self) -> usize;
    pub async fn drain_workers(&self);
    pub fn execution(&self) -> Execution;
    pub fn open_connection_count(&self) -> usize;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Statement {
    Fail,
    Hang,
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub type Tx = WebWrite;
pub struct Tx { /* private fields */ }
impl Tx {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>;
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult>;
    pub async fn commit(mut self) -> SqlResult<()>;
    pub async fn rollback(mut self) -> SqlResult<()>;
    pub async fn savepoint(&mut self, name: &str) -> SqlResult<Savepoint<'_>>;
}
impl Drop for Tx;

#[derive(Clone)]
pub struct WebDb { /* private fields */ }
impl WebDb {
    pub fn open_memory(name: &str) -> SqlResult<Self>;
    pub fn open_opfs(name: &str) -> SqlResult<Self>;
    pub async fn begin_write(&self) -> SqlResult<WebWrite>;
    pub async fn begin_read(&self) -> SqlResult<WebRead>;
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>;
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult>;
    pub fn supports_concurrent_readers(&self) -> bool;
    pub async fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> SqlResult<()>;
    pub async fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>>;
}
impl SqliteDb for WebDb;

pub struct WebRead { /* private fields */ }
impl WebRead {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn rollback(mut self) -> SqlResult<()>;
}
impl Drop for WebRead;

pub struct WebWrite { /* private fields */ }
impl WebWrite {
    pub async fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ResultSet>;
    pub async fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> SqlResult<ExecuteResult>;
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult>;
    pub async fn commit(mut self) -> SqlResult<()>;
    pub async fn rollback(mut self) -> SqlResult<()>;
}
impl Drop for WebWrite;

pub trait WitConnection: SqliteBackend + Send + Sync + 'static {
    type Transaction: SqliteBackend + Send + 'static;
    type ReadTransaction: SqliteReadBackend + Send + 'static;
    fn begin_transaction(
        &self,
    ) -> impl Future<Output = SqlResult<Self::Transaction>> + Send;
    fn begin_read_transaction(
        &self,
    ) -> impl Future<Output = SqlResult<Self::ReadTransaction>> + Send;
    fn commit(
        transaction: Self::Transaction,
    ) -> impl Future<Output = SqlResult<()>> + Send;
    fn rollback(
        transaction: Self::Transaction,
    ) -> impl Future<Output = SqlResult<()>> + Send;
    fn end_read(
        transaction: Self::ReadTransaction,
    ) -> impl Future<Output = SqlResult<()>> + Send;
}

pub struct WitDb<C: WitConnection>(_);
impl<C: WitConnection> WitDb<C> {
    pub fn new(connection: C) -> Self;
    pub fn connection(&self) -> &C;
}
impl<C: WitConnection> Clone for WitDb<C>;
impl<C: WitConnection> SqliteDb for WitDb<C>;

pub struct WitRead<C: WitConnection>(_);
impl<C: WitConnection> QueryExecutor for WitRead<C>;

pub struct WitWrite<C: WitConnection>(_);
impl<C: WitConnection> Executor for WitWrite<C>;
impl<C: WitConnection> QueryExecutor for WitWrite<C>;

pub async fn install_opfs_pool(directory: &str, capacity: usize) -> SqlResult<()>;
pub fn init_sqlite_vec();
pub fn migration_status<'sql>(
    connection: &RusConnection,
    table: &str,
    migrations: &[Migration<'sql>],
) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>>;
pub fn run_migrations(
    connection: &mut RusConnection,
    table: &str,
    migrations: &[Migration<'_>],
) -> SqlResult<()>;
```
