//! Portable SQLite runtime shared by native callers and the
//! `townframe:sqlite` WASI host.
//!
//! Four things that `sqlx`/`SqlCtx` fuse together are deliberately
//! separated here:
//!
//! ```text
//! Database handle  (cheap, lazy: no thread, no connection)
//!        |
//! SqliteRuntime    (one per process: idle eviction, and the executor)
//!        |
//! Executor         (where a statement runs: `Pool` workers or `Inline`; see exec.rs)
//!        |
//! Connections      (opened on first use, leased per op/tx, evicted idle)
//! ```
//!
//! A `Database` handle is just configuration: creating one must not pay
//! the per-database pool/thread cost noted in `daybook_core::local_state`.
//! Connections exist only while a database is in use, plus an idle grace period.
//!
//! Concurrency model (WAL): one write connection per database leased
//! exclusively (at most one writer / one write transaction per database),
//! up to `max_readers_per_db` read connections leased per operation. The
//! leases are handed out by a small waker-queue gate (gate.rs) that belongs to
//! no async runtime. A transaction leases its *connection* for its whole
//! lifetime, never a thread.
//!
//! # Choosing the executor
//!
//! `RuntimeConfig::execution` picks how statements run, and everything else in this
//! module behaves the same under both.
//!
//! - `Execution::Pool` (the default) dispatches each statement to the shared
//!   worker threads and awaits the reply; the connection sits thread-free
//!   between statements. Pick it for a multi-threaded host, where a statement
//!   must not block an executor thread.
//! - `Execution::Inline` calls SQLite on the polling thread. Its statement
//!   futures are ready on the first poll, so a statement costs no queue hop, no
//!   reply channel and no copy of the SQL text. Pick it for a single-threaded
//!   host (a current-thread runtime, or a test) where a hop only adds cost.
//!   It runs no background tasks: idle connections are closed when a lease is
//!   taken. A statement blocks its thread for as long as SQLite takes.
//!
//! Under either executor a write transaction holds the database's writer until it
//! ends, so an `.await` on anything but the transaction's own statements keeps every other
//! writer waiting. Under `Inline` the waiting writers are other tasks of the same thread
//! and nothing runs them while the holder is stuck on something that depends on them.
//! `SqliteDb::write` scopes a transaction to a closure to make that easy to avoid.
//!
//! A single-threaded run of an existing suite is one environment variable away:
//! `SQLITE_RS_EXECUTION=inline cargo nextest run -p keyline_sqlite` makes the suites that
//! build their runtime through `test_support::execution()` use `Inline`.
//!
//! # Boot, embedded migrations, and raw SQL
//!
//! Migration bodies are compiled into the executable, not loaded at deployment.
//! Registration is lazy; `migrate()` eagerly applies pending versions. Ordinary
//! operations also migrate on first use. `migration_status` never applies migrations
//! or creates a missing database. History must be a contiguous prefix of the supplied
//! migration list; changed checksums and unknown versions are errors. There is no SQLx
//! history adoption. Each migration has its own transaction.
//!
//! ```no_run
//! use sqlite_rs::{Migration, RuntimeConfig, SqliteRuntime, IntoValue};
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let runtime = SqliteRuntime::new(RuntimeConfig::default());
//! const MIGRATIONS: &[Migration<'static>] = &[Migration {
//!     version: 1,
//!     name: "001_init.sql",
//!     sql: include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/sqlite/migrations/001_init.sql")),
//! }];
//! let db = runtime.database("state.sqlite", MIGRATIONS, "_app_migrations");
//! let status = db.migration_status("_app_migrations", MIGRATIONS).await?;
//! db.migrate().await?;
//! let inserted = db.execute(
//!     "INSERT INTO items (name) VALUES (:name) RETURNING id",
//!     &["Ada".into_value()],
//! ).await?;
//! let id: i64 = inserted.result_set.one()?;
//! assert_eq!(inserted.rows_affected, 1);
//! let name: Option<String> = db.query(
//!     "SELECT name FROM items WHERE id = :id", &[id.into_value()],
//! ).await?.optional()?;
//! db.execute_batch("CREATE TABLE IF NOT EXISTS marker (id INTEGER);").await?;
//! # Ok(()) }
//! ```
//!
//! Defaults: the `Pool` executor with four workers, two readers per database, 30-second idle eviction,
//! an 8000-KiB page-cache budget and 64 cached statements per connection. Clones of
//! a `Database` share its pools; register each database once at boot and clone that
//! handle. Handles keep the runtime alive. `ephemeral()` returns a file-backed test
//! database whose directory is retained by its handles and in-flight operations.
//!
//! # RAII transactions, savepoints, and read snapshots
//!
//! Commit is explicit. Drop queues rollback, retaining the lease until cleanup
//! completes; use `rollback().await` to wait. Cancellation does not interrupt an
//! already-submitted statement or commit. Per-transaction submission order survives
//! cancellation. A savepoint exclusively borrows its parent; use the guard for all
//! work inside it. `release()` keeps changes, `rollback()` and Drop discard them.
//! Raw transaction-control SQL is rejected: use the typed methods instead.
//!
//! ```
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let db = sqlite_rs::test_support::db(&[])?;
//! db.execute_batch("CREATE TABLE items (name TEXT NOT NULL)").await?;
//! let mut tx = db.begin_write().await?;
//! tx.execute("INSERT INTO items VALUES ('kept')", &[]).await?;
//! {
//!     let mut part = tx.savepoint("import").await?;
//!     part.execute("INSERT INTO items VALUES ('discarded')", &[]).await?;
//!     let nested = part.savepoint("nested").await?;
//!     nested.release().await?;
//! }
//! tx.commit().await?;
//! let snapshot = db.begin_read().await?;
//! db.execute("INSERT INTO items VALUES ('later')", &[]).await?;
//! assert_eq!(snapshot.query("SELECT name FROM items", &[]).await?.all::<String>()?, vec!["kept"]);
//! snapshot.rollback().await?;
//! # Ok(()) }
//! # tokio::runtime::Runtime::new().unwrap().block_on(example()).unwrap();
//! ```
//!
//! Read snapshots are pinned at `begin_read()`, not at the first user query. They
//! use a reader lease, permit concurrent WAL writers, and expose no execute method.
//! `Database::query` and snapshot queries reject writes before stepping statements.
//!
//! ```compile_fail
//! # async fn example(db: sqlite_rs::Database) {
//! let snapshot = db.begin_read().await.unwrap();
//! snapshot.execute("DELETE FROM items", &[]).await.unwrap();
//! # }
//! ```
//!
//! ```compile_fail
//! # async fn example(db: sqlite_rs::Database) {
//! let mut tx = db.begin_write().await.unwrap();
//! let part = tx.savepoint("part").await.unwrap();
//! tx.commit().await.unwrap();
//! part.release().await.unwrap();
//! # }
//! ```
//!
//! # Dynamic SQL and existing Rust types
//!
//! `push` accepts trusted SQL fragments only. Values go through `bind`, `bind_list`,
//! or `bind_tuples`; identifiers go through `ident` (ASCII letters/digits/underscore,
//! optionally hyphens after the first character, quoted as one identifier). Invalid
//! identifiers panic. Empty lists produce SQLite's valid `IN ()`: false for `IN`,
//! true for `NOT IN`. Oversized statements return SQLite's parameter-limit error;
//! there is no hidden chunking or implicit change in transaction semantics.
//!
//! ```
//! use sqlite_rs::{FromRow, Row, Sql, SqlResult};
//! #[derive(Debug, PartialEq)]
//! struct Item { id: i64, name: String }
//! impl FromRow for Item {
//!     fn from_row(row: &Row) -> SqlResult<Self> {
//!         Ok(Self { id: row.get("id")?, name: row.get("name")? })
//!     }
//! }
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let db = sqlite_rs::test_support::db(&[])?;
//! db.execute_batch("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)").await?;
//! Sql::new("INSERT INTO items (name) VALUES (").bind("Ada").push(")").execute(&db).await?;
//! let mut sql = Sql::new("SELECT id, name FROM ");
//! sql.ident("items").push(" WHERE (id, name) IN ").bind_tuples([(1_i64, "Ada")]);
//! let items: Vec<Item> = sql.query(&db).await?.all()?;
//! assert_eq!(items, vec![Item { id: 1, name: "Ada".into() }]);
//! let pair: (i64, String) = db.query("SELECT id, name FROM items", &[]).await?.one()?;
//! # Ok(()) }
//! # tokio::runtime::Runtime::new().unwrap().block_on(example()).unwrap();
//! ```
//!
//! `one()` requires exactly one row; `optional()` permits zero or one; both reject
//! multiple rows. `all()` accepts any count. Scalars and tuples require an exact
//! column count. Named `FromRow` mappings can select the fields they need. Decode
//! errors include the column name; text decoding is strict UTF-8. `Json<T>` supports
//! explicit fallible serialization through `into_value()` and typed JSON decoding.
//!
//! # Checked-in SQL and generated rows
//!
//! Put migrations in `sqlite/migrations/NNN_name.sql`, queries in `sqlite/queries/`,
//! then run `cargo x sql gen <crate-dir>`. The generated `sqlite/gen.rs` contains
//! embedded `MIGRATIONS` and functions generic over `QueryExecutor` or `Executor`:
//! the same function accepts a database, transaction, savepoint, or (for reads) snapshot.
//!
//! ```sql
//! -- name: get_item :optional
//! -- param: id i64
//! -- returns: id i64, name String
//! SELECT id
//!      , name
//!   FROM items
//!  WHERE id = :id;
//! ```
//!
//! ```rust,standalone_crate
//! use sqlite_rs as sqlite_rs_alias;
//! # mod gen_tests {
//! #     pub struct ItemSummary { pub id: i64, pub name: String }
//! #     pub type ExternalRange = std::ops::Range<i64>;
//! # }
//! mod queries {
//!     include!(concat!(env!("CARGO_MANIFEST_DIR"), "/sqlite/gen.rs"));
//! }
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let db = sqlite_rs::test_support::db(queries::MIGRATIONS)?;
//! let tx = db.begin_write().await?;
//! let inserted = queries::insert_returning(&tx, "Ada".into()).await?;
//! let item = queries::get_item(&tx, inserted.id).await?.unwrap();
//! assert_eq!(item.name, "Ada");
//! tx.commit().await?;
//! let names = queries::names_by_ids(&db, sqlite_rs::Json(vec![inserted.id])).await?;
//! assert_eq!(names, vec!["Ada"]);
//! # Ok(()) }
//! # fn main() { tokio::runtime::Runtime::new().unwrap().block_on(example()).unwrap(); }
//! ```
//!
//! Multi-column queries generate `GetItemRow` with public fields and `FromRow`;
//! single-column queries return scalars. Add `-- into: crate::items::Item` to construct
//! an existing struct instead. Its fields must be accessible and match the declared
//! result; Rust compilation checks that contract. For private fields or invariant-
//! enforcing constructors, convert a generated row with `TryFrom` instead.
//!
//! Headers support `i64`, `f64`, `String`, `Vec<u8>`, `bool`, their `Option` forms,
//! and `Json<Vec<T>>`. `json_each(:ids)` supports a static list query. The checker
//! prepares SQL and checks parameter order and result names; SQLite's dynamic types
//! still require runtime decoding. `:one`/`:optional`/`:many` writes with `RETURNING`
//! use the writer connection and return decoded rows; `:exec` returns `ExecuteResult`.
//!
//! ```text
//! cargo x sql check --all
//! cargo x sql gen --check --all
//! cargo x sql migrate src/app state.sqlite --table _app_migrations --status
//! cargo x sql migrate src/app state.sqlite --table _app_migrations --dry-run
//! cargo x sql migrate src/app state.sqlite --table _app_migrations
//! ```
//!
//! `--dry-run` reports the pending plan without executing migration SQL. It is not
//! a rehearsal of writes against the live database.

use crate::MigrationState;
use crate::portable::checksum;
use crate::portable::judge_history;
use crate::portable::validate_migrations;
pub(super) use crate::query::Executor;
pub(super) use crate::query::IntoParams;
pub(super) use crate::query::QueryExecutor;

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use color_eyre::eyre::Result as Res;
use color_eyre::eyre::WrapErr;
use rusqlite::Connection as RusConnection;
use tokio::sync::Mutex;
use tokio::sync::oneshot;
use utils_rs::expect_tags::ERROR_CHANNEL;
use utils_rs::expect_tags::ERROR_MUTEX;

use crate::ExecuteResult;
use crate::ResultSet;
use crate::Row;
use crate::SqlError;
use crate::SqlResult;
use crate::SqlValue;

pub use crate::portable::Migration;

mod exec;
use exec::Exec;
pub use exec::Execution;
use exec::StatementFn;

mod gate;
use gate::Gate;
use gate::Permit;

mod migrations;
pub use migrations::migration_status;
pub use migrations::run_migrations;

mod transaction;
pub use transaction::ReadTx;
pub use transaction::Savepoint;
pub use transaction::Tx;

mod web_rules;

// ---------------------------------------------------------------------------
// Values, rows, errors: the wire shape shared with townframe:sqlite.
// ---------------------------------------------------------------------------

impl From<rusqlite::Error> for SqlError {
    fn from(err: rusqlite::Error) -> Self {
        use rusqlite::Error::*;
        match &err {
            SqliteFailure(failure, _)
                if matches!(
                    failure.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                ) =>
            {
                SqlError::Busy(err.to_string())
            }
            InvalidParameterCount(..)
            | InvalidParameterName(_)
            | InvalidColumnType(..)
            | ToSqlConversionFailure(_) => SqlError::InvalidParams(err.to_string()),
            QueryReturnedNoRows | InvalidColumnName(_) | SqliteFailure(..) => {
                SqlError::InvalidQuery(err.to_string())
            }
            _ => SqlError::Unexpected(err.to_string()),
        }
    }
}
// ---------------------------------------------------------------------------
// Runtime config
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct RuntimeConfig {
    /// How statements run. See [`Execution`].
    pub execution: Execution,
    /// Worker threads of `Execution::Pool`; ignored by `Inline`.
    pub workers: usize,
    pub max_readers_per_db: usize,
    pub idle_timeout: Duration,
    pub cache_size_kib: i64,
    pub statement_cache_size: usize,
    /// A determinism test hook: real wall time every statement takes before it runs, on the
    /// worker (`Pool`) or on the polling thread (`Inline`). Zero in production. A host whose
    /// behaviour is a function of its seed must not change with it: a simulation runs once
    /// with and once without a delay and compares traces.
    pub statement_delay: Duration,
    /// Run every database of the runtime under the browser's single-connection rules
    /// (`web_rules.rs`): a transaction takes the one semaphore `WebDb` has, so a snapshot opened
    /// while the same task holds the writer (or the reverse) panics instead of working as it
    /// does on WAL, and `supports_concurrent_readers` is false. Defaults to the environment
    /// variable `SQLITE_RS_WEB_RULES=1`, which puts an existing suite under the browser's rules
    /// with no change of types.
    pub web_rules: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            execution: Execution::Pool,
            workers: 4,
            max_readers_per_db: 2,
            idle_timeout: Duration::from_secs(30),
            cache_size_kib: -8000,
            statement_cache_size: 64,
            statement_delay: Duration::ZERO,
            web_rules: web_rules::requested_by_env(),
        }
    }
}

// ---------------------------------------------------------------------------
// Runtime state and instrumentation
// ---------------------------------------------------------------------------

/// INSTR: process-wide SQLite counters: write leases, read leases, write-gate wait ns, worker jobs, worker busy ns.
pub static INSTR_SQL: [std::sync::atomic::AtomicU64; 5] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 5]; // INSTR
/// INSTR: how long write leases were held (permit acquired to lease dropped): [longest ns, total ns,
/// count]. A test zeroes it before an operation and reads it after, to see the longest writer hold.
pub static INSTR_WRITE_HOLD: [std::sync::atomic::AtomicU64; 3] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 3]; // INSTR
/// INSTR: every 16th lease's caller (first frames outside sqlite_rs, tokio, std and futures), counted by (write, frames).
/// Off (`None`) until a test sets it to `Some(HashMap::new())`: capturing and symbolizing a backtrace
/// is slow, and the symbol cache it fills stays live for the process, so nothing samples unless asked.
pub static INSTR_SQL_CALLERS: StdMutex<Option<std::collections::HashMap<String, u64>>> =
    StdMutex::new(None); // INSTR
fn instr_sample_caller(write: bool) {
    // INSTR
    static TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0); // INSTR
    if !TICK.fetch_add(1, Ordering::Relaxed).is_multiple_of(16) {
        return;
    } // INSTR
    if INSTR_SQL_CALLERS.lock().unwrap().is_none() {
        return;
    } // INSTR
    let trace = std::backtrace::Backtrace::force_capture().to_string(); // INSTR
    let frames: Vec<&str> = trace
        .lines()
        .map(str::trim)
        .filter(|line| !line.starts_with("at ") && line.contains(": "))
        .map(|line| line.split_once(": ").unwrap().1)
        .filter(|name| {
            (name.starts_with("big_")
                || name.starts_with("<big_")
                || name.starts_with("subduction")
                || name.starts_with("<subduction")
                || name.starts_with("keyhive")
                || name.starts_with("<keyhive")
                || name.starts_with("service_utils")
                || name.starts_with("<service_utils"))
                && !name.contains("{{closure}}{{closure}}{{closure}}")
        })
        .take(3)
        .collect(); // INSTR
    let key = format!("{} {}", if write { "W" } else { "R" }, frames.join(" <- ")); // INSTR
    // switched off since the check above: the sample is dropped
    if let Some(callers) = INSTR_SQL_CALLERS.lock().unwrap().as_mut() {
        *callers.entry(key).or_default() += 1;
    } // INSTR
} // INSTR

struct RuntimeInner {
    cfg: RuntimeConfig,
    exec: Exec,
    open_connections: Arc<AtomicUsize>,
    databases: StdMutex<Vec<std::sync::Weak<DbInner>>>,
    /// Inline only: when idle connections were last swept (see `evict_idle_databases`).
    last_sweep: StdMutex<Instant>,
    _eviction_lifetime: oneshot::Sender<()>,
}

impl RuntimeInner {
    async fn call<T, F>(&self, operation: F) -> SqlResult<T>
    where
        T: Send + 'static,
        F: FnOnce() -> SqlResult<T> + Send + 'static,
    {
        self.exec.call_on(None, operation).await
    }

    /// Close the idle connections of every database that has been unused for `idle_timeout`.
    fn evict_idle_databases(&self) {
        let databases: Vec<Arc<DbInner>> = {
            let mut registry = self.databases.lock().expect(ERROR_MUTEX);
            registry.retain(|database| database.strong_count() > 0);
            registry
                .iter()
                .filter_map(std::sync::Weak::upgrade)
                .collect()
        };
        for database in databases {
            database.evict_if_idle(&self.cfg);
        }
    }

    /// `Inline` has no thread to sweep in the background, so it sweeps on the calls it gets, at
    /// most once per idle interval.
    fn sweep_if_due(&self) {
        let interval = self.cfg.idle_timeout.max(Duration::from_millis(50));
        {
            let mut last = self.last_sweep.lock().expect(ERROR_MUTEX);
            if last.elapsed() < interval {
                return;
            }
            *last = Instant::now();
        }
        self.evict_idle_databases();
    }
}

/// One open connection. The lease semaphore guarantees exclusivity; the
/// mutex only makes the connection shareable across worker threads.
struct ConnSlot {
    conn: Arc<StdMutex<RusConnection>>,
    counter: Arc<AtomicUsize>,
}

impl ConnSlot {
    fn open(
        path: &std::path::Path,
        cfg: &RuntimeConfig,
        counter: Arc<AtomicUsize>,
        write: bool,
    ) -> SqlResult<Self> {
        let conn = RusConnection::open(path).map_err(SqlError::from)?;
        for (pragma, value) in [
            ("busy_timeout", "5000"),
            ("foreign_keys", "ON"),
            ("synchronous", "NORMAL"),
        ] {
            conn.pragma_update(None, pragma, value)
                .map_err(SqlError::from)?;
        }
        // Two connections opened concurrently on the same fresh file both try
        // the rollback->WAL transition. SQLite refuses the loser with
        // `SQLITE_BUSY` without consulting the busy handler, so retry until
        // the winner's conversion is visible. The busy handler above still
        // covers the case where the winner holds a write transaction.
        for attempt in 0..100 {
            match conn.pragma_update(None, "journal_mode", "WAL") {
                Ok(()) => break,
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if attempt < 99
                        && matches!(
                            err.code,
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        ) =>
                {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "opening is synchronous, and SQLite reports this conflict at once instead of waiting in its busy handler"
                    )]
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(err) => return Err(err.into()),
            }
        }
        conn.pragma_update(None, "cache_size", cfg.cache_size_kib)
            .map_err(SqlError::from)?;
        conn.set_prepared_statement_cache_capacity(cfg.statement_cache_size);
        authorize(&conn, !write);
        counter.fetch_add(1, Ordering::SeqCst);
        Ok(Self {
            conn: Arc::new(StdMutex::new(conn)),
            counter,
        })
    }
}

impl Drop for ConnSlot {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

struct DbInner {
    path: PathBuf,
    migrations: Vec<Migration<'static>>,
    migration_table: String,
    /// The browser's exclusion rules, when the runtime runs under them.
    web_rules: Option<Arc<web_rules::WebRules>>,
    writer: StdMutex<Option<ConnSlot>>,
    writer_gate: Arc<Gate>,
    readers: StdMutex<Vec<ConnSlot>>,
    reader_gate: Arc<Gate>,
    in_use: AtomicUsize,
    last_used: StdMutex<Instant>,
    initialized: StdMutex<bool>,
    init_lock: Mutex<()>,
    /// Returned leases are transferred to the pools together under this lock
    /// before the next acquisition selects a connection.
    overflow: StdMutex<Vec<(bool, ConnSlot)>>,
    _ephemeral_directory: Option<tempfile::TempDir>,
}

/// A lazy database handle. Cloning is cheap and opens nothing.
#[derive(Clone)]
pub struct Database {
    runtime: Arc<RuntimeInner>,
    inner: Arc<DbInner>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Database")
            .field("path", &self.inner.path)
            .finish_non_exhaustive()
    }
}

pub(crate) struct Lease {
    slot: Option<ConnSlot>,
    _permit: Permit,
    db: Arc<DbInner>,
    write: bool,
    held_since: std::time::Instant, // INSTR
}

impl Lease {
    fn connection(&self) -> &Arc<StdMutex<RusConnection>> {
        &self.slot.as_ref().expect("lease slot present").conn
    }

    fn slot(&self) -> Arc<StdMutex<RusConnection>> {
        Arc::clone(self.connection())
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.write {
            // INSTR
            let held = self.held_since.elapsed().as_nanos() as u64; // INSTR
            INSTR_WRITE_HOLD[0].fetch_max(held, Ordering::Relaxed); // INSTR
            INSTR_WRITE_HOLD[1].fetch_add(held, Ordering::Relaxed); // INSTR
            INSTR_WRITE_HOLD[2].fetch_add(1, Ordering::Relaxed); // INSTR
        } // INSTR
        if let Some(slot) = self.slot.take() {
            self.db.return_slot(self.write, slot);
        }
        self.db.in_use.fetch_sub(1, Ordering::SeqCst);
        *self.db.last_used.lock().expect(ERROR_MUTEX) = Instant::now();
    }
}

impl DbInner {
    fn return_slot(&self, write: bool, slot: ConnSlot) {
        // Publish the returned slot before the lease releases its semaphore
        // permit, so the next acquisition observes it in `drain_overflow`.
        self.overflow.lock().expect(ERROR_MUTEX).push((write, slot));
    }
}

impl Database {
    // The lint reports at the function, not the binding, so the expectation sits here; the only guard
    // this function holds across an await is `init_lock`'s, for the reason at the `lock()`.
    #[expect(
        clippy::await_holding_invalid_type,
        reason = "init_lock only orders migrations; a writer-lease holder never waits on it (docs/scratch/lock-audit.md S3)"
    )]
    async fn ensure_initialized(&self) -> SqlResult<()> {
        if *self.inner.initialized.lock().expect(ERROR_MUTEX) {
            return Ok(());
        }
        // Held across the writer-lease wait and the migration on purpose: it serializes the
        // one-time migrations of this database. No cycle is possible: whoever holds the writer lease
        // has passed this function with `initialized == true` (eviction, the only thing that clears
        // it, needs the writer permit itself), so nothing that holds the writer ever waits here.
        let _guard = self.inner.init_lock.lock().await;
        if *self.inner.initialized.lock().expect(ERROR_MUTEX) {
            return Ok(());
        }
        // Run migrations on the writer connection, then release it.
        let lease = self.lease_inner(true).await?;
        let migrations = self.inner.migrations.clone();
        let table = self.inner.migration_table.clone();
        let connection = lease.slot();
        self.runtime
            .call(move || {
                let mut conn = connection.lock().expect(ERROR_MUTEX);
                let result = run_migrations(&mut conn, &table, &migrations);
                drop(conn);
                drop(connection);
                drop(lease);
                result
            })
            .await?;
        *self.inner.initialized.lock().expect(ERROR_MUTEX) = true;
        Ok(())
    }

    async fn lease(&self, write: bool) -> SqlResult<Lease> {
        if self.runtime.exec.is_inline() {
            self.runtime.sweep_if_due();
        }
        self.ensure_initialized().await?;
        self.lease_inner(write).await
    }

    async fn lease_inner(&self, write: bool) -> SqlResult<Lease> {
        let gate = if write {
            Arc::clone(&self.inner.writer_gate)
        } else {
            Arc::clone(&self.inner.reader_gate)
        };
        instr_sample_caller(write); // INSTR
        let instr_start = std::time::Instant::now(); // INSTR
        let permit = gate.acquire().await;
        INSTR_SQL[usize::from(!write)].fetch_add(1, Ordering::Relaxed); // INSTR
        if write {
            INSTR_SQL[2].fetch_add(instr_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        } // INSTR
        self.drain_overflow();
        self.inner.in_use.fetch_add(1, Ordering::SeqCst);
        let mut lease = Lease {
            slot: None,
            _permit: permit,
            db: Arc::clone(&self.inner),
            write,
            held_since: std::time::Instant::now(), // INSTR
        };
        let slot = if write {
            self.inner.writer.lock().expect(ERROR_MUTEX).take()
        } else {
            self.inner.readers.lock().expect(ERROR_MUTEX).pop()
        };
        match slot {
            Some(slot) => lease.slot = Some(slot),
            None => {
                let cfg = self.runtime.cfg.clone();
                let counter = Arc::clone(&self.runtime.open_connections);
                // Opening is blocking IO: run it on a worker, using a
                // scratch closure that does not need a connection.
                lease = self
                    .runtime
                    .call(move || {
                        lease.slot = Some(ConnSlot::open(&lease.db.path, &cfg, counter, write)?);
                        Ok(lease)
                    })
                    .await?;
            }
        }
        *self.inner.last_used.lock().expect(ERROR_MUTEX) = Instant::now();
        Ok(lease)
    }

    fn drain_overflow(&self) {
        let mut overflow = self.inner.overflow.lock().expect(ERROR_MUTEX);
        for (write, slot) in overflow.drain(..) {
            if write {
                let previous = self.inner.writer.lock().expect(ERROR_MUTEX).replace(slot);
                assert!(previous.is_none(), "duplicate writer connection");
            } else {
                self.inner.readers.lock().expect(ERROR_MUTEX).push(slot);
            }
        }
    }

    async fn run<T, F>(&self, write: bool, operation: F) -> SqlResult<T>
    where
        T: Send + 'static,
        F: FnOnce(&mut RusConnection) -> SqlResult<T> + Send + 'static,
    {
        let lease = self.lease(write).await?;
        let connection = lease.slot();
        self.runtime
            .call(move || {
                let mut conn = connection.lock().expect(ERROR_MUTEX);
                let result = operation(&mut conn);
                drop(conn);
                drop(connection);
                drop(lease);
                result
            })
            .await
    }

    /// Run one statement on a leased connection and release the lease. `Inline` lends the
    /// caller's text and parameters to the statement; `Pool` copies the text, moves the
    /// parameters to a worker, and lets the job own the lease, so a cancelled caller still
    /// leaves the connection busy until the worker is done with it.
    async fn run_statement<T: Send + 'static>(
        &self,
        write: bool,
        sql: &str,
        params: Vec<SqlValue>,
        statement: StatementFn<T>,
    ) -> SqlResult<T> {
        // Under the browser rules a statement on the handle takes the one lock too, for as long as
        // it runs: in the browser it runs on the one connection, so a statement issued while the
        // same task holds a transaction waits on itself, and the mode names that deadlock.
        let _rules = match &self.inner.web_rules {
            Some(rules) => Some(rules.lock(write).await),
            None => None,
        };
        let lease = self.lease(write).await?;
        if self.runtime.exec.is_inline() {
            let result = statement(
                &mut lease.connection().lock().expect(ERROR_MUTEX),
                sql,
                &params,
            );
            drop(lease);
            return result;
        }
        let connection = lease.slot();
        let sql = sql.to_owned();
        self.runtime
            .call(move || {
                let mut conn = connection.lock().expect(ERROR_MUTEX);
                let result = statement(&mut conn, &sql, &params);
                drop(conn);
                drop(connection);
                drop(lease);
                result
            })
            .await
    }

    /// Run a read query. Uses a reader connection (WAL: concurrent with
    /// the writer).
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.run_statement(false, sql, params.into_params(), run_read_query)
            .await
    }

    /// Execute a statement. Uses the (single) writer connection.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> SqlResult<ExecuteResult> {
        self.run_statement(true, sql, params.into_params(), run_execute)
            .await
    }

    /// Whether a read snapshot can be open while a write transaction is: true here, where the
    /// writer and each reader are separate WAL connections. A single-connection backend (a
    /// browser, or a guest whose host cannot promise it) says false: there, a snapshot held
    /// by a task that then waits for the writer is a deadlock, so keep snapshots short and
    /// never open one first. Under `RuntimeConfig::web_rules` this is false too, since the
    /// database then holds its transactions to the browser's rules.
    pub fn supports_concurrent_readers(&self) -> bool {
        self.inner.web_rules.is_none()
    }

    /// Resolves once every job queued before this call has finished on the
    /// workers. Returns at once on an `Inline` runtime, which has none.
    ///
    /// A statement cancelled by its caller (an aborted task, a dropped
    /// future) still runs to completion on a worker, and its closure owns the
    /// lease, and so a database handle, until it does. A handle count or an
    /// ephemeral directory observed right after such a cancellation is
    /// therefore still retained; this is the barrier that makes it
    /// deterministic. It parks one rendezvous job per worker, which can only
    /// all start once each worker is done with whatever it held before.
    pub async fn drain_workers(&self) {
        self.runtime.exec.drain(self.runtime.cfg.workers).await;
    }

    /// Execute a batch of statements with no parameters (DDL, pragmas).
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult> {
        self.run_statement(true, sql, Vec::new(), run_execute_batch)
            .await
    }

    pub async fn begin_write(&self) -> SqlResult<Tx> {
        self.begin(true).await
    }

    pub async fn begin_read(&self) -> SqlResult<ReadTx> {
        Ok(ReadTx(self.begin(false).await?))
    }

    async fn begin(&self, write: bool) -> SqlResult<Tx> {
        // Before the lease, as the browser takes its semaphore before it begins.
        let rules = match &self.inner.web_rules {
            Some(rules) => Some(rules.lock(write).await),
            None => None,
        };
        let transaction = Tx {
            _rules: rules,
            db: self.clone(),
            lease: Some(self.lease(write).await?),
            queue: (!self.runtime.exec.is_inline()).then(Arc::default),
            next_savepoint: 0,
        };
        transaction
            .run(move |connection| {
                control_batch(
                    connection,
                    if write {
                        "BEGIN IMMEDIATE"
                    } else {
                        "BEGIN DEFERRED"
                    },
                    !write,
                )?;
                if !write {
                    connection.query_row("SELECT count(*) FROM sqlite_schema", [], |_| Ok(()))?;
                }
                Ok(())
            })
            .await?;
        Ok(transaction)
    }

    pub async fn migrate(&self) -> SqlResult<()> {
        self.ensure_initialized().await
    }

    /// Bring the database to `migrations`, recorded in the table `table`: each pending one runs
    /// with its history row in one transaction. This is [`crate::SqliteDb::apply_migrations`], which
    /// `WebDb` implements with the same rules.
    pub async fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> SqlResult<()> {
        // The statement runs on a worker, which owns what it runs on: the text is copied once
        // and each `Migration` is rebuilt over the copy.
        let table = table.to_owned();
        let owned = own_migrations(migrations);
        self.run(true, move |connection| {
            run_migrations(connection, &table, &borrow_migrations(&owned))
        })
        .await
    }

    /// Where each of `migrations` stands in the history table `table`, including lists other
    /// units applied to this database with `apply_migrations`. This is
    /// [`crate::SqliteDb::migration_status`]. Opens a separate read-only connection: it reports on the
    /// file as it is and does not initialize (migrate) the handle.
    pub async fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>> {
        let database = Arc::clone(&self.inner);
        let table = table.to_owned();
        let owned = own_migrations(migrations);
        let states = self
            .runtime
            .call(move || {
                let migrations = borrow_migrations(&owned);
                let status = if database
                    .path
                    .try_exists()
                    .map_err(|error| SqlError::Unexpected(error.to_string()))?
                {
                    let connection = RusConnection::open_with_flags(
                        &database.path,
                        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )?;
                    migration_status(&connection, &table, &migrations)?
                } else {
                    migration_status(&RusConnection::open_in_memory()?, &table, &migrations)?
                };
                Ok(status
                    .into_iter()
                    .map(|(_, state)| state)
                    .collect::<Vec<_>>())
            })
            .await?;
        Ok(migrations.iter().copied().zip(states).collect())
    }

    /// Close this database's idle connections now, if unused.
    pub async fn evict_idle(&self) {
        self.inner.evict_if_idle(&self.runtime.cfg);
    }
}

/// `migrations` as text a worker can own.
fn own_migrations(migrations: &[Migration<'_>]) -> Vec<(i64, String, String)> {
    migrations
        .iter()
        .map(|migration| {
            (
                migration.version,
                migration.name.to_owned(),
                migration.sql.to_owned(),
            )
        })
        .collect()
}

/// [`own_migrations`]' text as migrations again, borrowing it.
fn borrow_migrations(owned: &[(i64, String, String)]) -> Vec<Migration<'_>> {
    owned
        .iter()
        .map(|(version, name, sql)| Migration {
            version: *version,
            name,
            sql,
        })
        .collect()
}

impl DbInner {
    /// Close the connections of a database that nothing holds and nothing has used for
    /// `idle_timeout`. A held or contended gate means "in use": the check does not wait.
    fn evict_if_idle(&self, cfg: &RuntimeConfig) {
        let Some(_writer) = self.writer_gate.try_acquire(1) else {
            return;
        };
        let Some(_readers) = self.reader_gate.try_acquire(cfg.max_readers_per_db.max(1)) else {
            return;
        };
        if self.last_used.lock().expect(ERROR_MUTEX).elapsed() < cfg.idle_timeout {
            return;
        }
        self.overflow.lock().expect(ERROR_MUTEX).clear();
        *self.writer.lock().expect(ERROR_MUTEX) = None;
        self.readers.lock().expect(ERROR_MUTEX).clear();
        *self.initialized.lock().expect(ERROR_MUTEX) = false;
    }
}

// ---------------------------------------------------------------------------
// Runtime handle
// ---------------------------------------------------------------------------

pub struct SqliteRuntime {
    inner: Arc<RuntimeInner>,
    _workers: Vec<std::thread::JoinHandle<()>>,
}

impl SqliteRuntime {
    pub fn new(cfg: RuntimeConfig) -> Self {
        let mut workers = Vec::new();
        let exec = match cfg.execution {
            Execution::Pool => {
                let (tx, rx) = std::sync::mpsc::channel::<exec::Job>();
                let rx = Arc::new(StdMutex::new(rx));
                let delay = cfg.statement_delay;
                for worker_index in 0..cfg.workers.max(1) {
                    let rx = Arc::clone(&rx);
                    workers.push(
                        std::thread::Builder::new()
                            .name(format!("sqlite-rs-{worker_index}"))
                            .spawn(move || {
                                loop {
                                    let job = {
                                        let guard = rx.lock().expect(ERROR_MUTEX);
                                        guard.recv()
                                    };
                                    match job {
                                        Ok(job) => {
                                            if !delay.is_zero() {
                                                #[expect(
                                                    clippy::disallowed_methods,
                                                    reason = "this is the worker's own thread, and the stall stands in for a slow disk"
                                                )]
                                                std::thread::sleep(delay);
                                            }
                                            job()
                                        }
                                        Err(_) => return,
                                    }
                                }
                            })
                            .expect("failed spawning sqlite worker thread"),
                    );
                }
                Exec::Pool(tx)
            }
            Execution::Inline => Exec::Inline(cfg.statement_delay),
        };
        let (eviction_lifetime, mut eviction_stopped) = oneshot::channel();
        let inner = Arc::new(RuntimeInner {
            cfg,
            exec,
            open_connections: Arc::new(AtomicUsize::new(0)),
            databases: StdMutex::new(Vec::new()),
            last_sweep: StdMutex::new(Instant::now()),
            _eviction_lifetime: eviction_lifetime,
        });
        // Idle eviction on a pool: one task per runtime (not per database), and only where a
        // tokio runtime already exists. `Inline` sweeps when a lease is taken instead.
        if !inner.exec.is_inline()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let idle_interval = inner.cfg.idle_timeout.max(Duration::from_millis(50));
            let weak_inner = Arc::downgrade(&inner);
            handle.spawn(async move {
                loop {
                    if tokio::time::timeout(idle_interval, &mut eviction_stopped)
                        .await
                        .is_ok()
                    {
                        break;
                    }
                    let Some(inner) = weak_inner.upgrade() else {
                        break;
                    };
                    inner.evict_idle_databases();
                }
            });
        }
        Self {
            inner,
            _workers: workers,
        }
    }

    /// Register a lazy database. Opens nothing.
    pub fn database(
        &self,
        path: impl Into<PathBuf>,
        migrations: &[Migration<'static>],
        migration_table: &str,
    ) -> Database {
        self.register(path.into(), migrations, migration_table, None)
    }

    fn register(
        &self,
        path: PathBuf,
        migrations: &[Migration<'static>],
        migration_table: &str,
        ephemeral_directory: Option<tempfile::TempDir>,
    ) -> Database {
        let inner = Arc::new(DbInner {
            path,
            migrations: migrations.to_vec(),
            migration_table: migration_table.to_string(),
            web_rules: self.inner.cfg.web_rules.then(web_rules::WebRules::new),
            writer: StdMutex::new(None),
            writer_gate: Gate::new(1),
            readers: StdMutex::new(Vec::new()),
            reader_gate: Gate::new(self.inner.cfg.max_readers_per_db.max(1)),
            in_use: AtomicUsize::new(0),
            last_used: StdMutex::new(Instant::now()),
            initialized: StdMutex::new(false),
            init_lock: Mutex::new(()),
            overflow: StdMutex::new(Vec::new()),
            _ephemeral_directory: ephemeral_directory,
        });
        self.inner
            .databases
            .lock()
            .expect(ERROR_MUTEX)
            .push(Arc::downgrade(&inner));
        Database {
            runtime: Arc::clone(&self.inner),
            inner,
        }
    }

    /// Ephemeral file-backed database (temp file, not `:memory:`, so an
    /// eviction/reopen cannot silently swap in an empty database). The
    /// temporary directory is retained until all database handles and leases are dropped.
    pub fn ephemeral(&self, migrations: &[Migration<'static>]) -> Res<Database> {
        let directory = tempfile::tempdir().wrap_err("failed creating sqlite temp directory")?;
        let path = directory.path().join("database.sqlite");
        Ok(self.register(path, migrations, "_sqlite_rs_migrations", Some(directory)))
    }

    /// Number of registered databases that still have a live handle (or lease).
    /// A database whose last handle dropped is gone and does not count, so a
    /// non-zero count after everything should have shut down names a retained
    /// handle (and, for an ephemeral database, its retained temp directory).
    pub fn live_database_count(&self) -> usize {
        self.inner
            .databases
            .lock()
            .expect(ERROR_MUTEX)
            .iter()
            .filter(|database| database.strong_count() > 0)
            .count()
    }

    /// See [`Database::drain_workers`]; this is the same barrier for a
    /// holder of the runtime handle.
    pub async fn drain_workers(&self) {
        self.inner.exec.drain(self.inner.cfg.workers).await;
    }

    pub fn execution(&self) -> Execution {
        self.inner.cfg.execution
    }

    pub fn open_connection_count(&self) -> usize {
        self.inner.open_connections.load(Ordering::SeqCst)
    }
}

// ---------------------------------------------------------------------------
// Statement execution (runs on workers)
// ---------------------------------------------------------------------------

fn authorize(connection: &RusConnection, readonly: bool) {
    use rusqlite::hooks::AuthAction;
    use rusqlite::hooks::AuthContext;
    use rusqlite::hooks::Authorization;
    connection.authorizer(Some(move |context: AuthContext<'_>| match context.action {
        AuthAction::Transaction { .. } | AuthAction::Savepoint { .. } => Authorization::Deny,
        AuthAction::Pragma { pragma_name, .. }
            if [
                "table_info",
                "table_xinfo",
                "index_info",
                "index_xinfo",
                "index_list",
                "foreign_key_list",
            ]
            .iter()
            .any(|name| pragma_name.eq_ignore_ascii_case(name)) =>
        {
            Authorization::Allow
        }
        AuthAction::Pragma {
            pragma_value: Some(_),
            ..
        }
        | AuthAction::Attach { .. }
        | AuthAction::Detach { .. }
            if readonly =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }));
}

fn control_batch(connection: &RusConnection, sql: &str, readonly: bool) -> SqlResult<()> {
    connection
        .authorizer(None::<fn(rusqlite::hooks::AuthContext<'_>) -> rusqlite::hooks::Authorization>);
    let result = connection.execute_batch(sql).map_err(SqlError::from);
    authorize(connection, readonly);
    result
}

fn bind_params(stmt: &mut rusqlite::Statement<'_>, params: &[SqlValue]) -> SqlResult<()> {
    if stmt.parameter_count() != params.len() {
        return Err(SqlError::InvalidParams(format!(
            "expected {} parameters, got {}",
            stmt.parameter_count(),
            params.len()
        )));
    }
    for (index, value) in params.iter().enumerate() {
        let idx = index + 1;
        match value {
            SqlValue::Null => stmt.raw_bind_parameter(idx, rusqlite::types::Null),
            SqlValue::Integer(value) => stmt.raw_bind_parameter(idx, *value),
            SqlValue::Real(value) => stmt.raw_bind_parameter(idx, *value),
            SqlValue::Text(value) => stmt.raw_bind_parameter(idx, value.as_str()),
            SqlValue::Blob(value) => stmt.raw_bind_parameter(idx, value.as_slice()),
        }
        .map_err(SqlError::from)?;
    }
    Ok(())
}

fn value_at(row: &rusqlite::Row<'_>, idx: usize, column: &str) -> SqlResult<SqlValue> {
    use rusqlite::types::ValueRef::*;
    match row.get_ref(idx).map_err(SqlError::from)? {
        Null => Ok(SqlValue::Null),
        Integer(value) => Ok(SqlValue::Integer(value)),
        Real(value) => Ok(SqlValue::Real(value)),
        Text(value) => std::str::from_utf8(value)
            .map(|text| SqlValue::Text(text.to_owned()))
            .map_err(|error| SqlError::Decode {
                column: column.to_owned(),
                message: error.to_string(),
            }),
        Blob(value) => Ok(SqlValue::Blob(value.to_vec())),
    }
}

fn run_read_query(
    conn: &mut RusConnection,
    sql: &str,
    params: &[SqlValue],
) -> SqlResult<ResultSet> {
    run_statement(conn, sql, params, true)
}

fn run_query(conn: &mut RusConnection, sql: &str, params: &[SqlValue]) -> SqlResult<ResultSet> {
    run_statement(conn, sql, params, false)
}

fn run_statement(
    conn: &mut RusConnection,
    sql: &str,
    params: &[SqlValue],
    readonly: bool,
) -> SqlResult<ResultSet> {
    let mut stmt = conn.prepare_cached(sql).map_err(SqlError::from)?;
    if readonly && !stmt.readonly() {
        return Err(SqlError::InvalidQuery(
            "write statement on read path".into(),
        ));
    }
    let columns: Arc<[String]> = stmt
        .column_names()
        .into_iter()
        .map(str::to_string)
        .collect::<Vec<_>>()
        .into();
    bind_params(&mut stmt, params)?;
    let mut rows = Vec::new();
    {
        let mut query = stmt.raw_query();
        while let Some(row) = query.next().map_err(SqlError::from)? {
            let mut values = Vec::with_capacity(columns.len());
            for (idx, column) in columns.iter().enumerate() {
                values.push(value_at(row, idx, column)?);
            }
            rows.push(Row {
                columns: Arc::clone(&columns),
                values,
            });
        }
    }
    Ok(ResultSet { columns, rows })
}

fn run_execute_batch(
    conn: &mut RusConnection,
    sql: &str,
    _params: &[SqlValue],
) -> SqlResult<ExecuteResult> {
    let changes_before = conn.total_changes();
    conn.execute_batch(sql).map_err(SqlError::from)?;
    Ok(ExecuteResult {
        rows_affected: conn.total_changes() - changes_before,
        last_insert_rowid: conn.last_insert_rowid(),
        result_set: ResultSet::default(),
    })
}

fn run_execute(
    conn: &mut RusConnection,
    sql: &str,
    params: &[SqlValue],
) -> SqlResult<ExecuteResult> {
    let changes_before = conn.total_changes();
    let result_set = run_query(conn, sql, params)?;
    Ok(ExecuteResult {
        rows_affected: if conn.total_changes() == changes_before {
            0
        } else {
            conn.changes()
        },
        last_insert_rowid: conn.last_insert_rowid(),
        result_set,
    })
}

pub mod test_support {
    use super::*;

    pub struct TestDb {
        database: Database,
        pub(super) _runtime: SqliteRuntime,
    }

    impl std::ops::Deref for TestDb {
        type Target = Database;

        fn deref(&self) -> &Self::Target {
            &self.database
        }
    }

    impl QueryExecutor for TestDb {
        async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
            self.database.query(sql, params).await
        }
    }

    impl Executor for TestDb {
        async fn execute(&self, sql: &str, params: impl IntoParams) -> SqlResult<ExecuteResult> {
            self.database.execute(sql, params).await
        }

        async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult> {
            self.database.execute_batch(sql).await
        }
    }

    /// The executor tests run under: `Pool` unless `SQLITE_RS_EXECUTION=inline` is set. Suites of
    /// crates built on `SqliteDb` read it to build their runtime, so one environment variable runs
    /// the same suite over either executor.
    pub fn execution() -> Execution {
        match std::env::var("SQLITE_RS_EXECUTION").as_deref() {
            Err(_) | Ok("pool") => Execution::Pool,
            Ok("inline") => Execution::Inline,
            Ok(other) => panic!("SQLITE_RS_EXECUTION must be pool or inline, got {other:?}"),
        }
    }

    pub fn db(migrations: &[Migration<'static>]) -> Res<TestDb> {
        db_on(execution(), migrations)
    }

    /// A test database on `execution`, with the browser rules as `SQLITE_RS_WEB_RULES` says (so a
    /// suite run with it set runs under them).
    pub fn db_on(execution: Execution, migrations: &[Migration<'static>]) -> Res<TestDb> {
        db_with(
            RuntimeConfig {
                execution,
                workers: 2,
                ..Default::default()
            },
            migrations,
        )
    }

    /// A test database on a runtime the test configures itself: a test of native behaviour that
    /// the browser rules change pins `web_rules: false` here, whatever the environment says.
    pub fn db_with(config: RuntimeConfig, migrations: &[Migration<'static>]) -> Res<TestDb> {
        let runtime = SqliteRuntime::new(config);
        let database = runtime.ephemeral(migrations)?;
        Ok(TestDb {
            database,
            _runtime: runtime,
        })
    }
}

/// Register the `sqlite-vec` extension as an auto-extension so every
/// subsequently opened connection has it. Guarded to run once.
pub fn init_sqlite_vec() {
    static ONCE: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ONCE.get_or_init(|| unsafe {
        let entry_point: unsafe extern "C" fn(
            *mut libsqlite3_sys::sqlite3,
            *mut *mut std::ffi::c_char,
            *const libsqlite3_sys::sqlite3_api_routines,
        ) -> i32 = std::mem::transmute(sqlite_vec::sqlite3_vec_init as *const ());
        libsqlite3_sys::sqlite3_auto_extension(Some(entry_point));
    });
}

#[cfg(test)]
mod tests;
