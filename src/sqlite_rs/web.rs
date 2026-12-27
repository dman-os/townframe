//! The browser's [`SqliteDb`]: SQLite compiled from Rust (`sqlite-wasm-rs`) and linked into the
//! page's own wasm module. It is to `wasm32-unknown-unknown` what rusqlite is to native, and
//! there is no JS boundary per statement (ADR 039 section 5).
//!
//! # Shape
//!
//! A [`WebDb`] is one SQLite connection. A node holds several (N databases per node), each opened
//! under its own name by [`WebDb::open_memory`] or [`WebDb::open_opfs`]; they share nothing but the process.
//!
//! ```text
//! WebDb ── Arc<Inner> ── SendWrapper<Connection>   (the raw `sqlite3*`)
//!                    └── Semaphore                  (one writer XOR many snapshots)
//! begin_write  = take every permit, BEGIN IMMEDIATE      -> WebWrite (Executor)
//! begin_read   = take one permit, BEGIN if first reader  -> WebRead  (QueryExecutor)
//! ```
//!
//! # Why `SendWrapper` and not an actor
//!
//! [`SqliteDb`] futures are `Send` (ADR 039 decision 1) and a `*mut sqlite3` is not. The browser
//! runs this code on one thread, so the handle is wrapped once, here, in [`SendWrapper`], which
//! panics if the value is ever touched from another thread (the signal to revisit the decision).
//! An actor on `spawn_local` would reach the same place through a channel hop and a boxed request
//! per statement, and a statement here is a synchronous call into the in-memory VFS that never
//! awaits, so there is nothing for an actor to interleave. What does need ordering is access to
//! the one connection by tasks that hold transactions across awaits, which the semaphore does.
//!
//! # Concurrency
//!
//! There is one connection, so a snapshot and the writer cannot be open together
//! ([`SqliteDb::supports_concurrent_readers`] is false). The semaphore is FIFO and makes the
//! writer wait for every open snapshot; snapshots share one open `BEGIN` while any is held (no
//! commit can happen meanwhile, so each sees the state as of its own start). A task holding a
//! snapshot must not wait for the writer.
//!
//! # Migrations
//!
//! [`SqliteDb::apply_migrations`] and [`SqliteDb::migration_status`] are the trait's provided
//! methods, which run the same rules as the native runtime (`validate_migrations`,
//! `judge_history`, the checksum) over this backend's transactions. [`WebDb`] repeats them as
//! inherent methods so a caller that names the handle needs no trait import.
//!
//! # One name per role
//!
//! `lib.rs` exports `Database`, `Tx` and `ReadTx` on this target as [`WebDb`], [`WebWrite`] and
//! [`WebRead`]. They carry the inherent methods the native types have (`begin_write`,
//! `begin_read`, `query`, `execute`, `execute_batch`, `commit`, `rollback`) with the same
//! signatures, and the executor traits are implemented over those the way native does
//! (`delegate_executors!`). What stays native-only: `Savepoint`, `SqliteRuntime`,
//! `RuntimeConfig` and `Database::migrate` (a lazily-registered file path has no browser
//! meaning).
//!
//! # Persistence: OPFS in a dedicated worker
//!
//! [`WebDb::open_memory`] lives in the page and dies with it. [`WebDb::open_opfs`] keeps the file
//! in the origin's private file system through the `sahpool` VFS (`sqlite-wasm-vfs`): a pool of
//! pre-allocated OPFS files that SQLite fills with database and journal files, driven by
//! synchronous access handles. Those exist only in a *dedicated worker*, so a node that persists
//! runs there (ADR 039 decision 4) and the page reaches it by message. One pool holds any number
//! of databases (N per node), sized by [`install_opfs_pool`]'s capacity; the pool is exclusive to
//! one worker at a time, which is also why that worker is the node's leader.
//! `big_hive_web` is the reference: its worker installs the pool, opens databases by name on
//! request, and answers the page's messages.
//!
//! The VFS does not support two connections on one file, so a database here keeps its file lock
//! for as long as it is open (`locking_mode = EXCLUSIVE`): SQLite then need not check the file for
//! another writer's changes at the start of every transaction. The lock is also what lets the
//! database use WAL, as native does, though the VFS has no shared memory: with one connection the
//! WAL index lives on its heap. WAL writes a changed page once per commit, where the rollback
//! journal writes the old page and its framing first. Every one of those reads and writes is a
//! call into OPFS, which costs far more than the statement it belongs to.
//!
//! The host hooks (clock, entropy, local time) come from `sqlite-wasm-rs`'s `wasm-bindgen`
//! feature; its sleep is a no-op on the main thread.

use std::ffi::CStr;
use std::ffi::CString;
use std::ffi::c_char;
use std::ffi::c_int;
use std::ffi::c_void;
use std::future::Future;
use std::ptr;
use std::sync::Arc;
use std::sync::Mutex;

use send_wrapper::SendWrapper;
use sqlite_wasm_rs as ffi;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

use crate::ExecuteResult;
use crate::IntoParams;
use crate::Migration;
use crate::MigrationState;
use crate::ResultSet;
use crate::Row;
use crate::SqlError;
use crate::SqlResult;
use crate::SqlValue;
use crate::SqliteDb;

/// The writer takes this many permits: more than any number of snapshots that can be open.
const WRITER_PERMITS: u32 = 1 << 20;

/// The name the OPFS pool registers under, and [`WebDb::open_opfs`] opens by.
const OPFS_VFS: &CStr = c"townframe-opfs";

/// Install the OPFS pool every [`WebDb::open_opfs`] database lives in: `directory` is its folder
/// under the OPFS root and `capacity` the number of files it can hold, counting each database
/// and what it keeps beside it (its WAL, and the rollback journal its switch to WAL leaves), so
/// size it for N databases as `3 * N` at least. An existing pool is reused and never shrunk.
///
/// Needs a secure context and a dedicated worker (synchronous access handles exist nowhere
/// else), and the pool is exclusive to one worker at a time: while another holds the directory's
/// handles this fails. Any OPFS error is returned as a message; the caller is the node's
/// start-up, where it is fatal.
pub async fn install_opfs_pool(directory: &str, capacity: usize) -> SqlResult<()> {
    use sqlite_wasm_vfs::sahpool;
    let cfg = sahpool::OpfsSAHPoolCfgBuilder::new()
        .vfs_name(OPFS_VFS.to_str().expect("an ASCII name"))
        .directory(directory)
        .initial_capacity(capacity)
        .build();
    sahpool::install::<ffi::WasmOsCallback>(&cfg, false)
        .await
        .map(|_pool| ())
        .map_err(|error| SqlError::Unexpected(error.to_string()))
}

/// One SQLite connection. Never leaves the thread it was opened on.
struct Connection {
    raw: *mut ffi::sqlite3,
}

impl Connection {
    /// Open `name` on the VFS called `vfs`, or on the default (in-memory) one.
    fn open(name: &str, vfs: Option<&CStr>) -> SqlResult<Self> {
        let name = CString::new(name)
            .map_err(|_| SqlError::InvalidParams("a database name has no NUL".into()))?;
        let mut raw = ptr::null_mut();
        // SAFETY: `name` and `vfs` are NUL-terminated strings that outlive the call, `raw` is a
        // valid out pointer, and a null VFS name selects the default VFS.
        let code = unsafe {
            ffi::sqlite3_open_v2(
                name.as_ptr(),
                &mut raw,
                ffi::SQLITE_OPEN_READWRITE | ffi::SQLITE_OPEN_CREATE,
                vfs.map_or(ptr::null(), CStr::as_ptr),
            )
        };
        let connection = Self { raw };
        if code != ffi::SQLITE_OK {
            // A failed open still returns a handle that holds the message; `Drop` closes it.
            return Err(connection.error(code));
        }
        connection.install_authorizer();
        connection.control("PRAGMA foreign_keys = ON")?;
        Ok(connection)
    }

    /// The error SQLite last reported on this connection, classified by the result code and
    /// never by the message.
    fn error(&self, code: c_int) -> SqlError {
        // SAFETY: `raw` is a live handle; the message is copied before any other call.
        let message = unsafe { CStr::from_ptr(ffi::sqlite3_errmsg(self.raw)) }
            .to_string_lossy()
            .into_owned();
        match code & 0xff {
            ffi::SQLITE_BUSY | ffi::SQLITE_LOCKED => SqlError::Busy(message),
            _ => SqlError::InvalidQuery(message),
        }
    }

    /// Transaction and savepoint statements are the transaction handles' to issue, so user SQL
    /// that tries them is denied, as on native.
    fn install_authorizer(&self) {
        unsafe extern "C" fn authorize(
            _: *mut c_void,
            action: c_int,
            _: *const c_char,
            _: *const c_char,
            _: *const c_char,
            _: *const c_char,
        ) -> c_int {
            match action {
                ffi::SQLITE_TRANSACTION | ffi::SQLITE_SAVEPOINT => ffi::SQLITE_DENY,
                _ => ffi::SQLITE_OK,
            }
        }
        // SAFETY: `raw` is live and the callback is a plain function that touches no state.
        let code =
            unsafe { ffi::sqlite3_set_authorizer(self.raw, Some(authorize), ptr::null_mut()) };
        assert_eq!(
            code,
            ffi::SQLITE_OK,
            "installing the authorizer cannot fail"
        );
    }

    /// Run `sql` (a batch) with the authorizer lifted: for the connection's own `BEGIN`,
    /// `COMMIT` and `ROLLBACK`.
    fn control(&self, sql: &str) -> SqlResult<()> {
        // SAFETY: as `install_authorizer`; a null callback removes it.
        unsafe { ffi::sqlite3_set_authorizer(self.raw, None, ptr::null_mut()) };
        let result = self.batch(sql);
        self.install_authorizer();
        result
    }

    fn batch(&self, sql: &str) -> SqlResult<()> {
        let sql = CString::new(sql)
            .map_err(|_| SqlError::InvalidQuery("a statement has no NUL".into()))?;
        // SAFETY: `sql` is NUL-terminated and outlives the call; no callback, no error buffer
        // (the message is read from the connection).
        let code = unsafe {
            ffi::sqlite3_exec(
                self.raw,
                sql.as_ptr(),
                None,
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        if code == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(self.error(code))
        }
    }

    fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult> {
        // SAFETY: `raw` is live.
        let before = unsafe { ffi::sqlite3_total_changes(self.raw) };
        self.batch(sql)?;
        // SAFETY: as above.
        let (after, last_insert_rowid) = unsafe {
            (
                ffi::sqlite3_total_changes(self.raw),
                ffi::sqlite3_last_insert_rowid(self.raw),
            )
        };
        Ok(ExecuteResult {
            rows_affected: u64::try_from(after - before).expect("changes only grow"),
            last_insert_rowid,
            result_set: ResultSet::default(),
        })
    }

    fn prepare(&self, sql: &str) -> SqlResult<Statement<'_>> {
        let bytes = sql.as_bytes();
        let length = c_int::try_from(bytes.len())
            .map_err(|_| SqlError::InvalidQuery("statement too long".into()))?;
        let mut raw = ptr::null_mut();
        let mut tail = ptr::null();
        // SAFETY: SQLite reads `length` bytes of `sql` (no NUL needed), which outlive the call.
        let code = unsafe {
            ffi::sqlite3_prepare_v2(self.raw, bytes.as_ptr().cast(), length, &mut raw, &mut tail)
        };
        if code != ffi::SQLITE_OK {
            return Err(self.error(code));
        }
        let statement = Statement {
            connection: self,
            raw,
        };
        // SAFETY: `tail` points into `sql`, which is still alive.
        let consumed = unsafe { tail.cast::<u8>().offset_from(bytes.as_ptr()) };
        let rest = &bytes[usize::try_from(consumed).expect("tail is inside the statement")..];
        if rest
            .iter()
            .any(|byte| !byte.is_ascii_whitespace() && *byte != b';')
        {
            return Err(SqlError::InvalidQuery(
                "a query holds exactly one statement".into(),
            ));
        }
        if raw.is_null() {
            return Err(SqlError::InvalidQuery("the statement is empty".into()));
        }
        Ok(statement)
    }

    fn query(&self, sql: &str, params: &[SqlValue], readonly: bool) -> SqlResult<ResultSet> {
        let statement = self.prepare(sql)?;
        // SAFETY: `statement.raw` is a live statement.
        if readonly && unsafe { ffi::sqlite3_stmt_readonly(statement.raw) } == 0 {
            return Err(SqlError::InvalidQuery(
                "write statement on read path".into(),
            ));
        }
        statement.bind(params)?;
        statement.rows()
    }

    fn execute(&self, sql: &str, params: &[SqlValue]) -> SqlResult<ExecuteResult> {
        // SAFETY: `raw` is live.
        let before = unsafe { ffi::sqlite3_total_changes(self.raw) };
        let result_set = self.query(sql, params, false)?;
        // SAFETY: as above.
        let (after, changes, last_insert_rowid) = unsafe {
            (
                ffi::sqlite3_total_changes(self.raw),
                ffi::sqlite3_changes(self.raw),
                ffi::sqlite3_last_insert_rowid(self.raw),
            )
        };
        Ok(ExecuteResult {
            rows_affected: if after == before {
                0
            } else {
                u64::try_from(changes).expect("a count is not negative")
            },
            last_insert_rowid,
            result_set,
        })
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        // SAFETY: `raw` is live and every statement borrowed it, so none outlives this call.
        let code = unsafe { ffi::sqlite3_close(self.raw) };
        assert_eq!(
            code,
            ffi::SQLITE_OK,
            "closing a connection with no statements"
        );
    }
}

/// A prepared statement, finalized when dropped.
struct Statement<'c> {
    connection: &'c Connection,
    raw: *mut ffi::sqlite3_stmt,
}

impl Statement<'_> {
    fn bind(&self, params: &[SqlValue]) -> SqlResult<()> {
        // SAFETY: `raw` is a live statement.
        let expected = unsafe { ffi::sqlite3_bind_parameter_count(self.raw) };
        if usize::try_from(expected).expect("a count is not negative") != params.len() {
            return Err(SqlError::InvalidParams(format!(
                "expected {expected} parameters, got {}",
                params.len()
            )));
        }
        for (index, value) in params.iter().enumerate() {
            let slot = c_int::try_from(index + 1).expect("parameter count fits c_int");
            let transient = ffi::SQLITE_TRANSIENT();
            // SAFETY: `raw` is live; text and blob are copied (`SQLITE_TRANSIENT`) before the
            // call returns, so the borrowed bytes need not outlive it.
            let code = unsafe {
                match value {
                    SqlValue::Null => ffi::sqlite3_bind_null(self.raw, slot),
                    SqlValue::Integer(value) => ffi::sqlite3_bind_int64(self.raw, slot, *value),
                    SqlValue::Real(value) => ffi::sqlite3_bind_double(self.raw, slot, *value),
                    SqlValue::Text(value) => ffi::sqlite3_bind_text(
                        self.raw,
                        slot,
                        value.as_ptr().cast(),
                        c_int::try_from(value.len()).map_err(|_| too_long())?,
                        transient,
                    ),
                    SqlValue::Blob(value) => ffi::sqlite3_bind_blob(
                        self.raw,
                        slot,
                        value.as_ptr().cast(),
                        c_int::try_from(value.len()).map_err(|_| too_long())?,
                        transient,
                    ),
                }
            };
            if code != ffi::SQLITE_OK {
                return Err(SqlError::InvalidParams(
                    self.connection.error(code).to_string(),
                ));
            }
        }
        Ok(())
    }

    fn rows(&self) -> SqlResult<ResultSet> {
        // SAFETY: `raw` is a live statement.
        let width = unsafe { ffi::sqlite3_column_count(self.raw) };
        let columns: Arc<[String]> = (0..width)
            .map(|index| {
                // SAFETY: `index < width`; the name is copied out at once.
                unsafe { CStr::from_ptr(ffi::sqlite3_column_name(self.raw, index)) }
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>()
            .into();
        let mut rows = Vec::new();
        loop {
            // SAFETY: `raw` is live.
            match unsafe { ffi::sqlite3_step(self.raw) } {
                ffi::SQLITE_ROW => {
                    let values = (0..width)
                        .map(|index| self.value(index, &columns[index as usize]))
                        .collect::<SqlResult<Vec<_>>>()?;
                    rows.push(Row {
                        columns: Arc::clone(&columns),
                        values,
                    });
                }
                ffi::SQLITE_DONE => return Ok(ResultSet { columns, rows }),
                code => return Err(self.connection.error(code)),
            }
        }
    }

    /// Column `index` of the current row.
    fn value(&self, index: c_int, column: &str) -> SqlResult<SqlValue> {
        // SAFETY: the statement is live and positioned on a row, `index` is in range, and each
        // buffer is copied before the next call into SQLite invalidates it.
        unsafe {
            Ok(match ffi::sqlite3_column_type(self.raw, index) {
                ffi::SQLITE_INTEGER => {
                    SqlValue::Integer(ffi::sqlite3_column_int64(self.raw, index))
                }
                ffi::SQLITE_FLOAT => SqlValue::Real(ffi::sqlite3_column_double(self.raw, index)),
                ffi::SQLITE_TEXT => {
                    let text = ffi::sqlite3_column_text(self.raw, index);
                    let length = ffi::sqlite3_column_bytes(self.raw, index);
                    let bytes = std::slice::from_raw_parts(
                        text,
                        usize::try_from(length).expect("a length is not negative"),
                    );
                    SqlValue::Text(
                        std::str::from_utf8(bytes)
                            .map_err(|error| SqlError::Decode {
                                column: column.to_owned(),
                                message: error.to_string(),
                            })?
                            .to_owned(),
                    )
                }
                ffi::SQLITE_BLOB => {
                    let blob = ffi::sqlite3_column_blob(self.raw, index);
                    let length = usize::try_from(ffi::sqlite3_column_bytes(self.raw, index))
                        .expect("a length is not negative");
                    // A zero-length blob has a null pointer.
                    SqlValue::Blob(if length == 0 {
                        Vec::new()
                    } else {
                        std::slice::from_raw_parts(blob.cast::<u8>(), length).to_vec()
                    })
                }
                _ => SqlValue::Null,
            })
        }
    }
}

fn too_long() -> SqlError {
    SqlError::InvalidParams("a value is longer than SQLite takes".into())
}

impl Drop for Statement<'_> {
    fn drop(&mut self) {
        // SAFETY: `raw` is live and finalized exactly once. Its return code repeats the last
        // step's error, which the step already reported.
        unsafe { ffi::sqlite3_finalize(self.raw) };
    }
}

struct Inner {
    connection: SendWrapper<Connection>,
    gate: Arc<Semaphore>,
    /// Snapshots open now. The first begins the shared read transaction, the last ends it.
    readers: Mutex<usize>,
}

/// One browser SQLite database. Clones share the connection.
#[derive(Clone)]
pub struct WebDb {
    inner: Arc<Inner>,
}

impl WebDb {
    /// Open the in-memory database called `name`. Opening a name again, from this or any other
    /// handle, finds the same data while the page lives; different names are independent databases.
    pub fn open_memory(name: &str) -> SqlResult<Self> {
        Ok(Self::over(Connection::open(name, None)?))
    }

    /// Open the database file `name` in the OPFS pool [`install_opfs_pool`] installed: the data
    /// survives a reload of the page. Each name is its own database in the one pool; open a name
    /// once at a time (the pool does not coordinate two connections on a file).
    pub fn open_opfs(name: &str) -> SqlResult<Self> {
        let connection = Connection::open(name, Some(OPFS_VFS))?;
        // In this order: without shared memory only an exclusive connection may use WAL.
        connection.control("PRAGMA locking_mode = EXCLUSIVE")?;
        let mode = connection.query("PRAGMA journal_mode = WAL", &[], false)?;
        // SQLite answers a refused switch with the mode it kept, not with an error.
        assert_eq!(
            mode.rows[0].values[0],
            SqlValue::Text("wal".into()),
            "an exclusive connection can use WAL"
        );
        Ok(Self::over(connection))
    }

    fn over(connection: Connection) -> Self {
        Self {
            inner: Arc::new(Inner {
                connection: SendWrapper::new(connection),
                gate: Arc::new(Semaphore::new(WRITER_PERMITS as usize)),
                readers: Mutex::new(0),
            }),
        }
    }

    /// Open a write transaction: take every permit, then `BEGIN IMMEDIATE`. The same name and
    /// signature as the native `Database::begin_write`.
    pub async fn begin_write(&self) -> SqlResult<WebWrite> {
        let permit = Arc::clone(&self.inner.gate)
            .acquire_many_owned(WRITER_PERMITS)
            .await
            .expect("the gate is never closed");
        self.inner.connection.control("BEGIN IMMEDIATE")?;
        Ok(WebWrite {
            db: Arc::clone(&self.inner),
            finished: false,
            _permit: permit,
        })
    }

    /// Open a read snapshot: take one permit, and `BEGIN` if it is the first.
    pub async fn begin_read(&self) -> SqlResult<WebRead> {
        let permit = Arc::clone(&self.inner.gate)
            .acquire_owned()
            .await
            .expect("the gate is never closed");
        {
            let mut readers = self.inner.readers.lock().expect("no panic holds the lock");
            if *readers == 0 {
                self.inner.connection.control("BEGIN")?;
            }
            *readers += 1;
        }
        Ok(WebRead {
            db: Arc::clone(&self.inner),
            finished: false,
            _permit: permit,
        })
    }

    /// Run one read statement in a snapshot of its own.
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        let snapshot = self.begin_read().await?;
        let result = snapshot.query(sql, params).await;
        snapshot.rollback().await?;
        result
    }

    /// Run one statement in a write transaction of its own, committed when it succeeds.
    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> SqlResult<ExecuteResult> {
        let tx = self.begin_write().await?;
        let result = tx.execute(sql, params).await?;
        tx.commit().await?;
        Ok(result)
    }

    /// Run a batch of statements with no parameters in a write transaction of its own.
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult> {
        let tx = self.begin_write().await?;
        let result = tx.execute_batch(sql).await?;
        tx.commit().await?;
        Ok(result)
    }

    /// Always false: there is one connection, so a snapshot and the writer cannot be open
    /// together.
    pub fn supports_concurrent_readers(&self) -> bool {
        false
    }

    /// [`SqliteDb::apply_migrations`], callable without the trait in scope as native
    /// `Database::apply_migrations` is.
    pub async fn apply_migrations(
        &self,
        table: &str,
        migrations: &[Migration<'_>],
    ) -> SqlResult<()> {
        SqliteDb::apply_migrations(self, table, migrations).await
    }

    /// [`SqliteDb::migration_status`], callable without the trait in scope as native
    /// `Database::migration_status` is.
    pub async fn migration_status<'sql>(
        &self,
        table: &str,
        migrations: &[Migration<'sql>],
    ) -> SqlResult<Vec<(Migration<'sql>, MigrationState)>> {
        SqliteDb::migration_status(self, table, migrations).await
    }
}

/// An open write transaction. Dropping it unfinished rolls it back.
pub struct WebWrite {
    db: Arc<Inner>,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}

impl WebWrite {
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.db.connection.query(sql, &params.into_params(), false)
    }

    pub async fn execute(&self, sql: &str, params: impl IntoParams) -> SqlResult<ExecuteResult> {
        self.db.connection.execute(sql, &params.into_params())
    }

    /// Run a batch of statements with no parameters (DDL, pragmas).
    pub async fn execute_batch(&self, sql: &str) -> SqlResult<ExecuteResult> {
        self.db.connection.execute_batch(sql)
    }

    pub async fn commit(mut self) -> SqlResult<()> {
        self.finished = true;
        match self.db.connection.control("COMMIT") {
            Ok(()) => Ok(()),
            Err(commit_error) => {
                // A failed COMMIT can leave the transaction open; the rollback frees the writer.
                self.db
                    .connection
                    .control("ROLLBACK")
                    .map_err(|rollback_error| {
                        SqlError::Unexpected(format!(
                            "commit failed: {commit_error}; rollback failed: {rollback_error}"
                        ))
                    })?;
                Err(commit_error)
            }
        }
    }

    pub async fn rollback(mut self) -> SqlResult<()> {
        self.finished = true;
        self.db.connection.control("ROLLBACK")
    }
}

impl Drop for WebWrite {
    fn drop(&mut self) {
        if !self.finished {
            self.db
                .connection
                .control("ROLLBACK")
                .expect("rolling back an unfinished transaction");
        }
    }
}

/// An open read snapshot. Nothing can be written through it.
pub struct WebRead {
    db: Arc<Inner>,
    finished: bool,
    _permit: OwnedSemaphorePermit,
}

impl WebRead {
    pub async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.db.connection.query(sql, &params.into_params(), true)
    }

    /// Leave the snapshot; the last one out ends the shared read transaction.
    pub async fn rollback(mut self) -> SqlResult<()> {
        self.release()
    }

    fn release(&mut self) -> SqlResult<()> {
        self.finished = true;
        let mut readers = self.db.readers.lock().expect("no panic holds the lock");
        *readers -= 1;
        if *readers == 0 {
            self.db.connection.control("ROLLBACK")?;
        }
        Ok(())
    }
}

impl Drop for WebRead {
    fn drop(&mut self) {
        if !self.finished {
            self.release().expect("ending an unfinished snapshot");
        }
    }
}

crate::query::delegate_executors!(
    query: [WebDb, WebWrite, WebRead],
    execute: [WebDb, WebWrite],
);

impl SqliteDb for WebDb {
    type Write = WebWrite;
    type Read = WebRead;

    fn begin_write(&self) -> impl Future<Output = SqlResult<WebWrite>> + Send {
        WebDb::begin_write(self)
    }

    fn begin_read(&self) -> impl Future<Output = SqlResult<WebRead>> + Send {
        WebDb::begin_read(self)
    }

    fn commit(tx: WebWrite) -> impl Future<Output = SqlResult<()>> + Send {
        tx.commit()
    }

    fn rollback(tx: WebWrite) -> impl Future<Output = SqlResult<()>> + Send {
        tx.rollback()
    }

    fn end_read(tx: WebRead) -> impl Future<Output = SqlResult<()>> + Send {
        tx.rollback()
    }

    fn supports_concurrent_readers(&self) -> bool {
        WebDb::supports_concurrent_readers(self)
    }
}
