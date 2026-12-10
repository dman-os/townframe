//! A database that fails or dies where a test says: test support for deterministic simulation of
//! a node's storage (`docs/scratch/big-hive-simulation-design.md`, 2.4 and 4.4). It wraps any
//! [`SqliteDb`] and is a `SqliteDb` itself, so everything generic over the trait runs on it
//! unchanged; code that names [`Database`](crate::Database) is out of its reach.
//!
//! A fault is armed on a *commit*: the transaction's own statements (recorded as they pass
//! through it) say whether it is the commit a test means, so "the commit that writes the keyhive
//! event log" is a predicate and not a count of commits that shifts whenever a store changes. The
//! database underneath is real, and a real commit is atomic and durable, so each fault is exactly
//! one of two states of the file:
//!
//! - *before commit*: the transaction was dropped and rolled back, the file does not hold it;
//! - *after commit*: the file holds it.
//!
//! What differs is what the caller sees. A failure returns an error (the caller does not know
//! whether the write landed: for [`Fault::FailAfterCommit`] it did). A crash is the process
//! dying: this operation and every later one on the database never complete, which also leaves the
//! writer held, as a dead process leaves nothing running. The harness then drops the node and
//! calls [`FaultyDb::recover`] before opening a new one on the same file; futures of the dead
//! process that are still pending are dropped with their tasks.
//!
//! It is deterministic: no clock, no randomness, faults fire by statement content and commit
//! order, which on a single thread (`Execution::Inline`) is a function of the seed.

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;

use crate::ExecuteResult;
use crate::Executor;
use crate::IntoParams;
use crate::QueryExecutor;
use crate::ResultSet;
use crate::SqlError;
use crate::SqlResult;
use crate::SqliteDb;

/// What happens to the commit an [`Arm`] selects.
///
/// The two crashes are the same death at the two sides of the one instant that matters, which is
/// when the commit reaches the file: a crash *before* it leaves the file without the transaction
/// and a crash *after* it leaves the file with it. In both the caller is never answered, so
/// nothing was acknowledged either way; what differs is whether the work is owed to the
/// restarted node. A node needs a test at each side, because recovery code that handles one
/// does not handle the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The transaction rolls back and the commit returns an error.
    FailBeforeCommit,
    /// The transaction commits and the commit returns an error: the unknown outcome.
    FailAfterCommit,
    /// The process dies before the commit reaches the file: the file never holds the transaction.
    CrashBeforeCommit,
    /// The process dies after the commit reached the file and before the caller learns of it.
    CrashAfterCommit,
}

/// Which commits an [`Arm`] selects, by the statements the transaction executed.
type Matcher = Box<dyn Fn(&[String]) -> bool + Send + Sync>;

/// A fault armed on the commits whose statements satisfy `when`.
pub struct Arm {
    when: Matcher,
    pass: usize,
    fault: Fault,
}

impl Arm {
    /// `fault` on the first commit whose statements (in submission order) satisfy `when`.
    pub fn on(when: impl Fn(&[String]) -> bool + Send + Sync + 'static, fault: Fault) -> Self {
        Self {
            when: Box::new(when),
            pass: 0,
            fault,
        }
    }

    /// `fault` on the first commit that executed a statement containing `needle` (a table name,
    /// say).
    pub fn writing(needle: &'static str, fault: Fault) -> Self {
        Self::on(
            move |sqls| sqls.iter().any(|sql| sql.contains(needle)),
            fault,
        )
    }

    /// Let the first `n` matching commits through: the fault fires on the `n + 1`th.
    pub fn after(mut self, n: usize) -> Self {
        self.pass = n;
        self
    }
}

#[derive(Default)]
struct State {
    arms: Vec<Arm>,
    crashed: bool,
    commits: u64,
    injected: u64,
    /// What to run once, the moment the process dies: a node's links are dropped there.
    on_crash: Vec<Box<dyn FnOnce() + Send>>,
    /// The write statements counted since the last [`FaultyDb::arm_statement`] or
    /// [`FaultyDb::disarm`].
    writes: usize,
    statement: Option<(usize, Statement)>,
    /// A [`Statement::Hang`] was reached and nobody has waited for it yet.
    reached: bool,
    reached_wakers: Vec<std::task::Waker>,
}

/// What an armed write statement does ([`FaultyDb::arm_statement`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Statement {
    /// The statement returns an error.
    Fail,
    /// The statement never returns: its task is stuck there, as a crash leaves it, while the rest
    /// of the database runs on ([`FaultyDb::reached`] says when it is stuck).
    Hang,
}

/// A [`SqliteDb`] over `D` that fails or dies at the commits it is armed on.
pub struct FaultyDb<D: SqliteDb> {
    inner: D,
    state: Arc<Mutex<State>>,
    /// Whether a statement's leading comments are skipped before its first keyword is read.
    commented_sql: bool,
}

impl<D: SqliteDb> Clone for FaultyDb<D> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            state: Arc::clone(&self.state),
            commented_sql: self.commented_sql,
        }
    }
}

impl<D: SqliteDb> FaultyDb<D> {
    /// `inner`, with nothing armed: it behaves as `inner` does. A write statement is one whose
    /// first keyword is `INSERT`, `UPDATE`, `DELETE` or `REPLACE`; a statement that opens with a
    /// comment is not one.
    pub fn new(inner: D) -> Self {
        Self {
            inner,
            state: Arc::default(),
            commented_sql: false,
        }
    }

    /// `inner` for a store whose statements carry leading comments: the `-- name: …` headers
    /// `cargo x sql` writes at the top of every query file. A write statement is then one whose
    /// first keyword *after* those comments is `INSERT`, `UPDATE`, `DELETE` or `REPLACE`, so a
    /// statement-level arm can reach the store's own queries. [`new`](Self::new) keeps the plain
    /// first-keyword rule, which is what the fault calibrations of stores that hand-write their
    /// SQL count; switching a database to this constructor shifts those counts.
    pub fn over_commented_sql(inner: D) -> Self {
        Self {
            commented_sql: true,
            ..Self::new(inner)
        }
    }

    /// Whether `sql` is a write statement under this database's rule.
    fn is_write(&self, sql: &str) -> bool {
        if self.commented_sql {
            is_write_sql(sql)
        } else {
            starts_with_write_verb(sql)
        }
    }

    /// The database underneath, which no fault touches: what a test reads to see what the file
    /// holds.
    pub fn inner(&self) -> &D {
        &self.inner
    }

    /// Arm `arm`. Every clone of this database shares its arms.
    pub fn arm(&self, arm: Arm) {
        self.state.lock().expect("the fault state").arms.push(arm);
    }

    /// Whether a crash fault has fired and the database has not been recovered.
    pub fn crashed(&self) -> bool {
        self.state.lock().expect("the fault state").crashed
    }

    /// How many faults (failures and crashes) have fired.
    pub fn injected(&self) -> u64 {
        self.state.lock().expect("the fault state").injected
    }

    /// How many transactions have committed (a commit that fails before reaching the file is not
    /// counted).
    pub fn commits(&self) -> u64 {
        self.state.lock().expect("the fault state").commits
    }

    /// The process that crashed is gone and a new one opens the file: operations complete again
    /// and no fault is armed. The caller must have dropped every task of the dead process first,
    /// or one of them could write.
    pub fn recover(&self) {
        let mut state = self.state.lock().expect("the fault state");
        state.crashed = false;
        state.arms.clear();
        state.on_crash.clear();
        state.statement = None;
        state.writes = 0;
    }

    /// Run `hook` once, at the instant a crash fault fires, on the thread of the committer:
    /// what the dead process's links do (they drop) is the harness's to say. Hooks that never
    /// ran are dropped by [`recover`](Self::recover).
    pub fn on_crash(&self, hook: impl FnOnce() + Send + 'static) {
        let mut state = self.state.lock().expect("the fault state");
        if state.crashed {
            drop(state);
            return hook();
        }
        state.on_crash.push(Box::new(hook));
    }

    /// Break the write statement numbered `at` (from 0), counted from now over every
    /// transaction of this database, whichever store issues it. A write statement is one that
    /// starts with `INSERT`, `UPDATE`, `DELETE` or `REPLACE`, whether it runs as an execute or as
    /// a query (`INSERT .. RETURNING`); on a [`over_commented_sql`](Self::over_commented_sql)
    /// database the keyword is read after the statement's leading comments. This is the
    /// statement-level arm: it cuts a plan between its rows, where [`arm`](Self::arm) acts on a
    /// whole commit.
    pub fn arm_statement(&self, at: usize, how: Statement) {
        let mut state = self.state.lock().expect("the fault state");
        state.writes = 0;
        state.statement = Some((at, how));
    }

    /// Break no statement and count writes from now.
    pub fn disarm(&self) {
        let mut state = self.state.lock().expect("the fault state");
        state.writes = 0;
        state.statement = None;
    }

    /// How many write statements ran since the last [`arm_statement`](Self::arm_statement) or
    /// [`disarm`](Self::disarm).
    pub fn writes(&self) -> usize {
        self.state.lock().expect("the fault state").writes
    }

    /// Completes when a [`Statement::Hang`] is reached, once per hang (a hang reached before the
    /// call is not missed).
    pub fn reached(&self) -> impl Future<Output = ()> + Send + '_ {
        std::future::poll_fn(move |cx| {
            let mut state = self.state.lock().expect("the fault state");
            if std::mem::take(&mut state.reached) {
                return std::task::Poll::Ready(());
            }
            state.reached_wakers.push(cx.waker().clone());
            std::task::Poll::Pending
        })
    }

    /// Count a statement about to run and do what it is armed to do. A crashed database answers
    /// nothing, to a transaction opened before the crash as to one opened after.
    async fn gate(&self, sql: &str) -> SqlResult<()> {
        if self.crashed() {
            never().await
        }
        if !self.is_write(sql) {
            return Ok(());
        }
        let hit = {
            let mut state = self.state.lock().expect("the fault state");
            let seen = state.writes;
            state.writes += 1;
            state
                .statement
                .filter(|(at, _)| *at == seen)
                .map(|(_, how)| (how, seen))
        };
        match hit {
            Some((Statement::Fail, seen)) => Err(SqlError::Unexpected(format!(
                "injected fault at write {seen}"
            ))),
            Some((Statement::Hang, _)) => {
                let wakers = {
                    let mut state = self.state.lock().expect("the fault state");
                    state.reached = true;
                    std::mem::take(&mut state.reached_wakers)
                };
                wakers.into_iter().for_each(std::task::Waker::wake);
                never().await
            }
            None => Ok(()),
        }
    }

    /// The fault, if any, armed for a commit of a transaction that executed `sqls`. Each arm that
    /// matches counts the commit against its own `pass`; the first whose passes are used up fires
    /// and is spent.
    fn due(&self, sqls: &[String]) -> Option<Fault> {
        let mut state = self.state.lock().expect("the fault state");
        let mut fired = None;
        for (at, arm) in state.arms.iter_mut().enumerate() {
            if !(arm.when)(sqls) {
                continue;
            }
            if arm.pass > 0 {
                arm.pass -= 1;
            } else if fired.is_none() {
                fired = Some(at);
            }
        }
        let fault = state.arms.remove(fired?).fault;
        state.injected += 1;
        Some(fault)
    }

    fn committed(&self) {
        self.state.lock().expect("the fault state").commits += 1;
    }

    fn crash(&self) {
        let dying = {
            let mut state = self.state.lock().expect("the fault state");
            state.crashed = true;
            std::mem::take(&mut state.on_crash)
        };
        for hook in dying {
            hook();
        }
    }
}

/// The caller of a dead process: never answered.
async fn never<T>() -> T {
    std::future::pending().await
}

/// A write transaction that remembers the statements it executed.
pub struct FaultyWrite<D: SqliteDb> {
    inner: D::Write,
    /// The handle the transaction was opened on: `SqliteDb::commit` has no `self`, so this is how
    /// a commit finds the faults.
    db: FaultyDb<D>,
    sqls: Mutex<Vec<String>>,
}

/// A read snapshot (reads are not faulted; a dead process answers none).
pub struct FaultyRead<D: SqliteDb> {
    inner: D::Read,
    db: FaultyDb<D>,
}

impl<D: SqliteDb> QueryExecutor for FaultyWrite<D> {
    fn query(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> impl Future<Output = SqlResult<ResultSet>> + Send {
        // `INSERT .. RETURNING` writes through a query
        if self.db.is_write(sql) {
            self.sqls
                .lock()
                .expect("the statement log")
                .push(sql.to_owned());
        }
        async move {
            self.db.gate(sql).await?;
            self.inner.query(sql, params).await
        }
    }
}

impl<D: SqliteDb> Executor for FaultyWrite<D> {
    fn execute(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> impl Future<Output = SqlResult<ExecuteResult>> + Send {
        self.sqls
            .lock()
            .expect("the statement log")
            .push(sql.to_owned());
        async move {
            self.db.gate(sql).await?;
            self.inner.execute(sql, params).await
        }
    }

    fn execute_batch(&self, sql: &str) -> impl Future<Output = SqlResult<ExecuteResult>> + Send {
        self.sqls
            .lock()
            .expect("the statement log")
            .push(sql.to_owned());
        async move {
            self.db.gate(sql).await?;
            self.inner.execute_batch(sql).await
        }
    }
}

impl<D: SqliteDb> QueryExecutor for FaultyRead<D> {
    async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.db.gate(sql).await?;
        self.inner.query(sql, params).await
    }
}

impl<D: SqliteDb> SqliteDb for FaultyDb<D> {
    type Write = FaultyWrite<D>;
    type Read = FaultyRead<D>;

    async fn begin_write(&self) -> SqlResult<Self::Write> {
        if self.crashed() {
            never().await
        }
        Ok(FaultyWrite {
            inner: self.inner.begin_write().await?,
            db: self.clone(),
            sqls: Mutex::default(),
        })
    }

    async fn begin_read(&self) -> SqlResult<Self::Read> {
        if self.crashed() {
            never().await
        }
        Ok(FaultyRead {
            inner: self.inner.begin_read().await?,
            db: self.clone(),
        })
    }

    async fn commit(tx: Self::Write) -> SqlResult<()> {
        let FaultyWrite { inner, db, sqls } = tx;
        if db.crashed() {
            never().await
        }
        let sqls = sqls.into_inner().expect("the statement log");
        match db.due(&sqls) {
            None => {
                D::commit(inner).await?;
                db.committed();
                Ok(())
            }
            Some(Fault::FailBeforeCommit) => {
                D::rollback(inner).await?;
                Err(SqlError::Unexpected(
                    "injected: failed before commit".into(),
                ))
            }
            Some(Fault::FailAfterCommit) => {
                D::commit(inner).await?;
                db.committed();
                Err(SqlError::Unexpected("injected: failed after commit".into()))
            }
            Some(Fault::CrashBeforeCommit) => {
                // the dead process leaves the writer held: the transaction is neither committed
                // nor rolled back until the harness drops this future with its task
                db.crash();
                let _held = inner;
                never().await
            }
            Some(Fault::CrashAfterCommit) => {
                D::commit(inner).await?;
                db.committed();
                db.crash();
                never().await
            }
        }
    }

    async fn rollback(tx: Self::Write) -> SqlResult<()> {
        D::rollback(tx.inner).await
    }

    async fn end_read(tx: Self::Read) -> SqlResult<()> {
        D::end_read(tx.inner).await
    }

    fn supports_concurrent_readers(&self) -> bool {
        self.inner.supports_concurrent_readers()
    }
}

/// Returns true when `sql`'s first non-comment keyword is a write verb (`INSERT`, `UPDATE`,
/// `DELETE`, or `REPLACE`). Leading `--` line comments (such as `cargo x sql` query headers) and
/// `/* ... */` block comments are skipped. This is the rule of
/// [`FaultyDb::over_commented_sql`].
fn is_write_sql(mut sql: &str) -> bool {
    loop {
        sql = sql.trim_start();
        if let Some(rest) = sql.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(idx) => &rest[idx + 1..],
                None => "",
            };
        } else if let Some(rest) = sql.strip_prefix("/*") {
            sql = match rest.find("*/") {
                Some(idx) => &rest[idx + 2..],
                None => "",
            };
        } else {
            break;
        }
    }
    starts_with_write_verb(sql)
}

/// Returns true when `sql`'s first keyword is a write verb, so a statement that opens with a
/// comment is not a write. This is the rule of [`FaultyDb::new`].
fn starts_with_write_verb(sql: &str) -> bool {
    let head = sql.split_whitespace().next().unwrap_or("");
    ["INSERT", "UPDATE", "DELETE", "REPLACE"]
        .iter()
        .any(|verb| head.eq_ignore_ascii_case(verb))
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::Database;
    use crate::Execution;
    use crate::RuntimeConfig;
    use crate::Sql;
    use crate::SqliteRuntime;

    const SCHEMA: &[crate::Migration] = &[];

    async fn faulty() -> (FaultyDb<Database>, SqliteRuntime) {
        let runtime = SqliteRuntime::new(RuntimeConfig {
            execution: Execution::Inline,
            ..RuntimeConfig::default()
        });
        let db = runtime.ephemeral(SCHEMA).expect("an ephemeral database");
        Sql::new("CREATE TABLE t (v INTEGER)")
            .execute(&db)
            .await
            .expect("a table");
        (FaultyDb::new(db), runtime)
    }

    async fn insert(db: &FaultyDb<Database>, v: i64) -> SqlResult<()> {
        db.write(|tx| {
            Box::pin(async move {
                Sql::new("INSERT INTO t VALUES (")
                    .bind(v)
                    .push(")")
                    .execute(tx)
                    .await?;
                Ok::<_, SqlError>(())
            })
        })
        .await
    }

    async fn rows(db: &FaultyDb<Database>) -> Vec<i64> {
        Sql::new("SELECT v FROM t ORDER BY v")
            .query(db.inner())
            .await
            .expect("rows")
            .rows
            .iter()
            .map(|row| row.get_at(0).expect("an integer"))
            .collect()
    }

    async fn stalls(fut: impl Future<Output = SqlResult<()>>) -> bool {
        tokio::time::timeout(Duration::from_millis(50), fut)
            .await
            .is_err()
    }

    #[tokio::test]
    async fn unarmed_it_is_the_database() {
        let (db, _runtime) = faulty().await;
        insert(&db, 1).await.expect("commits");
        assert_eq!(rows(&db).await, [1]);
        assert_eq!((db.commits(), db.injected()), (1, 0));
    }

    #[tokio::test]
    async fn a_failure_before_commit_leaves_the_file_without_the_write() {
        let (db, _runtime) = faulty().await;
        db.arm(Arm::writing("INTO t", Fault::FailBeforeCommit));
        insert(&db, 1).await.expect_err("the commit fails");
        assert_eq!(rows(&db).await, Vec::<i64>::new());
        insert(&db, 2).await.expect("the arm is spent");
        assert_eq!(rows(&db).await, [2]);
    }

    #[tokio::test]
    async fn a_failure_after_commit_leaves_the_write_in_the_file() {
        let (db, _runtime) = faulty().await;
        db.arm(Arm::writing("INTO t", Fault::FailAfterCommit));
        insert(&db, 1).await.expect_err("the caller sees an error");
        assert_eq!(rows(&db).await, [1], "and the write landed");
    }

    #[tokio::test]
    async fn an_arm_selects_by_statement_and_by_how_many_matched_before() {
        let (db, _runtime) = faulty().await;
        db.arm(Arm::writing("INTO t", Fault::FailAfterCommit).after(1));
        db.write(|tx| {
            Box::pin(async move {
                Sql::new("UPDATE t SET v = v").execute(tx).await?;
                Ok::<_, SqlError>(())
            })
        })
        .await
        .expect("no insert in it: not selected");
        insert(&db, 1).await.expect("the first match passes");
        insert(&db, 2).await.expect_err("the second match fires");
        assert_eq!(rows(&db).await, [1, 2]);
    }

    #[tokio::test]
    async fn a_crash_before_commit_stalls_everything_and_loses_the_write() {
        let (db, _runtime) = faulty().await;
        db.arm(Arm::writing("INTO t", Fault::CrashBeforeCommit));
        assert!(stalls(insert(&db, 1)).await, "the committer never hears");
        assert!(db.crashed());
        assert!(stalls(insert(&db, 2)).await, "nothing completes after it");
        // the stalled transactions are dropped with the dead process's tasks
        db.recover();
        assert_eq!(rows(&db).await, Vec::<i64>::new());
        insert(&db, 3).await.expect("a new process writes");
        assert_eq!(rows(&db).await, [3]);
    }

    #[tokio::test]
    async fn a_crash_after_commit_stalls_the_caller_and_keeps_the_write() {
        let (db, _runtime) = faulty().await;
        db.arm(Arm::writing("INTO t", Fault::CrashAfterCommit));
        assert!(stalls(insert(&db, 1)).await);
        assert!(db.crashed());
        db.recover();
        assert_eq!(rows(&db).await, [1]);
    }

    async fn insert_two(db: &FaultyDb<Database>) -> SqlResult<()> {
        db.write(|tx| {
            Box::pin(async move {
                for v in [1, 2] {
                    Sql::new("INSERT INTO t VALUES (")
                        .bind(v)
                        .push(")")
                        .execute(tx)
                        .await?;
                }
                Ok::<_, SqlError>(())
            })
        })
        .await
    }

    #[tokio::test]
    async fn a_failed_statement_rolls_its_transaction_back_and_the_count_is_exposed() {
        let (db, _runtime) = faulty().await;
        db.arm_statement(1, Statement::Fail);
        insert_two(&db).await.expect_err("the second write fails");
        assert_eq!(db.writes(), 2);
        assert_eq!(rows(&db).await, Vec::<i64>::new());
        db.disarm();
        insert_two(&db).await.expect("nothing is armed");
        assert_eq!((db.writes(), rows(&db).await), (2, vec![1, 2]));
    }

    #[tokio::test]
    async fn a_hung_statement_is_reported_and_stalls_only_its_own_task() {
        let (db, _runtime) = faulty().await;
        db.arm_statement(0, Statement::Hang);
        assert!(stalls(insert_two(&db)).await);
        tokio::time::timeout(Duration::from_millis(50), db.reached())
            .await
            .expect("the hang was reached");
        db.disarm();
        insert(&db, 3).await.expect("the rest of the database runs");
        assert_eq!(rows(&db).await, [3]);
    }

    #[tokio::test]
    async fn a_crash_runs_its_hooks_once_and_recovery_forgets_the_rest() {
        let (db, _runtime) = faulty().await;
        let ran = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for _ in 0..2 {
            let ran = Arc::clone(&ran);
            db.on_crash(move || {
                ran.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            });
        }
        db.arm(Arm::writing("INTO t", Fault::CrashAfterCommit));
        assert!(stalls(insert(&db, 1)).await);
        assert_eq!(ran.load(std::sync::atomic::Ordering::SeqCst), 2);
        db.recover();
    }

    #[test]
    fn write_sql_detection_skips_leading_comments() {
        assert!(is_write_sql(
            "-- name: q :exec\n-- param: x i64\nINSERT INTO t VALUES (1)"
        ));
        assert!(is_write_sql("/* hdr */ \n  update t set a = 1"));
        assert!(!is_write_sql("-- name: q :one\nSELECT * FROM t"));
    }

    #[test]
    fn the_plain_rule_does_not_look_past_a_leading_comment() {
        assert!(starts_with_write_verb("INSERT INTO t VALUES (1)"));
        assert!(!starts_with_write_verb(
            "-- name: q :exec\nINSERT INTO t VALUES (1)"
        ));
    }
}
