//! A database handle with the browser backend's exclusion rules, so the suites that run on the
//! native WAL database also hold the code to what `sqlite_rs::WebDb` does.
//!
//! The browser has one connection and one semaphore: a write takes every permit, a snapshot one
//! (`web.rs`, `WRITER_PERMITS`). A task that holds a snapshot and asks for the writer, or holds
//! the writer and asks for a snapshot, waits for itself, and the single-threaded worker stops with
//! no error. Native has a reader gate of its own, so no native test can reach that. This wrapper
//! gives a native database the same semaphore, and where a task asks for a lock that a lock it
//! already holds excludes and does not get it within a grace of real time, it panics naming both
//! acquisitions, with the call stack of each, instead of hanging.
//!
//! It is the native database untouched unless asked: [`Exclusive::strict`] applies the rules, and
//! so does [`Exclusive::new`] when `BIG_HIVE_WEB_RULES` is set, which runs a whole suite under
//! them. The suites that are red under them (`docs/scratch/lock-audit.md`, F1) stay off by default
//! so that the rest of the tree is not held up by them, and a test that pins one uses `strict`.
//!
//! Two requests of one task conflict when either is a write, and also when a task holds a snapshot
//! and opens another while a writer is queued, which the semaphore's FIFO order turns into the same
//! wait (the second snapshot queues behind the writer, which queues behind the first snapshot).
//! "One task" is `tokio::task::try_id`, `None` for a test's own `block_on`. That is a suspicion and not a
//! proof: the keyhive driver runs its calls as futures of one pool in one task, so a call of it that
//! holds a snapshot while another asks for the writer is the same task and no deadlock (the first
//! call lets go on its own). A suspect request therefore waits as the browser would, and only one that
//! is still waiting after [`GRACE`] of real time is the deadlock and panics, naming both acquisitions.
//!
//! [`Exclusive`] dereferences to the database it wraps, for assertions that read around it.

use std::backtrace::Backtrace;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use sqlite_rs::ExecuteResult;
use sqlite_rs::Executor;
use sqlite_rs::IntoParams;
use sqlite_rs::QueryExecutor;
use sqlite_rs::ResultSet;
use sqlite_rs::SqlResult;
use sqlite_rs::SqliteDb;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;

/// The browser backend's writer weight (`web.rs`): more permits than snapshots can be open.
const WRITER_PERMITS: u32 = 1 << 20;

/// How long a request that its own task's locks exclude may wait before it is called a deadlock.
const GRACE: std::time::Duration = std::time::Duration::from_secs(5);

struct Held {
    id: u64,
    task: Option<tokio::task::Id>,
    writer: bool,
    stack: Backtrace,
}

struct Shared {
    /// Whether the browser's rules apply. Off, the wrapper is the native database untouched.
    enforce: bool,
    gate: Arc<Semaphore>,
    held: Mutex<Vec<Held>>,
    queued_writers: AtomicUsize,
    next: AtomicU64,
}

/// A database that excludes as the browser's does ([module docs](self)).
#[derive(Clone)]
pub(crate) struct Exclusive<D> {
    inner: D,
    shared: Arc<Shared>,
}

impl<D> Exclusive<D> {
    /// The browser's rules apply when `BIG_HIVE_WEB_RULES` is set, which runs a whole suite under
    /// them (`BIG_HIVE_WEB_RULES=1 cargo nextest run -p big_hive`); otherwise this is `inner`.
    pub(crate) fn new(inner: D) -> Self {
        Self::with(inner, std::env::var_os("BIG_HIVE_WEB_RULES").is_some())
    }

    /// `inner` under the browser's rules, whatever the environment says.
    pub(crate) fn strict(inner: D) -> Self {
        Self::with(inner, true)
    }

    fn with(inner: D, enforce: bool) -> Self {
        Self {
            inner,
            shared: Arc::new(Shared {
                enforce,
                gate: Arc::new(Semaphore::new(WRITER_PERMITS as usize)),
                held: Mutex::default(),
                queued_writers: AtomicUsize::new(0),
                next: AtomicU64::new(0),
            }),
        }
    }
}

impl<D> Deref for Exclusive<D> {
    type Target = D;

    fn deref(&self) -> &D {
        &self.inner
    }
}

/// A writer that is waiting for the gate, counted until it has it or gives up.
struct Queued<'a>(&'a AtomicUsize);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What a lock holds until it ends: the gate's permits and the record that names its acquisition.
struct Lock {
    shared: Arc<Shared>,
    id: u64,
    _permit: Option<OwnedSemaphorePermit>,
}

impl Drop for Lock {
    fn drop(&mut self) {
        self.shared
            .held
            .lock()
            .expect("never held across a panic")
            .retain(|held| held.id != self.id);
    }
}

/// The source locations of `stack` that are ours (the workspace's `src/`, not this wrapper), innermost
/// first: where a lock was asked for, through the async frames that led to it.
fn ours(stack: &Backtrace) -> String {
    let rendered = stack.to_string();
    let mut places: Vec<&str> = rendered
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("at "))
        .filter(|place| place.contains("/src/") && !place.contains("exclusive.rs"))
        // the forks are ours too (`/.cargo/git/checkouts`); the registry and the toolchain are not
        .filter(|place| !place.contains("/.cargo/registry/") && !place.contains("/rustlib/"))
        .collect();
    places.dedup();
    places.truncate(16);
    places
        .into_iter()
        .map(|place| format!("    {place}\n"))
        .collect()
}

impl Shared {
    async fn lock(self: &Arc<Self>, writer: bool) -> Lock {
        if !self.enforce {
            return Lock {
                shared: Arc::clone(self),
                id: self.next.fetch_add(1, Ordering::SeqCst),
                _permit: None,
            };
        }
        let task = tokio::task::try_id();
        let stack = Backtrace::force_capture();
        let conflict = {
            let held = self.held.lock().expect("never held across a panic");
            let kind = |writer: bool| if writer { "write" } else { "read" };
            let mut conflict = None;
            for other in held.iter().filter(|other| other.task == task) {
                let nested_read_behind_writer =
                    !writer && !other.writer && self.queued_writers.load(Ordering::SeqCst) > 0;
                if writer || other.writer || nested_read_behind_writer {
                    let why = if nested_read_behind_writer {
                        "a writer is queued, and the snapshot would queue behind it while the writer \
                         waits for the snapshot this task holds"
                    } else {
                        "the browser backend would wait for the lock this task already holds"
                    };
                    conflict = Some(format!(
                        "web-backend self-deadlock: task {task:?} asks for a {} at\n{}while it holds a {} acquired at\n{}({why})",
                        kind(writer),
                        ours(&stack),
                        kind(other.writer),
                        ours(&other.stack),
                    ));
                    break;
                }
            }
            conflict
        };
        let gate = Arc::clone(&self.gate);
        let acquire = async {
            let _queued = writer.then(|| {
                self.queued_writers.fetch_add(1, Ordering::SeqCst);
                Queued(&self.queued_writers)
            });
            if writer {
                gate.acquire_many_owned(WRITER_PERMITS).await
            } else {
                gate.acquire_owned().await
            }
            .expect("the gate is never closed")
        };
        let permit = match conflict {
            None => acquire.await,
            Some(conflict) => {
                // One task asking again for what its own locks exclude is a deadlock on the browser, or
                // only a task that runs several calls at once (the keyhive driver's pool is one task),
                // whose other call lets go in a moment. Real time tells them apart: a wait that outlasts
                // the grace is the deadlock, and it fails here naming both acquisitions. The grace is
                // a std thread's sleep, so a paused or simulated clock does not shorten it.
                let (tell, late) = futures::channel::oneshot::channel();
                std::thread::spawn(move || {
                    std::thread::sleep(GRACE);
                    // The receiver is gone when the acquisition won inside the grace (the other call let
                    // go in time, so there was no deadlock): nobody is left to tell, and that is the
                    // answer rather than a failure to report.
                    if tell.send(()).is_err() {
                        return;
                    }
                });
                futures::pin_mut!(acquire);
                match futures::future::select(acquire, late).await {
                    futures::future::Either::Left((permit, _)) => permit,
                    futures::future::Either::Right(_) => panic!("{conflict}"),
                }
            }
        };
        let id = self.next.fetch_add(1, Ordering::SeqCst);
        self.held
            .lock()
            .expect("never held across a panic")
            .push(Held {
                id,
                task,
                writer,
                stack,
            });
        Lock {
            shared: Arc::clone(self),
            id,
            _permit: Some(permit),
        }
    }
}

pub(crate) struct ExclusiveWrite<W> {
    tx: W,
    _lock: Lock,
}

pub(crate) struct ExclusiveRead<R> {
    tx: R,
    _lock: Lock,
}

impl<W: QueryExecutor + Send> QueryExecutor for ExclusiveWrite<W> {
    async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.tx.query(sql, params).await
    }
}

impl<W: Executor + Send> Executor for ExclusiveWrite<W> {
    async fn execute(&self, sql: &str, params: impl IntoParams) -> SqlResult<ExecuteResult> {
        self.tx.execute(sql, params).await
    }
}

impl<R: QueryExecutor + Send> QueryExecutor for ExclusiveRead<R> {
    async fn query(&self, sql: &str, params: impl IntoParams) -> SqlResult<ResultSet> {
        self.tx.query(sql, params).await
    }
}

impl<D: SqliteDb> SqliteDb for Exclusive<D> {
    type Write = ExclusiveWrite<D::Write>;
    type Read = ExclusiveRead<D::Read>;

    fn supports_concurrent_readers(&self) -> bool {
        !self.shared.enforce
    }

    async fn begin_write(&self) -> SqlResult<Self::Write> {
        let lock = self.shared.lock(true).await;
        Ok(ExclusiveWrite {
            tx: self.inner.begin_write().await?,
            _lock: lock,
        })
    }

    async fn begin_read(&self) -> SqlResult<Self::Read> {
        let lock = self.shared.lock(false).await;
        Ok(ExclusiveRead {
            tx: self.inner.begin_read().await?,
            _lock: lock,
        })
    }

    async fn commit(tx: Self::Write) -> SqlResult<()> {
        let ExclusiveWrite { tx, _lock } = tx;
        D::commit(tx).await
    }

    async fn rollback(tx: Self::Write) -> SqlResult<()> {
        let ExclusiveWrite { tx, _lock } = tx;
        D::rollback(tx).await
    }

    async fn end_read(tx: Self::Read) -> SqlResult<()> {
        let ExclusiveRead { tx, _lock } = tx;
        D::end_read(tx).await
    }
}
