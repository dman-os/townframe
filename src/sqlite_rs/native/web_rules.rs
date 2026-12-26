//! The browser backend's exclusion rules as a mode of the native [`Database`](super::Database), so
//! the suites that run on the native WAL database also hold the code to what `WebDb` does.
//!
//! The browser has one connection and one semaphore: a write takes every permit, a snapshot one
//! (`web.rs`, `WRITER_PERMITS`). A task that holds a snapshot and asks for the writer, or holds
//! the writer and asks for a snapshot, waits for itself, and the single-threaded worker stops with
//! no error. Native has a reader gate of its own, so no native test can reach that. In this mode
//! every `begin_write` and `begin_read` of a database first takes the same semaphore, and where a
//! task asks for a lock that a lock it already holds excludes and does not get it within a grace of
//! real time, it panics naming both acquisitions, with the call stack of each, instead of hanging.
//! The semaphore's permits live in the transaction handle, so the lock ends with the transaction.
//!
//! It is on when `RuntimeConfig::web_rules` is set, which defaults to the environment variable
//! `SQLITE_RS_WEB_RULES=1`: that runs any crate's existing suite under the browser's rules with no
//! change of types. The mode also makes `Database::supports_concurrent_readers` false, as the
//! browser's is. Statements run directly on the `Database` handle (`Database::query`, `execute`)
//! are not locked: only transactions are.
//!
//! Two requests of one task conflict when either is a write, and also when a task holds a snapshot
//! and opens another while a writer is queued, which the semaphore's FIFO order turns into the same
//! wait (the second snapshot queues behind the writer, which queues behind the first snapshot).
//! "One task" is `tokio::task::try_id`, `None` for a test's own `block_on`. That is a suspicion and
//! not a proof: a driver that runs its calls as futures of one pool in one task holds a snapshot in
//! one call while another asks for the writer, and that is no deadlock (the first call lets go on
//! its own). A suspect request therefore waits as the browser would, and only one that is still
//! waiting after [`GRACE`] of real time is the deadlock and panics, naming both acquisitions.

use std::backtrace::Backtrace;
use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::oneshot;

/// The browser backend's writer weight (`web.rs`): more permits than snapshots can be open.
const WRITER_PERMITS: u32 = 1 << 20;

/// How long a request that its own task's locks exclude may wait before it is called a deadlock.
const GRACE: Duration = if cfg!(test) {
    Duration::from_millis(300)
} else {
    Duration::from_secs(5)
};

/// Whether `SQLITE_RS_WEB_RULES` asks for the browser's rules: the value `1`.
pub(super) fn requested_by_env() -> bool {
    std::env::var("SQLITE_RS_WEB_RULES").as_deref() == Ok("1")
}

struct Held {
    id: u64,
    task: Option<tokio::task::Id>,
    writer: bool,
    stack: Backtrace,
}

/// One database's semaphore and the record of who holds it.
pub(super) struct WebRules {
    gate: Arc<Semaphore>,
    held: Mutex<Vec<Held>>,
    queued_writers: AtomicUsize,
    next: AtomicU64,
}

/// A writer that is waiting for the gate, counted until it has it or gives up.
struct Queued<'a>(&'a AtomicUsize);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// What a transaction holds until it ends: the gate's permits and the record that names its
/// acquisition.
pub(super) struct Lock {
    rules: Arc<WebRules>,
    id: u64,
    _permit: OwnedSemaphorePermit,
}

impl Drop for Lock {
    fn drop(&mut self) {
        self.rules
            .held
            .lock()
            .expect("never held across a panic")
            .retain(|held| held.id != self.id);
    }
}

/// The source locations of `stack` that are ours (the workspace's `src/`, not this module),
/// innermost first: where a lock was asked for, through the async frames that led to it.
fn ours(stack: &Backtrace) -> String {
    let rendered = stack.to_string();
    let mut places: Vec<&str> = rendered
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("at "))
        .filter(|place| place.contains("/src/") && !place.contains("web_rules.rs"))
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

impl WebRules {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            gate: Arc::new(Semaphore::new(WRITER_PERMITS as usize)),
            held: Mutex::default(),
            queued_writers: AtomicUsize::new(0),
            next: AtomicU64::new(0),
        })
    }

    /// Take the writer (every permit) or a snapshot (one), as the browser's `begin_write` and
    /// `begin_read` do, panicking after [`GRACE`] if this task's own locks are what it waits for.
    pub(super) async fn lock(self: &Arc<Self>, writer: bool) -> Lock {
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
                // only a task that runs several calls at once, whose other call lets go in a moment.
                // Real time tells them apart: a wait that outlasts the grace is the deadlock, and it
                // fails here naming both acquisitions. The grace is a std thread's sleep, so a paused
                // or simulated clock does not shorten it.
                let (tell, late) = oneshot::channel();
                std::thread::spawn(move || {
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "a thread of its own, so that a simulated clock can't shorten the grace"
                    )]
                    std::thread::sleep(GRACE);
                    // The receiver is gone when the acquisition won inside the grace (the other call let
                    // go in time, so there was no deadlock): nobody is left to tell, and that is the
                    // answer rather than a failure to report.
                    tell.send(()).unwrap_or(());
                });
                match first(acquire, late).await {
                    Some(permit) => permit,
                    None => panic!("{conflict}"),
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
            rules: Arc::clone(self),
            id,
            _permit: permit,
        }
    }
}

/// `Some(output)` if `acquire` finishes before `late` does, `None` if `late` fires first.
async fn first<T>(acquire: impl Future<Output = T>, late: oneshot::Receiver<()>) -> Option<T> {
    let mut acquire = std::pin::pin!(acquire);
    let mut late = late;
    std::future::poll_fn(|context| {
        if let Poll::Ready(output) = acquire.as_mut().poll(context) {
            return Poll::Ready(Some(output));
        }
        match std::pin::Pin::new(&mut late).poll(context) {
            Poll::Ready(_) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use crate::native::*;

    fn runtime(web_rules: bool) -> SqliteRuntime {
        SqliteRuntime::new(RuntimeConfig {
            workers: 2,
            web_rules,
            ..RuntimeConfig::default()
        })
    }

    /// The same sequence on the same database, the one thing that differs being the mode: a
    /// snapshot opened while this task holds the writer.
    async fn read_under_own_writer(db: &Database) -> SqlResult<()> {
        let writer = db.begin_write().await?;
        let snapshot = db.begin_read().await?;
        snapshot.rollback().await?;
        writer.rollback().await
    }

    #[tokio::test]
    async fn without_the_mode_a_snapshot_opens_beside_the_writer() {
        let runtime = runtime(false);
        let db = runtime.ephemeral(&[]).unwrap();
        assert!(db.supports_concurrent_readers());
        read_under_own_writer(&db).await.unwrap();
    }

    /// What the browser does to this sequence is hang; the mode stops the wait after its grace and
    /// names both acquisitions.
    #[tokio::test]
    #[should_panic(expected = "web-backend self-deadlock")]
    async fn under_the_mode_a_snapshot_under_the_tasks_own_writer_is_a_named_deadlock() {
        let runtime = runtime(true);
        let db = runtime.ephemeral(&[]).unwrap();
        assert!(!db.supports_concurrent_readers());
        read_under_own_writer(&db).await.unwrap();
    }

    /// A statement on the handle, not a transaction, while the task holds the writer: natively it
    /// runs on a reader connection, in the browser on the one connection the writer holds.
    #[tokio::test]
    #[should_panic(expected = "web-backend self-deadlock")]
    async fn under_the_mode_a_statement_on_the_handle_under_the_tasks_own_writer_is_a_named_deadlock()
     {
        let runtime = runtime(true);
        let db = runtime.ephemeral(&[]).unwrap();
        let writer = db.begin_write().await.unwrap();
        db.query("SELECT 1", ()).await.unwrap();
        writer.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn without_the_mode_a_statement_on_the_handle_runs_beside_the_writer() {
        let runtime = runtime(false);
        let db = runtime.ephemeral(&[]).unwrap();
        let writer = db.begin_write().await.unwrap();
        db.query("SELECT 1", ()).await.unwrap();
        writer.rollback().await.unwrap();
    }

    /// And the reverse: the writer asked for while the same task holds a snapshot.
    #[tokio::test]
    #[should_panic(expected = "asks for a write")]
    async fn under_the_mode_a_writer_under_the_tasks_own_snapshot_is_a_named_deadlock() {
        let runtime = runtime(true);
        let db = runtime.ephemeral(&[]).unwrap();
        let _snapshot = db.begin_read().await.unwrap();
        db.begin_write().await.unwrap();
    }

    /// One task is only a suspicion (one task can run several calls at once): a wait that ends
    /// inside the grace is no deadlock and succeeds, as it does on the browser.
    #[tokio::test]
    async fn under_the_mode_a_wait_that_ends_inside_the_grace_succeeds() {
        let runtime = runtime(true);
        let db = runtime.ephemeral(&[]).unwrap();
        let (held, read) = tokio::join!(
            async {
                let writer = db.begin_write().await.unwrap();
                tokio::time::sleep(Duration::from_millis(30)).await;
                writer.rollback().await.unwrap();
            },
            async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                let snapshot = db.begin_read().await.unwrap();
                snapshot.rollback().await.unwrap();
            }
        );
        assert_eq!(((), ()), (held, read));
    }

    /// Snapshots share the semaphore, so two of them together are not a conflict until a writer
    /// queues between them.
    #[tokio::test]
    async fn under_the_mode_snapshots_open_together() {
        let runtime = runtime(true);
        let db = runtime.ephemeral(&[]).unwrap();
        let first = db.begin_read().await.unwrap();
        let second = db.begin_read().await.unwrap();
        first.rollback().await.unwrap();
        second.rollback().await.unwrap();
        db.begin_write().await.unwrap().rollback().await.unwrap();
    }
}
