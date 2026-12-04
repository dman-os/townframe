//! The group-part worker: the membership of the parts a hive declared (ADR 071, decision 7).
//!
//! A declared part lists the documents **this node holds** whose effective standing from the part's
//! principal is at least Relay, in two namespaces: the tree objects in the group part of the served docs namespace
//! (what peers replay) and the frontier objects in its frontier part of the local-only heads
//! namespace (for documents whose heads the hive publishes; the frontier's payload lands in a separate transaction, so its membership is
//! pre-created and stays pending until it does). The executor writes the frontier's membership too,
//! when the payload lands, from the parts the document's object is in: the two writers converge on
//! one function (`frontier member iff tree member and the heads scope admits the part`), pinned by
//! a law in `tests`.
//!
//! # Two sources, hints, one mechanism
//!
//! Membership is derived from two sources, each walked by the walker kit
//! ([`big_automata::kit::walk`]) with its own position per part, both from 0 for a new declaration:
//!
//! - the **Keyline** certificates by `seq` ([`keyline_sqlite::SqliteKeyline::certificates_after`]),
//! - the **local arrivals** part ([`crate::sedimentree::arrivals_part`]): a marker per tree, written
//!   in the transaction that writes the tree, tailed by part-store rev. A tree that arrives after
//!   its standing, or standing that arrives after its tree, is caught by the other source.
//!
//! An item of either is a **hint** that a document may have moved. A job `(part, range)` names the
//! documents the range may have moved and judges each from the Keyline as it stands in its read
//! snapshot ([`work`]), so a job run twice, late, or merged with another is the same job.
//!
//! Parts at the same position share one walk ([`Cohorts`](big_automata::kit::walk::Cohorts)): the
//! page is read once and a job per part is derived. A new part walks alone from 0 and joins the live
//! walk when its position meets the walk's *issue* position.
//!
//! # State, readiness and rescans
//!
//! A declaration is `Backfilling`, with the heads of the two sources it saw. The write that takes
//! both of its positions to those heads turns it `Ready` **in the same transaction** and tells the
//! parked polls over its part ([`PolicyChange::Parts`](big_automata::part_store::PolicyChange)). A
//! job whose range may move more than [`Tuning::rescan_over`] documents puts the part back to
//! `Rescanning` until its Keyline position reaches the job's end, and a part that is not `Ready` is
//! `UnknownPart` to a peer, so no stale membership of a large revocation is served. Positions and
//! states are in the `hive_declared` row, so a restart resumes: every part not `Ready` simply
//! walks from its stored positions.
//!
//! Undeclaring marks the row `Retiring` (unserved at once). The worker then drops the part and its
//! frontier part in the heads namespace ([`PartStoreWrite::drop_part`]: every row gone, no tombstone) and deletes the row
//! in one transaction. A part declared again is a new generation
//! ([`Generation`](big_automata_rpc_core::part::Generation)), so a client that held the old one
//! restarts it from 0 and does not read the new rows as a continuation (operator decision,
//! 2026-11-29: an undeclared part is dropped, not tombstoned).
//!
//! # The loop
//!
//! Hand-rolled over [`kit::calls`](big_automata::kit::calls): one loop owns the carriers (a
//! [`Walk`](big_automata::kit::walk::Walk) with the parts it carries), reads, jobs and writes are
//! calls of one pool, a write is the one transaction the batch names, and a restart loses at most
//! uncommitted batches. It wakes on a declaration, on a part-store commit (an arrival) and on a
//! change of policy (certificates).

mod work;

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_automata::kit::Clock;
use big_automata::kit::calls::Event;
use big_automata::kit::calls::Pool;
use big_automata::kit::walk::Batch;
use big_automata::kit::walk::CallId;
use big_automata::kit::walk::Cohorts;
use big_automata::kit::walk::Command;
use big_automata::kit::walk::Done;
use big_automata::kit::walk::Page;
use big_automata::kit::walk::Pos;
use big_automata::kit::walk::Start;
use big_automata::kit::walk::Walk;
use big_automata::kit::walk::WriteBatch;
use big_automata::part_store::LogInterest;
use big_automata::part_store::PartStoreServe;
use big_automata::part_store::PartStoreWrite;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page as RevPage;
use big_automata::rev::RevSource;
use futures::channel::oneshot;
use keyhive_core::principal::document::id::DocumentId;
use keyhive_crypto::identifier::Identifier;
use keyline_sqlite::SqliteKeyline;
use sqlite_rs::SqliteDb;
use tokio::sync::watch;

use crate::declared::HiveNamespaces as _;
use crate::declared::HivePartStore;
use crate::declared::PartitionState;
use crate::executor::frontier_part;
use crate::scope::ScopeWatch;
use crate::scope::group_part;
use crate::sqlite::queries;
use work::Intent;
use work::Settling;
use work::Source;
pub use work::Tuning;
pub(crate) use work::arrivals_head;

/// What the worker is tuned by: the chunking of its jobs and the shape of its walks.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub tuning: Tuning,
    /// Pages a walk reads ahead of its position.
    pub window: usize,
    /// Jobs a walk runs at once.
    pub max_jobs: usize,
    /// When completed jobs are written: one write transaction per batch.
    pub batch: Batch,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            tuning: Tuning::default(),
            window: 4,
            max_jobs: 4,
            batch: Batch {
                max_jobs: 8,
                max_rows: 4_000,
            },
        }
    }
}

impl Config {
    fn walk(&self) -> big_automata::kit::walk::Config {
        big_automata::kit::walk::Config {
            limit: self.tuning.page,
            window: self.window,
            max_jobs: self.max_jobs,
            batch: self.batch,
            // reads and jobs are database reads: a failure of one is a crash, not a retry
            min_backoff: std::time::Duration::from_millis(100),
            max_backoff: std::time::Duration::from_secs(30),
        }
    }
}

/// What the worker has done, for [`GroupParts::ready`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Status {
    /// Every walk is caught up with the heads below, every position is stored, and no job, write
    /// or retirement is out.
    quiet: bool,
    /// The heads of the two sources the worker has worked through.
    keyline: Pos,
    trees: Pos,
}

/// The worker's loop ended (panicked) under a waiter.
#[derive(Debug)]
pub(crate) struct WorkerGone;

/// The handle of a running worker.
pub(crate) struct GroupParts<D: SqliteDb> {
    wake: async_channel::Sender<()>,
    status: watch::Receiver<Status>,
    db: D,
    arrivals_id: i64,
}

impl<D: SqliteDb> GroupParts<D> {
    /// Tell the worker the declarations changed. A wake already pending is enough: the worker
    /// reads the table when it runs.
    pub(crate) fn wake(&self) {
        self.nudge()
            .expect("the group-part worker outlives the hive's declarations");
    }

    fn nudge(&self) -> Result<(), WorkerGone> {
        match self.wake.try_send(()) {
            Ok(()) | Err(async_channel::TrySendError::Full(())) => Ok(()),
            Err(async_channel::TrySendError::Closed(())) => Err(WorkerGone),
        }
    }

    /// Wait until every declared part is `Ready` and the worker has worked through the heads of
    /// both sources as they are now, so what a caller committed before this call is reflected in
    /// the membership. Retiring parts are gone.
    pub(crate) async fn ready(&self) {
        self.ready_unless_gone()
            .await
            .expect("the worker outlives its waiters");
    }

    /// [`ready`](Self::ready), or the worker's end (a panic of its loop, which a test of a crash
    /// provokes) as an error.
    pub(crate) async fn ready_unless_gone(&self) -> Result<(), WorkerGone> {
        let mut status = self.status.clone();
        // the worker reads the tables again before it answers; one that is gone answers below
        self.nudge()?;
        loop {
            let (keyline, trees, _) = self.snapshot().await;
            status
                .wait_for(|status| {
                    status.quiet && status.keyline >= keyline && status.trees >= trees
                })
                .await
                .map_err(|_| WorkerGone)?;
            // the states are the database's: a part declared after the worker last looked is not
            // `Ready` yet, and the wait goes on
            if self.snapshot().await.2 {
                return Ok(());
            }
            self.nudge()?;
            status.changed().await.map_err(|_| WorkerGone)?;
        }
    }

    /// The two heads now, and whether every declared part is `Ready` (none is retiring).
    async fn snapshot(&self) -> (Pos, Pos, bool) {
        let x = self.db.begin_read().await.expect("a read begins");
        let keyline = SqliteKeyline::<(), D>::head_in(&x)
            .await
            .expect("the keyline head reads");
        let trees = arrivals_head(&x, self.arrivals_id).await;
        let all = queries::declared_all(&x)
            .await
            .expect("the declarations read");
        D::end_read(x).await.expect("the read ends");
        let settled = all
            .iter()
            .all(|row| PartitionState::from_sql(row.state) == PartitionState::Ready);
        (keyline, trees, settled)
    }
}

/// Start the worker: its handle, the sender that stops it, and the loop for the embedder to spawn.
pub(crate) fn start<D: SqliteDb>(
    config: Config,
    clock: Clock,
    db: D,
    parts: HivePartStore<D>,
    heads: ScopeWatch,
) -> (
    GroupParts<D>,
    oneshot::Sender<()>,
    impl std::future::Future<Output = ()> + Send + 'static,
) {
    let (wake, wakes) = async_channel::bounded(1);
    let (stop, stopped) = oneshot::channel();
    let (status_tx, status) = watch::channel(Status::default());
    let env = Arc::new(Env {
        db: db.clone(),
        arrivals: parts.arrivals(),
        parts,
        heads,
        tuning: config.tuning,
        clock: Arc::clone(&clock),
    });
    // a first look at the table: the declarations of an earlier run resume
    wake.try_send(()).expect("the first wake fits");
    let handle = GroupParts {
        wake,
        status,
        db,
        arrivals_id: env.arrivals.namespace_id(),
    };
    (
        handle,
        stop,
        run(env, config, clock, wakes, stopped, status_tx),
    )
}

/// What a call needs, shared.
struct Env<D: SqliteDb> {
    db: D,
    parts: HivePartStore<D>,
    arrivals: HivePartStore<D>,
    heads: ScopeWatch,
    tuning: Tuning,
    /// The embedder's clock: the one the long-poll hub sizes its sleeps against.
    clock: Clock,
}

/// The rows of `hive_declared`, as a call read them, with the heads of the two sources.
struct Snapshot {
    keyline: Pos,
    trees: Pos,
    declared: Vec<Declared>,
}

struct Declared {
    principal: Identifier,
    state: PartitionState,
    keyline: Pos,
    trees: Pos,
    keyline_head: Pos,
    trees_head: Pos,
    /// The generation of the declaration's part: which life of the part the positions are in.
    life: Option<Vec<u8>>,
}

/// A call the loop's pool runs.
enum Call {
    Refresh,
    /// Wait for a part-store commit past this rev.
    AwaitRev(big_automata_rpc_core::Rev),
    /// Wait for certificates past the Keyline head read by the last snapshot.
    AwaitPolicy(Pos),
    Read {
        carrier: u64,
        source: Source,
        call: CallId,
        after: Pos,
        limit: usize,
        until: Pos,
    },
    Run {
        carrier: u64,
        source: Source,
        call: CallId,
        key: Identifier,
        from: Pos,
        through: Pos,
        resume: Option<DocumentId>,
    },
    Write {
        carrier: u64,
        source: Source,
        batch: Option<WriteBatch<Identifier>>,
        jobs: Vec<Settling>,
        carried: Vec<(Identifier, Pos)>,
        /// The lives the work was taken up under ([`work::write`]).
        lives: BTreeMap<Identifier, Vec<u8>>,
    },
    /// Turn the parts that reached their heads while idle `Ready`.
    Settle(Vec<Identifier>),
    Retire(Identifier),
}

enum Outcome {
    Refreshed(Snapshot),
    Rev(big_automata_rpc_core::Rev),
    Policy,
    Read {
        carrier: u64,
        call: CallId,
        through: Pos,
        items: bool,
    },
    Run {
        carrier: u64,
        source: Source,
        call: CallId,
        key: Identifier,
        intent: Intent,
        resume: Option<DocumentId>,
    },
    Wrote {
        carrier: u64,
        source: Source,
        batch: Option<WriteBatch<Identifier>>,
        carried: Vec<(Identifier, Pos)>,
        lives: BTreeMap<Identifier, Vec<u8>>,
    },
    Settled,
    Retired(Identifier),
}

impl<D: SqliteDb> Env<D> {
    /// The heads of both sources and the declaration rows, in one read transaction.
    async fn snapshot(&self) -> Snapshot {
        let x = self.db.begin_read().await.expect("a read begins");
        let keyline = SqliteKeyline::<(), D>::head_in(&x)
            .await
            .expect("the keyline head reads");
        let trees = arrivals_head(&x, self.arrivals.namespace_id()).await;
        let rows = queries::declared_all(&x)
            .await
            .expect("the declarations read");
        let mut declared = Vec::with_capacity(rows.len());
        for row in rows {
            let principal =
                Identifier::from_bytes(row.principal.as_slice().try_into().expect("32 bytes"))
                    .expect("a declared principal is an identifier");
            declared.push(Declared {
                principal,
                state: PartitionState::from_sql(row.state),
                keyline: from_sql(row.keyline_through),
                trees: from_sql(row.trees_through),
                keyline_head: from_sql(row.keyline_head),
                trees_head: from_sql(row.trees_head),
                life: work::life_of(&x, self.parts.namespace_id(), principal).await,
            });
        }
        D::end_read(x).await.expect("the read ends");
        Snapshot {
            keyline,
            trees,
            declared,
        }
    }

    /// One page of a source after `after`: where it reached and whether it held anything.
    async fn read_page(&self, source: Source, after: Pos, limit: usize, until: Pos) -> (Pos, bool) {
        match source {
            Source::Keyline => {
                let x = self.db.begin_read().await.expect("a read begins");
                let page = SqliteKeyline::<(), D>::certificates_after_in(&x, after, limit)
                    .await
                    .expect("the certificates read");
                D::end_read(x).await.expect("the read ends");
                (page.through(limit), !page.entries.is_empty())
            }
            Source::Trees => {
                let mut page = RevPage::default();
                self.arrivals
                    .read(
                        &work::arrivals_selector(),
                        &Cursor::whole(after),
                        until,
                        Limits {
                            max_entries: std::num::NonZeroUsize::new(limit)
                                .expect("a page reads something"),
                            max_bytes: None,
                        },
                        &mut page,
                    )
                    .await
                    .expect("the arrivals read");
                // A walk's positions are revs, so a page that ends inside a revision extends the
                // step to that revision's end: the step's documents are read later, page by
                // page, by `work::trees_candidates`.
                (page.through.rev, !page.entries.is_empty())
            }
        }
    }

    /// Judge one chunk of the documents a source changed in `(from, through]` for the part
    /// `key`, and the document to resume after if the range holds more than a chunk.
    async fn judge_chunk(
        &self,
        source: Source,
        key: Identifier,
        from: Pos,
        through: Pos,
        resume: Option<DocumentId>,
    ) -> (Intent, Option<DocumentId>) {
        // The arrivals are read through the part store's own read connection **before** this
        // job takes one: two jobs that each held a connection and waited for a second would
        // starve each other of the pool (law 9).
        let arrived = match source {
            Source::Trees => {
                Some(work::trees_candidates(&self.arrivals, from, through, self.tuning.page).await)
            }
            Source::Keyline => None,
        };
        let x = self.db.begin_read().await.expect("a read begins");
        let candidates = match arrived {
            Some(arrived) => arrived,
            None => work::keyline_candidates::<D>(&x, from, through, self.tuning.page).await,
        };
        let total = candidates.len();
        let chunk: Vec<DocumentId> = candidates
            .into_iter()
            .filter(|doc| resume.is_none_or(|after| *doc > after))
            .take(self.tuning.chunk)
            .collect();
        let more = chunk.len() == self.tuning.chunk && total > self.tuning.chunk;
        let next = if more { chunk.last().copied() } else { None };
        let mut intent = work::judge(&x, &self.heads, key, chunk).await;
        D::end_read(x).await.expect("the read ends");
        if source == Source::Keyline && resume.is_none() && total > self.tuning.rescan_over {
            intent.rescan_to = Some(through);
        }
        (intent, next)
    }

    /// Where the Keyline walk of each of these declared principals stands, from their rows.
    async fn keyline_carried(&self, principals: Vec<Identifier>) -> Vec<(Identifier, Pos)> {
        let x = self.db.begin_read().await.expect("a read begins");
        let mut carried = Vec::new();
        for principal in principals {
            if let Some(row) = queries::declared_one(&x, principal.to_bytes().to_vec())
                .await
                .expect("the declaration reads")
            {
                carried.push((principal, from_sql(row.keyline_through)));
            }
        }
        D::end_read(x).await.expect("the read ends");
        carried
    }
}

async fn call<D: SqliteDb>(env: Arc<Env<D>>, call: Call) -> Outcome {
    match call {
        Call::Refresh => Outcome::Refreshed(env.snapshot().await),
        Call::AwaitRev(after) => {
            let mut watch = RevSource::watch(&env.arrivals);
            Outcome::Rev(watch.wait_past(after).await)
        }
        Call::AwaitPolicy(after) => {
            // Only policy pokes matter here, not rows of a hot document. A poke carries no rev
            // and is not retained. Park first, then look for a certificate committed between
            // the worker's last snapshot and this park. Any later commit reaches the waiter.
            let hub = env.parts.long_poll();
            let waiting = hub.park(
                &[LogInterest::Policy],
                big_automata_rpc_core::Rev::MAX,
                (env.clock)() + std::time::Duration::from_secs(3600),
                big_automata::long_poll::Linger::NONE,
            );
            let x = env.db.begin_read().await.expect("a read begins");
            let head = SqliteKeyline::<(), D>::head_in(&x)
                .await
                .expect("the keyline head reads");
            D::end_read(x).await.expect("the read ends");
            if head == after {
                waiting.wait(&big_automata::long_poll::RuntimeTimer).await;
            }
            Outcome::Policy
        }
        Call::Read {
            carrier,
            source,
            call,
            after,
            limit,
            until,
        } => {
            let (through, items) = env.read_page(source, after, limit, until).await;
            Outcome::Read {
                carrier,
                call,
                through,
                items,
            }
        }
        Call::Run {
            carrier,
            source,
            call,
            key,
            from,
            through,
            resume,
        } => {
            let (intent, next) = env.judge_chunk(source, key, from, through, resume).await;
            Outcome::Run {
                carrier,
                source,
                call,
                key,
                intent,
                resume: next,
            }
        }
        Call::Write {
            carrier,
            source,
            batch,
            jobs,
            carried,
            lives,
        } => {
            work::write(&env.parts, source, jobs, &carried, &lives)
                .await
                .expect("the batch writes");
            Outcome::Wrote {
                carrier,
                source,
                batch,
                carried,
                lives,
            }
        }
        Call::Settle(principals) => {
            let carried = env.keyline_carried(principals).await;
            work::write(
                &env.parts,
                Source::Keyline,
                Vec::new(),
                &carried,
                &BTreeMap::new(),
            )
            .await
            .expect("the settlement writes");
            Outcome::Settled
        }
        Call::Retire(principal) => {
            retire(&env, principal).await;
            Outcome::Retired(principal)
        }
    }
}

/// Drop an undeclared part for good: its rows and its frontier family's go ([`PartStoreWrite::drop_part`],
/// no tombstone, so a client that comes back to a part declared again learns it is a new life
/// from its generation, not from rows it can never be told are gone), and then its declaration, all
/// in one transaction. A hive's parts are dropped by one set-based delete each, with the writer
/// held for as long as the part is large; the part has been unserved since it began retiring.
///
/// A part declared again while it retired is not dropped here: [`declared::write`] dropped it
/// in the transaction of the redeclaration, which began its new life, and its row is not
/// `Retiring` any more.
async fn retire<D: SqliteDb>(env: &Env<D>, principal: Identifier) {
    let part = group_part(principal);
    let mut tx = env.parts.begin().await.expect("a write begins");
    let state = queries::declared_state(tx.executor(), principal.to_bytes().to_vec())
        .await
        .expect("the declaration reads")
        .map(PartitionState::from_sql);
    if state != Some(PartitionState::Retiring) {
        tx.rollback().await.expect("the transaction ends");
        return;
    }
    env.parts
        .drop_part(&mut tx, &part)
        .await
        .expect("the part is dropped");
    env.parts
        .heads()
        .drop_part(&mut tx, &frontier_part(&part))
        .await
        .expect("the frontier family is dropped");
    queries::delete_declared(tx.executor(), principal.to_bytes().to_vec())
        .await
        .expect("the declaration is deleted");
    tx.commit().await.expect("the drop commits");
}

fn from_sql(position: i64) -> Pos {
    Pos::try_from(position).expect("a stored position is not negative")
}

/// A walk and the parts it carries.
struct Carrier {
    source: Source,
    walk: Walk<Identifier>,
    members: BTreeSet<Identifier>,
    /// The position every member's row holds in the database, which the walk's own position may
    /// be ahead of (an empty page moves it with no batch).
    persisted: Pos,
    /// Calls of this carrier in the pool.
    out: usize,
    /// The batch being written.
    writing: bool,
}

struct Worker {
    config: Config,
    clock: Clock,
    carriers: BTreeMap<u64, Carrier>,
    next_carrier: u64,
    cohorts: [Cohorts<Identifier>; 2],
    keyline_head: Pos,
    trees_head: Pos,
    /// The parts as the table last said, by state, for readiness.
    states: BTreeMap<Identifier, PartitionState>,
    /// What each job holds until its batch commits, by source and part.
    held: BTreeMap<(Source, Identifier), Intent>,
    /// Where a job that owes more resumes: after this document.
    resume: BTreeMap<(Source, Identifier), DocumentId>,
    /// The generation of each declared part's life the worker holds positions for. A table whose
    /// row names another one is a declaration made again (or in place of one the worker never saw
    /// retire): everything held for the part belongs to the old declaration and goes.
    lives: BTreeMap<Identifier, Vec<u8>>,
    retiring: BTreeSet<Identifier>,
    /// A look at the tables is out, and one is owed (something moved since the last was asked).
    refreshing: bool,
    dirty: bool,
    /// A call waits for a part-store commit past `rev_after`.
    rev_awaited: bool,
    rev_after: big_automata_rpc_core::Rev,
    policy_awaited: bool,
    /// Parts to turn `Ready` that reached their heads with no write to say so.
    to_settle: BTreeSet<Identifier>,
    settling: bool,
    seen: bool,
}

fn index(source: Source) -> usize {
    match source {
        Source::Keyline => 0,
        Source::Trees => 1,
    }
}

impl Worker {
    fn head(&self, source: Source) -> Pos {
        match source {
            Source::Keyline => self.keyline_head,
            Source::Trees => self.trees_head,
        }
    }

    /// The table as a call read it: parts declared since are tracked from their stored
    /// positions, parts undeclared are dropped (and removed, if retiring), heads move.
    fn refreshed(&mut self, snapshot: Snapshot) {
        self.refreshing = false;
        self.seen = true;
        self.keyline_head = self.keyline_head.max(snapshot.keyline);
        self.trees_head = self.trees_head.max(snapshot.trees);
        let live: BTreeSet<Identifier> = snapshot
            .declared
            .iter()
            .filter(|row| row.state != PartitionState::Retiring)
            .map(|row| row.principal)
            .collect();
        self.states = snapshot
            .declared
            .iter()
            .map(|row| (row.principal, row.state))
            .collect();
        // parts that are no longer declared (or are retiring) leave their carriers
        for source in [Source::Keyline, Source::Trees] {
            let tracked: Vec<Identifier> = self.cohorts[index(source)]
                .groups()
                .flat_map(|(_, keys)| keys.iter().copied())
                .collect();
            for principal in tracked {
                if !live.contains(&principal) {
                    self.cohorts[index(source)].untrack(&principal);
                    for carrier in self.carriers.values_mut().filter(|c| c.source == source) {
                        carrier.members.remove(&principal);
                    }
                    // what a job of it holds stays until its batch is written, which leaves a part
                    // that is no longer declared alone
                }
            }
        }
        self.lives.retain(|principal, _| live.contains(principal));
        // parts declared since: tracked at their stored positions
        for row in &snapshot.declared {
            if !live.contains(&row.principal) {
                continue;
            }
            let life = row
                .life
                .clone()
                .expect("a declared part exists in the part store");
            if self.lives.get(&row.principal) != Some(&life) {
                self.forget(row.principal);
                self.lives.insert(row.principal, life);
            }
            for (source, through) in [(Source::Keyline, row.keyline), (Source::Trees, row.trees)] {
                if self.cohorts[index(source)]
                    .position(&row.principal)
                    .is_none()
                {
                    self.track(source, row.principal, through);
                }
            }
            // reached the heads it was declared against with no job left to say so
            let reached = row.keyline >= row.keyline_head && row.trees >= row.trees_head;
            if reached
                && matches!(
                    row.state,
                    PartitionState::Backfilling | PartitionState::Rescanning
                )
            {
                self.to_settle.insert(row.principal);
            }
        }
        self.retire_idle_carriers();
    }

    /// Everything the worker holds for `principal` besides its life: its positions, its place in
    /// the carriers' walks, the job it holds and where that resumes. The part is tracked again from
    /// its stored positions, which are those of the declaration now in the table.
    fn forget(&mut self, principal: Identifier) {
        for source in [Source::Keyline, Source::Trees] {
            self.cohorts[index(source)].untrack(&principal);
            for carrier in self.carriers.values_mut().filter(|c| c.source == source) {
                carrier.members.remove(&principal);
            }
            self.resume.remove(&(source, principal));
            self.held.remove(&(source, principal));
        }
        self.to_settle.remove(&principal);
    }

    /// Track `principal` at `position` in `source`: it joins the walk that has issued exactly
    /// there, or walks alone.
    fn track(&mut self, source: Source, principal: Identifier, position: Pos) {
        self.cohorts[index(source)].track(principal, position);
        // a declaration starts its jobs from the start of their candidates
        self.resume.remove(&(source, principal));
        let existing = self
            .carriers
            .iter_mut()
            .find(|(_, carrier)| carrier.source == source && carrier.walk.issued() == position);
        match existing {
            Some((_, carrier)) => {
                carrier.members.insert(principal);
            }
            None => {
                let id = self.next_carrier;
                self.next_carrier += 1;
                self.carriers.insert(
                    id,
                    Carrier {
                        source,
                        walk: Walk::new(Start::At(position), self.config.walk()),
                        members: BTreeSet::from([principal]),
                        persisted: position,
                        out: 0,
                        writing: false,
                    },
                );
            }
        }
    }

    /// Carriers with nobody to carry go, once nothing of theirs is out.
    fn retire_idle_carriers(&mut self) {
        self.carriers
            .retain(|_, carrier| !carrier.members.is_empty() || carrier.out > 0 || carrier.writing);
    }

    /// A lagging carrier whose parts all stand where the leading one has issued up to joins it.
    fn join(&mut self) {
        for source in [Source::Keyline, Source::Trees] {
            let lead = self
                .carriers
                .iter()
                .filter(|(_, carrier)| carrier.source == source)
                .max_by_key(|(_, carrier)| carrier.walk.issued())
                .map(|(id, carrier)| (*id, carrier.walk.issued()));
            let Some((lead, at)) = lead else { continue };
            let joinable: BTreeSet<Identifier> =
                self.cohorts[index(source)].joinable(at).copied().collect();
            let joining: Vec<u64> = self
                .carriers
                .iter()
                .filter(|(id, carrier)| {
                    **id != lead
                        && carrier.source == source
                        && !carrier.members.is_empty()
                        && carrier.members.is_subset(&joinable)
                        && carrier.out == 0
                        && !carrier.writing
                })
                .map(|(id, _)| *id)
                .collect();
            for id in joining {
                let joined = self.carriers.remove(&id).expect("a carrier of the list");
                self.carriers
                    .get_mut(&lead)
                    .expect("the lead stays")
                    .members
                    .extend(joined.members);
            }
        }
    }

    /// Everything the machines owe now, as calls: the looks at the tables the worker owes, the
    /// reads and jobs of each walk, its one write, the parts to settle and the parts to retire.
    fn drive<F: Future<Output = Outcome>>(
        &mut self,
        pool: &mut Pool<F>,
        spawn: &impl Fn(Call) -> F,
    ) {
        if self.dirty && !self.refreshing {
            self.dirty = false;
            self.refreshing = true;
            pool.extend([spawn(Call::Refresh)]);
        }
        if !self.rev_awaited {
            self.rev_awaited = true;
            pool.extend([spawn(Call::AwaitRev(self.rev_after))]);
        }
        // Re-arm against a fresh snapshot, not the old head that just woke the worker.
        if !self.policy_awaited && !self.refreshing {
            self.policy_awaited = true;
            pool.extend([spawn(Call::AwaitPolicy(self.keyline_head))]);
        }
        if !self.to_settle.is_empty() && !self.settling {
            self.settling = true;
            pool.extend([spawn(Call::Settle(
                std::mem::take(&mut self.to_settle).into_iter().collect(),
            ))]);
        }
        let retire: Vec<Identifier> = self
            .states
            .iter()
            .filter(|(principal, state)| {
                **state == PartitionState::Retiring && !self.retiring.contains(*principal)
            })
            .map(|(principal, _)| *principal)
            .collect();
        for principal in retire {
            self.retiring.insert(principal);
            pool.extend([spawn(Call::Retire(principal))]);
        }
        self.join();
        let now = (self.clock)();
        let ids: Vec<u64> = self.carriers.keys().copied().collect();
        for id in ids {
            let source = self.carriers[&id].source;
            let head = self.head(source);
            let carrier = self.carriers.get_mut(&id).expect("a carrier of the list");
            carrier.walk.head(head);
            let mut commands = Vec::new();
            carrier.walk.flush(now, &mut commands);
            carrier.out += commands.len();
            let mut calls = Vec::new();
            for command in commands {
                calls.push(match command {
                    Command::Read { call, after, limit } => Call::Read {
                        carrier: id,
                        source,
                        call,
                        after,
                        limit: limit.get(),
                        until: head,
                    },
                    Command::Run {
                        call,
                        key,
                        from,
                        through,
                    } => Call::Run {
                        carrier: id,
                        source,
                        call,
                        key,
                        from,
                        through,
                        resume: self.resume.get(&(source, key)).copied(),
                    },
                });
            }
            let carrier = self.carriers.get_mut(&id).expect("a carrier of the list");
            if !carrier.writing {
                if let Some(batch) = carrier.walk.next_batch() {
                    carrier.writing = true;
                    let jobs = batch
                        .jobs
                        .iter()
                        .map(|written| Settling {
                            principal: written.key,
                            intent: self
                                .held
                                .remove(&(source, written.key))
                                .expect("a job in a batch holds its intent"),
                            complete: (!written.more).then_some(written.through),
                        })
                        .collect();
                    let carried = batch
                        .reaches
                        .map(|reached| {
                            carrier
                                .members
                                .iter()
                                .map(|member| (*member, reached))
                                .collect()
                        })
                        .unwrap_or_default();
                    calls.push(Call::Write {
                        carrier: id,
                        source,
                        batch: Some(batch),
                        jobs,
                        carried,
                        lives: self.lives.clone(),
                    });
                } else if carrier.walk.durable() > carrier.persisted {
                    // an empty page moved the position with no batch to carry it
                    carrier.writing = true;
                    let reached = carrier.walk.durable();
                    calls.push(Call::Write {
                        carrier: id,
                        source,
                        batch: None,
                        jobs: Vec::new(),
                        lives: self.lives.clone(),
                        carried: carrier
                            .members
                            .iter()
                            .map(|member| (*member, reached))
                            .collect(),
                    });
                }
            }
            pool.extend(calls.into_iter().map(spawn));
        }
    }

    /// Take an outcome in.
    fn feed(&mut self, outcome: Outcome) {
        match outcome {
            Outcome::Refreshed(snapshot) => self.refreshed(snapshot),
            Outcome::Rev(rev) => {
                self.rev_after = rev;
                self.rev_awaited = false;
                self.dirty = true;
            }
            Outcome::Policy => {
                self.policy_awaited = false;
                self.dirty = true;
            }
            Outcome::Read {
                carrier,
                call,
                through,
                items,
            } => {
                if let Some(carrier) = self.carriers.get_mut(&carrier) {
                    carrier.out -= 1;
                    let jobs = if items {
                        carrier.members.iter().copied().collect()
                    } else {
                        Vec::new()
                    };
                    carrier.walk.page(call, Page { through, jobs });
                }
            }
            Outcome::Run {
                carrier,
                source,
                call,
                key,
                intent,
                resume,
            } => {
                if let Some(carrier) = self.carriers.get_mut(&carrier) {
                    carrier.out -= 1;
                    let done = Done {
                        rows: intent.rows(),
                        more: resume.is_some(),
                    };
                    self.held.insert((source, key), intent);
                    match resume {
                        Some(after) => {
                            self.resume.insert((source, key), after);
                        }
                        None => {
                            self.resume.remove(&(source, key));
                        }
                    }
                    carrier.walk.job_done(call, done);
                }
            }
            Outcome::Wrote {
                carrier,
                source,
                batch,
                carried,
                lives,
            } => {
                // a write may have turned a part `Ready`, which only the table says
                self.dirty = true;
                // a part declared again since the work was taken up wrote nothing of it
                let stale: BTreeSet<Identifier> = lives
                    .iter()
                    .filter(|(principal, life)| self.lives.get(principal) != Some(life))
                    .map(|(principal, _)| *principal)
                    .collect();
                let current = |principal: &Identifier| !stale.contains(principal);
                for (principal, position) in &carried {
                    if current(principal) {
                        self.advance(source, *principal, *position);
                    }
                }
                if let Some(batch) = &batch {
                    for written in batch.jobs.iter().filter(|written| !written.more) {
                        if current(&written.key) {
                            self.advance(source, written.key, written.through);
                        }
                    }
                }
                if let Some(carrier) = self.carriers.get_mut(&carrier) {
                    carrier.writing = false;
                    for (_, position) in &carried {
                        carrier.persisted = carrier.persisted.max(*position);
                    }
                    if let Some(batch) = batch {
                        carrier.walk.settled(batch);
                    }
                }
            }
            Outcome::Settled => {
                self.settling = false;
                self.dirty = true;
            }
            Outcome::Retired(principal) => {
                self.retiring.remove(&principal);
                self.states.remove(&principal);
                self.dirty = true;
            }
        }
        self.retire_idle_carriers();
    }

    /// A part's position in `source` moved to `position` (stored).
    fn advance(&mut self, source: Source, principal: Identifier, position: Pos) {
        let cohorts = &mut self.cohorts[index(source)];
        if cohorts
            .position(&principal)
            .is_some_and(|current| current < position)
        {
            cohorts.settled(&principal, position);
        }
    }

    fn status(&self) -> Status {
        let quiet = self.seen
            && !self.refreshing
            && !self.dirty
            && !self.settling
            && self.to_settle.is_empty()
            && self.retiring.is_empty()
            && self
                .states
                .values()
                .all(|state| *state == PartitionState::Ready)
            && self.carriers.values().all(|carrier| {
                carrier.walk.caught_up()
                    && carrier.out == 0
                    && !carrier.writing
                    && carrier.persisted >= carrier.walk.durable()
            });
        Status {
            quiet,
            keyline: self.keyline_head,
            trees: self.trees_head,
        }
    }
}

impl Worker {
    fn new(config: Config, clock: Clock) -> Self {
        Self {
            config,
            clock,
            carriers: BTreeMap::new(),
            next_carrier: 0,
            cohorts: [Cohorts::default(), Cohorts::default()],
            keyline_head: 0,
            trees_head: 0,
            states: BTreeMap::new(),
            held: BTreeMap::new(),
            resume: BTreeMap::new(),
            lives: BTreeMap::new(),
            retiring: BTreeSet::new(),
            refreshing: false,
            dirty: true,
            rev_awaited: false,
            rev_after: 0,
            policy_awaited: false,
            to_settle: BTreeSet::new(),
            settling: false,
            seen: false,
        }
    }
}

/// The loop. It ends when `stopped` fires or every waker is gone.
async fn run<D: SqliteDb>(
    env: Arc<Env<D>>,
    config: Config,
    clock: Clock,
    wakes: async_channel::Receiver<()>,
    mut stopped: oneshot::Receiver<()>,
    status: watch::Sender<Status>,
) {
    let mut worker = Worker::new(config, clock);
    let spawn = |what: Call| call(Arc::clone(&env), what);
    let mut pool = Pool::default();
    loop {
        worker.drive(&mut pool, &spawn);
        status.send_replace(worker.status());
        let now = (worker.clock)();
        let due = worker
            .carriers
            .values()
            .filter_map(|carrier| carrier.walk.next_due())
            .min();
        match pool.wait(&wakes, &mut stopped, now, due).await {
            Event::Done(outcome) => worker.feed(outcome),
            // a declaration changed: read the table again
            Event::Input(Some(())) => worker.dirty = true,
            // the hive holds a waker until the worker has ended, so a closed channel is an
            // invariant break and not a stop: only the stop signal ends the worker
            Event::Input(None) => panic!(
                "the hive dropped the group-part worker's wakers before it stopped the worker"
            ),
            Event::Extra(_) => break,
            // a walk's backoff ended: its flush runs at the top of the loop
            Event::Timer => {}
        }
    }
    // what is in the pool is dropped: a read or a job holds nothing, and a write that did not
    // commit is rolled back with its transaction
}
