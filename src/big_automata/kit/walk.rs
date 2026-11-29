//! A walk over a source: [`Walk`], and [`Cohorts`] for a consumer with many keys (ADR 071).
//!
//! The source is anything stamped with an integer position ([`Pos`]): Keyline's certificate
//! `seq`, the part store's `Rev`. The walk reads it a page at a time; a page that covers
//! `(after, through]` yields the *keys* it touched, and the consumer's work is one job per key.
//! Nothing here owns a table, reads a source or knows what an item is: [`Walk`] is a sans-IO
//! machine whose commands the driver runs (a hand-rolled loop over [`calls`](super::calls) is
//! first-class; there is no loop helper) and whose inputs report what the commands found.
//!
//! # What the machine promises
//!
//! - **The position is a prefix.** [`Walk::durable`] only passes a page once every job the page
//!   yielded has *settled*, and everything before it has too. Jobs of different keys finish and
//!   settle in any order; the position moves over the contiguous settled prefix. A page with no
//!   jobs is ready at once, but still passes only behind its predecessors.
//! - **A job settles after its write committed.** A job computes (concurrently, up to
//!   `max_jobs`), then waits as *held* until [`Walk::next_batch`] groups it with others into one
//!   write the driver commits; only [`Walk::settled`] frees the key's next job. So the position
//!   the driver stores with a batch ([`WriteBatch::reaches`]) never passes an unwritten effect,
//!   and a key's compute always sees its own earlier effects. A crash loses at most uncommitted
//!   batches: [`Walk::new`] again from the stored position re-reads from there, which repeats at
//!   most a batch's work. That is at-least-once, and it is sound only because of the next rule.
//! - **The driver stores the position when it moves.** With a batch it is `reaches`. A page with
//!   no jobs moves it with no batch at all, so a driver that wants it stored writes `durable()`
//!   whenever it is past what it stored (a short page commits the head it saw, once). It never
//!   moves over an unsettled slot, so storing it at any time is safe.
//! - **A hint is not the thing applied.** An item says "something about this key changed"; a job
//!   recomputes from the source as it stands. Hints for a key that arrive while its job runs, or
//!   waits for its write, merge into one pending job over the union of their ranges, so a key
//!   owes at most two jobs however hot it is. A consumer whose job depends on the *individual*
//!   hint must not use this machine.
//! - **Bounds.** At most `window` pages are absorbed and not yet passed by the position, one
//!   read is out at a time (the next page starts where this one ended), at most `max_jobs` jobs
//!   run, and when jobs held for writing exceed twice a batch's rows no new job starts.
//!
//! The cursor is the consumer's to persist and never the walk's: a level-triggered consumer
//! never persists it, and [`Start::Head`] with [`Walk::skip`] reads no page at all.
//!
//! # Driving it
//!
//! Inputs, one at a time: [`Walk::head`], [`Walk::page`], [`Walk::read_failed`],
//! [`Walk::job_done`], [`Walk::job_failed`], [`Walk::settled`], [`Walk::batch_failed`]. After
//! any of them [`Walk::flush`] yields the commands now owed: reads and runs, each with a call
//! id the report names. [`Walk::next_batch`] hands out the one write at a time.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::time::Duration;

use super::Instant;
use super::scheduler::Scheduler;
use super::scheduler::TaskId;
use super::watermark::WatermarkMachine;

mod cohorts;
#[cfg(any(test, feature = "test-support"))]
pub mod contract;
#[cfg(test)]
mod tests;

pub use cohorts::Cohorts;

/// A position in a source: a Keyline `seq`, a part-store `Rev`. Positions compare, they are not
/// counted: a source may skip any number of them.
pub type Pos = u64;

/// What a command and its report share.
pub type CallId = TaskId;

/// Where a walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// Past this position: what the consumer stored last, or 0 for a new key.
    At(Pos),
    /// At the source's head, whatever it is when the first [`Walk::head`] arrives: a consumer
    /// that wants no history.
    Head,
}

/// When completed jobs are written: one write transaction per batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Batch {
    /// Jobs in one batch.
    pub max_jobs: usize,
    /// Rows in one batch: a job's rows are not split, so a batch holds more only when its first
    /// job alone does.
    pub max_rows: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    /// Items a page reads.
    pub limit: NonZeroUsize,
    /// Pages absorbed and not yet passed by the position.
    pub window: usize,
    /// Jobs running at once.
    pub max_jobs: usize,
    pub batch: Batch,
    /// The wait before the first retry of a failed read or job; later retries double it.
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

/// What a page found: it covers `(previous through, through]`, and `jobs` are the keys its
/// items touched. A key may repeat; it is one job.
///
/// A source's contract (see `contract`): every item in the range is covered, `through` is past
/// where the read began and no later than the source's head when it was read, and a read that
/// is repeated after a failure may be split elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<K> {
    pub through: Pos,
    pub jobs: Vec<K>,
}

/// What a command asks of the driver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command<K> {
    /// Read at most `limit` items past `after`, and answer [`Walk::page`] or
    /// [`Walk::read_failed`].
    Read {
        call: CallId,
        after: Pos,
        limit: NonZeroUsize,
    },
    /// Compute the job of `key` from current state: the hints in `(from, through]`. Answer
    /// [`Walk::job_done`] or [`Walk::job_failed`]. The effect is *held* by the driver, not
    /// written, until a [`WriteBatch`] names the job.
    Run {
        call: CallId,
        key: K,
        from: Pos,
        through: Pos,
    },
}

/// How a computed job ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Done {
    /// Rows its write intent holds: what a batch's `max_rows` and the backpressure count.
    pub rows: usize,
    /// It ran and owes more (a fan-out bounded by the row budget): its intent is written, and the
    /// range runs again after the write, nothing of it settling meanwhile.
    pub more: bool,
}

/// One job of a [`WriteBatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Written<K> {
    pub key: K,
    /// The position the key reaches when this job is complete: store it with the key's rows
    /// unless `more`.
    pub through: Pos,
    pub more: bool,
}

/// What the driver writes in one transaction: the held intents of `jobs` and, with them, the
/// positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteBatch<K> {
    pub jobs: Vec<Written<K>>,
    pub rows: usize,
    /// The walk's own position once these settle, if it moves: store it in the same transaction.
    pub reaches: Option<Pos>,
}

/// A slot of the watermark: the pages' jobs, or a page that had none.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Mark<K> {
    Job(K),
    Empty(Pos),
}

/// A merged range of hints for one key, and the page slots it settles.
#[derive(Debug, Clone)]
struct Hint {
    from: Pos,
    through: Pos,
    marks: BTreeSet<Pos>,
}

impl Hint {
    fn merge(&mut self, later: Hint) {
        self.from = self.from.min(later.from);
        self.through = self.through.max(later.through);
        self.marks.extend(later.marks);
    }
}

#[derive(Debug)]
enum Stage {
    Running {
        hint: Hint,
    },
    /// Computed, intent held, waiting for a batch.
    Held {
        hint: Hint,
        done: Done,
    },
    /// In the outstanding batch.
    Writing {
        hint: Hint,
        done: Done,
    },
}

#[derive(Debug)]
struct KeyState {
    stage: Option<Stage>,
    /// Hints that arrived since the stage began, merged. Runs after the stage settles.
    pending: Option<Hint>,
}

#[derive(Debug, Clone)]
enum Work<K> {
    Read { after: Pos },
    Run { key: K, hint: Hint },
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plant {
    /// The position passes every page absorbed once any batch settles (law: the position never
    /// passes an unsettled slot).
    PassUnsettled,
    /// A hint that merges into a pending job replaces it (law: no hint is dropped on merge).
    DropMergedHint,
}

pub struct Walk<K: Ord + Clone> {
    config: Config,
    /// [`Start::Head`] and no head seen yet.
    awaiting_head: bool,
    head: Pos,
    /// Pages are absorbed through here: where the next read begins.
    issued: Pos,
    durable: Pos,
    marks: WatermarkMachine<Mark<K>, (), Pos>,
    /// The `through` of every absorbed page the position has not passed.
    awaiting: VecDeque<Pos>,
    tasks: Scheduler<Work<K>>,
    /// The read task, wherever it is (queued, out or waiting out a backoff).
    read: Option<CallId>,
    /// Run tasks the driver holds, unreported.
    out: BTreeSet<CallId>,
    keys: BTreeMap<K, KeyState>,
    /// Keys with a pending hint and no stage, first come first served. A key is here once.
    startable: VecDeque<K>,
    /// Running tasks and their keys.
    running: BTreeMap<CallId, K>,
    /// Held jobs by their oldest slot, so a batch takes the oldest first.
    held: BTreeSet<(Pos, K)>,
    held_rows: usize,
    writing: Option<Vec<K>>,
    #[cfg(test)]
    plant: Option<Plant>,
}

impl<K: Ord + Clone> Walk<K> {
    pub fn new(start: Start, config: Config) -> Self {
        assert!(
            config.window > 0 && config.max_jobs > 0,
            "a walk needs room"
        );
        assert!(
            config.batch.max_jobs > 0 && config.batch.max_rows > 0,
            "a batch needs room"
        );
        let mut tasks = Scheduler::default();
        tasks.set_max_backoff(config.max_backoff);
        let at = match start {
            Start::At(pos) => pos,
            Start::Head => 0,
        };
        Self {
            config,
            awaiting_head: matches!(start, Start::Head),
            head: at,
            issued: at,
            durable: at,
            marks: WatermarkMachine::default(),
            awaiting: VecDeque::new(),
            tasks,
            read: None,
            out: BTreeSet::new(),
            keys: BTreeMap::new(),
            startable: VecDeque::new(),
            running: BTreeMap::new(),
            held: BTreeSet::new(),
            held_rows: 0,
            writing: None,
            #[cfg(test)]
            plant: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn planted(mut self, plant: Plant) -> Self {
        self.plant = Some(plant);
        self
    }

    /// The source's head, as far as the driver has seen: monotone, a smaller one changes nothing.
    /// The first of a [`Start::Head`] walk is where it starts.
    pub fn head(&mut self, head: Pos) {
        if self.awaiting_head {
            self.awaiting_head = false;
            self.head = head;
            self.issued = head;
            self.durable = head;
            return;
        }
        self.head = self.head.max(head);
    }

    /// Move to `to` without reading what is between, which the consumer does not want. Legal only
    /// with nothing outstanding (`caught_up`), and never backwards.
    pub fn skip(&mut self, to: Pos) {
        assert!(
            self.keys.is_empty() && self.read.is_none() && self.writing.is_none(),
            "skip with work outstanding"
        );
        assert!(to >= self.durable, "skip backwards");
        self.awaiting_head = false;
        self.head = self.head.max(to);
        self.issued = to;
        self.durable = to;
        self.awaiting.clear();
    }

    /// The position everything settled through: the prefix of the source whose jobs are written.
    pub fn durable(&self) -> Pos {
        self.durable
    }

    /// Where the next page begins: the pages absorbed so far reach here. A key joins a walk at
    /// this position and never at [`durable`](Self::durable): the pages between the two are
    /// already read without it.
    pub fn issued(&self) -> Pos {
        self.issued
    }

    /// The position reached and nothing owed: no read, job or write outstanding.
    pub fn caught_up(&self) -> bool {
        !self.awaiting_head
            && self.durable >= self.head
            && self.keys.is_empty()
            && self.read.is_none()
            && self.writing.is_none()
    }

    // ## Reads

    /// The read `call` found `page`.
    pub fn page(&mut self, call: CallId, page: Page<K>) {
        assert_eq!(self.read, Some(call), "a page for a read that is not out");
        self.tasks.complete(call).expect("a live read");
        self.read = None;
        let after = self.issued;
        assert!(
            page.through > after,
            "a page that does not move past {after}: {}",
            page.through
        );
        self.head = self.head.max(page.through);
        self.issued = page.through;
        self.awaiting.push_back(page.through);
        let keys: BTreeSet<K> = page.jobs.into_iter().collect();
        if keys.is_empty() {
            let mark = Mark::Empty(page.through);
            self.marks.add_job(mark.clone(), page.through, [()]);
            let reached = self.marks.settle_on_cursor(&mark, &page.through);
            self.reached(reached.into_iter().filter_map(|(_, reached)| reached));
            return;
        }
        for key in keys {
            self.marks
                .add_job(Mark::Job(key.clone()), page.through, [()]);
            self.hint(
                key,
                Hint {
                    from: after,
                    through: page.through,
                    marks: BTreeSet::from([page.through]),
                },
            );
        }
    }

    /// The read `call` failed: the same range is read again after a backoff.
    pub fn read_failed(&mut self, call: CallId, now: Instant) {
        assert_eq!(
            self.read,
            Some(call),
            "a failure for a read that is not out"
        );
        // the range is unchanged while a read is out: pages are absorbed one at a time
        let after = self.issued;
        self.read = Some(
            self.tasks
                .retry(call, Work::Read { after }, self.config.min_backoff, now)
                .expect("a live read"),
        );
    }

    // ## Jobs

    /// The job `call` computed: its intent is held, and waits for [`next_batch`](Self::next_batch).
    pub fn job_done(&mut self, call: CallId, done: Done) {
        let key = self.running.remove(&call).expect("a running job");
        self.out.remove(&call);
        self.tasks.complete(call).expect("a live job");
        let state = self.keys.get_mut(&key).expect("a key with a job");
        let Some(Stage::Running { hint, .. }) = state.stage.take() else {
            unreachable!("a running job has the running stage");
        };
        self.held_rows += done.rows;
        self.held
            .insert((*hint.marks.first().expect("a hint holds a slot"), key));
        state.stage = Some(Stage::Held { hint, done });
    }

    /// The job `call` failed: it runs again after a backoff.
    pub fn job_failed(&mut self, call: CallId, now: Instant) {
        let key = self.running.remove(&call).expect("a running job");
        self.out.remove(&call);
        let Some(Stage::Running { hint, .. }) = self
            .keys
            .get_mut(&key)
            .expect("a key with a job")
            .stage
            .take()
        else {
            unreachable!("a running job has the running stage");
        };
        let next = self
            .tasks
            .retry(
                call,
                Work::Run {
                    key: key.clone(),
                    hint: hint.clone(),
                },
                self.config.min_backoff,
                now,
            )
            .expect("a live job");
        self.running.insert(next, key.clone());
        self.keys.get_mut(&key).expect("a key with a job").stage = Some(Stage::Running { hint });
    }

    // ## Writes

    /// The next write: held jobs, oldest slot first, until `batch.max_jobs` or `batch.max_rows`
    /// (the first job always goes). `None` while a batch is out or nothing is held. The driver
    /// writes the jobs' intents and, with them, `reaches` and each `through` of a job that is
    /// not `more`, commits, and answers [`settled`](Self::settled), or [`batch_failed`](Self::batch_failed)
    /// if the commit did not happen.
    pub fn next_batch(&mut self) -> Option<WriteBatch<K>> {
        if self.writing.is_some() {
            return None;
        }
        let mut taken = Vec::new();
        let mut rows = 0;
        while let Some((_, key)) = self.held.first() {
            let key = key.clone();
            let state = self.keys.get_mut(&key).expect("a held key");
            let Some(Stage::Held { hint, done }) = state.stage.take() else {
                unreachable!("a held key has the held stage");
            };
            if !taken.is_empty()
                && (taken.len() >= self.config.batch.max_jobs
                    || rows + done.rows > self.config.batch.max_rows)
            {
                state.stage = Some(Stage::Held { hint, done });
                break;
            }
            self.held.pop_first();
            rows += done.rows;
            taken.push(Written {
                key: key.clone(),
                through: hint.through,
                more: done.more,
            });
            state.stage = Some(Stage::Writing { hint, done });
        }
        if taken.is_empty() {
            return None;
        }
        let settling: Vec<(Mark<K>, Pos)> = taken
            .iter()
            .filter(|job| !job.more)
            .flat_map(|job| {
                let Some(Stage::Writing { hint, .. }) = self
                    .keys
                    .get(&job.key)
                    .and_then(|state| state.stage.as_ref())
                else {
                    unreachable!("a taken key is writing");
                };
                hint.marks
                    .iter()
                    .map(|mark| (Mark::Job(job.key.clone()), *mark))
                    .collect::<Vec<_>>()
            })
            .collect();
        let reaches = self
            .marks
            .would_reach(&(), &settling)
            .filter(|reached| *reached > self.durable);
        self.writing = Some(taken.iter().map(|job| job.key.clone()).collect());
        Some(WriteBatch {
            jobs: taken,
            rows,
            reaches,
        })
    }

    /// The batch committed: its jobs settle, the position moves over what is now a settled
    /// prefix, and each key's next job may run.
    pub fn settled(&mut self, batch: WriteBatch<K>) {
        let keys = self.writing.take().expect("a batch is out");
        assert!(
            keys.iter().eq(batch.jobs.iter().map(|job| &job.key)),
            "a batch that is not the one out"
        );
        let mut reached = Vec::new();
        for key in keys {
            let state = self.keys.get_mut(&key).expect("a writing key");
            let Some(Stage::Writing { hint, done }) = state.stage.take() else {
                unreachable!("a batch's key is writing");
            };
            self.held_rows -= done.rows;
            if done.more {
                // owes more: the same range again, merged with what came meanwhile
                let mut again = hint;
                if let Some(pending) = state.pending.take() {
                    again.merge(pending);
                }
                state.pending = Some(again);
                self.startable.push_back(key);
                continue;
            }
            for mark in &hint.marks {
                reached.extend(
                    self.marks
                        .settle_on_cursor(&Mark::Job(key.clone()), mark)
                        .into_iter()
                        .filter_map(|(_, reached)| reached),
                );
            }
            if state.pending.is_some() {
                self.startable.push_back(key);
            } else {
                self.keys.remove(&key);
            }
        }
        #[cfg(test)]
        if self.plant == Some(Plant::PassUnsettled) {
            reached.push(self.issued);
        }
        self.reached(reached);
    }

    /// The batch did not commit: its intents are held again and the next batch retries them.
    pub fn batch_failed(&mut self, batch: WriteBatch<K>) {
        let keys = self.writing.take().expect("a batch is out");
        assert!(
            keys.iter().eq(batch.jobs.iter().map(|job| &job.key)),
            "a batch that is not the one out"
        );
        for key in keys {
            let state = self.keys.get_mut(&key).expect("a writing key");
            let Some(Stage::Writing { hint, done }) = state.stage.take() else {
                unreachable!("a batch's key is writing");
            };
            self.held
                .insert((*hint.marks.first().expect("a hint holds a slot"), key));
            state.stage = Some(Stage::Held { hint, done });
        }
    }

    // ## Commands

    /// The commands owed now, in the order to run them: the read if the window has room, and the
    /// jobs of keys that are ready, up to `max_jobs` and while the held intents are within twice a
    /// batch's rows.
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<K>>) {
        self.tasks.tick(now);
        if !self.awaiting_head
            && self.read.is_none()
            && self.issued < self.head
            && self.awaiting.len() < self.config.window
        {
            self.read = Some(self.tasks.queue(now, Work::Read { after: self.issued }));
        }
        while let Some(key) = self.startable.pop_front() {
            let state = self.keys.get_mut(&key).expect("a startable key");
            debug_assert!(state.stage.is_none());
            let hint = state.pending.take().expect("a startable key has a hint");
            let call = self.tasks.queue(
                now,
                Work::Run {
                    key: key.clone(),
                    hint: hint.clone(),
                },
            );
            self.running.insert(call, key);
            state.stage = Some(Stage::Running { hint });
        }
        let mut deferred = Vec::new();
        let tasks: Vec<_> = self.tasks.drain_spawn_queue().collect();
        for task in tasks {
            match task.seed {
                Work::Read { after } => out.push(Command::Read {
                    call: task.id,
                    after,
                    limit: self.config.limit,
                }),
                Work::Run { key, hint } => {
                    if self.out.len() < self.config.max_jobs
                        && self.held_rows <= 2 * self.config.batch.max_rows
                    {
                        self.out.insert(task.id);
                        out.push(Command::Run {
                            call: task.id,
                            key,
                            from: hint.from,
                            through: hint.through,
                        });
                    } else {
                        deferred.push(super::scheduler::TaskSeed {
                            id: task.id,
                            seed: Work::Run { key, hint },
                        });
                    }
                }
            }
        }
        self.tasks.requeue_spawned(deferred);
    }

    /// When [`flush`](Self::flush) next has something to do with no input: the end of a backoff.
    pub fn next_due(&self) -> Option<Instant> {
        self.tasks.next_due()
    }

    // ## Internals

    /// A hint for `key`: it runs now if the key is idle, else it merges into the key's pending
    /// job.
    fn hint(&mut self, key: K, hint: Hint) {
        let state = self.keys.entry(key.clone()).or_insert(KeyState {
            stage: None,
            pending: None,
        });
        match &mut state.pending {
            Some(_pending) => {
                #[cfg(test)]
                if self.plant == Some(Plant::DropMergedHint) {
                    *_pending = hint;
                    return;
                }
                _pending.merge(hint);
            }
            None => {
                state.pending = Some(hint);
                if state.stage.is_none() {
                    self.startable.push_back(key);
                }
            }
        }
    }

    /// The watermark reached `reached`: the position moves and the pages it passed are no longer
    /// awaited.
    fn reached(&mut self, reached: impl IntoIterator<Item = Pos>) {
        if let Some(top) = reached.into_iter().max() {
            self.durable = self.durable.max(top);
        }
        while self
            .awaiting
            .front()
            .is_some_and(|through| *through <= self.durable)
        {
            self.awaiting.pop_front();
        }
    }
}
