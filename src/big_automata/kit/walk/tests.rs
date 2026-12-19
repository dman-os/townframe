//! The walk's laws, against an oracle and a strict source, and the scenarios that name them.
//!
//! The generator drives one [`Walk`] through the moves a real driver makes, in any order it
//! likes: appends to the source, flushes, read and job completions picked from whatever is
//! outstanding (so completion order is a permutation), failures, partial jobs, batches that
//! commit, fail, lose their reply, or are followed by a crash. A crash drops the machine and
//! every held intent and rebuilds from the stored position. The consumer is a toy whose effect
//! is a pure function of the source's current state (`state[key]` grows to the positions of
//! the key's items), which is what the hint rule asks of a consumer, so the oracle is simply
//! that function applied to the final source.

mod conformance;
mod fleet;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::time::Duration;

use proptest::prelude::*;
use proptest::test_runner::Config as RunnerConfig;
use proptest::test_runner::TestRunner;
use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

use super::contract;
use super::contract::Source;
use super::contract::StrictFake;
use super::*;

pub(super) fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).expect("a nonzero count")
}

pub(super) fn config(
    limit: usize,
    window: usize,
    max_jobs: usize,
    batch: (usize, usize),
) -> Config {
    Config {
        limit: nz(limit),
        window,
        max_jobs,
        batch: Batch {
            max_jobs: batch.0,
            max_rows: batch.1,
        },
        min_backoff: Duration::from_millis(10),
        max_backoff: Duration::from_secs(1),
    }
}

/// What the generator does next.
#[derive(Debug, Clone)]
enum Op {
    /// Items of `key`, `key + 1`, ... land in the source.
    Append(usize, u8),
    Flush,
    /// Complete the read at this index of the outstanding ones, or fail it.
    Read(usize, bool),
    Run(usize, Ran),
    /// Ask for the next write.
    Batch,
    Commit(Commit),
    /// Store the walk's position without a batch (an empty page moved it).
    Persist,
    Crash,
    Tick(u64),
}

#[derive(Debug, Clone, Copy)]
enum Ran {
    Done,
    /// Owes more: its intent is a prefix and the range runs again after the write.
    Partial,
    Failed,
}

#[derive(Debug, Clone, Copy)]
enum Commit {
    Ok,
    /// The transaction did not commit.
    Fail,
    /// It committed and the reply was lost: the driver believes it failed.
    LostReply,
    /// It committed and the process died before it heard.
    ThenCrash,
}

#[derive(Debug, Clone)]
struct Case {
    config: Config,
    seed: u64,
    ops: Vec<Op>,
}

/// Bugs in the driver's half of the contract, planted to show the laws see them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// A failed commit is reported as settled.
    SettleBeforeCommit,
    /// The position stored is the issue position, not the settled one.
    PersistIssued,
}

fn case() -> impl Strategy<Value = Case> {
    let config = (1..4usize, 1..4usize, 1..4usize, 1..4usize, 1..8usize).prop_map(
        |(limit, window, jobs, batch_jobs, batch_rows)| {
            config(limit, window, jobs, (batch_jobs, batch_rows))
        },
    );
    let op = prop_oneof![
        3 => (1..4usize, 0..4u8).prop_map(|(count, key)| Op::Append(count, key)),
        5 => Just(Op::Flush),
        5 => (0..4usize, prop::bool::weighted(0.15)).prop_map(|(at, fail)| Op::Read(at, fail)),
        6 => (0..4usize, prop_oneof![
            6 => Just(Ran::Done),
            2 => Just(Ran::Partial),
            2 => Just(Ran::Failed),
        ])
        .prop_map(|(at, ran)| Op::Run(at, ran)),
        4 => Just(Op::Batch),
        4 => prop_oneof![
            6 => Just(Commit::Ok),
            2 => Just(Commit::Fail),
            2 => Just(Commit::LostReply),
            1 => Just(Commit::ThenCrash),
        ]
        .prop_map(Op::Commit),
        2 => Just(Op::Persist),
        1 => Just(Op::Crash),
        2 => (0..3000u64).prop_map(Op::Tick),
    ];
    (config, any::<u64>(), prop::collection::vec(op, 1..140)).prop_map(|(config, seed, ops)| Case {
        config,
        seed,
        ops,
    })
}

/// What the consumer has durably.
#[derive(Default)]
struct Store {
    position: Pos,
    /// Positions of each key's items its rows reflect.
    state: BTreeMap<u8, BTreeSet<Pos>>,
}

struct World {
    config: Config,
    fault: Option<Fault>,
    plant: Option<Plant>,
    walk: Walk<u8>,
    base: Instant,
    elapsed: Duration,
    src: StrictFake,
    /// The key of every item of the source.
    keys: BTreeMap<Pos, u8>,
    reads: Vec<(CallId, Pos)>,
    runs: Vec<(CallId, u8)>,
    /// Computed and not yet committed: the held write intents.
    intents: BTreeMap<u8, (BTreeSet<Pos>, Done)>,
    batch: Option<WriteBatch<u8>>,
    store: Store,
}

impl World {
    fn new(case: &Case, plant: Option<Plant>, fault: Option<Fault>) -> Self {
        let mut world = Self {
            config: case.config,
            fault,
            plant,
            walk: Walk::new(Start::At(0), case.config),
            base: Instant::now(),
            elapsed: Duration::ZERO,
            src: StrictFake::new(case.seed),
            keys: BTreeMap::new(),
            reads: Vec::new(),
            runs: Vec::new(),
            intents: BTreeMap::new(),
            batch: None,
            store: Store::default(),
        };
        world.walk = world.rebuilt();
        world
    }

    fn rebuilt(&self) -> Walk<u8> {
        let walk = Walk::new(Start::At(self.store.position), self.config);
        match self.plant {
            Some(plant) => walk.planted(plant),
            None => walk,
        }
    }

    fn now(&self) -> Instant {
        self.base + self.elapsed
    }

    fn crash(&mut self) {
        self.walk = self.rebuilt();
        self.reads.clear();
        self.runs.clear();
        self.intents.clear();
        self.batch = None;
    }

    fn truth(&self, key: u8) -> BTreeSet<Pos> {
        self.keys
            .iter()
            .filter(|(_, at)| **at == key)
            .map(|(pos, _)| *pos)
            .collect()
    }

    fn flush(&mut self) -> Result<(), TestCaseError> {
        self.walk.head(self.src.head());
        let held_before = self.walk.held_rows;
        let mut commands = Vec::new();
        self.walk.flush(self.now(), &mut commands);
        for command in commands {
            match command {
                Command::Read { call, after, limit } => {
                    prop_assert_eq!(limit, self.config.limit);
                    self.reads.push((call, after));
                }
                Command::Run {
                    call,
                    key,
                    from,
                    through,
                } => {
                    prop_assert!(from < through);
                    prop_assert!(
                        held_before <= 2 * self.config.batch.max_rows,
                        "a job started with {held_before} rows held"
                    );
                    self.runs.push((call, key));
                }
            }
        }
        Ok(())
    }

    fn read(&mut self, at: usize, fail: bool) {
        if self.reads.is_empty() {
            return;
        }
        let (call, after) = self.reads.remove(at % self.reads.len());
        if fail {
            self.walk.read_failed(call, self.now());
            return;
        }
        let seen = self.src.read(after, self.config.limit);
        let jobs = seen.items.iter().map(|item| self.keys[item]).collect();
        self.walk.page(
            call,
            Page {
                through: seen.through,
                jobs,
            },
        );
    }

    fn run(&mut self, at: usize, ran: Ran) {
        if self.runs.is_empty() {
            return;
        }
        let (call, key) = self.runs.remove(at % self.runs.len());
        let truth = self.truth(key);
        let rows = (call as usize * 3 + key as usize) % 5;
        match ran {
            Ran::Failed => self.walk.job_failed(call, self.now()),
            Ran::Done => {
                let done = Done { rows, more: false };
                self.intents.insert(key, (truth, done));
                self.walk.job_done(call, done);
            }
            Ran::Partial => {
                let prefix = truth.iter().copied().take(truth.len() / 2).collect();
                let done = Done { rows, more: true };
                self.intents.insert(key, (prefix, done));
                self.walk.job_done(call, done);
            }
        }
    }

    fn batch(&mut self) -> Result<(), TestCaseError> {
        if self.batch.is_some() {
            prop_assert!(
                self.walk.next_batch().is_none(),
                "a second batch while one is out"
            );
            return Ok(());
        }
        let Some(batch) = self.walk.next_batch() else {
            return Ok(());
        };
        let Config { batch: limits, .. } = self.config;
        prop_assert!(batch.jobs.len() <= limits.max_jobs);
        prop_assert!(batch.jobs.len() == 1 || batch.rows <= limits.max_rows);
        prop_assert!(
            batch
                .reaches
                .is_none_or(|reaches| reaches > self.walk.durable())
        );
        self.batch = Some(batch);
        Ok(())
    }

    /// What the batch's transaction writes: the intents of its jobs and its position.
    fn write(&mut self, batch: &WriteBatch<u8>) -> Result<(), TestCaseError> {
        for job in &batch.jobs {
            let (rows, _) = &self.intents[&job.key];
            self.store
                .state
                .entry(job.key)
                .or_default()
                .extend(rows.iter().copied());
        }
        if let Some(reaches) = batch.reaches {
            prop_assert!(
                reaches >= self.store.position,
                "the stored position went backwards"
            );
            self.store.position = reaches;
        }
        Ok(())
    }

    fn commit(&mut self, how: Commit) -> Result<(), TestCaseError> {
        let Some(batch) = self.batch.take() else {
            return Ok(());
        };
        match how {
            Commit::Ok => {
                self.write(&batch)?;
                for job in &batch.jobs {
                    self.intents.remove(&job.key);
                }
                self.walk.settled(batch);
            }
            Commit::Fail if self.fault == Some(Fault::SettleBeforeCommit) => {
                self.walk.settled(batch);
            }
            Commit::Fail => self.walk.batch_failed(batch),
            Commit::LostReply => {
                self.write(&batch)?;
                self.walk.batch_failed(batch);
            }
            Commit::ThenCrash => {
                self.write(&batch)?;
                self.crash();
            }
        }
        Ok(())
    }

    fn persist(&mut self) -> Result<(), TestCaseError> {
        let position = if self.fault == Some(Fault::PersistIssued) {
            self.walk.issued()
        } else {
            self.walk.durable()
        };
        if position > self.store.position {
            self.store.position = position;
        }
        Ok(())
    }

    /// The laws that hold after every move.
    fn judge(&self) -> Result<(), TestCaseError> {
        prop_assert!(self.reads.len() <= 1, "more than one read out");
        prop_assert!(
            self.runs.len() <= self.config.max_jobs,
            "more jobs than max_jobs"
        );
        let keys: BTreeSet<u8> = self.runs.iter().map(|(_, key)| *key).collect();
        prop_assert_eq!(keys.len(), self.runs.len(), "two jobs of one key at once");
        prop_assert!(
            self.walk.awaiting.len() <= self.config.window,
            "past the window"
        );
        // the position never passes an item whose effect is not in committed state
        for (name, upto) in [
            ("stored", self.store.position),
            ("walk", self.walk.durable()),
        ] {
            for (pos, key) in self.keys.range(..=upto) {
                prop_assert!(
                    self.store
                        .state
                        .get(key)
                        .is_some_and(|rows| rows.contains(pos)),
                    "the {name} position {upto} passed item {pos} of key {key}, which no committed write holds"
                );
            }
        }
        Ok(())
    }

    fn step(&mut self, op: &Op) -> Result<(), TestCaseError> {
        match op {
            Op::Append(count, key) => {
                for (offset, pos) in self.src.append(*count).into_iter().enumerate() {
                    self.keys.insert(pos, key.wrapping_add(offset as u8) % 4);
                }
            }
            Op::Flush => self.flush()?,
            Op::Read(at, fail) => self.read(*at, *fail),
            Op::Run(at, ran) => self.run(*at, *ran),
            Op::Batch => self.batch()?,
            Op::Commit(how) => self.commit(*how)?,
            Op::Persist => self.persist()?,
            Op::Crash => self.crash(),
            Op::Tick(millis) => self.elapsed += Duration::from_millis(*millis),
        }
        self.judge()
    }

    /// Complete everything that is owed, in the order it was asked, until the walk says it is
    /// caught up; then judge the end state against the oracle.
    fn finish(&mut self) -> Result<(), TestCaseError> {
        for round in 0..2000 {
            self.elapsed += Duration::from_secs(3600);
            self.flush()?;
            let owed = !self.reads.is_empty() || !self.runs.is_empty() || self.batch.is_some();
            if !owed && self.walk.held.is_empty() {
                // nothing outstanding and nothing to ask: what the walk calls caught up is exactly
                // having reached the head
                self.persist()?;
                prop_assert_eq!(
                    self.walk.caught_up(),
                    self.walk.durable() >= self.src.head()
                );
                if self.walk.caught_up() {
                    break;
                }
            }
            while !self.reads.is_empty() {
                self.read(0, false);
            }
            while !self.runs.is_empty() {
                self.run(0, Ran::Done);
            }
            if self.batch.is_none() {
                self.batch()?;
            }
            self.commit(Commit::Ok)?;
            self.persist()?;
            self.judge()?;
            prop_assert!(round < 1999, "the walk did not converge");
        }
        prop_assert_eq!(
            self.store.position,
            self.src.head(),
            "the stored position is the head"
        );
        for key in 0..4u8 {
            prop_assert_eq!(
                self.store.state.get(&key).cloned().unwrap_or_default(),
                self.truth(key),
                "key {} does not hold exactly its items",
                key
            );
        }
        Ok(())
    }
}

fn run(case: &Case, plant: Option<Plant>, fault: Option<Fault>) -> Result<(), TestCaseError> {
    let mut world = World::new(case, plant, fault);
    for op in &case.ops {
        world.step(op)?;
    }
    world.finish()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// Against the serial oracle, over adversarial pages, any completion order, failures, partial
    /// jobs, lost replies and a crash anywhere: every item's effect lands, the position never
    /// passes an unwritten effect, it only moves forward across crashes, `caught_up` is exactly
    /// having reached the head, and the bounds hold.
    #[test]
    fn the_walk_converges_to_the_oracle_and_never_passes_an_unwritten_effect(case in case()) {
        run(&case, None, None)?;
    }
}

/// Run the generator with `plant` and report whether some case failed: the planted bug is seen.
fn is_caught(plant: Option<Plant>, fault: Option<Fault>) -> bool {
    let mut runner = TestRunner::new(RunnerConfig {
        cases: 600,
        failure_persistence: None,
        ..RunnerConfig::default()
    });
    runner
        .run(&case(), |case| run(&case, plant, fault))
        .is_err()
}

#[test]
fn a_position_that_passes_an_unsettled_slot_is_caught() {
    assert!(is_caught(Some(Plant::PassUnsettled), None));
}

#[test]
fn a_pending_hint_dropped_on_merge_is_caught() {
    assert!(is_caught(Some(Plant::DropMergedHint), None));
}

#[test]
fn a_batch_settled_before_its_commit_is_caught() {
    assert!(is_caught(None, Some(Fault::SettleBeforeCommit)));
}

#[test]
fn a_position_stored_ahead_of_the_settled_prefix_is_caught() {
    assert!(is_caught(None, Some(Fault::PersistIssued)));
}

/// The unplanted walk is not caught by the same runner: the harness itself is quiet.
#[test]
fn the_planted_runs_fail_for_the_plant_alone() {
    assert!(!is_caught(None, None));
}

proptest! {
    /// The fake obeys the contract it is the strict edge of, whatever it is seeded with.
    #[test]
    fn the_strict_fake_meets_the_source_contract(
        seed in any::<u64>(),
        appends in prop::collection::vec(1..6usize, 1..5),
    ) {
        let limits = [nz(1), nz(2), nz(3), nz(7)];
        contract::check(&mut StrictFake::new(seed), &appends, &limits);
    }
}

// ## Scenarios

fn at(offset_ms: u64) -> Instant {
    Instant::now() + Duration::from_millis(offset_ms)
}

fn flush(walk: &mut Walk<char>, now: Instant) -> Vec<Command<char>> {
    let mut out = Vec::new();
    walk.flush(now, &mut out);
    out
}

/// The commands a scenario's driver holds, unanswered.
#[derive(Default)]
struct Held {
    reads: Vec<(CallId, Pos)>,
    runs: Vec<(CallId, char, Pos, Pos)>,
}

impl Held {
    fn flush(&mut self, walk: &mut Walk<char>, now: Instant) {
        for command in flush(walk, now) {
            match command {
                Command::Read { call, after, .. } => self.reads.push((call, after)),
                Command::Run {
                    call,
                    key,
                    from,
                    through,
                } => self.runs.push((call, key, from, through)),
            }
        }
    }

    fn page(&mut self, walk: &mut Walk<char>, through: Pos, jobs: Vec<char>) {
        let (call, _) = self.reads.remove(0);
        walk.page(call, Page { through, jobs });
    }

    fn done(&mut self, walk: &mut Walk<char>, key: char, rows: usize) {
        let at = self
            .runs
            .iter()
            .position(|(_, held, _, _)| *held == key)
            .expect("a job of the key is out");
        let (call, ..) = self.runs.remove(at);
        walk.job_done(call, Done { rows, more: false });
    }
}

fn read_call(commands: &[Command<char>]) -> (CallId, Pos) {
    match commands {
        [Command::Read { call, after, .. }] => (*call, *after),
        other => panic!("one read expected, got {other:?}"),
    }
}

fn walk_of(start: Start) -> Walk<char> {
    Walk::new(start, config(10, 2, 2, (4, 100)))
}

/// A level-triggered consumer: no page is read, nothing is written, and a head that moves is a
/// comparison.
#[test]
fn a_walk_that_starts_at_the_head_reads_nothing_until_it_must() {
    let mut walk = walk_of(Start::Head);
    assert!(!walk.caught_up(), "the head is not known yet");
    walk.head(40);
    assert!(walk.caught_up());
    assert_eq!(walk.durable(), 40);
    assert!(flush(&mut walk, at(0)).is_empty(), "no page is read");
    walk.skip(55);
    assert_eq!((walk.durable(), walk.issued()), (55, 55));
    walk.head(60);
    assert!(!walk.caught_up());
    assert_eq!(read_call(&flush(&mut walk, at(0))).1, 55);
}

/// A page with no jobs is ready at once, but the position passes it only behind the slots
/// before it.
#[test]
fn an_empty_page_passes_only_behind_the_pages_before_it() {
    let mut walk = walk_of(Start::At(0));
    walk.head(30);
    let mut held = Held::default();
    held.flush(&mut walk, at(0));
    held.page(&mut walk, 10, vec!['a']);
    held.flush(&mut walk, at(0));
    assert_eq!(held.reads[0].1, 10);
    held.page(&mut walk, 20, vec![]);
    assert_eq!(walk.durable(), 0, "the page before it is not settled");
    held.done(&mut walk, 'a', 1);
    let batch = walk.next_batch().expect("a held job");
    assert_eq!(batch.reaches, Some(20), "the empty page rides behind it");
    walk.settled(batch);
    assert_eq!(walk.durable(), 20);
}

/// Hints for a key that is running or held merge into one pending job over their union, and that
/// job runs only after the first settled.
#[test]
fn hints_merge_and_a_key_runs_one_job_at_a_time() {
    let mut walk = Walk::new(Start::At(0), config(10, 4, 4, (4, 100)));
    walk.head(30);
    let mut calls = Vec::new();
    for through in [10, 20, 30] {
        let (call, _) = read_call(
            &flush(&mut walk, at(0))
                .into_iter()
                .filter(|c| matches!(c, Command::Read { .. }))
                .collect::<Vec<_>>(),
        );
        walk.page(
            call,
            Page {
                through,
                jobs: vec!['k'],
            },
        );
        calls.push(call);
    }
    // the first page started a job; the other two merged behind it
    let run = flush(&mut walk, at(0));
    assert!(run.is_empty(), "the later pages merged, nothing new runs");
    let first = walk
        .running
        .keys()
        .copied()
        .next()
        .expect("one running job");
    walk.job_done(
        first,
        Done {
            rows: 1,
            more: false,
        },
    );
    assert!(
        flush(&mut walk, at(0)).is_empty(),
        "held, not settled: the key waits for its write"
    );
    let batch = walk.next_batch().expect("held");
    assert_eq!(batch.reaches, Some(10));
    walk.settled(batch);
    let run = flush(&mut walk, at(0));
    let [Command::Run { from, through, .. }] = run.as_slice() else {
        panic!("the merged job: {run:?}");
    };
    assert_eq!(
        (*from, *through),
        (10, 30),
        "one job over the union of the two hints"
    );
}

/// A job owes more: its write lands, the range runs again, and nothing of it settles meanwhile.
#[test]
fn a_partial_job_runs_again_after_its_write_and_settles_only_when_complete() {
    let mut walk = walk_of(Start::At(0));
    walk.head(10);
    let (call, _) = read_call(&flush(&mut walk, at(0)));
    walk.page(
        call,
        Page {
            through: 10,
            jobs: vec!['a'],
        },
    );
    let commands = flush(&mut walk, at(0));
    let [Command::Run { call, .. }] = commands.as_slice() else {
        panic!("a job");
    };
    walk.job_done(
        *call,
        Done {
            rows: 3,
            more: true,
        },
    );
    let batch = walk.next_batch().expect("held");
    assert_eq!(batch.reaches, None, "owing more settles nothing");
    walk.settled(batch);
    assert_eq!(walk.durable(), 0);
    let commands = flush(&mut walk, at(0));
    let [
        Command::Run {
            call,
            from,
            through,
            ..
        },
    ] = commands.as_slice()
    else {
        panic!("the same range again");
    };
    assert_eq!((*from, *through), (0, 10));
    walk.job_done(
        *call,
        Done {
            rows: 1,
            more: false,
        },
    );
    let batch = walk.next_batch().expect("held");
    assert_eq!(batch.reaches, Some(10));
    walk.settled(batch);
    assert!(walk.caught_up());
}

/// Completed jobs held for the writer stop new jobs: the writer is the limit, not the compute.
#[test]
fn held_intents_beyond_twice_a_batch_stop_new_jobs() {
    let mut walk = Walk::new(Start::At(0), config(10, 4, 4, (4, 5)));
    walk.head(20);
    let mut held = Held::default();
    held.flush(&mut walk, at(0));
    held.page(&mut walk, 10, vec!['a', 'b', 'c']);
    held.flush(&mut walk, at(0));
    assert_eq!(held.runs.len(), 3);
    // each holds 6 rows: past twice the batch's 5 as soon as two are in
    held.done(&mut walk, 'a', 6);
    held.done(&mut walk, 'b', 6);
    held.page(&mut walk, 20, vec!['d']);
    let before = held.runs.len();
    held.flush(&mut walk, at(0));
    assert_eq!(
        held.runs.len(),
        before,
        "no job starts while 12 rows are held"
    );
    let batch = walk.next_batch().expect("held");
    assert_eq!(
        batch.jobs.len(),
        1,
        "a job's rows are not split: the first goes alone"
    );
    walk.settled(batch);
    // 6 rows are still held, within twice a batch: `d` may run
    held.flush(&mut walk, at(0));
    assert!(held.runs.iter().any(|(_, key, ..)| *key == 'd'));
}

/// A failed read is read again over the same range after a backoff that doubles.
#[test]
fn a_failed_read_retries_the_same_range_after_a_doubling_backoff() {
    let mut walk = walk_of(Start::At(5));
    walk.head(50);
    let (call, after) = read_call(&flush(&mut walk, at(0)));
    let start = Instant::now();
    walk.read_failed(call, start);
    assert!(
        flush(&mut walk, start).is_empty(),
        "waiting out the backoff"
    );
    assert_eq!(walk.next_due(), Some(start + Duration::from_millis(10)));
    let (call, again) = read_call(&flush(&mut walk, start + Duration::from_millis(10)));
    assert_eq!(again, after);
    walk.read_failed(call, start + Duration::from_millis(10));
    assert_eq!(walk.next_due(), Some(start + Duration::from_millis(30)));
}

/// Batches take the oldest slot first, so the position moves as early as it can.
#[test]
fn a_batch_takes_the_oldest_slot_first() {
    let mut walk = Walk::new(Start::At(0), config(10, 4, 4, (1, 100)));
    walk.head(20);
    let mut held = Held::default();
    held.flush(&mut walk, at(0));
    held.page(&mut walk, 10, vec!['z']);
    held.flush(&mut walk, at(0));
    held.page(&mut walk, 20, vec!['a']);
    held.flush(&mut walk, at(0));
    // `a` computes first, but its slot is the later one
    held.done(&mut walk, 'a', 1);
    held.done(&mut walk, 'z', 1);
    let batch = walk.next_batch().expect("held");
    assert_eq!(
        batch.jobs.iter().map(|job| job.key).collect::<Vec<_>>(),
        vec!['z']
    );
    assert_eq!(batch.reaches, Some(10));
}

#[test]
fn the_strict_fake_splits_pages_and_gaps_positions() {
    // the fake's strictness is what the laws lean on: it must actually vary
    let mut rng = StdRng::seed_from_u64(7);
    let mut seen_short_through = false;
    let mut seen_empty_page = false;
    for seed in 0..64u64 {
        let mut fake = StrictFake::new(seed ^ rng.random::<u64>());
        fake.append(6);
        let page = fake.read(0, nz(3));
        seen_short_through |= page.through < fake.head();
        seen_empty_page |= page.items.is_empty();
    }
    assert!(seen_short_through, "a page that ends below the head");
    assert!(seen_empty_page, "an empty page that only advances");
}
