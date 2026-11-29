//! The cohort laws: keys of one source are walked by a live walk, and a key declared later
//! walks from 0 alone and joins the live walk where its position meets the walk's *issue*
//! position. Nothing is skipped on the way, and everything converges to one walk.
//!
//! The consumer here is the group-part worker in miniature: every page of a walk yields a job
//! for each key the walk carries, a job's range is recorded when it is computed, and a key's
//! position is stored when the batch that holds its job commits.

use super::*;

#[derive(Debug, Clone)]
enum Op {
    Append(usize),
    Declare,
    Read(usize),
    Run(usize),
    Join,
}

/// A walk and the keys it carries, with what the driver holds for it.
struct Carrier {
    walk: Walk<u8>,
    members: BTreeSet<u8>,
    reads: Vec<(CallId, Pos)>,
    runs: Vec<(CallId, u8, Pos, Pos)>,
}

impl Carrier {
    fn new(at: Pos, members: BTreeSet<u8>) -> Self {
        Self {
            walk: Walk::new(Start::At(at), config(2, 3, 3, (2, 10))),
            members,
            reads: Vec::new(),
            runs: Vec::new(),
        }
    }

    fn flush(&mut self, head: Pos) {
        self.walk.head(head);
        let mut commands = Vec::new();
        self.walk.flush(Instant::now(), &mut commands);
        for command in commands {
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
}

/// Which position a key must hold to join the live walk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinAt {
    Issued,
    /// Planted: the settled position, behind pages the live walk has already read.
    Durable,
}

struct Fleet {
    src: StrictFake,
    keys: BTreeMap<Pos, ()>,
    /// The live walk first.
    carriers: Vec<Carrier>,
    cohorts: Cohorts<u8>,
    /// Every job range computed for a key.
    covered: BTreeMap<u8, Vec<(Pos, Pos)>>,
    next_key: u8,
    join_at: JoinAt,
}

impl Fleet {
    fn new(seed: u64, join_at: JoinAt) -> Self {
        Self {
            src: StrictFake::new(seed),
            keys: BTreeMap::new(),
            carriers: vec![Carrier::new(0, BTreeSet::new())],
            cohorts: Cohorts::default(),
            covered: BTreeMap::new(),
            next_key: 0,
            join_at,
        }
    }

    fn step_read(&mut self, at: usize) {
        let at = at % self.carriers.len();
        let head = self.src.head();
        let carrier = &mut self.carriers[at];
        carrier.flush(head);
        if carrier.reads.is_empty() {
            return;
        }
        let (call, after) = carrier.reads.remove(0);
        let seen = self.src.read(after, nz(2));
        let jobs = if seen.items.is_empty() {
            Vec::new()
        } else {
            carrier.members.iter().copied().collect()
        };
        carrier.walk.page(
            call,
            Page {
                through: seen.through,
                jobs,
            },
        );
        self.sync(at);
    }

    /// A walk that passed pages with nothing to do for its keys moves their positions with it: a
    /// short page commits the head it saw.
    fn sync(&mut self, at: usize) {
        let carrier = &self.carriers[at];
        let durable = carrier.walk.durable();
        for key in &carrier.members {
            if self
                .cohorts
                .position(key)
                .is_some_and(|stored| stored < durable)
            {
                self.cohorts.settled(key, durable);
            }
        }
    }

    fn step_run(&mut self, at: usize) {
        let at = at % self.carriers.len();
        let head = self.src.head();
        let carrier = &mut self.carriers[at];
        carrier.flush(head);
        for (call, key, from, through) in std::mem::take(&mut carrier.runs) {
            self.covered.entry(key).or_default().push((from, through));
            carrier.walk.job_done(
                call,
                Done {
                    rows: 1,
                    more: false,
                },
            );
        }
        while let Some(batch) = carrier.walk.next_batch() {
            for job in &batch.jobs {
                self.cohorts.settled(&job.key, job.through);
            }
            carrier.walk.settled(batch);
        }
        self.sync(at);
    }

    /// A carrier whose keys all stand at the live walk's join position merges into it.
    fn join(&mut self) {
        let live = &self.carriers[0].walk;
        let at = match self.join_at {
            JoinAt::Issued => live.issued(),
            JoinAt::Durable => live.durable(),
        };
        let joinable: BTreeSet<u8> = self.cohorts.joinable(at).copied().collect();
        let mut index = 1;
        while index < self.carriers.len() {
            if self.carriers[index].members.is_subset(&joinable) {
                let joined = self.carriers.remove(index);
                self.carriers[0].members.extend(joined.members);
            } else {
                index += 1;
            }
        }
    }

    fn declare(&mut self) {
        let key = self.next_key;
        self.next_key += 1;
        self.cohorts.track(key, 0);
        self.covered.entry(key).or_default();
        self.carriers.push(Carrier::new(0, BTreeSet::from([key])));
    }

    fn step(&mut self, op: &Op) {
        match op {
            Op::Append(count) => {
                for pos in self.src.append(*count) {
                    self.keys.insert(pos, ());
                }
            }
            Op::Declare => {
                if self.next_key < 5 {
                    self.declare();
                }
            }
            Op::Read(at) => self.step_read(*at),
            Op::Run(at) => self.step_run(*at),
            Op::Join => self.join(),
        }
    }

    /// Stop appending and rotate fairly until every key has reached the head in one walk.
    fn converge(&mut self) -> Result<(), TestCaseError> {
        for round in 0..4000 {
            let head = self.src.head();
            let done = (0..self.next_key).all(|key| self.cohorts.caught_up(&key, head))
                && self.carriers.len() == 1;
            if done {
                break;
            }
            for at in 0..self.carriers.len() {
                self.step_read(at);
                self.step_run(at);
            }
            self.join();
            prop_assert!(round < 3999, "the keys did not converge to one walk");
        }
        let head = self.src.head();
        prop_assert_eq!(
            self.cohorts.groups().count(),
            usize::from(self.next_key > 0)
        );
        for key in 0..self.next_key {
            prop_assert_eq!(self.cohorts.position(&key), Some(head));
        }
        Ok(())
    }

    /// Every item is inside a job range of every key declared before it was walked past: the
    /// key's ranges cover `(0, head]` with no hole an item falls into.
    fn no_item_skipped(&self) -> Result<(), TestCaseError> {
        for key in 0..self.next_key {
            let ranges = &self.covered[&key];
            for item in self.keys.keys() {
                prop_assert!(
                    ranges
                        .iter()
                        .any(|(from, through)| from < item && item <= through),
                    "key {key} skipped item {item}: it ran over {ranges:?}"
                );
            }
        }
        Ok(())
    }
}

fn ops() -> impl Strategy<Value = (u64, Vec<Op>)> {
    let op = prop_oneof![
        3 => (1..4usize).prop_map(Op::Append),
        2 => Just(Op::Declare),
        6 => (0..4usize).prop_map(Op::Read),
        6 => (0..4usize).prop_map(Op::Run),
        3 => Just(Op::Join),
    ];
    (any::<u64>(), prop::collection::vec(op, 1..100))
}

fn drive(seed: u64, ops: &[Op], join_at: JoinAt) -> Result<(), TestCaseError> {
    let mut fleet = Fleet::new(seed, join_at);
    for op in ops {
        fleet.step(op);
    }
    fleet.converge()?;
    fleet.no_item_skipped()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// A key declared while the source grows joins the live walk at its issue position, skips no
    /// item on the way, and at quiescence every key is at the head in one cohort.
    #[test]
    fn a_new_key_joins_at_the_issue_position_skips_nothing_and_converges((seed, ops) in ops()) {
        drive(seed, &ops, JoinAt::Issued)?;
    }

    /// The index agrees with a plain map of key to position, through any tracking, untracking
    /// and settling: groups partition the keys by position, joinable names exactly those at the
    /// position asked, and settling onto another group's position loses nobody.
    #[test]
    fn cohorts_are_the_keys_grouped_by_position(
        moves in prop::collection::vec((0..6u8, 0..3u8, 0..40u64), 1..80)
    ) {
        let mut cohorts = Cohorts::default();
        let mut model: BTreeMap<u8, Pos> = BTreeMap::new();
        for (key, what, pos) in moves {
            match what {
                0 => {
                    cohorts.track(key, pos);
                    model.insert(key, pos);
                }
                1 => {
                    cohorts.untrack(&key);
                    model.remove(&key);
                }
                _ => {
                    if let Some(at) = model.get(&key).copied() {
                        let to = at.max(pos);
                        cohorts.settled(&key, to);
                        model.insert(key, to);
                    }
                }
            }
            let mut seen = BTreeMap::new();
            for (at, keys) in cohorts.groups() {
                prop_assert!(!keys.is_empty());
                for key in keys {
                    prop_assert!(seen.insert(*key, at).is_none(), "a key in two groups");
                }
            }
            prop_assert_eq!(&seen, &model);
            for pos in 0..40u64 {
                let at: BTreeSet<u8> = cohorts.joinable(pos).copied().collect();
                let expected: BTreeSet<u8> = model.iter().filter(|(_, p)| **p == pos).map(|(k, _)| *k).collect();
                prop_assert_eq!(at, expected);
            }
            for (key, at) in &model {
                prop_assert_eq!(cohorts.position(key), Some(*at));
                prop_assert!(cohorts.caught_up(key, *at) && !cohorts.caught_up(key, *at + 1));
            }
        }
    }
}

/// A key that joins at the live walk's durable position instead of its issue position misses
/// the pages read in between: some case skips an item.
#[test]
fn a_key_joining_at_the_durable_position_is_caught() {
    let mut runner = TestRunner::new(RunnerConfig {
        cases: 1500,
        failure_persistence: None,
        ..RunnerConfig::default()
    });
    let caught = runner
        .run(&ops(), |(seed, ops)| drive(seed, &ops, JoinAt::Durable))
        .is_err();
    assert!(caught);
}
