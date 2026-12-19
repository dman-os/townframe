//! What a source owes a [`Walk`](super::Walk), as a suite that runs against every source, and
//! the strict fake the machine's laws run against.
//!
//! A fake that is more lenient than the real source in some direction hides the bug that the
//! real source has. So the same [`check`] runs against the fake and against each real source (the
//! Keyline certificate sequence, the part store's rev stream over the arrivals part), and the
//! fake is built to be less forgiving than any of them: it splits pages anywhere the contract
//! allows, answers a short page with a `through` below the head, serves empty pages that only
//! advance, and skips positions.
//!
//! # The contract
//!
//! A read of `(after, limit)` answers `items` (positions), `through` and `head`:
//!
//! 1. `items` are strictly increasing, all past `after`, at most `limit` of them;
//! 2. `after < through <= head`: a read always makes progress, and never claims what the source
//!    did not have when it was read;
//! 3. `items` are exactly the source's items in `(after, through]`: none is skipped inside the
//!    range, none beyond it is reported (it will be, by a later read);
//! 4. `head` is no smaller than any position the source assigned, and never decreases;
//! 5. a read repeated with nothing appended agrees with the first on the range both cover,
//!    whatever `through` it picks (a page re-served after a failure may split elsewhere);
//! 6. reading on from each `through` reaches `head` in a bounded number of reads.
//!
//! Positions have gaps: a position is stamped, not counted.

use std::num::NonZeroUsize;

use rand::Rng;
use rand::SeedableRng;
use rand::rngs::StdRng;

use super::Pos;

/// What one read of a source answered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observed {
    pub items: Vec<Pos>,
    pub through: Pos,
    pub head: Pos,
}

/// A source under test: something the suite can append to and read.
pub trait Source {
    /// Append `count` items; they take increasing positions past every earlier one, which the
    /// source picks (with any gaps), and are returned.
    fn append(&mut self, count: usize) -> Vec<Pos>;
    /// The source's head now: no smaller than any position assigned. A read is asked only below
    /// it.
    fn head(&mut self) -> Pos;
    fn read(&mut self, after: Pos, limit: NonZeroUsize) -> Observed;
}

/// Run the contract against `source`: `rounds` of appends of the given sizes, each followed by
/// reads from several starting positions with several limits. Panics on the first breach, which
/// is how a `#[test]` fails.
pub fn check(source: &mut impl Source, appends: &[usize], limits: &[NonZeroUsize]) {
    let mut truth: Vec<Pos> = Vec::new();
    let mut last_head = 0;
    for &count in appends {
        truth.extend(source.append(count));
        assert!(
            truth.windows(2).all(|pair| pair[0] < pair[1]),
            "the source assigned a position that is not past every earlier one"
        );
        // a read is asked only where there is something to learn: past the cursor and below the
        // head (a source at its head has no `through` to answer)
        let head = source.head();
        let starts = [0]
            .into_iter()
            .chain(truth.iter().copied().step_by(3))
            .chain(truth.last().copied())
            .filter(|after| *after < head);
        for after in starts {
            for &limit in limits {
                let first = source.read(after, limit);
                judge(&first, after, limit, &truth);
                assert!(first.head >= last_head, "the head went backwards");
                last_head = first.head;
                // repeated with nothing appended: the range both cover agrees
                let again = source.read(after, limit);
                judge(&again, after, limit, &truth);
                let covered = first.through.min(again.through);
                let in_range = |observed: &Observed| {
                    observed
                        .items
                        .iter()
                        .copied()
                        .filter(|item| *item <= covered)
                        .collect::<Vec<_>>()
                };
                assert_eq!(
                    in_range(&first),
                    in_range(&again),
                    "a repeated read disagrees on the range both cover"
                );
                reaches_head(source, after, limit, &truth);
            }
        }
    }
}

/// Contract rules 1 to 4 for one read.
fn judge(read: &Observed, after: Pos, limit: NonZeroUsize, truth: &[Pos]) {
    assert!(read.items.len() <= limit.get(), "a page past its limit");
    assert!(
        read.items.windows(2).all(|pair| pair[0] < pair[1]),
        "items out of order"
    );
    assert!(
        read.items.iter().all(|item| *item > after),
        "an item at or before the cursor"
    );
    assert!(read.through > after, "a read that makes no progress");
    assert!(
        read.through <= read.head,
        "through {} claims past the head {}",
        read.through,
        read.head
    );
    let expected: Vec<Pos> = truth
        .iter()
        .copied()
        .filter(|item| *item > after && *item <= read.through)
        .collect();
    assert_eq!(
        read.items, expected,
        "a page is not exactly the source's items in (after, through]"
    );
    assert!(
        truth.last().is_none_or(|last| read.head >= *last),
        "a head below an assigned position"
    );
}

/// Contract rule 6: reading on from each `through` reaches the head, and collects every item.
fn reaches_head(source: &mut impl Source, from: Pos, limit: NonZeroUsize, truth: &[Pos]) {
    let mut cursor = from;
    let mut seen = Vec::new();
    // every read moves past an item or to a larger `through`: positions bound the reads
    let bound = truth.last().copied().unwrap_or(0) + truth.len() as u64 + 2;
    for _ in 0..=bound {
        let read = source.read(cursor, limit);
        judge(&read, cursor, limit, truth);
        seen.extend(read.items);
        cursor = read.through;
        if cursor >= read.head {
            let expected: Vec<Pos> = truth.iter().copied().filter(|item| *item > from).collect();
            assert_eq!(seen, expected, "reading on did not collect every item");
            return;
        }
    }
    panic!("reading on from {from} did not reach the head in {bound} reads");
}

/// The strictest source the contract allows, seeded: every read picks a different legal page.
pub struct StrictFake {
    rng: StdRng,
    items: Vec<Pos>,
    head: Pos,
    /// How a page may end: `through` is drawn anywhere in its legal range, with this chance of
    /// taking the most generous end (the head, for a page that reaches it).
    generous: f64,
}

impl StrictFake {
    pub fn new(seed: u64) -> Self {
        Self {
            rng: StdRng::seed_from_u64(seed),
            items: Vec::new(),
            head: 0,
            generous: 0.25,
        }
    }

    /// The items stamped so far.
    pub fn items(&self) -> &[Pos] {
        &self.items
    }

    pub fn head(&self) -> Pos {
        self.head
    }

    /// Stamp an item at a position past the head (leaving a gap, or not).
    pub fn push(&mut self) -> Pos {
        let at = self.head + self.rng.random_range(1..=3);
        self.items.push(at);
        self.head = at;
        at
    }

    /// Move the head past the last item without stamping one: a position the source offered and
    /// never used.
    pub fn waste(&mut self) {
        self.head += self.rng.random_range(1..=2);
    }
}

impl Source for StrictFake {
    fn append(&mut self, count: usize) -> Vec<Pos> {
        (0..count)
            .map(|_| {
                if self.rng.random_bool(0.2) {
                    self.waste();
                }
                self.push()
            })
            .collect()
    }

    fn head(&mut self) -> Pos {
        self.head
    }

    fn read(&mut self, after: Pos, limit: NonZeroUsize) -> Observed {
        let head = self.head;
        assert!(after < head, "a read at or past the head has no `through`");
        let remaining: Vec<Pos> = self
            .items
            .iter()
            .copied()
            .filter(|at| *at > after)
            .collect();
        // how many items this page reports: the contract needs progress, so none only when
        // there is room to advance `through` past `after` before the next item
        let room_before_next = remaining.first().is_none_or(|first| *first > after + 1);
        let most = remaining.len().min(limit.get());
        let least = usize::from(!room_before_next);
        let take = self.rng.random_range(least..=most);
        let items: Vec<Pos> = remaining[..take].to_vec();
        // `through` ends at the last item at the earliest, and before the next unreported item
        let floor = items.last().copied().unwrap_or(after + 1);
        let ceiling = match remaining.get(take) {
            Some(next) => next - 1,
            None => head,
        };
        let through = if ceiling > floor && !self.rng.random_bool(self.generous) {
            self.rng.random_range(floor..=ceiling)
        } else {
            ceiling
        };
        debug_assert!(through > after && through <= head && through >= floor);
        Observed {
            items,
            through,
            head,
        }
    }
}
