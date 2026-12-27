//! The read contract every revisioned source implements, and its one consumer.
//!
//! A source assigns one [`Rev`] per committed atomic batch, strictly increasing, and keeps only
//! the latest row per key (an overwrite moves the key to the overwriting rev; a delete is a kept
//! tombstone). It implements three verbs and nothing else ([`RevSource`]): `latest_rev`, a
//! stateless `read` of one bounded window into a caller-owned [`Page`], and `watch`, a handle on
//! the latest committed rev that the source moves from its commit path.
//!
//! Rows are ordered by `(rev, key)` and a read is positioned by a [`Cursor`] in that order, so a
//! page is hard-capped by its [`Limits`] and a revision bigger than a page spans several. A
//! consumer that needs a whole revision (to apply it atomically) buffers until a page's `through`
//! is past it ([`Cursor::is_past`]); one that applies row by row has nothing to do.
//!
//! Nobody writes a reader. [`RevStream`] is the single consumer: it replays up to the rev it
//! captured on its first read, then follows commits, handing out pages into a buffer the caller
//! reuses. Projections are built with [`RevSourceExt::map`] and [`RevSourceExt::filter_map`]
//! instead of hand-written plumbing.

use std::num::NonZeroUsize;
use std::sync::Arc;

pub use big_automata_rpc_core::Cursor;
use big_automata_rpc_core::Rev;
use tokio::sync::watch;
use utils_rs::default;
use utils_rs::expect_tags::ERROR_CHANNEL;
use utils_rs::expect_tags::ERROR_IMPOSSIBLE;
use utils_rs::prelude::Res;

/// The latest row of one key, written by the batch at `rev`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry<K, V> {
    pub key: K,
    pub rev: Rev,
    /// `None` is a kept tombstone: the key was deleted at `rev`.
    pub value: Option<V>,
}

/// One read's worth of entries. The caller owns it and reuses it across reads: a read clears
/// `entries` and fills them, so the vector's capacity is kept. Pages are deliberately not
/// `Clone`; hold on to the entries you need, not the page.
///
/// - `entries` are in `(rev, key)` order and within the read's [`Limits`]. A revision bigger than
///   a page spans several: its rows are in one page, or split between consecutive ones at a key.
/// - `through` is the read's progress: every key whose *current* row is after the read's `after`
///   cursor and at or before `through`, and matches the selector, is in this page or an earlier
///   one. Completeness is about the latest state per key, so a key overwritten while a stream is
///   replaying turns up later, at its new rev.
#[derive(Debug, PartialEq, Eq)]
pub struct Page<K, V> {
    pub entries: Vec<Entry<K, V>>,
    pub through: Cursor<K>,
}

impl<K, V> Default for Page<K, V> {
    fn default() -> Self {
        Self {
            entries: default(),
            through: Cursor::whole(0),
        }
    }
}

impl<K, V> Page<K, V> {
    /// The page's rows grouped by revision, each as the contiguous slice of its entries, oldest
    /// first. Entries are already grouped by rev, so this only finds the boundaries. The first and
    /// last group may be a part of their revision (see [`Page`]).
    pub fn revisions(&self) -> impl Iterator<Item = &[Entry<K, V>]> {
        self.entries.chunk_by(|left, right| left.rev == right.rev)
    }
}

/// Bounds on one read. A page never exceeds either: it holds as many rows as fit under both, in
/// `(rev, key)` order, and a revision that does not fit continues on the next page.
///
/// The one exception is irreducible: a row is never split, so a page's first row goes in even if
/// it alone costs more than `max_bytes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub max_entries: NonZeroUsize,
    /// What an entry costs is the source's to define (okv charges key plus value bytes).
    pub max_bytes: Option<NonZeroUsize>,
}

/// Fills a [`Page`] under [`Limits`]: a source offers the rows past the read's cursor in `(rev,
/// key)` order, then says how the rows ran out. A source reads one row more than the page can
/// hold, to know whether the page ends the window.
///
/// A row is never split, so a single row costing more than `max_bytes` is a page of its own: the
/// first row of a page always goes in, whatever it costs, which is what lets every read make
/// progress.
///
/// For each row: [`has_room`](Self::has_room), then [`push`](Self::push), or
/// [`cut`](Self::cut) with the row's rev when it does not fit. When the rows run out first,
/// [`finish`](Self::finish).
pub struct Filler<'a, K, V> {
    page: &'a mut Page<K, V>,
    limits: Limits,
    bytes: usize,
}

impl<'a, K: Clone, V> Filler<'a, K, V> {
    /// Start filling `page`, which is cleared.
    pub fn new(page: &'a mut Page<K, V>, limits: Limits) -> Self {
        page.entries.clear();
        Self {
            page,
            limits,
            bytes: 0,
        }
    }

    /// Whether a row costing `cost` may join the page. The first row always may.
    pub fn has_room(&self, cost: usize) -> bool {
        self.page.entries.is_empty()
            || (self.page.entries.len() < self.limits.max_entries.get()
                && self.bytes.saturating_add(cost)
                    <= self.limits.max_bytes.map_or(usize::MAX, NonZeroUsize::get))
    }

    /// Add a row that [`has_room`](Self::has_room) accepted.
    pub fn push(&mut self, entry: Entry<K, V>, cost: usize) {
        debug_assert!(self.has_room(cost), "a row pushed past the page's limits");
        self.bytes = self.bytes.saturating_add(cost);
        self.page.entries.push(entry);
    }

    /// The page is full and a row at `next_rev` is left: the page's `through` is its last row,
    /// or the end of that row's revision when the next row opens another.
    pub fn cut(self, next_rev: Rev) {
        let last = self.page.entries.last().expect(ERROR_IMPOSSIBLE);
        self.page.through = if last.rev == next_rev {
            Cursor::within(last.rev, last.key.clone())
        } else {
            Cursor::whole(last.rev)
        };
    }

    /// No row is left in the window: the page reaches `until`.
    pub fn finish(self, until: Rev) {
        self.page.through = Cursor::whole(until);
    }
}

/// A source of revisioned rows: the contract every store, table or projection implements.
///
/// It is inert. It holds no per-reader state, keeps no cursor, and never waits: replay
/// boundaries and live following belong to [`RevStream`]. An implementation only has to answer
/// three questions consistently with its commits:
///
/// - `latest_rev`: the rev of the last committed batch.
/// - `read`: one bounded window after a cursor, up to `until`, filled into the caller's page.
/// - `watch`: a [`RevWatch`] the source moves to each new rev from its commit path, after the
///   commit is visible to `read` and never for a batch that rolled back.
///
/// The futures it returns are `Send`, so a source drives on a multi-threaded runtime and in the
/// single-threaded web node alike (browser handles are wrapped with `SendWrapper` at the
/// adapter edge). Dispatch is static: a source is a generic parameter, never a trait object.
pub trait RevSource {
    type Key: Send + Sync;
    type Value: Send;
    /// Which keys a read is about. Sources pick their own shape.
    type Selector: Send + Sync;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send;

    /// Clear `page` and fill it with the current rows of the selected keys after the `after`
    /// cursor and with a rev at most `until`, in `(rev, key)` order, bounded by `limits` (see
    /// [`Page`] and [`Limits`] for the shape).
    ///
    /// `page.through` is `Cursor::whole(until)` when the page holds every matching row up to
    /// `until` (an empty page then reports progress over a window with nothing selected), and
    /// otherwise the cursor of the page's last entry: inside its revision, or the end of it when
    /// the next row opens another.
    ///
    /// The caller guarantees that `after` is before the end of `until` (`after.rev < until`, or
    /// `after.rev == until` inside it) and that `until` is a rev it saw committed (from
    /// `latest_rev` or the watch); a source may assert both.
    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send;

    fn watch(&self) -> RevWatch;
}

/// A handle on a source's latest committed rev.
///
/// The source keeps the sending half of a `tokio::sync::watch` channel and `send_replace`s each
/// rev from its commit path, so the value is never ahead of what `read` can see. The channel is
/// runtime agnostic (no timers, no executor), and because it carries the rev, a waiter that wakes
/// already knows how far to read without asking the source again.
#[derive(Debug, Clone)]
pub struct RevWatch {
    rx: watch::Receiver<Rev>,
}

impl RevWatch {
    pub fn new(rx: watch::Receiver<Rev>) -> Self {
        Self { rx }
    }

    pub fn latest(&self) -> Rev {
        *self.rx.borrow()
    }

    /// Wait until the source commits a rev past `after`, and return the latest one.
    ///
    /// The sender lives as long as the source, and a waiter holds the source, so a closed
    /// channel is a lifecycle bug and panics.
    pub async fn wait_past(&mut self, after: Rev) -> Rev {
        *self
            .rx
            .wait_for(|rev| *rev > after)
            .await
            .expect(ERROR_CHANNEL)
    }
}

/// The one consumer of a [`RevSource`]: replay, then follow.
///
/// On its first read it captures `snapshot_rev`, the source's latest rev, and reads
/// `(after, snapshot_rev]` page by page. Once a page's `through` reaches the snapshot it is
/// [`caught_up`](Self::caught_up) and every later page comes from commits made after it. Live
/// reads use the watch's rev as their bound and wait on the watch only when that rev is at most
/// the stream's progress, so a stream with work queued never waits.
///
/// Every page the stream returns advances `through`. A page may be empty: that is progress over
/// revisions the selector skipped, which walkers persist. The stream is not a
/// `futures::Stream`, so the caller's page is reused rather than a page allocated per item.
///
/// `next_into` is cancel safe: progress moves only when a read completes, so dropping the future
/// part way re-reads the same window next time.
pub struct RevStream<S: RevSource> {
    source: S,
    selector: S::Selector,
    /// Progress: everything selected at or before this has been handed out.
    after: Cursor<S::Key>,
    snapshot_rev: Option<Rev>,
    watch: RevWatch,
}

impl<S: RevSource> RevStream<S>
where
    S::Key: Clone + Ord,
{
    pub fn new(source: S, selector: S::Selector, after: Rev) -> Self {
        let watch = source.watch();
        Self {
            source,
            selector,
            after: Cursor::whole(after),
            snapshot_rev: None,
            watch,
        }
    }

    /// The rev the replay runs to, captured on the first read.
    pub fn snapshot_rev(&self) -> Option<Rev> {
        self.snapshot_rev
    }

    /// Whether the replay is done: every page from here on is live.
    pub fn caught_up(&self) -> bool {
        self.snapshot_rev
            .is_some_and(|snapshot_rev| self.after.is_past(snapshot_rev))
    }

    /// Fill `page` with the next window. Returns once the page advances `through`, waiting for
    /// a commit when the stream is caught up and nothing new is committed.
    pub async fn next_into(
        &mut self,
        page: &mut Page<S::Key, S::Value>,
        limits: Limits,
    ) -> Res<()> {
        let snapshot_rev = match self.snapshot_rev {
            Some(snapshot_rev) => snapshot_rev,
            None => {
                let snapshot_rev = self.source.latest_rev().await?;
                self.snapshot_rev = Some(snapshot_rev);
                snapshot_rev
            }
        };
        let until = if !self.after.is_past(snapshot_rev) {
            snapshot_rev
        } else if self.after.key.is_some() {
            // Inside a revision: the rest of it is committed, so there is nothing to wait for.
            self.watch.latest().max(self.after.rev)
        } else {
            let latest = self.watch.latest();
            if latest > self.after.rev {
                latest
            } else {
                self.watch.wait_past(self.after.rev).await
            }
        };
        self.source
            .read(&self.selector, &self.after, until, limits, page)
            .await?;
        assert!(
            page.through.cmp(&self.after).is_gt() && page.through.rev <= until,
            "source read after rev {after} until {until} reported through rev {through}",
            after = self.after.rev,
            through = page.through.rev,
        );
        self.after = page.through.clone();
        Ok(())
    }
}

/// Projections over a [`RevSource`] that keep its revs, selector and watch.
///
/// Each returns a named type, as `Iterator`'s adapters do, so a projection is `Send` and `Sync`
/// exactly when its source and closure are: an opaque return type would hide that.
pub trait RevSourceExt: RevSource + Sized {
    /// Turn each value into another. Tombstones stay tombstones.
    fn map<F>(self, map: F) -> RevMap<Self, F> {
        RevMap(Projection::new(self, map))
    }

    /// Turn each value into another, or into a tombstone with `None`.
    ///
    /// A value the closure refuses becomes a tombstone for its key at its rev rather than
    /// disappearing: the closure may look at the value, so a key can be kept at one rev and
    /// refused at a later one, and a consumer folding pages into a view must hear about the
    /// later rev to forget the earlier value. Tombstones stay tombstones, and a consumer treats
    /// one for a key it never kept as a no-op. Pages keep their size; to drop entries, filter on
    /// the key with [`filter_keys`](Self::filter_keys).
    fn filter_map<F>(self, filter_map: F) -> RevFilterMap<Self, F> {
        RevFilterMap(Projection::new(self, filter_map))
    }

    /// Keep only the entries of keys `keep` accepts, tombstones included; the rest are dropped
    /// from the page, which still reports its progress.
    ///
    /// Dropping is safe here, unlike in `filter_map`, because the verdict depends on the key
    /// alone: a key is kept at every rev or at none, so no consumer ever holds a row that a
    /// dropped entry should have replaced.
    fn filter_keys<F>(self, keep: F) -> RevFilterKeys<Self, F> {
        RevFilterKeys(Projection::new(self, keep))
    }
}

impl<S: RevSource> RevSourceExt for S {}

/// [`RevSourceExt::map`].
pub struct RevMap<S, F>(Projection<S, F>);
/// [`RevSourceExt::filter_map`].
pub struct RevFilterMap<S, F>(Projection<S, F>);
/// [`RevSourceExt::filter_keys`].
pub struct RevFilterKeys<S, F>(Projection<S, F>);

/// What every combinator shares: the inner source, the user's closure, and a scratch page.
///
/// A read fills the scratch page from the inner source and projects it into the caller's page
/// entry by entry. The scratch page is parked in `scratch` between reads so its capacity is
/// reused; the lock is held only to take or return it, never across the inner read, so
/// concurrent reads each work on their own page (a second one in flight allocates its own).
/// The scratch is type-erased so the projection's type need not name the inner key and value.
struct Projection<S, F> {
    source: S,
    project: F,
    scratch: surelock::mutex::Mutex<Option<Box<dyn std::any::Any + Send>>>,
}

impl<S, F> Projection<S, F> {
    fn new(source: S, project: F) -> Self {
        Self {
            source,
            project,
            scratch: surelock::mutex::Mutex::new(None),
        }
    }

    /// Read the inner window into the scratch page and project it into `page` with `step`.
    async fn read<W>(
        &self,
        selector: &S::Selector,
        after: &Cursor<S::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<S::Key, W>,
        step: impl FnMut(Entry<S::Key, S::Value>) -> Option<Entry<S::Key, W>>,
    ) -> Res<()>
    where
        S: RevSource,
        S::Key: Send + 'static,
        S::Value: Send + 'static,
    {
        let mut scratch = surelock::key::lock_scope(|key| {
            let (mut slot, _key) = key.lock(&self.scratch);
            slot.take()
        })
        .map_or_else(Page::default, |scratch| {
            *scratch
                .downcast::<Page<S::Key, S::Value>>()
                .expect(ERROR_IMPOSSIBLE)
        });
        self.source
            .read(selector, after, until, limits, &mut scratch)
            .await?;
        page.entries.clear();
        page.through = std::mem::take(&mut scratch.through);
        page.entries
            .extend(scratch.entries.drain(..).filter_map(step));
        surelock::key::lock_scope(|key| {
            let (mut slot, _key) = key.lock(&self.scratch);
            *slot = Some(Box::new(scratch));
        });
        Ok(())
    }
}

impl<S, F, W> RevSource for RevMap<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    W: Send,
    F: Fn(&S::Key, S::Value) -> W + Sync,
{
    type Key = S::Key;
    type Value = W;
    type Selector = S::Selector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        self.0.source.latest_rev()
    }

    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send {
        self.0.read(
            selector,
            after,
            until,
            limits,
            page,
            |Entry { key, rev, value }| {
                let value = value.map(|value| (self.0.project)(&key, value));
                Some(Entry { key, rev, value })
            },
        )
    }

    fn watch(&self) -> RevWatch {
        self.0.source.watch()
    }
}

impl<S, F, W> RevSource for RevFilterMap<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    W: Send,
    F: Fn(&S::Key, S::Value) -> Option<W> + Sync,
{
    type Key = S::Key;
    type Value = W;
    type Selector = S::Selector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        self.0.source.latest_rev()
    }

    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send {
        self.0.read(
            selector,
            after,
            until,
            limits,
            page,
            |Entry { key, rev, value }| {
                let value = value.and_then(|value| (self.0.project)(&key, value));
                Some(Entry { key, rev, value })
            },
        )
    }

    fn watch(&self) -> RevWatch {
        self.0.source.watch()
    }
}

impl<S, F> RevSource for RevFilterKeys<S, F>
where
    S: RevSource + Sync,
    S::Key: 'static,
    S::Value: 'static,
    F: Fn(&S::Key) -> bool + Sync,
{
    type Key = S::Key;
    type Value = S::Value;
    type Selector = S::Selector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        self.0.source.latest_rev()
    }

    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send {
        self.0.read(selector, after, until, limits, page, |entry| {
            (self.0.project)(&entry.key).then_some(entry)
        })
    }

    fn watch(&self) -> RevWatch {
        self.0.source.watch()
    }
}

/// A shared source is a source.
impl<S: RevSource + Sync> RevSource for Arc<S> {
    type Key = S::Key;
    type Value = S::Value;
    type Selector = S::Selector;

    fn latest_rev(&self) -> impl Future<Output = Res<Rev>> + Send {
        (**self).latest_rev()
    }

    fn read(
        &self,
        selector: &Self::Selector,
        after: &Cursor<Self::Key>,
        until: Rev,
        limits: Limits,
        page: &mut Page<Self::Key, Self::Value>,
    ) -> impl Future<Output = Res<()>> + Send {
        (**self).read(selector, after, until, limits, page)
    }

    fn watch(&self) -> RevWatch {
        (**self).watch()
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod laws;

#[cfg(test)]
mod tests;
