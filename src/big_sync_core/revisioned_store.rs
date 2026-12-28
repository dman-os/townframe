//! Inert source boundary for ordered, replayable revisions.
//!
//! A store owns revision assignment and replay-boundary capture. A reader
//! yields complete atomic revisions, including revisions whose projection has
//! no entries, then emits one replay-complete marker before following later
//! revisions. The contract contains no acknowledgements, persistence policy,
//! tasks, or consumer execution.
//!
//! Revisions are strictly increasing: a store must never emit a revision at
//! or below one already emitted for the same reader. The concurrent walker
//! treats such a revision as a replay of an already-acked cursor and silently
//! drops it, so a non-monotonic source loses data without an error — the
//! source owns this invariant.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use async_trait::async_trait;

use crate::keyed_frontier::FrontierEntry;
use crate::keyed_frontier::FrontierRead;
use crate::keyed_frontier::FrontierRevision;
use crate::keyed_frontier::KeyedFrontierError;
use crate::keyed_frontier::KeyedFrontierReader;

/// One reader result. `Entries` is one complete atomic revision; its entries
/// may be empty when a projection advances progress without typed output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevisionRead<R, E> {
    Entries { revision: R, entries: Vec<E> },
    ReplayComplete { through: R },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevisionReadLimits {
    pub max_entries: NonZeroUsize,
}

impl Default for RevisionReadLimits {
    fn default() -> Self {
        Self {
            max_entries: NonZeroUsize::new(256).expect("literal is non-zero"),
        }
    }
}

/// Stateful session opened against a revisioned store.
#[async_trait]
pub trait RevisionedStoreReader<R, E, Error>: Send
where
    R: Send + Sync,
    E: Send + Sync,
    Error: Send + Sync,
{
    /// Returns atomic revisions, exactly one replay boundary, then live
    /// revisions. A live reader may wait inside this call for new work.
    async fn next(&mut self, limits: RevisionReadLimits) -> Result<RevisionRead<R, E>, Error>;
}

/// Inert source contract for a replayable revision stream.
#[async_trait]
pub trait RevisionedStore: Send + Sync {
    type Revision: Ord + Clone + Send + Sync + 'static;
    type Entry: Send + Sync + 'static;
    type Selector: Send + Sync + 'static;
    type Error: Send + Sync + 'static;
    type Reader<'a>: RevisionedStoreReader<Self::Revision, Self::Entry, Self::Error> + 'a
    where
        Self: 'a;

    /// Return the source's current global revision without opening a reader.
    async fn latest_revision(&self) -> Result<Self::Revision, Self::Error>;

    /// Opens a stateful reader and captures its replay boundary once.
    async fn open<'a>(
        &'a self,
        selector: Self::Selector,
        after: Self::Revision,
    ) -> Result<Self::Reader<'a>, Self::Error>;
}

/// Adapts a keyed-frontier reader to the source-level revision contract.
pub struct KeyedFrontierRevisionReader<'a, K, V> {
    inner: Box<dyn KeyedFrontierReader<K, V> + 'a>,
    pending: std::collections::VecDeque<RevisionRead<FrontierRevision, FrontierEntry<K, V>>>,
    pending_progress: Option<FrontierRevision>,
    replay_complete_seen: bool,
}

impl<'a, K, V> KeyedFrontierRevisionReader<'a, K, V> {
    pub fn new(inner: Box<dyn KeyedFrontierReader<K, V> + 'a>) -> Self {
        Self {
            inner,
            pending: Default::default(),
            pending_progress: None,
            replay_complete_seen: false,
        }
    }
}

#[async_trait]
impl<K, V> RevisionedStoreReader<FrontierRevision, FrontierEntry<K, V>, KeyedFrontierError>
    for KeyedFrontierRevisionReader<'_, K, V>
where
    K: Send + Sync,
    V: Send + Sync,
{
    async fn next(
        &mut self,
        limits: RevisionReadLimits,
    ) -> Result<RevisionRead<FrontierRevision, FrontierEntry<K, V>>, KeyedFrontierError> {
        if let Some(read) = self.pending.pop_front() {
            return Ok(read);
        }
        if let Some(revision) = self.pending_progress.take() {
            return Ok(RevisionRead::Entries {
                revision,
                entries: Vec::new(),
            });
        }
        match self
            .inner
            .next(crate::keyed_frontier::FrontierReadLimits {
                max_entries: limits.max_entries,
            })
            .await?
        {
            FrontierRead::Entries { entries, through } if entries.is_empty() => {
                Ok(RevisionRead::Entries {
                    revision: through,
                    entries: Vec::new(),
                })
            }
            FrontierRead::Entries { entries, through } => {
                let mut grouped = BTreeMap::<FrontierRevision, Vec<_>>::new();
                for entry in entries {
                    grouped.entry(entry.revision).or_default().push(entry);
                }
                let last = grouped
                    .keys()
                    .next_back()
                    .copied()
                    .expect("entries non-empty");
                self.pending.extend(
                    grouped
                        .into_iter()
                        .map(|(revision, entries)| RevisionRead::Entries { revision, entries }),
                );
                if through > last {
                    self.pending_progress = Some(through);
                }
                Ok(self.pending.pop_front().expect("grouped entries non-empty"))
            }
            FrontierRead::ReplayComplete { through } => {
                if self.replay_complete_seen {
                    return Err(KeyedFrontierError::Backend(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "keyed frontier emitted ReplayComplete twice",
                    ))));
                }
                self.replay_complete_seen = true;
                Ok(RevisionRead::ReplayComplete { through })
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod contract;

#[cfg(test)]
#[path = "revisioned_store_tests.rs"]
mod tests;
