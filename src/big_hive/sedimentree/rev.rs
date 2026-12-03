//! The hive's trees as a [`RevSource`]: key = tree id, one entry per tree at the `rev` of its
//! latest change, value `()` for a tree that exists and a tombstone for one that was deleted.
//!
//! A `rev` is one [`Batch`](super::Batch), the trees of a batch share it, and
//! `sedimentree_trees` keeps exactly one row per tree at its latest `rev`, so the table is
//! already the shape the contract asks for and a read is one indexed range scan. Consumers use
//! [`RevStream`](big_automata::rev::RevStream); nothing here is a reader.
//!
//! `watch` moves from [`SedimentreeStore::committed`], so it only moves for this process's
//! commits. A reader in another process (or a stream over a batch nobody reported) learns of
//! changes by re-reading `latest_rev`, on a timer of the embedder's choosing: the crate owns no
//! timers, to stay buildable for the browser.

use big_automata::rev::Cursor;
use big_automata::rev::Entry;
use big_automata::rev::Filler;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::RevWatch;
use big_automata_rpc_core::Rev;
use sedimentree_core::depth::DepthMetric;
use sedimentree_core::id::SedimentreeId;
use sqlite_rs::SqliteDb;
use utils_rs::prelude::Res;

use super::SedimentreeStore;
use super::write::rev_from_sql;
use crate::sqlite::queries;
use crate::sqlite::queries::ChangesWindowRow;

/// What an entry costs against [`Limits::max_bytes`]: its key.
const ENTRY_BYTES: usize = 32;

fn entry_of(row: ChangesWindowRow) -> Entry<SedimentreeId, ()> {
    Entry {
        key: SedimentreeId::new(
            row.tree_id
                .try_into()
                .expect("a tree id is 32 bytes (CHECK)"),
        ),
        rev: rev_from_sql(row.rev),
        value: row.live.then_some(()),
    }
}

impl<D: SqliteDb, M: DepthMetric + Send + Sync + 'static> RevSource for SedimentreeStore<D, M> {
    type Key = SedimentreeId;
    type Value = ();
    /// Every tree: there is nothing to select by.
    type Selector = ();

    async fn latest_rev(&self) -> Res<Rev> {
        let tx = self.db.begin_read().await?;
        let rev = queries::latest_rev(&tx).await;
        D::end_read(tx).await?;
        Ok(rev_from_sql(rev?))
    }

    async fn read(
        &self,
        (): &(),
        after: &Cursor<SedimentreeId>,
        until: Rev,
        limits: Limits,
        page: &mut Page<SedimentreeId, ()>,
    ) -> Res<()> {
        assert!(
            after.rev < until || (after.rev == until && after.key.is_some()),
            "empty read window after {after:?} until {until}"
        );
        let (after_rev, until_sql) = (
            i64::try_from(after.rev).expect("a rev fits i64"),
            i64::try_from(until).expect("a rev fits i64"),
        );
        // One row past the page's entries tells where it stops.
        let limit =
            i64::try_from(limits.max_entries.get()).map_or(i64::MAX, |n| n.saturating_add(1));
        let tx = self.db.begin_read().await?;
        let read = async {
            let fetched: Vec<_> = match &after.key {
                None => queries::changes_window(&tx, after_rev, until_sql, limit)
                    .await?
                    .into_iter()
                    .map(entry_of)
                    .collect(),
                Some(tree) => queries::changes_window_within(
                    &tx,
                    after_rev,
                    tree.as_bytes().to_vec(),
                    until_sql,
                    limit,
                )
                .await?
                .into_iter()
                .map(|row| {
                    entry_of(ChangesWindowRow {
                        tree_id: row.tree_id,
                        rev: row.rev,
                        live: row.live,
                    })
                })
                .collect(),
            };
            let mut fill = Filler::new(page, limits);
            for entry in fetched {
                if !fill.has_room(ENTRY_BYTES) {
                    fill.cut(entry.rev);
                    return Ok::<_, sqlite_rs::SqlError>(());
                }
                fill.push(entry, ENTRY_BYTES);
            }
            fill.finish(until);
            Ok(())
        }
        .await;
        D::end_read(tx).await?;
        Ok(read?)
    }

    fn watch(&self) -> RevWatch {
        RevWatch::new(self.shared.committed.subscribe())
    }
}
