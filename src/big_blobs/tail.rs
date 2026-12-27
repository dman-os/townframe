//! A durable tail of one of the hive's local part-store logs: the hint feeds blobs wakes on.
//!
//! The hive publishes two local-only logs a consumer follows: the heads of every document it
//! holds (`big_hive::heads`) and the access feed (`big_hive::access_feed`). Every entry of
//! either is a hint that something about an object moved; what a consumer does about it reads
//! current state, so a hint repeated or arriving late is harmless. A consumer therefore needs
//! only a position: [`Tail::next`] hands out the objects of the next page of the log and the
//! revision they are settled through, and the caller stores that revision **after** acting on
//! the page, so a crash repeats the page's hints instead of losing them.

use std::num::NonZeroUsize;

use big_automata::part_store::LogKey;
use big_automata::part_store::LogSelector;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_automata::rev::RevWatch;
use big_automata_rpc_core::ObjKey;
use big_hive::HivePartStore;
use sqlite_rs::Database;
use utils_rs::prelude::Res;

pub(crate) struct Tail {
    parts: HivePartStore<Database>,
    selector: LogSelector,
    watch: RevWatch,
    /// Where the next page starts: the revision the last one was settled through.
    after: u64,
    /// The newest revision seen committed.
    head: u64,
}

impl Tail {
    pub(crate) fn new(parts: HivePartStore<Database>, selector: LogSelector, after: u64) -> Self {
        Self {
            watch: RevSource::watch(&parts),
            parts,
            selector,
            after,
            head: after,
        }
    }

    /// The objects of the next page of the log and the revision it is settled through. Waits for
    /// a commit past the position when the log has nothing more.
    pub(crate) async fn next(&mut self) -> Res<(u64, Vec<ObjKey>)> {
        if self.after >= self.head {
            self.head = self.watch.wait_past(self.after).await;
        }
        let mut page = Page::default();
        self.parts
            .read(
                &self.selector,
                &Cursor::whole(self.after),
                self.head,
                Limits {
                    max_entries: NonZeroUsize::new(256).expect("positive page"),
                    max_bytes: None,
                },
                &mut page,
            )
            .await?;
        self.after = self.after.max(page.through.settled_rev());
        let objects = page
            .entries
            .into_iter()
            .map(|entry| {
                let LogKey::Member { obj, .. } = entry.key;
                obj
            })
            .collect();
        Ok((self.after, objects))
    }
}
