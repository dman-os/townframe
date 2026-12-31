//! Follows the hive's access feed for the documents some drawer lists.
//!
//! What a reader of a drawer sees is the listing cut to what it may read, so a grant or a revocation
//! changes the answer without any entry moving. The feed names every subject whose readers changed;
//! the listed ones are recorded as listing moves, in the transaction that advances the position.
//!
//! The hive commits an entry of the feed with the grant it describes, so a reader that is told of a
//! move already sees the new standing.

use std::collections::BTreeSet;
use std::convert::Infallible;
use std::num::NonZeroUsize;
use std::sync::Arc;

use big_automata::part_store::LogKey;
use big_automata::rev::Cursor;
use big_automata::rev::Limits;
use big_automata::rev::Page;
use big_automata::rev::RevSource;
use big_cabinet_core::DocId;
use big_hive::access_feed::access_selector;
use big_hive::access_feed::access_subject;
use keyhive_core::principal::document::id::DocumentId;
use utils_rs::prelude::Res;

use super::DatumSetStore;
use super::queries;
use crate::hive::Hive;

const PAGE: NonZeroUsize = NonZeroUsize::new(256).expect("a positive page");

/// Runs until the store fails. The first run starts at the feed's head, because nobody has been told
/// of anything yet, and stores it at once: a change the node misses before it reads the feed again is
/// then still after the position it resumes from.
pub(super) async fn follow(store: &DatumSetStore, hive: &Arc<Hive>) -> Res<Infallible> {
    let parts = hive.access_part_store();
    let mut moved = RevSource::watch(&parts);
    let mut position = match queries::access_position(&store.sql).await? {
        Some(position) => u64::try_from(position).expect("a stored position is not negative"),
        None => {
            let head = parts.latest_rev().await?;
            store.access_moved(BTreeSet::new(), head).await?;
            head
        }
    };
    let selector = access_selector();
    let mut page = Page::default();
    loop {
        let head = parts.latest_rev().await?;
        let mut cursor = Cursor::whole(position);
        while cursor.settled_rev() < head {
            let limits = Limits {
                max_entries: PAGE,
                max_bytes: None,
            };
            parts
                .read(&selector, &cursor, head, limits, &mut page)
                .await?;
            let subjects = page
                .entries
                .drain(..)
                .map(|entry| {
                    let LogKey::Member { obj, .. } = entry.key;
                    let subject = access_subject(&obj).expect("the feed lists only subjects");
                    crate::hive::doc_id(DocumentId::from(subject))
                })
                .collect();
            cursor = page.through.clone();
            store.access_moved(subjects, cursor.settled_rev()).await?;
        }
        position = head;
        moved.wait_past(head).await;
    }
}

impl DatumSetStore {
    async fn access_moved(&self, subjects: BTreeSet<DocId>, through: u64) -> Res<()> {
        let tx = self.sql.begin_write().await?;
        let listed: Vec<DocId> = queries::rostered_among(&tx, serde_json::to_string(&subjects)?)
            .await?
            .into_iter()
            .map(|id| Ok(id.parse()?))
            .collect::<Res<_>>()?;
        self.listing_moved(&tx, listed.iter().cloned()).await?;
        queries::put_access_position(
            &tx,
            i64::try_from(through).expect("a revision fits a stored position"),
        )
        .await?;
        tx.commit().await?;
        self.listing_committed(listed);
        Ok(())
    }
}
