//! What each drawer lists, read from the rosters it selected.
//!
//! A document is in a drawer when one of the drawer's active roster documents states that it is
//! listed and none states that it was removed. That says nothing of access: a reader that needs the
//! document's content asks the hive for its standing as well.
//!
//! A change of either is recorded in the frontier under [`LISTING_TAG`], in the transaction that
//! commits it, so that whoever polls a drawer re-reads the documents that moved. Those who keep
//! something per document take the same changes from [`DatumSetStore::subscribe_moves`].

use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::drawer::DrawerDocEntry;
use big_cabinet_core::drawer::node::DrawerId;
use sqlite_rs::Sql;
use sqlite_rs::SqlError;
use sqlite_rs::Tx;
use tokio::sync::broadcast;
use tokio::sync::watch;
use utils_rs::prelude::Res;

use super::DatumMembership;
use super::DatumRoute;
use super::DatumSetStore;
use super::LISTING_MOVED;
use super::queries;

/// How many batches a receiver of [`DatumSetStore::subscribe_moves`] may fall behind before it is
/// told to read everything again.
const MOVES_BACKLOG: usize = 256;

#[derive(Clone)]
pub(super) struct Signals {
    changes: Arc<watch::Sender<u64>>,
    moves: broadcast::Sender<Arc<[DocId]>>,
}

impl Default for Signals {
    fn default() -> Self {
        Self {
            changes: Arc::new(watch::channel(0).0),
            moves: broadcast::channel(MOVES_BACKLOG).0,
        }
    }
}

/// What a commit moved in the listing of some drawer.
#[derive(Default)]
pub(super) struct Moved {
    docs: Vec<DocId>,
    /// A child drawer's entry moved. Only [`DatumSetStore::entries_after`] tells of those: search
    /// follows documents.
    children: bool,
}

/// An item whose place in a drawer changed.
pub(crate) struct EntryChange {
    pub key: DatumKey,
    /// The cursor that is past this change.
    pub position: u64,
    /// It is what was asked for now: listed, or removed.
    pub present: bool,
    /// The device public key that signed the listing entry, if known.
    pub added_by: Option<String>,
}

fn docs(ids: Vec<String>) -> Res<BTreeSet<DocId>> {
    ids.into_iter().map(|id| Ok(id.parse()?)).collect()
}

impl DatumSetStore {
    /// Every document `drawer` lists now.
    pub async fn listed(&self, drawer: DrawerId) -> Res<BTreeSet<DocId>> {
        docs(queries::listed_docs(&self.sql, drawer.to_bytes().to_vec()).await?)
    }

    /// The subset of `among` that `drawer` lists now.
    pub async fn listed_among(
        &self,
        drawer: DrawerId,
        among: &BTreeSet<DocId>,
    ) -> Res<BTreeSet<DocId>> {
        docs(
            queries::listed_among(
                &self.sql,
                serde_json::to_string(among)?,
                drawer.to_bytes().to_vec(),
            )
            .await?,
        )
    }

    /// What `drawer` states of the item `key` names now, over all its rosters. `None` if none of them
    /// has an entry for it.
    pub async fn listing_state(
        &self,
        drawer: DrawerId,
        key: &DatumKey,
    ) -> Res<Option<super::RosterEntry>> {
        Ok(self
            .listing_detail(drawer, key)
            .await?
            .map(|(entry, _)| entry))
    }

    /// What `drawer` states of `key`, together with the signing device key recorded when it was
    /// listed.
    pub(crate) async fn listing_detail(
        &self,
        drawer: DrawerId,
        key: &DatumKey,
    ) -> Res<Option<(super::RosterEntry, Option<String>)>> {
        let target = std::str::from_utf8(key.slot_bytes())?.to_owned();
        let state = queries::listing_state(
            &self.sql,
            drawer.to_bytes().to_vec(),
            key.tag().as_str().to_owned(),
            target,
        )
        .await?;
        Ok(state.map(|state| {
            (
                super::RosterEntry {
                    listed: state.listed != 0,
                    removed: state.removed != 0,
                },
                state.added_by,
            )
        }))
    }

    /// The next `limit` items of `drawer` that changed after the position `after`, in the order they
    /// did, and whether more follow. An item that changed again is here once, where it changed last.
    ///
    /// From 0 it is the listing itself: every item that is `removed`, or listed if not. Later pages
    /// also name the items that no longer are.
    pub(crate) async fn entries_after(
        &self,
        drawer: DrawerId,
        removed: bool,
        after: u64,
        limit: usize,
    ) -> Res<(Vec<EntryChange>, bool)> {
        let Ok(after) = i64::try_from(after) else {
            return Ok((Vec::new(), false));
        };
        let mut rows = queries::listing_page(
            &self.sql,
            i64::from(removed),
            drawer.to_bytes().to_vec(),
            after,
            i64::try_from(limit)?.saturating_add(1),
        )
        .await?;
        let more = rows.len() > limit;
        rows.truncate(limit);
        let changes = rows.into_iter().map(|row| {
            Ok(EntryChange {
                key: DatumKey::from_text(row.datum_tag, row.target)?,
                position: u64::try_from(row.position)?,
                present: row.present != 0,
                added_by: row.added_by,
            })
        });
        Ok((changes.collect::<Res<_>>()?, more))
    }

    /// The drawers that list `doc` now.
    pub async fn drawers_listing(&self, doc: &DocId) -> Res<Vec<DrawerId>> {
        Ok(queries::drawers_listing(&self.sql, doc.to_string())
            .await?
            .into_iter()
            .map(|drawer| DrawerId::new(drawer.try_into().expect("a stored drawer is 32 bytes")))
            .collect())
    }

    /// The subset of `docs` that one of `drawers` lists, removed or listed once.
    pub(crate) async fn known_in(
        &self,
        drawers: &[DocId],
        among: &BTreeSet<DocId>,
    ) -> Res<BTreeSet<DocId>> {
        if drawers.is_empty() || among.is_empty() {
            return Ok(BTreeSet::new());
        }
        // SQLite has no blobs in JSON: the drawers travel as `hex()` writes them.
        let drawers: Vec<String> = drawers
            .iter()
            .map(|drawer| data_encoding::HEXUPPER.encode(drawer.as_bytes()))
            .collect();
        docs(
            queries::known_among(
                &self.sql,
                serde_json::to_string(among)?,
                serde_json::to_string(&drawers)?,
            )
            .await?,
        )
    }

    /// A signal that advances whenever what some drawer lists, who reads it, or which drawers this
    /// node follows may have changed. It is a hint to read again, never a record of what changed.
    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.listing.changes.subscribe()
    }

    /// The documents each commit moved, and a batch that names none when a drawer starts or stops
    /// being followed. A receiver that lags is told so and has to read everything: what it missed
    /// is not named again.
    pub fn subscribe_moves(&self) -> broadcast::Receiver<Arc<[DocId]>> {
        self.listing.moves.subscribe()
    }

    /// Records in the frontier, in the transaction that changes it, that `docs` joined or left a
    /// drawer or that their readers changed. One route per document under [`LISTING_MOVED`], so its
    /// history stays one row however often it moves. Call [`Self::listing_committed`] with the same
    /// documents after the commit.
    pub(super) async fn listing_moved(
        &self,
        tx: &Tx,
        docs: impl IntoIterator<Item = DocId>,
    ) -> Res<()> {
        let docs: Vec<DocId> = docs.into_iter().collect();
        if docs.is_empty() {
            return Ok(());
        }
        queries::stamp_roster_entries(tx, serde_json::to_string(&docs)?).await?;
        let datum_key: DatumKey = LISTING_MOVED
            .parse()
            .expect("the listing key is well formed");
        self.frontier
            .apply_in_context(
                tx,
                docs.into_iter().map(|doc_id| {
                    (
                        DatumRoute {
                            doc_id,
                            datum_key: datum_key.clone(),
                        },
                        Some(DatumMembership::Present {
                            doc_heads: Vec::new(),
                            datum_heads: Vec::new(),
                            clock: 0,
                        }),
                    )
                }),
            )
            .await?;
        Ok(())
    }

    /// Wakes everyone who follows the listing once a transaction that moved `docs` committed.
    pub(crate) fn listing_committed(&self, docs: Vec<DocId>) {
        if docs.is_empty() {
            return;
        }
        self.frontier.notify_changed();
        self.announce(docs.into());
    }

    /// Tells everyone who follows the listing that the node started or stopped following a drawer,
    /// or that its roles changed: no document moved, and the drawers have to be read again.
    pub(crate) fn drawers_moved(&self) {
        self.announce(Arc::from([]));
    }

    fn announce(&self, docs: Arc<[DocId]>) {
        self.listing.changes.send_modify(|changes| *changes += 1);
        // Nobody is owed a move: with no receiver there is nobody to tell.
        drop(self.listing.moves.send(docs));
    }

    /// Records that `source` states something else of the items `keys` name, if a drawer selects that
    /// roster. One that none selects lists nothing yet, and its entries move when it is selected
    /// ([`Self::replace_roster_docs`]).
    pub(super) async fn roster_moved(
        &self,
        tx: &Tx,
        source: &str,
        keys: Vec<DatumKey>,
    ) -> Res<Moved> {
        if keys.is_empty()
            || queries::drawers_with_roster_doc(tx, source.to_owned())
                .await?
                .is_empty()
        {
            return Ok(Moved::default());
        }
        self.entries_moved(tx, keys).await
    }

    /// [`Self::listing_moved`] for the items `keys` name, child drawers among them.
    pub(super) async fn entries_moved(&self, tx: &Tx, keys: Vec<DatumKey>) -> Res<Moved> {
        let mut docs = Vec::new();
        let mut children = Vec::new();
        for key in keys {
            let target: DocId = std::str::from_utf8(key.slot_bytes())?.parse()?;
            if key.tag().as_str() == DrawerDocEntry::ID {
                docs.push(target);
            } else {
                children.push(target);
            }
        }
        if !children.is_empty() {
            queries::stamp_roster_entries(tx, serde_json::to_string(&children)?).await?;
        }
        self.listing_moved(tx, docs.iter().cloned()).await?;
        Ok(Moved {
            docs,
            children: !children.is_empty(),
        })
    }

    /// [`Self::listing_committed`] for what [`Self::entries_moved`] recorded.
    pub(super) fn entries_committed(&self, moved: Moved) {
        if moved.docs.is_empty() && moved.children {
            self.listing.changes.send_modify(|changes| *changes += 1);
        }
        self.listing_committed(moved.docs);
    }

    /// Project the entry that lists `document` in `roster`, in the transaction that founds the
    /// document, so that whoever is told of it finds it in its drawer. The worker states the same
    /// when it settles the roster.
    pub(crate) async fn created(
        &self,
        tx: &Tx,
        roster: &DocId,
        document: &DocId,
        added_by: Option<String>,
    ) -> Result<(), SqlError> {
        queries::put_roster_entry(
            tx,
            roster.to_string(),
            DrawerDocEntry::ID.to_owned(),
            document.to_string(),
            1,
            0,
            added_by,
        )
        .await?;
        self.listing_moved(tx, [document.clone()])
            .await
            .map_err(|error| SqlError::Unexpected(format!("{error:#}")))
    }

    /// Makes `drawer` read one roster of its own that states `entry` for `document`, the way the
    /// worker projects one, for a test that has no roster document to write.
    #[cfg(test)]
    pub(crate) async fn state_entry(
        &self,
        drawer: DrawerId,
        document: &DocId,
        entry: super::RosterEntry,
    ) {
        let roster = drawer.doc();
        self.replace_roster_docs(drawer, std::slice::from_ref(&roster))
            .await
            .unwrap();
        let tx = self.sql.begin_write().await.unwrap();
        queries::put_roster_entry(
            &tx,
            roster.to_string(),
            DrawerDocEntry::ID.to_owned(),
            document.to_string(),
            i64::from(entry.listed),
            i64::from(entry.removed),
            None,
        )
        .await
        .unwrap();
        self.listing_moved(&tx, [document.clone()]).await.unwrap();
        tx.commit().await.unwrap();
        self.listing_committed(vec![document.clone()]);
    }
}

/// `InDrawer`: the candidate is a document the drawer lists, by the rule of this module.
/// `transitive` and `at_least` have nothing to bound yet: the caller's standing in the drawer is
/// proved when the poll is authorized, and what it reaches of the drawer is filtered then.
pub(super) fn push_in_drawer(query: &mut Sql, doc: &str, drawer_id: &DocId) {
    query
        .push(
            "EXISTS (SELECT 1 FROM big_cabinet_roster_entries AS entry JOIN big_cabinet_drawer_roster_docs AS roster ON roster.source = entry.source WHERE entry.target = ",
        )
        .push(doc)
        .push(" AND entry.datum_tag = ")
        .bind(DrawerDocEntry::ID.to_owned())
        .push(" AND roster.active = 1 AND roster.drawer = ")
        .bind(drawer_id.as_bytes().to_vec())
        .push(" GROUP BY entry.target HAVING MAX(entry.listed) = 1 AND MAX(entry.removed) = 0)");
}
