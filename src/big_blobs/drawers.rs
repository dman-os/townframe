//! The drawers the node stands in, as the blob workers follow them (ADR 073).
//!
//! A drawer is a fact of the authority graph: the drawer host lists which docs it holds and its
//! descriptor names its blob inventories (`inventories`, docs rooted in the drawer's Meta node).
//! The workers keep their own mirror of both in `big_blobs_drawers`, `big_blobs_drawer_docs` and
//! `big_blobs_drawer_inventories`, because retention and discovery join them against their own
//! tables. [`Follower`] is the one writer of the mirror: it re-lists the acting individual's
//! drawers whenever the listing moves, so a drawer that appears is mirrored and its docs enqueued,
//! and a drawer the individual no longer stands in is forgotten and its docs enqueued so retention
//! drops the claims it held through it.
//!
//! The follower also owns the two docs capabilities the workers read with, since a capability's
//! scope is fixed when it is minted and the set of drawers is not: the content capability reaches
//! every drawer currently followed (at Write where the individual can write, Read where it only
//! reads), and is minted again, published through a watch channel, whenever that set or a level in
//! it changes.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use big_cabinet::hive::DocHandle;
use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::descriptor_doc;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::MetaRoot;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::MAIN_INVENTORY;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use sqlite_rs::Database;
use tokio::sync::watch;
use utils_rs::prelude::Res;
use utils_rs::prelude::eyre;

use crate::admission::InventoryMirrors;
use crate::work_queue::WorkQueue;
use crate::workers::MintCapability;

pub(crate) mod sqlite;

pub(crate) async fn migrate(sql: &Database) -> Res<()> {
    sql.apply_migrations(
        sqlite::queries::MIGRATION_TABLE,
        sqlite::queries::MIGRATIONS,
    )
    .await?;
    Ok(())
}

/// What one mirror pass of a drawer changed.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Changed {
    /// The docs the drawer started or stopped listing.
    pub docs: BTreeSet<DocId>,
    /// The drawer was not mirrored before, or its named inventories moved.
    pub inventories: bool,
}

/// Brings the mirror of `drawer` to what the drawer host lists and names, in one transaction.
/// `inventories` is `None` while the descriptor cannot be read yet: the rows of the last read stand.
pub(crate) async fn mirror(
    sql: &Database,
    drawer: &DocId,
    docs: &BTreeSet<DocId>,
    inventories: Option<&BTreeMap<String, DocId>>,
) -> Res<Changed> {
    let tx = sql.begin_write().await?;
    let id = drawer.to_string();
    let mut changed = Changed::default();
    if sqlite::queries::drawer_known(&tx, id.clone())
        .await?
        .is_empty()
    {
        changed.inventories = true;
    }
    sqlite::queries::insert_drawer(&tx, id.clone()).await?;
    let held = stored_docs(&tx, &id).await?;
    for doc in held.difference(docs) {
        sqlite::queries::delete_drawer_doc(&tx, id.clone(), doc.to_string()).await?;
        changed.docs.insert(doc.clone());
    }
    for doc in docs.difference(&held) {
        sqlite::queries::insert_drawer_doc(&tx, id.clone(), doc.to_string()).await?;
        changed.docs.insert(doc.clone());
    }
    if let Some(named) = inventories {
        let stored: BTreeMap<String, String> = sqlite::queries::drawer_inventories(&tx, id.clone())
            .await?
            .into_iter()
            .map(|row| (row.name, row.doc_id))
            .collect();
        for name in stored.keys().filter(|name| !named.contains_key(*name)) {
            sqlite::queries::delete_drawer_inventory(&tx, id.clone(), name.clone()).await?;
            changed.inventories = true;
        }
        for (name, doc) in named {
            if stored.get(name) != Some(&doc.to_string()) {
                sqlite::queries::upsert_drawer_inventory(
                    &tx,
                    id.clone(),
                    name.clone(),
                    doc.to_string(),
                )
                .await?;
                changed.inventories = true;
            }
        }
    }
    tx.commit().await?;
    Ok(changed)
}

/// Removes `drawer` from the mirror and answers the docs it listed.
pub(crate) async fn forget(sql: &Database, drawer: &DocId) -> Res<BTreeSet<DocId>> {
    let tx = sql.begin_write().await?;
    let id = drawer.to_string();
    let held = stored_docs(&tx, &id).await?;
    sqlite::queries::delete_drawer_docs(&tx, id.clone()).await?;
    sqlite::queries::delete_drawer_inventories(&tx, id.clone()).await?;
    sqlite::queries::delete_drawer(&tx, id).await?;
    tx.commit().await?;
    Ok(held)
}

/// The drawers the mirror says list `doc`.
pub(crate) async fn drawers_listing(sql: &Database, doc: &DocId) -> Res<Vec<String>> {
    Ok(sqlite::queries::drawers_listing(sql, doc.to_string()).await?)
}

/// The inventories the mirror holds for `drawer` by name, or `None` when the drawer is not mirrored.
pub(crate) async fn inventories_of(
    sql: &Database,
    drawer: &DocId,
) -> Res<Option<BTreeMap<String, DocId>>> {
    if sqlite::queries::drawer_known(sql, drawer.to_string())
        .await?
        .is_empty()
    {
        return Ok(None);
    }
    sqlite::queries::drawer_inventories(sql, drawer.to_string())
        .await?
        .into_iter()
        .map(|row| Ok((row.name, row.doc_id.parse()?)))
        .collect::<Res<_>>()
        .map(Some)
}

async fn stored_docs(tx: &impl sqlite_rs::QueryExecutor, drawer: &str) -> Res<BTreeSet<DocId>> {
    sqlite::queries::drawer_docs(tx, drawer.to_owned())
        .await?
        .into_iter()
        .map(|doc| Ok(doc.parse()?))
        .collect()
}

/// How far the individual's standing lets the workers reach into a drawer: they write into the docs
/// they maintain blobs for, so Write where the individual can write, Read where it can only read.
fn reach_of(standing: Standing) -> Option<DrawerAccess> {
    match standing {
        Standing::Owner
        | Standing::Member {
            level: MemberLevel::Edit,
        } => Some(DrawerAccess::Write),
        Standing::Member {
            level: MemberLevel::Read,
        } => Some(DrawerAccess::Read),
        Standing::Relay => Some(DrawerAccess::Relay),
        Standing::Lapsed => None,
    }
}

/// The drawer as the docs service names it in a scope or a predicate: the drawer node's key.
fn drawer_doc(view: &DrawerView) -> DocId {
    DocId::new(view.drawer.node().0)
}

struct Followed {
    /// Keeps the drawer's descriptor doc wanted, and wakes the follower for its arrival while the
    /// hive does not hold it (`heads` is the wake once it does).
    interest: Interest<Database>,
    /// The descriptor doc, held for the drawer's time in the follower: opening it for each read would
    /// churn the hive's leases, and every lease change wakes every interest, so each pass would wake the
    /// next.
    descriptor: DocHandle,
    /// The descriptor has not been read since it last moved.
    stale: bool,
    /// The descriptor doc's heads, subscribed before each read of it. Once the hive holds the
    /// descriptor this is what wakes the follower for it (an inventory was added): the interest wakes
    /// on every move of the hive's Hub, whatever document it is about (a write to any doc, a lease,
    /// the descriptor read itself), so a follower that woke on the interest would pass for each of
    /// them, and each pass would wake the next. A descriptor the hive holds with no content yet is
    /// waited for here too, as its delivery moves its heads. `None` until the hive holds the doc: its
    /// arrival moves no heads, so the interest is the wake until then.
    heads: Option<tokio::sync::broadcast::Receiver<big_hive::facade::Notified>>,
}

pub(crate) struct Follower {
    pub sql: Database,
    pub drawers: Arc<KeylineDrawers>,
    pub hive: Arc<Hive>,
    pub queue: WorkQueue,
    pub mirrors: InventoryMirrors,
    pub mint: MintCapability,
    pub content: watch::Sender<CapId>,
    reaches: BTreeMap<DocId, DrawerAccess>,
    followed: HashMap<DocId, Followed>,
    /// Relay drawers whose main inventory has already been selected for mirroring.
    relay_selected: BTreeSet<DocId>,
    passes: Arc<std::sync::atomic::AtomicU64>,
}

impl Follower {
    /// The follower and the content capability it keeps minted. The first pass has run when this
    /// returns, so every drawer the individual stands in is mirrored.
    pub(crate) async fn start(
        sql: Database,
        drawers: Arc<KeylineDrawers>,
        hive: Arc<Hive>,
        queue: WorkQueue,
        mirrors: InventoryMirrors,
        mint: MintCapability,
        passes: Arc<std::sync::atomic::AtomicU64>,
    ) -> Res<(Self, watch::Receiver<CapId>)> {
        migrate(&sql).await?;
        let initial = mint(DocScope::default()).await?;
        let (content, receiver) = watch::channel(initial);
        let mut follower = Self {
            sql,
            drawers,
            hive,
            queue,
            mirrors,
            mint,
            content,
            reaches: BTreeMap::new(),
            followed: HashMap::new(),
            relay_selected: BTreeSet::new(),
            passes,
        };
        follower.pass().await?;
        Ok((follower, receiver))
    }

    /// Follows the drawers until `shutdown`: a pass whenever the listing moves, and one for a
    /// drawer whose descriptor doc moved.
    pub(crate) async fn run(mut self, shutdown: impl Future<Output = ()>) -> Res<()> {
        tokio::pin!(shutdown);
        let mut listing = self.drawers.listing().subscribe();
        loop {
            let woken = {
                let mut descriptors: FuturesUnordered<_> = self
                    .followed
                    .iter_mut()
                    .map(|(drawer, followed)| {
                        let drawer = drawer.clone();
                        Box::pin(async move {
                            match followed.heads.as_mut() {
                                Some(heads) => match heads.recv().await {
                                    Ok(_)
                                    | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {}
                                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                        panic!("the hive outlives the drawer follower")
                                    }
                                },
                                None => followed
                                    .interest
                                    .changed()
                                    .await
                                    .expect("the hive outlives the drawer follower"),
                            }
                            drawer
                        })
                    })
                    .collect();
                tokio::select! {
                    biased;
                    () = &mut shutdown => return Ok(()),
                    changed = listing.changed() => {
                        changed.expect("the listing outlives the drawer follower");
                        None
                    }
                    Some(drawer) = descriptors.next() => Some(drawer),
                }
            };
            if let Some(drawer) = woken {
                self.followed
                    .get_mut(&drawer)
                    .expect("a woken drawer is followed")
                    .stale = true;
            }
            self.pass().await?;
        }
    }

    async fn pass(&mut self) -> Res<()> {
        self.passes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut held = BTreeMap::new();
        for view in self.drawers.list_drawers().await? {
            if let Some(access) = reach_of(view.standing) {
                held.insert(drawer_doc(&view), (view, access));
            }
        }
        for gone in sqlite::queries::drawers(&self.sql).await? {
            let gone: DocId = gone.parse()?;
            if held.contains_key(&gone) {
                continue;
            }
            for doc in forget(&self.sql, &gone).await? {
                self.queue.enqueue(&doc).await?;
            }
            self.mirrors.drawer_changed(&gone).await?;
        }
        self.relay_selected
            .retain(|drawer| held.contains_key(drawer));
        self.followed.retain(|drawer, _| held.contains_key(drawer));
        let reaches: BTreeMap<_, _> = held
            .iter()
            .map(|(drawer, (_, access))| (drawer.clone(), *access))
            .collect();
        if reaches != self.reaches {
            let capability = (self.mint)(DocScope {
                drawers: reaches
                    .iter()
                    .map(|(drawer, access)| (drawer.clone(), DrawerReach::all_kinds(*access)))
                    .collect(),
                ..DocScope::default()
            })
            .await?;
            self.content.send_replace(capability);
            self.reaches = reaches;
        }
        for (drawer, (view, held_access)) in held {
            if !self.followed.contains_key(&drawer) {
                let document = big_cabinet::hive::document_id(
                    &self.drawers.reference_of(view.drawer).await?.descriptor,
                )?;
                // the interest in the descriptor is the steward's, through the node's realm in the drawer (the read itself is of no individual)
                let by = self.drawers.realm(view.drawer).await?.steward;
                let interest = self.hive.interest(by, Subject::Document(document)).await?;
                let descriptor = self
                    .hive
                    .get_doc(&document, big_hive::OpenOptions::default())
                    .await?;
                self.followed.insert(
                    drawer.clone(),
                    Followed {
                        interest,
                        descriptor,
                        stale: true,
                        heads: None,
                    },
                );
            }
            let followed = self.followed.get_mut(&drawer).expect("inserted above");
            let named = if followed.stale {
                // A descriptor that has not reached this node yet is read again when its interest wakes
                // the follower.
                let read = if followed.descriptor.is_held().await {
                    // subscribed before the read, so a move between the two is not lost
                    followed.heads = Some(followed.descriptor.subscribe().await);
                    followed
                        .descriptor
                        .read(descriptor_doc::read)
                        .await
                        .map_err(|rejected| {
                            eyre::eyre!("a drawer descriptor read was rejected: {rejected:?}")
                        })?
                        .map_err(|error| eyre::eyre!("a drawer descriptor is unreadable: {error}"))?
                        .filter(|descriptor| descriptor.drawer_id() == view.drawer)
                } else {
                    None
                };
                read.map(|descriptor| {
                    followed.stale = false;
                    descriptor
                        .inventories
                        .iter()
                        .map(|entry| (entry.name.clone(), entry.doc.clone()))
                        .collect::<BTreeMap<_, _>>()
                })
            } else {
                None
            };
            let docs: BTreeSet<DocId> = view.docs.iter().map(|listed| listed.doc.clone()).collect();
            let changed = mirror(&self.sql, &drawer, &docs, named.as_ref()).await?;
            tracing::info!(%drawer, listed = docs.len(), moved_docs = changed.docs.len(), moved_inventories = changed.inventories, descriptor_read = named.is_some(), "INSTR follower mirrored drawer"); // INSTR
            // A moved inventory set moves where every doc's pins are written.
            let touched = if changed.inventories {
                &docs | &changed.docs
            } else {
                changed.docs
            };
            for doc in &touched {
                self.queue.enqueue(doc).await?;
            }
            if changed.inventories {
                self.mirrors.drawer_changed(&drawer).await?;
            }
            // A relay member mirrors every drawer it stands in: select the drawer's main
            // inventory once its role makes it reachable (ADR 038 section 3).
            if held_access == DrawerAccess::Relay && !self.relay_selected.contains(&drawer) {
                self.mirrors
                    .select_drawer(
                        drawer.clone(),
                        Some(crate::admission::InventorySelection {
                            root: MetaRoot::Public,
                            name: MAIN_INVENTORY.into(),
                        }),
                    )
                    .await?;
                self.relay_selected.insert(drawer);
            }
        }
        Ok(())
    }
}

/// The drawer a write to the doc `doc` is made through: the first drawer of the mirror that lists it,
/// which this node holds a realm in. A write names its drawer, and the workers get theirs from what
/// they mirror. `None` when no mirrored drawer lists it: it is not this node's to write. (An
/// inventory's drawer is the one whose descriptor names it: `KeylineDrawers::inventory_drawer`.)
pub(crate) async fn writing_drawer(sql: &Database, doc: &DocId) -> Res<Option<DrawerId>> {
    let Some(drawer) = sqlite::queries::doc_drawers(sql, doc.to_string())
        .await?
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    let drawer: DocId = drawer.parse()?;
    Ok(Some(DrawerId::new(GroupKey(drawer.to_bytes32()?))))
}

/// Test fixtures: list `docs` in one mirrored drawer of `sql`, which is where a write finds the drawer
/// it goes through ([`writing_drawer`]).
#[cfg(test)]
pub(crate) async fn mirror_docs(sql: &Database, docs: &[DocId]) -> Res<()> {
    migrate(sql).await?;
    let drawer = DocId::new([9; 32]).to_string();
    sqlite::queries::insert_drawer(sql, drawer.clone()).await?;
    for doc in docs {
        sqlite::queries::insert_drawer_doc(sql, drawer.clone(), doc.to_string()).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(byte: u8) -> DocId {
        DocId::new([byte; 32])
    }

    fn inventories(named: &[(&str, u8)]) -> BTreeMap<String, DocId> {
        named
            .iter()
            .map(|(name, byte)| ((*name).to_owned(), doc(*byte)))
            .collect()
    }

    /// The mirror says what moved: a drawer seen first has moved inventories, a repeat moves
    /// nothing, and a listed doc or a named inventory that appears or goes is reported once.
    #[tokio::test]
    async fn mirroring_reports_what_moved_and_forgetting_returns_the_docs() -> Res<()> {
        let sql = sqlite_rs::SqliteRuntime::new(Default::default()).ephemeral(&[])?;
        migrate(&sql).await?;
        let drawer = doc(1);
        let (a, b) = (doc(10), doc(11));
        assert_eq!(inventories_of(&sql, &drawer).await?, None);

        let first = mirror(
            &sql,
            &drawer,
            &BTreeSet::from([a.clone()]),
            Some(&inventories(&[("main", 20)])),
        )
        .await?;
        assert_eq!(
            first,
            Changed {
                docs: BTreeSet::from([a.clone()]),
                inventories: true
            }
        );
        let repeat = mirror(
            &sql,
            &drawer,
            &BTreeSet::from([a.clone()]),
            Some(&inventories(&[("main", 20)])),
        )
        .await?;
        assert_eq!(repeat, Changed::default());

        // A descriptor not yet readable leaves the inventories it had.
        let unread = mirror(&sql, &drawer, &BTreeSet::from([b.clone()]), None).await?;
        assert_eq!(
            unread,
            Changed {
                docs: BTreeSet::from([a.clone(), b.clone()]),
                inventories: false
            }
        );
        assert_eq!(
            inventories_of(&sql, &drawer).await?,
            Some(inventories(&[("main", 20)]))
        );

        let added = mirror(
            &sql,
            &drawer,
            &BTreeSet::from([b.clone()]),
            Some(&inventories(&[("main", 20), ("backup", 21)])),
        )
        .await?;
        assert!(added.inventories && added.docs.is_empty());
        assert_eq!(
            inventories_of(&sql, &drawer).await?,
            Some(inventories(&[("backup", 21), ("main", 20)]))
        );

        assert_eq!(forget(&sql, &drawer).await?, BTreeSet::from([b]));
        assert_eq!(inventories_of(&sql, &drawer).await?, None);
        assert!(sqlite::queries::drawers(&sql).await?.is_empty());
        Ok(())
    }
}
