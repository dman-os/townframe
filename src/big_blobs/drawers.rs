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
//! it changes. Each followed drawer also gets one `PollDatums` task over its blob-bearing docs.

use crate::admission::InventoryMirrors;
use crate::work_queue::WorkQueue;
use crate::workers::MintCapability;
use big_cabinet::hive::Acting;
use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet::keyline_drawers::members::DrawerError;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DocsProtocol;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use service_client_native_rs::Client;
use service_utils_rs::Spawner;
use sqlite_rs::Database;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use utils_rs::prelude::Res;

mod sqlite;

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
    if sqlite::queries::drawer_known(&tx, id.clone()).await?.is_empty() {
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

/// The inventories the mirror holds for `drawer` by name, or `None` when the drawer is not mirrored.
pub(crate) async fn inventories(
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
        Standing::Lapsed { .. } => None,
    }
}

/// The drawer as the docs service names it in a scope or a predicate: the drawer node's key.
fn drawer_doc(view: &DrawerView) -> DocId {
    DocId::new(view.drawer.drawer.node().0)
}

struct Followed {
    /// Wakes the follower when the drawer's descriptor doc moves (an inventory was added).
    interest: Interest<Database>,
    /// The descriptor has not been read since it last moved.
    stale: bool,
    /// Stops this drawer's poll task when the drawer is no longer followed.
    polling: CancellationToken,
}

pub(crate) struct Follower {
    pub sql: Database,
    pub drawers: Arc<KeylineDrawers>,
    pub hive: Arc<Hive>,
    pub acting: Acting,
    pub queue: WorkQueue,
    pub mirrors: InventoryMirrors,
    pub mint: MintCapability,
    pub docs: Client<DocsProtocol>,
    pub content: watch::Sender<CapId>,
    pub policy: watch::Receiver<u64>,
    pub tasks: Spawner,
    reaches: BTreeMap<DocId, DrawerAccess>,
    followed: HashMap<DocId, Followed>,
}

impl Follower {
    /// The follower and the content capability it keeps minted. The first pass has run when this
    /// returns, so every drawer the individual stands in is mirrored and polled.
    #[expect(clippy::too_many_arguments, reason = "boot wiring of already-built services")]
    pub(crate) async fn start(
        sql: Database,
        drawers: Arc<KeylineDrawers>,
        hive: Arc<Hive>,
        acting: Acting,
        queue: WorkQueue,
        mirrors: InventoryMirrors,
        mint: MintCapability,
        docs: Client<DocsProtocol>,
        tasks: Spawner,
    ) -> Res<(Self, watch::Receiver<CapId>)> {
        migrate(&sql).await?;
        let initial = mint(DocScope::default()).await?;
        let (content, receiver) = watch::channel(initial);
        let policy = drawers.listing().subscribe();
        let mut follower = Self {
            sql,
            drawers,
            hive,
            acting,
            queue,
            mirrors,
            mint,
            docs,
            content,
            policy,
            tasks,
            reaches: BTreeMap::new(),
            followed: HashMap::new(),
        };
        follower.pass().await?;
        Ok((follower, receiver))
    }

    /// Follows the drawers until `shutdown`: a pass whenever the listing moves, and one for a
    /// drawer whose descriptor doc moved.
    pub(crate) async fn run(
        mut self,
        shutdown: impl Future<Output = ()>,
    ) -> Res<()> {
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
                            followed
                                .interest
                                .changed()
                                .await
                                .expect("the hive outlives the drawer follower");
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
        let by = self.acting.for_node();
        let mut held = BTreeMap::new();
        for view in self.drawers.list_drawers(by).await? {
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
        self.followed.retain(|drawer, followed| {
            let kept = held.contains_key(drawer);
            if !kept {
                followed.polling.cancel();
            }
            kept
        });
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
        for (drawer, (view, _)) in held {
            if !self.followed.contains_key(&drawer) {
                let interest = self
                    .hive
                    .interest(
                        by,
                        Subject::Document(big_cabinet::hive::document_id(&view.drawer.descriptor)?),
                    )
                    .await?;
                self.followed.insert(
                    drawer.clone(),
                    Followed {
                        interest,
                        stale: true,
                        polling: CancellationToken::new(),
                    },
                );
                self.spawn_poll(&drawer);
            }
            let followed = self.followed.get_mut(&drawer).expect("inserted above");
            let named = if followed.stale {
                match self.drawers.get(by, view.drawer.clone()).await {
                    Ok(open) => {
                        followed.stale = false;
                        Some(
                            open.descriptor()
                                .inventories
                                .iter()
                                .map(|entry| (entry.name.clone(), entry.doc.clone()))
                                .collect::<BTreeMap<_, _>>(),
                        )
                    }
                    // The descriptor has not reached this node yet; its interest wakes the follower
                    // when it does.
                    Err(
                        big_cabinet::keyline_drawers::host::HostError::Drawer(
                            DrawerError::Absent | DrawerError::NotADescriptor,
                        ),
                    ) => None,
                    Err(error) => return Err(error.into()),
                }
            } else {
                None
            };
            let docs: BTreeSet<DocId> = view.docs.iter().map(|listed| listed.doc.clone()).collect();
            let changed = mirror(&self.sql, &drawer, &docs, named.as_ref()).await?;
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
        }
        Ok(())
    }

    fn spawn_poll(&self, drawer: &DocId) {
        let docs = self.docs.clone();
        let queue = self.queue.clone();
        let drawer = drawer.clone();
        let content = self.content.subscribe();
        let policy = self.policy.clone();
        let stopped = self.followed[&drawer].polling.clone();
        let tasks = self.tasks.clone();
        self.tasks
            .spawn(async move {
                let shutdown = async {
                    tokio::select! {
                        () = stopped.cancelled() => (),
                        () = tasks.cancelled() => (),
                    }
                };
                crate::workers::poll_drawer(docs, content, queue, drawer, policy, shutdown)
                    .await
                    .unwrap();
            })
            .expect("a drawer poll starts before shutdown");
    }
}
