//! Ephemeral projection. Subscribe before taking the graph snapshot, then walk
//! from its lower bound. Neither a listing move nor opening a document is a
//! cause to rejudge a supply. The datum frontier replays and then stays open.
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

use big_cabinet_core::DatumTag;
use big_cabinet_core::drawer::node::DrawerDescriptor;
use big_cabinet_core::drawer::node::DrawerId;
use big_hive::Interest;
use big_hive::Subject;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use keyhive_core::principal::document::id::DocumentId;
use sqlite_rs::Database;
use tokio::sync::broadcast::error::RecvError;

use super::*;
use crate::index::datum_ref::DatumRefQuery;
use crate::keyline_drawers::host::repository;
use crate::keyline_drawers::members::DrawerError;
use crate::keyline_drawers::realm::RealmEntry;

mod certificates;

const MAX_ANCHORS: usize = 32;

type Drawers = BTreeSet<DrawerId>;
type Dirty = BTreeMap<DrawerId, BTreeSet<DatumRoute>>;

struct Supply {
    _lease: Interest<Database>,
    proxy: Identifier,
}

struct View {
    scope: Scope,
    supplies: BTreeMap<DocId, Supply>,
    candidates: BTreeMap<DocId, BTreeSet<DatumKey>>,
    selected: BTreeMap<DatumRoute, Vec<(DatumReference, Demand)>>,
}

#[derive(Default)]
struct Discovery {
    realms: BTreeMap<DrawerId, RealmEntry>,
    views: BTreeMap<DrawerId, View>,
    // Reverse dependencies of a scope, and of a supply's two authorities
    // (the document and its editing proxy). Includes pending descriptors.
    watched: BTreeMap<DrawerId, BTreeSet<Identifier>>,
    roles: BTreeMap<Identifier, Drawers>,
    docs: BTreeMap<DocId, Drawers>,
    proxies: BTreeMap<Identifier, BTreeSet<(DrawerId, DocId)>>,
}

fn remove<K: Ord, V: Ord>(map: &mut BTreeMap<K, BTreeSet<V>>, key: &K, value: &V) {
    if let Some(set) = map.get_mut(key) {
        set.remove(value);
        if set.is_empty() {
            map.remove(key);
        }
    }
}

impl Discovery {
    fn release(&mut self, id: DrawerId, doc: &DocId) {
        let view = self.views.get_mut(&id).unwrap();
        if let Some(old) = view.supplies.remove(doc) {
            view.candidates.remove(doc);
            remove(&mut self.docs, doc, &id);
            remove(&mut self.proxies, &old.proxy, &(id, doc.clone()));
        }
    }

    fn retire(&mut self, drawers: &KeylineDrawers, id: DrawerId) {
        drawers
            .collection
            .replace(id, std::iter::empty(), &drawers.dialer_wake);
        if let Some(view) = self.views.get(&id) {
            for doc in view.supplies.keys().cloned().collect::<Vec<_>>() {
                self.release(id, &doc);
            }
            for (_, demand) in self
                .views
                .remove(&id)
                .unwrap()
                .selected
                .into_values()
                .flatten()
            {
                drawers.anchor_demands.replace(demand.id, None);
            }
        }
    }

    // Only boot and a realm-set change (empty listing notification, or lag)
    // need to enumerate realms. Even then don't reopen unchanged drawers.
    async fn membership(
        &mut self,
        drawers: &KeylineDrawers,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let next: BTreeMap<_, _> = drawers
            .realm_entries()
            .await?
            .into_iter()
            .map(|entry| (entry.realm.drawer, entry))
            .collect();
        let old = std::mem::replace(&mut self.realms, next);
        let changed: Drawers = old
            .keys()
            .chain(self.realms.keys())
            .filter(|id| old.get(id) != self.realms.get(id))
            .copied()
            .collect();
        for id in changed {
            self.refresh(drawers, id, dirty).await?;
        }
        Ok(())
    }

    async fn refresh(
        &mut self,
        drawers: &KeylineDrawers,
        id: DrawerId,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        for key in self.watched.remove(&id).into_iter().flatten() {
            remove(&mut self.roles, &key, &id);
        }
        let Some(entry) = self.realms.get(&id) else {
            self.retire(drawers, id);
            return Ok(());
        };
        let hive = drawers.hive();
        let mut watch = |key| {
            self.roles.entry(key).or_default().insert(id);
            self.watched.entry(id).or_default().insert(key);
        };
        watch(Identifier::from_bytes(entry.realm.group.0).unwrap());
        // Watched as a subject for the grants on it, and as an audience for the owners' edge that names
        // it, without which the drawer can't be opened.
        if let Ok(doc) = document_id(&id.doc()) {
            watch(Identifier::from(doc));
        }
        let scope = match OpenDrawer::open(hive, entry.realm).await {
            Ok(open) => {
                watch(open.node());
                for role in &open.descriptor().roles {
                    if let Ok(key) = Identifier::from_bytes(role.node.0) {
                        watch(key);
                    }
                }
                Scope::new(&open).await
            }
            Err(
                DrawerError::Absent
                | DrawerError::Unreadable
                | DrawerError::NotADescriptor
                | DrawerError::Descriptor(_),
            ) => None,
            Err(e) => return Err(e.into()),
        };
        let Some(scope) = scope else {
            self.retire(drawers, id);
            return Ok(());
        };
        if let Some(view) = self.views.get(&id)
            && view.scope == scope
        {
            // Scope IDs do not change when a plain member is removed: drop any
            // existing supply lease whose publisher lost standing in the drawer.
            let existing: Vec<(DocId, Identifier)> = view
                .supplies
                .iter()
                .map(|(doc, supply)| (doc.clone(), supply.proxy))
                .collect();
            let mut released = false;
            if !existing.is_empty() {
                let proxies: Vec<Identifier> = existing.iter().map(|(_, p)| *p).collect();
                let standings = hive.standing(scope.drawer, &proxies).await;
                for ((doc, proxy), standing) in existing.into_iter().zip(standings) {
                    if scope.roles.contains(&proxy)
                        || scope.drawer == proxy
                        || standing < Some(Power::Relay)
                    {
                        self.release(id, &doc);
                        released = true;
                    }
                }
            }
            dirty
                .entry(id)
                .or_default()
                .extend(self.views[&id].selected.keys().cloned());
            if released && self.views[&id].supplies.len() < MAX_ANCHORS {
                self.enumerate_supplies(drawers, id, dirty).await?;
            }
            return Ok(());
        }
        self.retire(drawers, id);
        self.views.insert(
            id,
            View {
                scope,
                supplies: Default::default(),
                candidates: Default::default(),
                selected: Default::default(),
            },
        );
        self.enumerate_supplies(drawers, id, dirty).await
    }

    async fn enumerate_supplies(
        &mut self,
        drawers: &KeylineDrawers,
        id: DrawerId,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let hive = drawers.hive();
        let shared = self.views[&id].scope.shared;
        let subjects: BTreeSet<_> = hive
            .supplies_into(shared)
            .await
            .into_iter()
            .filter(|g| g.issuer == g.subject && g.conveys == Some(Power::Read))
            .map(|g| g.subject)
            .filter(|subject| {
                let doc = crate::hive::doc_id(DocumentId::from(*subject));
                !self.views[&id].supplies.contains_key(&doc)
            })
            .collect();
        if subjects.is_empty() {
            return Ok(());
        }
        let mut docs = BTreeSet::new();
        for (subject, edges) in hive.delegations_about(&Vec::from_iter(subjects)).await {
            let doc = crate::hive::doc_id(DocumentId::from(subject));
            if self.supply(drawers, id, &doc, &edges).await {
                docs.insert(doc);
            }
        }
        self.candidates(drawers, id, docs, dirty).await
    }

    async fn supply(
        &mut self,
        drawers: &KeylineDrawers,
        id: DrawerId,
        doc: &DocId,
        edges: &[Delegated],
    ) -> bool {
        let scope = &self.views[&id].scope;
        let Some(proxy) = scope.publisher(edges) else {
            self.release(id, doc);
            return false;
        };
        // Check eligibility (not a role/drawer node, live standing >= Relay) and
        // enforce MAX_ANCHORS *before* acquiring an Interest lease so removed or
        // excess supplies never force unbounded sync downloads.
        if scope.roles.contains(&proxy)
            || scope.drawer == proxy
            || drawers.hive().standing(scope.drawer, &[proxy]).await[0] < Some(Power::Relay)
        {
            self.release(id, doc);
            return false;
        }
        if let Some(existing) = self.views[&id].supplies.get(doc)
            && existing.proxy == proxy
        {
            return true;
        }
        let is_new = !self.views[&id].supplies.contains_key(doc);
        if is_new && self.views[&id].supplies.len() >= MAX_ANCHORS {
            return false;
        }
        let device = scope.realm.device;
        self.release(id, doc);
        // This lease is needed *before* there are any datums to index. In
        // particular an unlisted participant document has no listing lease.
        let subject = Subject::Document(document_id(doc).unwrap());
        let lease = drawers
            .hive()
            .interest(device, subject)
            .await
            .expect("the hive outlives discovery");
        self.docs.entry(doc.clone()).or_default().insert(id);
        self.proxies
            .entry(proxy)
            .or_default()
            .insert((id, doc.clone()));
        self.views.get_mut(&id).unwrap().supplies.insert(
            doc.clone(),
            Supply {
                _lease: lease,
                proxy,
            },
        );
        true
    }

    async fn candidates(
        &mut self,
        drawers: &KeylineDrawers,
        id: DrawerId,
        docs: BTreeSet<DocId>,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let view = self.views.get_mut(&id).unwrap();
        for doc in &docs {
            view.candidates.remove(doc);
        }
        let tag = DatumTag::new(DrawerAnchor::ID).unwrap();
        for record in drawers
            .datum_set()
            .query_docs(&docs, Some(&tag), None)
            .await
            .map_err(repository)?
        {
            let route = record.route;
            view.candidates
                .entry(route.doc_id.clone())
                .or_default()
                .insert(route.datum_key.clone());
            dirty.entry(id).or_default().insert(route);
        }
        // Retire any route that just disappeared, even if none remain.
        dirty.entry(id).or_default();
        Ok(())
    }

    async fn references(
        &self,
        drawers: &KeylineDrawers,
        query: DatumRefQuery,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        for edge in drawers
            .datum_set()
            .references
            .query(query)
            .await
            .map_err(repository)?
        {
            if edge.origin.datum_key.tag().as_str() == DrawerAnchor::ID
                && edge.target.datum_key.tag().as_str() == NodeTicket::ID
            {
                for &id in self.docs.get(&edge.origin.doc_id).into_iter().flatten() {
                    dirty.entry(id).or_default().insert(edge.origin.clone());
                }
            }
        }
        Ok(())
    }

    async fn datums(
        &mut self,
        drawers: &KeylineDrawers,
        routes: impl Iterator<Item = DatumRoute>,
        dirty: &mut Dirty,
    ) -> Result<(), HostError> {
        let mut changed = BTreeMap::<DrawerId, BTreeSet<DocId>>::new();
        for route in routes {
            match route.datum_key.tag().as_str() {
                DrawerDescriptor::ID => {
                    let Ok(doc) = document_id(&route.doc_id) else {
                        continue;
                    };
                    for id in self
                        .roles
                        .get(&Identifier::from(doc))
                        .cloned()
                        .unwrap_or_default()
                    {
                        if id.doc() == route.doc_id {
                            self.refresh(drawers, id, dirty).await?;
                        }
                    }
                }
                DrawerAnchor::ID => {
                    for &id in self.docs.get(&route.doc_id).into_iter().flatten() {
                        changed.entry(id).or_default().insert(route.doc_id.clone());
                    }
                }
                NodeTicket::ID => {
                    // Foreign and private address changes cannot repair a
                    // reference until the target itself is a valid supply.
                    if self.docs.contains_key(&route.doc_id) {
                        self.references(drawers, DatumRefQuery::Target(route), dirty)
                            .await?;
                    }
                }
                _ => unreachable!("only subscribed tags"),
            }
        }
        for (id, mut docs) in changed {
            docs.retain(|doc| self.docs.get(doc).is_some_and(|ids| ids.contains(&id)));
            if !docs.is_empty() {
                self.candidates(drawers, id, docs, dirty).await?;
            }
        }
        Ok(())
    }

    async fn settle(&mut self, drawers: &KeylineDrawers, dirty: Dirty) -> Result<(), HostError> {
        for (id, changed) in dirty {
            let Some(view) = self.views.get_mut(&id) else {
                continue;
            };
            // Apply the cap before loading any remote values. Stable selection
            // means an unrelated edit cannot reset an existing reason's backoff.
            let chosen: BTreeSet<_> = view
                .candidates
                .iter()
                .flat_map(|(doc, keys)| {
                    keys.iter().map(|key| DatumRoute {
                        doc_id: doc.clone(),
                        datum_key: key.clone(),
                    })
                })
                .take(MAX_ANCHORS)
                .collect();
            view.selected.retain(|route, demands| {
                if chosen.contains(route) {
                    return true;
                }
                for (_, demand) in demands.drain(..) {
                    drawers.anchor_demands.replace(demand.id, None);
                }
                false
            });
            for route in chosen {
                if !changed.contains(&route) && view.selected.contains_key(&route) {
                    continue;
                }
                let next = view
                    .scope
                    .resolve(drawers.hive(), &route, Timestamp::now())
                    .await?;
                let old = view.selected.entry(route).or_default();
                for (_, demand) in old
                    .iter()
                    .filter(|(_, old)| !next.iter().any(|(_, new)| new.id == old.id))
                {
                    drawers.anchor_demands.replace(demand.id.clone(), None);
                }
                for (_, demand) in next.iter().filter(|new| !old.contains(new)) {
                    drawers
                        .anchor_demands
                        .replace(demand.id.clone(), Some(demand.clone()));
                }
                *old = next;
            }
            drawers
                .collection
                .replace(id, view.selected.values().flatten(), &drawers.dialer_wake);
        }
        Ok(())
    }
}

pub async fn discover(
    drawers: Arc<KeylineDrawers>,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), HostError> {
    let mut moves = drawers.datum_set().subscribe_moves();
    let mut graph = drawers.hive().moves();
    let mut walk = certificates::snapshot(drawers.hive()).await;
    // The initial per-Shared candidate query covers the existing rows. Start
    // the live reader just before it rather than replaying unrelated histories.
    use big_sync_core::revisioned_store::RevisionedStore;
    let after = drawers
        .datum_set()
        .latest_revision()
        .await
        .map_err(repository)?;
    let tags = [DrawerDescriptor::ID, DrawerAnchor::ID, NodeTicket::ID]
        .map(|tag| (DatumTag::new(tag).unwrap(), after));
    let mut reader = drawers
        .datum_set()
        .open_tags(tags)
        .await
        .map_err(repository)?;
    let limits = RevisionReadLimits {
        max_entries: NonZeroUsize::new(128).unwrap(),
    };
    let mut state = Discovery::default();
    let mut dirty = Dirty::new();
    // Keep polling a frontier read while the certificate walk uses SQLite.
    // Otherwise a read holding the last connection can starve the walk.
    let (send, mut receive) = tokio::sync::mpsc::channel::<Vec<DatumRoute>>(1);
    let frontier = async {
        loop {
            if let RevisionRead::Entries { entries, .. } =
                reader.next(limits).await.map_err(repository)?
            {
                send.send(entries.into_iter().map(|entry| entry.key).collect())
                    .await
                    .expect("both walks stop together");
            }
        }
    };
    let run = async {
        state.membership(&drawers, &mut dirty).await?;
        loop {
            state.settle(&drawers, std::mem::take(&mut dirty)).await?;
            tokio::select! {
                batch = moves.recv() => match batch {
                    Ok(docs) if !docs.is_empty() => (),
                    Ok(_) | Err(RecvError::Lagged(_)) => state.membership(&drawers, &mut dirty).await?,
                    Err(RecvError::Closed) => unreachable!("the datum set outlives discovery"),
                },
                wake = graph.changed() => {
                    wake.expect("the hive outlives discovery");
                    state.certificates(&drawers, &mut walk, &mut dirty).await?;
                }
                Some(routes) = receive.recv() => state.datums(&drawers, routes.into_iter(), &mut dirty).await?,
            }
        }
    };
    let result = tokio::select! { () = shutdown => Ok(()), result = run => result, result = frontier => result };
    for view in state.views.into_values() {
        for (_, demand) in view.selected.into_values().flatten() {
            drawers.anchor_demands.replace(demand.id, None);
        }
    }
    result
}
