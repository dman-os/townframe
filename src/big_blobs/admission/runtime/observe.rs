use super::*;
use crate::admission::discovery::DrawerSnapshot;
use big_cabinet::index::DatumSetStore;
use big_cabinet_core::drawer::MetaRoot;
use big_hive::Availability;
use big_hive::Subject;
use big_sync_core::revisioned_store::RevisionRead;
use big_sync_core::revisioned_store::RevisionReadLimits;
use big_sync_core::revisioned_store::RevisionedStoreReader;
use futures::FutureExt;
use std::collections::BTreeSet;
use std::collections::HashMap;

impl InventoryMirrors {
    pub(crate) fn start_discovery(
        &self,
        tasks: &Spawner,
        datum_set: Arc<DatumSetStore>,
        sql: Database,
        mut policy: watch::Receiver<u64>,
    ) {
        let runtime = self.clone();
        let cancellation = tasks.clone();
        let input = self.clone();
        let input_cancel = tasks.clone();
        tasks
            .spawn(async move {
                input
                    .discovery_input(datum_set, input_cancel)
                    .await
                    .unwrap();
            })
            .expect("discovery ingress starts before shutdown");
        tasks.spawn(async move {
            let mut changes = runtime.admission.subscribe_changes();
            let mut interests = HashMap::new();
            loop {
                if cancellation.is_cancelled() { return Ok(()); }
                changes.borrow_and_update();
                runtime.discovery_interests(&mut interests).await?;
                if let Some((drawer, generation)) = runtime.admission.discovery_work().await? {
                    let snapshot = crate::drawers::inventories_of(&sql, &drawer).await?.map(snapshot);
                    runtime.admission.observe_drawer(&drawer, generation, snapshot).await?;
                    continue;
                }
                let woken = {
                let mut readiness: FuturesUnordered<_> = interests.iter_mut().map(|(document, interest)| {
                    let document = document.clone();
                    Box::pin(async move {
                        interest.changed().await.expect("the hive outlives discovery interest");
                        document
                    })
                }).collect();
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Ok::<_, utils_rs::prelude::eyre::Report>(()),
                    changed = changes.changed() => { changed.expect("admission outlives discovery"); None }
                    changed = policy.changed() => {
                        changed.expect("drawer policy outlives discovery");
                        runtime.admission.rearm_discovery().await?;
                        None
                    }
                    Some(document) = readiness.next() => {
                        Some(document)
                    }
                }
                };
                if let Some(document) = woken {
                    // `changed` is a wake-up, not a fact: act only on a document that is ready now.
                    if interests[&document].availability().await == Availability::Ready
                        && runtime.admission.selected_inventories().await?.contains(&document)
                    {
                            runtime.refresh_authorization(&document).await?;
                            runtime.queue.enqueue(&document).await?;
                    }
                }
            }
        }.map(|result| result.unwrap())).expect("discovery starts before shutdown");
    }

    async fn discovery_interests(
        &self,
        interests: &mut HashMap<DocId, big_hive::Interest<Database>>,
    ) -> Res<()> {
        let inventories = self.admission.selected_inventories().await?;
        let desired: BTreeSet<_> = inventories.iter().cloned().collect();
        interests.retain(|document, _| desired.contains(document));
        for document in desired {
            if !interests.contains_key(&document) {
                // an inventory no local individual reads yet is not held; the next pass holds it once admitted
                let Some(reader) = self
                    .projection
                    .acting
                    .for_doc(&self.projection.hive, &document)
                    .await
                else {
                    continue;
                };
                let interest = self
                    .projection
                    .hive
                    .interest(
                        reader,
                        Subject::Document(big_cabinet::hive::document_id(&document)?),
                    )
                    .await?;
                interests.insert(document.clone(), interest);
                if inventories.contains(&document) {
                    self.refresh_authorization(&document).await?;
                    self.queue.enqueue(&document).await?;
                }
            }
        }
        Ok(())
    }

    async fn discovery_input(
        &self,
        datum_set: Arc<DatumSetStore>,
        cancellation: Spawner,
    ) -> Res<()> {
        let mut reader = datum_set
            .open_all(self.queue.progress("drawer-discovery").await?)
            .await?;
        loop {
            let read = tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Ok(()),
                read = reader.next(RevisionReadLimits::default()) => read?,
            };
            if let RevisionRead::Entries { revision, entries } = read {
                let documents: BTreeSet<_> =
                    entries.into_iter().map(|entry| entry.key.doc_id).collect();
                let inventories: BTreeSet<_> = self
                    .admission
                    .selected_inventories()
                    .await?
                    .into_iter()
                    .collect();
                self.queue
                    .ingest(
                        "drawer-discovery",
                        revision,
                        documents.intersection(&inventories).cloned().collect(),
                        false,
                    )
                    .await?;
            }
        }
    }

    /// Re-observes `drawer` for discovery: the drawer follower mirrored a change of what it names.
    pub(crate) async fn drawer_changed(&self, drawer: &DocId) -> Res<()> {
        self.admission
            .invalidate_discovery(BTreeSet::from([drawer.clone()]))
            .await
    }
}

/// What discovery sees of a drawer: its descriptor's named inventories, all on the one Meta root.
fn snapshot(inventories: BTreeMap<String, DocId>) -> DrawerSnapshot {
    DrawerSnapshot {
        self_doc: false,
        roots: BTreeSet::from([MetaRoot::Public]),
        inventories: inventories
            .into_iter()
            .map(|(name, document)| ((MetaRoot::Public, name), document))
            .collect(),
        children: BTreeSet::new(),
    }
}
