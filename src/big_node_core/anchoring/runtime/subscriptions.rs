//! Coarse notifications are hints, never instructions to reopen every drawer.
//! Filter the pair snapshot by session identity, the certificate log by graph
//! keys and the blob admission counter by comparing whole pin manifests.
use big_hive::certificates::Touched;
use big_sync_core::revisioned_store::RevisionRead;
use futures::future::select_all;
use iroh::Watcher;
use tokio::sync::broadcast;

use super::*;

struct Held {
    _handle: big_hive::BigDocHandle<Database>,
    updates: broadcast::Receiver<big_hive::facade::Notified>,
}

#[derive(Default)]
pub(super) struct Metadata(BTreeMap<DocId, Option<Held>>);

impl Metadata {
    // Subscribe before verification. Holding an empty document starts its
    // machine prematurely, so use moves only until the first tree arrives.
    pub(super) async fn track(&mut self, hive: &Arc<Hive>, id: &DocId) {
        let Ok(doc) = document_id(id) else { return };
        let slot = self.0.entry(id.clone()).or_default();
        if slot.is_none()
            && hive
                .doc_head_state(&doc)
                .await
                .is_some_and(|s| s.tree_rev != 0)
        {
            let handle = hive
                .get_doc(&doc, big_hive::OpenOptions::default())
                .await
                .unwrap();
            let updates = handle.subscribe().await;
            *slot = Some(Held {
                _handle: handle,
                updates,
            });
        }
    }

    async fn arrived(&self, hive: &Hive) -> bool {
        for (id, slot) in &self.0 {
            if slot.is_none()
                && hive
                    .doc_head_state(&document_id(id).unwrap())
                    .await
                    .is_some_and(|s| s.tree_rev != 0)
            {
                return true;
            }
        }
        false
    }

    async fn changed(&mut self) {
        let mut pending = Vec::with_capacity(self.0.len());
        for held in self.0.values_mut().flatten() {
            pending.push(Box::pin(held.updates.recv()));
        }
        if pending.is_empty() {
            return std::future::pending().await;
        }
        match select_all(pending).await.0 {
            Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => panic!("held metadata stopped"),
        }
    }
}

impl Work {
    pub(super) async fn watch_authority(&mut self, hive: &Hive) {
        let mut keys = BTreeSet::from([self.local().to_bytes(), self.offer.group.0]);
        if let Some((row, _)) = self.reasons.values().next() {
            let reference = &row.request.reference;
            let root = reference.drawer.node().0;
            keys.insert(root);
            if let Ok(descriptor) = reference.descriptor.to_bytes32() {
                keys.insert(descriptor);
            }
            // Only expand authority from the fixed roots, not once for each
            // document in the drawer. Their members include the relay and
            // curator groups that can change standing without touching a doc.
            let roots: Vec<_> = keys
                .iter()
                .filter_map(|k| Identifier::from_bytes(*k).ok())
                .collect();
            for members in hive
                .members_of(&roots, big_hive::Reach::Flattened)
                .await
                .values()
            {
                keys.extend(members.keys().map(|id| id.to_bytes()));
            }
            // Shared is rooted *in* the drawer. Watch incoming supplies too: a grant
            // into it can let the relay carry a document that was listed before it
            // was shared, and so is absent from the current selection.
            if let Ok(drawer) = Identifier::from_bytes(root) {
                keys.extend(
                    hive.supplies_into(drawer)
                        .await
                        .iter()
                        .map(|e| e.subject.to_bytes()),
                );
            }
        }
        for (_, coverage) in self.reasons.values() {
            if let Coverage::Active { objects, .. } | Coverage::Held(objects) = coverage {
                keys.extend(objects);
            }
        }
        self.authority = keys;
    }

    async fn changed(&mut self) -> Wake {
        let budget = async {
            match &mut self.budget {
                Some(rx) => rx.changed().await.unwrap(),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            () = budget => Wake::Budget,
            () = self.metadata.changed() => Wake::Metadata,
        }
    }
}

enum Wake {
    Budget,
    Metadata,
}

async fn changed(realms: &mut BTreeMap<Realm, Work>) -> (Realm, Wake) {
    if realms.is_empty() {
        return std::future::pending().await;
    }
    let mut pending = Vec::with_capacity(realms.len());
    for (&id, work) in realms {
        pending.push(Box::pin(async move { (id, work.changed().await) }));
    }
    select_all(pending).await.0
}

async fn deadline(at: Option<i64>) {
    let Some(at) = at else {
        return std::future::pending().await;
    };
    n0_future::time::sleep(std::time::Duration::from_millis(
        at.saturating_sub(now_ms()).max(0) as u64,
    ))
    .await;
}

impl Runtime {
    async fn policy(&mut self, cursor: &mut u64) {
        const PAGE: usize = 256;
        let mut touched = BTreeSet::new();
        let mut head = None;
        loop {
            let page = self.hive.certificates_after(*cursor, PAGE).await;
            // Bound this pass even while new certificates are arriving. The
            // subscription is already armed for commits beyond the first head.
            let through = *head.get_or_insert(page.head);
            *cursor = page.through(PAGE);
            for entry in page.entries {
                match entry.touched {
                    Touched::Delegation { subject, audience } => {
                        touched.insert(subject.to_bytes());
                        touched.insert(audience.to_bytes());
                    }
                    Touched::Revocation {
                        subject: Some(subject),
                        ..
                    } => {
                        touched.insert(subject.to_bytes());
                    }
                    Touched::Revocation { subject: None, .. } => {}
                }
            }
            if *cursor >= through {
                break;
            }
        }
        for (&realm, work) in &self.realms {
            if !work.authority.is_disjoint(&touched) || work.metadata.arrived(&self.hive).await {
                self.agreements.dirty.insert(realm);
            }
        }
    }

    pub(super) async fn run(
        &mut self,
        mut rx: mpsc::Receiver<Call>,
        mut changes: mpsc::Receiver<RevisionRead<u64, AgreementChange>>,
        cancel: service_utils_rs::Spawner,
    ) {
        // Do not publish, shorten or remove a realm until all replay pages
        // have contributed their reasons. Stream each page into the keyed
        // book; no snapshot copy or unbounded channel is required.
        loop {
            match changes.recv().await {
                Some(RevisionRead::Entries { entries, .. }) => {
                    for change in entries.into_iter().filter(|change| change.host) {
                        self.reload((change.counterparty, change.id)).await;
                    }
                }
                Some(RevisionRead::ReplayComplete { .. }) => break,
                None => return,
            }
        }
        let mut pairs = self.peers.live_pairs();
        let mut moves = self.hive.moves();
        let mut pins = self.mirrors.subscribe_changes();
        let mut address = self.peers.endpoint.watch_addr();
        let mut incoming = Vec::with_capacity(32);
        let mut cursor = None;
        let mut calls_open = true;
        loop {
            while let Some((_, id)) = self.agreements.next().filter(|(at, _)| *at <= now_ms()) {
                self.reload(id).await;
            }
            if cursor.is_none() && !self.agreements.dirty.is_empty() {
                // Every realm verifies from current standing on first use; only
                // subsequent hints are needed. Subscribe before reading the head.
                cursor = Some(self.hive.certificates_after(0, 1).await.head);
            }
            let dirty = self.agreements.take_dirty();
            let reconciled = !dirty.is_empty();
            for realm in dirty {
                self.reconcile(realm).await;
            }
            self.ask_again(reconciled).await;
            if self.realms.is_empty() {
                cursor = None;
            }
            if !self.agreements.dirty.is_empty() {
                continue;
            }
            let expires = self.agreements.next().map(|(at, _)| at);
            let at = self
                .waiting
                .iter()
                .map(|(until, _)| *until)
                .chain(expires)
                .min();
            tokio::select! {
                () = cancel.cancelled() => break,
                () = deadline(at) => {},
                call = rx.recv(), if calls_open => match call {
                    Some(call) => self.call(call).await,
                    None => calls_open = false,
                },
                count = changes.recv_many(&mut incoming, 32) => {
                    if count == 0 { break; }
                    let keys: BTreeSet<_> = incoming.drain(..)
                        .flat_map(|page| match page {
                            RevisionRead::Entries { entries, .. } => entries,
                            RevisionRead::ReplayComplete { .. } => unreachable!("single replay boundary"),
                        })
                        .filter(|change| change.host)
                        .map(|change| (change.counterparty, change.id))
                        .collect();
                    for id in keys { self.reload(id).await; }
                },
                (realm, wake) = changed(&mut self.realms) => match wake {
                    Wake::Budget => self.realms[&realm].permit(&self.mirrors),
                    Wake::Metadata => { self.agreements.dirty.insert(realm); }
                },
                update = pairs.changed() => {
                    update.unwrap();
                    for work in self.realms.values_mut() {
                        if work.incoming(&pairs.borrow()) {
                            work.select(&self.hive, &self.mirrors).await;
                        }
                    }
                },
                update = pins.changed() => {
                    update.unwrap();
                    for work in self.realms.values_mut() { work.pins_changed(&self.mirrors).await; }
                },
                update = moves.changed(), if cursor.is_some() => {
                    update.unwrap();
                    self.policy(cursor.as_mut().unwrap()).await;
                },
                update = address.updated() => {
                    update.unwrap();
                    self.agreements.dirty.extend(self.realms.keys().copied());
                },
            }
        }
        while let Some(&id) = self.realms.keys().next() {
            self.remove(id).await;
        }
    }
}
