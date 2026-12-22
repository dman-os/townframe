//! One owner serializes offer publication and grant-driven activation. The peers
//! actor outlives this one, so removing a device closes its sessions first.
use super::*;
use crate::peers::Direction;
use big_cabinet::hive::Hive;
use big_cabinet::hive::document_id;
use big_cabinet::keyline_drawers::anchoring::Enrollment;
use big_cabinet::keyline_drawers::anchoring::Hosting;
use big_cabinet::keyline_drawers::anchoring::Phase;
use big_cabinet::keyline_drawers::anchoring::hosting::InboundPlan;
use big_cabinet::keyline_drawers::anchoring::hosting::Reason;
use big_cabinet::keyline_drawers::anchoring::hosting::Source;
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::service::PreparedAdmission;
use big_hive::ServingNode;
use sqlite_rs::Database;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::watch;

struct Runtime {
    hive: Arc<Hive>,
    host: Hosting,
    store: Store,
    peers: Peers,
    served: BTreeMap<[u8; 16], Arc<ServingNode<Database>>>,
    plans: BTreeMap<[u8; 16], InboundPlan<big_hive::Connection>>,
    budgets: Vec<watch::Receiver<bool>>,
    mirrors: big_blobs::InventoryMirrors,
    inventories: BTreeMap<[u8; 16], DocId>,
    metadata: BTreeSet<DocId>,
    verified: BTreeMap<[u8; 16], Option<DocId>>,
}

pub(super) fn start(
    node: &crate::peers::Node<'_>,
    peers: Peers,
    rx: mpsc::Receiver<Call>,
) -> StopToken {
    let mut runtime = Runtime {
        hive: Arc::clone(node.hive),
        host: Hosting::new(Arc::clone(node.drawers)),
        store: Store::for_drawers(node.drawers),
        peers,
        served: BTreeMap::new(),
        plans: BTreeMap::new(),
        budgets: Vec::new(),
        mirrors: node.blob_workers.mirrors.clone(),
        inventories: BTreeMap::new(),
        metadata: BTreeSet::new(),
        verified: BTreeMap::new(),
    };
    let (stop, tasks) = StopToken::new();
    let cancel = tasks.clone();
    tasks
        .spawn(async move { runtime.run(rx, cancel).await })
        .expect("new hosting task");
    stop
}

impl Runtime {
    async fn publish(&mut self, row: &Enrollment) -> Result<PreparedAdmission, Error> {
        let admission = self.host.offer(row, now_ms()).await?;
        if !self.served.contains_key(&row.realm) {
            let mut serving = self
                .hive
                .serve(admission.card.id())
                .await
                .map_err(|e| Error::Identity(format!("{e:?}")))?;
            serving.restrict_replication();
            self.mirrors.restrict_mirror(serving.individual().into());
            let serving = Arc::new(serving);
            self.peers.serve(Arc::clone(&serving)).await;
            self.served.insert(row.realm, serving);
        }
        Ok(PreparedAdmission {
            group: admission.group,
            card: crate::peers::encode_contact_card(&admission.card),
            proof: admission
                .proof
                .iter()
                .map(|event| {
                    data_encoding::BASE32_NOPAD
                        .encode(event)
                        .to_ascii_lowercase()
                })
                .collect(),
        })
    }

    fn outcome(&self, row: &Enrollment) -> Outcome {
        match row.phase {
            Phase::Expired => Outcome::Expired,
            Phase::Withdrawn => Outcome::Withdrawn,
            _ => match self.verified.get(&row.id) {
                Some(Some(service)) if row.phase == Phase::Active => Outcome::Active {
                    id: row.id,
                    version: row.version,
                    terms: row.request.clone(),
                    service: service.clone(),
                },
                Some(None) => Outcome::Blocked,
                _ => Outcome::Pending,
            },
        }
    }

    async fn request(
        &mut self,
        caller: [u8; 32],
        req: RequestAnchoring,
    ) -> Result<Reservation, Error> {
        let row = self.store.reserve(caller, &req, now_ms()).await?;
        let offer = if matches!(row.phase, Phase::Withdrawn | Phase::Expired) {
            None
        } else {
            Some(self.publish(&row).await?)
        };
        Ok(Reservation {
            id: row.id,
            terms: req,
            deadline: row.deadline,
            offer,
            outcome: self.outcome(&row),
        })
    }

    async fn remove(&mut self, key: [u8; 16]) {
        let serving = self.served.remove(&key).unwrap();
        let local = Identifier::from(serving.individual());
        self.mirrors
            .permit_mirror(local, None, vec![], serving.replication_slot());
        self.peers.unserve(serving.individual()).await;
        Arc::into_inner(serving)
            .expect("unserved device")
            .shutdown()
            .await;
    }

    async fn refresh(&mut self) -> Option<i64> {
        let rows = self.store.live(now_ms()).await.unwrap();
        let live: BTreeSet<_> = rows.iter().map(|row| row.realm).collect();
        let ended: Vec<_> = self
            .served
            .keys()
            .filter(|id| !live.contains(*id))
            .copied()
            .collect();
        for id in ended {
            let local = Identifier::from(self.served[&id].individual());
            self.remove(id).await;
            if let Some(main) = self.inventories.remove(&id) {
                self.mirrors
                    .deselect_inventory(main, format!("anchor:{local}"))
                    .await
                    .unwrap();
            }
        }
        self.metadata = rows
            .iter()
            .map(|r| r.request.reference.descriptor.clone())
            .collect();
        self.verified.clear();
        let routes = vec![format!(
            "dnode:iroh:{}",
            iroh_tickets::endpoint::EndpointTicket::from(self.peers.addr())
        )];
        for row in &rows {
            if !self.served.contains_key(&row.realm) {
                match self.publish(row).await {
                    Ok(_) => {}
                    Err(Error::Conflict) => continue,
                    Err(err) => panic!("restore hosted identity: {err}"),
                }
            }
            match self.host.reconcile(row, &routes, now_ms()).await {
                Ok(Some(doc)) => {
                    self.verified.insert(row.id, Some(doc));
                }
                Ok(None) if row.phase != Phase::Active => {}
                Ok(None)
                | Err(
                    Error::Standing
                    | Error::Denied
                    | Error::Terms
                    | Error::Capacity
                    | Error::Host(_),
                ) => {
                    self.verified.insert(row.id, None);
                }
                Err(Error::Conflict) => continue,
                Err(err) => panic!("reconcile hosted identity: {err}"),
            }
        }
        self.budgets.clear();
        self.plans.retain(|realm, _| live.contains(realm));
        let pairs = self.peers.live_pairs().borrow().clone();
        let mut groups = BTreeMap::<_, Vec<_>>::new();
        for row in &rows {
            groups.entry(row.realm).or_default().push(row);
        }
        for (realm, group) in groups {
            self.schedule(realm, group, &pairs).await;
        }
        rows.first().map(|row| row.deadline)
    }

    async fn schedule(
        &mut self,
        realm: [u8; 16],
        group: Vec<&Enrollment>,
        pairs: &crate::peers::LivePairs,
    ) {
        let Some(serving) = self.served.get(&realm) else {
            return;
        };
        let local = Identifier::from(serving.individual());
        let mut reasons = Vec::new();
        let mut bytes = 0;
        let mut inventory = None;
        let mut reservation = None;
        let mut bootstrap = 0;
        let mut scope = BTreeSet::new();
        for row in &group {
            let active = self.verified.get(&row.id);
            let objects = match active {
                Some(None) => continue,
                Some(Some(doc)) => match self.host.history(row, local, doc).await {
                    Ok((objects, main)) => {
                        // Reserve the *whole* inventory before any GET. A new pin
                        // cannot borrow space from the previous manifest.
                        let limits = row.request.limits;
                        let Some(pins) = self
                            .mirrors
                            .pin_reservation(
                                &main,
                                limits.objects - objects.len() as u32,
                                limits.bytes,
                            )
                            .await
                            .unwrap()
                        else {
                            self.verified.insert(row.id, None);
                            continue;
                        };
                        inventory = Some(main);
                        bytes = bytes.max(limits.bytes - pins.bytes());
                        reservation = Some(pins);
                        objects
                    }
                    Err(Error::Storage(e)) => panic!("hosted history storage: {e}"),
                    Err(e) => {
                        tracing::debug!(%e,"hosted history unavailable");
                        self.verified.insert(row.id, None);
                        continue;
                    }
                },
                None => {
                    if row.phase == Phase::Active {
                        continue;
                    }
                    let Ok(doc) = document_id(&row.request.reference.descriptor) else {
                        continue;
                    };
                    BTreeSet::from([doc.to_bytes()])
                }
            };
            if active.is_none() {
                bootstrap = bootstrap.max(row.request.limits.bytes);
            }
            scope.extend(objects.iter().copied());
            reasons.push(Reason {
                introducer: active.is_none().then_some(row.request.introducer),
                expires: row.deadline,
                available: true,
                objects,
            });
        }
        let documents = |keys: &BTreeSet<[u8; 32]>| {
            keys.iter()
                .map(|key| document_id(&DocId::new(*key)).unwrap())
                .collect::<Vec<_>>()
        };
        let docs = documents(&scope);
        // Pending reservations can fund only a bootstrap descriptor, never enlarge active terms.
        if inventory.is_none() {
            bytes = bootstrap;
        }
        let mut budget = serving.replication_budget(&docs, bytes).await;
        let blocked = *budget.borrow_and_update();
        if blocked {
            for row in &group {
                self.verified.insert(row.id, None);
            }
            for reason in &mut reasons {
                reason.available = false;
            }
        }
        self.budgets.push(budget);
        let mut sources = Vec::new();
        for ((ours, peer), (direction, session)) in pairs {
            if *ours != local || session.is_closed() || *direction != Direction::Incoming {
                continue;
            }
            let mut standing = BTreeSet::new();
            for &doc in &docs {
                let access = self.hive.standing(doc.into(), &[local, *peer]).await;
                if access.iter().all(Option::is_some) {
                    standing.insert(doc.to_bytes());
                }
            }
            sources.push(Source {
                peer: peer.to_bytes(),
                session: session.clone(),
                incoming: true,
                standing,
            });
        }
        let previous = self.inventories.get(&realm);
        if previous != inventory.as_ref() {
            if let Some(old) = previous {
                self.mirrors
                    .deselect_inventory(old.clone(), format!("anchor:{local}"))
                    .await
                    .unwrap();
            }
            if let Some(main) = inventory.as_ref() {
                self.mirrors
                    .select_inventory(main.clone(), format!("anchor:{local}"))
                    .await
                    .unwrap();
                self.inventories.insert(realm, main.clone());
            } else {
                self.inventories.remove(&realm);
            }
        }
        let eligible = sources
            .iter()
            .filter(|source| {
                inventory
                    .as_ref()
                    .is_some_and(|id| source.standing.contains(&id.to_bytes32().unwrap()))
            })
            .map(|source| source.session.clone())
            .collect();
        self.mirrors.permit_mirror(
            local,
            if blocked { None } else { reservation },
            eligible,
            serving.replication_slot(),
        );
        let plan = self.plans.entry(realm).or_default();
        for change in plan.reconcile(now_ms(), &reasons, &sources) {
            // A concurrent replacement starts closed; its next snapshot
            // acquires afresh. Old sessions cannot clear a replacement.
            serving
                .select_replication(&change.session, &documents(&change.selected))
                .await;
        }
    }

    async fn run(&mut self, mut rx: mpsc::Receiver<Call>, cancel: service_utils_rs::Spawner) {
        let mut pairs = self.peers.live_pairs();
        let mut moves = self.hive.moves();
        let mut commitments = self.store.changes();
        let mut pins = self.mirrors.subscribe_changes();
        let hive = Arc::clone(&self.hive);
        let revisions = async |metadata: &BTreeSet<DocId>| {
            let mut heads = BTreeMap::new();
            for id in metadata {
                if let Ok(doc) = document_id(id) {
                    heads.insert(id.clone(), hive.doc_head_state(&doc).await);
                }
            }
            heads
        };
        loop {
            // Hydrating either metadata document itself wakes the Hub. Only
            // re-open drawers on a certificate or relevant revision change.
            let version = hive.certificate_version().await;
            let before = revisions(&self.metadata).await;
            let deadline = self.refresh().await;
            self.metadata
                .extend(self.verified.values().flatten().cloned());
            let metadata = self.metadata.clone();
            let policy = async {
                loop {
                    moves.changed().await.unwrap();
                    if !metadata.is_empty()
                        && (hive.certificate_version().await != version
                            || revisions(&metadata).await != before)
                    {
                        break;
                    }
                }
            };
            let sleep = async move {
                match deadline {
                    Some(at) => {
                        n0_future::time::sleep(std::time::Duration::from_millis(
                            at.saturating_sub(now_ms()).max(0) as u64,
                        ))
                        .await
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            let mut budgets = std::mem::take(&mut self.budgets);
            tokio::select! {
                biased;
                ()=cancel.cancelled()=>break,
                _=async{ futures::future::select_all(budgets.iter_mut().map(|state|Box::pin(state.changed()))).await }, if !budgets.is_empty()=>{},
                call=rx.recv()=>match call {
                    Some(Call::Reserve(caller,request,reply))=>{
                        let result=self.request(caller,request).await.map_err(refusal);
                        if reply.send(result).is_err(){tracing::trace!("reservation waiter left");}
                    },
                    Some(Call::Complete(caller,query,reply))=>{
                        let result=self.store.status(caller,query.id,now_ms()).await.map(|row|self.outcome(&row)).map_err(refusal);
                        if reply.send(result).is_err(){tracing::trace!("completion waiter left");}
                    },
                    None=>break,
                },
                changed=commitments.changed()=>changed.unwrap(),
                changed=pairs.changed()=>changed.unwrap(),
                changed=pins.changed()=>changed.unwrap(),
                ()=policy=>{},
                ()=sleep=>{},
            }
        }
        while let Some(id) = self.served.keys().next().copied() {
            self.remove(id).await;
        }
    }
}
