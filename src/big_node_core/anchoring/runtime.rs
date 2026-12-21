//! One owner serializes offer publication and grant-driven activation. The peers
//! actor outlives this one, so removing a device closes its sessions first.
use super::*;
use crate::peers::Direction;
use big_cabinet::hive::Hive;
use big_cabinet::hive::document_id;
use big_cabinet::keyline_drawers::anchoring::Enrollment;
use big_cabinet::keyline_drawers::anchoring::Hosting;
use big_cabinet::keyline_drawers::anchoring::Phase;
use big_cabinet_core::DocId;
use big_cabinet_core::drawer::service::PreparedAdmission;
use big_hive::ServingNode;
use sqlite_rs::Database;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

struct Runtime {
    hive: Arc<Hive>,
    host: Hosting,
    store: Store,
    peers: Peers,
    served: BTreeMap<[u8; 16], Arc<ServingNode<Database>>>,
    verified: BTreeMap<[u8; 16], Option<DocId>>,
}

pub(super) fn start(
    node: &crate::peers::Node<'_>,
    peers: Peers,
    rx: mpsc::Receiver<Call>,
) -> StopToken {
    let mut runtime = Runtime {
        hive: node.hive.clone(),
        host: Hosting::new(node.drawers.clone()),
        store: Store::for_drawers(node.drawers),
        peers,
        served: BTreeMap::new(),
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
            let serving = Arc::new(serving);
            self.peers.serve(serving.clone()).await;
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
            self.remove(id).await;
        }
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
        let pairs = self.peers.live_pairs().borrow().clone();
        for ((ours, peer), (direction, connection)) in pairs {
            for (realm, serving) in &self.served {
                if Identifier::from(serving.individual()) != ours {
                    continue;
                }
                let mut docs = Vec::new();
                if direction == Direction::Incoming {
                    for row in rows.iter().filter(|row| {
                        &row.realm == realm && row.request.introducer == peer.to_bytes()
                    }) {
                        if let Some(Some(service)) = self.verified.get(&row.id) {
                            docs.push(document_id(service).unwrap())
                        }
                        if !matches!(self.verified.get(&row.id), Some(None))
                            && let Ok(doc) = document_id(&row.request.reference.descriptor)
                        {
                            docs.push(doc)
                        }
                    }
                }
                // A concurrent replacement starts closed. Its watch update triggers a fresh selection.
                serving.select_replication(&connection, &docs).await;
            }
        }
        rows.first().map(|row| row.deadline)
    }

    async fn run(&mut self, mut rx: mpsc::Receiver<Call>, cancel: service_utils_rs::Spawner) {
        let mut pairs = self.peers.live_pairs();
        let mut moves = self.hive.moves();
        let mut commitments = self.store.changes();
        loop {
            let deadline = self.refresh().await;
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
            tokio::select! {
                biased;
                ()=cancel.cancelled()=>break,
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
                changed=moves.changed()=>changed.unwrap(),
                ()=sleep=>{},
            }
        }
        while let Some(id) = self.served.keys().next().copied() {
            self.remove(id).await;
        }
    }
}
