//! One owner serializes provisioning. The private datum Walk supplies both the
//! initial reasons and their replacements; RPCs are not a polling mechanism. A question that
//! has no answer yet is kept, and answered by the reconciliation that settles it.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

use big_cabinet::hive::Hive;
use big_cabinet::hive::document_id;
use big_cabinet::keyline_drawers::anchoring::AgreementChange;
use big_cabinet::keyline_drawers::anchoring::Enrollment;
use big_cabinet::keyline_drawers::anchoring::Error;
use big_cabinet::keyline_drawers::anchoring::Hosting;
use big_cabinet::keyline_drawers::anchoring::Phase;
use big_cabinet::keyline_drawers::anchoring::Store;
use big_cabinet::keyline_drawers::anchoring::hosting::InboundPlan;
use big_cabinet::keyline_drawers::anchoring::hosting::Reason;
use big_cabinet::keyline_drawers::anchoring::hosting::Source;
use big_cabinet::keyline_drawers::anchoring::observe_agreements;
use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::Outcome;
use big_cabinet_core::anchoring::RequestAnchoring;
use big_cabinet_core::anchoring::Reservation;
use big_cabinet_core::drawer::service::PreparedAdmission;
use big_hive::ServingNode;
use keyhive_crypto::identifier::Identifier;
use service_utils_rs::StopToken;
use sqlite_rs::Database;
use tokio::sync::mpsc;
use tokio::sync::watch;

use super::Call;
use super::now_ms;
use super::refusal;
use crate::peers::Peers;

mod agreements;
use agreements::Agreements;

mod discovery;

mod realm;
use realm::Coverage;
use realm::Work;

mod subscriptions;
#[cfg(test)]
mod tests;

type Realm = [u8; 16];
type Key = ([u8; 32], [u8; 16]);

/// The longest a question is kept, whatever its caller allows.
const MAX_WAIT_MS: u32 = 30_000;
/// The questions kept at once. One past them is answered as things stand.
const MAX_WAITING: usize = 1024;

fn key(row: &Enrollment) -> Key {
    (row.caller, row.id)
}

struct Runtime {
    hive: Arc<Hive>,
    host: Hosting,
    store: Store,
    peers: Peers,
    mirrors: big_blobs::InventoryMirrors,
    agreements: Agreements,
    realms: BTreeMap<Realm, Work>,
    /// Questions with no answer yet, each with when it is answered regardless.
    waiting: Vec<(i64, Call)>,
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
        mirrors: node.blob_workers.mirrors.clone(),
        agreements: Agreements::default(),
        realms: BTreeMap::new(),
        waiting: Vec::new(),
    };
    let drawers = Arc::clone(node.drawers);
    let (tx, changes) = mpsc::channel(32);
    let (stop, tasks) = StopToken::new();
    let cancel = tasks.clone();
    tasks
        .spawn(async move {
            observe_agreements(drawers, tx, cancel.cancelled())
                .await
                .unwrap();
        })
        .expect("new agreement observer");
    let cancel = tasks.clone();
    tasks
        .spawn(async move { runtime.run(rx, changes, cancel).await })
        .expect("new hosting task");
    stop
}

impl Runtime {
    async fn publish(&mut self, row: &Enrollment) -> Result<(), Error> {
        if self.realms.contains_key(&row.realm) {
            return Ok(());
        }
        let admission = self.host.offer(row, now_ms()).await?;
        let mut serving = self
            .hive
            .serve(admission.card.id())
            .await
            .map_err(|e| Error::Identity(format!("{e:?}")))?;
        serving.restrict_replication();
        self.mirrors.restrict_mirror(serving.individual().into());
        let serving = Arc::new(serving);
        self.peers.serve(Arc::clone(&serving)).await;
        let offer = PreparedAdmission {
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
        };
        self.realms.insert(row.realm, Work::new(serving, offer));
        Ok(())
    }

    fn outcome(&self, row: &Enrollment) -> Outcome {
        match row.phase {
            Phase::Expired => Outcome::Expired,
            Phase::Withdrawn => Outcome::Withdrawn,
            Phase::Active | Phase::Reserved => self
                .realms
                .get(&row.realm)
                .map_or(Outcome::Pending, |work| work.outcome(row)),
        }
    }

    async fn request(
        &mut self,
        caller: [u8; 32],
        req: RequestAnchoring,
    ) -> Result<Reservation, Error> {
        let mut row = self.store.reserve(caller, &req, now_ms()).await?;
        let offer = if matches!(row.phase, Phase::Withdrawn | Phase::Expired) {
            None
        } else {
            self.publish(&row).await?;
            let offer = self.realms[&row.realm].offer.clone();
            // A concurrent withdrawal can win between publication and binding.
            // Reap even a newly served device if it then has no live reasons.
            row = self
                .store
                .bind(&row, offer.group, now_ms())
                .await
                .inspect_err(|_| {
                    self.agreements.dirty.insert(row.realm);
                })?;
            if self.agreements.current(key(&row)) == Some(&row) {
                // A retry can race the global manifest notification. Check only
                // this realm's headroom; don't republish or reverify the offer.
                self.realms
                    .get_mut(&row.realm)
                    .unwrap()
                    .pins_changed(&self.mirrors)
                    .await;
            }
            Some(offer)
        };
        let response = Reservation {
            id: row.id,
            terms: req,
            deadline: row.deadline,
            offer,
            outcome: self.outcome(&row),
        };
        self.agreements.apply(key(&row), Some(row));
        Ok(response)
    }

    async fn call(&mut self, call: Call) {
        let wait = match &call {
            Call::Discover(_, ask, _) => ask.wait_ms,
            Call::Complete(_, ask, _) => ask.wait_ms,
            Call::Reserve(..) => 0,
        };
        let until = now_ms() + i64::from(wait.min(MAX_WAIT_MS));
        self.answer(until, call).await;
    }

    /// Replies to `call`, or keeps it while the answer is "not yet" and `until` has not passed.
    async fn answer(&mut self, until: i64, call: Call) {
        let keep = self.waiting.len() < MAX_WAITING && now_ms() < until;
        match call {
            Call::Discover(caller, ask, reply) => {
                let result = self.discover(caller).await.map_err(refusal);
                if keep && matches!(&result, Ok(found) if found.cards.is_empty()) {
                    self.waiting
                        .push((until, Call::Discover(caller, ask, reply)));
                } else if reply.send(result).is_err() {
                    tracing::trace!("discovery waiter left");
                }
            }
            Call::Reserve(caller, request, reply) => {
                let result = self.request(caller, request).await.map_err(refusal);
                if reply.send(result).is_err() {
                    tracing::trace!("reservation waiter left");
                }
            }
            Call::Complete(caller, ask, reply) => {
                let row = self.store.status(caller, ask.id, now_ms()).await;
                // Until its grants arrive a reservation is pending, or blocked for the lack of
                // them. An active agreement is blocked by its limits, which waiting won't lift.
                let unsettled = matches!(&row, Ok(row) if row.phase == Phase::Reserved);
                let result = row.map(|row| self.outcome(&row)).map_err(refusal);
                let open = matches!(&result, Ok(Outcome::Pending | Outcome::Blocked));
                if keep && unsettled && open {
                    self.waiting
                        .push((until, Call::Complete(caller, ask, reply)));
                } else if reply.send(result).is_err() {
                    tracing::trace!("completion waiter left");
                }
            }
        }
    }

    /// Asks the kept questions again: all of them once a realm was reconciled, which is what
    /// changes an answer, and otherwise those out of time.
    async fn ask_again(&mut self, reconciled: bool) {
        let now = now_ms();
        for (until, call) in std::mem::take(&mut self.waiting) {
            if !call.awaited() {
                continue;
            }
            if reconciled || until <= now {
                self.answer(until, call).await;
            } else {
                self.waiting.push((until, call));
            }
        }
    }

    async fn current_row(&self, id: Key) -> Result<Option<Enrollment>, Error> {
        // The index can lag a bind, activation or deletion. Always read current
        // authority, even for a tombstone that may already have been replaced.
        match self.store.status(id.0, id.1, now_ms()).await {
            Ok(row) => Ok(Some(row)),
            Err(Error::Denied | Error::Conflict | Error::Terms | Error::Standing) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn reload(&mut self, id: Key) {
        let row = self.current_row(id).await.expect("read hosted agreement");
        self.agreements.apply(id, row);
    }

    async fn remove(&mut self, realm: Realm) {
        let Some(mut work) = self.realms.remove(&realm) else {
            return;
        };
        work.close(&self.mirrors).await;
        // The peers actor outlives this one and closes sessions before it
        // releases the device. Nothing else should hold a serving handle.
        self.peers.unserve(work.serving.individual()).await;
        Arc::into_inner(work.serving)
            .expect("unserved device")
            .shutdown()
            .await;
    }

    async fn verify(&mut self, row: &Enrollment, routes: &[String]) -> Result<Coverage, Error> {
        let id = row.realm;
        self.publish(row).await?;
        let work = self.realms.get_mut(&id).unwrap();
        work.metadata
            .track(&self.hive, &row.request.reference.descriptor)
            .await;
        // Resume a crash between founding the proxy and persisting its binding.
        let bound;
        let row = if row.phase == Phase::Reserved {
            bound = self.store.bind(row, work.offer.group, now_ms()).await?;
            &bound
        } else {
            row
        };
        let term = self.agreements.term(row);
        let Some(service) = self.host.reconcile(row, routes, now_ms(), term).await? else {
            return Ok(if row.phase == Phase::Reserved {
                Coverage::Bootstrap
            } else {
                Coverage::Denied
            });
        };
        work.metadata.track(&self.hive, &service).await;
        let (objects, main) = self.host.history(row, work.local(), &service).await?;
        Ok(Coverage::verified(row, service, objects, main))
    }

    async fn reconcile(&mut self, realm: Realm) {
        let group = self.agreements.group(realm);
        if group.is_empty() {
            // Revoke live service before waiting on a private writer or the
            // announcement edit. Expiry doesn't wait for metadata cleanup.
            self.remove(realm).await;
            self.host
                .retire(realm, now_ms())
                .await
                .expect("retire unbacked announcement");
            return;
        }
        let routes = [format!(
            "dnode:iroh:{}",
            iroh_tickets::endpoint::EndpointTicket::from(self.peers.addr())
        )];
        let mut reasons = BTreeMap::new();
        for mut row in group {
            let coverage = match self.verify(&row, &routes).await {
                Ok(coverage) => coverage,
                Err(Error::Conflict) => {
                    self.reload(key(&row)).await;
                    continue;
                }
                Err(
                    Error::Standing
                    | Error::Denied
                    | Error::Terms
                    | Error::Capacity
                    | Error::Host(_),
                ) => Coverage::Denied,
                Err(err) => panic!("reconcile hosted identity: {err}"),
            };
            if row.phase == Phase::Reserved && matches!(coverage, Coverage::Active { .. }) {
                // Activation changed both the deadline and the maximum term
                // that the next agreement may announce. Don't await index lag.
                self.reload(key(&row)).await;
                let Some(current) = self.agreements.current(key(&row)) else {
                    continue;
                };
                if current.realm != realm || current.phase != Phase::Active {
                    continue;
                }
                row = current.clone();
            }
            tracing::debug!(phase = ?row.phase, coverage = coverage.name(), "hosted agreement reconciled");
            reasons.insert(key(&row), (row, coverage));
        }
        if let Some(work) = self.realms.get_mut(&realm) {
            work.reasons = reasons;
            work.watch_authority(&self.hive).await;
            work.incoming(&self.peers.live_pairs().borrow());
            work.fund(&self.mirrors).await;
            work.select(&self.hive, &self.mirrors).await;
        }
    }
}
