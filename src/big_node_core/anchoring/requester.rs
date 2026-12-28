//! Each job re-reads the current agreement. No call holds the configuration
//! lock across a network wait. One slow or unreachable host cannot stall others.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use big_automata::kit::calls::Pool;
use big_cabinet::hive::Hive;
use big_cabinet::keyline_drawers::anchoring::observe_agreements;
use big_cabinet::keyline_drawers::host::KeylineDrawers;
use big_cabinet_core::dnode::DnodeAddress;
use big_hive::certificates::Touched;

use super::*;
use crate::peers::decode_contact_card;

type Key = ([u8; 32], [u8; 16]);

/// Agreements worked on at once. Most of that time is a host keeping our question
/// ([`ANSWER_WAIT`]), so this bounds the calls open, not the work.
const MAX_RUNNING: usize = 32;

struct Worker {
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    peers: Peers,
    store: Store,
}

pub(crate) fn start_requester(node: &crate::peers::Node<'_>, peers: Peers) -> StopToken {
    let worker = Worker {
        drawers: Arc::clone(node.drawers),
        hive: Arc::clone(node.hive),
        peers,
        store: Store::for_drawers(node.drawers),
    };
    let (stop, tasks) = StopToken::new();
    let cancel = tasks.clone();
    tasks
        .spawn(async move {
            tokio::select! {
                () = cancel.cancelled() => (),
                result = worker.run() => result.unwrap(),
            }
        })
        .expect("new requester task");
    stop
}

#[derive(Default)]
struct Schedule {
    ready: BTreeSet<Key>,
    // Local certificate changes require a standing check, not an RPC. Replay,
    // private edits and changed sessions also refresh the host's last answer.
    refresh: BTreeSet<Key>,
    running: BTreeSet<Key>,
    failures: BTreeMap<Key, u32>,
    due: BTreeSet<(i64, Key)>,
    deadlines: BTreeMap<Key, i64>,
    affected: BTreeMap<[u8; 32], BTreeSet<Key>>,
    subjects: BTreeMap<Key, Vec<[u8; 32]>>,
}

impl Schedule {
    fn track(&mut self, key: Key, subjects: Vec<[u8; 32]>) {
        if let Some(old) = self.subjects.remove(&key) {
            for subject in old {
                let keys = self.affected.get_mut(&subject).unwrap();
                keys.remove(&key);
                if keys.is_empty() {
                    self.affected.remove(&subject);
                }
            }
        }
        if !subjects.is_empty() {
            for &subject in &subjects {
                self.affected.entry(subject).or_default().insert(key);
            }
            self.subjects.insert(key, subjects);
        }
    }
    fn wake(&mut self, subject: Identifier) {
        self.ready.extend(
            self.affected
                .get(&subject.to_bytes())
                .into_iter()
                .flatten()
                .copied(),
        );
    }
    fn deadline(&mut self, key: Key, at: Option<i64>) {
        if let Some(old) = self.deadlines.remove(&key) {
            self.due.remove(&(old, key));
        }
        if let Some(at) = at {
            self.deadlines.insert(key, at);
            self.due.insert((at, key));
        }
    }
    fn finish(&mut self, key: Key, retry: bool, expires: Option<i64>) {
        assert!(self.running.remove(&key));
        if retry {
            let failures = self.failures.entry(key).or_default();
            let retry_at = now_ms() + (250_i64 << (*failures).min(7));
            *failures = failures.saturating_add(1);
            self.deadline(key, Some(expires.map_or(retry_at, |at| at.min(retry_at))));
        } else {
            self.failures.remove(&key);
            self.deadline(key, expires);
        }
    }
}

impl Worker {
    async fn run(&self) -> Res<()> {
        let (tx, mut changes) = mpsc::channel(32);
        let observe = observe_agreements(Arc::clone(&self.drawers), tx, std::future::pending());
        tokio::pin!(observe);
        // Poll database readers independently from the call pool. A reader
        // can be suspended holding the last database lease; do not wait for a
        // second lease from a select branch while the first cannot progress.
        let (cert_tx, mut certs) = mpsc::channel(4);
        let mut moves = self.hive.moves();
        let mut cursor = self.hive.certificates_after(0, 1).await.head;
        let certificates = async {
            loop {
                moves.changed().await.expect("Hive outlives requester");
                loop {
                    let page = self.hive.certificates_after(cursor, 64).await;
                    cursor = page.through(64);
                    let mut touched = BTreeSet::new();
                    for entry in page.entries {
                        match entry.touched {
                            Touched::Delegation { subject, audience } => {
                                touched.extend([subject, audience])
                            }
                            Touched::Revocation {
                                subject: Some(subject),
                                ..
                            } => {
                                touched.insert(subject);
                            }
                            Touched::Revocation { subject: None, .. } => (),
                        }
                    }
                    if !touched.is_empty() {
                        cert_tx
                            .send(touched)
                            .await
                            .expect("requester owns both ends");
                    }
                    if cursor >= page.head {
                        break;
                    }
                }
            }
        };
        tokio::pin!(certificates);
        let mut queue = Schedule::default();
        let mut pairs = self.peers.live_pairs();
        let mut previous = pairs.borrow_and_update().clone();
        let mut calls = Pool::default();
        loop {
            let now = now_ms();
            while let Some(&(at, key)) = queue.due.first()
                && at <= now
            {
                queue.deadline(key, None);
                queue.ready.insert(key);
            }
            while queue.running.len() < MAX_RUNNING
                && let Some(&key) = queue.ready.difference(&queue.running).next()
            {
                queue.ready.remove(&key);
                queue.running.insert(key);
                let refresh = queue.refresh.remove(&key) || queue.failures.contains_key(&key);
                calls.extend([self.reconcile(key, refresh)]);
            }
            let next = queue.due.first().copied();
            let wait = async move {
                if let Some((at, _)) = next {
                    n0_future::time::sleep(Duration::from_millis((at - now_ms()).max(0) as u64))
                        .await;
                } else {
                    std::future::pending().await
                }
            };
            tokio::select! {
                result = &mut observe => { result?; unreachable!("agreement reader stopped") },
                Some(page) = changes.recv() => {
                    if let big_sync_core::revisioned_store::RevisionRead::Entries { entries, .. } = page {
                        for change in entries.into_iter().filter(|change| !change.host) {
                            let key = (change.counterparty, change.id);
                            queue.ready.insert(key);
                            queue.refresh.insert(key);
                        }
                    }
                }
                changed = pairs.changed() => {
                    changed.expect("peers outlive requester");
                    let current = pairs.borrow_and_update();
                    // A watch can coalesce removal and replacement of a pair.
                    // Recheck only agreements using the changed remote identity.
                    for pair in previous.keys().chain(current.keys()) {
                        if previous.get(pair) != current.get(pair)
                            && let Some(keys) = queue.affected.get(&pair.1.to_bytes())
                        {
                            queue.ready.extend(keys);
                            queue.refresh.extend(keys);
                        }
                    }
                    previous.clone_from(&current);
                }
                () = wait => (),
                () = &mut certificates => unreachable!("certificate reader stopped"),
                Some(touched) = certs.recv() => {
                    for subject in touched {queue.wake(subject);}
                    // A first read may have seen a grant just before revocation,
                    // before its reverse dependencies have even been installed.
                    queue.ready.extend(queue.running.iter().filter(|key| !queue.subjects.contains_key(*key)).copied());
                }
                (key,subjects,expires,result) = calls.next() => {
                    queue.track(key,subjects);
                    let retry = match result {
                        Ok(retry) => retry,
                        Err(error) => {
                            tracing::debug!(%error, "anchorship awaiting convergence");
                            true
                        }
                    };
                    queue.finish(key,retry,expires);
                }
            }
        }
    }

    async fn reconcile(
        &self,
        key: Key,
        refresh: bool,
    ) -> (Key, Vec<[u8; 32]>, Option<i64>, Res<bool>) {
        let mut subjects = BTreeSet::new();
        let mut expires = None;
        let mut placed = false;
        let result = async {
            let (host, id) = key;
            let Some(record) = self.store.get(id, host, Side::Requester).await? else {
                return Ok(false);
            };
            if !matches!(record.status, Status::Requested | Status::Active)
                || record.expires_at <= Timestamp::now()
            {
                return Ok(false);
            }
            expires = Some(record.expires_at.as_millisecond());
            subjects.extend([record.drawer.drawer.node().0, record.introducer.0]);
            if let Some(member) = record.member {
                subjects.insert(member.0);
            }
            let drawer = self.store.requester_drawer(&record).await?;
            subjects.extend(drawer.descriptor().roles.iter().map(|role| role.node.0));
            if drawer.acting().device.to_bytes() != record.introducer.0 {
                return Ok(false);
            }
            let addresses = self.store.addresses(&record).await?;
            if addresses.is_empty() {
                return Ok(false);
            }
            if record.member.is_some() {
                let routes = addresses.iter().map(|(_, a)| a.clone()).collect();
                if record.status == Status::Requested
                    && let Some(deadline) = Store::reservation_deadline(&record)
                    && deadline > Timestamp::now()
                {
                    expires = Some(deadline.min(record.expires_at).as_millisecond());
                }
                match self.store.place_request(id, &record, routes).await {
                    Ok(device) => {
                        subjects.insert(device.to_bytes());
                        placed = true;
                    }
                    Err(Error::Standing) => {
                        // Losing a grant stops placement immediately. It doesn't
                        // tell us whether the host accepted or expired the offer.
                        self.store.forget_request(host, id);
                    }
                    Err(error) => return Err(error.into()),
                }
                if record.status == Status::Active && !refresh {
                    return Ok(false);
                }
            } else if record.status != Status::Requested {
                return Ok(false);
            }
            let mut last = None;
            for (card, DnodeAddress::Iroh(address)) in addresses {
                let Ok(ticket) = address.parse::<iroh_tickets::endpoint::EndpointTicket>() else {
                    continue;
                };
                let to = NodeTicket {
                    addr: ticket.endpoint_addr().clone(),
                    card,
                };
                // Peers owns the bounded physical dial. Abandoning the caller
                // sooner would leave the pair occupied for the next address.
                match self.enroll(to, id, &record).await {
                    Ok(retry) => return Ok(retry),
                    Err(error) => last = Some(error),
                }
            }
            Err(last.unwrap_or_else(|| eyre::eyre!("no usable node address")))
        }
        .await;
        // Drawer or address reads can fail after a previous successful pass,
        // e.g. when the local member loses descriptor access. Fail closed on
        // those reads, but keep a verified reason across RPC/coverage failures.
        if !placed {
            self.store.forget_request(key.0, key.1);
        }
        (key, subjects.into_iter().collect(), expires, result)
    }

    async fn enroll(&self, to: NodeTicket, id: [u8; 16], record: &Anchorship) -> Res<bool> {
        let request = RequestAnchoring {
            request: id,
            reference: record.drawer.clone(),
            introducer: record.introducer.0,
            expires_at_ms: record.expires_at.as_millisecond(),
            limits: record.limits,
        };
        let peer = self.peers.connect(to.clone()).await?;
        // A concurrent caller can already be dialing this pair. Its slot is
        // not an authenticated session, and cannot authorize an RPC yet.
        let local = self.peers.node_ticket().card.id().into();
        eyre::ensure!(
            self.peers
                .live_pairs()
                .borrow()
                .contains_key(&(local, peer)),
            "administrative session not ready"
        );
        let outcome = if record.member.is_none() {
            let reservation = match n0_future::time::timeout(
                Duration::from_secs(15),
                self.peers.anchor_request(to, request.clone()),
            )
            .await?
            {
                Ok(reservation) => reservation,
                Err(service_utils_rs::ClientError::Method(
                    AnchoringError::Terms | AnchoringError::Conflict,
                )) => {
                    // Another attempt with these same immutable terms cannot
                    // succeed. Capacity and transport failures can change.
                    self.store.advance(id, record, Status::Ended, None).await?;
                    return Ok(false);
                }
                Err(error) => return Err(error.into()),
            };
            eyre::ensure!(
                reservation.terms == request && reservation.id == id,
                "host changed terms"
            );
            if !matches!(reservation.outcome, Outcome::Withdrawn | Outcome::Expired) {
                eyre::ensure!(reservation.deadline > now_ms(), "expired reservation");
                let offer = reservation.offer.ok_or(Error::Terms)?;
                eyre::ensure!(
                    offer.proof.len() <= 64
                        && offer.card.len() <= 16384
                        && offer.proof.iter().map(String::len).sum::<usize>() <= 192 * 1024,
                    "oversized realm proof"
                );
                let card = decode_contact_card(&offer.card)?;
                let proof = offer
                    .proof
                    .iter()
                    .map(|e| data_encoding::BASE32_NOPAD.decode(e.to_ascii_uppercase().as_bytes()))
                    .collect::<Result<Vec<_>, _>>()?;
                let admission = big_cabinet::keyline_drawers::host::Admission {
                    group: offer.group,
                    card,
                    proof,
                };
                self.store
                    .advance(
                        id,
                        record,
                        Status::Requested,
                        Some((&admission, reservation.deadline)),
                    )
                    .await?;
                // The resulting signed move, not this RPC, triggers the grant.
                return Ok(false);
            }
            reservation.outcome
        } else {
            self.peers.anchor_complete(to, id, ANSWER_WAIT).await?
        };
        let status = match outcome {
            Outcome::Pending | Outcome::Blocked => return Ok(record.status == Status::Requested),
            Outcome::Active {
                id: accepted,
                terms,
                service,
                ..
            } => {
                eyre::ensure!(
                    accepted == id
                        && terms == request
                        && big_cabinet::hive::document_id(&service).is_ok(),
                    "invalid activation"
                );
                Status::Active
            }
            Outcome::Expired | Outcome::Withdrawn => Status::Ended,
        };
        if status != record.status {
            self.store.advance(id, record, status, None).await?;
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subject(byte: u8) -> Identifier {
        Identifier::from_bytes(
            ed25519_dalek::SigningKey::from_bytes(&[byte; 32])
                .verifying_key()
                .to_bytes(),
        )
        .unwrap()
    }

    #[test]
    fn reordered_hints_collapse_and_retarget_only_the_current_dependencies() {
        let mut schedule = Schedule::default();
        let a = ([1; 32], [5; 16]);
        let b = ([2; 32], [5; 16]);
        let old = subject(1);
        let next = subject(2);
        let common = subject(3);
        schedule.track(a, vec![old.to_bytes(), common.to_bytes()]);
        schedule.track(b, vec![common.to_bytes()]);
        schedule.wake(next);
        assert!(schedule.ready.is_empty());
        schedule.running.insert(a);
        for _ in 0..100 {
            schedule.wake(old);
        }
        assert_eq!(schedule.ready, BTreeSet::from([a]));
        assert!(
            schedule
                .ready
                .difference(&schedule.running)
                .next()
                .is_none()
        );
        schedule.track(a, vec![next.to_bytes()]);
        schedule.finish(a, false, Some(20));
        assert_eq!(schedule.ready.pop_first(), Some(a), "a second pass is owed");
        schedule.wake(old);
        assert!(schedule.ready.is_empty());
        schedule.wake(common);
        assert_eq!(schedule.ready.pop_first(), Some(b));
        schedule.track(a, vec![]);
        schedule.wake(next);
        assert!(schedule.ready.is_empty());
        assert_eq!(schedule.affected.len(), 1);
    }

    #[test]
    fn one_deadline_per_agreement_and_no_retry_past_term() {
        let mut schedule = Schedule::default();
        let key = ([1; 32], [5; 16]);
        schedule.running.insert(key);
        schedule.finish(key, true, Some(1));
        assert_eq!(schedule.due, BTreeSet::from([(1, key)]));
        schedule.running.insert(key);
        schedule.finish(key, false, Some(5));
        assert_eq!(schedule.due, BTreeSet::from([(5, key)]));
        assert!(schedule.failures.is_empty());
        schedule.running.insert(key);
        schedule.finish(key, false, None);
        assert!(schedule.due.is_empty());
        assert!(schedule.deadlines.is_empty());
    }
}
