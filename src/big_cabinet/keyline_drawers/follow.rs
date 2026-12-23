//! Keeping the node interested in what its drawers list (ADR 073) and in the manager metadata,
//! invite drawers, and incoming usher bid documents of its managed invites (ADR 077), and driving
//! the local Dialer over the durable invite demands those facts justify (ADR 083, ADR 085).

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::btree_map::Entry;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::DocId;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::Standing;
use big_hive::Interest;
use big_hive::Subject;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use sqlite_rs::Database;
use tokio::sync::broadcast::error::RecvError;
use tokio::task::JoinSet;

use super::dialer::Dialer;
use super::dialer::DialerPolicy;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::invite_demands;
use crate::hive::Hive;

#[cfg(test)]
mod tests;

const MAX_DIALS: usize = 8;

struct Following {
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    /// The hive syncs as a particular individual. Two drawers listing the same doc
    /// need independent leases, even though the local document machine is shared.
    held: BTreeMap<(DrawerId, IndividualId), DrawerInterests>,
    /// Public member lists, manager metadata, invite drawers and usher bids.
    metadata: BTreeMap<(IndividualId, DocId), Interest<Database>>,
}

struct DrawerInterests {
    _descriptor: Interest<Database>,
    docs: BTreeMap<DocId, Interest<Database>>,
}

async fn want(hive: &Arc<Hive>, device: IndividualId, doc: &DocId) -> Interest<Database> {
    let document = crate::hive::document_id(doc).expect("a followed doc id is a document id");
    hive.interest(device, Subject::Document(document))
        .await
        .expect("the hive outlives the follower")
}

impl Following {
    fn new(drawers: Arc<KeylineDrawers>, hive: Arc<Hive>) -> Self {
        Self {
            drawers,
            hive,
            held: BTreeMap::new(),
            metadata: BTreeMap::new(),
        }
    }

    async fn devices(&self) -> Result<BTreeMap<DrawerId, IndividualId>, HostError> {
        Ok(self
            .drawers
            .realm_entries()
            .await?
            .into_iter()
            .map(|entry| (entry.realm.drawer, entry.realm.device))
            .collect())
    }

    async fn refresh_metadata(&mut self) -> Result<(), HostError> {
        let wanted: BTreeSet<(IndividualId, DocId)> = self
            .drawers
            .metadata_interests()
            .await?
            .into_iter()
            .collect();
        self.metadata.retain(|key, _| wanted.contains(key));
        for key in wanted {
            if let Entry::Vacant(slot) = self.metadata.entry(key) {
                let (who, doc) = slot.key();
                let interest = want(&self.hive, *who, doc).await;
                slot.insert(interest);
            }
        }
        Ok(())
    }

    /// Reads every drawer and settles the interests on what they list now.
    async fn everything(&mut self) -> Result<(), HostError> {
        let views = self.drawers.list_drawers().await?;
        let devices = self.devices().await?;
        let mut held = BTreeSet::new();
        for view in views {
            if view.standing == Standing::Lapsed {
                continue;
            }
            let drawer = view.drawer.drawer;
            let Some(&device) = devices.get(&drawer) else {
                // The realm was dismissed after the listing was read.
                continue;
            };
            held.insert((drawer, device));
            let interests = match self.held.entry((drawer, device)) {
                Entry::Occupied(slot) => slot.into_mut(),
                Entry::Vacant(slot) => slot.insert(DrawerInterests {
                    _descriptor: want(&self.hive, device, &view.drawer.descriptor).await,
                    docs: BTreeMap::new(),
                }),
            };
            let wanted: BTreeSet<_> = view
                .docs
                .into_iter()
                .filter(|entry| entry.state == EntryState::Listed)
                .map(|entry| entry.doc)
                .collect();
            interests.docs.retain(|doc, _| wanted.contains(doc));
            for doc in wanted {
                if let Entry::Vacant(slot) = interests.docs.entry(doc) {
                    let interest = want(&self.hive, device, slot.key()).await;
                    slot.insert(interest);
                }
            }
        }
        self.held.retain(|key, _| held.contains(key));
        self.refresh_metadata().await
    }

    /// Settles the docs a commit of the listing named.
    async fn moved(&mut self, moved: &[DocId]) -> Result<(), HostError> {
        let held = self.drawers.held_drawers().await?;
        let devices = self.devices().await?;
        if held.len() != self.held.len()
            || held.iter().any(|reference| {
                devices
                    .get(&reference.drawer)
                    .is_none_or(|device| !self.held.contains_key(&(reference.drawer, *device)))
            })
        {
            return self.everything().await;
        }
        let listing = self.drawers.listing();
        // One revocation can move several rows for the same doc. Reconcile it once.
        for doc in moved.iter().collect::<BTreeSet<_>>() {
            let visible = listing.drawers_listing(doc).await?;
            for (&(drawer, device), interests) in &mut self.held {
                // Visibility also includes lapsed rows kept for display until dismissed.
                if visible.contains(&drawer) && listing.is_listed(drawer, doc).await? {
                    if !interests.docs.contains_key(doc) {
                        let interest = want(&self.hive, device, doc).await;
                        interests.docs.insert(doc.clone(), interest);
                    }
                } else {
                    interests.docs.remove(doc);
                }
            }
        }
        self.refresh_metadata().await
    }
}

/// Reconcile the durable invite demands into `dialer` and spawn the attempts now due. A demand
/// stays active until the fact that justifies it is gone; a connection alone retires nothing.
async fn pump_dialer(
    drawers: &Arc<KeylineDrawers>,
    dialer: &mut Dialer,
    refresh_metadata: bool,
    attempts: &mut JoinSet<(String, u64, Result<(), String>)>,
) -> Result<(), HostError> {
    if refresh_metadata {
        dialer.reconcile(invite_demands(drawers).await?, Timestamp::now());
    }
    let now = Timestamp::now();
    drawers.anchor_demands.drain(dialer, now);
    for attempt in dialer.flush_up_to(now, MAX_DIALS.saturating_sub(attempts.len())) {
        let net = Arc::clone(drawers.invite_net());
        attempts.spawn(async move {
            let result = net
                .connect_individual(
                    &attempt.contact.addresses,
                    attempt.local,
                    &attempt.contact.card,
                )
                .await;
            (attempt.id, attempt.incarnation, result)
        });
    }
    Ok(())
}

/// Follows the drawers this node's realms stand in and drives the local Dialer until `cancelled`.
pub async fn follow(
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    cancelled: impl Future<Output = ()>,
) -> Result<(), HostError> {
    tokio::select! {
        result = super::anchoring::discover(Arc::clone(&drawers), std::future::pending()) => result,
        result = drive(Arc::clone(&drawers), hive, cancelled) => result,
    }
}

// Discovery has its own reader. Keep polling it even while the listing driver
// is queued for a database lease that the reader may currently hold.
async fn drive(
    drawers: Arc<KeylineDrawers>,
    hive: Arc<Hive>,
    cancelled: impl Future<Output = ()>,
) -> Result<(), HostError> {
    tokio::pin!(cancelled);
    let mut moves = drawers.listing().subscribe_moves();
    let mut hive_moves = hive.moves();
    let mut following = Following::new(Arc::clone(&drawers), hive);
    let wake = Arc::clone(&drawers.dialer_wake);
    let mut dialer = Dialer::new(DialerPolicy::default());
    let mut attempts = JoinSet::new();
    let mut refresh = true;
    following.everything().await?;
    loop {
        pump_dialer(&drawers, &mut dialer, refresh, &mut attempts).await?;
        refresh = false;
        // Wait for input or the next policy deadline; with no deadline only a fact change, dial
        // outcome or owner wake can move the Dialer.
        // At capacity the next completion is the wake. An overdue reason
        // waiting for a slot must not turn the timer into a busy loop.
        let deadline = if attempts.len() < MAX_DIALS {
            dialer.next_deadline(Timestamp::now())
        } else {
            None
        };
        let sleep = async move {
            match deadline {
                Some(at) => {
                    let remaining = at
                        .as_millisecond()
                        .saturating_sub(Timestamp::now().as_millisecond())
                        .max(0);
                    tokio::time::sleep(Duration::from_millis(
                        u64::try_from(remaining).unwrap_or(u64::MAX),
                    ))
                    .await;
                }
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(sleep);
        tokio::select! {
            biased;
            () = &mut cancelled => {
                attempts.abort_all();
                while attempts.join_next().await.is_some() {}
                return Ok(());
            }
            () = drawers.anchor_demands.wake.notified() => {}
            () = wake.notified() => refresh = true,
            Some(outcome) = attempts.join_next(), if !attempts.is_empty() => match outcome {
                Ok((id, incarnation, result)) => {
                    if let Err(error) = &result {
                        tracing::debug!(%id, %error, "invite dial failed; backing off");
                    }
                    if !dialer.complete(&id, incarnation, Timestamp::now(), result.is_ok()) {
                        tracing::trace!(%id, "ignoring stale invite dial outcome");
                    }
                }
                Err(error) if error.is_panic() => std::panic::resume_unwind(error.into_panic()),
                Err(error) => {
                    unreachable!("dial tasks are not aborted while the follower runs: {error}")
                }
            },
            batch = moves.recv() => { refresh = true; match batch {
                Ok(moved) => following.moved(&moved).await?,
                Err(RecvError::Lagged(_)) => following.everything().await?,
                Err(RecvError::Closed) => unreachable!("the listing outlives the follower"),
            }},
            changed = hive_moves.changed() => {
                refresh = true;
                changed.expect("the hive outlives the follower");
                drawers.listing().catch_up().await?;
                drawers.follow_admitted().await?;
                following.everything().await?;
            }
            () = &mut sleep => {}
        }
    }
}
