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
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteRecord;
use big_hive::Interest;
use big_hive::Subject;
use big_hive::certificates::Touched;
use jiff::Timestamp;
use keyhive_core::principal::individual::id::IndividualId;
use keyhive_crypto::identifier::Identifier;
use n0_future::task::JoinSet;
use sqlite_rs::Database;
use tokio::sync::broadcast::error::RecvError;

use super::dialer::DialAttempt;
use super::dialer::Dialer;
use super::dialer::DialerPolicy;
use super::host::HostError;
use super::host::KeylineDrawers;
use super::invites::invite_demands;
use super::realm::RealmEntry;
use crate::hive::Hive;

const MAX_DIALS: usize = 8;

/// The graph projections live exactly as long as the follower's leases. A fresh
/// follower takes the certificate head *before* the initial graph reads so a
/// concurrent grant is either in those reads or in the next page (possibly both).
#[derive(Default)]
pub(super) struct InviteWatches {
    cursor: Option<u64>,
    access_cursor: Option<u64>,
    pub unbound: BTreeMap<GroupKey, UnboundWatch>,
    pub unbound_expiry: Option<Timestamp>,
    pub ushers: BTreeMap<GroupKey, UsherWatch>,
}

pub(super) struct UnboundWatch {
    pub visited: BTreeSet<Identifier>,
    // A graph result can stay valid across many content-only moves. Lease
    // this descriptor as the unbound device until it opens or the path changes.
    pub candidate: Option<(IndividualId, big_cabinet_core::drawer::node::DrawerRef)>,
}

pub(super) struct UsherWatch {
    // A decision can be added, replaced or withdrawn without a graph move.
    pub manager_heads: Vec<automerge::ChangeHash>,
    pub record: InviteRecord,
    pub usher: IndividualId,
    pub owner: IndividualId,
    pub visited: BTreeSet<Identifier>,
    pub docs: Vec<DocId>,
}

impl InviteWatches {
    // A subject with delegations may only become a document on a later CGKA
    // operation. That rewrites its access feed entry but adds no certificate.
    // Read the two frontiers independently before using cached graph walks.
    async fn access_changes<const PAGE: usize>(&mut self, hive: &Hive) -> BTreeSet<Identifier> {
        use big_automata::part_store::LogKey;
        use big_automata::rev::Cursor;
        use big_automata::rev::Limits;
        use big_automata::rev::Page;
        use big_automata::rev::RevSource;
        use big_hive::access_feed::access_selector;
        use big_hive::access_feed::access_subject;
        let parts = hive.access_part_store();
        let head = parts.latest_rev().await.expect("read access frontier");
        let mut changed = BTreeSet::new();
        if let Some(after) = self.access_cursor {
            let mut cursor = Cursor::whole(after);
            let selector = access_selector();
            let limits = Limits {
                max_entries: std::num::NonZeroUsize::new(PAGE).unwrap(),
                max_bytes: None,
            };
            let mut page = Page::default();
            while cursor.settled_rev() < head {
                parts
                    .read(&selector, &cursor, head, limits, &mut page)
                    .await
                    .expect("read access changes");
                for entry in page.entries.drain(..) {
                    let LogKey::Member { obj, .. } = entry.key;
                    changed.insert(access_subject(&obj).expect("access feed subject"));
                }
                cursor = page.through.clone();
            }
        }
        self.access_cursor = Some(head);
        changed
    }

    async fn advance<const PAGE: usize>(&mut self, hive: &Hive) {
        let mut changed = self.access_changes::<PAGE>(hive).await;
        let Some(cursor) = &mut self.cursor else {
            self.cursor = Some(hive.certificates_after(0, 1).await.head);
            return;
        };
        // Bound the pass by its first snapshot even under continuous writes.
        let mut page = hive.certificates_after(*cursor, PAGE).await;
        let head = page.head;
        loop {
            *cursor = page.through(PAGE);
            for entry in page.entries {
                match entry.touched {
                    Touched::Delegation { subject, audience } => {
                        changed.extend([subject, audience])
                    }
                    // A revocation arriving before its delegation has no live edge
                    // to remove. The subsequent delegation will name both keys.
                    Touched::Revocation { subject, .. } => changed.extend(subject),
                }
            }
            if *cursor >= head {
                break;
            }
            page = hive.certificates_after(*cursor, PAGE).await;
        }
        if !changed.is_empty() {
            self.unbound
                .retain(|_, watch| watch.visited.is_disjoint(&changed));
            for watch in self.ushers.values_mut() {
                if !watch.visited.is_disjoint(&changed) {
                    watch.visited.clear();
                }
            }
        }
    }

    pub(super) fn track_unbound(
        &mut self,
        group: GroupKey,
        expiry: Option<Timestamp>,
        watch: UnboundWatch,
    ) {
        self.unbound_expiry = self.unbound_expiry.into_iter().chain(expiry).min();
        self.unbound.insert(group, watch);
    }

    fn deadline(&self) -> Option<Timestamp> {
        self.ushers
            .values()
            .filter_map(|watch| watch.record.expires_at)
            .chain(self.unbound_expiry)
            .min()
    }
}

struct Following {
    watches: InviteWatches,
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

impl KeylineDrawers {
    /// Verify and bind any unbound invite bid proxies (`G''`) whose admission has arrived, then
    /// follow all pending admissions whose descriptor is now readable.
    pub async fn follow_admitted(&self) -> Result<(), HostError> {
        // Explicit callers request a full reconciliation, independent of the
        // background follower's certificate cursor and in-memory watches.
        self.follow_unbound(&mut Default::default()).await?;
        self.follow_pending().await
    }
}

impl Following {
    fn new(drawers: Arc<KeylineDrawers>, hive: Arc<Hive>) -> Self {
        Self {
            watches: InviteWatches::default(),
            drawers,
            hive,
            held: BTreeMap::new(),
            metadata: BTreeMap::new(),
        }
    }

    async fn entries(&self) -> Result<BTreeMap<DrawerId, RealmEntry>, HostError> {
        Ok(self
            .drawers
            .realm_entries()
            .await?
            .into_iter()
            .map(|entry| (entry.realm.drawer, entry))
            .collect())
    }

    async fn reconcile(&mut self) -> Result<(), HostError> {
        self.watches.advance::<128>(&self.hive).await;
        self.drawers.follow_unbound(&mut self.watches).await?;
        self.drawers.follow_pending().await?;
        sync_roster_docs(&self.drawers, &self.hive).await?;
        self.everything().await
    }

    async fn refresh_metadata(&mut self) -> Result<(), HostError> {
        let wanted: BTreeSet<(IndividualId, DocId)> = self
            .drawers
            .metadata_interests(&mut self.watches)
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
        let entries = self.entries().await?;
        let mut held = BTreeSet::new();
        for view in views {
            if view.standing == Standing::Lapsed {
                continue;
            }
            let drawer = view.drawer;
            let Some(entry) = entries.get(&drawer) else {
                // The realm was dismissed after the listing was read.
                continue;
            };
            let device = entry.realm.device;
            held.insert((drawer, device));
            let interests = match self.held.entry((drawer, device)) {
                Entry::Occupied(slot) => slot.into_mut(),
                Entry::Vacant(slot) => slot.insert(DrawerInterests {
                    _descriptor: want(&self.hive, device, &entry.descriptor).await,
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
        let entries = self.entries().await?;
        if held.len() != self.held.len()
            || held.iter().any(|reference| {
                entries.get(&reference.drawer).is_none_or(|entry| {
                    !self
                        .held
                        .contains_key(&(reference.drawer, entry.realm.device))
                })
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
    attempts: &mut JoinSet<(DialAttempt, Result<(), String>)>,
) -> Result<(), HostError> {
    if refresh_metadata {
        dialer.reconcile(invite_demands(drawers).await?, Timestamp::now());
    }
    let now = Timestamp::now();
    drawers.anchor_demands.drain(dialer, now);
    for attempt in dialer.flush_up_to(now, MAX_DIALS.saturating_sub(attempts.len())) {
        let net = Arc::clone(drawers.invite_net());
        attempts.spawn(async move {
            let contact = &attempt.contact;
            let result = if attempt.discover_devices {
                net.review(&contact.addresses, attempt.local, &contact.card)
                    .await
            } else {
                net.connect_individual(&contact.addresses, attempt.local, &contact.card)
                    .await
            };
            (attempt, result)
        });
    }
    Ok(())
}

/// Refresh `big_cabinet_drawer_roster_docs` from each realm's verified roster shard chain.
/// Owned by the single background drawer follower (and called by tests that drive without it).
/// Fails closed on [`DrawerError::NotADescriptor`] by clearing the drawer's rows; leaves rows
/// untouched on transient [`DrawerError::Absent`], [`DrawerError::Unreadable`], or
/// [`DrawerError::Draining`].
pub(super) async fn sync_roster_docs(
    drawers: &KeylineDrawers,
    hive: &Arc<Hive>,
) -> Result<(), HostError> {
    use super::members::DrawerError;
    use super::members::OpenDrawer;

    let index = drawers.listing().datum_set();
    for entry in drawers.realm_entries().await? {
        let drawer = entry.realm.drawer;
        let open = match OpenDrawer::open(hive, entry.realm, entry.reference()).await {
            Ok(open) => open,
            Err(DrawerError::NotADescriptor) => {
                index
                    .replace_roster_docs(drawer, &[])
                    .await
                    .map_err(|err| big_cabinet_core::doc::DocsError::Repository(err.to_string()))?;
                continue;
            }
            Err(DrawerError::Absent | DrawerError::Unreadable | DrawerError::Draining) => continue,
            Err(other) => return Err(other.into()),
        };
        match open.verified_roster_chain().await {
            Ok(chain) => {
                let sources: Vec<DocId> = chain.into_iter().map(crate::hive::doc_id).collect();
                index
                    .replace_roster_docs(drawer, &sources)
                    .await
                    .map_err(|err| big_cabinet_core::doc::DocsError::Repository(err.to_string()))?;
            }
            Err(DrawerError::NotADescriptor) => {
                index
                    .replace_roster_docs(drawer, &[])
                    .await
                    .map_err(|err| big_cabinet_core::doc::DocsError::Repository(err.to_string()))?;
            }
            Err(DrawerError::Absent | DrawerError::Unreadable | DrawerError::Draining) => {}
            Err(other) => return Err(other.into()),
        }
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
    let mut shard_moves = drawers.listing().datum_set().subscribe_roster_shards();
    let mut hive_moves = hive.moves();
    let mut following = Following::new(Arc::clone(&drawers), Arc::clone(&hive));
    let wake = Arc::clone(&drawers.dialer_wake);
    let mut dialer = Dialer::new(DialerPolicy::default());
    let mut attempts = JoinSet::new();
    // One watch per connected pair, however many demands and later checks share it.
    let mut sessions = JoinSet::new();
    let mut watched = BTreeSet::new();
    let mut refresh = true;
    following.reconcile().await?;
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
        // Expiry retires local watches and their document leases even when
        // there are no dials left, or every dial slot is occupied.
        let watch_deadline = following.watches.deadline();
        let deadline = deadline.into_iter().chain(watch_deadline).min();
        let sleep = async move {
            match deadline {
                Some(at) => {
                    let remaining = at
                        .as_millisecond()
                        .saturating_sub(Timestamp::now().as_millisecond())
                        .max(0);
                    n0_future::time::sleep(Duration::from_millis(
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
                sessions.abort_all();
                while attempts.join_next().await.is_some() {}
                while sessions.join_next().await.is_some() {}
                return Ok(());
            }
            () = drawers.anchor_demands.wake.notified() => {}
            () = wake.notified() => refresh = true,
            Some(outcome) = attempts.join_next(), if !attempts.is_empty() => match outcome {
                Ok((DialAttempt { id, incarnation, local, contact, .. }, result)) => {
                    if let Err(error) = &result {
                        tracing::debug!(%id, %error, "invite dial failed; backing off");
                    }
                    if !dialer.complete(&id, incarnation, Timestamp::now(), result.is_ok()) {
                        tracing::trace!(%id, "ignoring stale invite dial outcome");
                    }
                    if result.is_ok() && watched.insert((local, contact.card.clone())) {
                        let net = Arc::clone(drawers.invite_net());
                        sessions.spawn(async move {
                            net.session_ended(local, &contact.card).await;
                            (local, contact.card)
                        });
                    }
                }
                Err(error) => std::panic::resume_unwind(
                    error.try_into_panic().expect("dial tasks are not aborted while the follower runs"),
                ),
            },
            Some(ended) = sessions.join_next(), if !sessions.is_empty() => match ended {
                Ok(pair) => {
                    dialer.disconnected(pair.0, &pair.1, Timestamp::now());
                    watched.remove(&pair);
                }
                Err(error) => std::panic::resume_unwind(
                    error.try_into_panic().expect("session watches are not aborted while the follower runs"),
                ),
            },
            batch = moves.recv() => { refresh = true; match batch {
                Ok(moved) => following.moved(&moved).await?,
                Err(RecvError::Lagged(_)) => following.everything().await?,
                Err(RecvError::Closed) => unreachable!("the listing outlives the follower"),
            }},
            changed = shard_moves.changed() => {
                changed.expect("the datum set outlives the follower");
                sync_roster_docs(&drawers, &hive).await?;
            }
            changed = hive_moves.changed() => {
                refresh = true;
                changed.expect("the hive outlives the follower");
                drawers.listing().catch_up().await?;
                following.reconcile().await?;
            }
            () = &mut sleep => {
                if watch_deadline.is_some_and(|at| Timestamp::now() >= at) {
                    following.reconcile().await?;
                    refresh = true;
                }
            }
        }
    }
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread")]
async fn invite_watches_page_from_baseline_and_invalidate_only_affected_paths() {
    use big_hive::NewDoc;
    use keyline::power::Power;

    use super::test_hive;

    let (hive, people) = test_hive::hive(&[11, 22, 33]).await;
    let (alice, bob, other) = (people[0], people[1], people[2]);
    let first = hive.create_doc(alice, NewDoc::default()).await.unwrap();
    let second = hive.create_doc(alice, NewDoc::default()).await.unwrap();
    let mut watches = InviteWatches::default();
    watches.advance::<1>(&hive).await;
    let subject = GroupKey([1; 32]);
    let audience = GroupKey([2; 32]);
    let unaffected = GroupKey([3; 32]);
    let watch = |visited| UnboundWatch {
        visited,
        candidate: None,
    };
    watches.track_unbound(subject, None, watch(BTreeSet::from([first.into()])));
    watches.track_unbound(audience, None, watch(BTreeSet::from([bob.into()])));
    watches.track_unbound(unaffected, None, watch(BTreeSet::from([other.into()])));
    // A wake with no new certificates must not replay founding history.
    watches.advance::<1>(&hive).await;
    assert_eq!(watches.unbound.len(), 3);
    hive.grant_doc_access(alice, first, bob.into(), Power::Read)
        .await
        .unwrap();
    hive.grant_doc_access(alice, second, bob.into(), Power::Read)
        .await
        .unwrap();
    watches.advance::<1>(&hive).await;
    assert_eq!(
        watches.cursor,
        Some(hive.certificates_after(0, 1).await.head)
    );
    assert_eq!(
        watches.unbound.keys().copied().collect::<Vec<_>>(),
        [unaffected]
    );
    // Revocations identify only the subject. An intermediate key still counts.
    watches.track_unbound(
        subject,
        None,
        watch(BTreeSet::from([bob.into(), first.into()])),
    );
    hive.revoke_doc_access(alice, first, bob.into())
        .await
        .unwrap();
    watches.advance::<1>(&hive).await;
    assert!(!watches.unbound.contains_key(&subject));
    assert!(watches.unbound.contains_key(&unaffected));

    // The access log can advance without a new certificate (a first CGKA op
    // classifies a delegated subject as a document). Advance the certificate
    // cursor separately to exercise only the access-log notification.
    watches.track_unbound(subject, None, watch(BTreeSet::from([first.into()])));
    hive.grant_doc_access(alice, first, bob.into(), Power::Read)
        .await
        .unwrap();
    watches.cursor = Some(hive.certificates_after(0, 1).await.head);
    watches.advance::<1>(&hive).await;
    assert!(!watches.unbound.contains_key(&subject));
    assert!(watches.unbound.contains_key(&unaffected));
    hive.shutdown().await;
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use big_cabinet_core::drawer::node::DocKind;
    use big_cabinet_core::drawer::node::RoleKind;
    use big_cabinet_core::drawer::views::EntryState;
    use big_hive::NewDoc;
    use big_hive::Subject;
    use keyhive_crypto::identifier::Identifier;
    use keyline::power::Power;

    use super::Following;
    use super::KeylineDrawers;
    use crate::keyline_drawers::invites::NoopInviteNetwork;
    use crate::keyline_drawers::test_hive;

    #[tokio::test(flavor = "multi_thread")]
    async fn listing_moves_keep_b_syncing_after_a_withdraws() {
        overlapping_drawers(true).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn full_refresh_keeps_b_syncing_after_a_withdraws() {
        overlapping_drawers(false).await;
    }

    async fn overlapping_drawers(incremental: bool) {
        let test = test_hive::node(1).await;
        let hive = test.hive;
        let drawers = Arc::new(
            KeylineDrawers::open(
                &hive,
                test.db.clone(),
                test_hive::index(&test.db).await,
                test.secrets,
                test_hive::NODE,
                Arc::new(NoopInviteNetwork),
            )
            .await
            .unwrap(),
        );
        let create = async || {
            let reference = drawers.create(DocKind::everything(), false).await.unwrap();
            drawers.get(reference).await.unwrap()
        };
        let a = create().await;
        let b = create().await;
        let (alice, bob) = (a.acting().device, b.acting().device);
        assert_ne!(alice, bob);

        // Each device can supply independently. Withdrawing A's supply will leave a
        // visible historical row in A, not a current listing or a reason to sync.
        let document = hive.create_doc(alice, NewDoc::default()).await.unwrap();
        hive.grant_doc_access(alice, document, bob.into(), Power::Edit)
            .await
            .unwrap();
        a.supply(document, alice).await.unwrap();
        let doc = crate::hive::doc_id(document);
        let subject = Subject::Document(document);
        let a_interests = hive.interests(alice);
        let mut b_interests = hive.interests(bob);
        let mut following = Following::new(Arc::clone(&drawers), Arc::clone(&hive));
        following.everything().await.unwrap();
        assert!(a_interests.borrow().contains(&subject));
        assert!(!b_interests.borrow().contains(&subject));

        let mut moves = drawers.listing().subscribe_moves();
        let mut refresh = async |following: &mut Following| {
            if incremental {
                drawers.listing().catch_up().await.unwrap();
                let moved = moves.try_recv().unwrap();
                assert!(moved.contains(&doc));
                following.moved(&moved).await.unwrap();
            } else {
                following.everything().await.unwrap();
            }
        };
        b.supply(document, bob).await.unwrap();
        refresh(&mut following).await;
        assert!(a_interests.borrow().contains(&subject));
        assert!(b_interests.borrow_and_update().contains(&subject));

        let shared = Identifier::from_bytes(a.role_node(RoleKind::Shared).unwrap().0).unwrap();
        hive.revoke_doc_access(alice, document, shared)
            .await
            .unwrap();
        refresh(&mut following).await;
        let state = async |drawer| {
            drawers
                .listing()
                .entry(drawer, &doc)
                .await
                .unwrap()
                .unwrap()
                .state
        };
        assert_eq!(state(a.acting().drawer).await, EntryState::Lapsed);
        assert_eq!(state(b.acting().drawer).await, EntryState::Listed);
        assert!(!a_interests.borrow().contains(&subject));
        assert!(b_interests.borrow().contains(&subject));
        assert!(
            !b_interests.has_changed().unwrap(),
            "B's lease must not cycle"
        );

        b.delist(document).await.unwrap();
        refresh(&mut following).await;
        assert_eq!(state(b.acting().drawer).await, EntryState::Delisted);
        assert!(!a_interests.borrow().contains(&subject));
        assert!(!b_interests.borrow().contains(&subject));
        drop((following, a, b, drawers));
        hive.shutdown().await;
    }
}
