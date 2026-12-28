use std::collections::VecDeque;

use big_cabinet_core::DocId;
use big_cabinet_core::anchoring::MemberRole;
use big_cabinet_core::drawer::GroupKey;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawerMembers;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use big_cabinet_core::drawer::service::MemberStanding;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::ListedDoc;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use big_cabinet_core::invite::InviteGrantRole;
use big_cabinet_core::invite::InviteKind;
use big_cabinet_core::invite::InviteRecordStatus;
use clay_collection::Cursor;
use clay_collection::ReadError;
use clay_collection::ReadLimits;
use tokio::task::JoinHandle;

use super::*;

const INTERVAL: Duration = Duration::from_secs(5);

fn group_key(byte: u8) -> GroupKey {
    GroupKey([byte; 32])
}

fn drawer_id(byte: u8) -> DrawerId {
    DrawerId::new(group_key(byte))
}

fn drawer_ref(byte: u8) -> DrawerRef {
    DrawerRef {
        drawer: drawer_id(byte),
        descriptor: DocId::new([byte.wrapping_add(1); 32]),
    }
}

fn drawer_view(byte: u8, standing: Standing, doc_bytes: &[u8]) -> DrawerView {
    DrawerView {
        drawer: drawer_ref(byte),
        title: None,
        standing,
        realm_default: false,
        docs: doc_bytes
            .iter()
            .map(|b| ListedDoc {
                doc: DocId::new([*b; 32]),
                kind: EntryKind::Owned,
                state: EntryState::Listed,
            })
            .collect(),
    }
}

fn member_entry(byte: u8, standing: MemberStanding, name: Option<&str>) -> MemberEntry {
    MemberEntry {
        proxy: group_key(byte),
        role: MemberRole::MemberEdit,
        standing,
        removed_at: None,
        profile_ref: None,
        display_name: name.map(str::to_owned),
        identity_ref: None,
        identity_did: None,
    }
}

fn invite_view(byte: u8, status: InviteRecordStatus, admitted_count: u64) -> InviteView {
    InviteView {
        invite_drawer: drawer_ref(byte),
        invite_doc: DocId::new([byte; 32]),
        kind: InviteKind::DrawerInvite,
        grant_role: InviteGrantRole::MemberEdit,
        status,
        created_by: group_key(0xaa),
        created_at: Default::default(),
        expires_at: None,
        admitted_count,
        pending_bids: Vec::new(),
        admissions: Vec::new(),
    }
}

/// Manual sleep gate for deterministic testing without `tokio::time`.
#[derive(Clone)]
struct SleepGate {
    waiters: Arc<Mutex<VecDeque<oneshot::Sender<()>>>>,
    durations: Arc<Mutex<Vec<Duration>>>,
    entered: Arc<watch::Sender<u64>>,
}

impl Default for SleepGate {
    fn default() -> Self {
        Self {
            waiters: Arc::default(),
            durations: Arc::default(),
            entered: Arc::new(watch::channel(0).0),
        }
    }
}

impl SleepGate {
    fn callback(&self) -> Sleep {
        let gate = self.clone();
        Arc::new(move |duration| {
            let (tx, rx) = oneshot::channel();
            {
                let mut waiters = gate.waiters.lock().unwrap();
                waiters.push_back(tx);
                gate.durations.lock().unwrap().push(duration);
            }
            gate.entered.send_modify(|count| *count += 1);
            Box::pin(async move {
                rx.await.ok();
            })
        })
    }

    async fn wait_for_sleep(&self) {
        let mut seen = self.entered.subscribe();
        loop {
            seen.borrow_and_update();
            {
                let mut waiters = self.waiters.lock().unwrap();
                waiters.retain(|tx| !tx.is_canceled());
                if !waiters.is_empty() {
                    return;
                }
            }
            seen.changed().await.unwrap();
        }
    }

    fn wake_all(&self) -> usize {
        let waiters = std::mem::take(&mut *self.waiters.lock().unwrap());
        let mut woken = 0;
        for tx in waiters {
            if tx.send(()).is_ok() {
                woken += 1;
            }
        }
        woken
    }

    fn recorded_durations(&self) -> Vec<Duration> {
        self.durations.lock().unwrap().clone()
    }
}

#[derive(Clone)]
enum FakeFailure {
    Denied,
    Unavailable(String),
}

impl FakeFailure {
    fn to_poll_failure(&self) -> PollFailure {
        match self {
            Self::Denied => PollFailure::Denied,
            Self::Unavailable(msg) => PollFailure::Unavailable(msg.clone()),
        }
    }
}

struct FakeState {
    drawers: Result<Vec<DrawerView>, FakeFailure>,
    members: BTreeMap<DrawerId, Result<Vec<MemberEntry>, FakeFailure>>,
    invites: BTreeMap<DrawerId, Result<Vec<InviteView>, FakeFailure>>,
    drawer_polls: usize,
    member_polls: BTreeMap<DrawerId, usize>,
    invite_polls: BTreeMap<DrawerId, usize>,
    /// Optional one-shot gate that pauses the next `list_drawers` call until released.
    next_drawer_fetch_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            drawers: Ok(Vec::new()),
            members: BTreeMap::new(),
            invites: BTreeMap::new(),
            drawer_polls: 0,
            member_polls: BTreeMap::new(),
            invite_polls: BTreeMap::new(),
            next_drawer_fetch_gate: None,
        }
    }
}

#[derive(Clone, Default)]
struct FakeDrawers {
    state: Arc<Mutex<FakeState>>,
}

impl FakeDrawers {
    fn set_drawers(&self, drawers: Result<Vec<DrawerView>, FakeFailure>) {
        self.state.lock().unwrap().drawers = drawers;
    }

    fn set_members(&self, drawer: DrawerId, members: Result<Vec<MemberEntry>, FakeFailure>) {
        self.state.lock().unwrap().members.insert(drawer, members);
    }

    fn set_invites(&self, drawer: DrawerId, invites: Result<Vec<InviteView>, FakeFailure>) {
        self.state.lock().unwrap().invites.insert(drawer, invites);
    }

    fn drawer_polls(&self) -> usize {
        self.state.lock().unwrap().drawer_polls
    }

    fn member_polls(&self, drawer: DrawerId) -> usize {
        self.state
            .lock()
            .unwrap()
            .member_polls
            .get(&drawer)
            .copied()
            .unwrap_or(0)
    }

    fn invite_polls(&self, drawer: DrawerId) -> usize {
        self.state
            .lock()
            .unwrap()
            .invite_polls
            .get(&drawer)
            .copied()
            .unwrap_or(0)
    }

    /// Pauses the next `list_drawers` call after it starts; returns `(started_rx, release_tx)`.
    fn pause_next_drawer_fetch(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        self.state.lock().unwrap().next_drawer_fetch_gate = Some((started_tx, release_rx));
        (started_rx, release_tx)
    }

    fn authority(&self, id: &str) -> DrawerAuthority {
        DrawerAuthority {
            id: id.to_owned(),
            node: Arc::new(self.clone()),
        }
    }
}

impl CabinetDrawers for FakeDrawers {
    fn list_drawers(&self) -> BoxFuture<'static, Result<DrawerViews, PollFailure>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let gate = {
                let mut guard = state.lock().unwrap();
                guard.drawer_polls += 1;
                guard.next_drawer_fetch_gate.take()
            };
            if let Some((started_tx, release_rx)) = gate {
                started_tx.send(()).unwrap();
                release_rx.await.unwrap();
            }
            let guard = state.lock().unwrap();
            match &guard.drawers {
                Ok(drawers) => Ok(DrawerViews {
                    drawers: drawers.clone(),
                }),
                Err(err) => Err(err.to_poll_failure()),
            }
        })
    }

    fn list_members(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerMembers, PollFailure>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut guard = state.lock().unwrap();
            *guard.member_polls.entry(drawer.drawer).or_default() += 1;
            match guard.members.get(&drawer.drawer) {
                Some(Ok(members)) => Ok(DrawerMembers {
                    drawer: drawer.drawer,
                    members: members.clone(),
                }),
                Some(Err(err)) => Err(err.to_poll_failure()),
                None => Ok(DrawerMembers {
                    drawer: drawer.drawer,
                    members: Vec::new(),
                }),
            }
        })
    }

    fn list_invites(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerInvites, PollFailure>> {
        let state = Arc::clone(&self.state);
        Box::pin(async move {
            let mut guard = state.lock().unwrap();
            *guard.invite_polls.entry(drawer.drawer).or_default() += 1;
            match guard.invites.get(&drawer.drawer) {
                Some(Ok(invites)) => Ok(DrawerInvites {
                    invites: invites.clone(),
                }),
                Some(Err(err)) => Err(err.to_poll_failure()),
                None => Ok(DrawerInvites {
                    invites: Vec::new(),
                }),
            }
        })
    }
}

struct TaskTracker {
    tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl TaskTracker {
    fn new() -> Self {
        Self {
            tasks: Arc::default(),
        }
    }

    fn spawn(&self) -> Spawn {
        let tasks = Arc::clone(&self.tasks);
        Arc::new(move |fut| {
            tasks.lock().unwrap().push(tokio::spawn(fut));
        })
    }

    async fn await_all(&self) {
        let tasks = std::mem::take(&mut *self.tasks.lock().unwrap());
        for task in tasks {
            task.await.unwrap();
        }
    }
}

async fn apply_page<K: Ord + Clone, V: Clone>(
    lease: &mut ProjectionLease<K, V>,
    committed: Option<Cursor>,
    rows: &mut BTreeMap<K, V>,
) -> Result<(Cursor, bool, Vec<Version>), ReadError> {
    let page = lease.read(committed, ReadLimits::default()).await?;
    let mut versions = Vec::new();
    for tx in page.transactions {
        for change in tx.changes {
            versions.push(change.row_version());
            match change {
                Change::Upsert { key, value, .. } => {
                    rows.insert(key, value);
                }
                Change::Remove { key, .. } => {
                    rows.remove(&key);
                }
            }
        }
    }
    Ok((page.through, page.bootstrap_complete, versions))
}

#[test]
fn drawers_error_maps_to_poll_failure() {
    assert!(matches!(
        PollFailure::from(DrawersError::Denied),
        PollFailure::Denied
    ));
    assert!(matches!(
        PollFailure::from(DrawersError::Failed("boom".to_owned())),
        PollFailure::Unavailable(msg) if msg.contains("boom")
    ));
}

#[tokio::test]
async fn shared_loop_for_same_authority_and_drawer() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let feeds = MemberFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    let drawer_a = drawer_ref(1);
    let drawer_b = drawer_ref(2);
    fake.set_members(
        drawer_a.drawer,
        Ok(vec![member_entry(0x10, MemberStanding::Owner, Some("Ada"))]),
    );
    fake.set_members(
        drawer_b.drawer,
        Ok(vec![member_entry(
            0x20,
            MemberStanding::MemberRead,
            Some("Bob"),
        )]),
    );

    let auth_one = fake.authority("micro/one");
    let auth_two = fake.authority("micro/two");

    // Two leases on the same (authority, drawer) share one upstream loop.
    let mut lease_1 = feeds.acquire(&auth_one, drawer_a.clone()).await.unwrap();
    let mut lease_2 = feeds.acquire(&auth_one, drawer_a.clone()).await.unwrap();
    assert_eq!(feeds.live_feeds(), 1);
    assert_eq!(fake.member_polls(drawer_a.drawer), 1);

    // Wait for the shared loop to enter sleep, advance one tick, and verify 1 poll per tick.
    gate.wait_for_sleep().await;
    assert_eq!(gate.recorded_durations(), vec![INTERVAL]);
    fake.set_members(
        drawer_a.drawer,
        Ok(vec![
            member_entry(0x10, MemberStanding::Owner, Some("Ada")),
            member_entry(0x11, MemberStanding::MemberEdit, Some("Grace")),
        ]),
    );
    assert_eq!(gate.wake_all(), 1);
    gate.wait_for_sleep().await;
    assert_eq!(fake.member_polls(drawer_a.drawer), 2);

    // Both leases see the updated state.
    for lease in [&mut lease_1, &mut lease_2] {
        let mut rows = BTreeMap::new();
        let (cursor, bootstrapped, _) =
            apply_page(&mut lease.lease, None, &mut rows).await.unwrap();
        assert!(bootstrapped);
        // Bootstrap snapshot had 1 row; next read picks up the 2nd row.
        if rows.len() == 1 {
            apply_page(&mut lease.lease, Some(cursor), &mut rows)
                .await
                .unwrap();
        }
        assert_eq!(rows.len(), 2);
        assert!(rows.contains_key(&group_key(0x11)));
    }

    // Different authority or different drawer starts its own independent feed.
    let _other_auth = feeds.acquire(&auth_two, drawer_a.clone()).await.unwrap();
    let _other_drawer = feeds.acquire(&auth_one, drawer_b.clone()).await.unwrap();
    assert_eq!(feeds.live_feeds(), 3);
    assert_eq!(fake.member_polls(drawer_a.drawer), 3);
    assert_eq!(fake.member_polls(drawer_b.drawer), 1);
}

#[tokio::test]
async fn dropping_last_lease_stops_the_loop() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let feeds = DrawerFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    let auth = fake.authority("micro/drawers");
    let first = feeds.acquire(&auth).await.unwrap();
    let second = feeds.acquire(&auth).await.unwrap();
    gate.wait_for_sleep().await;
    assert_eq!(feeds.live_feeds(), 1);
    assert_eq!(fake.drawer_polls(), 1);

    drop(first);
    assert_eq!(feeds.live_feeds(), 1);
    drop(second);
    assert_eq!(feeds.live_feeds(), 0);

    // Loop stops immediately even while parked in sleep.
    tracker.await_all().await;
    gate.wake_all();
    tokio::task::yield_now().await;
    assert_eq!(fake.drawer_polls(), 1);
}

#[tokio::test]
async fn identical_snapshots_publish_zero_changes_and_empty_bootstrap_succeeds() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let feeds = DrawerFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    // Empty initial snapshot still bootstraps and lets acquire return.
    let auth = fake.authority("micro/empty");
    let mut lease = feeds.acquire(&auth).await.unwrap();
    let mut rows = BTreeMap::new();
    let (cursor, bootstrapped, versions) =
        apply_page(&mut lease.lease, None, &mut rows).await.unwrap();
    assert!(bootstrapped);
    assert!(rows.is_empty());
    assert!(versions.is_empty());

    // Poll again with identical empty snapshot: poll executes, zero collection changes published.
    gate.wait_for_sleep().await;
    assert_eq!(gate.wake_all(), 1);
    gate.wait_for_sleep().await;
    assert_eq!(fake.drawer_polls(), 2);
    assert!(
        lease
            .lease
            .read(Some(cursor.clone()), ReadLimits::default())
            .now_or_never()
            .is_none()
    );

    // Publish one drawer, read it, then poll again with the exact same snapshot.
    let d1 = drawer_view(1, Standing::Owner, &[0x01]);
    fake.set_drawers(Ok(vec![d1.clone()]));
    assert_eq!(gate.wake_all(), 1);
    let (cursor, _, versions) = apply_page(&mut lease.lease, Some(cursor), &mut rows)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(versions, vec![Version::new(0, 2)]);

    gate.wait_for_sleep().await;
    assert_eq!(gate.wake_all(), 1);
    gate.wait_for_sleep().await;
    assert_eq!(fake.drawer_polls(), 4);

    // Still no new version or wakeup because the snapshot was unchanged.
    assert!(
        lease
            .lease
            .read(Some(cursor), ReadLimits::default())
            .now_or_never()
            .is_none()
    );
}

#[tokio::test]
async fn invalidate_wakes_sleeping_feed_and_coalesces_during_in_flight_fetch() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let feeds = DrawerFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    let auth = fake.authority("micro/live");
    let mut lease = feeds.acquire(&auth).await.unwrap();
    let mut rows = BTreeMap::new();
    let (cursor, bootstrapped, _) = apply_page(&mut lease.lease, None, &mut rows).await.unwrap();
    assert!(bootstrapped);

    // 1. Feed is sleeping; invalidate wakes it immediately without touching the sleep gate.
    gate.wait_for_sleep().await;
    fake.set_drawers(Ok(vec![drawer_view(1, Standing::Owner, &[])]));
    feeds.invalidate(&auth.id);

    let (cursor, _, _) = apply_page(&mut lease.lease, Some(cursor), &mut rows)
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(fake.drawer_polls(), 2);

    // 2. Call invalidate while a fetch is in flight: it must trigger an immediate follow-up fetch.
    gate.wait_for_sleep().await;
    let (started_rx, release_tx) = fake.pause_next_drawer_fetch();
    feeds.invalidate(&auth.id);
    started_rx.await.unwrap();
    assert_eq!(fake.drawer_polls(), 3);

    // Mutate state and invalidate again while poll #3 is paused.
    fake.set_drawers(Ok(vec![
        drawer_view(1, Standing::Owner, &[]),
        drawer_view(2, Standing::Relay, &[]),
    ]));
    feeds.invalidate(&auth.id);
    // Release poll #3; poll #3 reads the updated state or poll #4 immediately follows.
    // To verify poll #4 actually fires immediately without waking the sleep gate, check poll count.
    release_tx.send(()).unwrap();
    gate.wait_for_sleep().await;
    assert_eq!(fake.drawer_polls(), 4);

    apply_page(&mut lease.lease, Some(cursor), &mut rows)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.contains_key(&drawer_id(2)));
}

#[tokio::test]
async fn denied_on_bootstrap_and_after_bootstrap_and_transient_unavailable() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let feeds = DrawerFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    // Denied during bootstrap returns FeedError::Denied and stops without spinning.
    fake.set_drawers(Err(FakeFailure::Denied));
    let auth = fake.authority("micro/denied");
    assert!(matches!(feeds.acquire(&auth).await, Err(FeedError::Denied)));
    assert_eq!(feeds.live_feeds(), 0);
    assert_eq!(fake.drawer_polls(), 1);
    tracker.await_all().await;

    // Unavailable during bootstrap returns FeedError::Node and stops.
    fake.set_drawers(Err(FakeFailure::Unavailable("offline".to_owned())));
    assert!(matches!(
        feeds.acquire(&auth).await,
        Err(FeedError::Node(msg)) if msg == "offline"
    ));
    assert_eq!(feeds.live_feeds(), 0);
    assert_eq!(fake.drawer_polls(), 2);
    tracker.await_all().await;

    // Bootstrap succeeds, then transient Unavailable keeps the last snapshot and recovers.
    fake.set_drawers(Ok(vec![drawer_view(1, Standing::Owner, &[])]));
    let mut lease = feeds.acquire(&auth).await.unwrap();
    let mut rows = BTreeMap::new();
    let (cursor, _, _) = apply_page(&mut lease.lease, None, &mut rows).await.unwrap();
    assert_eq!(rows.len(), 1);

    gate.wait_for_sleep().await;
    fake.set_drawers(Err(FakeFailure::Unavailable("timeout".to_owned())));
    assert_eq!(gate.wake_all(), 1);
    gate.wait_for_sleep().await;
    // Still alive and no error pushed to lease.
    assert!(
        lease
            .lease
            .read(Some(cursor.clone()), ReadLimits::default())
            .now_or_never()
            .is_none()
    );

    // Recovers on the next tick.
    fake.set_drawers(Ok(vec![
        drawer_view(1, Standing::Owner, &[]),
        drawer_view(2, Standing::Lapsed, &[]),
    ]));
    assert_eq!(gate.wake_all(), 1);
    let (cursor, _, _) = apply_page(&mut lease.lease, Some(cursor), &mut rows)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);

    // Denied after bootstrap marks the projection unavailable and stops the loop.
    gate.wait_for_sleep().await;
    fake.set_drawers(Err(FakeFailure::Denied));
    assert_eq!(gate.wake_all(), 1);
    assert_eq!(
        apply_page(&mut lease.lease, Some(cursor), &mut rows).await,
        Err(ReadError::SourceUnavailable)
    );
    tracker.await_all().await;
    let polls_after_denied = fake.drawer_polls();
    gate.wake_all();
    tokio::task::yield_now().await;
    assert_eq!(fake.drawer_polls(), polls_after_denied);
}

#[tokio::test]
async fn diffing_upserts_and_retracts_across_drawer_member_and_invite_feeds() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let drawer_feeds = DrawerFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);
    let member_feeds = MemberFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);
    let invite_feeds = InviteFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    let auth = fake.authority("micro/diff");
    let target = drawer_ref(0x01);

    // Initial snapshots.
    let d1_v1 = drawer_view(1, Standing::Owner, &[0x10]);
    let d2_v1 = drawer_view(
        2,
        Standing::Member {
            level: MemberLevel::Read,
        },
        &[],
    );
    fake.set_drawers(Ok(vec![d1_v1.clone(), d2_v1.clone()]));

    let m1_v1 = member_entry(0x10, MemberStanding::Owner, Some("Ada"));
    let m2_v1 = member_entry(0x20, MemberStanding::MemberRead, Some("Bob"));
    fake.set_members(target.drawer, Ok(vec![m1_v1.clone(), m2_v1.clone()]));

    let i1_v1 = invite_view(0x30, InviteRecordStatus::Open, 0);
    let i2_v1 = invite_view(0x31, InviteRecordStatus::Open, 1);
    fake.set_invites(target.drawer, Ok(vec![i1_v1.clone(), i2_v1.clone()]));

    let mut d_lease = drawer_feeds.acquire(&auth).await.unwrap();
    let mut m_lease = member_feeds.acquire(&auth, target.clone()).await.unwrap();
    let mut i_lease = invite_feeds.acquire(&auth, target.clone()).await.unwrap();

    let mut d_rows = BTreeMap::new();
    let (d_cur, _, _) = apply_page(&mut d_lease.lease, None, &mut d_rows)
        .await
        .unwrap();
    assert_eq!(
        d_rows,
        BTreeMap::from([(drawer_id(1), d1_v1), (drawer_id(2), d2_v1)])
    );

    let mut m_rows = BTreeMap::new();
    let (m_cur, _, _) = apply_page(&mut m_lease.lease, None, &mut m_rows)
        .await
        .unwrap();
    assert_eq!(
        m_rows,
        BTreeMap::from([(group_key(0x10), m1_v1), (group_key(0x20), m2_v1)])
    );

    let mut i_rows = BTreeMap::new();
    let (i_cur, _, _) = apply_page(&mut i_lease.lease, None, &mut i_rows)
        .await
        .unwrap();
    assert_eq!(
        i_rows,
        BTreeMap::from([(drawer_id(0x30), i1_v1), (drawer_id(0x31), i2_v1)])
    );

    // Mutate all three: modify first row, remove second row, add third row.
    let d1_v2 = drawer_view(1, Standing::Owner, &[0x10, 0x11]);
    let d3_v1 = drawer_view(3, Standing::Relay, &[]);
    fake.set_drawers(Ok(vec![d1_v2.clone(), d3_v1.clone()]));

    let m1_v2 = member_entry(0x10, MemberStanding::Owner, Some("Ada Lovelace"));
    let m3_v1 = member_entry(0x30, MemberStanding::Curator, Some("Grace"));
    fake.set_members(target.drawer, Ok(vec![m1_v2.clone(), m3_v1.clone()]));

    let i1_v2 = invite_view(0x30, InviteRecordStatus::Closed, 2);
    let i3_v1 = invite_view(0x32, InviteRecordStatus::Open, 0);
    fake.set_invites(target.drawer, Ok(vec![i1_v2.clone(), i3_v1.clone()]));

    drawer_feeds.invalidate(&auth.id);
    member_feeds.invalidate(&auth.id, target.drawer);
    invite_feeds.invalidate(&auth.id, target.drawer);

    apply_page(&mut d_lease.lease, Some(d_cur), &mut d_rows)
        .await
        .unwrap();
    assert_eq!(
        d_rows,
        BTreeMap::from([(drawer_id(1), d1_v2), (drawer_id(3), d3_v1)])
    );

    apply_page(&mut m_lease.lease, Some(m_cur), &mut m_rows)
        .await
        .unwrap();
    assert_eq!(
        m_rows,
        BTreeMap::from([(group_key(0x10), m1_v2), (group_key(0x30), m3_v1)])
    );

    apply_page(&mut i_lease.lease, Some(i_cur), &mut i_rows)
        .await
        .unwrap();
    assert_eq!(
        i_rows,
        BTreeMap::from([(drawer_id(0x30), i1_v2), (drawer_id(0x32), i3_v1)])
    );
    assert_eq!(fake.invite_polls(target.drawer), 2);
}

#[tokio::test]
async fn closing_registry_marks_leases_unavailable_and_rejects_new_acquires() {
    let fake = FakeDrawers::default();
    let gate = SleepGate::default();
    let tracker = TaskTracker::new();
    let mut feeds = InviteFeeds::new(tracker.spawn(), gate.callback(), INTERVAL);

    let auth = fake.authority("micro/close");
    let target = drawer_ref(0x05);
    let mut lease = feeds.acquire(&auth, target.clone()).await.unwrap();
    assert_eq!(feeds.live_feeds(), 1);
    let mut rows = BTreeMap::new();
    let (cursor, _, _) = apply_page(&mut lease.lease, None, &mut rows).await.unwrap();
    gate.wait_for_sleep().await;

    feeds.close();
    assert_eq!(feeds.live_feeds(), 0);
    assert_eq!(
        apply_page(&mut lease.lease, Some(cursor), &mut rows).await,
        Err(ReadError::SourceUnavailable)
    );
    assert!(matches!(
        feeds.acquire(&auth, target).await,
        Err(FeedError::Closed)
    ));
    tracker.await_all().await;
}
