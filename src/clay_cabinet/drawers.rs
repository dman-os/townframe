//! Live observation feeds for a node's drawers, members, and invites.
//!
//! Drawer listings, member rosters, and invite rosters are read as whole snapshots rather than
//! from a cursor log. Each feed runs one polling loop per `(authority, scope)` shared by every
//! lease on it, diffs consecutive snapshots into row upserts and removals, and publishes into its
//! [`Projection`] only when rows actually change. Calling `invalidate` wakes a sleeping loop
//! immediately (or schedules an immediate follow-up poll when a fetch is already in flight).

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::Weak;
use std::time::Duration;

use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::views::DrawerView;
use clay_collection::Change;
use clay_collection::Projection;
use clay_collection::ProjectionLease;
use clay_collection::RowEvidence;
use clay_collection::Version;
use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::BoxFuture;
use tokio::sync::Notify;
use tokio::sync::watch;

use crate::CabinetDrawers;
use crate::FeedError;
use crate::PollFailure;
use crate::Sleep;
use crate::Spawn;

#[cfg(test)]
#[path = "drawers_tests.rs"]
mod tests;

/// Who a drawer feed polls as: one actor's identity and its handle to the node's drawer methods.
///
/// Feeds are shared only between leases presenting the same `id`, because the node filters each
/// response by the caller's standing and capability reach.
#[derive(Clone)]
pub struct DrawerAuthority {
    pub id: String,
    pub node: Arc<dyn CabinetDrawers>,
}

/// A lease on a shared drawer-listing feed. Holding it keeps the feed's polling loop running.
pub struct DrawerLease {
    pub lease: ProjectionLease<DrawerId, DrawerView>,
    _feed: Arc<Feed<DrawerId, DrawerView>>,
}

/// A lease on a shared member-roster feed. Holding it keeps the feed's polling loop running.
pub struct MemberLease {
    pub lease: ProjectionLease<PrincipalKey, MemberEntry>,
    _feed: Arc<Feed<PrincipalKey, MemberEntry>>,
}

/// A lease on a shared invite-roster feed. Holding it keeps the feed's polling loop running.
pub struct InviteLease {
    pub lease: ProjectionLease<DrawerId, InviteView>,
    _feed: Arc<Feed<DrawerId, InviteView>>,
}

/// The drawer-listing feeds of one host: one per authority, shared by every lease on it.
///
/// Dropping it ends every feed it started, so no held lease is left waiting on a stopped loop.
pub struct DrawerFeeds {
    inner: SnapshotFeeds<DrawerId, DrawerView, ()>,
}

impl DrawerFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self {
        Self {
            inner: SnapshotFeeds::new(spawn, sleep, interval),
        }
    }

    pub async fn acquire(&self, authority: &DrawerAuthority) -> Result<DrawerLease, FeedError> {
        let node = Arc::clone(&authority.node);
        let (lease, feed) = self
            .inner
            .acquire(&authority.id, (), move || {
                let node = Arc::clone(&node);
                Box::pin(async move {
                    let views = node.list_drawers().await?;
                    Ok(views
                        .drawers
                        .into_iter()
                        .map(|view| (view.drawer.drawer, view))
                        .collect())
                })
            })
            .await?;
        Ok(DrawerLease { lease, _feed: feed })
    }

    pub fn invalidate(&self, authority_id: &str) {
        self.inner.invalidate(authority_id, ());
    }

    pub fn close(&mut self) {
        self.inner.close();
    }

    #[cfg(test)]
    pub(crate) fn live_feeds(&self) -> usize {
        self.inner.live_feeds()
    }
}

impl Drop for DrawerFeeds {
    fn drop(&mut self) {
        self.close();
    }
}

/// The member-roster feeds of one host: one per `(authority, drawer)`, shared by every lease.
///
/// Dropping it ends every feed it started, so no held lease is left waiting on a stopped loop.
pub struct MemberFeeds {
    inner: SnapshotFeeds<PrincipalKey, MemberEntry, DrawerId>,
}

impl MemberFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self {
        Self {
            inner: SnapshotFeeds::new(spawn, sleep, interval),
        }
    }

    pub async fn acquire(
        &self,
        authority: &DrawerAuthority,
        drawer: DrawerRef,
    ) -> Result<MemberLease, FeedError> {
        let scope = drawer.drawer;
        let node = Arc::clone(&authority.node);
        let (lease, feed) = self
            .inner
            .acquire(&authority.id, scope, move || {
                let node = Arc::clone(&node);
                let drawer = drawer.clone();
                Box::pin(async move {
                    let members = node.list_members(drawer).await?;
                    Ok(members
                        .members
                        .into_iter()
                        .map(|entry| (entry.proxy, entry))
                        .collect())
                })
            })
            .await?;
        Ok(MemberLease { lease, _feed: feed })
    }

    pub fn invalidate(&self, authority_id: &str, drawer: DrawerId) {
        self.inner.invalidate(authority_id, drawer);
    }

    pub fn close(&mut self) {
        self.inner.close();
    }

    #[cfg(test)]
    pub(crate) fn live_feeds(&self) -> usize {
        self.inner.live_feeds()
    }
}

impl Drop for MemberFeeds {
    fn drop(&mut self) {
        self.close();
    }
}

/// The invite-roster feeds of one host: one per `(authority, drawer)`, shared by every lease.
///
/// Dropping it ends every feed it started, so no held lease is left waiting on a stopped loop.
pub struct InviteFeeds {
    inner: SnapshotFeeds<DrawerId, InviteView, DrawerId>,
}

impl InviteFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self {
        Self {
            inner: SnapshotFeeds::new(spawn, sleep, interval),
        }
    }

    pub async fn acquire(
        &self,
        authority: &DrawerAuthority,
        drawer: DrawerRef,
    ) -> Result<InviteLease, FeedError> {
        let scope = drawer.drawer;
        let node = Arc::clone(&authority.node);
        let (lease, feed) = self
            .inner
            .acquire(&authority.id, scope, move || {
                let node = Arc::clone(&node);
                let drawer = drawer.clone();
                Box::pin(async move {
                    let invites = node.list_invites(drawer).await?;
                    Ok(invites
                        .invites
                        .into_iter()
                        .map(|invite| (invite.invite_drawer.drawer, invite))
                        .collect())
                })
            })
            .await?;
        Ok(InviteLease { lease, _feed: feed })
    }

    pub fn invalidate(&self, authority_id: &str, drawer: DrawerId) {
        self.inner.invalidate(authority_id, drawer);
    }

    pub fn close(&mut self) {
        self.inner.close();
    }

    #[cfg(test)]
    pub(crate) fn live_feeds(&self) -> usize {
        self.inner.live_feeds()
    }
}

impl Drop for InviteFeeds {
    fn drop(&mut self) {
        self.close();
    }
}

type SnapshotFuture<K, V> = BoxFuture<'static, Result<BTreeMap<K, V>, PollFailure>>;
type RegistryEntry<K, V, Scope> = (FeedKey<Scope>, Weak<Feed<K, V>>);

struct SnapshotFeeds<K, V, Scope> {
    spawn: Spawn,
    sleep: Sleep,
    interval: Duration,
    feeds: Mutex<Registry<K, V, Scope>>,
}

struct Registry<K, V, Scope> {
    feeds: Vec<RegistryEntry<K, V, Scope>>,
    closed: bool,
}

impl<K, V, Scope> Default for Registry<K, V, Scope> {
    fn default() -> Self {
        Self {
            feeds: Vec::new(),
            closed: false,
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
struct FeedKey<Scope> {
    authority: String,
    scope: Scope,
}

struct Feed<K, V> {
    shared: Arc<Shared<K, V>>,
    notify: Arc<Notify>,
    // Dropping the last lease drops this sender, which ends the feed's loop.
    stop: Mutex<Option<oneshot::Sender<()>>>,
}

struct Shared<K, V> {
    projection: Projection<K, V>,
    state: watch::Sender<FeedState>,
}

impl<K, V> Feed<K, V> {
    /// Ends the loop at its next await and marks the projection unavailable rather than revoked
    /// so an in-flight snapshot cannot panic on publish while shutting down.
    fn close(&self) {
        drop(self.stop.lock().expect("feed stop poisoned").take());
        self.shared.state.send_replace(FeedState::Closed);
        self.shared.projection.mark_source_unavailable();
    }
}

#[derive(Clone, Debug)]
enum FeedState {
    Bootstrapping,
    Live,
    Denied,
    Failed(String),
    Closed,
}

impl<K, V, Scope> SnapshotFeeds<K, V, Scope>
where
    K: Ord + Clone + Send + Sync + 'static,
    V: Clone + PartialEq + Send + Sync + 'static,
    Scope: Clone + PartialEq + Eq + Send + Sync + 'static,
{
    fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self {
        Self {
            spawn,
            sleep,
            interval,
            feeds: Mutex::new(Registry::default()),
        }
    }

    fn close(&mut self) {
        let feeds = {
            let mut registry = self.feeds.lock().expect("feed registry poisoned");
            registry.closed = true;
            std::mem::take(&mut registry.feeds)
        };
        for (_, feed) in feeds {
            if let Some(feed) = feed.upgrade() {
                feed.close();
            }
        }
    }

    fn invalidate(&self, authority_id: &str, scope: Scope) {
        let feed = {
            let registry = self.feeds.lock().expect("feed registry poisoned");
            registry
                .feeds
                .iter()
                .find(|(key, _)| key.authority == authority_id && key.scope == scope)
                .and_then(|(_, feed)| feed.upgrade())
        };
        if let Some(feed) = feed {
            feed.notify.notify_one();
        }
    }

    async fn acquire<F>(
        &self,
        authority_id: &str,
        scope: Scope,
        fetch: F,
    ) -> Result<(ProjectionLease<K, V>, Arc<Feed<K, V>>), FeedError>
    where
        F: Fn() -> SnapshotFuture<K, V> + Send + 'static,
    {
        let feed = self.feed(authority_id, scope, fetch)?;
        let mut state = feed.shared.state.subscribe();
        let state = state
            .wait_for(|state| !matches!(state, FeedState::Bootstrapping))
            .await
            .expect("a feed's loop reports its state before it ends")
            .clone();
        match state {
            FeedState::Bootstrapping => unreachable!(),
            FeedState::Denied => return Err(FeedError::Denied),
            FeedState::Failed(error) => return Err(FeedError::Node(error)),
            FeedState::Closed => return Err(FeedError::Closed),
            FeedState::Live => {}
        }
        let lease = feed
            .shared
            .projection
            .acquire((), None)
            .map_err(FeedError::Acquire)?;
        Ok((lease, feed))
    }

    fn feed<F>(
        &self,
        authority_id: &str,
        scope: Scope,
        fetch: F,
    ) -> Result<Arc<Feed<K, V>>, FeedError>
    where
        F: Fn() -> SnapshotFuture<K, V> + Send + 'static,
    {
        let key = FeedKey {
            authority: authority_id.to_owned(),
            scope,
        };
        let mut registry = self.feeds.lock().expect("feed registry poisoned");
        if registry.closed {
            return Err(FeedError::Closed);
        }
        registry.feeds.retain(|(_, feed)| feed.strong_count() > 0);
        if let Some(feed) = registry
            .feeds
            .iter()
            .find(|(existing, _)| *existing == key)
            .and_then(|(_, feed)| feed.upgrade())
            // An ended feed stays alive while its old leases drain; a new lease starts afresh.
            .filter(|feed| {
                matches!(
                    *feed.shared.state.borrow(),
                    FeedState::Bootstrapping | FeedState::Live
                )
            })
        {
            return Ok(feed);
        }
        let shared = Arc::new(Shared {
            projection: Projection::new([0, 0]),
            state: watch::channel(FeedState::Bootstrapping).0,
        });
        let notify = Arc::new(Notify::new());
        let (stop_tx, stop) = oneshot::channel();
        let feed = Arc::new(Feed {
            shared: Arc::clone(&shared),
            notify: Arc::clone(&notify),
            stop: Mutex::new(Some(stop_tx)),
        });
        registry.feeds.retain(|(existing, _)| *existing != key);
        registry.feeds.push((key, Arc::downgrade(&feed)));
        drop(registry);
        (self.spawn)(Box::pin(drive(
            fetch,
            Arc::clone(&self.sleep),
            self.interval,
            shared,
            notify,
            stop,
        )));
        Ok(feed)
    }

    #[cfg(test)]
    fn live_feeds(&self) -> usize {
        let feeds = self.feeds.lock().expect("feed registry poisoned");
        feeds
            .feeds
            .iter()
            .filter(|(_, feed)| feed.strong_count() > 0)
            .count()
    }
}

/// Polls full snapshots on an interval or on demand, diffing consecutive snapshots into row
/// changes. Always publishes the bootstrap snapshot (even when empty) so `acquire` completes;
/// afterwards publishes only when rows are added, modified, or removed.
async fn drive<K, V, F>(
    fetch: F,
    sleep: Sleep,
    interval: Duration,
    shared: Arc<Shared<K, V>>,
    notify: Arc<Notify>,
    mut stop: oneshot::Receiver<()>,
) where
    K: Ord + Clone,
    V: Clone + PartialEq,
    F: Fn() -> SnapshotFuture<K, V>,
{
    let mut prev: BTreeMap<K, V> = BTreeMap::new();
    let mut revision: u64 = 0;
    let mut live = false;
    loop {
        if !matches!(stop.try_recv(), Ok(None)) {
            return;
        }
        let snapshot = match futures::future::select(&mut stop, fetch()).await {
            futures::future::Either::Left(_) => return,
            futures::future::Either::Right((result, _)) => result,
        };
        if !matches!(stop.try_recv(), Ok(None)) {
            return;
        }
        match snapshot {
            Ok(next) => {
                if !live {
                    revision += 1;
                    let row_version = Version::new(0, revision);
                    let changes = next
                        .iter()
                        .map(|(key, value)| Change::Upsert {
                            key: key.clone(),
                            row_version,
                            value: value.clone(),
                            evidence: RowEvidence::Authoritative,
                            write_context: None,
                        })
                        .collect();
                    shared.projection.publish(changes);
                    prev = next;
                    live = true;
                    shared.state.send_replace(FeedState::Live);
                } else {
                    let next_revision = revision + 1;
                    let changes = diff_snapshots(&prev, &next, Version::new(0, next_revision));
                    if !changes.is_empty() {
                        revision = next_revision;
                        shared.projection.publish(changes);
                        prev = next;
                    }
                }
            }
            Err(PollFailure::Denied) => {
                shared.state.send_replace(FeedState::Denied);
                shared.projection.mark_source_unavailable();
                return;
            }
            Err(PollFailure::Unavailable(error)) => {
                if !live {
                    shared.state.send_replace(FeedState::Failed(error));
                    shared.projection.mark_source_unavailable();
                    return;
                }
                // Transient hiccup after bootstrap: keep the last snapshot and retry next tick.
            }
        }
        if !matches!(stop.try_recv(), Ok(None)) {
            return;
        }
        // `invalidate()` called while a fetch was in flight stores a permit on `Notify`; consume
        // it here so we re-fetch immediately without starting a timer.
        if notify.notified().now_or_never().is_some() {
            continue;
        }
        let notified = pin!(notify.notified());
        let wait = futures::future::select(notified, (sleep)(interval));
        if let futures::future::Either::Left(_) = futures::future::select(&mut stop, wait).await {
            return;
        }
    }
}

fn diff_snapshots<K, V>(
    prev: &BTreeMap<K, V>,
    next: &BTreeMap<K, V>,
    row_version: Version,
) -> Vec<Change<K, V>>
where
    K: Ord + Clone,
    V: Clone + PartialEq,
{
    let mut changes = Vec::new();
    for (key, value) in next {
        if prev.get(key) != Some(value) {
            changes.push(Change::Upsert {
                key: key.clone(),
                row_version,
                value: value.clone(),
                evidence: RowEvidence::Authoritative,
                write_context: None,
            });
        }
    }
    for key in prev.keys() {
        if !next.contains_key(key) {
            changes.push(Change::Remove {
                key: key.clone(),
                row_version,
            });
        }
    }
    changes
}
