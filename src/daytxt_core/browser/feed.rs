//! One leased selection and the mirror of it a board follows.

use crate::browser::BrowseError;
use crate::browser::Session;
use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawerMembers;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::InviteView;
use big_cabinet_core::drawer::service::MemberEntry;
use big_cabinet_core::drawer::service::PrincipalKey;
use big_cabinet_core::drawer::views::DrawerView;
use clay_cabinet::CabinetDocs;
use clay_cabinet::CabinetDrawers;
use clay_cabinet::DatumLease;
use clay_cabinet::DatumRow;
use clay_cabinet::DrawerLease;
use clay_cabinet::InviteLease;
use clay_cabinet::MemberLease;
use clay_cabinet::PollFailure;
use clay_cabinet::RowKey;
use clay_collection::Change;
use clay_collection::Cursor;
use clay_collection::ProjectionLease;
use clay_collection::ReadError;
use clay_collection::ReadLimits;
use clay_node::Operator;
use futures::future::BoxFuture;
use service_core_rs::ClientError;
use std::collections::BTreeMap;

/// The node's `pollDatums` as one authority reaches it: the operator's port, asked that one
/// method. Which handle a poll presents, and so what it may reach, is in the request.
pub(crate) struct NodeDocs {
    operator: Operator,
}

impl NodeDocs {
    pub(crate) fn new(operator: Operator) -> Self {
        Self { operator }
    }
}

impl CabinetDocs for NodeDocs {
    fn poll_datums(
        &self,
        request: PollDatums,
    ) -> BoxFuture<'static, Result<DatumPage, PollFailure>> {
        // The poll is started here, so that the answer is all the box waits for.
        let poll = self.operator.poll_datums(request);
        Box::pin(async move {
            match poll.await {
                Ok(page) => Ok(page),
                Err(ClientError::Method(error)) => Err(PollFailure::from(error)),
                // A refusal is the node's answer, and says the handle reached nothing; this says
                // only that the answer never arrived.
                Err(ClientError::Transport { message, .. }) => {
                    Err(PollFailure::Unavailable(message))
                }
            }
        })
    }
}

/// The node's drawer/member/invite observation methods over the operator's port.
pub(crate) struct NodeDrawers {
    operator: Operator,
}

impl NodeDrawers {
    pub(crate) fn new(operator: Operator) -> Self {
        Self { operator }
    }
}

fn drawer_poll_error(
    error: ClientError<big_cabinet_core::drawer::service::DrawersError>,
) -> PollFailure {
    match error {
        ClientError::Method(error) => PollFailure::from(error),
        ClientError::Transport { message, .. } => PollFailure::Unavailable(message),
    }
}

impl CabinetDrawers for NodeDrawers {
    fn list_drawers(&self) -> BoxFuture<'static, Result<DrawerViews, PollFailure>> {
        let call = self.operator.list_drawers();
        Box::pin(async move { call.await.map_err(drawer_poll_error) })
    }

    fn list_members(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerMembers, PollFailure>> {
        let call = self.operator.list_members(drawer);
        Box::pin(async move { call.await.map_err(drawer_poll_error) })
    }

    fn list_invites(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerInvites, PollFailure>> {
        let call = self.operator.list_invites(drawer);
        Box::pin(async move { call.await.map_err(drawer_poll_error) })
    }
}

/// What a board knows of the nodes it names in a drawer, as far as the node's own index answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    /// The feed has not answered the whole replay yet. The rows so far are a part of the
    /// answer, and an empty board says nothing.
    Partial,
    /// The node's index replayed to its boundary and the feed is live. This is what this node
    /// knows now, and no statement about a peer's: it settles a write into its index after the
    /// write answers, so a board opened at that instant can replay empty and still receive the
    /// row on its next page.
    Replayed,
}

/// The rows of one leased query: `(document, datum key) → {the document's heads, the datum's
/// version}`. The board owns the lease, so dropping it drops the feed when nothing else holds one.
pub struct BoardRows {
    session: Session,
    generation: u64,
    lease: DatumLease,
    committed: Option<Cursor>,
    rows: BTreeMap<RowKey, DatumRow>,
    coverage: Coverage,
}

impl BoardRows {
    pub(crate) fn new(session: Session, generation: u64, lease: DatumLease) -> Self {
        Self {
            session,
            generation,
            lease,
            committed: None,
            rows: BTreeMap::new(),
            coverage: Coverage::Partial,
        }
    }

    /// The visit this board was leased in.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether the session is still on the visit this board belongs to.
    pub fn is_current(&self) -> bool {
        self.session.generation() == self.generation
    }

    pub fn coverage(&self) -> Coverage {
        self.coverage
    }

    pub fn row(&self, key: &RowKey) -> Option<&DatumRow> {
        self.rows.get(key)
    }

    /// Every row held, in key order.
    pub fn rows(&self) -> impl Iterator<Item = (&RowKey, &DatumRow)> {
        self.rows.iter()
    }

    /// Applies what the feed has published since the last call, waiting for it if there is
    /// nothing yet.
    ///
    /// A board the session has left is not read at all, and a page that was already awaited when
    /// the session left its visit is refused as [`BrowseError::Superseded`] with nothing of it
    /// applied. A read that started while the visit was current and completes after it is the
    /// second case: the page is in the board's hands by then, and only this check keeps it out.
    pub async fn follow(&mut self) -> Result<(), BrowseError> {
        if !self.is_current() {
            return Err(BrowseError::Superseded);
        }
        let page = self
            .lease
            .lease
            .read(self.committed.clone(), ReadLimits::default())
            .await
            .map_err(|error| match error {
                ReadError::ResetRequired => BrowseError::Reset,
                ReadError::SourceUnavailable => {
                    BrowseError::Unavailable("the feed ended".to_owned())
                }
                ReadError::Revoked => BrowseError::Denied,
            })?;
        if !self.is_current() {
            return Err(BrowseError::Superseded);
        }
        for transaction in page.transactions {
            for change in transaction.changes {
                match change {
                    Change::Upsert { key, value, .. } => {
                        self.rows.insert(key, value);
                    }
                    Change::Remove { key, .. } => {
                        self.rows.remove(&key);
                    }
                }
            }
        }
        // The page is applied before its cursor is kept: a page that changes nothing still moves
        // the board forward.
        self.committed = Some(page.through);
        if page.bootstrap_complete {
            self.coverage = Coverage::Replayed;
        }
        Ok(())
    }
}

/// Shared row-mirror helper for snapshot-backed `clay_cabinet` leases (drawers, members, invites).
struct SnapshotMirror<K, V> {
    committed: Option<Cursor>,
    rows: BTreeMap<K, V>,
}

impl<K: Ord + Clone, V: Clone> SnapshotMirror<K, V> {
    fn new() -> Self {
        Self {
            committed: None,
            rows: BTreeMap::new(),
        }
    }

    async fn follow(&mut self, lease: &mut ProjectionLease<K, V>) -> Result<(), BrowseError> {
        let page = lease
            .read(self.committed.clone(), ReadLimits::default())
            .await
            .map_err(|error| match error {
                ReadError::ResetRequired => BrowseError::Reset,
                ReadError::SourceUnavailable => {
                    BrowseError::Unavailable("the feed ended".to_owned())
                }
                ReadError::Revoked => BrowseError::Denied,
            })?;
        for transaction in page.transactions {
            for change in transaction.changes {
                match change {
                    Change::Upsert { key, value, .. } => {
                        self.rows.insert(key, value);
                    }
                    Change::Remove { key, .. } => {
                        self.rows.remove(&key);
                    }
                }
            }
        }
        self.committed = Some(page.through);
        Ok(())
    }

    fn values(&self) -> Vec<V> {
        self.rows.values().cloned().collect()
    }
}

/// Live mirror of the operator's drawers from [`clay_cabinet::DrawerFeeds`].
pub(crate) struct DrawerRows {
    lease: DrawerLease,
    mirror: SnapshotMirror<DrawerId, DrawerView>,
}

impl DrawerRows {
    pub(crate) fn new(lease: DrawerLease) -> Self {
        Self {
            lease,
            mirror: SnapshotMirror::new(),
        }
    }

    pub(crate) async fn follow(&mut self) -> Result<(), BrowseError> {
        self.mirror.follow(&mut self.lease.lease).await
    }

    pub(crate) fn rows(&self) -> Vec<DrawerView> {
        self.mirror.values()
    }
}

impl Session {
    /// Keep a snapshot visible only while the same drawer and descriptor remain
    /// readable. The profile and view share a drawer feed, not a polling loop each.
    pub(super) async fn access_loss(&self, drawer: &DrawerRef) -> BrowseError {
        use big_cabinet_core::drawer::views::Standing;
        let mut feed = match self.drawers_feed().await {
            Ok(feed) => feed,
            Err(error) => return error,
        };
        loop {
            let Some(row) = feed
                .mirror
                .rows
                .get(&drawer.drawer)
                .filter(|row| row.drawer == *drawer)
            else {
                return BrowseError::UnknownDrawer;
            };
            match row.standing {
                Standing::Lapsed => return BrowseError::Lapsed,
                Standing::Relay => return BrowseError::Denied,
                Standing::Member { .. } | Standing::Owner => {}
            }
            if let Err(error) = feed.follow().await {
                return error;
            }
        }
    }
}

/// Live mirror of one drawer's member roster from [`clay_cabinet::MemberFeeds`].
pub(crate) struct MemberRows {
    lease: MemberLease,
    mirror: SnapshotMirror<PrincipalKey, MemberEntry>,
}

impl MemberRows {
    pub(crate) fn new(lease: MemberLease) -> Self {
        Self {
            lease,
            mirror: SnapshotMirror::new(),
        }
    }

    pub(crate) async fn follow(&mut self) -> Result<(), BrowseError> {
        self.mirror.follow(&mut self.lease.lease).await
    }

    pub(crate) fn rows(&self) -> Vec<MemberEntry> {
        self.mirror.values()
    }
}

/// Live mirror of one drawer's invites and pending join requests from [`clay_cabinet::InviteFeeds`].
pub(crate) struct InviteRows {
    lease: InviteLease,
    mirror: SnapshotMirror<DrawerId, InviteView>,
}

impl InviteRows {
    pub(crate) fn new(lease: InviteLease) -> Self {
        Self {
            lease,
            mirror: SnapshotMirror::new(),
        }
    }

    pub(crate) async fn follow(&mut self) -> Result<(), BrowseError> {
        self.mirror.follow(&mut self.lease.lease).await
    }

    pub(crate) fn rows(&self) -> Vec<InviteView> {
        self.mirror.values()
    }
}
