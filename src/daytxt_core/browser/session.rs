//! What the shell opens, and what it can do there.

use crate::browser::document::note_kind;
use crate::browser::feed::BoardRows;
use crate::browser::feed::DrawerRows;
use crate::browser::feed::InviteRows;
use crate::browser::feed::MemberRows;
use crate::browser::feed::NodeDocs;
use crate::browser::feed::NodeDrawers;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;
use clay_cabinet::Authority;
use clay_cabinet::BootstrapCeiling;
use clay_cabinet::CabinetDocs;
use clay_cabinet::CabinetDrawers;
use clay_cabinet::DatumFeeds;
use clay_cabinet::DatumSelector;
use clay_cabinet::DrawerAuthority;
use clay_cabinet::DrawerFeeds;
use clay_cabinet::FeedError;
use clay_cabinet::InviteFeeds;
use clay_cabinet::MemberFeeds;
use clay_cabinet::Sleep;
use clay_cabinet::Spawn;
use clay_node::Operator;
use daytxt_views::Query;
use daytxt_views::query::QueryError;
use service_core_rs::ClientError;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

/// Authority id used for host-side operator drawer/member/invite feeds.
const OPERATOR_AUTHORITY: &str = "dayframe.browser.operator";
/// Cadence for host-side snapshot feeds (drawers, members, invites). Local mutations wake feeds
/// immediately via `invalidate`, so this only governs how quickly remote peer updates surface.
const SNAPSHOT_INTERVAL: Duration = Duration::from_millis(1_500);

/// The page size a board's polls ask for.
const PAGE_LIMIT: u32 = 256;
/// How long a caught-up feed lets the node hold an empty page. The node caps it at 15 seconds.
const HOLD_MS: u32 = 10_000;
/// What one visit takes in before it has caught up, beyond which its feed stops as unavailable.
const CEILING: BootstrapCeiling = BootstrapCeiling {
    pages: 64,
    rows: 4_096,
};

/// Why the shell cannot show what was asked for. None of these is an empty drawer.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum BrowseError {
    /// The stored query is not one this build runs.
    #[error("this build does not run the query: {0}")]
    Unsupported(#[from] QueryError),
    /// The node does not hold the drawer that was asked for.
    #[error("this node holds no such drawer")]
    UnknownDrawer,
    /// The drawer is known, and the operator no longer stands in it.
    #[error("standing in that drawer has lapsed")]
    Lapsed,
    /// The node refused: the handle does not reach what was asked of it.
    #[error("the node refused")]
    Denied,
    /// The document is listed and its contents have not arrived on this node. It is not empty.
    #[error("the document has not arrived on this device")]
    NotHere,
    /// A checked write lost a race; keep the draft for comparison.
    #[error("the document changed since it was read")]
    Conflict,
    #[error("invalid navigation profile: {0}")]
    InvalidProfile(#[from] daytxt_views::navigation::ArrangementError),
    #[error("profile record {0} is not accepted on this device")]
    IncompleteProfile(big_cabinet_core::DatumKey),
    #[error("the navigation profile has no changes to save")]
    UnchangedProfile,
    #[error("cannot open Themes: {0}")]
    InvalidThemes(&'static str),
    /// The board cannot be completed and must not be shown as one.
    #[error("the selected rows are unavailable: {0}")]
    Unavailable(String),
    /// The answer belongs to a visit the session has already left.
    #[error("the session has moved on to another drawer")]
    Superseded,
    /// The board fell behind its feed. Drop it and lease the query again.
    #[error("the board fell behind its feed")]
    Reset,
    /// The node or the way to it failed.
    #[error("the node failed: {0}")]
    Node(String),
}

/// Host-side deduplicated snapshot feeds for drawers, members, and invites.
struct DrawerRegistries {
    drawers: DrawerFeeds,
    members: MemberFeeds,
    invites: InviteFeeds,
}

/// The shell's browsing of one node, through the operator's port. Clones share one generation
/// count, so every clone agrees on which visit is current. It lives on one thread, like the
/// operator's own calls.
#[derive(Clone)]
pub struct Session {
    operator: Operator,
    node: Arc<NodeDocs>,
    drawers_node: Arc<NodeDrawers>,
    registries: Rc<DrawerRegistries>,
    spawn: Spawn,
    page_limit: u32,
    hold_ms: u32,
    ceiling: BootstrapCeiling,
    current: Rc<Cell<u64>>,
}

impl Session {
    /// A session whose feeds run as `spawn` and `sleep` drive them: a host task and timer on
    /// native, the page's executor and `setTimeout` in a browser.
    pub fn new(operator: Operator, spawn: Spawn, sleep: Sleep) -> Self {
        Self::with_policy(operator, spawn, sleep, PAGE_LIMIT, HOLD_MS, CEILING)
    }

    /// A session with its own page size, hold and bootstrap ceiling.
    pub fn with_policy(
        operator: Operator,
        spawn: Spawn,
        sleep: Sleep,
        page_limit: u32,
        hold_ms: u32,
        ceiling: BootstrapCeiling,
    ) -> Self {
        let registries = Rc::new(DrawerRegistries {
            drawers: DrawerFeeds::new(Arc::clone(&spawn), Arc::clone(&sleep), SNAPSHOT_INTERVAL),
            members: MemberFeeds::new(Arc::clone(&spawn), Arc::clone(&sleep), SNAPSHOT_INTERVAL),
            invites: InviteFeeds::new(Arc::clone(&spawn), sleep, SNAPSHOT_INTERVAL),
        });
        Self {
            node: Arc::new(NodeDocs::new(operator.clone())),
            drawers_node: Arc::new(NodeDrawers::new(operator.clone())),
            registries,
            operator,
            spawn,
            page_limit,
            hold_ms,
            ceiling,
            current: Rc::new(Cell::new(0)),
        }
    }

    pub(super) fn operator(&self) -> &Operator {
        &self.operator
    }

    fn drawer_authority(&self) -> DrawerAuthority {
        DrawerAuthority {
            id: OPERATOR_AUTHORITY.to_owned(),
            node: Arc::clone(&self.drawers_node) as Arc<dyn CabinetDrawers>,
        }
    }

    /// Leases the host-side live drawer listing feed and applies its initial bootstrap snapshot.
    pub(crate) async fn drawers_feed(&self) -> Result<DrawerRows, BrowseError> {
        let lease = self
            .registries
            .drawers
            .acquire(&self.drawer_authority())
            .await
            .map_err(feed_error)?;
        let mut rows = DrawerRows::new(lease);
        rows.follow().await?;
        Ok(rows)
    }

    /// Leases the host-side live member roster feed for `drawer` and applies its initial snapshot.
    pub(crate) async fn members_feed(&self, drawer: &DrawerRef) -> Result<MemberRows, BrowseError> {
        let lease = self
            .registries
            .members
            .acquire(&self.drawer_authority(), drawer.clone())
            .await
            .map_err(feed_error)?;
        let mut rows = MemberRows::new(lease);
        rows.follow().await?;
        Ok(rows)
    }

    /// Leases the host-side live invites feed for `drawer` and applies its initial snapshot.
    pub(crate) async fn invites_feed(&self, drawer: &DrawerRef) -> Result<InviteRows, BrowseError> {
        let lease = self
            .registries
            .invites
            .acquire(&self.drawer_authority(), drawer.clone())
            .await
            .map_err(feed_error)?;
        let mut rows = InviteRows::new(lease);
        rows.follow().await?;
        Ok(rows)
    }

    pub(crate) fn invalidate_drawers(&self) {
        self.registries.drawers.invalidate(OPERATOR_AUTHORITY);
    }

    pub(crate) fn invalidate_members(&self, drawer: DrawerId) {
        self.registries
            .members
            .invalidate(OPERATOR_AUTHORITY, drawer);
    }

    pub(crate) fn invalidate_invites(&self, drawer: DrawerId) {
        self.registries
            .invites
            .invalidate(OPERATOR_AUTHORITY, drawer);
    }

    /// The visit the session is on: the generation every current board must carry.
    pub fn generation(&self) -> u64 {
        self.current.get()
    }

    /// Every drawer the operator stands in, lapsed ones among them.
    pub async fn drawers(&self) -> Result<Vec<DrawerView>, BrowseError> {
        let listed = self
            .operator
            .call(ListDrawers { capability: None })
            .await
            .map_err(node)?;
        Ok(listed.drawers)
    }

    /// Configuration access also checks the exact descriptor, without starting a visit.
    pub(super) async fn check_drawer(&self, drawer: &DrawerRef) -> Result<(), BrowseError> {
        let view = self
            .drawers()
            .await?
            .into_iter()
            .find(|view| view.drawer == *drawer)
            .ok_or(BrowseError::UnknownDrawer)?;
        if matches!(view.standing, Standing::Lapsed) {
            return Err(BrowseError::Lapsed);
        }
        Ok(())
    }

    /// Opens `drawer` as the session's current visit, retiring every visit before it.
    ///
    /// The drawer must be one the node lists for the operator, drawer and descriptor together,
    /// and one the operator still stands in. A stored query's naming of a drawer is not a say in
    /// this: the visit reaches the drawer that was opened and no other.
    ///
    /// Of two visits opened at once the later one stands, whichever the node answers first: the
    /// earlier is refused as [`BrowseError::Superseded`].
    pub async fn visit(&self, drawer: &DrawerRef) -> Result<Visit, BrowseError> {
        let generation = self
            .current
            .get()
            .checked_add(1)
            .expect("visit generation exhausted");
        self.current.set(generation);
        // This visit keeps the generation it opened with. Reading the count again once the node
        // has answered would give a slow visit the generation of the one that replaced it.
        let still_current = || {
            if self.current.get() == generation {
                Ok(())
            } else {
                Err(BrowseError::Superseded)
            }
        };
        let checked = self.check_drawer(drawer).await;
        still_current()?;
        checked?;
        // Reading notes is all a visit does. Anything that changes the node takes another handle,
        // minted where the change is made.
        let reach = DrawerReach {
            access: DrawerAccess::Read,
            read: DatumKinds::Only([note_kind()].into()),
            write: DatumKinds::Only(BTreeSet::new()),
        };
        let capability = self.docs_handle(drawer, reach).await;
        still_current()?;
        let capability = capability?;
        Ok(Visit {
            session: self.clone(),
            generation,
            drawer: drawer.clone(),
            capability,
            feeds: self.datum_feeds(),
        })
    }

    pub(super) fn datum_feeds(&self) -> DatumFeeds {
        DatumFeeds::new(
            Arc::clone(&self.spawn),
            self.page_limit,
            self.hold_ms,
            self.ceiling,
        )
    }

    pub(super) async fn lease_board(
        &self,
        generation: u64,
        feeds: &DatumFeeds,
        capability: CapId,
        selector: DatumSelector,
    ) -> Result<BoardRows, BrowseError> {
        if self.generation() != generation {
            return Err(BrowseError::Superseded);
        }
        let authority = Authority {
            id: format!("dayframe.browser/{generation}"),
            node: Arc::clone(&self.node) as Arc<dyn CabinetDocs>,
            capability,
        };
        let lease = feeds
            .acquire(&authority, selector)
            .await
            .map_err(feed_error)?;
        let mut board = BoardRows::new(self.clone(), generation, lease);
        // The first read answers from the replay and checks the generation again before
        // applying any row, including when the visit changed during acquisition.
        board.follow().await?;
        Ok(board)
    }
}

/// One drawer the session has open. Its docs handle reads the notes of that drawer and nothing
/// else; its feeds live as long as the visit does.
///
/// Dropping a visit ends every feed it started and cuts off every board leased from it.
pub struct Visit {
    session: Session,
    generation: u64,
    drawer: DrawerRef,
    capability: CapId,
    feeds: DatumFeeds,
}

impl Visit {
    /// The generation this visit opened.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether the session is still on this visit.
    pub fn is_current(&self) -> bool {
        self.session.generation() == self.generation
    }

    pub fn drawer(&self) -> &DrawerRef {
        &self.drawer
    }

    /// The handle that reads the notes of this drawer.
    pub(super) fn capability(&self) -> CapId {
        self.capability
    }

    pub(super) fn operator(&self) -> &Operator {
        self.session.operator()
    }

    /// Leases the rows `query` selects in this visit's drawer and returns their board once the
    /// node has replayed them.
    ///
    /// A board depends on the query and the drawer, not on a presentation: a list shown as tiles
    /// reads the same board. Leasing again starts another feed.
    pub async fn notes(&self, query: &Query) -> Result<BoardRows, BrowseError> {
        if !self.is_current() {
            return Err(BrowseError::Superseded);
        }
        let (predicate, datums) = query.lower(&self.drawer)?;
        self.session
            .lease_board(
                self.generation,
                &self.feeds,
                self.capability,
                DatumSelector { predicate, datums },
            )
            .await
    }
}

fn feed_error(error: FeedError) -> BrowseError {
    match error {
        FeedError::Denied => BrowseError::Denied,
        FeedError::Node(error) => BrowseError::Node(error),
        FeedError::TooLarge { pages, rows } => BrowseError::Unavailable(format!(
            "more than {rows} rows or {pages} pages before the drawer was replayed"
        )),
        FeedError::Closed => BrowseError::Superseded,
        FeedError::Acquire(acquire) => match acquire {
            clay_collection::AcquireError::Revoked => BrowseError::Denied,
            clay_collection::AcquireError::SourceUnavailable => {
                BrowseError::Unavailable("the feed ended".to_owned())
            }
            clay_collection::AcquireError::ResetRequired
            | clay_collection::AcquireError::InvalidSelector
            | clay_collection::AcquireError::UnauthorizedSelector => {
                BrowseError::Unavailable(format!("the feed refused the lease: {acquire:?}"))
            }
        },
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        self.feeds.close();
    }
}

/// The node's answer to one of the operator's calls.
pub(super) fn node<E: std::fmt::Display>(error: ClientError<E>) -> BrowseError {
    match error {
        ClientError::Method(error) => BrowseError::Node(error.to_string()),
        ClientError::Transport { message, .. } => BrowseError::Node(message),
    }
}
