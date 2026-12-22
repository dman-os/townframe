//! What the shell opens, and what it can do there.

use crate::browser::feed::BoardRows;
use crate::browser::feed::NodeDocs;
use big_cabinet_core::DatumTag;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::CapId;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::datum::DatumMember;
use big_cabinet_core::doc::DatumKinds;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::DrawerReach;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::DrawerAccess;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::ListDrawers;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::Standing;
use clay_cabinet::Authority;
use clay_cabinet::BootstrapCeiling;
use clay_cabinet::CabinetDocs;
use clay_cabinet::DatumFeeds;
use clay_cabinet::DatumSelector;
use clay_cabinet::FeedError;
use clay_cabinet::Spawn;
use clay_node::Operator;
use daytxt_views::Note;
use daytxt_views::Query;
use daytxt_views::query::QueryError;
use service_core_rs::ClientError;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::rc::Rc;
use std::sync::Arc;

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
    /// The board cannot be completed and must not be shown as one.
    #[error("the notes of the drawer are unavailable: {0}")]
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

/// The shell's browsing of one node, through the operator's port. Clones share one generation
/// count, so every clone agrees on which visit is current. It lives on one thread, like the
/// operator's own calls.
#[derive(Clone)]
pub struct Session {
    operator: Operator,
    node: Arc<NodeDocs>,
    spawn: Spawn,
    page_limit: u32,
    hold_ms: u32,
    ceiling: BootstrapCeiling,
    current: Rc<Cell<u64>>,
}

impl Session {
    /// A session whose feeds run as `spawn` starts them: a host task on native, the worker's own
    /// executor in a browser.
    pub fn new(operator: Operator, spawn: Spawn) -> Self {
        Self::with_policy(operator, spawn, PAGE_LIMIT, HOLD_MS, CEILING)
    }

    /// A session with its own page size, hold and bootstrap ceiling.
    pub fn with_policy(
        operator: Operator,
        spawn: Spawn,
        page_limit: u32,
        hold_ms: u32,
        ceiling: BootstrapCeiling,
    ) -> Self {
        Self {
            node: Arc::new(NodeDocs::new(operator.clone())),
            operator,
            spawn,
            page_limit,
            hold_ms,
            ceiling,
            current: Rc::new(Cell::new(0)),
        }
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
        let drawers = self.drawers().await;
        still_current()?;
        let view = drawers?
            .into_iter()
            .find(|view| view.drawer == *drawer)
            .ok_or(BrowseError::UnknownDrawer)?;
        if matches!(view.standing, Standing::Lapsed { .. }) {
            return Err(BrowseError::Lapsed);
        }
        // Reading notes is all a visit does. Anything that changes the node takes another handle,
        // minted where the change is made.
        let reach = DrawerReach {
            access: DrawerAccess::Read,
            read: DatumKinds::Only(
                [DatumTag::new(Note::ID).expect("a datum id is a datum tag")].into(),
            ),
            write: DatumKinds::Only(BTreeSet::new()),
        };
        let handle = self
            .operator
            .call(MintDocCapability {
                capability: None,
                subject: None,
                rights: Rights::USE,
                scope: DocScope {
                    // The docs service names a drawer by its node's key, spelled as a document id.
                    drawers: [(DocId::new(drawer.drawer.node().0), reach)].into(),
                    ..DocScope::default()
                },
            })
            .await;
        still_current()?;
        let handle = handle.map_err(node)?;
        Ok(Visit {
            session: self.clone(),
            generation,
            drawer: drawer.clone(),
            capability: handle.capability_id,
            feeds: DatumFeeds::new(
                Arc::clone(&self.spawn),
                self.page_limit,
                self.hold_ms,
                self.ceiling,
            ),
        })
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

    /// The scoped docs handle this visit reads with, for a read made on purpose: the value of
    /// one note, at current or pinned heads.
    pub fn capability(&self) -> CapId {
        self.capability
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
        let authority = Authority {
            id: format!("dayframe.browser/{}", self.generation),
            node: Arc::clone(&self.session.node) as Arc<dyn CabinetDocs>,
            capability: self.capability,
        };
        let lease = self
            .feeds
            .acquire(&authority, DatumSelector { predicate, datums })
            .await
            .map_err(|error| match error {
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
            })?;
        let mut board = BoardRows::new(self.session.clone(), self.generation, lease);
        // The lease's first read is of what the feed published in catching up, and answers at
        // once. A visit replaced while this one waited is caught here, before any row is applied.
        board.follow().await?;
        Ok(board)
    }
}

impl Drop for Visit {
    fn drop(&mut self) {
        self.feeds.close();
    }
}

/// The node's answer to one of the operator's calls.
fn node<E: std::fmt::Display>(error: ClientError<E>) -> BrowseError {
    match error {
        ClientError::Method(error) => BrowseError::Node(error.to_string()),
        ClientError::Transport { message, .. } => BrowseError::Node(message),
    }
}
