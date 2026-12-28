//! The Clay host's document collections over a node's cabinet (ADR 054).
//!
//! A micro never streams everything its grants reach. It mounts a query, and the host keeps
//! one feed per query and authority: one upstream `pollDatums` loop publishing into one
//! [`Projection`], which every lease on it reads from. The feed lives while a lease holds it,
//! and the last lease dropping stops the loop.
//!
//! A feed belongs to one authority: it polls with that authority's own capability, so the node
//! filters every page by the authority's reach (ADR 025 §2, §6) and the host holds no grants.
//! Today the authority is one micro, so its queries share feeds; values, shared by version
//! across authorities, come later.
//!
//! A poll reads the node's datum-set index, so a row carries a version, never a value: no feed
//! hydrates a document.

use std::sync::Arc;
use std::time::Duration;

use big_cabinet_core::doc::DatumPage;
use big_cabinet_core::doc::DocsError;
use big_cabinet_core::doc::PollDatums;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::service::DrawerInvites;
use big_cabinet_core::drawer::service::DrawerMembers;
use big_cabinet_core::drawer::service::DrawerViews;
use big_cabinet_core::drawer::service::DrawersError;
use futures::future::BoxFuture;

mod datums;
pub use datums::Authority;
pub use datums::BootstrapCeiling;
pub use datums::DatumFeeds;
pub use datums::DatumLease;
pub use datums::DatumRow;
pub use datums::DatumSelector;
pub use datums::FeedError;
pub use datums::RowKey;

mod drawers;
pub use drawers::DrawerAuthority;
pub use drawers::DrawerFeeds;
pub use drawers::DrawerLease;
pub use drawers::InviteFeeds;
pub use drawers::InviteLease;
pub use drawers::MemberFeeds;
pub use drawers::MemberLease;

#[cfg(any(test, feature = "fake"))]
pub mod fake;

#[cfg(test)]
mod tests;

/// Why a poll did not answer with a page. A feed keeps the two apart: losing what the query
/// needs ends it for good, while a node that could not answer leaves it to be started again.
#[derive(Debug, thiserror::Error)]
pub enum PollFailure {
    /// The node refused the poll under the authority's capability.
    #[error("the authority's capability does not reach this query")]
    Denied,
    /// The node, or the way to it, could not answer.
    #[error("the node failed: {0}")]
    Unavailable(String),
}

impl From<DocsError> for PollFailure {
    fn from(error: DocsError) -> Self {
        match error {
            DocsError::Denied => Self::Denied,
            other => Self::Unavailable(other.to_string()),
        }
    }
}

impl From<DrawersError> for PollFailure {
    fn from(error: DrawersError) -> Self {
        match error {
            DrawersError::Denied => Self::Denied,
            other => Self::Unavailable(other.to_string()),
        }
    }
}

/// The node's document methods, as one authority reaches them.
///
/// The real implementation dispatches over XRPC, signed as the actor the capability in each
/// request is bound to. The fake answers from memory.
pub trait CabinetDocs: Send + Sync + 'static {
    fn poll_datums(
        &self,
        request: PollDatums,
    ) -> BoxFuture<'static, Result<DatumPage, PollFailure>>;
}

/// The node's drawer observation methods, as one authority reaches them.
///
/// The real implementation dispatches over XRPC under the authority's credential or capability.
/// Tests answer from memory.
pub trait CabinetDrawers: Send + Sync + 'static {
    fn list_drawers(&self) -> BoxFuture<'static, Result<DrawerViews, PollFailure>>;

    fn list_members(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerMembers, PollFailure>>;

    fn list_invites(
        &self,
        drawer: DrawerRef,
    ) -> BoxFuture<'static, Result<DrawerInvites, PollFailure>>;
}

/// Starts a host task. The host chooses the executor; a feed's loop is one such task.
pub type Spawn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;

/// Waits for a duration on the host's clock. Snapshot-polled feeds take this rather than
/// `tokio::time` so `clay_cabinet` stays portable across native and wasm hosts.
pub type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;
