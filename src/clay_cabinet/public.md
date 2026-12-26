# Public API of `clay_cabinet`

Written by `cargo x guardrails api --package clay_cabinet --bless`.

External crates in signatures: `futures`.

## clay_cabinet

```rust
#[derive(Clone)]
pub struct Authority {
    pub id: String,
    pub node: Arc<dyn CabinetDocs>,
    pub capability: CapId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BootstrapCeiling {
    pub pages: u32,
    pub rows: usize,
}

pub trait CabinetDocs: Send + Sync + 'static {
    fn poll_datums(
        &self,
        request: PollDatums,
    ) -> BoxFuture<'static, Result<DatumPage, PollFailure>>;
}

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

pub struct DatumFeeds { /* private fields */ }
impl DatumFeeds {
    pub fn new(
        spawn: Spawn,
        page_limit: u32,
        hold_ms: u32,
        ceiling: BootstrapCeiling,
    ) -> Self;
    pub fn close(&mut self);
    pub async fn acquire(
        &self,
        authority: &Authority,
        selector: DatumSelector,
    ) -> Result<DatumLease, FeedError>;
}
impl Drop for DatumFeeds;

pub struct DatumLease {
    pub lease: ProjectionLease<RowKey, DatumRow>,
    /* private fields */
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatumRow {
    pub doc_heads: Vec<ChangeHash>,
    pub version: DatumVersion,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatumSelector {
    pub predicate: Predicate,
    pub datums: DatumSelection,
}

#[derive(Clone)]
pub struct DrawerAuthority {
    pub id: String,
    pub node: Arc<dyn CabinetDrawers>,
}

pub struct DrawerFeeds { /* private fields */ }
impl DrawerFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self;
    pub async fn acquire(
        &self,
        authority: &DrawerAuthority,
    ) -> Result<DrawerLease, FeedError>;
    pub fn invalidate(&self, authority_id: &str);
    pub fn close(&mut self);
}
impl Drop for DrawerFeeds;

pub struct DrawerLease {
    pub lease: ProjectionLease<DrawerId, DrawerView>,
    /* private fields */
}

#[derive(Debug, thiserror::Error)]
pub enum FeedError {
    Denied,
    Node(String),
    Acquire(AcquireError),
    TooLarge { pages: u32, rows: usize },
    Closed,
}

pub struct InviteFeeds { /* private fields */ }
impl InviteFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self;
    pub async fn acquire(
        &self,
        authority: &DrawerAuthority,
        drawer: DrawerRef,
    ) -> Result<InviteLease, FeedError>;
    pub fn invalidate(&self, authority_id: &str, drawer: DrawerId);
    pub fn close(&mut self);
}
impl Drop for InviteFeeds;

pub struct InviteLease {
    pub lease: ProjectionLease<DrawerId, InviteView>,
    /* private fields */
}

pub struct MemberFeeds { /* private fields */ }
impl MemberFeeds {
    pub fn new(spawn: Spawn, sleep: Sleep, interval: Duration) -> Self;
    pub async fn acquire(
        &self,
        authority: &DrawerAuthority,
        drawer: DrawerRef,
    ) -> Result<MemberLease, FeedError>;
    pub fn invalidate(&self, authority_id: &str, drawer: DrawerId);
    pub fn close(&mut self);
}
impl Drop for MemberFeeds;

pub struct MemberLease {
    pub lease: ProjectionLease<PrincipalKey, MemberEntry>,
    /* private fields */
}

#[derive(Debug, thiserror::Error)]
pub enum PollFailure {
    Denied,
    Unavailable(String),
}
impl From<DocsError> for PollFailure;
impl From<DrawersError> for PollFailure;

pub type RowKey = (DocId, DatumKey);

pub type Sleep = Arc<dyn Fn(Duration) -> BoxFuture<'static, ()> + Send + Sync>;

pub type Spawn = Arc<dyn Fn(BoxFuture<'static, ()>) + Send + Sync>;
```

## clay_cabinet::fake

`#[cfg(any(test, feature = "fake"))]`

```rust
#[derive(Clone, Debug)]
pub enum Grant {
    Operator,
    Drawers(BTreeSet<DocId>),
}

#[derive(Clone)]
pub struct MemoryCabinet { /* private fields */ }
impl MemoryCabinet {
    pub fn grant(&self, capability: CapId, grant: Grant);
    pub fn write_datum(&self, doc_id: &DocId, key: &DatumKey);
    pub fn remove_datum(&self, doc_id: &DocId, key: &DatumKey);
    pub fn add_to_drawer(&self, drawer_id: &DocId, doc_id: &DocId);
    pub fn remove_from_drawer(&self, drawer_id: &DocId, doc_id: &DocId);
    pub fn revoke(&self, capability: CapId);
    pub fn polls(&self, capability: CapId) -> usize;
}
impl CabinetDocs for MemoryCabinet;
impl Default for MemoryCabinet;
```
