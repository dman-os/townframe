# Public API of `intxt_nodule`

Written by `cargo x guardrails api --package intxt_nodule --bless`.

External crates in signatures: none.

## intxt_nodule

```rust
pub const MAX_EXCERPT_TEXT_OCTETS: usize = _;

#[derive(Debug, Clone)]
pub struct Association {
    pub entry: DatumReference,
    pub source: DrawerId,
}

pub struct CommitExcerpt { /* private fields */ }
impl CommitExcerpt {
    pub fn new(
        repository: Option<String>,
        base: Option<String>,
        tip: String,
        patch: Option<String>,
    ) -> Result<Self, Error>;
    pub fn with_commit(mut self, sha: String, commit: GitCommit) -> Result<Self, Error>;
}

#[derive(Debug)]
pub enum Entry {
    GitRange(GitCommitEntry),
    GitResult(GitCommitResult),
    Session(SessionEntry),
    Unknown,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    Registry(ClientError<CartridgesError>),
    Drawers(ClientError<DrawersError>),
    AllocationUnknown(Box<dyn std::error::Error + Send + Sync>),
    Docs(ClientError<DocsError>),
    Intxt(IntxtError),
    NotSupplied,
    AssociationChanged,
    Selection(String),
    NotInstalled,
}

pub struct Native<H>(_);
impl<H: HttpTransport + Clone> Native<H> {
    pub fn new(transport: H) -> Self;
    pub async fn recent(
        &self,
        capture: DrawerId,
        limit: u32,
    ) -> Result<Vec<Activity>, Error>;
    pub async fn sessions(
        &self,
        capture: DrawerId,
    ) -> Result<Vec<SessionHeader>, Error>;
    pub async fn turns(
        &self,
        capture: DrawerId,
        doc: &DocId,
    ) -> Result<Vec<TurnRecord>, Error>;
    pub async fn select_op(
        &self,
        capture: DrawerId,
        selector: &str,
    ) -> Result<(Worktree, WorktreeOp), Error>;
    pub async fn read_ops(
        &self,
        capture: DrawerId,
        doc: &DocId,
        worktree: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<WorktreeOp>, Error>;
    pub async fn install(&self) -> Result<CartridgeId, Error>;
    pub async fn create(
        &self,
        title: Title,
        command: CommandId,
    ) -> Result<(DrawerRef, DocId), Error>;
    pub async fn list(
        &self,
    ) -> Result<Vec<(DrawerView, Result<(DocId, Index), IntxtError>)>, Error>;
    pub async fn read_entries(
        &self,
        drawer: DrawerId,
        index: &DocId,
        body: &Body,
    ) -> Result<Vec<Entry>, Error>;
    pub async fn associate(
        &self,
        root: &DrawerView,
        selection: Selection,
        command: CommandId,
    ) -> Result<Association, Error>;
    pub async fn advance_association(
        &self,
        destination: DrawerId,
        association: &Association,
        expected: &GitCommitEntry,
        next_tip: &str,
        command: CommandId,
    ) -> Result<(), Error>;
    pub async fn publish_session(
        &self,
        root: &DrawerView,
        excerpt: SessionExcerpt,
        command: CommandId,
    ) -> Result<SessionAssociation, Error>;
}

pub struct Selection { /* private fields */ }
impl Selection {
    pub fn external(
        repository: String,
        base: String,
        tip: String,
        result: Option<String>,
    ) -> Result<Self, Error>;
}

#[derive(Debug, Clone)]
pub struct SessionAssociation {
    pub session: DatumReference,
    pub commit: Option<DatumReference>,
    pub source: DrawerId,
}

pub struct SessionExcerpt { /* private fields */ }
impl SessionExcerpt {
    pub fn new(session: AgentSession, turns: Vec<TurnExcerpt>) -> Result<Self, Error>;
    pub fn with_commit(mut self, commit: CommitExcerpt) -> Self;
    pub fn audit_private(&self, markers: &[&str]) -> Result<(), Error>;
}

pub struct TurnExcerpt { /* private fields */ }
impl TurnExcerpt {
    pub fn new(id: String, turn: PromptTurn) -> Result<Self, Error>;
    pub fn id(&self) -> &str;
    pub fn turn(&self) -> &PromptTurn;
}
```
