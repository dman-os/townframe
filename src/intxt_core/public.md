# Public API of `intxt_core`

Written by `cargo x guardrails api --package intxt_core --bless`.

External crates in signatures: `jiff`, `serde_json`.

## Datums

```rust
// org.example.intxt.body, unstable
struct Body {
    order: Vec<org.example.daybook.defs#datumRef>, // x-automerge "list"
}

// org.example.intxt.commits, unstable
struct Commits {
    writer: String,
}

// org.example.intxt, unstable
struct Intxt {
    empty?: Option<bool>,
}

// org.example.intxt.title, unstable
struct Title {
    description?: Option<String>,
    title: String,
}

// org.example.intxt.work.agentSession, unstable
struct AgentSession {
    additionalDirectories?: Vec<String>,
    cwd: String,
    harness: String,
    parent?: org.example.daybook.defs#datumRef,
    sessionId: String,
    title?: Option<String>,
    withheld?: Vec<"turns" | "parent" | "parentTurn" | "title" | "input" | "output" | "diffs" | String>,
}

// org.example.intxt.work.file, unstable
struct File {
    blob?: org.example.daybook.defs#datumRef,
    worktree: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.gitClone, unstable
struct GitClone {
    machine: String,
    path: String,
    repo?: org.example.daybook.defs#datumRef,
    vcs: Vec<"git" | "jj" | String>,
}

// org.example.intxt.work.gitCommit, unstable
struct GitCommit {
    author: GitIdent,
    changeId?: Option<String>,
    committer: GitIdent,
    files: Vec<CommitFile>,
    message: String,
    parents: Vec<String>,
    patchId?: Option<String>,
}

// org.example.intxt.work.gitCommitEntry, unstable
struct GitCommitEntry {
    base?: Option<String>,
    pack?: org.example.daybook.defs#datumRef,
    patch?: org.example.daybook.defs#datumRef,
    repository?: Option<String>,
    tip: String,
}

// org.example.intxt.work.gitCommitResult, unstable
struct GitCommitResult {
    revision: org.example.daybook.defs#datumPin,
    text: String,
}

// org.example.intxt.work.gitRef, unstable
struct GitRef {
    base?: Option<String>,
    target: String,
}

// org.example.intxt.work.gitRefEntry, unstable
struct GitRefEntry {
    base?: Option<String>,
    ref: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.gitRepo, unstable
struct GitRepo {
    remotes: Vec<String>,
    roots: Vec<String>,
}

// org.example.intxt.work.githubPull, unstable
struct GithubPull {
    base: String,
    baseSha: String,
    body: String,
    head: String,
    headSha: String,
    state: "open" | "closed" | "merged" | String,
    title: String,
    updatedAt: String, // format datetime
    url: String,
}

// org.example.intxt.work.githubPullEntry, unstable
struct GithubPullEntry {
    pull: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.jjChange, unstable
struct JjChange {
    commits: Vec<String>,
}

// org.example.intxt.work.jjChangeEntry, unstable
struct JjChangeEntry {
    pack: org.example.daybook.defs#datumRef,
    patch?: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.jjOperation, unstable
struct JjOperation {
    at: String, // format datetime
    bookmarks: Map<String, String>,
    description: String,
    heads: Vec<String>,
    parents: Vec<String>,
}

// org.example.intxt.work.plan, unstable
struct Plan {
    entries: Vec<PlanEntry>,
}

// org.example.intxt.work.promptTurn, unstable
struct PromptTurn {
    at: String, // format datetime
    endedAt?: Option<String>, // format datetime
    messages: Vec<Message>,
    models?: Vec<ModelUse>,
    parentTurn?: Option<String>,
    seq: u64,
    stopReason?: Option<"end_turn" | "max_tokens" | "max_turn_requests" | "refusal" | "cancelled" | String>,
    toolCalls: Vec<ToolCall>,
    withheld?: Vec<"turns" | "parent" | "parentTurn" | "title" | "input" | "output" | "diffs" | String>,
}

// org.example.intxt.work.repoEntry, unstable
struct RepoEntry {
    repo: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.rewrite, unstable
struct Rewrite {
    how: "patchId" | "hook" | String,
    successor: String,
}

// org.example.intxt.work.rewrittenFrom, unstable
struct RewrittenFrom {
    how: "patchId" | "hook" | String,
    predecessor: String,
}

// org.example.intxt.work.sessionEntry, unstable
struct SessionEntry {
    session: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.worktree, unstable
struct Worktree {
    clone: org.example.daybook.defs#datumRef,
    id: String,
    opLogs: Vec<OpLogDoc>,
    path: String,
}

// org.example.intxt.work.worktreeEntry, unstable
struct WorktreeEntry {
    worktree: org.example.daybook.defs#datumRef,
}

// org.example.intxt.work.worktreeOp, unstable
struct WorktreeOp {
    at: String, // format datetime
    cause?: org.example.daybook.defs#datumLocation,
    deleted?: Vec<String>,
    files: Map<String, String>,
    git?: Option<GitObservation>,
    jj?: Option<JjObservation>,
    kind: "edit" | "checkout" | "reset" | "commit" | "amend" | "rebase" | "merge" | "cherryPick" | "revert" | "refMove" | "jjSnapshot" | String,
}

struct CommitFile {
    oldPath?: Option<String>,
    path: String,
    status: "added" | "modified" | "deleted" | "renamed" | "copied" | String,
}

struct GitIdent {
    at: String, // format datetime
    email: String,
    name: String,
}

struct GitObservation {
    from?: Option<String>,
    head?: Option<String>,
    ref?: Option<String>,
    reflog?: Option<String>,
    to?: Option<String>,
}

struct JjObservation {
    change?: Option<String>,
    operation: String,
}

struct Message {
    at: String, // format datetime
    id: String,
    kind: "userMessage" | "agentMessage" | "agentThought" | "intent" | "notification" | "localCommand" | "interrupt" | "spawnPrompt" | "meta" | "crossSession" | "compactionSummary" | String,
    seq: u64,
    text: String,
}

struct ModelUse {
    cachedReadTokens?: Option<u64>,
    cachedWriteTokens?: Option<u64>,
    inputTokens?: Option<u64>,
    model?: Option<String>,
    outputTokens?: Option<u64>,
}

struct OpLogDoc {
    doc: String,
    from: u64,
}

struct PlanEntry {
    content: String,
    priority: "high" | "medium" | "low" | String,
    status: "pending" | "in_progress" | "completed" | String,
}

struct ToolCall {
    at?: Option<String>, // format datetime
    cwd?: Option<String>,
    diffs?: Vec<ToolDiff>,
    endedAt?: Option<String>, // format datetime
    id: String,
    input?: Option<String>,
    kind: "read" | "edit" | "delete" | "move" | "search" | "execute" | "think" | "fetch" | "switch_mode" | "other" | String,
    locations?: Vec<ToolLocation>,
    name?: Option<String>,
    output?: Option<String>,
    seq: u64,
    status: "pending" | "in_progress" | "completed" | "failed" | String,
    title: String,
    withheld?: Vec<"turns" | "parent" | "parentTurn" | "title" | "input" | "output" | "diffs" | String>,
}

struct ToolDiff {
    linesUnknown?: bool,
    patch: String,
    path: String,
}

struct ToolLocation {
    line?: Option<u32>,
    path: String,
}
```

## intxt_core

```rust
pub static UNIVERSE: LazyLock<Universe> = _;
```

## intxt_core::capture

```rust
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Batch {
    pub session: SessionBatch,
    pub worktrees: Vec<WorktreeBatch>,
    pub uncaused_tool_calls: u64,
    pub extra: Extra,
}
impl Batch {
    pub fn is_empty(&self) -> bool;
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Cause {
    pub agent_id: Option<String>,
    pub turn: Option<String>,
    pub tool_use_id: String,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct CauseBackfill {
    pub seq: u64,
    pub cause: Cause,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Change {
    pub path: String,
    pub kind: ChangeKind,
    pub blob: Option<String>,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ChangeKind {
    Added,
    Modified,
    Deleted,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Imported {
    pub session: Option<AgentSession>,
    pub turns: BTreeMap<String, PromptTurn>,
    pub plan: Option<Plan>,
    pub extra: Extra,
}
impl Imported {
    pub fn is_empty(&self) -> bool;
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Op {
    pub at: Timestamp,
    pub kind: OpKind,
    pub cause: Option<Cause>,
    pub changes: Vec<Change>,
    pub git: Option<GitObservation>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RecordedIds {
    pub session: Option<String>,
    pub subagents: BTreeMap<String, String>,
    pub worktrees: BTreeMap<String, RecordedWorktree>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RecordedWorktree {
    pub docs: WorktreeDocs,
    pub next_seq: u64,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RewritePair {
    pub old: String,
    pub new: String,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionBatch {
    pub session_id: String,
    pub doc: Option<String>,
    pub imported: Imported,
    pub subagents: Vec<SubagentBatch>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SubagentBatch {
    pub agent_id: String,
    pub doc: Option<String>,
    pub imported: Imported,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorktreeBatch {
    pub identity: WorktreeIdentity,
    pub docs: WorktreeDocs,
    pub next_seq: u64,
    pub ops: Vec<Op>,
    pub commits: BTreeMap<String, GitCommit>,
    pub refs: BTreeMap<String, GitRef>,
    pub reflog_gap: bool,
    pub rewrites: Vec<RewritePair>,
    pub cause_backfills: Vec<CauseBackfill>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WorktreeDocs {
    pub worktree: Option<String>,
    pub clone: Option<String>,
    pub repo: Option<String>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WorktreeIdentity {
    pub root: String,
    pub clone_path: String,
    pub clone_id: String,
    pub worktree_id: String,
    pub remotes: Vec<String>,
    pub roots: Vec<String>,
    pub extra: Extra,
}
```

## intxt_core::cartridge

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct RecordSchemas {
    pub lexicons: BTreeMap<Nsid, Value>,
    pub sidecars: BTreeMap<Nsid, Value>,
    pub build: String,
}
impl RecordSchemas {
    pub fn new(records: &Universe) -> Self;
    pub fn version(&self) -> String;
}

pub fn record_schemas() -> RecordSchemas;
```

## intxt_core::client

```rust
#[derive(Debug, Serialize)]
pub enum Activity {
    Operation {
        selector: String,
        at: Timestamp,
        checkout: String,
        kind: OpKind,
        reference: Option<String>,
        from: Option<String>,
        to: Option<String>,
        files: usize,
        deleted: usize,
    },
    Session { harness: String, title: Option<String> },
}

pub struct Caller<H> { /* private fields */ }
impl<H: HttpTransport> Caller<H> {
    pub fn new(transport: H, capability: CapId) -> Self;
    pub async fn open(
        &self,
        root: &DrawerView,
    ) -> Result<Option<(DocId, Index)>, IntxtError>;
    pub async fn recent(
        &self,
        capture: DrawerId,
        limit: u32,
    ) -> Result<Vec<Activity>, IntxtError>;
    pub async fn select_op(
        &self,
        capture: DrawerId,
        selector: &str,
    ) -> Result<(Worktree, WorktreeOp), IntxtError>;
    pub async fn read_ops(
        &self,
        doc: &DocId,
        worktree: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Vec<WorktreeOp>, IntxtError>;
    pub async fn sessions(
        &self,
        capture: DrawerId,
    ) -> Result<Vec<SessionHeader>, IntxtError>;
    pub async fn turns(&self, doc: &DocId) -> Result<Vec<TurnRecord>, IntxtError>;
}

#[derive(Debug, PartialEq)]
pub struct Index {
    pub title: Title,
    pub body: Body,
}

#[derive(Debug, thiserror::Error)]
pub enum IntxtError {
    Lapsed,
    Incomplete,
    Ambiguous,
    Invalid(String),
    Capture(String),
    Cabinet(ClientError<DocsError>),
}

pub struct Recorder<H> { /* private fields */ }
impl<H: HttpTransport + Clone> Recorder<H> {
    pub fn new(
        transport: H,
        drawer: DrawerId,
        machine: ActorUrl,
        command_base: String,
    ) -> Self;
    pub async fn record(&self, batch: &Batch) -> Result<RecordedIds, IntxtError>;
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SessionHeader {
    pub doc: DocId,
    pub session: AgentSession,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TurnRecord {
    pub id: String,
    pub turn: PromptTurn,
}
```

## intxt_core::generic

```rust
#[macros::datum(authority = "org.example.intxt")]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Body {
    pub order: Vec<DatumReference>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example", name = "intxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Intxt {
    pub empty: Option<bool>,
    pub extra: Extra,
}
impl Default for Intxt;

#[macros::datum(authority = "org.example.intxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Title {
    pub title: String,
    pub description: Option<String>,
    pub extra: Extra,
}
```

## intxt_core::work

```rust
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AgentSession {
    pub harness: String,
    pub session_id: String,
    pub title: Option<String>,
    pub cwd: String,
    pub additional_directories: Vec<String>,
    pub parent: Option<DatumReference>,
    pub withheld: Vec<Withheld>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CommitFile {
    pub path: String,
    pub status: FileStatus,
    pub old_path: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Commits {
    pub writer: String,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct File {
    pub worktree: DatumReference,
    pub blob: Option<DatumReference>,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FileStatus {
    Added,
    Modified,
    Deleted,
    Renamed,
    Copied,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitClone {
    pub repo: Option<DatumReference>,
    pub machine: ActorUrl,
    pub path: String,
    pub vcs: Vec<Vcs>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitCommit {
    pub parents: Vec<String>,
    pub change_id: Option<String>,
    pub author: GitIdent,
    pub committer: GitIdent,
    pub message: String,
    pub files: Vec<CommitFile>,
    pub patch_id: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitCommitEntry {
    pub repository: Option<String>,
    pub tip: String,
    pub base: Option<String>,
    pub pack: Option<DatumReference>,
    pub patch: Option<DatumReference>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitCommitResult {
    pub text: String,
    pub revision: DatumPin,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitIdent {
    pub name: String,
    pub email: String,
    pub at: Timestamp,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitObservation {
    pub head: Option<String>,
    pub reference: Option<String>,
    pub from: Option<String>,
    pub to: Option<String>,
    pub reflog: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitRef {
    pub target: String,
    pub base: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitRefEntry {
    pub reference: DatumReference,
    pub base: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GitRepo {
    pub roots: Vec<String>,
    pub remotes: Vec<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GithubPull {
    pub title: String,
    pub body: String,
    pub state: PullState,
    pub head: String,
    pub base: String,
    pub head_sha: String,
    pub base_sha: String,
    pub updated_at: Timestamp,
    pub url: String,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GithubPullEntry {
    pub pull: DatumReference,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JjChange {
    pub commits: Vec<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JjChangeEntry {
    pub pack: DatumReference,
    pub patch: Option<DatumReference>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JjObservation {
    pub operation: String,
    pub change: Option<String>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct JjOperation {
    pub parents: Vec<String>,
    pub description: String,
    pub at: Timestamp,
    pub heads: Vec<String>,
    pub bookmarks: BTreeMap<String, String>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Message {
    pub id: String,
    pub seq: u64,
    pub at: Timestamp,
    pub kind: MessageKind,
    pub text: String,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MessageKind {
    UserMessage,
    AgentMessage,
    AgentThought,
    Intent,
    Notification,
    LocalCommand,
    Interrupt,
    SpawnPrompt,
    Meta,
    CrossSession,
    CompactionSummary,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ModelUse {
    pub model: Option<String>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cached_read_tokens: Option<u64>,
    pub cached_write_tokens: Option<u64>,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum OpKind {
    Edit,
    Checkout,
    Reset,
    Commit,
    Amend,
    Rebase,
    Merge,
    CherryPick,
    Revert,
    RefMove,
    JjSnapshot,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OpLogDoc {
    pub doc: String,
    pub from: u64,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Plan {
    pub entries: Vec<PlanEntry>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PlanEntry {
    pub content: String,
    pub priority: Priority,
    pub status: Progress,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Priority {
    High,
    Medium,
    Low,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Progress {
    Pending,
    InProgress,
    Completed,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PromptTurn {
    pub seq: u64,
    pub at: Timestamp,
    pub ended_at: Option<Timestamp>,
    pub parent_turn: Option<String>,
    pub stop_reason: Option<StopReason>,
    pub models: Vec<ModelUse>,
    pub messages: Vec<Message>,
    pub tool_calls: Vec<ToolCall>,
    pub withheld: Vec<Withheld>,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum PullState {
    Open,
    Closed,
    Merged,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RepoEntry {
    pub repo: DatumReference,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Rewrite {
    pub successor: String,
    pub how: RewriteHow,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RewriteHow {
    PatchId,
    Hook,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct RewrittenFrom {
    pub predecessor: String,
    pub how: RewriteHow,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SessionEntry {
    pub session: DatumReference,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StopReason {
    EndTurn,
    MaxTokens,
    MaxTurnRequests,
    Refusal,
    Cancelled,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolCall {
    pub id: String,
    pub seq: u64,
    pub at: Option<Timestamp>,
    pub ended_at: Option<Timestamp>,
    pub title: String,
    pub name: Option<String>,
    pub kind: ToolKind,
    pub status: ToolStatus,
    pub input: Option<String>,
    pub cwd: Option<String>,
    pub locations: Vec<ToolLocation>,
    pub diffs: Vec<ToolDiff>,
    pub output: Option<String>,
    pub withheld: Vec<Withheld>,
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolDiff {
    pub path: String,
    pub patch: String,
    pub lines_unknown: bool,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolKind {
    Read,
    Edit,
    Delete,
    Move,
    Search,
    Execute,
    Think,
    Fetch,
    SwitchMode,
    Other,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ToolLocation {
    pub path: String,
    pub line: Option<u32>,
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolStatus {
    Pending,
    InProgress,
    Completed,
    Failed,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Vcs {
    Git,
    Jj,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Withheld {
    Turns,
    Parent,
    ParentTurn,
    Title,
    Input,
    Output,
    Diffs,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct Worktree {
    pub clone: DatumReference,
    pub id: String,
    pub path: String,
    pub op_logs: Vec<OpLogDoc>,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorktreeEntry {
    pub worktree: DatumReference,
    pub extra: Extra,
}

#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WorktreeOp {
    pub at: Timestamp,
    pub kind: OpKind,
    pub cause: Option<Location>,
    pub files: BTreeMap<String, String>,
    pub deleted: Vec<String>,
    pub git: Option<GitObservation>,
    pub jj: Option<JjObservation>,
    pub extra: Extra,
}
```
