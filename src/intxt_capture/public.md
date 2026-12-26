# Public API of `intxt_capture`

Written by `cargo x guardrails api --package intxt_capture --bless`.

External crates in signatures: `jiff`, `serde_json`.

## intxt_capture

```rust
#[derive(Debug, thiserror::Error)]
pub enum Error {
    Io(std::io::Error),
    Git { args: String, stderr: String },
    Format(String),
    Hook(String),
    Acp(String),
    Transcript(crate::transcript::ImportError),
    State { path: String, reason: String },
}
```

## intxt_capture::acp

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    ToAgent,
    FromAgent,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Emit {
    pub cwd: PathBuf,
    pub session: SessionBatch,
    pub window: Window,
}

pub struct Recorder { /* private fields */ }
impl Recorder {
    pub fn new(sessions_dir: PathBuf) -> Self;
    pub fn recording_thinking(mut self) -> Self;
    pub fn set_doc(&mut self, session_id: &str, doc: String);
    pub fn feed(
        &mut self,
        direction: Direction,
        at: Timestamp,
        bytes: &[u8],
    ) -> Result<Vec<Emit>, Error>;
    pub fn finish(&mut self) -> Vec<Emit>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolWindow {
    pub cause: Cause,
    pub paths: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Window {
    Boundary,
    Open(ToolWindow),
    Close(ToolWindow),
    Plan,
}
```

## intxt_capture::git

```rust
pub struct Git { /* private fields */ }
impl Git {
    pub fn new(dir: &Path) -> Self;
    pub fn range_base(
        &self,
        tip: &str,
        base: Option<&str>,
        ordinary: bool,
    ) -> Result<String, Error>;
}

#[derive(Debug, Clone, PartialEq)]
pub struct GitMove {
    pub at: Timestamp,
    pub kind: OpKind,
    pub observation: GitObservation,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct GitObserved {
    pub head: Head,
    pub moves: Vec<GitMove>,
    pub commits: BTreeMap<String, GitCommit>,
    pub refs: BTreeMap<String, GitRef>,
    pub reflog_gap: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GitState { /* private fields */ }

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub reference: Option<String>,
    pub target: Option<String>,
}

pub fn commit(git: &Git, sha: &str) -> Result<GitCommit, Error>;
pub fn observe(
    root: &Path,
    git_dir: &Path,
    common_dir: &Path,
    state: &GitState,
    import: &[String],
) -> Result<(GitObserved, GitState), Error>;
```

## intxt_capture::git_hooks

```rust
#[derive(Debug, Clone, Copy)]
pub enum Hook {
    Commit,
    Rewrite,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookFile {
    Absent(PathBuf),
    Ours(PathBuf),
    Foreign(PathBuf),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum HookState {
    Installed,
    Foreign,
    Failed { reason: String },
}
impl HookState {
    pub fn describe(&self, hook: Hook) -> String;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Install {
    Installed(PathBuf),
    AlreadyInstalled(PathBuf),
    Foreign(PathBuf),
}
impl Install {
    pub fn state(&self) -> HookState;
}

pub fn inspect(root: &Path, hook: Hook) -> Result<HookFile, Error>;
pub fn install(root: &Path, hook: Hook) -> Result<Install, Error>;
pub fn parse_post_rewrite(input: &str) -> Result<Vec<RewritePair>, Error>;
pub fn uninstall(root: &Path, hook: Hook) -> Result<Option<PathBuf>, Error>;
```

## intxt_capture::hook

```rust
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub enum Event {
    SessionStart,
    PreToolUse,
    PostToolUse,
    PostToolUseFailure,
    UserPromptSubmit,
    Stop,
    SubagentStop,
    PreCompact,
    SessionEnd,
    Other(String),
}
impl From<String> for Event;

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Hook {
    pub session_id: String,
    pub transcript_path: PathBuf,
    pub cwd: PathBuf,
    pub event: Event,
    pub tool_name: Option<String>,
    pub tool_use_id: Option<String>,
    pub tool_input: Option<Value>,
    pub extra: BTreeMap<String, Value>,
}
impl Hook {
    pub fn parse(input: &[u8]) -> Result<Self, Error>;
}
```

## intxt_capture::host

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Enabled(_);
impl Enabled {
    pub fn identity(&self) -> &Identity;
    pub fn root(&self) -> &Path;
}

pub struct Prepared {
    pub batch: Batch,
    /* private fields */
}
impl Prepared {
    pub fn worktree_roots(&self) -> impl Iterator<Item = &Path>;
    pub fn commit(mut self, recorded: RecordedIds) -> Result<(), Error>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedSession {
    pub session_id: String,
    pub doc: Option<String>,
    pub modified: std::time::SystemTime,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedWorktree {
    pub docs: WorktreeDocs,
    pub ops: u64,
    pub intxt: Option<String>,
    pub git_hooks: Option<HookState>,
    pub commit_hook: Option<HookState>,
}

pub fn disable(path: &Path) -> Result<bool, Error>;
pub fn enable(path: &Path) -> Result<Enabled, Error>;
pub fn enabled(path: &Path) -> Result<Option<Enabled>, Error>;
pub fn prepare(hook: &Hook, session_path: &Path) -> Result<Prepared, Error>;
pub fn prepare_acp(
    session: SessionBatch,
    sessions_dir: &Path,
    cwd: &Path,
    known: &BTreeSet<PathBuf>,
    window: &Window,
) -> Result<Prepared, Error>;
pub fn prepare_import(worktree: &Enabled, import: &[String]) -> Result<Prepared, Error>;
pub fn prepare_rewrite(
    worktree: &Enabled,
    rewrites: &[RewritePair],
) -> Result<Prepared, Error>;
pub fn put_on_intxt(worktree: &Enabled, drawer: Option<String>) -> Result<(), Error>;
pub fn recorded_worktree(worktree: &Enabled) -> Result<RecordedWorktree, Error>;
pub fn session_doc(
    sessions_dir: &Path,
    session_id: &str,
) -> Result<Option<String>, Error>;
pub fn sessions_in(
    sessions_dir: &Path,
    root: &Path,
) -> Result<Vec<RecordedSession>, Error>;
```

## intxt_capture::host::follow

```rust
pub struct Branch { /* private fields */ }
impl Branch {
    pub fn start(&self, selected: &WorktreeOp) -> Result<BranchCursor, Error>;
    pub fn updates(
        &self,
        cursor: &BranchCursor,
    ) -> Result<impl Iterator<Item = BranchUpdate> + use<'_>, Error>;
}

#[derive(Clone, Serialize, Deserialize)]
pub struct BranchCursor { /* private fields */ }

pub struct BranchUpdate { /* private fields */ }
impl BranchUpdate {
    pub fn successor(
        self,
        lease: &Lease,
        op: &WorktreeOp,
        expected: &str,
    ) -> Result<(String, BranchCursor), Error>;
}

pub struct Lease { /* private fields */ }
impl Lease {
    pub fn open(root: &Path) -> Result<Option<Self>, Error>;
    pub fn identity(&self) -> &Identity;
    pub fn generation_at(&self, seq: u64) -> Option<Uuid7>;
    pub fn recorded(&self) -> Option<(&str, u64)>;
    pub fn branch(&self, reference: &str) -> Result<Option<Branch>, Error>;
}
```

## intxt_capture::identity

```rust
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Identity {
    pub root: PathBuf,
    pub git_dir: PathBuf,
    pub common_dir: PathBuf,
    pub clone_id: String,
    pub worktree_id: String,
    pub remotes: Vec<String>,
    pub roots: Vec<String>,
}
```

## intxt_capture::intent

```rust
pub const INSTRUCTION: &str = "\
This session is recorded so that a reviewer can later see why each change was made.
While you work, write an intent line at these moments:
- before you start on a request
- when you change direction, and why
- when you find something you did not expect
- before you check or finish the work
An intent line is one line of your normal reply, on its own, starting with `Intent:`. It says what
you are about to do and what led you to it: the part of the request, or what you just saw, that
makes this the next step. The reviewer can see what you did, but not why. For example:
Intent: Reproduce the empty-title bug with a test first, because the report does not say which input fails.
Write one for each step of the work, not for each command. Leave out secrets and private paths:
these lines are published with the change.
";
```

## intxt_capture::observe

```rust
#[derive(Debug, Clone, PartialEq)]
pub struct Observation {
    pub identity: Identity,
    pub earlier: Vec<Vec<Change>>,
    pub changes: Vec<Change>,
    pub git: GitObserved,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WorktreeState { /* private fields */ }

pub fn observe(
    state: &WorktreeState,
    identity: Identity,
    boundaries: &[&Snapshot],
    import: &[String],
) -> Result<(Observation, WorktreeState), Error>;
```

## intxt_capture::snapshot

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Snapshot { /* private fields */ }
impl Snapshot {
    pub fn take(root: &Path) -> Result<Self, Error>;
    pub fn diff(&self, after: &Snapshot) -> Vec<Change>;
}
```

## intxt_capture::transcript

```rust
#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    Io(std::io::Error),
    Shrank { len: u64, offset: u64 },
    Record { uuid: String, reason: String },
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Imported {
    pub offset: u64,
    pub session: Option<AgentSession>,
    pub turns: BTreeMap<String, PromptTurn>,
    pub plan: Option<Plan>,
    pub spawned: Vec<String>,
    pub skipped: Vec<SkippedLine>,
}
impl Imported {
    pub fn into_batch(self) -> intxt_core::capture::Imported;
}

#[derive(Debug, Clone, PartialEq)]
pub struct SkippedLine {
    pub at: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TranscriptImporter { /* private fields */ }
impl TranscriptImporter {
    pub fn new(parent: Option<DatumReference>) -> Self;
    pub fn recording_thinking(mut self) -> Self;
    pub fn offset(&self) -> u64;
    pub fn import_file(&mut self, path: &Path) -> Result<Imported, ImportError>;
    pub fn import(&mut self, tail: &[u8]) -> Result<Imported, ImportError>;
}
```
