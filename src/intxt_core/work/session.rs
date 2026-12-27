use big_cabinet_core::DatumReference;
use big_cabinet_core::datum::Extra;
use jiff::Timestamp;
use schemars::JsonSchema;
use serde::Deserialize;
use serde::Serialize;

/// An agent session (`agentSession/main`, one per session document), named after ACP's session.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentSession {
    /// `claude-code`, `opencode`, …
    pub harness: String,
    /// The harness's own session id.
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// ACP's root set: `cwd` first, then the additional directories.
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_directories: Vec<String>,
    /// The spawning or continued session. ACP has no subagents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<DatumReference>,
    /// What the author left out of a published copy; empty on the private original.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub withheld: Vec<Withheld>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Something the private original held that its author left out of the published copy, named
/// after the field that is empty because of it. Only that it existed is said: not what it was,
/// nor how large. An empty field without a marker is one the harness reported nothing for, so a
/// reader never has to guess which of the two an absence is.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Withheld {
    /// Other turns of the session.
    #[serde(rename = "turns")]
    Turns,
    /// The session this one was spawned from or continues.
    #[serde(rename = "parent")]
    Parent,
    /// The turn this one follows.
    #[serde(rename = "parentTurn")]
    ParentTurn,
    /// A tool call's own title, which repeated the withheld input; the published title is the
    /// tool's name.
    #[serde(rename = "title")]
    Title,
    #[serde(rename = "input")]
    Input,
    #[serde(rename = "output")]
    Output,
    #[serde(rename = "diffs")]
    Diffs,
    #[datum(other)]
    Unknown(String),
}

/// One prompt turn (`promptTurn/<harness turn id>`): a prompt and everything until its stop
/// reason. Messages and tool calls live inside it, appended as the turn runs.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PromptTurn {
    pub seq: u64,
    pub at: Timestamp,
    /// When the last thing recorded in the turn happened. Absent when nobody watched it happen
    /// (a replayed history) or it never finished.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<Timestamp>,
    /// The turn this one follows, so rewinds and forks form a tree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_turn: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<StopReason>,
    /// The models that served the turn and what each used, one entry per model. A turn without
    /// one is not a claim that no model was involved, only that the harness did not name it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelUse>,
    pub messages: Vec<Message>,
    pub tool_calls: Vec<ToolCall>,
    /// What the author left out of a published copy; empty on the private original.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub withheld: Vec<Withheld>,
    #[serde(flatten)]
    pub extra: Extra,
}

/// What one model did in a turn. The counts take the names and meanings of ACP's draft token
/// usage: `inputTokens` is all input, cached or not, and the two cache counts are parts of it.
/// Harnesses that count cached input apart are normalized at capture, so two harnesses' numbers
/// can be compared. A count the harness did not report is absent, never zero. Subagents are
/// sessions of their own and are not counted here.
#[macros::datum]
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ModelUse {
    /// The model's identifier as the harness gave it; absent when it counted tokens without
    /// saying whose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_write_tokens: Option<u64>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StopReason {
    #[serde(rename = "end_turn")]
    EndTurn,
    #[serde(rename = "max_tokens")]
    MaxTokens,
    #[serde(rename = "max_turn_requests")]
    MaxTurnRequests,
    #[serde(rename = "refusal")]
    Refusal,
    #[serde(rename = "cancelled")]
    Cancelled,
    #[datum(other)]
    Unknown(String),
}

/// A message in a turn. `seq` orders messages and tool calls together within the turn.
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Message {
    pub id: String,
    pub seq: u64,
    pub at: Timestamp,
    pub kind: MessageKind,
    pub text: String,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Who a message is from. Records the harness makes on its own (notifications, local commands,
/// interrupts, prompts it gives a subagent) are not the user's.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MessageKind {
    #[serde(rename = "userMessage")]
    UserMessage,
    #[serde(rename = "agentMessage")]
    AgentMessage,
    #[serde(rename = "agentThought")]
    AgentThought,
    /// The agent's own one-line statement of what it is about to do and why, written as it
    /// worked. It opens a section: what follows it in the turn, up to the next one, is what the
    /// agent did under it. A claim by the agent, like every other message of its own.
    #[serde(rename = "intent")]
    Intent,
    #[serde(rename = "notification")]
    Notification,
    #[serde(rename = "localCommand")]
    LocalCommand,
    #[serde(rename = "interrupt")]
    Interrupt,
    #[serde(rename = "spawnPrompt")]
    SpawnPrompt,
    /// Text the harness injected that the model saw: reminders and records it marks as meta.
    #[serde(rename = "meta")]
    Meta,
    /// A message from another agent session.
    #[serde(rename = "crossSession")]
    CrossSession,
    #[serde(rename = "compactionSummary")]
    CompactionSummary,
    #[datum(other)]
    Unknown(String),
}

/// A tool call, named as ACP names it.
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: String,
    pub seq: u64,
    /// When the call was first reported and when it finished, waits for permission included.
    /// Absent when nobody watched it happen (a replayed history).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<Timestamp>,
    /// A line for people, which may be the agent's description of the call rather than what ran:
    /// `input` holds that.
    pub title: String,
    /// The tool as the harness names it (`Bash`, `read_file`). `kind` is only its category.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub kind: ToolKind,
    pub status: ToolStatus,
    /// What the tool was called with: any JSON value, as JSON text. It is text because the shape
    /// is each tool's own: a structured value would have to meet Cabinet's data model, which
    /// refuses `$`-prefixed keys and integers past 2^53 and does not keep `1.0` apart from `1`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// The working directory the call ran in, when it differs from the session's `cwd`: what
    /// resolves a shell call to the worktree it changed (ADR intxt-capture-adapter §3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub locations: Vec<ToolLocation>,
    /// The changes the harness reported, as unified patches. The worktree ops this call caused
    /// are found through their `cause`, not listed here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diffs: Vec<ToolDiff>,
    /// The output as the harness showed it to the model, stored whole, truncation the harness
    /// applied included and none of ours added (ledger D37).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    /// What the author left out of a published copy; empty on the private original.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub withheld: Vec<Withheld>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolKind {
    #[serde(rename = "read")]
    Read,
    #[serde(rename = "edit")]
    Edit,
    #[serde(rename = "delete")]
    Delete,
    #[serde(rename = "move")]
    Move,
    #[serde(rename = "search")]
    Search,
    #[serde(rename = "execute")]
    Execute,
    #[serde(rename = "think")]
    Think,
    #[serde(rename = "fetch")]
    Fetch,
    #[serde(rename = "switch_mode")]
    SwitchMode,
    #[serde(rename = "other")]
    Other,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ToolStatus {
    #[serde(rename = "pending")]
    Pending,
    #[serde(rename = "in_progress")]
    InProgress,
    #[serde(rename = "completed")]
    Completed,
    #[serde(rename = "failed")]
    Failed,
    #[datum(other)]
    Unknown(String),
}

/// A path a tool call touched; absolute, as ACP gives it, and an optional 1-based line.
#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolLocation {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub line: Option<u32>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ToolDiff {
    pub path: String,
    pub patch: String,
    /// The harness gave the changed text without saying where in the file it is, so the patch's
    /// line numbers count from the start of that text and are not the file's.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub lines_unknown: bool,
    #[serde(flatten)]
    pub extra: Extra,
}

/// The agent's plan (`plan/main`), replaced whole on every update as ACP does; its history is
/// the plan's history.
#[macros::datum(authority = "org.example.intxt.work")]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Plan {
    pub entries: Vec<PlanEntry>,
    #[serde(flatten)]
    pub extra: Extra,
}

#[macros::datum]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PlanEntry {
    pub content: String,
    pub priority: Priority,
    pub status: Progress,
    #[serde(flatten)]
    pub extra: Extra,
}

/// Progress of a plan entry, spelled as ACP spells plan status.
#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Progress {
    #[serde(rename = "pending")]
    Pending,
    #[serde(rename = "in_progress")]
    InProgress,
    #[serde(rename = "completed")]
    Completed,
    #[datum(other)]
    Unknown(String),
}

#[macros::datum(open_string)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Priority {
    #[serde(rename = "high")]
    High,
    #[serde(rename = "medium")]
    Medium,
    #[serde(rename = "low")]
    Low,
    #[datum(other)]
    Unknown(String),
}
