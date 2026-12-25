//! The host half of capture (the capture-adapter ADR §4 and §5): what one invocation observes, and
//! the local state that makes the next invocation resume where this one ended.
//!
//! An invocation is a Claude Code hook ([`prepare`]) or a window of an ACP recording
//! ([`prepare_acp`]). It imports the session, observes the session's worktrees while holding
//! their locks, and returns a [`Prepared`] with the [`Batch`] to record. Recording happens
//! elsewhere, in a recorder that writes the batch to a node; its answer goes to
//! [`Prepared::commit`], which persists the new state and releases the locks. A [`Prepared`]
//! dropped without committing persists nothing, so a failed record is observed again, from the
//! old state, by the next invocation.
//!
//! Consent. Capture writes into a clone: ids, state, the blobs it hashes, a ref that keeps them,
//! and Git hooks. It does so only in worktrees the operator enabled with [`enable`],
//! and an invocation leaves every other worktree exactly as it found it, without even looking at
//! its files. [`disable`] takes the consent back.
//!
//! Locks. An invocation takes its session's lock, then each worktree's, in path order, and holds
//! all of them until the [`Prepared`] is committed or dropped. Taking the session lock first
//! serializes the invocations of one session, whose importer offset is not safe to advance
//! concurrently, and keeps the order (session, then worktrees by path) the same for every
//! invocation, so they cannot deadlock. The worktree lock is what makes op sequence numbers
//! single-writer across sessions.

pub mod follow;

use crate::Error;
use crate::acp::Resume;
use crate::acp::Window;
use crate::git::Git;
use crate::git_hooks;
use crate::git_hooks::HookState;
use crate::hook::Event;
use crate::hook::Hook;
use crate::identity;
use crate::identity::Identity;
use crate::observe;
use crate::observe::WorktreeState;
use crate::snapshot::Snapshot;
use crate::transcript::Imported;
use crate::transcript::TranscriptImporter;
use big_cabinet_core::DatumReference;
use big_cabinet_core::datum::DatumMember;
use intxt_core::capture::Batch;
use intxt_core::capture::Cause;
use intxt_core::capture::CauseBackfill;
use intxt_core::capture::Op;
use intxt_core::capture::RecordedIds;
use intxt_core::capture::RewritePair;
use intxt_core::capture::SessionBatch;
use intxt_core::capture::SubagentBatch;
use intxt_core::capture::WorktreeBatch;
use intxt_core::capture::WorktreeDocs;
use intxt_core::capture::WorktreeIdentity;
use intxt_core::work::AgentSession;
use intxt_core::work::OpKind;
use jiff::Timestamp;
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;

/// The wire form of an identity: what the recorder is told of a worktree.
fn wire(identity: &Identity) -> WorktreeIdentity {
    WorktreeIdentity {
        root: identity.root.display().to_string(),
        clone_path: identity.common_dir.display().to_string(),
        clone_id: identity.clone_id.clone(),
        worktree_id: identity.worktree_id.clone(),
        remotes: identity.remotes.clone(),
        roots: identity.roots.clone(),
        extra: Default::default(),
    }
}

// ---- local state ---------------------------------------------------------------------------

/// `<git dir>/intxt/state.json`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct WorktreeHost {
    observed: WorktreeState,
    next_seq: u64,
    docs: WorktreeDocs,
    /// Windows opened by tool calls, by `tool_use_id` (`<session id>/<toolCallId>` for ACP),
    /// removed by the call's post hook. A call that never reports leaves its window here.
    pre: BTreeMap<String, OpenWindow>,
    /// Counts window openings and observations, to order them: windows (and their parallel
    /// calls) are cut into segments by when they opened relative to the last observation.
    clock: u64,
    /// `clock` at the last observation. A window opened at or before it is no boundary for the
    /// next diff: the changes up to the last observation are already recorded.
    observed_at: u64,
    /// The intxt this worktree is on, by its drawer id: the one the intxt commands act on when
    /// none is named. Which intxt a checkout is on is this machine's business, so it is kept here
    /// and not in a datum.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    intxt: Option<String>,
    /// What [`enable`] found at this clone's `post-rewrite` hook: installed, left alone because a
    /// hook of the operator's is there, or failed. The hook lives in the clone, shared by its
    /// worktrees, but each worktree's state is its own and installing is idempotent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git_hooks: Option<HookState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    commit_hook: Option<HookState>,
    /// Changes on consent renewal and whenever recorded continuity is lost, even if the tip
    /// and op cursor otherwise still match a saved follow binding.
    #[serde(default)]
    continuity: follow::Continuity,
}

/// A tool call's window: the snapshot taken before it ran, when (`WorktreeHost::clock`) and which
/// call.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct OpenWindow {
    snapshot: Snapshot,
    opened: u64,
    /// The call that opened it, to name it when a later observation finds it the only window
    /// open across a segment. A hook's `turn` is unknown when the window opens if the transcript
    /// lags; it is resolved from the session's `tool_turns` at that observation. An ACP call's
    /// cause is complete.
    cause: Cause,
}

impl WorktreeHost {
    /// The boundary snapshots of the next observation and, per segment (one more than there are
    /// boundaries), the call that is the only window open across it.
    fn segments(
        &self,
        closing: Option<&str>,
        tool_cause: Option<&Cause>,
        tool_turns: &BTreeMap<String, (Option<String>, String)>,
    ) -> (Vec<&Snapshot>, Vec<Option<Cause>>) {
        // Overlapping windows (parallel tool calls) are cut into segments so the op log stays
        // linear. The windows that opened after the last observation are boundaries, in opening
        // order: the diffs run last observation -> boundary 1 -> ... -> now, never backwards. A
        // window opened at or before the last observation is not a boundary (its changes up to it
        // are recorded) but is still open across every segment, as is the closing call whose window
        // was never stored (its post hook came without a pre).
        let mut boundaries: Vec<(&str, &OpenWindow)> = self
            .pre
            .iter()
            .filter(|(_, window)| window.opened > self.observed_at)
            .map(|(key, window)| (key.as_str(), window))
            .collect();
        boundaries.sort_by_key(|(_, window)| window.opened);
        let mut open: Vec<&str> = self
            .pre
            .iter()
            .filter(|(_, window)| window.opened <= self.observed_at)
            .map(|(key, _)| key.as_str())
            .collect();
        if let Some(key) = closing.filter(|key| !self.pre.contains_key(*key)) {
            open.push(key);
        }
        // Per segment, the call that is the only window open across it, if there is one: the one
        // case where the segment has a cause to name. With no window open the edit was nobody's;
        // with several open, who made it is unknown, so it has no cause either. Naming the several
        // (or narrowing them by the paths calls report) waits for the operator's decision on
        // `WorktreeOp` `causes` (November's `docs/scratch/intxt-overlapping-windows.md`, open
        // question 1). A call that is not the closing one is named by what its window stored, its
        // turn resolved from the session's `tool_turns` as the closing call's is.
        let resolve = |key: &str| -> Option<Cause> {
            if Some(key) == closing {
                return tool_cause.cloned();
            }
            let mut cause = self.pre.get(key)?.cause.clone();
            if cause.turn.is_none()
                && let Some((agent_id, turn)) = tool_turns.get(&cause.tool_use_id)
            {
                cause.agent_id = agent_id.clone();
                cause.turn = Some(turn.clone());
            }
            Some(cause)
        };
        let sole: Vec<Option<Cause>> = std::iter::once(None)
            .chain(boundaries.iter().map(|(key, _)| Some(*key)))
            .map(|opened_here| {
                open.extend(opened_here);
                match open[..] {
                    [only] => resolve(only),
                    _ => None,
                }
            })
            .collect();
        let snapshots = boundaries
            .iter()
            .map(|(_, window)| &window.snapshot)
            .collect();
        (snapshots, sole)
    }
}

/// The state file a caller passes in, per session.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct SessionHost {
    importer: TranscriptImporter,
    doc: Option<String>,
    /// Roots of the worktrees the session has touched.
    worktrees: BTreeSet<PathBuf>,
    /// Subagents seen spawned whose importers wait for the session's document id, which their
    /// `parent` reference needs.
    waiting_agents: BTreeSet<String>,
    subagents: BTreeMap<String, SubagentHost>,
    /// Tool call id → (agent id, turn id), for the calls the transcript has shown, to name a
    /// post hook's cause. An entry goes when its post hook is committed.
    tool_turns: BTreeMap<String, (Option<String>, String)>,
    /// Ops recorded without a cause because the transcript did not show their tool call yet,
    /// waiting for a later hook's import to show it (see [`observe_worktree`]). Dropped, and
    /// counted as uncaused, by the `Stop` or `SessionEnd` that finds them still unresolved.
    #[serde(default)]
    withheld_causes: Vec<WithheldCause>,
}

/// An op whose cause is owed: the op `seq` of the log of the worktree at `root`, made by the tool
/// call `tool_use_id`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct WithheldCause {
    root: PathBuf,
    seq: u64,
    tool_use_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SubagentHost {
    importer: TranscriptImporter,
    doc: Option<String>,
}

fn load<T: Default + DeserializeOwned>(path: &Path) -> Result<T, Error> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| Error::State {
            path: path.display().to_string(),
            reason: error.to_string(),
        }),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(error) => Err(error.into()),
    }
}

/// Write `value` to `path` through a temporary file in the same directory, so a reader or a crash
/// sees the old file or the whole new one.
fn save<T: Serialize>(path: &Path, value: &T) -> Result<(), Error> {
    let mut temporary: OsString = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(
        &temporary,
        serde_json::to_vec(value).expect("state serializes"),
    )?;
    std::fs::rename(&temporary, path)?;
    Ok(())
}

/// Open (creating) and exclusively lock the file at `path`, waiting for its holder. The lock is
/// released when the returned file is dropped.
fn lock(path: &Path) -> Result<File, Error> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let file = File::options().create(true).append(true).open(path)?;
    file.lock()?;
    Ok(file)
}

// ---- the driver ----------------------------------------------------------------------------

struct PendingWorktree {
    root: PathBuf,
    state_path: PathBuf,
    host: WorktreeHost,
    /// The batch has an entry for it, so the recorder must answer for it.
    batched: bool,
    _lock: File,
}

/// A prepared hook invocation: the batch to record, the state to persist once it is recorded,
/// and the locks held until then.
#[must_use = "dropping a Prepared persists nothing"]
pub struct Prepared {
    pub batch: Batch,
    /// A hook's session state; none for an ACP window.
    session: Option<StoredSession>,
    /// An ACP session's [`Resume`], for the windows that record session content.
    acp: Option<StoredAcp>,
    worktrees: Vec<PendingWorktree>,
    /// The post hook's call, whose `tool_turns` entry goes with the commit.
    finished_tool: Option<String>,
}

struct StoredSession {
    path: PathBuf,
    host: SessionHost,
    _lock: File,
}

struct StoredAcp {
    path: PathBuf,
    resume: Resume,
    _lock: File,
}

/// The state file of ACP session `session_id` in `sessions_dir`, the directory of the hook
/// sessions' state files (`<hook session id>.json`). The name is `acp.` and the id with every
/// byte but ASCII alphanumerics, `-` and `_` escaped as `%xx`: ACP ids are arbitrary strings, and
/// a hook's id (checked to be those bytes only) has no `.`, so the two kinds never collide.
pub(crate) fn acp_state_path(sessions_dir: &Path, session_id: &str) -> PathBuf {
    let mut name = String::from("acp.");
    for byte in session_id.bytes() {
        if byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' {
            name.push(byte as char);
        } else {
            name.push_str(&format!("%{byte:02x}"));
        }
    }
    name.push_str(".json");
    sessions_dir.join(name)
}

/// What the host holds of ACP session `session_id`, if an earlier recording committed it.
pub(crate) fn acp_resume(sessions_dir: &Path, session_id: &str) -> Result<Option<Resume>, Error> {
    load(&acp_state_path(sessions_dir, session_id))
}

/// The subagent transcripts live beside the session's, in
/// `<transcript without .jsonl>/subagents/agent-<id>.jsonl`.
fn subagent_transcript(transcript: &Path, agent_id: &str) -> PathBuf {
    transcript
        .with_extension("")
        .join("subagents")
        .join(format!("agent-{agent_id}.jsonl"))
}

/// Import whatever `path` has beyond the importer's offset; a transcript not written yet imports
/// nothing. A line the importer skipped is logged: its record is missing from the session.
fn import(importer: &mut TranscriptImporter, path: &Path) -> Result<Imported, Error> {
    if path.exists() {
        let imported = importer.import_file(path)?;
        for line in &imported.skipped {
            tracing::warn!(
                transcript = %path.display(),
                at = line.at,
                reason = %line.reason,
                "skipped a transcript line that isn't JSON; its record is missing from the session"
            );
        }
        Ok(imported)
    } else {
        Ok(Imported {
            offset: importer.offset(),
            ..Imported::default()
        })
    }
}

/// Bring the session's importers up to date: the main transcript, then each subagent's.
fn import_transcripts(
    hook: &Hook,
    session: &mut SessionHost,
) -> Result<(intxt_core::capture::Imported, Vec<SubagentBatch>), Error> {
    // The transcript first: any hook brings the session up to date.
    let imported = import(&mut session.importer, &hook.transcript_path)?;
    for turn_id_and_turn in &imported.turns {
        for call in &turn_id_and_turn.1.tool_calls {
            session
                .tool_turns
                .insert(call.id.clone(), (None, turn_id_and_turn.0.clone()));
        }
    }
    session
        .waiting_agents
        .extend(imported.spawned.iter().cloned());
    if let Some(doc) = &session.doc {
        let parent = DatumReference::parse(&format!(
            "dtxt:datum:{doc}/{}/main",
            <AgentSession as DatumMember>::ID
        ))
        .map_err(|error| Error::Format(format!("session document {doc:?}: {error}")))?;
        for agent in std::mem::take(&mut session.waiting_agents) {
            session.subagents.insert(
                agent,
                SubagentHost {
                    importer: TranscriptImporter::new(Some(parent.clone())),
                    doc: None,
                },
            );
        }
    }
    let mut subagents = Vec::new();
    for (agent_id, agent) in &mut session.subagents {
        let imported = import(
            &mut agent.importer,
            &subagent_transcript(&hook.transcript_path, agent_id),
        )?;
        for (turn_id, turn) in &imported.turns {
            for call in &turn.tool_calls {
                session
                    .tool_turns
                    .insert(call.id.clone(), (Some(agent_id.clone()), turn_id.clone()));
            }
        }
        subagents.push(SubagentBatch {
            agent_id: agent_id.clone(),
            doc: agent.doc.clone(),
            imported: imported.into_batch(),
            extra: Default::default(),
        });
    }
    Ok((imported.into_batch(), subagents))
}

/// One worktree's part of a hook: a pre-snapshot on `PreToolUse`, otherwise the ops of the
/// window and the `reported` cause backfills for it. `None` when there is nothing to record. Also
/// which of its ops (by sequence number and call) should have had a cause but could not, because the
/// transcript did not show the tool call's turn yet.
///
/// `Stop` and `SessionEnd` drop every pending pre-snapshot: no tool is in flight then, so those
/// belong to calls that never reported.
fn observe_worktree(
    event: &Event,
    tool_use_id: Option<&str>,
    found: Identity,
    tool_cause: Option<&Cause>,
    tool_turns: &BTreeMap<String, (Option<String>, String)>,
    reported: &Reported,
    host: &mut WorktreeHost,
) -> Result<(Option<WorktreeBatch>, Vec<WithheldCause>), Error> {
    if let (Event::PreToolUse, Some(tool_use_id)) = (event, tool_use_id) {
        host.clock += 1;
        host.pre.insert(
            tool_use_id.to_owned(),
            OpenWindow {
                snapshot: Snapshot::take(&found.root)?,
                opened: host.clock,
                cause: tool_cause
                    .expect("a window opens with its call's cause")
                    .clone(),
            },
        );
        return Ok((None, Vec::new()));
    }
    let ends_session = matches!(event, Event::Stop | Event::SessionEnd);
    let closing = tool_use_id.filter(|_| !ends_session);

    let (snapshots, sole) = host.segments(closing, tool_cause, tool_turns);
    let (observation, next) = observe::observe(&host.observed, found, &snapshots, reported.import)?;
    host.observed = next;
    host.clock += 1;
    host.observed_at = host.clock;
    if ends_session {
        host.pre.clear();
    } else if let Some(key) = closing {
        host.pre.remove(key);
    }

    let git = observation.git;
    let found_root = observation.identity.root.clone();
    let mut ops = Vec::new();
    let mut withheld = Vec::new();
    // Claude Code fires a tool's post hook before it has always written the call to the
    // transcript, so the call's turn, which the cause names, can be unknown here. Waiting for it
    // would block the hook on a file the harness writes whenever it likes, so the op is recorded
    // now without its cause and the call is remembered in `withheld`: the session's next hook
    // imports the transcript again and, once it shows the call, the caller backfills the cause
    // onto the op (`WorktreeBatch::cause_backfills`).
    let mut segment_cause = |sole: &Option<Cause>, op_index: usize| {
        let cause = sole.as_ref()?;
        if cause.turn.is_none() {
            withheld.push(WithheldCause {
                root: found_root.clone(),
                seq: host.next_seq + op_index as u64,
                tool_use_id: cause.tool_use_id.clone(),
            });
            return None;
        }
        Some(cause.clone())
    };
    for (changes, sole) in observation.earlier.into_iter().zip(&sole) {
        if changes.is_empty() {
            continue;
        }
        ops.push(Op {
            at: Timestamp::now(),
            kind: OpKind::Edit,
            cause: segment_cause(sole, ops.len()),
            changes,
            git: None,
            extra: Default::default(),
        });
    }
    // The last segment runs to now. A window in which HEAD moved records its file changes on the
    // move that closed it (the capture-adapter ADR §3): a checkout is not an edit.
    let last_sole = sole.last().cloned().flatten();
    let mut changes = Some(observation.changes);
    let last_move = git.moves.len().wrapping_sub(1);
    let mut last_ops = Vec::new();
    for (index, mv) in git.moves.iter().enumerate() {
        last_ops.push(Op {
            at: mv.at,
            kind: mv.kind.clone(),
            cause: None,
            changes: if index == last_move {
                changes.take().unwrap_or_default()
            } else {
                Vec::new()
            },
            git: Some(mv.observation.clone()),
            extra: Default::default(),
        });
    }
    if let Some(changes) = changes.filter(|changes| !changes.is_empty()) {
        last_ops.push(Op {
            at: Timestamp::now(),
            kind: OpKind::Edit,
            cause: None,
            changes,
            git: None,
            extra: Default::default(),
        });
    }
    for (index, op) in last_ops.iter_mut().enumerate() {
        op.cause = segment_cause(&last_sole, ops.len() + index);
    }
    ops.extend(last_ops);
    if git.reflog_gap {
        host.continuity = follow::Continuity::starting_at(host.next_seq + ops.len() as u64);
    }
    // Every blob an op names stays reachable from the worktree's keep ref before the op is
    // recorded, under the worktree lock the caller holds (`Git::keep`).
    let blobs: BTreeSet<&str> = ops
        .iter()
        .flat_map(|op| &op.changes)
        .filter_map(|change| change.blob.as_deref())
        .collect();
    Git::new(&observation.identity.root).keep(&observation.identity.worktree_id, &blobs)?;
    let cause_backfills: Vec<CauseBackfill> = reported
        .backfills
        .iter()
        .filter(|(root, _)| *root == found_root)
        .map(|(_, backfill)| backfill.clone())
        .collect();
    if ops.is_empty()
        && cause_backfills.is_empty()
        && git.commits.is_empty()
        && git.refs.is_empty()
        && reported.rewrites.is_empty()
    {
        return Ok((None, withheld));
    }
    Ok((
        Some(WorktreeBatch {
            identity: wire(&observation.identity),
            docs: host.docs.clone(),
            next_seq: host.next_seq,
            ops,
            commits: git.commits,
            refs: git.refs,
            reflog_gap: git.reflog_gap,
            rewrites: reported.rewrites.to_vec(),
            cause_backfills,
            extra: Default::default(),
        }),
        withheld,
    ))
}

/// What a caller reports to an observation that git state alone does not show.
#[derive(Default, Clone, Copy)]
struct Reported<'a> {
    /// Causes owed to ops recorded earlier, by the root of the worktree whose log holds them.
    backfills: &'a [(PathBuf, CauseBackfill)],
    /// Commits to record although no reflog move made them ([`git::observe`]).
    import: &'a [String],
    /// Pairs git's `post-rewrite` hook reported.
    rewrites: &'a [RewritePair],
}

/// Resolve the worktrees of `candidates` and observe each for one window, holding their locks.
/// `stored` are the roots an earlier window found: one that is gone resolves to whatever encloses
/// it, which is not the same worktree and is dropped.
fn observe_worktrees(
    event: &Event,
    tool_use_id: Option<&str>,
    cause: Option<&Cause>,
    tool_turns: &BTreeMap<String, (Option<String>, String)>,
    candidates: &BTreeSet<PathBuf>,
    stored: &BTreeSet<PathBuf>,
    reported: &Reported,
) -> Result<Observed, Error> {
    let mut identities: BTreeMap<PathBuf, Identity> = BTreeMap::new();
    for candidate in candidates {
        // A worktree nobody enabled is not looked at: not locked, not snapshotted, not written to.
        let Some(location) = identity::locate(candidate)? else {
            continue;
        };
        if !is_enabled(&location) || (stored.contains(candidate) && location.root != *candidate) {
            continue;
        }
        identities.insert(location.root.clone(), identity::identify(location)?);
    }
    let mut worktrees = Vec::new();
    let mut batches = Vec::new();
    let mut withheld_causes = Vec::new();
    for (root, found) in identities {
        // Sorted by root: every window takes worktree locks in the same order.
        let git_dir = &found.git_dir;
        let worktree_lock = lock(&git_dir.join("intxt/lock"))?;
        if !Enabled::marker(git_dir).try_exists()? {
            continue;
        }
        let state_path = git_dir.join("intxt/state.json");
        let mut host: WorktreeHost = load(&state_path)?;
        let (batch, withheld) = observe_worktree(
            event,
            tool_use_id,
            found,
            cause,
            tool_turns,
            reported,
            &mut host,
        )?;
        withheld_causes.extend(withheld);
        let batched = batch.is_some();
        batches.extend(batch);
        worktrees.push(PendingWorktree {
            root,
            state_path,
            host,
            batched,
            _lock: worktree_lock,
        });
    }
    Ok(Observed {
        worktrees,
        batches,
        withheld: withheld_causes,
    })
}

/// What [`observe_worktrees`] found.
struct Observed {
    worktrees: Vec<PendingWorktree>,
    batches: Vec<WorktreeBatch>,
    /// The ops recorded without a cause because their call's turn was unknown.
    withheld: Vec<WithheldCause>,
}

/// What capture holds for one worktree on this machine: the documents it recorded the worktree
/// in and how many ops it has recorded.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RecordedWorktree {
    pub docs: WorktreeDocs,
    /// The sequence number of the next op, which is the number of ops recorded.
    pub ops: u64,
    /// The drawer id of the intxt the worktree is on, see [`put_on_intxt`].
    pub intxt: Option<String>,
    /// What [`enable`] found at this clone's `post-rewrite` hook; none before it ran.
    pub git_hooks: Option<HookState>,
    /// The independent outcome for `post-commit`.
    pub commit_hook: Option<HookState>,
}

fn is_enabled(location: &identity::Location) -> bool {
    Enabled::marker(&location.git_dir).exists()
}

/// A worktree capture may write in, with its identity. Only [`enable`] and [`enabled`] make one,
/// and every function here that writes into a worktree takes one, so none of them can touch a
/// clone the operator did not enable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Enabled(Identity);

impl Enabled {
    /// The file that says capture may write in a worktree.
    fn marker(git_dir: &Path) -> PathBuf {
        git_dir.join("intxt/enabled")
    }

    pub fn identity(&self) -> &Identity {
        &self.0
    }

    /// The checkout directory.
    pub fn root(&self) -> &Path {
        &self.0.root
    }
}

/// Enables capture in the worktree `path` belongs to. This is the command that writes into a
/// clone for the first time: it gives the worktree its ids, takes a baseline and installs
/// capture's Git hooks. An already enabled worktree keeps its cursor if it has one. Foreign hooks
/// are remembered and left alone; a failed installation can be retried with `enable`.
pub fn enable(path: &Path) -> Result<Enabled, Error> {
    let Some(location) = identity::locate(path)? else {
        return Err(Error::Format(format!(
            "{} is in no git worktree",
            path.display()
        )));
    };
    let identity = identity::identify(location)?;
    let _lock = lock(&identity.git_dir.join("intxt/lock"))?;
    let state_path = identity.git_dir.join("intxt/state.json");
    let mut host: WorktreeHost = load(&state_path)?;
    if !Enabled::marker(&identity.git_dir).try_exists()? || !host.observed.has_baseline() {
        // Consent begins here, not at the first hook. An older installation may have consent
        // without a cursor. Preserve recorded ids and sequence numbers, but do not backfill.
        host.observed = WorktreeState::baseline(&identity)?;
        host.pre.clear();
        host.continuity = follow::Continuity::starting_at(host.next_seq);
    } else if host.continuity.generation.is_none() {
        // A legacy cursor stays put. Begin follow eligibility with the next recorded op.
        host.continuity = follow::Continuity::starting_at(host.next_seq);
    }
    let install = |hook| match git_hooks::install(&identity.root, hook) {
        Ok(installed) => installed.state(),
        Err(error) => HookState::Failed {
            reason: error.to_string(),
        },
    };
    host.git_hooks = Some(install(git_hooks::Hook::Rewrite));
    host.commit_hook = Some(install(git_hooks::Hook::Commit));
    save(&state_path, &host)?;
    std::fs::write(
        Enabled::marker(&identity.git_dir),
        "intxt capture is enabled for this worktree.\n",
    )?;
    Ok(Enabled(identity))
}

/// The enabled worktree `path` belongs to: `None` for a path in no checkout and for a worktree
/// that was never enabled or was disabled again.
pub fn enabled(path: &Path) -> Result<Option<Enabled>, Error> {
    match identity::locate(path)? {
        Some(location) if is_enabled(&location) => Ok(Some(Enabled(identity::identify(location)?))),
        _ => Ok(None),
    }
}

/// Disables capture in the worktree `path` belongs to, and answers whether it had been enabled.
/// The ids and recorded sequence stay; enabling again takes a fresh baseline. Capture's hooks
/// are removed from the clone unless another of its worktrees is enabled.
pub fn disable(path: &Path) -> Result<bool, Error> {
    let Some(location) = identity::locate(path)? else {
        return Ok(false);
    };
    let marker = Enabled::marker(&location.git_dir);
    if !marker.try_exists()? {
        return Ok(false);
    }
    let _lock = lock(&location.git_dir.join("intxt/lock"))?;
    if !marker.try_exists()? {
        return Ok(false);
    }
    std::fs::remove_file(&marker)?;
    let worktrees = Git::new(&location.root).text(&["worktree", "list", "--porcelain"])?;
    let another_enabled = worktrees
        .lines()
        .filter_map(|line| line.strip_prefix("worktree "))
        .filter_map(|root| identity::locate(Path::new(root)).transpose())
        .collect::<Result<Vec<_>, _>>()?
        .iter()
        .any(is_enabled);
    if !another_enabled {
        git_hooks::uninstall(&location.root, git_hooks::Hook::Rewrite)?;
        git_hooks::uninstall(&location.root, git_hooks::Hook::Commit)?;
    }
    Ok(true)
}

/// What capture recorded for `worktree`, from its stored state; empty for a worktree no
/// invocation has observed. The state is written atomically, so no lock is taken.
pub fn recorded_worktree(worktree: &Enabled) -> Result<RecordedWorktree, Error> {
    let host: WorktreeHost = load(&worktree.0.git_dir.join("intxt/state.json"))?;
    Ok(RecordedWorktree {
        docs: host.docs,
        ops: host.next_seq,
        intxt: host.intxt,
        git_hooks: host.git_hooks,
        commit_hook: host.commit_hook,
    })
}

/// Put `worktree` on the intxt `drawer` (a drawer id), or on none. Takes the worktree's lock, so
/// an invocation observing it at the same time keeps the change.
pub fn put_on_intxt(worktree: &Enabled, drawer: Option<String>) -> Result<(), Error> {
    let _lock = lock(&worktree.0.git_dir.join("intxt/lock"))?;
    let path = worktree.0.git_dir.join("intxt/state.json");
    let mut host: WorktreeHost = load(&path)?;
    host.intxt = drawer;
    save(&path, &host)
}

/// The document capture recorded for hook session `session_id`, read from its state file in
/// `sessions_dir` (`<node dir>/intxt/sessions/<session id>.json`): none when no hook has recorded
/// the session yet or the recorder has not created its document. The id names a file, so it is
/// checked to be the bytes a hook's id is made of before it is joined to the directory.
pub fn session_doc(sessions_dir: &Path, session_id: &str) -> Result<Option<String>, Error> {
    if session_id.is_empty()
        || !session_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(Error::State {
            path: sessions_dir.display().to_string(),
            reason: format!("the session id `{session_id}` is not a safe file name"),
        });
    }
    let host: SessionHost = load(&sessions_dir.join(format!("{session_id}.json")))?;
    Ok(host.doc)
}

/// A session capture holds state for, as `sessions_in` lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedSession {
    /// The harness's session id: the state file's name.
    pub session_id: String,
    /// The session's document, once the recorder created it.
    pub doc: Option<String>,
    /// When the session's state last changed, which is when a hook last recorded for it.
    pub modified: std::time::SystemTime,
}

/// The sessions in `sessions_dir` (`<node dir>/intxt/sessions`) that touched the worktree rooted
/// at `root`, the most recently recorded first.
pub fn sessions_in(sessions_dir: &Path, root: &Path) -> Result<Vec<RecordedSession>, Error> {
    let entries = match std::fs::read_dir(sessions_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut sessions = Vec::new();
    for entry in entries {
        let path = entry?.path();
        if path.extension().is_none_or(|extension| extension != "json") {
            continue;
        }
        // ACP sessions' state files (`acp.<id>.json`, [`acp_state_path`]) share the directory
        // but hold an ACP resume point, not a hook session, and record no worktrees.
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("acp."))
        {
            continue;
        }
        let host: SessionHost = load(&path)?;
        if !host.worktrees.contains(root) {
            continue;
        }
        sessions.push(RecordedSession {
            session_id: path
                .file_stem()
                .expect("a path with an extension has a stem")
                .to_string_lossy()
                .into_owned(),
            doc: host.doc,
            modified: std::fs::metadata(&path)?.modified()?,
        });
    }
    sessions.sort_by_key(|session| std::cmp::Reverse(session.modified));
    Ok(sessions)
}

/// Observe for `hook`. `session_path` is the session's state file; its lock is `<path>.lock`.
pub fn prepare(hook: &Hook, session_path: &Path) -> Result<Prepared, Error> {
    let mut lock_path: OsString = session_path.as_os_str().to_owned();
    lock_path.push(".lock");
    let session_lock = lock(Path::new(&lock_path))?;
    let mut session: SessionHost = load(session_path)?;

    let (imported, subagents) = import_transcripts(hook, &mut session)?;

    // The worktrees of this window: those the session touched, the one holding `cwd`, and any a
    // tool's paths name.
    let mut candidates: BTreeSet<PathBuf> = session.worktrees.clone();
    candidates.insert(hook.cwd.clone());
    if let Some(input) = &hook.tool_input {
        candidates.extend(
            ["file_path", "notebook_path", "path"]
                .iter()
                .filter_map(|key| input.get(*key).and_then(|value| value.as_str()))
                .map(PathBuf::from),
        );
    }
    let cause = match (&hook.event, &hook.tool_use_id) {
        (Event::PreToolUse | Event::PostToolUse | Event::PostToolUseFailure, Some(tool_use_id)) => {
            let located = session.tool_turns.get(tool_use_id);
            Some(Cause {
                agent_id: located.and_then(|(agent, _)| agent.clone()),
                turn: located.map(|(_, turn)| turn.clone()),
                tool_use_id: tool_use_id.clone(),
                extra: Default::default(),
            })
        }
        _ => None,
    };
    // The import above may have shown calls whose ops were recorded without a cause: those ops are
    // owed their cause now.
    let (resolved, mut owed): (Vec<_>, Vec<_>) = std::mem::take(&mut session.withheld_causes)
        .into_iter()
        .partition(|withheld| session.tool_turns.contains_key(&withheld.tool_use_id));
    let backfills: Vec<(PathBuf, CauseBackfill)> = resolved
        .iter()
        .map(|withheld| {
            let (agent_id, turn) = &session.tool_turns[&withheld.tool_use_id];
            (
                withheld.root.clone(),
                CauseBackfill {
                    seq: withheld.seq,
                    cause: Cause {
                        agent_id: agent_id.clone(),
                        turn: Some(turn.clone()),
                        tool_use_id: withheld.tool_use_id.clone(),
                        extra: Default::default(),
                    },
                    extra: Default::default(),
                },
            )
        })
        .collect();
    let Observed {
        worktrees,
        batches,
        withheld,
    } = observe_worktrees(
        &hook.event,
        hook.tool_use_id.as_deref(),
        cause.as_ref(),
        &session.tool_turns,
        &candidates,
        &session.worktrees,
        &Reported {
            backfills: &backfills,
            ..Reported::default()
        },
    )?;
    session.worktrees = worktrees
        .iter()
        .map(|pending| pending.root.clone())
        .collect();
    // A resolved entry whose worktree was not observed (its root is gone) cannot be written to:
    // it stays owed. A written one leaves `tool_turns`: its call's post hook already passed, so
    // nothing else would clear the entry the import just made.
    for entry in resolved {
        if session.worktrees.contains(&entry.root) {
            session.tool_turns.remove(&entry.tool_use_id);
        } else {
            owed.push(entry);
        }
    }
    owed.extend(withheld);
    // `Stop` and `SessionEnd` are the last import of the session's calls: what is still owed then
    // never gets a cause.
    let uncaused_tool_calls = if matches!(hook.event, Event::Stop | Event::SessionEnd) {
        std::mem::take(&mut owed).len() as u64
    } else {
        0
    };
    session.withheld_causes = owed;

    Ok(Prepared {
        batch: Batch {
            session: SessionBatch {
                session_id: hook.session_id.clone(),
                doc: session.doc.clone(),
                imported,
                subagents,
                extra: Default::default(),
            },
            worktrees: batches,
            uncaused_tool_calls,
            extra: Default::default(),
        },
        session: Some(StoredSession {
            path: session_path.to_owned(),
            host: session,
            _lock: session_lock,
        }),
        acp: None,
        worktrees,
        finished_tool: cause
            .filter(|_| !matches!(hook.event, Event::PreToolUse))
            .map(|cause| cause.tool_use_id),
    })
}

/// Observe the worktrees for one [`Window`] of an ACP session: a session start
/// or the end of a prompt turn (`Boundary`), or a tool call's opening or closing. `session` is
/// what the ACP recorder made of the window; the worktrees are those holding `cwd`, those the
/// session's tool calls (or the window's) name and `known`, the roots earlier windows of the
/// connection found ([`Prepared::worktree_roots`]). A `Plan` window records only the session
/// batch: it observes no worktree and leaves open tool call pre-snapshots in place.
///
/// The session has a state file of its own in `sessions_dir` (see [`acp_state_path`]), a
/// [`Resume`] that outlives the connection: the windows that record session content (`Boundary`)
/// hold its lock, fold the batch into it and commit it with the recorder's answer, so a later
/// connection loading the session continues it. The worktrees' own state and locks are the same
/// as a hook's, so a session recorded through both agrees on sequence numbers, and the window's
/// calls take the hook path's shape: `Open` is a `PreToolUse` (the pre-snapshot goes in the worktree's state, keyed by the
/// call's id, and nothing is batched), `Close` a `PostToolUse` whose ops are caused by the call.
/// A `Boundary` is a `Stop`: no tool is in flight, so it drops the pre-snapshots of calls that
/// never closed.
pub fn prepare_acp(
    session: SessionBatch,
    sessions_dir: &Path,
    cwd: &Path,
    known: &BTreeSet<PathBuf>,
    window: &Window,
) -> Result<Prepared, Error> {
    // The session's lock before the worktrees', as for a hook. A plan window holds the session
    // lock too, so its write to the session document stays ordered with the turn boundaries.
    let acp = if matches!(window, Window::Boundary | Window::Plan) {
        let path = acp_state_path(sessions_dir, &session.session_id);
        let mut lock_path: OsString = path.as_os_str().to_owned();
        lock_path.push(".lock");
        let session_lock = lock(Path::new(&lock_path))?;
        let mut resume: Resume = load::<Option<Resume>>(&path)?.unwrap_or_default();
        resume.absorb(&session);
        Some(StoredAcp {
            path,
            resume,
            _lock: session_lock,
        })
    } else {
        None
    };
    let mut candidates = known.clone();
    candidates.insert(cwd.to_owned());
    candidates.extend(
        session
            .imported
            .turns
            .values()
            .flat_map(|turn| &turn.tool_calls)
            .flat_map(|call| &call.locations)
            .map(|location| PathBuf::from(&location.path)),
    );
    let (event, cause) = match window {
        Window::Boundary => (Event::Stop, None),
        Window::Plan => {
            return Ok(Prepared {
                batch: Batch {
                    session,
                    worktrees: Vec::new(),
                    uncaused_tool_calls: 0,
                    extra: Default::default(),
                },
                session: None,
                acp,
                worktrees: Vec::new(),
                finished_tool: None,
            });
        }
        Window::Open(tool) => {
            candidates.extend(tool.paths.iter().cloned());
            (Event::PreToolUse, Some(&tool.cause))
        }
        Window::Close(tool) => {
            candidates.extend(tool.paths.iter().cloned());
            (Event::PostToolUse, Some(&tool.cause))
        }
    };
    // Worktree state is shared by every session on the worktree and ACP ids are only unique
    // within their session, so the pre-snapshot is keyed by both. (A hook's `tool_use_id` is
    // globally unique, so hooks key by it alone.)
    let key = cause.map(|cause| format!("{}/{}", session.session_id, cause.tool_use_id));
    let Observed {
        worktrees,
        batches,
        withheld,
    } = observe_worktrees(
        &event,
        key.as_deref(),
        cause,
        &BTreeMap::new(),
        &candidates,
        known,
        &Reported::default(),
    )?;
    // An ACP call's cause is complete (its turn is the recorder's own), so none is ever withheld.
    assert!(withheld.is_empty(), "an ACP window withheld a cause");
    Ok(Prepared {
        batch: Batch {
            session,
            worktrees: batches,
            uncaused_tool_calls: 0,
            extra: Default::default(),
        },
        session: None,
        acp,
        worktrees,
        finished_tool: None,
    })
}

/// A full observation of `worktree` under `event`, with no session: what [`prepare_import`] and
/// [`prepare_rewrite`] share.
fn prepare_worktree(
    event: Event,
    worktree: &Enabled,
    import: &[String],
    rewrites: &[RewritePair],
) -> Result<Prepared, Error> {
    let candidates = BTreeSet::from([worktree.0.root.clone()]);
    let Observed {
        worktrees,
        batches,
        // Dropped, see below.
        withheld: _,
    } = observe_worktrees(
        &event,
        None,
        None,
        &BTreeMap::new(),
        &candidates,
        &BTreeSet::new(),
        &Reported {
            import,
            rewrites,
            ..Reported::default()
        },
    )?;
    // This observation has no call of its own, but it is not outside every window: a session's
    // tool call that is open in the worktree (an agent's `git commit --amend` fires the
    // `post-rewrite` hook inside its Bash call) is the only window open across the moves, and the
    // observation names it as their cause. Its turn is unknown when the transcript has not shown
    // the call yet, and there is no session here to resolve it from or to remember the withheld
    // cause in, so those ops stay uncaused; the call's own post hook finds nothing left to record
    // for them. Nothing is lost but the cause's backfill.
    Ok(Prepared {
        batch: Batch {
            session: SessionBatch {
                session_id: String::new(),
                doc: None,
                imported: intxt_core::capture::Imported::default(),
                subagents: Vec::new(),
                extra: Default::default(),
            },
            worktrees: batches,
            uncaused_tool_calls: 0,
            extra: Default::default(),
        },
        session: None,
        acp: None,
        worktrees,
        finished_tool: None,
    })
}

/// Observe `worktree` for an import of git history: the commits in `import` are recorded with
/// the worktree's identity documents, as a session's observation records the commits its moves
/// made (the November FDR 008 W6; [`crate::git::observe`] says how). It is a full observation
/// under the worktree's lock, so state and sequence numbers are the ones sessions continue from:
/// what the observation reports (a first sight's baseline, the refs, moves since the last look)
/// is what the next invocation would have reported, and it will not report it twice.
///
/// There is no session, none having been recorded; the batch's session half is empty. The event
/// is no session's: it neither opens a pre-snapshot nor drops the ones other sessions' tool calls
/// have in flight.
pub fn prepare_import(worktree: &Enabled, import: &[String]) -> Result<Prepared, Error> {
    prepare_worktree(Event::Other("import".to_owned()), worktree, import, &[])
}

/// Observe `worktree` for a `post-rewrite` hook run: the pairs git reported are recorded beside
/// the commits (the work-capture ADR §7) in the same batch as everything the full observation
/// finds, which is what the next invocation would have reported (an amend is a reflog move and
/// its new commit is a `gitCommit`), so the new commit and its link arrive together. Under the
/// worktree's lock like every observation. There is no session and no tool call.
pub fn prepare_rewrite(worktree: &Enabled, rewrites: &[RewritePair]) -> Result<Prepared, Error> {
    prepare_worktree(Event::Other("rewrite".to_owned()), worktree, &[], rewrites)
}

impl Prepared {
    /// The roots of the worktrees this window observed.
    pub fn worktree_roots(&self) -> impl Iterator<Item = &Path> {
        self.worktrees.iter().map(|pending| pending.root.as_path())
    }

    /// Store what the recorder answered, persist every state file and release the locks.
    ///
    /// Worktree states go first and the session's last: a crash in between leaves the session
    /// behind, so the next hook imports its records again, which the recorder's idempotency keys
    /// absorb.
    pub fn commit(mut self, recorded: RecordedIds) -> Result<(), Error> {
        if let Some(stored) = &mut self.session {
            if let Some(doc) = &recorded.session {
                stored.host.doc = Some(doc.clone());
            }
            for (agent_id, doc) in recorded.subagents {
                stored
                    .host
                    .subagents
                    .get_mut(&agent_id)
                    .ok_or_else(|| {
                        Error::Format(format!("recorded an unknown subagent {agent_id}"))
                    })?
                    .doc = Some(doc);
            }
        }
        for pending in &mut self.worktrees {
            match recorded.worktrees.get(&pending.root.display().to_string()) {
                Some(recorded) => {
                    pending.host.docs = recorded.docs.clone();
                    pending.host.next_seq = recorded.next_seq;
                }
                None if pending.batched => {
                    return Err(Error::Format(format!(
                        "the recorder did not answer for worktree {}",
                        pending.root.display()
                    )));
                }
                None => {}
            }
        }
        for pending in &self.worktrees {
            save(&pending.state_path, &pending.host)?;
        }
        if let Some(stored) = &mut self.session {
            if let Some(tool_use_id) = &self.finished_tool {
                stored.host.tool_turns.remove(tool_use_id);
            }
            save(&stored.path, &stored.host)?;
        }
        if let Some(mut stored) = self.acp.take() {
            if let Some(doc) = &recorded.session {
                stored.resume.doc = Some(doc.clone());
            }
            save(&stored.path, &stored.resume)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
