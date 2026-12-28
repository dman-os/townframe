//! `day intxt capture`: enable capture in a worktree, say what it holds, and record what git's
//! `post-rewrite` hook reports. The consent rule lives here: nothing is written into a clone until
//! `enable` is run for one of its worktrees, and an invocation observes a worktree only once it is
//! enabled ([`intxt_capture::host`]).
//!
//! Recording writes the batch into the node's capture drawer through [`intxt_core::client::Recorder`]
//! and commits the recorder's answer as the host's state. File content is not uploaded: ops name git
//! blobs the host keeps in the clone.
//!
//! Hook output goes to stderr only, and only under `--verbose` or for a finding the operator should see:
//! a harness may add a hook's stdout to the model's context, and capture never feeds the agent.

use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use big_cabinet_core::ActorUrl;
use big_cabinet_core::DocId;
use big_cabinet_core::authority::ResolveActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::CommandId;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::CreateDrawer;
use intxt_capture::git_hooks;
use intxt_capture::host;
use intxt_capture::host::Prepared;
use intxt_core::capture::Batch;
use intxt_core::capture::RecordedIds;
use intxt_core::client::Activity;
use intxt_core::client::Recorder;
use intxt_nodule::Native;
use serde::Deserialize;
use serde::Serialize;
use utils_rs::prelude::Res;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use crate::client::NodeClient;
use crate::client::NodeXrpc;
use crate::lazy;
use crate::out::out;

/// The id of the node's capture drawer and the machine it records for, in
/// `<node dir>/intxt/capture.json`. Written once the drawer exists.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CaptureNode {
    drawer: DrawerId,
    /// The operator's actor URL: `gitClone.machine`.
    machine: ActorUrl,
}

/// What git's `post-rewrite` reports.
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub(crate) enum RewriteKind {
    Amend,
    Rebase,
}

/// `day intxt capture <command>`.
#[derive(Debug, clap::Subcommand)]
pub(crate) enum CaptureCommands {
    /// Enable capture in this worktree
    ///
    /// The command that writes into a clone for the first time: it gives the worktree its ids,
    /// takes a baseline and installs capture's `post-commit` and `post-rewrite` hooks. Enabling
    /// again does not move the cursor. A hook that is not capture's is left alone.
    Enable,
    /// Disable capture in this worktree
    ///
    /// Removes the marker and, for the last enabled worktree of a clone, capture's hooks.
    /// Recorded work stays. Enabling again starts from a new local baseline.
    Disable,
    /// Say whether capture is enabled here and what it holds
    Status,
    /// List recent private capture on this node, without observing the current checkout
    Recent {
        /// Maximum operation rows and maximum session headers (sessions are not ordered by time)
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=100))]
        limit: u32,
        /// Print an array of typed summaries for scripts and agents
        #[arg(long)]
        json: bool,
    },
    /// List recorded agent session documents and their headers
    ///
    /// Prints each private document id, harness, harness session id and title. The document id
    /// names the session for `day intxt capture turns` and `day intxt associate-session`.
    Sessions {
        /// Print JSON instead of text
        #[arg(long)]
        json: bool,
    },
    /// List the turns of one recorded agent session document
    ///
    /// Reads the private session's turn records, printing their ids and a summary. The turn ids
    /// are the explicit `--turn` selections of `day intxt associate-session`.
    Turns {
        /// The private session document id from `day intxt capture sessions`
        session: String,
        /// Print the complete private turn values as JSON
        #[arg(long)]
        json: bool,
    },
    /// Record an observation after a Git commit (called by the managed post-commit hook)
    GitCommit,
    /// Record the commits git's `post-rewrite` hook reports as replaced (stdin: `<old> <new>` per
    /// line) in this worktree's capture
    ///
    /// The command of the `post-rewrite` hook capture installs; git runs it with `amend` or
    /// `rebase`. A failure is one line on stderr and status 1; git ignores it, since `post-rewrite`
    /// cannot block. A worktree that is not enabled records nothing and succeeds.
    #[command(
        after_long_help = "Example (what the hook runs):\n  day intxt capture git-rewrite amend"
    )]
    GitRewrite {
        /// What was rewritten, git's argument to the hook
        #[arg(value_enum)]
        kind: RewriteKind,
    },
}

impl CaptureCommands {
    /// Runs `day intxt capture <command>`. A failure is one line on stderr and status 1.
    pub(crate) async fn run(self, verbose: bool) -> Res<ExitCode> {
        let outcome = match self {
            Self::Enable => enable(),
            Self::Disable => disable(),
            Self::Status => status(),
            Self::Recent { limit, json } => recent(limit, json).await,
            Self::Sessions { json } => sessions(json).await,
            Self::Turns { session, json } => turns(&session, json).await,
            Self::GitCommit => observe_git(None, verbose).await,
            Self::GitRewrite { kind } => observe_git(Some(kind), verbose).await,
        };
        match outcome {
            Ok(()) => Ok(ExitCode::SUCCESS),
            Err(error) => {
                let line = format!("{error:#}").replace('\n', " ");
                eprintln!("intxt capture: {line}");
                Ok(ExitCode::FAILURE)
            }
        }
    }
}

fn enable() -> Res<()> {
    let cwd = std::env::current_dir()?;
    let worktree = host::enable(&cwd).wrap_err("enabling capture in this worktree failed")?;
    let recorded = host::recorded_worktree(&worktree)?;
    let mut out = out();
    writeln!(out, "capture enabled in {}", worktree.root().display())?;
    if let Some(state) = &recorded.git_hooks {
        writeln!(out, "{}", state.describe(git_hooks::Hook::Rewrite))?;
    }
    if let Some(state) = &recorded.commit_hook {
        writeln!(out, "{}", state.describe(git_hooks::Hook::Commit))?;
    }
    Ok(())
}

fn disable() -> Res<()> {
    let cwd = std::env::current_dir()?;
    let mut out = out();
    if host::disable(&cwd).wrap_err("disabling capture in this worktree failed")? {
        writeln!(
            out,
            "capture disabled; the worktree's ids and state are kept"
        )?;
    } else {
        writeln!(out, "capture was not enabled in this worktree")?;
    }
    Ok(())
}

fn status() -> Res<()> {
    let cwd = std::env::current_dir()?;
    let mut out = out();
    let Some(worktree) =
        host::enabled(&cwd).wrap_err("reading this worktree's capture state failed")?
    else {
        writeln!(
            out,
            "capture is not enabled here; `day intxt capture enable` turns it on"
        )?;
        return Ok(());
    };
    let recorded = host::recorded_worktree(&worktree)?;
    writeln!(out, "capture enabled in {}", worktree.root().display())?;
    writeln!(out, "worktree  {}", worktree.identity().worktree_id)?;
    writeln!(out, "ops       {}", recorded.ops)?;
    match &recorded.intxt {
        Some(drawer) => writeln!(out, "intxt     {drawer}")?,
        None => writeln!(out, "intxt     (none)")?,
    }
    if let Some(state) = &recorded.git_hooks {
        writeln!(
            out,
            "hook      {}",
            state.describe(git_hooks::Hook::Rewrite)
        )?;
    }
    if let Some(state) = &recorded.commit_hook {
        writeln!(out, "hook      {}", state.describe(git_hooks::Hook::Commit))?;
    }
    Ok(())
}

async fn recent(limit: u32, json: bool) -> Res<()> {
    let node_dir = lazy::config().await?.node_dir.clone();
    let activity = match load_capture_node(node_dir.root())? {
        None => Vec::new(),
        Some(capture) => {
            Native::new(NodeXrpc(lazy::node().await?))
                .recent(capture.drawer, limit)
                .await?
        }
    };
    let mut out = out();
    if json {
        writeln!(out, "{}", serde_json::to_string_pretty(&activity)?)?;
        return Ok(());
    }
    if activity.is_empty() {
        writeln!(out, "No recorded activity.")?;
    }
    let mut session_section = false;
    for row in activity {
        match row {
            Activity::Operation {
                selector,
                at,
                checkout,
                kind,
                reference,
                from,
                to,
                files,
                deleted,
            } => {
                let kind = serde_json::to_value(kind).expect("an op kind serializes");
                let kind = kind.as_str().expect("op kinds are strings");
                write!(
                    out,
                    "{at}  {}  {}  {}",
                    selector.escape_debug(),
                    kind.escape_debug(),
                    checkout.escape_debug()
                )?;
                if let Some(reference) = reference {
                    write!(out, "  {}", reference.escape_debug())?;
                }
                if from.is_some() || to.is_some() {
                    write!(
                        out,
                        "  {}..{}",
                        from.as_deref().unwrap_or("-").escape_debug(),
                        to.as_deref().unwrap_or("-").escape_debug()
                    )?;
                }
                writeln!(out, "  {files} changed, {deleted} deleted")?;
            }
            Activity::Session { harness, title } => {
                if !session_section {
                    writeln!(out, "Sessions (not ordered by time):")?;
                    session_section = true;
                }
                writeln!(
                    out,
                    "  {}  {}",
                    harness.escape_debug(),
                    title.as_deref().unwrap_or("(untitled)").escape_debug()
                )?;
            }
        }
    }
    Ok(())
}

async fn sessions(json: bool) -> Res<()> {
    let node_dir = lazy::config().await?.node_dir.clone();
    let mut out = out();
    let Some(capture) = load_capture_node(node_dir.root())? else {
        if json {
            writeln!(out, "[]")?;
        } else {
            writeln!(out, "No recorded sessions.")?;
        }
        return Ok(());
    };
    let rows = Native::new(NodeXrpc(lazy::node().await?))
        .sessions(capture.drawer)
        .await?;
    if json {
        writeln!(out, "{}", serde_json::to_string_pretty(&rows)?)?;
        return Ok(());
    }
    if rows.is_empty() {
        writeln!(out, "No recorded sessions.")?;
    }
    for row in rows {
        writeln!(
            out,
            "{}  {}  {}  {}",
            row.doc,
            row.session.harness.escape_debug(),
            row.session.session_id.escape_debug(),
            row.session
                .title
                .as_deref()
                .unwrap_or("(untitled)")
                .escape_debug()
        )?;
    }
    Ok(())
}

async fn turns(session: &str, json: bool) -> Res<()> {
    let node_dir = lazy::config().await?.node_dir.clone();
    let capture = load_capture_node(node_dir.root())?
        .ok_or_else(|| eyre::eyre!("no private capture on this node"))?
        .drawer;
    let doc: DocId = session
        .parse()
        .map_err(|error| eyre::eyre!("`{session}` is not a session document id: {error}"))?;
    let rows = Native::new(NodeXrpc(lazy::node().await?))
        .turns(capture, &doc)
        .await?;
    let mut out = out();
    if json {
        writeln!(out, "{}", serde_json::to_string_pretty(&rows)?)?;
        return Ok(());
    }
    if rows.is_empty() {
        writeln!(out, "The session has no recorded turns.")?;
    }
    for row in rows {
        let turn = &row.turn;
        writeln!(
            out,
            "{}  seq={}  at={}  messages={}  tools={}",
            row.id.escape_debug(),
            turn.seq,
            turn.at,
            turn.messages.len(),
            turn.tool_calls.len()
        )?;
        for message in &turn.messages {
            let kind = serde_json::to_value(&message.kind).expect("a message kind serializes");
            let kind = kind.as_str().unwrap_or("message");
            writeln!(
                out,
                "  {kind} {}  {}",
                message.id.escape_debug(),
                preview(&message.text)
            )?;
        }
        for call in &turn.tool_calls {
            let kind = serde_json::to_value(&call.kind).expect("a tool kind serializes");
            let kind = kind.as_str().unwrap_or("tool");
            let status = serde_json::to_value(&call.status).expect("a tool status serializes");
            let status = status.as_str().unwrap_or("unknown");
            let output = call
                .output
                .as_deref()
                .map(|text| format!("output={} bytes", text.len()))
                .unwrap_or_else(|| "no output".to_owned());
            writeln!(
                out,
                "  tool {}  {kind} {status}  {output}  diffs={}  {}",
                call.id.escape_debug(),
                call.diffs.len(),
                call.title.escape_debug()
            )?;
            // What `--input` would publish, which the title may not show.
            if let Some(input) = &call.input {
                writeln!(
                    out,
                    "    {} input={} bytes  {}",
                    call.name.as_deref().unwrap_or("tool").escape_debug(),
                    input.len(),
                    preview(input)
                )?;
            }
        }
    }
    Ok(())
}

fn preview(text: &str) -> String {
    let first = text.lines().next().unwrap_or("");
    let mut cut = first.chars().take(120).collect::<String>();
    if first.chars().count() > 120 || text.lines().count() > 1 {
        cut.push('…');
    }
    cut.escape_debug().to_string()
}

/// Observe the checkout Git ran the hook in. On amend, `post-commit` reports the move and the
/// following `post-rewrite` reports the exact pair; the retained cursor prevents a second move.
async fn observe_git(rewrite: Option<RewriteKind>, verbose: bool) -> Res<()> {
    let input = if rewrite.is_some() {
        // Drain Git's pipe even when this worktree is disabled or recording is paused.
        let mut input = String::new();
        std::io::Read::read_to_string(&mut std::io::stdin(), &mut input)
            .wrap_err("reading post-rewrite's pairs from stdin")?;
        Some(input)
    } else {
        None
    };
    let cwd = std::env::current_dir()?;
    let Some(worktree) = host::enabled(&cwd)? else {
        return Ok(());
    };
    let node_dir = lazy::config().await?.node_dir.clone();
    if is_paused(node_dir.root())? {
        if verbose {
            eprintln!("intxt capture: recording is paused (`day intxt record resume`)");
        }
        return Ok(());
    }
    let client = lazy::node().await?;
    let prepared = tokio::task::spawn_blocking(move || match input {
        None => host::prepare_import(&worktree, &[]).map(Some),
        Some(input) => {
            let rewrites = git_hooks::parse_post_rewrite(&input)?;
            if rewrites.is_empty() {
                return Ok(None);
            }
            host::prepare_rewrite(&worktree, &rewrites).map(Some)
        }
    })
    .await??;
    if let Some(prepared) = prepared {
        record_prepared(client, node_dir.root(), prepared).await?;
        if verbose {
            eprintln!("intxt capture: recorded Git observation");
        }
    }
    Ok(())
}

/// The directory of the host's per-session state files: a hook session's, and an ACP session's
/// (`intxt_capture::host::prepare_acp`).
pub(crate) fn sessions_dir(node_dir: &Path) -> PathBuf {
    node_dir.join("intxt/sessions")
}

/// The marker that pauses recording: its presence in `<node dir>/intxt/` is the whole state.
pub(crate) fn pause_marker(node_dir: &Path) -> PathBuf {
    node_dir.join("intxt/paused")
}

/// Whether `day intxt record pause` is in effect for the node at `node_dir`.
pub(crate) fn is_paused(node_dir: &Path) -> Res<bool> {
    let marker = pause_marker(node_dir);
    marker
        .try_exists()
        .wrap_err_with(|| format!("looking for {}", marker.display()))
}

pub(super) fn remembered_drawer(node_dir: &Path) -> Res<Option<DrawerId>> {
    Ok(load_capture_node(node_dir)?.map(|capture| capture.drawer))
}

fn load_capture_node(node_dir: &Path) -> Res<Option<CaptureNode>> {
    let path = node_dir.join("intxt/capture.json");
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .wrap_err_with(|| format!("parsing {}", path.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error).wrap_err_with(|| format!("reading {}", path.display())),
    }
}

/// The node's capture drawer: a drawer the operator's realm owns, synced to no one, holding every
/// document capture writes. Created on first use and remembered in `<node dir>/intxt/capture.json`.
///
/// The create is keyed by a fixed command, which the node deduplicates: a lost reply, or a run that
/// ended before the file was written, is taken up by the next one, which gets the same drawer.
async fn capture_node(client: &NodeClient, node_dir: &Path) -> Res<CaptureNode> {
    if let Some(capture) = load_capture_node(node_dir)? {
        return Ok(capture);
    }
    let path = node_dir.join("intxt/capture.json");
    let drawer = client
        .call(CreateDrawer {
            command: CommandId::try_from("day-intxt-capture".to_owned())
                .expect("a short ASCII label is a command id"),
            capability: None,
            accepts: None,
        })
        .await
        .wrap_err("creating the capture drawer failed")?
        .drawer;
    // The machine is the operator's actor: the subject of the handles the operator mints.
    let operator = client
        .call(MintDocCapability {
            capability: None,
            scope: DocScope::default(),
            rights: Rights::USE,
            subject: None,
        })
        .await
        .wrap_err("minting the operator's handle failed")?
        .subject
        .ok_or_else(|| eyre::eyre!("the operator's handle has no actor"))?;
    let machine: ActorUrl = client
        .call(ResolveActor { actor_id: operator })
        .await
        .wrap_err("resolving the operator's actor failed")?
        .url
        .parse()
        .map_err(|error| eyre::eyre!("the operator's actor URL: {error}"))?;
    let node = CaptureNode { drawer, machine };
    write_atomically(&path, &serde_json::to_vec_pretty(&node)?)?;
    Ok(node)
}

fn write_atomically(path: &Path, bytes: &[u8]) -> Res<()> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    std::fs::write(&temporary, bytes)?;
    std::fs::rename(temporary, path)?;
    Ok(())
}

/// The idempotency key of a batch: a digest of the session, each worktree's sequence range and cause
/// backfills, and the last turn the batch carries, so a retried invocation (same state, same
/// observations) sends the same key and a later one a different key. The key is the fixed-length hex
/// of the description's hash, because every command id starts from it and a command id is bounded.
fn idempotency_key(batch: &Batch) -> String {
    let mut key = batch.session.session_id.clone();
    for worktree in &batch.worktrees {
        key.push_str(&format!(
            "/{}:{}-{}",
            worktree.identity.worktree_id,
            worktree.next_seq,
            worktree.next_seq + worktree.ops.len() as u64
        ));
        for backfill in &worktree.cause_backfills {
            key.push_str(&format!("+cause{}", backfill.seq));
        }
    }
    let turns = &batch.session.imported.turns;
    if let Some(last) = turns.keys().next_back() {
        key.push_str(&format!("/turns:{}:{last}", turns.len()));
    }
    for agent in &batch.session.subagents {
        key.push_str(&format!(
            "/agent:{}:{}",
            agent.agent_id,
            agent.imported.turns.len()
        ));
    }
    blake3::hash(key.as_bytes()).to_hex()[..32].to_owned()
}

/// Records `prepared`'s batch into the capture drawer and commits the recorder's answer as the
/// host's state: the one place a batch reaches the node, for git rewrites and ACP recordings alike.
/// Returns the answer, or none when the batch was empty and nothing was sent.
pub(crate) async fn record_prepared(
    client: Arc<NodeClient>,
    node_dir: &Path,
    prepared: Prepared,
) -> Res<Option<RecordedIds>> {
    let roots = prepared.worktree_roots().map(Path::to_path_buf).collect();
    let (recorded, drawer) = if prepared.batch.is_empty() {
        prepared.commit(RecordedIds::default())?;
        (None, remembered_drawer(node_dir)?)
    } else {
        let capture = capture_node(&client, node_dir).await?;
        let key = idempotency_key(&prepared.batch);
        let recorder = Recorder::new(
            NodeXrpc(Arc::clone(&client)),
            capture.drawer,
            capture.machine,
            key,
        );
        let recorded = recorder
            .record(&prepared.batch)
            .await
            .wrap_err("recording the batch into the capture drawer failed")?;
        prepared.commit(recorded.clone())?;
        (Some(recorded), Some(capture.drawer))
    };
    if let Some(drawer) = drawer
        && let Err(error) =
            super::follow::after_record(&Native::new(NodeXrpc(client)), node_dir, drawer, roots)
                .await
    {
        eprintln!("intxt capture succeeded; processing follow bindings failed: {error:#}");
    }
    Ok(recorded)
}
