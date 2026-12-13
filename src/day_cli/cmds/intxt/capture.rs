//! `day intxt capture`: enable capture in a worktree, say what it holds, and record what git's
//! `post-rewrite` hook reports. The consent rule lives here: nothing is written into a clone until
//! `enable` is run for one of its worktrees, and an invocation observes a worktree only once it is
//! enabled ([`intxt_capture::host`]).
//!
//! Recording writes the batch into the node's capture drawer through [`intxt_core::client::Recorder`]
//! and commits the recorder's answer as the host's state. File content is not uploaded: ops name git
//! blobs the host keeps in the clone.
//!
//! Output goes to stderr only, and only under `--verbose` or for a finding the operator should see:
//! a harness may add a hook's stdout to the model's context, and capture never feeds the agent.

use crate::client::NodeClient;
use crate::client::NodeXrpc;
use crate::interlude::*;
use crate::out::out;

use big_cabinet_core::ActorUrl;
use big_cabinet_core::authority::ResolveActor;
use big_cabinet_core::authority::Rights;
use big_cabinet_core::doc::DocScope;
use big_cabinet_core::doc::MintDocCapability;
use big_cabinet_core::drawer::node::DrawerId;
use big_cabinet_core::drawer::service::CreateDrawer;
use intxt_capture::git_hooks;
use intxt_capture::host;
use intxt_capture::host::Prepared;
use intxt_core::capture::Batch;
use intxt_core::capture::RecordedIds;
use intxt_core::client::Recorder;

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
    /// creates its state directory and installs capture's `post-rewrite` hook. From here on the
    /// worktree is observed. Enabling again changes nothing. A `post-rewrite` hook that is not
    /// capture's is left alone.
    Enable,
    /// Disable capture in this worktree
    ///
    /// Removes the marker and capture's `post-rewrite` hook (unless another worktree of the clone is
    /// enabled). The worktree's ids and state stay, so enabling again continues the same worktree.
    Disable,
    /// Say whether capture is enabled here and what it holds
    Status,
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
            Self::GitRewrite { kind } => rewritten(kind, verbose).await,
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
        writeln!(out, "{}", state.describe())?;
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
        writeln!(out, "hook      {}", state.describe())?;
    }
    Ok(())
}

/// `capture git-rewrite`: git's `post-rewrite` stdin, recorded for the worktree git ran the hook in
/// (the current directory).
async fn rewritten(kind: RewriteKind, verbose: bool) -> Res<()> {
    let node_dir = lazy::config().await?.node_dir.clone();
    if is_paused(node_dir.root())? {
        // Drain stdin so the writer (git) does not see EPIPE, then do nothing.
        std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink())?;
        if verbose {
            eprintln!("intxt capture: recording is paused (`day intxt record resume`)");
        }
        return Ok(());
    }
    let mut input = String::new();
    std::io::Read::read_to_string(&mut std::io::stdin(), &mut input)
        .wrap_err("reading post-rewrite's pairs from stdin")?;
    let cwd = std::env::current_dir()?;
    let client = lazy::node().await?;
    let recorded = git_rewrite(client, node_dir.root(), &cwd, &input).await?;
    if verbose {
        eprintln!("intxt capture: recorded {recorded} {kind:?} rewrite(s)");
    }
    Ok(())
}

/// Records the pairs `input` (git's `post-rewrite` stdin) holds for the worktree `cwd` is in, the
/// way a session's batch is recorded: observed under the worktree's lock, written into the capture
/// drawer. Returns how many pairs git reported. A worktree that is not enabled records nothing.
pub(crate) async fn git_rewrite(
    client: Arc<NodeClient>,
    node_dir: &Path,
    cwd: &Path,
    input: &str,
) -> Res<usize> {
    let rewrites = git_hooks::parse_post_rewrite(input)?;
    if rewrites.is_empty() {
        return Ok(0);
    }
    let Some(worktree) = host::enabled(cwd)? else {
        return Ok(0);
    };
    let recorded = rewrites.len();
    // Locks and git: blocking work, off the runtime's threads.
    let prepared =
        tokio::task::spawn_blocking(move || host::prepare_rewrite(&worktree, &rewrites)).await??;
    record_prepared(client, node_dir, prepared).await?;
    Ok(recorded)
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

/// The node's capture drawer: a drawer the operator's realm owns, synced to no one, holding every
/// document capture writes. Created on first use and remembered in `<node dir>/intxt/capture.json`.
///
/// One attempt: Cabinet's `CreateDrawer` does not replay under a command yet, so a lost reply can
/// leave a drawer this file does not name. The node is reached in process or over its socket, where
/// a reply is not lost in practice; when nodules lands the command-keyed create this becomes safe
/// to retry.
async fn capture_node(client: &NodeClient, node_dir: &Path) -> Res<CaptureNode> {
    let path = node_dir.join("intxt/capture.json");
    match std::fs::read(&path) {
        Ok(bytes) => {
            return serde_json::from_slice(&bytes)
                .wrap_err_with(|| format!("parsing {}", path.display()));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).wrap_err_with(|| format!("reading {}", path.display())),
    }
    let drawer = client
        .call(CreateDrawer {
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
    if prepared.batch.is_empty() {
        prepared.commit(RecordedIds::default())?;
        return Ok(None);
    }
    let capture = capture_node(&client, node_dir).await?;
    let key = idempotency_key(&prepared.batch);
    let recorder = Recorder::new(NodeXrpc(client), capture.drawer, capture.machine, key);
    let recorded = recorder
        .record(&prepared.batch)
        .await
        .wrap_err("recording the batch into the capture drawer failed")?;
    prepared.commit(recorded.clone())?;
    Ok(Some(recorded))
}
