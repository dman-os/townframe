//! `day intxt record acp -- <agent command…>`: a transparent stdio proxy that records an ACP
//! session. An ACP client (an editor) launches this command in place of the agent; it spawns the
//! agent, forwards the client's stdin to the agent and the agent's stdout to the client byte for
//! byte, passes the agent's stderr through, and tees what passes to `intxt_capture`'s ACP
//! [`Recorder`].
//!
//! Forwarding never waits on recording: the tee is a bounded channel into a task of its own, and
//! each chunk is teed before it is forwarded, so the recorder sees a message before anything sent
//! in answer to it. A recording that fails (a message the recorder
//! cannot follow, an unreachable node) says so on stderr and stops; the session goes on unrecorded.
//! That is the one place a failure is reported and survived, because a proxy that broke the session
//! it records would not be transparent. A closed tee is the signal that recording ended; it is not
//! an error of the forwarding.
//!
//! The recorder emits when a session starts, when a plan update arrives, when a prompt turn ends,
//! and when a tool call's window opens and closes. Each is recorded the way
//! `day intxt capture git-rewrite` records a batch
//! ([`capture::record_prepared`]), after observing the session's `cwd` worktree (and those its tool
//! calls named) — but only worktrees the operator enabled. The drain task records emits one at a
//! time in the order they were teed, so a window's ops reach the node before the turn-end ops that
//! follow it.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::pin::pin;
use std::process::ExitCode;
use std::process::ExitStatus;
use std::process::Stdio;
use std::sync::Arc;

use intxt_capture::acp::Direction;
use intxt_capture::acp::Emit;
use intxt_capture::acp::Recorder;
use intxt_capture::host;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::sync::Notify;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::channel;
use tokio::sync::mpsc::error::TrySendError;
use utils_rs::prelude::Res;
use utils_rs::prelude::Timestamp;
use utils_rs::prelude::WrapErr;
use utils_rs::prelude::eyre;

use super::capture;
use crate::client::NodeClient;
use crate::lazy;
use crate::out::out;

/// The largest chunk a pump reads, so the bytes pending in the tee never exceed its chunk capacity
/// times this.
const CHUNK_BYTES: usize = 64 * 1024;

/// The tee holds at most this many chunks: 1024 chunks of at most 64 KiB, a budget of 64 MiB pending
/// for a recorder that falls behind the session.
const TEE_CHUNKS: usize = 1024;

/// `day intxt record <command>`.
#[derive(Debug, clap::Subcommand)]
pub(crate) enum RecordCommands {
    /// Record an ACP agent session through a transparent stdio proxy
    ///
    /// Launch this in place of the agent: it spawns the agent after `--`, forwards stdin and stdout
    /// byte for byte, and records what passes. The session is never affected by recording: a
    /// recording failure is one line on stderr and the session goes on unrecorded. Only worktrees
    /// enabled with `day intxt capture enable` are observed.
    #[command(after_long_help = "Example:\n  day intxt record acp -- agy acp")]
    Acp {
        /// Record `agent_thought_chunk`s as `agentThought` messages (off by default)
        #[arg(long)]
        thinking: bool,
        /// The agent command and its arguments
        #[arg(required = true, trailing_var_arg = true)]
        agent: Vec<String>,
    },
    /// Print the text that asks an agent to say why it does what it does
    ///
    /// For the instructions file the agent reads, such as AGENTS.md. The agent then writes intent
    /// lines among its messages, and a recording keeps each as the heading of what follows it. An
    /// agent that was not asked is recorded all the same, without them.
    #[command(after_long_help = "Example:\n  day intxt record intents >> AGENTS.md")]
    Intents,
    /// Pause recording: every capture invocation and ACP proxy runs unrecorded
    Pause,
    /// Resume recording
    Resume,
}

impl RecordCommands {
    pub(crate) async fn run(self) -> Res<ExitCode> {
        match self {
            Self::Acp { thinking, agent } => acp(agent, thinking).await,
            Self::Intents => unreachable!("handled before the node is looked up"),
            Self::Pause => pause().await,
            Self::Resume => resume().await,
        }
    }
}

/// `day intxt record intents`, which needs no node.
pub(crate) fn intents() -> Res<ExitCode> {
    write!(out(), "{}", intxt_capture::intent::INSTRUCTION)?;
    Ok(ExitCode::SUCCESS)
}

/// Forward `from` to `to` until `from` ends, teeing each chunk before it is forwarded. A peer
/// that closed its end of the pipe ends the pump quietly: that is the session ending.
///
/// The tee comes before the forward, which is what keeps the recorder's order causal: a peer
/// answers only what it was forwarded, so a message is teed before anything sent in answer to it
/// can be teed. Teeing after the forward instead lets the two pumps race — the client can answer
/// a response whose tee has not run yet, and the recorder would see the answer first (a prompt
/// for a session whose `session/new` response is still in flight).
///
/// The pump never waits on the tee: a full tee means recording fell behind, which `overflow`
/// announces, and the pump stops teeing and goes on forwarding.
async fn pump(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    direction: Direction,
    mut tee: Option<Sender<(Direction, Timestamp, Vec<u8>)>>,
    overflow: &Notify,
) -> std::io::Result<()> {
    let mut chunk = vec![0; CHUNK_BYTES];
    loop {
        let read = from.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        let at = Timestamp::now();
        if let Some(sender) = &tee {
            match sender.try_send((direction, at, chunk[..read].to_vec())) {
                Ok(()) => {}
                // Recording ended; the session goes on.
                Err(TrySendError::Closed(_)) => tee = None,
                Err(TrySendError::Full(_)) => {
                    // A permit is stored, so it is seen even when the recorder is not waiting.
                    overflow.notify_one();
                    tee = None;
                }
            }
        }
        let written = async {
            to.write_all(&chunk[..read]).await?;
            to.flush().await
        }
        .await;
        match written {
            Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => return Ok(()),
            other => other?,
        }
    }
    // Closing the agent's stdin is what tells it the client left.
    match to.shutdown().await {
        Err(error) if error.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        other => other,
    }
}

/// Run `agent` with `input` as its stdin and its stdout copied to `output`, recording the exchange
/// with `recorder`, or not at all when there is none: `record` is called for each [`Emit`] and
/// answers the session's document id once the node holds one. `stopped` is told why when recording
/// stops, which never stops the session. Returns the agent's exit status.
async fn proxy(
    agent: &[String],
    recorder: Option<Recorder>,
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
    mut record: impl AsyncFnMut(Emit) -> Res<Option<String>>,
    mut stopped: impl FnMut(&str),
) -> Res<ExitStatus> {
    let mut child = tokio::process::Command::new(&agent[0])
        .args(&agent[1..])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .wrap_err_with(|| format!("starting the agent `{}`", agent[0]))?;
    let child_in = child.stdin.take().expect("the agent's stdin is piped");
    let child_out = child.stdout.take().expect("the agent's stdout is piped");

    let (tee, mut teed) = channel(TEE_CHUNKS);
    // Without a recorder nothing is teed.
    let tee = recorder.is_some().then_some(tee);
    let overflow = Notify::new();
    let to_agent = pump(input, child_in, Direction::ToAgent, tee.clone(), &overflow);
    let from_agent = pump(child_out, output, Direction::FromAgent, tee, &overflow);
    let pumping = async {
        let mut to_agent = pin!(to_agent);
        let mut from_agent = pin!(from_agent);
        // The agent closing its stdout ends the session whatever the client's input does (it may
        // never end); the client closing its input only ends it once the agent has finished.
        tokio::select! {
            done = &mut from_agent => done,
            done = &mut to_agent => {
                done?;
                from_agent.await
            }
        }
    };
    let recording = async {
        let Some(mut recorder) = recorder else {
            return;
        };
        let mut record_all = async |recorder: &mut Recorder, emits: Vec<Emit>| -> Res<()> {
            for emit in emits {
                let session_id = emit.session.session_id.clone();
                if let Some(doc) = record(emit).await? {
                    recorder.set_doc(&session_id, doc);
                }
            }
            Ok(())
        };
        let drained = async {
            while let Some((direction, at, bytes)) = teed.recv().await {
                let emits = recorder.feed(direction, at, &bytes)?;
                record_all(&mut recorder, emits).await?;
            }
            // Both pumps are done: the connection ended.
            let emits = recorder.finish();
            record_all(&mut recorder, emits).await
        };
        // Overflow cancels the drain wherever it is, including a `record` that never returns.
        let outcome: Res<()> = tokio::select! {
            biased;
            () = overflow.notified() => Err(eyre::eyre!(
                "recording fell behind the session ({TEE_CHUNKS} chunks of up to {CHUNK_BYTES} bytes were pending)"
            )),
            outcome = drained => outcome,
        };
        if let Err(error) = outcome {
            stopped(&format!("{error:#}").replace('\n', " "));
        }
    };
    let (pumped, ()) = tokio::join!(pumping, recording);
    pumped.wrap_err("forwarding between the client and the agent")?;
    Ok(child.wait().await?)
}

/// What recording a batch needs: the node and the worktrees found so far.
struct Recording {
    client: Arc<NodeClient>,
    node_dir: PathBuf,
    sessions_dir: PathBuf,
    known: BTreeSet<PathBuf>,
}

impl Recording {
    async fn connect() -> Res<Self> {
        let node_dir = lazy::config().await?.node_dir.clone();
        Ok(Self {
            client: lazy::node().await?,
            sessions_dir: capture::sessions_dir(node_dir.root()),
            node_dir: node_dir.root().to_owned(),
            known: BTreeSet::new(),
        })
    }

    /// Observe the worktrees of `emit` and record it; the session's document id the node answered.
    async fn record(&mut self, emit: Emit) -> Res<Option<String>> {
        let Emit {
            cwd,
            session,
            window,
        } = emit;
        let known = self.known.clone();
        let sessions_dir = self.sessions_dir.clone();
        // Locks and git: blocking work, off the runtime's threads.
        let prepared = tokio::task::spawn_blocking(move || {
            host::prepare_acp(session, &sessions_dir, &cwd, &known, &window)
        })
        .await??;
        self.known
            .extend(prepared.worktree_roots().map(Path::to_owned));
        let recorded =
            capture::record_prepared(Arc::clone(&self.client), &self.node_dir, prepared).await?;
        Ok(recorded.and_then(|recorded| recorded.session))
    }
}

/// The exit code the agent's status becomes: its own, or 128 + the signal that ended it.
fn exit_code(status: ExitStatus) -> ExitCode {
    use std::os::unix::process::ExitStatusExt;
    match (status.code(), status.signal()) {
        (Some(code), _) => ExitCode::from(code as u8),
        (None, Some(signal)) => ExitCode::from(128u8.saturating_add(signal as u8)),
        (None, None) => ExitCode::FAILURE,
    }
}

async fn acp(agent: Vec<String>, thinking: bool) -> Res<ExitCode> {
    // The node is reached when the first batch is ready, not before: the session must start even
    // when there is no daemon.
    let mut recording: Option<Recording> = None;
    // Intxt never fails a session's start: without the node's directory there is no state to record
    // into, so the session runs unrecorded, as when the daemon is absent.
    let recorder = match lazy::config().await {
        // Paused (`record pause`): the session runs unrecorded, without a word.
        Ok(config) if capture::is_paused(config.node_dir.root())? => None,
        Ok(config) => {
            let recorder = Recorder::new(capture::sessions_dir(config.node_dir.root()));
            Some(if thinking {
                recorder.recording_thinking()
            } else {
                recorder
            })
        }
        Err(error) => {
            eprintln!(
                "intxt record: not recording, the session is not affected: {}",
                format!("{error:#}").replace('\n', " ")
            );
            None
        }
    };
    // `tokio::io::stdin()` reads on a blocking-pool thread that stays parked when the agent exits
    // while the client keeps our stdin open, and dropping a runtime waits for such threads. This
    // does not hang `day`: its runtime lives in a static (`lazy::rt`) that is never dropped, so
    // returning from `main` exits the process regardless. Keep it that way: a runtime owned and
    // dropped here would need `std::process::exit` instead.
    let status = proxy(
        &agent,
        recorder,
        tokio::io::stdin(),
        tokio::io::stdout(),
        async |emit: Emit| {
            let recording = match &mut recording {
                Some(recording) => recording,
                None => recording.insert(Recording::connect().await?),
            };
            recording.record(emit).await
        },
        |reason| {
            eprintln!("intxt record: recording stopped, the session is not affected: {reason}")
        },
    )
    .await?;
    Ok(exit_code(status))
}

/// `day intxt record pause`: writes the marker. Pausing a paused recording changes nothing.
async fn pause() -> Res<ExitCode> {
    let node_dir = lazy::config().await?.node_dir.clone();
    let marker = capture::pause_marker(node_dir.root());
    std::fs::create_dir_all(marker.parent().expect("the marker is in a directory"))?;
    let mut out = out();
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker)
    {
        Ok(_) => writeln!(
            out,
            "recording paused: every capture invocation now does nothing (marker {}); \
             `day intxt record resume` turns it on",
            marker.display()
        )?,
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            writeln!(
                out,
                "recording was already paused (marker {})",
                marker.display()
            )?;
        }
        Err(error) => return Err(error).wrap_err_with(|| format!("writing {}", marker.display())),
    }
    Ok(ExitCode::SUCCESS)
}

/// `day intxt record resume`: removes the marker. Resuming a recording that is on changes nothing.
async fn resume() -> Res<ExitCode> {
    let node_dir = lazy::config().await?.node_dir.clone();
    let marker = capture::pause_marker(node_dir.root());
    let mut out = out();
    match std::fs::remove_file(&marker) {
        Ok(()) => writeln!(out, "recording resumed (removed {})", marker.display())?,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            writeln!(
                out,
                "recording was already on (no marker at {})",
                marker.display()
            )?;
        }
        Err(error) => return Err(error).wrap_err_with(|| format!("removing {}", marker.display())),
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use serde_json::json;
    use tokio::io::AsyncBufReadExt;
    use tokio::io::BufReader;

    use super::*;

    /// A fake ACP agent: answers each request it reads, in order, and exits when its stdin ends.
    const AGENT: &str = r#"while IFS= read -r line; do
case "$line" in
*initialize*) printf '%s\n' '{"jsonrpc":"2.0","id":0,"result":{"protocolVersion":1,"agentInfo":{"name":"test-agent","version":"0"}}}' ;;
*session/new*) printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"sessionId":"s1"}}' ;;
*session/prompt*) printf '%s\n' '{"jsonrpc":"2.0","id":2,"result":{"stopReason":"end_turn"}}' ;;
esac
done"#;

    /// One request, then the answer with its id (skipping the notifications before it).
    async fn exchange(
        input: &mut tokio::io::DuplexStream,
        output: &mut BufReader<tokio::io::DuplexStream>,
        request: serde_json::Value,
        id: u64,
    ) -> serde_json::Value {
        input
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        loop {
            let mut line = String::new();
            output.read_line(&mut line).await.unwrap();
            let message: serde_json::Value = serde_json::from_str(&line).unwrap();
            if message.get("id").and_then(serde_json::Value::as_u64) == Some(id) {
                return message;
            }
        }
    }

    /// A client that waits for each answer is recorded in causal order: the `session/new` answer
    /// reaches the recorder before the prompt naming its session, so the turn is recorded and
    /// recording never stops. Teeing after the forward instead let the two pumps race — the
    /// prompt could reach the recorder before the answer that makes its session, and recording
    /// stopped with "a prompt for unknown session" while the session went on unrecorded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_waiting_client_is_recorded_in_order() {
        let sessions = tempfile::tempdir().unwrap();
        let (client_input, proxy_input) = tokio::io::duplex(64 * 1024);
        let (proxy_output, client_output) = tokio::io::duplex(64 * 1024);
        let failures: Arc<Mutex<Vec<String>>> = Arc::default();
        let stopped = Arc::clone(&failures);
        let turns = Arc::new(Mutex::new(Vec::<serde_json::Value>::new()));
        let recorded = Arc::clone(&turns);
        let agent = ["sh".to_owned(), "-c".to_owned(), AGENT.to_owned()];
        let proxying = proxy(
            &agent,
            Some(Recorder::new(sessions.path().to_owned())),
            proxy_input,
            proxy_output,
            async move |emit: Emit| {
                recorded
                    .lock()
                    .unwrap()
                    .extend(emit.session.imported.turns.values().map(|turn| json!(turn)));
                Ok(None)
            },
            move |reason| stopped.lock().unwrap().push(reason.to_owned()),
        );
        let client = async move {
            let mut input = client_input;
            let mut output = BufReader::new(client_output);
            exchange(
                &mut input,
                &mut output,
                json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":1}}),
                0,
            )
            .await;
            let new = exchange(
                &mut input,
                &mut output,
                json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":sessions.path(),"mcpServers":[]}}),
                1,
            )
            .await;
            let session_id = new["result"]["sessionId"].as_str().unwrap().to_owned();
            let turn = exchange(
                &mut input,
                &mut output,
                json!({"jsonrpc":"2.0","id":2,"method":"session/prompt","params":{"sessionId":session_id,"prompt":[{"type":"text","text":"do the thing"}]}}),
                2,
            )
            .await;
            assert_eq!(turn["result"]["stopReason"], "end_turn");
            // Closing the client's input ends the agent, which ends the session.
            drop(input);
        };
        let (status, ()) = tokio::join!(proxying, client);
        assert!(status.unwrap().success());
        let failures = failures.lock().unwrap();
        assert!(failures.is_empty(), "recording stopped: {failures:?}");
        let turns = turns.lock().unwrap();
        assert_eq!(
            turns.len(),
            1,
            "the prompt turn is recorded once: {turns:?}"
        );
        assert!(
            turns[0].to_string().contains("do the thing"),
            "the turn holds the prompt: {turns:?}"
        );
    }
}
