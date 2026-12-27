//! Publish one explicitly selected agent session (and an optional commit range) into an intxt.
//! The CLI reads private capture under a narrow capability, remaps local identifiers, audits the
//! exact public records, and only then calls [`intxt_nodule::Native::publish_session`].

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;

use intxt_capture::git::Git;
use intxt_core::client::TurnRecord;
use intxt_core::work::AgentSession;
use intxt_core::work::PromptTurn;
use intxt_core::work::ToolCall;
use intxt_core::work::Withheld;
use intxt_nodule::CommitExcerpt;
use intxt_nodule::MAX_EXCERPT_TEXT_OCTETS;
use intxt_nodule::SessionExcerpt;
use intxt_nodule::TurnExcerpt;

use super::*;
use crate::client::NodeXrpc;

#[derive(Debug, clap::Args)]
pub(crate) struct AssociateSession {
    /// The intxt's id, or a prefix that names one intxt
    intxt: String,
    /// The private session document id from `day intxt capture sessions`
    session: String,
    /// Turn id from `day intxt capture turns`; repeatable and explicit
    #[arg(long = "turn", required = true)]
    turns: Vec<String>,
    /// Publish what one tool call was called with, such as its command, named
    /// `<turn-id>:<tool-id>`
    ///
    /// Inputs, outputs and diffs that are not named are left out. The published call says they
    /// were withheld, so a reader can tell them from ones the agent's tool never reported.
    #[arg(long = "input")]
    inputs: Vec<String>,
    /// Keep one tool call's output, named `<turn-id>:<tool-id>`
    #[arg(long = "output")]
    outputs: Vec<String>,
    /// Keep one tool call's harness-reported diffs, named `<turn-id>:<tool-id>`
    #[arg(long = "diff")]
    diffs: Vec<String>,
    /// Public session id; defaults to a digest of the private one
    #[arg(long)]
    public_session_id: Option<String>,
    /// Public working-directory label used for paths in the excerpt
    #[arg(long, default_value = "repository")]
    public_cwd: String,
    /// Optional public title for the session
    #[arg(long)]
    title: Option<String>,
    /// Checkout holding the commit to publish; required with `--tip`
    #[arg(long)]
    checkout: Option<PathBuf>,
    /// Public repository label for the commit range
    #[arg(long)]
    repo: Option<String>,
    /// Full commit object ID to publish with its patch and metadata
    #[arg(long)]
    tip: Option<String>,
    /// Full ancestor commit ID; defaults to the tip's parent
    #[arg(long)]
    base: Option<String>,
    /// Replace the commit author and committer name in published metadata
    #[arg(long)]
    author_name: Option<String>,
    /// Replace the commit author and committer email in published metadata
    #[arg(long)]
    author_email: Option<String>,
}

impl AssociateSession {
    pub(super) async fn run(self, native: &Native<NodeXrpc>) -> Res<()> {
        self.validate_flags()?;
        let node_dir = lazy::config().await?.node_dir.clone();
        let capture = capture::remembered_drawer(node_dir.root())?
            .ok_or_else(|| eyre::eyre!("no private capture on this node"))?;
        let session_doc: DocId = self.session.parse().map_err(|error| {
            eyre::eyre!("`{}` is not a session document id: {error}", self.session)
        })?;
        let header = native
            .sessions(capture)
            .await?
            .into_iter()
            .find(|header| header.doc == session_doc)
            .ok_or_else(|| {
                eyre::eyre!(
                    "no recorded session document `{}` on this node; list them with `day intxt capture sessions`",
                    self.session
                )
            })?;
        let private = header.session;
        let recorded_turns = native.turns(capture, &session_doc).await?;
        let wanted: BTreeSet<String> = self.turns.iter().cloned().collect();
        let selected: Vec<_> = recorded_turns
            .iter()
            .filter(|record| wanted.contains(&record.id))
            .collect();
        if selected.len() != wanted.len() {
            let missing: Vec<_> = wanted
                .iter()
                .filter(|id| !recorded_turns.iter().any(|record| &record.id == *id))
                .map(|id| id.as_str())
                .collect();
            eyre::bail!(
                "the session has no turn(s) {}; list its turns with `day intxt capture turns {}`",
                missing.join(", "),
                self.session
            );
        }
        let keep = Keep {
            inputs: specs(&self.inputs, "--input")?,
            outputs: specs(&self.outputs, "--output")?,
            diffs: specs(&self.diffs, "--diff")?,
        };
        keep.check_matched(&selected)?;
        let private_cwd = PathBuf::from(&private.cwd);
        let public_cwd = self.public_cwd.as_str();
        let public_session_id = self.public_session_id.clone().unwrap_or_else(|| {
            format!(
                "session-{}",
                &blake3::hash(private.session_id.as_bytes()).to_hex()[..12]
            )
        });
        // The home directory names a person and holds the working directory, so it goes last.
        let home = std::env::home_dir()
            .and_then(|home| home.to_str().map(str::to_owned))
            .filter(|home| home.trim_end_matches('/').contains('/'));
        let mut replacements = vec![
            (private.cwd.clone(), public_cwd.to_owned()),
            (private.session_id.clone(), public_session_id.clone()),
        ];
        replacements.extend(home.clone().map(|home| (home, "~".to_owned())));
        let public_ids: BTreeMap<String, String> = selected
            .iter()
            .enumerate()
            .map(|(index, record)| (record.id.clone(), format!("turn-{}", index + 1)))
            .collect();
        let turns = build_turns(
            &selected,
            &keep,
            &public_ids,
            &replacements,
            &private_cwd,
            public_cwd,
        )?
        .into_iter()
        .map(|(id, turn)| TurnExcerpt::new(id, turn))
        .collect::<Result<Vec<_>, _>>()?;
        let mut additional_directories = Vec::new();
        for directory in &private.additional_directories {
            additional_directories.push(map_path(
                directory,
                &private_cwd,
                public_cwd,
                "an additional session directory",
            )?);
        }
        let session = AgentSession {
            harness: private.harness.clone(),
            session_id: public_session_id.clone(),
            title: self.title.clone(),
            cwd: public_cwd.to_owned(),
            additional_directories,
            parent: None,
            withheld: [
                (selected.len() < recorded_turns.len(), Withheld::Turns),
                (private.parent.is_some(), Withheld::Parent),
            ]
            .into_iter()
            .filter_map(|(left_out, part)| left_out.then_some(part))
            .collect(),
            extra: Default::default(),
        };
        let excerpt = self.attach_commit(
            SessionExcerpt::new(session, turns)?,
            &replacements,
            &private_cwd,
            public_cwd,
        )?;
        let mut markers = vec![private.cwd.as_str(), private.session_id.as_str()];
        markers.extend(home.as_deref());
        markers.extend(recorded_turns.iter().map(|record| record.id.as_str()));
        if let Some(checkout) = &self.checkout
            && let Some(text) = checkout.to_str()
        {
            markers.push(text);
        }
        excerpt.audit_private(&markers)?;
        let (root, _, _) = find(native, &self.intxt).await?;
        let command = CommandId::try_from(format!("day-intxt-session-{}", Uuid7::new()))
            .expect("a short ASCII label is a command id");
        let published = native.publish_session(&root, excerpt, command).await?;
        let mut out = out();
        writeln!(out, "{}", published.session)?;
        if let Some(commit) = &published.commit {
            writeln!(out, "{commit}")?;
        }
        Ok(())
    }

    fn validate_flags(&self) -> Res<()> {
        if self.tip.is_none()
            && (self.checkout.is_some()
                || self.repo.is_some()
                || self.base.is_some()
                || self.author_name.is_some()
                || self.author_email.is_some())
        {
            eyre::bail!("--checkout, --repo, --base and author overrides require --tip");
        }
        Ok(())
    }

    fn attach_commit(
        &self,
        mut excerpt: SessionExcerpt,
        replacements: &[(String, String)],
        private_cwd: &Path,
        public_cwd: &str,
    ) -> Res<SessionExcerpt> {
        let Some(tip) = self.tip.clone() else {
            return Ok(excerpt);
        };
        let checkout = self
            .checkout
            .clone()
            .ok_or_else(|| eyre::eyre!("--tip requires --checkout holding the commit"))?;
        let repo = self
            .repo
            .clone()
            .ok_or_else(|| eyre::eyre!("--tip requires a public --repo label"))?;
        let git = Git::new(&checkout);
        let base = git.range_base(&tip, self.base.as_deref(), true)?;
        let mut metadata = intxt_capture::git::commit(&git, &tip)?;
        metadata.message = remap_text(&metadata.message, replacements);
        metadata.extra = Default::default();
        for ident in [&mut metadata.author, &mut metadata.committer] {
            ident.extra = Default::default();
            if let Some(name) = &self.author_name {
                ident.name = name.clone();
            }
            if let Some(email) = &self.author_email {
                ident.email = email.clone();
            }
        }
        for file in &mut metadata.files {
            file.extra = Default::default();
            file.path = map_path(&file.path, private_cwd, public_cwd, "a commit file path")?;
            if let Some(old) = &mut file.old_path {
                *old = map_path(old, private_cwd, public_cwd, "a commit file path")?;
            }
        }
        let mut patch = git_patch(&checkout, &base, &tip, MAX_EXCERPT_TEXT_OCTETS)?;
        patch = remap_text(&patch, replacements);
        let commit = CommitExcerpt::new(Some(repo), Some(base), tip.clone(), Some(patch))?
            .with_commit(tip, metadata)?;
        excerpt = excerpt.with_commit(commit);
        Ok(excerpt)
    }
}

/// The selected turns as they are published, by public id: identifiers and paths remapped, and only the
/// kept inputs, outputs and diffs, the others marked withheld.
fn build_turns(
    selected: &[&TurnRecord],
    keep: &Keep,
    public_ids: &BTreeMap<String, String>,
    replacements: &[(String, String)],
    private_cwd: &Path,
    public_cwd: &str,
) -> Res<Vec<(String, PromptTurn)>> {
    let mut turns = Vec::with_capacity(selected.len());
    for record in selected {
        let public_id = public_ids
            .get(&record.id)
            .expect("every selected turn has a public id");
        let mut turn: PromptTurn = record.turn.clone();
        turn.extra = Default::default();
        if let Some(parent) = turn.parent_turn.take() {
            turn.parent_turn = public_ids.get(&parent).cloned();
            if turn.parent_turn.is_none() {
                turn.withheld.push(Withheld::ParentTurn);
            }
        }
        for used in &mut turn.models {
            used.extra = Default::default();
        }
        for message in &mut turn.messages {
            message.extra = Default::default();
            message.text = remap_text(&message.text, replacements);
            // A recorder that has no id from the harness names a message after its turn.
            message.id = message.id.replace(&record.id, public_id);
        }
        for call in &mut turn.tool_calls {
            let key = (record.id.clone(), call.id.clone());
            call.extra = Default::default();
            keep.withhold(&key, call);
            call.title = remap_text(&call.title, replacements);
            for text in [&mut call.input, &mut call.output].into_iter().flatten() {
                *text = remap_text(text, replacements);
            }
            call.cwd = call
                .cwd
                .as_deref()
                .map(|path| {
                    map_path(
                        path,
                        private_cwd,
                        public_cwd,
                        "a tool call working directory",
                    )
                })
                .transpose()?;
            for location in &mut call.locations {
                location.extra = Default::default();
                location.path =
                    map_path(&location.path, private_cwd, public_cwd, "a tool location")?;
            }
            for diff in &mut call.diffs {
                diff.extra = Default::default();
                diff.path = map_path(&diff.path, private_cwd, public_cwd, "a tool diff path")?;
                diff.patch = remap_text(&diff.patch, replacements);
            }
        }
        turns.push((public_id.clone(), turn));
    }
    Ok(turns)
}

/// The tool call parts the author chose to publish, each call named by its turn and its own id.
struct Keep {
    inputs: BTreeSet<(String, String)>,
    outputs: BTreeSet<(String, String)>,
    diffs: BTreeSet<(String, String)>,
}

impl Keep {
    /// Refuse a selection that names no call of the selected turns, or a part the call does not
    /// have: the author expected to publish something that is not there.
    fn check_matched(&self, selected: &[&TurnRecord]) -> Res<()> {
        type Has = fn(&ToolCall) -> bool;
        let parts: [(&str, &BTreeSet<_>, Has); 3] = [
            ("input", &self.inputs, |call| call.input.is_some()),
            ("output", &self.outputs, |call| call.output.is_some()),
            ("diff", &self.diffs, |call| !call.diffs.is_empty()),
        ];
        for (what, wanted, has) in parts {
            for (turn, tool) in wanted {
                let call = selected
                    .iter()
                    .filter(|record| record.id == *turn)
                    .flat_map(|record| &record.turn.tool_calls)
                    .find(|call| call.id == *tool)
                    .ok_or_else(|| {
                        eyre::eyre!(
                            "no tool call in the selected turns matches --{what} {turn}:{tool}"
                        )
                    })?;
                if !has(call) {
                    eyre::bail!("tool call {turn}:{tool} has no recorded {what} to publish");
                }
            }
        }
        Ok(())
    }

    /// Take out of `call` what is not kept, and mark each part that held something.
    fn withhold(&self, key: &(String, String), call: &mut ToolCall) {
        if !self.inputs.contains(key)
            && let Some(input) = call.input.take()
        {
            if repeats_input(call, &input) {
                call.title = call.name.clone().unwrap_or_else(|| "Tool call".to_owned());
                call.withheld.push(Withheld::Title);
            }
            call.withheld.push(Withheld::Input);
        }
        if !self.outputs.contains(key) && call.output.take().is_some() {
            call.withheld.push(Withheld::Output);
        }
        if !self.diffs.contains(key) && !call.diffs.is_empty() {
            call.diffs.clear();
            call.withheld.push(Withheld::Diffs);
        }
    }
}

/// Whether the call's title gives away its input: agents title a shell call with its command. The
/// start of a long value counts, since titles are cut. What was written to be shown (a
/// `description`) and the paths the call's locations publish anyway do not.
fn repeats_input(call: &ToolCall, input: &str) -> bool {
    /// Shorter values (a flag, a small number) are in a title by chance.
    const SHORTEST: usize = 4;
    /// As much of a value as a title has to repeat.
    const START: usize = 40;
    fn repeats(value: &serde_json::Value, call: &ToolCall) -> bool {
        match value {
            serde_json::Value::String(text) => {
                let start: String = text.trim().chars().take(START).collect();
                start.chars().count() >= SHORTEST
                    && call.title.contains(&start)
                    && !call.locations.iter().any(|at| at.path == *text)
            }
            serde_json::Value::Array(items) => items.iter().any(|item| repeats(item, call)),
            serde_json::Value::Object(fields) => fields
                .iter()
                .any(|(name, value)| name != "description" && repeats(value, call)),
            _ => false,
        }
    }
    let input = serde_json::from_str(input).expect("capture records an input as JSON text");
    repeats(&input, call)
}

fn specs(values: &[String], flag: &str) -> Res<BTreeSet<(String, String)>> {
    let mut parsed = BTreeSet::new();
    for value in values {
        let (turn, tool) = value
            .split_once(':')
            .ok_or_else(|| eyre::eyre!("{flag} expects `<turn-id>:<tool-id>`, got `{value}`"))?;
        if turn.is_empty() || tool.is_empty() {
            eyre::bail!("{flag} expects `<turn-id>:<tool-id>`, got `{value}`");
        }
        parsed.insert((turn.to_owned(), tool.to_owned()));
    }
    Ok(parsed)
}

fn remap_text(value: &str, replacements: &[(String, String)]) -> String {
    let mut output = value.to_owned();
    for (private, public) in replacements {
        if !private.is_empty() && private != public {
            output = output.replace(private, public);
        }
    }
    output
}

fn map_path(path: &str, private_cwd: &Path, public_cwd: &str, what: &str) -> Res<String> {
    let candidate = Path::new(path);
    if candidate.is_relative() {
        return Ok(path.to_owned());
    }
    let relative = candidate.strip_prefix(private_cwd).map_err(|_| {
        eyre::eyre!(
            "{what} `{path}` is outside the session working directory; it is not shared automatically, so select another turn or use a public path"
        )
    })?;
    Ok(Path::new(public_cwd)
        .join(relative)
        .to_string_lossy()
        .into_owned())
}

fn git_patch(checkout: &Path, base: &str, tip: &str, max: usize) -> Res<String> {
    let mut child = Command::new("git")
        .arg("-C")
        .arg(checkout)
        .args([
            "diff",
            "--no-color",
            "--no-ext-diff",
            "--no-textconv",
            "-M",
            base,
            tip,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .wrap_err("running git diff for the selected commit")?;
    let mut stdout = child.stdout.take().expect("git diff's stdout is piped");
    let mut bytes = Vec::new();
    stdout
        .by_ref()
        .take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .wrap_err("reading git diff output")?;
    if bytes.len() > max {
        drop(child.kill());
        drop(child.wait());
        eyre::bail!("the commit patch is over {max} octets; publish a smaller selected change");
    }
    drop(stdout);
    let output = child.wait_with_output()?;
    if !output.status.success() {
        eyre::bail!(
            "computing the commit patch failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    String::from_utf8(bytes).map_err(|_| eyre::eyre!("the commit patch is not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_remapped_only_under_the_private_working_directory() {
        let private = Path::new("/home/private/work");
        assert_eq!(
            map_path("/home/private/work/src/lib.rs", private, "demo", "a path").unwrap(),
            "demo/src/lib.rs"
        );
        assert_eq!(
            map_path("src/lib.rs", private, "demo", "a path").unwrap(),
            "src/lib.rs"
        );
        assert!(map_path("/home/private/other/file", private, "demo", "a path").is_err());
    }

    #[test]
    fn selected_output_and_diff_specs_need_both_ids() {
        assert_eq!(
            specs(&["turn-1:tool-1".into()], "--output").unwrap(),
            BTreeSet::from([("turn-1".into(), "tool-1".into())])
        );
        assert!(specs(&["turn-1".into()], "--output").is_err());
        assert!(specs(&[":tool-1".into()], "--output").is_err());
    }

    fn recorded(call: serde_json::Value) -> TurnRecord {
        let turn = serde_json::json!({
            "seq": 3, "at": "2026-12-21T10:00:00Z", "parentTurn": "earlier",
            "messages": [], "toolCalls": [call],
        });
        TurnRecord {
            id: "t".into(),
            turn: serde_json::from_value(turn).unwrap(),
        }
    }

    fn keep(inputs: &[&str]) -> Keep {
        Keep {
            inputs: inputs
                .iter()
                .map(|tool| ("t".to_owned(), (*tool).to_owned()))
                .collect(),
            outputs: BTreeSet::new(),
            diffs: BTreeSet::new(),
        }
    }

    fn shell_call() -> serde_json::Value {
        serde_json::json!({
            "id": "c", "seq": 0, "title": "curl -H 'Authorization: secret' https://example.com/very/long",
            "name": "run_command", "kind": "execute", "status": "completed",
            "input": "{\"CommandLine\":\"curl -H 'Authorization: secret' https://example.com/very/long/path\"}",
            "output": "ok",
        })
    }

    #[test]
    fn an_unselected_part_is_withheld_only_where_there_was_one() {
        let mut call = recorded(shell_call()).turn.tool_calls.remove(0);
        keep(&[]).withhold(&("t".into(), "c".into()), &mut call);
        assert_eq!(
            serde_json::to_value(&call).unwrap(),
            serde_json::json!({
                "id": "c", "seq": 0, "title": "run_command", "name": "run_command",
                "kind": "execute", "status": "completed",
                "withheld": ["title", "input", "output"],
            }),
            "no diff was reported, so none is withheld, and the title does not repeat the command"
        );

        let mut call = recorded(shell_call()).turn.tool_calls.remove(0);
        keep(&["c"]).withhold(&("t".into(), "c".into()), &mut call);
        assert!(call.title.starts_with("curl") && call.input.is_some());
        assert_eq!(call.withheld, [Withheld::Output]);
    }

    #[test]
    fn a_title_written_for_people_survives_a_withheld_input() {
        for (title, input) in [
            (
                "Bash Run tests",
                r#"{"command":"cargo test","description":"Run tests"}"#,
            ),
            ("Read /work/a.rs", r#"{"file_path":"/work/a.rs"}"#),
            ("Step 5", r#"{"n":"5"}"#),
        ] {
            let call: ToolCall = serde_json::from_value(serde_json::json!({
                "id": "c", "seq": 0, "title": title, "kind": "other", "status": "completed",
                "locations": [{"path": "/work/a.rs"}],
            }))
            .unwrap();
            assert!(!repeats_input(&call, input), "{title}");
        }
    }

    #[test]
    fn a_published_turn_names_neither_its_private_id_nor_its_unselected_parent() {
        let mut record = recorded(shell_call());
        record.id = "01a29a96-611c".into();
        record.turn.messages = vec![
            serde_json::from_value(serde_json::json!({
                "id": "01a29a96-611c.4", "seq": 4, "at": "2026-12-21T10:00:01Z",
                "kind": "intent", "text": "Fix it in /work/repo.",
            }))
            .unwrap(),
        ];
        let public_ids = BTreeMap::from([(record.id.clone(), "turn-1".to_owned())]);
        let turns = build_turns(
            &[&record],
            &keep(&[]),
            &public_ids,
            &[("/work/repo".into(), "repository".into())],
            Path::new("/work/repo"),
            "repository",
        )
        .unwrap();
        let published = serde_json::to_string(&turns[0].1).unwrap();
        assert!(!published.contains("01a29a96"), "{published}");
        assert_eq!(turns[0].1.messages[0].id, "turn-1.4");
        assert_eq!(turns[0].1.messages[0].text, "Fix it in repository.");
        assert_eq!(turns[0].1.withheld, [Withheld::ParentTurn]);
        assert_eq!(turns[0].1.seq, 3, "a gap shows where turns are missing");
    }

    #[test]
    fn a_selection_that_would_publish_nothing_is_refused() {
        let mut call = shell_call();
        call.as_object_mut().unwrap().remove("input");
        let record = recorded(call);
        let refusal = |keep: Keep| keep.check_matched(&[&record]).unwrap_err().to_string();
        assert!(refusal(keep(&["c"])).contains("no recorded input"));
        assert!(refusal(keep(&["other"])).contains("no tool call"));
    }

    #[test]
    fn text_remapping_replaces_both_private_markers() {
        let replacements = [
            ("/home/private/work".into(), "demo".into()),
            ("secret-session".into(), "public-session".into()),
        ];
        assert_eq!(
            remap_text(
                "in /home/private/work/src for secret-session",
                &replacements
            ),
            "in demo/src for public-session"
        );
    }
}
