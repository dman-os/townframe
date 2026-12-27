//! A scripted hook sequence over a real git repository and a synthetic transcript.

use std::io::Write;

use intxt_core::capture::ChangeKind;
use intxt_core::capture::RecordedWorktree;
use serde_json::Value;
use serde_json::json;

use super::*;
use crate::hook::Hook;
use crate::testing::Repo;
use crate::testing::git_in;

const DOC: &str = "z11111111111111111111111111111111";

struct Env {
    repo: Repo,
    _claude: tempfile::TempDir,
    transcript: PathBuf,
    session_state: PathBuf,
}

impl Env {
    fn new() -> Self {
        let env = Self::unenabled();
        enable(&env.repo.root).unwrap();
        env
    }

    /// A repository capture was not enabled in.
    fn unenabled() -> Self {
        let repo = Repo::new();
        repo.write("a.txt", "one\n");
        repo.commit_all("first");
        let claude = tempfile::tempdir().unwrap();
        let transcript = claude.path().canonicalize().unwrap().join("proj/s1.jsonl");
        std::fs::create_dir_all(transcript.parent().unwrap()).unwrap();
        let session_state = claude.path().join("node/s1.json");
        Self {
            repo,
            _claude: claude,
            transcript,
            session_state,
        }
    }

    fn hook(&self, event: &str, extra: Value) -> Hook {
        let mut input = json!({
            "session_id": "s1",
            "transcript_path": self.transcript,
            "cwd": self.repo.root,
            "hook_event_name": event
        });
        input
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        Hook::parse(input.to_string().as_bytes()).unwrap()
    }

    fn tool_hook(&self, event: &str, tool: &str, id: &str, input: Value) -> Hook {
        self.hook(
            event,
            json!({"tool_name": tool, "tool_use_id": id, "tool_input": input}),
        )
    }

    fn append(&self, path: &Path, records: &[Value]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut file = File::options()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        for record in records {
            writeln!(file, "{record}").unwrap();
        }
    }

    fn state_bytes(&self) -> Vec<Option<Vec<u8>>> {
        let git_dir = self.repo.root.join(".git/intxt/state.json");
        vec![
            std::fs::read(&self.session_state).ok(),
            std::fs::read(git_dir).ok(),
        ]
    }
}

fn user(uuid: &str, parent: Option<&str>, text: &str) -> Value {
    json!({"type": "user", "uuid": uuid, "parentUuid": parent, "timestamp": "2026-11-10T10:00:00Z",
           "cwd": "/work/repo", "sessionId": "s1", "message": {"role": "user", "content": text}})
}

fn tool_use(uuid: &str, parent: &str, id: &str, name: &str, input: Value) -> Value {
    json!({"type": "assistant", "uuid": uuid, "parentUuid": parent, "timestamp": "2026-11-10T10:00:01Z",
           "cwd": "/work/repo", "sessionId": "s1",
           "message": {"id": format!("m-{id}"), "content": [{"type": "tool_use", "id": id, "name": name, "input": input}]}})
}

fn tool_result(uuid: &str, parent: &str, id: &str, text: &str, result: Value) -> Value {
    json!({"type": "user", "uuid": uuid, "parentUuid": parent, "timestamp": "2026-11-10T10:00:02Z",
           "cwd": "/work/repo", "sessionId": "s1", "toolUseResult": result,
           "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": id, "content": text}]}})
}

/// The batch with its wall-clock times fixed, to compare two preparations of one state.
fn normalized(batch: &Batch) -> Batch {
    let mut batch = batch.clone();
    for worktree in &mut batch.worktrees {
        for op in &mut worktree.ops {
            op.at = Timestamp::UNIX_EPOCH;
        }
    }
    batch
}

fn recorded_for(prepared: &Prepared, next_seq: u64) -> RecordedIds {
    RecordedIds {
        session: Some(DOC.to_owned()),
        subagents: BTreeMap::new(),
        worktrees: prepared
            .batch
            .worktrees
            .iter()
            .map(|worktree| {
                (
                    worktree.identity.root.clone(),
                    RecordedWorktree {
                        docs: WorktreeDocs {
                            worktree: Some(format!("w-{}", worktree.identity.worktree_id)),
                            clone: Some("c".into()),
                            repo: Some("r".into()),
                            extra: Default::default(),
                        },
                        next_seq,
                        extra: Default::default(),
                    },
                )
            })
            .collect(),
        extra: Default::default(),
    }
}

#[test]
fn foreign_post_commit_survives_enable_and_disable() {
    let env = Env::unenabled();
    let hooks = env.repo.root.join(".git/hooks");
    let hook = hooks.join("post-commit");
    let foreign = "#!/bin/sh\necho foreign\n";
    std::fs::create_dir_all(&hooks).unwrap();
    std::fs::write(&hook, foreign).unwrap();
    enable(&env.repo.root).unwrap();
    assert_eq!(std::fs::read_to_string(&hook).unwrap(), foreign);
    assert!(hooks.join("post-rewrite").is_file());
    assert!(disable(&env.repo.root).unwrap());
    assert_eq!(std::fs::read_to_string(&hook).unwrap(), foreign);
    assert!(!hooks.join("post-rewrite").exists());

    std::fs::remove_file(&hook).unwrap();
    enable(&env.repo.root).unwrap();
    assert!(
        hook.is_file(),
        "capture now owns the vacant post-commit hook"
    );
    assert!(disable(&env.repo.root).unwrap());
    assert!(!hook.exists());
}

#[test]
fn enabling_an_existing_unobserved_worktree_takes_a_baseline() {
    let env = Env::new();
    // The old enable path wrote consent but left the comparison cursor unset until a hook ran.
    save(
        &env.repo.root.join(".git/intxt/state.json"),
        &WorktreeHost::default(),
    )
    .unwrap();
    let worktree = enable(&env.repo.root).unwrap();
    env.repo.write("a.txt", "two\n");
    env.repo.commit_all("record me after upgrade");
    let prepared = prepare_import(&worktree, &[]).unwrap();
    let ops = &prepared.batch.worktrees[0].ops;
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, intxt_core::work::OpKind::Commit);
}

#[test]
fn first_commit_after_enable_is_not_the_baseline() {
    let env = Env::unenabled();
    let before = env.repo.git(&["rev-parse", "HEAD"]);
    let worktree = enable(&env.repo.root).unwrap();
    env.repo.write("a.txt", "two\n");
    let after = env.repo.commit_all("record me");
    enable(&env.repo.root).unwrap(); // Repeated consent must not skip pending work.
    let prepared = prepare_import(&worktree, &[]).unwrap();
    let ops = &prepared.batch.worktrees[0].ops;
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, intxt_core::work::OpKind::Commit);
    let observed = ops[0].git.as_ref().unwrap();
    assert_eq!(observed.from.as_deref(), Some(before.as_str()));
    assert_eq!(observed.to.as_deref(), Some(after.as_str()));
}

#[test]
fn a_bash_call_that_edits_a_file_becomes_a_caused_op_and_nothing_persists_without_commit() {
    let env = Env::new();
    env.append(
        &env.transcript,
        &[
            user("u1", None, "sed it"),
            tool_use(
                "a1",
                "u1",
                "t1",
                "Bash",
                json!({"command": "sed -i s/one/two/ a.txt"}),
            ),
        ],
    );

    // SessionStart records the session and the baseline of the worktree.
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    assert_eq!(start.batch.session.session_id, "s1");
    assert_eq!(start.batch.session.doc, None);
    assert_eq!(
        start
            .batch
            .session
            .imported
            .session
            .as_ref()
            .unwrap()
            .session_id,
        "s1"
    );
    assert_eq!(
        start
            .batch
            .session
            .imported
            .turns
            .keys()
            .collect::<Vec<_>>(),
        ["u1"]
    );
    assert_eq!(start.batch.worktrees.len(), 1);
    let worktree = &start.batch.worktrees[0];
    assert_eq!(worktree.docs, WorktreeDocs::default());
    assert_eq!(worktree.next_seq, 0);
    assert!(worktree.ops.is_empty());
    assert_eq!(worktree.commits.len(), 1);
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    // PreToolUse only stores the snapshot: nothing to record.
    let pre = prepare(
        &env.hook(
            "PreToolUse",
            json!({"tool_name": "Bash", "tool_use_id": "t1", "tool_input": {"command": "sed"}}),
        ),
        &env.session_state,
    )
    .unwrap();
    assert!(pre.batch.is_empty());
    assert_eq!(pre.batch.session.doc.as_deref(), Some(DOC));
    pre.commit(RecordedIds::default()).unwrap();

    env.repo.write("a.txt", "two\n");

    // PostToolUse: the change is one edit op caused by the call.
    let post_hook = env.tool_hook("PostToolUse", "Bash", "t1", json!({"command": "sed"}));
    let before = env.state_bytes();
    let first = prepare(&post_hook, &env.session_state).unwrap();
    let worktree = &first.batch.worktrees[0];
    assert_eq!(
        worktree
            .docs
            .worktree
            .as_deref()
            .map(|w| w.starts_with("w-")),
        Some(true)
    );
    assert_eq!(worktree.ops.len(), 1);
    let op = &worktree.ops[0];
    assert_eq!(op.kind, OpKind::Edit);
    assert_eq!(
        op.cause,
        Some(Cause {
            agent_id: None,
            turn: Some("u1".into()),
            tool_use_id: "t1".into(),
            extra: Default::default(),
        })
    );
    assert_eq!(op.changes.len(), 1);
    assert_eq!(op.changes[0].path, "a.txt");
    assert_eq!(op.changes[0].kind, ChangeKind::Modified);
    let first_batch = normalized(&first.batch);

    // Dropped, not committed: nothing persisted, locks released, and the same hook prepares the
    // same batch again.
    drop(first);
    assert_eq!(env.state_bytes(), before);
    let second = prepare(&post_hook, &env.session_state).unwrap();
    assert_eq!(normalized(&second.batch), first_batch);
    let recorded = recorded_for(&second, 1);
    second.commit(recorded).unwrap();
    assert_ne!(env.state_bytes(), before);

    // Stop: nothing new anywhere.
    let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert!(stop.batch.is_empty(), "{:?}", stop.batch);
    stop.commit(RecordedIds::default()).unwrap();

    // A change outside any tool call is an op without a cause, numbered after the last.
    env.repo.write("a.txt", "three\n");
    let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    let worktree = &stop.batch.worktrees[0];
    assert_eq!(worktree.next_seq, 1);
    assert_eq!(worktree.ops.len(), 1);
    assert_eq!(worktree.ops[0].cause, None);
}

#[test]
fn changes_between_the_last_look_and_a_tool_call_are_not_the_tools() {
    let env = Env::new();
    env.append(
        &env.transcript,
        &[
            user("u1", None, "go"),
            tool_use("a1", "u1", "t1", "Bash", json!({"command": "x"})),
        ],
    );
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    env.repo.write("operator.txt", "typed by hand\n");
    let pre = prepare(
        &env.tool_hook("PreToolUse", "Bash", "t1", json!({})),
        &env.session_state,
    )
    .unwrap();
    pre.commit(RecordedIds::default()).unwrap();
    env.repo.write("tool.txt", "made by the call\n");
    let post = prepare(
        &env.tool_hook("PostToolUse", "Bash", "t1", json!({})),
        &env.session_state,
    )
    .unwrap();
    let ops = &post.batch.worktrees[0].ops;
    assert_eq!(ops.len(), 2);
    assert_eq!(
        (ops[0].cause.is_none(), ops[0].changes[0].path.as_str()),
        (true, "operator.txt")
    );
    assert_eq!(
        (ops[1].cause.is_some(), ops[1].changes[0].path.as_str()),
        (true, "tool.txt")
    );
}

/// Drive the hook sequence `steps` ("pre"/"post" of a call id, or a file write) over an
/// [`Env`] whose transcript shows tool calls `t1` and `t2`, and return what every op changed, as
/// `(cause call, path, content)` in log order.
fn overlapping_windows_log(
    env: &Env,
    steps: &[(&str, &str, &str)],
) -> Vec<(Option<String>, String, Option<String>)> {
    env.append(
        &env.transcript,
        &[
            user("u1", None, "go"),
            tool_use("a1", "u1", "t1", "Bash", json!({"command": "x"})),
            tool_use("a2", "a1", "t2", "Bash", json!({"command": "y"})),
        ],
    );
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let mut log = Vec::new();
    let mut next_seq = 0;
    for (step, id, content) in steps {
        match *step {
            "write" => env.repo.write(id, content),
            event => {
                let prepared = prepare(
                    &env.tool_hook(event, "Bash", id, json!({})),
                    &env.session_state,
                )
                .unwrap();
                for worktree in &prepared.batch.worktrees {
                    next_seq += worktree.ops.len() as u64;
                    for op in &worktree.ops {
                        for change in &op.changes {
                            log.push((
                                op.cause.as_ref().map(|cause| cause.tool_use_id.clone()),
                                change.path.clone(),
                                change
                                    .blob
                                    .as_deref()
                                    .map(|blob| env.repo.git(&["cat-file", "blob", blob])),
                            ));
                        }
                    }
                }
                let recorded = recorded_for(&prepared, next_seq);
                prepared.commit(recorded).unwrap();
            }
        }
    }
    log
}

#[test]
fn overlapping_windows_keep_the_op_log_linear() {
    // t0 A opens, t1 B opens, a.txt 0 -> 1 while both are open, t2 A closes, b.txt added,
    // t3 B closes. B's close must not revert a.txt to its content at B's opening and replay it.
    let env = Env::new();
    let log = overlapping_windows_log(
        &env,
        &[
            ("write", "a.txt", "0\n"),
            ("PreToolUse", "t1", ""),
            ("PreToolUse", "t2", ""),
            ("write", "a.txt", "1\n"),
            ("PostToolUse", "t1", ""),
            ("write", "b.txt", "2\n"),
            ("PostToolUse", "t2", ""),
        ],
    );
    let text = |content: &str| Some(content.trim_end().to_owned());
    assert_eq!(
        log,
        [
            // Before any window opened: nobody's.
            (None, "a.txt".to_owned(), text("0")),
            // Both windows were open across the edit: no cause until `causes` is decided.
            (None, "a.txt".to_owned(), text("1")),
            // Only B was open when b.txt appeared.
            (Some("t2".to_owned()), "b.txt".to_owned(), text("2")),
        ]
    );
}

#[test]
fn a_segment_with_one_other_call_open_is_that_calls() {
    // A opens, x appears (A alone), B opens, y appears (both), B closes: x is A's although B's
    // close observed it. After B's close A is alone again: z is A's at A's close.
    let env = Env::new();
    let log = overlapping_windows_log(
        &env,
        &[
            ("PreToolUse", "t1", ""),
            ("write", "x.txt", "x\n"),
            ("PreToolUse", "t2", ""),
            ("write", "y.txt", "y\n"),
            ("PostToolUse", "t2", ""),
            ("write", "z.txt", "z\n"),
            ("PostToolUse", "t1", ""),
        ],
    );
    let text = |content: &str| Some(content.to_owned());
    assert_eq!(
        log,
        [
            (Some("t1".to_owned()), "x.txt".to_owned(), text("x")),
            (None, "y.txt".to_owned(), text("y")),
            (Some("t1".to_owned()), "z.txt".to_owned(), text("z")),
        ]
    );
}

#[test]
fn sequential_windows_and_edits_before_a_window_keep_their_causes() {
    let env = Env::new();
    let log = overlapping_windows_log(
        &env,
        &[
            ("write", "operator.txt", "by hand\n"),
            ("PreToolUse", "t1", ""),
            ("write", "one.txt", "1\n"),
            ("PostToolUse", "t1", ""),
            ("PreToolUse", "t2", ""),
            ("write", "two.txt", "2\n"),
            ("PostToolUse", "t2", ""),
        ],
    );
    let text = |content: &str| Some(content.to_owned());
    assert_eq!(
        log,
        [
            (None, "operator.txt".to_owned(), text("by hand")),
            (Some("t1".to_owned()), "one.txt".to_owned(), text("1")),
            (Some("t2".to_owned()), "two.txt".to_owned(), text("2")),
        ]
    );
}

#[test]
fn a_session_that_touches_two_worktrees_observes_both() {
    let env = Env::new();
    let linked_root = env.repo.root.parent().unwrap().join("linked");
    env.repo.git(&[
        "worktree",
        "add",
        "-q",
        "-b",
        "other",
        linked_root.to_str().unwrap(),
    ]);
    // A session observes a second worktree only once that worktree is enabled too.
    enable(&linked_root).unwrap();
    env.append(
        &env.transcript,
        &[
            user("u1", None, "go"),
            tool_use("a1", "u1", "t1", "Edit", json!({})),
        ],
    );

    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    assert_eq!(start.batch.worktrees.len(), 1);
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    // The tool's path is in the other worktree: it joins the session.
    let input = json!({"file_path": linked_root.join("a.txt")});
    let pre = prepare(
        &env.tool_hook("PreToolUse", "Edit", "t1", input.clone()),
        &env.session_state,
    )
    .unwrap();
    pre.commit(RecordedIds::default()).unwrap();
    std::fs::write(linked_root.join("a.txt"), "edited in the linked worktree\n").unwrap();
    let post = prepare(
        &env.tool_hook("PostToolUse", "Edit", "t1", input),
        &env.session_state,
    )
    .unwrap();
    assert_eq!(post.batch.worktrees.len(), 1);
    let linked = &post.batch.worktrees[0];
    assert_eq!(Path::new(&linked.identity.root), linked_root);
    assert_eq!(linked.ops.len(), 1);
    assert_eq!(linked.ops[0].changes[0].path, "a.txt");
    assert!(linked.ops[0].cause.is_some());
    let recorded = recorded_for(&post, 1);
    post.commit(recorded).unwrap();

    // The session remembers it: a later hook in the main worktree still sees the linked one.
    git_in(&linked_root, &["checkout", "-q", "--", "a.txt"]);
    std::fs::write(linked_root.join("b.txt"), "b\n").unwrap();
    let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    let roots: Vec<&Path> = stop
        .batch
        .worktrees
        .iter()
        .map(|w| Path::new(&w.identity.root))
        .collect();
    assert_eq!(roots, [linked_root.as_path()]);
    assert_eq!(stop.batch.worktrees[0].next_seq, 1);
}

#[test]
fn a_prepared_hook_holds_the_locks_until_it_is_dropped() {
    let env = Env::new();
    env.append(&env.transcript, &[user("u1", None, "go")]);
    let try_lock = |path: &Path| {
        File::options()
            .create(true)
            .append(true)
            .open(path)
            .unwrap()
            .try_lock()
    };
    let worktree_lock = env.repo.root.join(".git/intxt/lock");
    let mut session_lock = env.session_state.as_os_str().to_owned();
    session_lock.push(".lock");
    let session_lock = PathBuf::from(session_lock);

    let prepared = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert!(matches!(
        try_lock(&worktree_lock),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    assert!(matches!(
        try_lock(&session_lock),
        Err(std::fs::TryLockError::WouldBlock)
    ));
    drop(prepared);
    assert!(try_lock(&worktree_lock).is_ok());
    assert!(try_lock(&session_lock).is_ok());

    // And a commit releases them too.
    let prepared = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&prepared, 0);
    prepared.commit(recorded).unwrap();
    assert!(try_lock(&worktree_lock).is_ok());
    assert!(try_lock(&session_lock).is_ok());
}

#[test]
fn a_subagent_transcript_is_imported_once_the_session_has_its_document() {
    let env = Env::new();
    env.append(
        &env.transcript,
        &[
            user("u1", None, "explore"),
            tool_use("a1", "u1", "t1", "Agent", json!({"description": "look"})),
        ],
    );
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    // The call returns, naming the agent; its transcript sits beside the session's.
    env.append(
        &env.transcript,
        &[tool_result(
            "r1",
            "a1",
            "t1",
            "found",
            json!({"status": "completed", "agentId": "ab12"}),
        )],
    );
    let sub = |uuid: &str, parent: Option<&str>, message: Value, kind: &str| {
        json!({"type": kind, "uuid": uuid, "parentUuid": parent, "timestamp": "2026-11-10T10:00:03Z",
               "cwd": "/work/repo", "sessionId": "s1", "agentId": "ab12", "isSidechain": true, "message": message})
    };
    let sub_path = env
        .transcript
        .with_extension("")
        .join("subagents/agent-ab12.jsonl");
    env.append(
        &sub_path,
        &[
            sub(
                "s1",
                None,
                json!({"role": "user", "content": "look around"}),
                "user",
            ),
            sub(
                "s2",
                Some("s1"),
                json!({"id": "sm1", "content": [{"type": "text", "text": "done"}]}),
                "assistant",
            ),
        ],
    );
    let prepared = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert_eq!(prepared.batch.session.subagents.len(), 1);
    let agent = &prepared.batch.session.subagents[0];
    assert_eq!(agent.agent_id, "ab12");
    assert_eq!(agent.doc, None);
    let session = agent.imported.session.as_ref().unwrap();
    assert_eq!(session.session_id, "agent-ab12");
    assert_eq!(
        serde_json::to_value(&session.parent).unwrap(),
        json!(format!(
            "dtxt:datum:{DOC}/org.example.intxt.work.agentSession/main"
        ))
    );
    assert_eq!(agent.imported.turns.len(), 1);
    let mut recorded = RecordedIds::default();
    recorded.subagents.insert("ab12".into(), "zsub".into());
    prepared.commit(recorded).unwrap();

    let next = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert_eq!(next.batch.session.subagents[0].doc.as_deref(), Some("zsub"));
    assert!(next.batch.session.subagents[0].imported.turns.is_empty());
}

/// A session whose `t9` call edited `late.txt` before the transcript showed it: the call's post
/// hook is committed, recording op 0 without a cause.
fn session_with_an_uncaused_op() -> Env {
    let env = Env::new();
    env.append(&env.transcript, &[user("u1", None, "go")]);
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let pre = prepare(
        &env.tool_hook("PreToolUse", "Bash", "t9", json!({})),
        &env.session_state,
    )
    .unwrap();
    pre.commit(RecordedIds::default()).unwrap();
    env.repo.write("late.txt", "x\n");

    // The transcript has no `t9` yet.
    let post = prepare(
        &env.tool_hook("PostToolUse", "Bash", "t9", json!({})),
        &env.session_state,
    )
    .unwrap();
    assert_eq!(post.batch.uncaused_tool_calls, 0);
    assert!(post.batch.worktrees[0].cause_backfills.is_empty());
    assert_eq!(post.batch.worktrees[0].ops.len(), 1);
    assert_eq!(post.batch.worktrees[0].ops[0].cause, None);
    assert_eq!(post.batch.worktrees[0].ops[0].changes[0].path, "late.txt");
    let recorded = recorded_for(&post, 1);
    post.commit(recorded).unwrap();
    env
}

#[test]
fn a_later_hook_backfills_the_cause_of_an_op_recorded_before_the_transcript_showed_its_call() {
    let env = session_with_an_uncaused_op();
    env.append(
        &env.transcript,
        &[tool_use("a1", "u1", "t9", "Bash", json!({"command": "x"}))],
    );

    let later = prepare(&env.hook("UserPromptSubmit", json!({})), &env.session_state).unwrap();
    assert_eq!(later.batch.uncaused_tool_calls, 0);
    let [worktree] = &later.batch.worktrees[..] else {
        panic!("the worktree owed a cause is batched");
    };
    assert!(worktree.ops.is_empty());
    let [backfill] = &worktree.cause_backfills[..] else {
        panic!("the one withheld cause is backfilled");
    };
    assert_eq!(backfill.seq, 0);
    assert_eq!(backfill.cause.tool_use_id, "t9");
    let turn = backfill.cause.turn.as_ref().expect("the turn is known now");
    assert!(
        later.batch.session.imported.turns[turn]
            .tool_calls
            .iter()
            .any(|call| call.id == "t9")
    );
    let recorded = recorded_for(&later, 1);
    later.commit(recorded).unwrap();

    // Backfilled once: the session ends with nothing owed and nothing counted.
    let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert_eq!(stop.batch.uncaused_tool_calls, 0);
    assert!(
        stop.batch
            .worktrees
            .iter()
            .all(|worktree| worktree.cause_backfills.is_empty())
    );
}

#[test]
fn a_call_the_transcript_never_shows_stays_uncaused_and_is_counted_once_when_the_session_ends() {
    let env = session_with_an_uncaused_op();
    for event in ["UserPromptSubmit", "SubagentStop"] {
        let hook = prepare(&env.hook(event, json!({})), &env.session_state).unwrap();
        assert_eq!(hook.batch.uncaused_tool_calls, 0, "{event}");
        assert!(
            hook.batch
                .worktrees
                .iter()
                .all(|worktree| worktree.cause_backfills.is_empty()),
            "{event}"
        );
        let recorded = recorded_for(&hook, 1);
        hook.commit(recorded).unwrap();
    }
    let end = prepare(&env.hook("SessionEnd", json!({})), &env.session_state).unwrap();
    assert_eq!(end.batch.uncaused_tool_calls, 1);
    end.commit(RecordedIds::default()).unwrap();

    let after = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert_eq!(after.batch.uncaused_tool_calls, 0);
}

#[test]
fn stop_and_session_end_drop_pre_snapshots_of_calls_that_never_reported() {
    let env = Env::new();
    env.append(&env.transcript, &[user("u1", None, "go")]);
    let pending = |env: &Env| -> usize {
        let state: Value = serde_json::from_slice(
            &std::fs::read(env.repo.root.join(".git/intxt/state.json")).unwrap(),
        )
        .unwrap();
        state["pre"].as_object().unwrap().len()
    };
    for event in ["Stop", "SessionEnd"] {
        let pre = prepare(
            &env.tool_hook("PreToolUse", "Bash", "lost", json!({})),
            &env.session_state,
        )
        .unwrap();
        pre.commit(RecordedIds::default()).unwrap();
        assert_eq!(pending(&env), 1);
        let end = prepare(&env.hook(event, json!({})), &env.session_state).unwrap();
        let recorded = recorded_for(&end, 0);
        end.commit(recorded).unwrap();
        assert_eq!(pending(&env), 0, "{event}");
    }
}

fn acp_session(session_id: &str) -> SessionBatch {
    SessionBatch {
        session_id: session_id.to_owned(),
        doc: None,
        imported: Default::default(),
        subagents: Vec::new(),
        extra: Default::default(),
    }
}

#[test]
fn an_acp_window_observes_the_cwd_worktree_and_resumes_from_its_state() {
    let env = Env::new();
    let none = BTreeSet::new();
    // The start of a session: first sight of the worktree, with what already differs.
    let start = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &none,
        &Window::Boundary,
    )
    .unwrap();
    assert!(start.batch.worktrees.is_empty() || start.batch.worktrees[0].ops.is_empty());
    let roots: BTreeSet<PathBuf> = start.worktree_roots().map(Path::to_owned).collect();
    assert_eq!(roots, BTreeSet::from([env.repo.root.clone()]));
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    // A turn's edits: one op without a cause, with its sequence continuing the stored one.
    env.repo.write("a.txt", "two\n");
    let turn = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &roots,
        &Window::Boundary,
    )
    .unwrap();
    let [worktree] = &turn.batch.worktrees[..] else {
        panic!("the edited worktree is batched");
    };
    assert_eq!(worktree.ops.len(), 1);
    assert_eq!(worktree.ops[0].cause, None);
    assert_eq!(worktree.ops[0].changes[0].path, "a.txt");
    assert_eq!(turn.batch.uncaused_tool_calls, 0);
    let recorded = recorded_for(&turn, 1);
    turn.commit(recorded).unwrap();

    // Nothing more happened: nothing to record.
    let idle = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &roots,
        &Window::Boundary,
    )
    .unwrap();
    assert!(idle.batch.worktrees.is_empty());
}

#[test]
fn acp_tool_call_windows_give_one_caused_op_each_and_the_rest_goes_to_the_turn_end() {
    use crate::acp::ToolWindow;
    let env = Env::new();
    let none = BTreeSet::new();
    let start = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &none,
        &Window::Boundary,
    )
    .unwrap();
    let roots: BTreeSet<PathBuf> = start.worktree_roots().map(Path::to_owned).collect();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();

    let tool = |id: &str| ToolWindow {
        cause: Cause {
            agent_id: None,
            turn: Some("turn-1".to_owned()),
            tool_use_id: id.to_owned(),
            extra: Default::default(),
        },
        paths: Vec::new(),
    };
    let mut next_seq = 0;
    let mut window = |env: &Env, id: &str, file: &str, content: &str| -> Batch {
        let open = prepare_acp(
            acp_session("acp1"),
            env.session_state.parent().unwrap(),
            &env.repo.root,
            &roots,
            &Window::Open(tool(id)),
        )
        .unwrap();
        assert!(open.batch.is_empty(), "opening a window records nothing");
        open.commit(RecordedIds::default()).unwrap();
        env.repo.write(file, content);
        let close = prepare_acp(
            acp_session("acp1"),
            env.session_state.parent().unwrap(),
            &env.repo.root,
            &roots,
            &Window::Close(tool(id)),
        )
        .unwrap();
        let batch = close.batch.clone();
        next_seq += batch.worktrees[0].ops.len() as u64;
        let recorded = recorded_for(&close, next_seq);
        close.commit(recorded).unwrap();
        batch
    };
    let first = window(&env, "call_1", "one.txt", "first\n");
    let second = window(&env, "call_2", "two.txt", "second\n");
    for (batch, id, path, content) in [
        (&first, "call_1", "one.txt", "first\n"),
        (&second, "call_2", "two.txt", "second\n"),
    ] {
        let [worktree] = &batch.worktrees[..] else {
            panic!("one worktree");
        };
        let [op] = &worktree.ops[..] else {
            panic!("one op per window");
        };
        let cause = op.cause.as_ref().expect("the call caused the op");
        assert_eq!(
            (cause.tool_use_id.as_str(), cause.turn.as_deref()),
            (id, Some("turn-1"))
        );
        let [change] = &op.changes[..] else {
            panic!("only this call's file changed: {:?}", op.changes);
        };
        assert_eq!(change.path, path);
        let blob = change.blob.as_deref().unwrap();
        assert_eq!(
            env.repo.git(&["cat-file", "blob", blob]),
            content.trim_end()
        );
        assert_eq!(batch.uncaused_tool_calls, 0);
    }
    assert_eq!(
        second.worktrees[0].next_seq, 1,
        "sequence continues across windows"
    );

    // Outside any window: the turn-end observation records it, without a cause.
    env.repo.write("between.txt", "x\n");
    let end = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &roots,
        &Window::Boundary,
    )
    .unwrap();
    let [op] = &end.batch.worktrees[0].ops[..] else {
        panic!("one op");
    };
    assert_eq!(op.cause, None);
    assert_eq!(
        op.changes
            .iter()
            .map(|c| c.path.as_str())
            .collect::<Vec<_>>(),
        ["between.txt"]
    );
}

#[test]
fn acp_sessions_reusing_a_tool_call_id_keep_their_own_pre_snapshots() {
    use crate::acp::ToolWindow;
    let env = Env::new();
    let roots = BTreeSet::new();
    let window = |id: &str| ToolWindow {
        cause: Cause {
            agent_id: None,
            turn: Some("t".to_owned()),
            tool_use_id: id.to_owned(),
            extra: Default::default(),
        },
        paths: Vec::new(),
    };
    let pending = || -> usize {
        let state: Value = serde_json::from_slice(
            &std::fs::read(env.repo.root.join(".git/intxt/state.json")).unwrap(),
        )
        .unwrap();
        state["pre"].as_object().unwrap().len()
    };
    for session in ["acp1", "acp2"] {
        let open = prepare_acp(
            acp_session(session),
            env.session_state.parent().unwrap(),
            &env.repo.root,
            &roots,
            &Window::Open(window("call")),
        )
        .unwrap();
        open.commit(RecordedIds::default()).unwrap();
    }
    assert_eq!(pending(), 2, "one pre-snapshot per session, same call id");
    let close = prepare_acp(
        acp_session("acp1"),
        env.session_state.parent().unwrap(),
        &env.repo.root,
        &roots,
        &Window::Close(window("call")),
    )
    .unwrap();
    let recorded = recorded_for(&close, 0);
    close.commit(recorded).unwrap();
    assert_eq!(
        pending(),
        1,
        "closing one session's call leaves the other's"
    );
}

/// The blob ids every op of `batch` names.
fn blobs_of(batch: &Batch) -> BTreeSet<String> {
    batch
        .worktrees
        .iter()
        .flat_map(|worktree| &worktree.ops)
        .flat_map(|op| &op.changes)
        .filter_map(|change| change.blob.clone())
        .collect()
}

#[test]
fn recorded_blobs_stay_reachable_from_the_keep_ref_and_survive_gc() {
    let env = Env::new();
    env.append(&env.transcript, &[user("u1", None, "edit")]);
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let worktree_id = start.batch.worktrees[0].identity.worktree_id.clone();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let keep_ref = format!("refs/intxt/keep/{worktree_id}");
    // Nothing observed, so no objects were written and there is no keep ref.
    assert_eq!(env.repo.git(&["for-each-ref", "refs/intxt"]), "");

    // Two observations that each write objects: the second keep commit chains on the first.
    let mut recorded_blobs = BTreeSet::new();
    let mut next_seq = 0;
    for content in ["two\n", "three\nwith an untracked sibling\n"] {
        env.repo.write("a.txt", content);
        env.repo.write(
            &format!("untracked-{next_seq}.txt"),
            format!("sibling of {content}"),
        );
        let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
        let blobs = blobs_of(&stop.batch);
        assert_eq!(blobs.len(), 2, "{blobs:?}");
        recorded_blobs.extend(blobs);
        next_seq += stop.batch.worktrees[0].ops.len() as u64;
        let recorded = recorded_for(&stop, next_seq);
        stop.commit(recorded).unwrap();
    }
    assert_eq!(recorded_blobs.len(), 4);
    assert_eq!(
        env.repo.git(&["rev-list", "--count", &keep_ref]),
        "2",
        "one keep commit per observation that wrote objects"
    );
    let reachable = env.repo.git(&["rev-list", "--objects", &keep_ref]);
    for blob in &recorded_blobs {
        assert!(
            reachable.contains(blob.as_str()),
            "{blob} is not under {keep_ref}"
        );
    }

    // Unreachable loose objects are what gc prunes; these are reachable from the keep ref.
    env.repo.git(&["gc", "--prune=now", "--quiet"]);
    for blob in &recorded_blobs {
        env.repo.git(&["cat-file", "-e", blob]);
    }
}

/// The intxt a worktree is on lives in its local state beside capture's, and an observation that
/// rewrites that state keeps it.
#[test]
fn the_intxt_a_worktree_is_on_survives_observations_until_changed() {
    let env = Env::new();
    let worktree = enabled(&env.repo.root).unwrap().unwrap();
    assert_eq!(recorded_worktree(&worktree).unwrap().intxt, None);
    put_on_intxt(&worktree, Some(DOC.to_owned())).unwrap();

    env.append(&env.transcript, &[user("u1", None, "hi")]);
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    assert_eq!(
        recorded_worktree(&worktree).unwrap().intxt.as_deref(),
        Some(DOC)
    );

    put_on_intxt(&worktree, None).unwrap();
    assert_eq!(recorded_worktree(&worktree).unwrap().intxt, None);
}

/// An invocation in a worktree nobody enabled reads the session and writes nothing into the
/// clone: no ids, no state directory, no hook, and no worktree in the batch to record.
#[test]
fn an_invocation_leaves_a_worktree_nobody_enabled_alone() {
    let env = Env::unenabled();
    env.append(&env.transcript, &[user("u1", None, "hi")]);
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    assert!(start.batch.worktrees.is_empty());
    start.commit(RecordedIds::default()).unwrap();

    let git_dir = env.repo.root.join(".git");
    assert!(!git_dir.join("intxt").exists(), "no state directory");
    assert!(!git_dir.join("intxt-id").exists(), "no clone id");
    assert!(
        !git_dir.join("intxt-worktree-id").exists(),
        "no worktree id"
    );
    assert!(!git_dir.join("hooks/post-rewrite").exists(), "no hook");
    assert!(enabled(&env.repo.root).unwrap().is_none());
}

/// Enabling is the only thing that writes into a clone: it gives the worktree its ids, its state
/// directory and capture's `post-rewrite` hook, and remembers what it found at the hook.
#[test]
fn enabling_installs_the_post_rewrite_hook_and_remembers_it() {
    let env = Env::unenabled();
    let hook = env.repo.root.join(".git/hooks/post-rewrite");
    assert!(!hook.exists());
    let worktree = enable(&env.repo.root).unwrap();
    assert_eq!(worktree.root(), env.repo.root);
    assert!(hook.exists());
    assert_eq!(
        recorded_worktree(&worktree).unwrap().git_hooks,
        Some(HookState::Installed)
    );

    // Enabling again changes nothing.
    let installed = std::fs::metadata(&hook).unwrap().modified().unwrap();
    assert_eq!(enable(&env.repo.root).unwrap(), worktree);
    assert_eq!(
        std::fs::metadata(&hook).unwrap().modified().unwrap(),
        installed
    );
}

#[test]
fn a_foreign_post_rewrite_hook_is_left_alone_and_remembered() {
    let env = Env::unenabled();
    let hook = env.repo.root.join(".git/hooks/post-rewrite");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(&hook, "#!/bin/sh\necho theirs\n").unwrap();
    let worktree = enable(&env.repo.root).unwrap();
    assert_eq!(
        std::fs::read_to_string(&hook).unwrap(),
        "#!/bin/sh\necho theirs\n"
    );
    assert_eq!(
        recorded_worktree(&worktree).unwrap().git_hooks,
        Some(HookState::Foreign)
    );
}

#[test]
fn enabling_again_replaces_the_remembered_state() {
    let env = Env::unenabled();
    let hook = env.repo.root.join(".git/hooks/post-rewrite");
    std::fs::create_dir_all(hook.parent().unwrap()).unwrap();
    std::fs::write(&hook, "#!/bin/sh\necho theirs\n").unwrap();
    let worktree = enable(&env.repo.root).unwrap();
    assert_eq!(
        recorded_worktree(&worktree).unwrap().git_hooks,
        Some(HookState::Foreign)
    );
    std::fs::remove_file(&hook).unwrap();
    let worktree = enable(&env.repo.root).unwrap();
    assert_eq!(
        recorded_worktree(&worktree).unwrap().git_hooks,
        Some(HookState::Installed)
    );
    assert!(hook.exists());
}

/// Disabling takes capture's marker and hook out of the clone and keeps the worktree's ids and
/// state, so enabling again continues the same worktree; until then nothing observes it.
#[test]
fn disabling_removes_the_marker_and_the_hook_and_keeps_the_state() {
    let env = Env::new();
    let worktree = enabled(&env.repo.root).unwrap().unwrap();
    put_on_intxt(&worktree, Some(DOC.to_owned())).unwrap();
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let before = recorded_worktree(&worktree).unwrap();
    assert_eq!(before.intxt.as_deref(), Some(DOC));

    assert!(disable(&env.repo.root).unwrap());
    let git_dir = env.repo.root.join(".git");
    assert!(!git_dir.join("intxt/enabled").exists());
    assert!(!git_dir.join("hooks/post-rewrite").exists());
    assert!(git_dir.join("intxt-id").exists());
    assert!(git_dir.join("intxt-worktree-id").exists());
    assert!(enabled(&env.repo.root).unwrap().is_none());
    assert!(!disable(&env.repo.root).unwrap(), "it had not been enabled");

    env.repo.write("a.txt", "two\n");
    let stop = prepare(&env.hook("Stop", json!({})), &env.session_state).unwrap();
    assert!(stop.batch.worktrees.is_empty());
    stop.commit(RecordedIds::default()).unwrap();
    assert_eq!(recorded_worktree(&worktree).unwrap(), before);

    assert_eq!(enable(&env.repo.root).unwrap(), worktree);
    assert_eq!(recorded_worktree(&worktree).unwrap(), before);
}

/// The hook is the clone's, shared by its worktrees, so it goes only when the last of them is
/// disabled.
#[test]
fn the_hook_stays_while_another_worktree_of_the_clone_is_enabled() {
    let env = Env::new();
    let linked = env.repo.root.with_file_name("linked");
    env.repo.git(&[
        "worktree",
        "add",
        "-q",
        "-b",
        "side",
        linked.to_str().unwrap(),
    ]);
    enable(&linked).unwrap();

    assert!(disable(&env.repo.root).unwrap());
    let hook = env.repo.root.join(".git/hooks/post-rewrite");
    assert!(hook.exists());
    assert!(enabled(&linked).unwrap().is_some());

    assert!(disable(&linked).unwrap());
    assert!(!hook.exists());
    assert!(enabled(&linked).unwrap().is_none());
}

#[test]
fn a_rewrite_is_observed_with_the_commit_it_made() {
    let env = Env::new();
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let old = env.repo.git(&["rev-parse", "HEAD"]);
    env.repo.git(&["commit", "-q", "--amend", "-m", "amended"]);
    let new = env.repo.git(&["rev-parse", "HEAD"]);

    let worktree = enabled(&env.repo.root).unwrap().unwrap();
    let pairs = crate::git_hooks::parse_post_rewrite(&format!("{old} {new}\n")).unwrap();
    let prepared = prepare_rewrite(&worktree, &pairs).unwrap();
    assert!(!prepared.batch.is_empty());
    assert!(prepared.batch.session.imported.is_empty());
    let [worktree] = &prepared.batch.worktrees[..] else {
        panic!("one worktree: {:?}", prepared.batch.worktrees);
    };
    assert_eq!(worktree.rewrites, pairs);
    assert!(
        worktree.commits.contains_key(&new),
        "the new commit is recorded with its link"
    );
    // The recorder answers for the worktree, and its state goes on from there.
    let recorded = recorded_for(&prepared, worktree.next_seq + worktree.ops.len() as u64);
    prepared.commit(recorded).unwrap();
}

/// An agent's `git commit --amend` runs the `post-rewrite` hook inside its Bash call: the call's
/// window is open in the worktree and its turn is not in the transcript yet.
#[test]
fn a_rewrite_inside_a_window_whose_turn_is_unknown_records_uncaused_moves() {
    let env = Env::new();
    env.append(&env.transcript, &[user("u1", None, "go")]);
    let start = prepare(&env.hook("SessionStart", json!({})), &env.session_state).unwrap();
    let recorded = recorded_for(&start, 0);
    start.commit(recorded).unwrap();
    let pre = prepare(
        &env.tool_hook("PreToolUse", "Bash", "t9", json!({})),
        &env.session_state,
    )
    .unwrap();
    pre.commit(RecordedIds::default()).unwrap();
    let old = env.repo.git(&["rev-parse", "HEAD"]);
    env.repo.git(&["commit", "-q", "--amend", "-m", "amended"]);
    let new = env.repo.git(&["rev-parse", "HEAD"]);

    let worktree = enabled(&env.repo.root).unwrap().unwrap();
    let pairs = crate::git_hooks::parse_post_rewrite(&format!("{old} {new}\n")).unwrap();
    let prepared = prepare_rewrite(&worktree, &pairs).unwrap();
    let [worktree] = &prepared.batch.worktrees[..] else {
        panic!("one worktree: {:?}", prepared.batch.worktrees);
    };
    assert!(!worktree.ops.is_empty());
    assert!(worktree.ops.iter().all(|op| op.cause.is_none()));
    assert!(worktree.commits.contains_key(&new));
}

#[test]
fn a_failed_install_is_recorded_and_tried_again_when_enabling_again() {
    let env = Env::unenabled();
    let hooks = env.repo.root.join(".git/hooks");
    // A file where the hooks directory should be: reading the hook under it is an error.
    std::fs::remove_dir_all(&hooks).unwrap();
    std::fs::write(&hooks, "not a directory").unwrap();

    let worktree = enable(&env.repo.root).unwrap();
    let state = recorded_worktree(&worktree).unwrap();
    for (state, hook, prefix) in [
        (
            state.git_hooks,
            git_hooks::Hook::Rewrite,
            "post-rewrite install failed: ",
        ),
        (
            state.commit_hook,
            git_hooks::Hook::Commit,
            "post-commit install failed: ",
        ),
    ] {
        assert!(
            matches!(&state, Some(HookState::Failed { reason }) if !reason.is_empty()),
            "{state:?}"
        );
        assert!(state.unwrap().describe(hook).starts_with(prefix));
    }
    // The worktree is enabled all the same: it is observed, and rewrites are seen through patch
    // ids until the hook is in place.
    assert_eq!(enabled(&env.repo.root).unwrap(), Some(worktree));

    std::fs::remove_file(&hooks).unwrap();
    let worktree = enable(&env.repo.root).unwrap();
    assert_eq!(
        recorded_worktree(&worktree).unwrap().git_hooks,
        Some(HookState::Installed)
    );
}

#[test]
fn session_doc_reads_the_document_a_recorded_session_holds() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(session_doc(dir.path(), "s1").unwrap(), None);
    save(
        &dir.path().join("s1.json"),
        &SessionHost {
            doc: Some(DOC.to_owned()),
            ..SessionHost::default()
        },
    )
    .unwrap();
    assert_eq!(session_doc(dir.path(), "s1").unwrap().as_deref(), Some(DOC));
    for unsafe_id in ["", "../s1", "a/b", "a.b"] {
        assert!(session_doc(dir.path(), unsafe_id).is_err(), "{unsafe_id}");
    }
}
