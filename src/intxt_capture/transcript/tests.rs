use serde::de::DeserializeOwned;
use serde_json::json;

use super::*;

const MAIN: &str = include_str!("fixtures/main.jsonl");
const SUB: &str = include_str!("fixtures/sub.jsonl");

fn parent() -> DatumReference {
    serde_json::from_value(json!(
        "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.agentSession/main"
    ))
    .unwrap()
}

fn import_once(parent: Option<DatumReference>, transcript: &str) -> Imported {
    TranscriptImporter::new(parent)
        .import(transcript.as_bytes())
        .unwrap()
}

/// Fold a later call's changes into an earlier one's, as a store keyed by datum would.
fn merge(into: &mut Imported, next: Imported) {
    into.offset = next.offset;
    into.session = next.session.or(into.session.take());
    into.turns.extend(next.turns);
    into.plan = next.plan.or(into.plan.take());
    into.spawned.extend(next.spawned);
    into.skipped.extend(next.skipped);
}

/// Every datum survives its intxt_core type: decoding what the importer produced and encoding it
/// again changes nothing.
fn assert_round_trips<T>(datum: &T)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let value = serde_json::to_value(datum).unwrap();
    let back: T = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(&back, datum);
    assert_eq!(serde_json::to_value(&back).unwrap(), value);
}

fn assert_all_round_trip(imported: &Imported) {
    if let Some(session) = &imported.session {
        assert_round_trips(session);
    }
    for turn in imported.turns.values() {
        assert_round_trips(turn);
    }
    if let Some(plan) = &imported.plan {
        assert_round_trips(plan);
    }
}

/// A tool's input as a call holds it.
fn input(value: Value) -> String {
    value.to_string()
}

#[test]
fn main_transcript_becomes_session_turns_and_plan() {
    let imported = import_once(None, MAIN);
    assert_all_round_trip(&imported);
    assert_eq!(imported.offset, MAIN.len() as u64);
    assert_eq!(imported.spawned, ["ab12"]);

    assert_eq!(
        serde_json::to_value(imported.session.as_ref().unwrap()).unwrap(),
        json!({
            "harness": "claude-code",
            "sessionId": "s-main",
            "title": "Fix the parser",
            "cwd": "/work/repo"
        })
    );

    assert_eq!(
        serde_json::to_value(imported.plan.as_ref().unwrap()).unwrap(),
        json!({"entries": [
            {"content": "Fix parser", "priority": "medium", "status": "in_progress"},
            {"content": "Run tests", "priority": "medium", "status": "pending"}
        ]})
    );

    // The meta reminder, the notification and the compaction summary stay in the first turn; the
    // sidechain record `sc1` is not this session's; the second prompt starts a turn whose parent
    // is the first.
    assert_eq!(imported.turns.keys().collect::<Vec<_>>(), ["u1", "u3"]);
    let message = |id: &str, seq: u64, at: &str, kind: &str, text: &str| json!({"id": id, "seq": seq, "at": at, "kind": kind, "text": text});
    assert_eq!(
        serde_json::to_value(&imported.turns["u1"]).unwrap(),
        json!({
            "seq": 0,
            "at": "2026-11-10T10:00:00Z",
            "endedAt": "2026-11-10T10:00:20Z",
            "stopReason": "end_turn",
            "messages": [
                message("u1", 0, "2026-11-10T10:00:00Z", "userMessage", "Fix the parser bug"),
                message("u2", 1, "2026-11-10T10:00:01Z", "meta", "<system-reminder>Plan mode is off</system-reminder>"),
                message("m1", 2, "2026-11-10T10:00:03Z", "agentMessage", "I'll read the parser."),
                message("m7", 9, "2026-11-10T10:00:17Z", "agentMessage", "Fixed."),
                message("n1", 10, "2026-11-10T10:00:18Z", "notification", "<task-notification>build finished</task-notification>"),
                message("s1", 11, "2026-11-10T10:00:20Z", "compactionSummary", "This session is being continued from a previous conversation."),
            ],
            "toolCalls": [
                {
                    "id": "t1", "seq": 3, "at": "2026-11-10T10:00:04Z", "endedAt": "2026-11-10T10:00:05Z",
                    "name": "Read", "input": input(json!({"file_path": "/work/repo/src/parser.rs", "offset": 10})),
                    "title": "Read /work/repo/src/parser.rs", "kind": "read",
                    "status": "completed",
                    "locations": [{"path": "/work/repo/src/parser.rs", "line": 10}],
                    "output": "fn parse() {}"
                },
                {
                    "id": "t2", "seq": 4, "at": "2026-11-10T10:00:06Z", "endedAt": "2026-11-10T10:00:07Z",
                    "name": "Edit", "input": input(json!({"file_path": "/work/repo/src/parser.rs", "old_string": "a", "new_string": "b"})),
                    "title": "Edit parser.rs: replace", "kind": "edit",
                    "status": "completed", "cwd": "/work/repo/src",
                    "locations": [{"path": "/work/repo/src/parser.rs"}],
                    "diffs": [{"path": "/work/repo/src/parser.rs", "patch": "@@ -3,2 +3,2 @@\n c\n-a\n+b"}],
                    "output": "updated"
                },
                {
                    "id": "t3", "seq": 5, "at": "2026-11-10T10:00:08Z", "endedAt": "2026-11-10T10:00:09Z",
                    "name": "Bash", "input": input(json!({"command": "cargo test", "description": "Run tests"})),
                    "title": "Bash Run tests", "kind": "execute",
                    "status": "failed",
                    "output": "test parser::it_parses ... FAILED\n1 failure"
                },
                {
                    "id": "t4", "seq": 6, "at": "2026-11-10T10:00:10Z", "endedAt": "2026-11-10T10:00:11Z",
                    "name": "TodoWrite", "input": input(json!({"todos": [
                        {"content": "Fix parser", "status": "in_progress", "activeForm": "Fixing parser"},
                        {"content": "Run tests", "status": "pending", "activeForm": "Running tests"},
                    ]})),
                    "title": "TodoWrite", "kind": "other",
                    "status": "completed", "output": "Todos have been modified"
                },
                {
                    "id": "t5", "seq": 7, "at": "2026-11-10T10:00:12Z", "endedAt": "2026-11-10T10:00:13Z",
                    "name": "Write", "input": input(json!({"file_path": "/work/repo/notes.txt", "content": "l1\nl2\n"})),
                    "title": "Write notes.txt: write", "kind": "edit",
                    "status": "completed",
                    "locations": [{"path": "/work/repo/notes.txt"}],
                    "diffs": [{"path": "/work/repo/notes.txt", "patch": "@@ -0,0 +1,2 @@\n+l1\n+l2"}],
                    "output": "created"
                },
                {
                    "id": "t6", "seq": 8, "at": "2026-11-10T10:00:14Z", "endedAt": "2026-11-10T10:00:16Z",
                    "name": "Agent", "input": input(json!({"description": "Explore the lexer", "prompt": "Find the lexer"})),
                    "title": "Agent Explore the lexer", "kind": "other",
                    "status": "completed", "output": "The lexer is in lex.rs"
                },
            ]
        })
    );
    assert_eq!(
        serde_json::to_value(&imported.turns["u3"]).unwrap(),
        json!({
            "seq": 1,
            "at": "2026-11-10T10:00:21Z",
            "endedAt": "2026-11-10T10:00:22Z",
            "parentTurn": "u1",
            "stopReason": "end_turn",
            "messages": [
                message("u3", 0, "2026-11-10T10:00:21Z", "userMessage", "Thanks, now rename it"),
                message("m8", 1, "2026-11-10T10:00:22Z", "agentMessage", "Renamed."),
            ],
            "toolCalls": []
        })
    );
}

#[test]
fn subagent_transcript_is_its_own_session_with_a_parent() {
    let imported = import_once(Some(parent()), SUB);
    assert_all_round_trip(&imported);
    assert_eq!(
        serde_json::to_value(imported.session.as_ref().unwrap()).unwrap(),
        json!({
            "harness": "claude-code",
            "sessionId": "agent-ab12",
            "cwd": "/work/repo",
            "parent": "dtxt:datum:z11111111111111111111111111111111/org.example.intxt.work.agentSession/main"
        })
    );
    assert_eq!(
        serde_json::to_value(&imported.turns).unwrap(),
        json!({"sc1": {
            "seq": 0,
            "at": "2026-11-10T10:00:15Z",
            "endedAt": "2026-11-10T10:00:16Z",
            "stopReason": "end_turn",
            "messages": [
                {"id": "sc1", "seq": 0, "at": "2026-11-10T10:00:15Z", "kind": "spawnPrompt", "text": "Find the lexer"},
                {"id": "sm2", "seq": 2, "at": "2026-11-10T10:00:16Z", "kind": "agentMessage", "text": "The lexer is in lex.rs"}
            ],
            "toolCalls": [{
                "id": "st1", "seq": 1, "title": "Grep Lexer in /work/repo/src", "kind": "search",
                "at": "2026-11-10T10:00:16Z", "endedAt": "2026-11-10T10:00:16Z",
                "name": "Grep", "input": r#"{"path":"/work/repo/src","pattern":"Lexer"}"#,
                "status": "completed",
                "locations": [{"path": "/work/repo/src"}],
                "output": "src/lex.rs:1:struct Lexer"
            }]
        }})
    );
}

/// The invariant the capture hooks rest on: however the file's bytes arrive, over however many
/// calls, with the state persisted and reloaded between them, the datums are the same.
#[test]
fn chunked_import_equals_one_shot() {
    for (parent, transcript) in [(None, MAIN), (Some(parent()), SUB)] {
        let whole = import_once(parent.clone(), transcript);
        let bytes = transcript.as_bytes();
        let line_ends: Vec<usize> = bytes
            .iter()
            .enumerate()
            .filter_map(|(at, byte)| (*byte == b'\n').then_some(at))
            .collect();
        // Fixed-size steps, and steps that stop one byte before, at and one byte after each
        // newline.
        let mut plans: Vec<Vec<usize>> = [1, 2, 3, 7, 64, 500]
            .iter()
            .map(|step| {
                (1..=bytes.len().div_ceil(*step))
                    .map(|n| n * step)
                    .collect()
            })
            .collect();
        for end in &line_ends {
            plans.push(vec![end.saturating_sub(1), *end, end + 1, bytes.len()]);
        }
        for plan in plans {
            let mut importer = TranscriptImporter::new(parent.clone());
            let mut merged = Imported::default();
            for limit in plan {
                let limit = limit.min(bytes.len());
                let from = importer.offset() as usize;
                merge(&mut merged, importer.import(&bytes[from..limit]).unwrap());
                importer =
                    serde_json::from_str(&serde_json::to_string(&importer).unwrap()).unwrap();
            }
            assert_eq!(merged, whole);
        }
    }
}

#[test]
fn a_partial_last_line_waits_for_its_newline() {
    let first_line = MAIN.find('\n').unwrap() + 1;
    let second_line = first_line + MAIN[first_line..].find('\n').unwrap() + 1;
    let mut importer = TranscriptImporter::new(None);

    let held = importer.import(&MAIN.as_bytes()[..first_line - 1]).unwrap();
    assert_eq!(held, Imported::default());
    assert_eq!(importer.offset(), 0);

    let one = importer
        .import(&MAIN.as_bytes()[..second_line - 3])
        .unwrap();
    assert_eq!(one.offset, first_line as u64);
    assert_eq!(importer.offset(), first_line as u64);
}

/// Claude Code once wrote a record cut off mid-string and carried on with the next line (seen
/// around a `/clear`, 2026-11-25). The line is skipped and reported; every other record imports as
/// if it weren't there.
#[test]
fn a_malformed_whole_line_is_skipped_and_reported() {
    let first_line = MAIN.find('\n').unwrap() + 1;
    let cut = r#"{"type":"queue-operation","operation":"remove","timestamp":"2026-11-25"#;
    let damaged = format!("{}{cut}\n{}", &MAIN[..first_line], &MAIN[first_line..]);

    let imported = import_once(None, &damaged);
    let clean = import_once(None, MAIN);
    assert_eq!(imported.skipped.len(), 1, "{:?}", imported.skipped);
    assert_eq!(imported.skipped[0].at, first_line as u64);
    assert!(
        imported.skipped[0].reason.contains("EOF while parsing"),
        "{}",
        imported.skipped[0].reason
    );
    assert_eq!(imported.offset, damaged.len() as u64);
    assert_eq!(
        (
            &imported.session,
            &imported.turns,
            &imported.plan,
            &imported.spawned
        ),
        (&clean.session, &clean.turns, &clean.plan, &clean.spawned)
    );
}

#[test]
fn import_file_resumes_from_the_stored_offset() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("transcript/fixtures/main.jsonl");
    let mut importer = TranscriptImporter::new(None);
    assert_eq!(
        importer.import_file(&path).unwrap(),
        import_once(None, MAIN)
    );
    let again = importer.import_file(&path).unwrap();
    assert_eq!(again.offset, MAIN.len() as u64);
    assert!(again.turns.is_empty() && again.session.is_none());

    let mut ahead = TranscriptImporter::new(None);
    ahead.offset = MAIN.len() as u64 + 1;
    assert!(matches!(
        ahead.import_file(&path),
        Err(ImportError::Shrank { .. })
    ));
}

#[test]
fn records_before_the_first_prompt_open_a_turn_of_their_own() {
    let transcript = concat!(
        r#"{"type":"user","uuid":"c0","parentUuid":null,"timestamp":"2026-11-10T10:00:00Z","cwd":"/w","sessionId":"s","isMeta":true,"message":{"role":"user","content":"<local-command-caveat>x</local-command-caveat>"}}"#,
        "\n",
        r#"{"type":"user","uuid":"u1","parentUuid":"c0","timestamp":"2026-11-10T10:00:01Z","cwd":"/w","sessionId":"s","message":{"role":"user","content":"hello"}}"#,
        "\n",
    );
    let imported = import_once(None, transcript);
    assert_all_round_trip(&imported);
    assert_eq!(imported.turns.keys().collect::<Vec<_>>(), ["c0", "u1"]);
    assert_eq!(
        imported.turns["c0"].messages[0].kind,
        MessageKind::LocalCommand
    );
    assert_eq!(imported.turns["u1"].parent_turn.as_deref(), Some("c0"));
}

/// A line that isn't JSON is skipped (`a_malformed_whole_line_is_skipped_and_reported`); a record
/// that parses but breaks the transcript's own invariants is still an error.
#[test]
fn a_record_that_breaks_the_transcript_is_an_error() {
    let orphan_result = r#"{"type":"user","uuid":"r","parentUuid":null,"timestamp":"2026-11-10T10:00:00Z","cwd":"/w","sessionId":"s","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"nope","content":"x"}]}}"#;
    assert!(matches!(
        TranscriptImporter::new(None).import(format!("{orphan_result}\n").as_bytes()),
        Err(ImportError::Record { .. })
    ));
}

#[test]
fn state_drops_closed_turns_but_keeps_what_resolves_parents() {
    let mut importer = TranscriptImporter::new(None);
    importer.import(MAIN.as_bytes()).unwrap();
    let state = serde_json::to_string(&importer).unwrap();
    // Turn u1 is closed: its tool outputs are gone from the state, and only the current turn
    // (u3) remains.
    assert!(!state.contains("fn parse() {}"));
    assert!(!state.contains("FAILED"));
    assert_eq!(importer.turns.keys().collect::<Vec<_>>(), ["u3"]);
    assert_eq!(importer.turn_of["u3"].as_deref(), Some("u3"));
    assert_eq!(importer.turn_of["a9"].as_deref(), Some("u1"));
}

#[test]
fn thinking_is_recorded_only_when_asked() {
    let off = import_once(None, MAIN);
    let on = TranscriptImporter::new(None)
        .recording_thinking()
        .import(MAIN.as_bytes())
        .unwrap();
    assert_all_round_trip(&on);
    let thought = &on.turns["u1"].messages[2];
    assert_eq!(thought.id, "m1.thought");
    assert_eq!(thought.kind, MessageKind::AgentThought);
    assert_eq!(thought.text, "Look at the parser first.");
    // Nothing else changes but the seqs after the thought.
    assert_eq!(
        on.turns["u1"].messages.len(),
        off.turns["u1"].messages.len() + 1
    );
    assert_eq!(on.turns["u1"].messages[3].id, "m1");
    assert_eq!(on.turns["u1"].messages[3].seq, 3);
    assert!(
        off.turns["u1"]
            .messages
            .iter()
            .all(|m| m.kind != MessageKind::AgentThought)
    );
}

/// Records of one transcript: `(type, message, toolUseResult)`, one second apart.
fn transcript(records: &[(&str, Value, Value)]) -> String {
    let mut lines = String::new();
    for (index, (kind, message, result)) in records.iter().enumerate() {
        let record = json!({
            "type": kind, "uuid": format!("r{index}"), "cwd": "/work", "sessionId": "s",
            "timestamp": format!("2026-12-21T10:00:{index:02}Z"),
            "message": message, "toolUseResult": result,
        });
        lines.push_str(&format!("{record}\n"));
    }
    lines
}

fn assistant(id: &str, model: &str, usage: Value, block: Value) -> (&'static str, Value, Value) {
    let message = json!({"id": id, "model": model, "usage": usage, "content": [block]});
    ("assistant", message, Value::Null)
}

/// An API message comes as one record per content block, each with the message's usage so far.
#[test]
fn a_turns_models_count_each_api_message_once_with_cached_input_included() {
    let usage = |input: u64, output: u64, read: u64, write: u64| {
        json!({"input_tokens": input, "output_tokens": output,
            "cache_read_input_tokens": read, "cache_creation_input_tokens": write})
    };
    let text = |text: &str| json!({"type": "text", "text": text});
    let records = transcript(&[
        ("user", json!({"content": "Go"}), Value::Null),
        assistant("m1", "big", usage(2, 1, 100, 10), text("One")),
        assistant("m1", "big", usage(2, 40, 100, 10), text("Two")),
        assistant("m2", "big", usage(3, 5, 200, 0), text("Three")),
        assistant("m3", "small", usage(7, 9, 0, 0), text("Four")),
        assistant("m4", "<synthetic>", usage(0, 0, 0, 0), text("API error")),
        ("user", json!({"content": "Again"}), Value::Null),
        assistant("m5", "big", json!(null), text("Five")),
    ]);
    let imported = import_once(None, &records);
    assert_all_round_trip(&imported);
    assert_eq!(
        serde_json::to_value(&imported.turns["r0"].models).unwrap(),
        json!([
            {"model": "big", "inputTokens": 315, "outputTokens": 45,
             "cachedReadTokens": 300, "cachedWriteTokens": 10},
            {"model": "small", "inputTokens": 7, "outputTokens": 9,
             "cachedReadTokens": 0, "cachedWriteTokens": 0},
        ])
    );
    // A model that reported no counts is named without any.
    assert_eq!(
        serde_json::to_value(&imported.turns["r6"].models).unwrap(),
        json!([{"model": "big"}])
    );
    // The count survives the state being stored between two records of one message.
    let split = records.match_indices('\n').nth(1).unwrap().0 + 1;
    let mut importer = TranscriptImporter::new(None);
    let mut merged = importer.import(&records.as_bytes()[..split]).unwrap();
    let mut importer: TranscriptImporter =
        serde_json::from_str(&serde_json::to_string(&importer).unwrap()).unwrap();
    merge(
        &mut merged,
        importer.import(&records.as_bytes()[split..]).unwrap(),
    );
    assert_eq!(merged, imported);
}

/// Text, intent lines and calls keep the order they came in, even inside one API message.
#[test]
fn an_intent_line_is_a_message_of_its_own_where_it_was_written() {
    let none = Value::Null;
    let block = |block| assistant("m1", "big", Value::Null, block);
    let bash = |id: &str| json!({"type": "tool_use", "id": id, "name": "Bash", "input": {"command": "ls"}});
    let imported = import_once(
        None,
        &transcript(&[
            (
                "user",
                json!({"content": "Intent: is mine to write too"}),
                none,
            ),
            block(
                json!({"type": "text", "text": "Sure.\n\nIntent: List the files, to find the parser."}),
            ),
            block(bash("t1")),
            block(json!({"type": "text", "text": "Found it."})),
            block(json!({"type": "text", "text": "It is small."})),
            block(bash("t2")),
        ]),
    );
    let turn = &imported.turns["r0"];
    let messages: Vec<_> = turn
        .messages
        .iter()
        .map(|message| {
            (
                message.seq,
                message.id.as_str(),
                &message.kind,
                message.text.as_str(),
            )
        })
        .collect();
    assert_eq!(
        messages,
        [
            (
                0,
                "r0",
                &MessageKind::UserMessage,
                "Intent: is mine to write too"
            ),
            (1, "m1", &MessageKind::AgentMessage, "Sure."),
            (
                2,
                "m1.2",
                &MessageKind::Intent,
                "List the files, to find the parser."
            ),
            (
                4,
                "m1.4",
                &MessageKind::AgentMessage,
                "Found it.\n\nIt is small."
            ),
        ]
    );
    assert_eq!(
        turn.tool_calls
            .iter()
            .map(|call| call.seq)
            .collect::<Vec<_>>(),
        [3, 5]
    );
}

#[test]
fn an_edit_without_its_place_in_the_file_says_so() {
    let edit = |id: &str, old: &str, new: &str| {
        assistant(
            "m",
            "big",
            Value::Null,
            json!({"type": "tool_use", "id": id, "name": "Edit",
            "input": {"file_path": "/work/a", "old_string": old, "new_string": new}}),
        )
    };
    let result = |id: &str, structured: Value| {
        (
            "user",
            json!({"content": [{"type": "tool_result", "tool_use_id": id, "content": "ok"}]}),
            structured,
        )
    };
    let imported = import_once(
        None,
        &transcript(&[
            ("user", json!({"content": "Go"}), Value::Null),
            edit("t1", "a", "b"),
            result("t1", Value::Null),
            edit("t2", "b", "c"),
            result(
                "t2",
                json!({"structuredPatch": [
                    {"oldStart": 9, "oldLines": 1, "newStart": 9, "newLines": 1, "lines": ["-b", "+c"]}
                ]}),
            ),
        ]),
    );
    let diffs: Vec<_> = imported.turns["r0"]
        .tool_calls
        .iter()
        .map(|call| (call.diffs[0].patch.as_str(), call.diffs[0].lines_unknown))
        .collect();
    assert_eq!(
        diffs,
        [
            ("@@ -1,1 +1,1 @@\n-a\n+b", true),
            ("@@ -9,1 +9,1 @@\n-b\n+c", false),
        ]
    );
}
