use dioxus_core::VirtualDom;
use dioxus_storm::Storm;
use pierre_diffs_dioxus::DiffContainer;
use pierre_diffs_dioxus::DiffStyle;
use serde_json::json;

use super::*;
use crate::reader_state::OpenIntxt;
use crate::reader_state::ReaderSection;

fn panel(initially: ReaderState) -> Element {
    use_context_provider(|| DiffContainer(clay_surface::render_diff_container));
    rsx! { Reader { initially } }
}

fn render(state: ReaderState) -> String {
    let mut dom = VirtualDom::new_with_props(panel, state);
    dom.rebuild_in_place();
    dioxus_ssr::render(&dom)
}

fn state_with_entries(entries: Vec<EntryView>) -> ReaderState {
    let summary = IntxtSummary {
        index: DocId::new([7; 32]),
        drawer: "drawer".into(),
        title: "One intxt".into(),
        description: Some("Summary with **bold** and [docs](https://example.com/spec).".into()),
    };
    let mut state = ReaderState::initial();
    state.listing = Some(Ok(vec![summary.clone()]));
    state.open = Some(OpenIntxt {
        summary: summary.clone(),
        loaded: Some(Ok(LoadedIntxt {
            summary,
            entries,
            gaps: vec![],
            source: vec![SourceRecord {
                doc: "doc-1".into(),
                datum: "net.intxt.title/main".into(),
                authors: vec!["did:key:example".into()],
                value: json!({"title": "One intxt"}),
            }],
        })),
    });
    state
}

fn session_entry(turn: serde_json::Value) -> EntryView {
    let turn: PromptTurnRecord = serde_json::from_value(turn).unwrap();
    EntryView::Session(SessionView {
        harness: "acp".into(),
        session_id: "public".into(),
        title: None,
        cwd: "repo".into(),
        additional_directories: vec![],
        withheld: vec!["turns".into()],
        turns: vec![turn.view("turn-1".into())],
    })
}

fn commit_entry() -> EntryView {
    let patch = concat!(
        "diff --git a/src/a.rs b/src/a.rs\n",
        "--- a/src/a.rs\n",
        "+++ b/src/a.rs\n",
        "@@ -1,2 +1,2 @@\n",
        "-let old_a = 1;\n",
        "+let new_a = 2;\n",
        " let keep = 0;\n",
        "diff --git a/src/b.rs b/src/b.rs\n",
        "--- a/src/b.rs\n",
        "+++ b/src/b.rs\n",
        "@@ -1 +1 @@\n",
        "-const B: &str = \"before\";\n",
        "+const B: &str = \"after\";\n",
    );
    EntryView::Commit(CommitView {
        repository: Some("repo".into()),
        tip: "abcdef1234567890".into(),
        base: Some("0123456789abcdef".into()),
        commits: vec![CommitMeta {
            sha: "abcdef1234567890".into(),
            message: "Fix duration parser\n\nReject empty input.".into(),
            author: "Dev <dev@example.com> · 2026-12-21T10:05:00Z".into(),
            files: vec!["M src/a.rs".into(), "M src/b.rs".into()],
        }],
        patch: Some(patch.into()),
        patch_note: None,
    })
}

/// One intxt holding `session` with `turn`, open in the panel, as it first draws.
fn html(turn: serde_json::Value, toggle: Option<&str>) -> String {
    let mut state = state_with_entries(vec![session_entry(turn)]);
    state.toggled.extend(toggle.map(str::to_owned));
    render(state)
}

fn turn() -> serde_json::Value {
    json!({
        "seq": 0, "at": "2026-12-21T10:00:00Z", "endedAt": "2026-12-21T10:02:05Z",
        "withheld": ["parentTurn"],
        "models": [{"model": "model-1", "inputTokens": 120, "cachedReadTokens": 100, "outputTokens": 8}],
        "messages": [
            {"seq": 0, "kind": "userMessage", "text": "Fix the test suite."},
            {"seq": 1, "kind": "intent", "text": "Run the tests first."}
        ],
        "toolCalls": [
            {"seq": 2, "title": "Bash Run tests", "name": "Bash", "kind": "execute",
             "status": "failed", "input": "{\"command\":\"cargo test\"}", "withheld": ["output"]},
            {"seq": 3, "title": "edit_file", "name": "edit_file", "kind": "edit",
             "status": "completed", "withheld": ["title", "input"],
             "diffs": [{"path": "a.rs", "patch": "@@ -1 +1 @@\n-old\n+new", "linesUnknown": true}]},
            {"seq": 4, "title": "read_file README.md", "name": "read_file", "kind": "read",
             "status": "completed", "input": "{\"path\":\"README.md\"}", "output": "README body text"},
        ],
    })
}

/// What was withheld and what was never reported are two different lines, for each call.
/// Consecutive tool calls collapse into one summary line while only failed calls start open.
#[test]
fn a_call_shows_its_command_tells_withheld_from_unreported_and_collapses_routine_reads() {
    let rendered = html(turn(), None);
    for shown in [
        "Published excerpt (5 parts withheld)",
        "3 steps — 1 ran, 1 edited, 1 read",
        "1 failed",
        "2 withheld",
        "Input · command",
        "cargo test",
        "Withheld by the author: output.",
    ] {
        let escaped = shown.replace('\'', "&#39;");
        assert!(
            rendered.contains(&escaped),
            "{shown:?} is not in {rendered}"
        );
    }
    // Routine read and completed edit stay folded behind the activity summary until expanded.
    assert!(!rendered.contains("README body text"), "{rendered}");
    assert!(!rendered.contains("read_file README.md"), "{rendered}");
    assert!(
        !rendered.contains("Line numbers are not the file&#39;s."),
        "{rendered}"
    );

    // Expanding the activity run reveals the completed edit row and the collapsed read row.
    let mut expanded_run_state = state_with_entries(vec![session_entry(turn())]);
    expanded_run_state
        .toggled
        .insert("activity:turn-1:2".into());
    let expanded_run = render(expanded_run_state.clone());
    assert!(
        expanded_run.contains("read_file README.md"),
        "{expanded_run}"
    );
    assert!(!expanded_run.contains("README body text"), "{expanded_run}");
    assert!(
        !expanded_run.contains("Line numbers are not the file&#39;s."),
        "{expanded_run}"
    );

    // Expanding the edit and read individually shows their payloads and withheld/unreported lines.
    expanded_run_state.toggled.insert("tool:turn-1:3".into());
    expanded_run_state.toggled.insert("tool:turn-1:4".into());
    let expanded_all = render(expanded_run_state);
    for shown in [
        "Withheld by the author: its title, input.",
        "The agent's tool reported no output.",
        "Line numbers are not the file's.",
        "README body text",
    ] {
        let escaped = shown.replace('\'', "&#39;");
        assert!(
            expanded_all.contains(&escaped),
            "{shown:?} is not in {expanded_all}"
        );
    }
    assert_eq!(
        expanded_all.matches("reported no").count(),
        1,
        "{expanded_all}"
    );

    // Session/turn provenance lives behind the Details disclosure.
    let mut details_state = state_with_entries(vec![session_entry(turn())]);
    details_state.show_details = true;
    let details = render(details_state);
    for shown in [
        "other turns of this session",
        "withheld: the turn this one follows",
        "took 2 min 5 s",
        "model-1 · 120 tokens in (100 cached) · 8 out",
    ] {
        assert!(details.contains(shown), "{shown:?} is not in {details}");
    }
}

#[test]
fn a_stated_intent_heads_its_steps_and_closes_over_them() {
    let open = html(turn(), None);
    assert!(open.contains("Run the tests first.") && open.contains(">Hide<"));
    let closed = html(turn(), Some("intent:turn-1:1"));
    assert!(closed.contains("Run the tests first.") && closed.contains("Show 3 steps"));
    assert!(!closed.contains("cargo test"), "{closed}");
}

#[test]
fn markdown_renders_prose_and_keeps_authored_links_and_images_inert() {
    let turn = json!({
        "seq": 0, "at": "2026-12-21T10:00:00Z",
        "messages": [{
            "seq": 0,
            "kind": "agentMessage",
            "text": concat!(
                "## Plan\n\n",
                "Use **strict** parsing with `Duration`, ~~old hack~~, and [slugify](file://repository/slugify.mjs#L1-L3).\n\n",
                "![diagram](https://example.com/pic.png)\n\n",
                "```rust\nlet x = 1;\n```\n\n",
                "| Case | Result |\n| --- | --- |\n| empty | err |\n\n",
                "<script>alert(1)</script>"
            )
        }],
        "toolCalls": [],
    });
    let rendered = html(turn, None);
    for expected in [
        "<h4>Plan</h4>",
        "<strong>strict</strong>",
        "<code>Duration</code>",
        "<s>old hack</s>",
        "ct-intxt-authored-link",
        "Links written in this message (not opened):",
        "slugify → file://repository/slugify.mjs#L1-L3",
        "[image: diagram]",
        "<table>",
        "let x = 1;",
    ] {
        assert!(
            rendered.contains(expected),
            "{expected:?} missing from {rendered}"
        );
    }
    assert!(
        !rendered.contains("<a "),
        "must not emit clickable links: {rendered}"
    );
    assert!(
        !rendered.contains("<a>"),
        "must not emit clickable links: {rendered}"
    );
    assert!(
        !rendered.contains("<img"),
        "must not emit image tags: {rendered}"
    );
    assert!(
        !rendered.contains("<script"),
        "must not emit raw HTML tags: {rendered}"
    );
}

#[test]
fn sections_diff_style_file_filter_and_patch_fallback_work() {
    let mut state = state_with_entries(vec![session_entry(turn()), commit_entry()]);
    let story = render(state.clone());
    assert!(story.contains("Fix the test suite.") && story.contains("Committed change"));
    assert!(story.contains("Unified") && story.contains("Split"));
    assert!(story.contains("All files (2)"));
    assert!(story.contains("new_a") && story.contains("after"));

    // Filtering to Changes shows only the committed change.
    state.section = ReaderSection::Changes;
    let changes_only = render(state.clone());
    assert!(changes_only.contains("Committed change"));
    assert!(!changes_only.contains("Fix the test suite."));

    // File filter narrows the multi-file patch to one file, and Split mode renders cleanly.
    state.section = ReaderSection::Story;
    state.diff_style = DiffStyle::Split;
    state
        .selected_file
        .insert("abcdef1234567890".into(), Some("src/b.rs".into()));
    let filtered = render(state);
    assert!(filtered.contains("after"));
    assert!(!filtered.contains("new_a"));

    // Unparseable patch falls back to a raw <pre> well instead of dropping content.
    let mut binary_commit = commit_entry();
    if let EntryView::Commit(ref mut commit) = binary_commit {
        commit.patch = Some("Binary files a/img.png and b/img.png differ\n".into());
    }
    let fallback = render(state_with_entries(vec![binary_commit]));
    assert!(fallback.contains("Binary files a/img.png and b/img.png differ"));
}

/// The record's own turn id, count from zero and normal ending are for View source / Details.
#[test]
fn a_turn_heads_with_its_place_and_time_and_only_an_unusual_ending() {
    let ended = |stop: &str| {
        let mut turn = turn();
        turn["stopReason"] = json!(stop);
        let mut state = state_with_entries(vec![session_entry(turn)]);
        let spine = render(state.clone());
        state.show_details = true;
        let with_details = render(state);
        (spine, with_details)
    };
    let (spine, with_details) = ended("end_turn");
    // A single normal turn keeps the reading spine quiet and leaves timing in Details.
    for hidden in ["Turn 0", "Turn 1", ">turn-1<", "end_turn"] {
        assert!(!spine.contains(hidden), "{hidden:?} is in {spine}");
    }
    for shown in ["Turn 1", "21 Dec 2026, 10:00 UTC", "took 2 min 5 s"] {
        assert!(
            with_details.contains(shown),
            "{shown:?} is not in {with_details}"
        );
    }
    let (abnormal_spine, _) = ended("max_tokens");
    assert!(abnormal_spine.contains("Turn 1") && abnormal_spine.contains("max_tokens"));

    // Multi-turn sessions show each turn marker and UTC timestamp on the spine.
    let mut second = turn();
    second["seq"] = json!(1);
    second["at"] = json!("2026-12-21T10:05:00Z");
    let multi = EntryView::Session(SessionView {
        harness: "acp".into(),
        session_id: "public".into(),
        title: None,
        cwd: "repo".into(),
        additional_directories: vec![],
        withheld: vec![],
        turns: vec![
            serde_json::from_value::<PromptTurnRecord>(turn())
                .unwrap()
                .view("turn-1".into()),
            serde_json::from_value::<PromptTurnRecord>(second)
                .unwrap()
                .view("turn-2".into()),
        ],
    });
    let multi_page = render(state_with_entries(vec![multi]));
    for shown in [
        "Turn 1",
        "Turn 2",
        "21 Dec 2026, 10:00 UTC · took 2 min 5 s",
        "21 Dec 2026, 10:05 UTC",
    ] {
        assert!(
            multi_page.contains(shown),
            "{shown:?} is not in {multi_page}"
        );
    }
}

#[test]
fn an_open_intxt_leaves_its_bar_to_the_title() {
    let mut state = state_with_entries(vec![]);
    assert!(!render(state.clone()).contains("Show pull requests"));
    state.open = None;
    assert!(render(state).contains("Show pull requests"));
}

/// Someone who followed an invitation arrives here first, with nothing granted.
#[test]
fn a_reader_with_no_grants_is_told_what_to_grant_and_nothing_of_the_forge() {
    let mut state = ReaderState::initial();
    state.listing = Some(Err(Notice::READER_NOT_GRANTED));
    let page = render(state);
    for shown in [
        "Not granted yet",
        "Open Settings, then Node access.",
        "Under dayframe.intxt, grant the three intxt reads and the one drawer you joined.",
        "Then come back and refresh.",
    ] {
        assert!(page.contains(shown), "{shown:?} is not in {page}");
    }
    assert!(!page.to_lowercase().contains("forge"), "{page}");
    assert!(!page.contains("No shared intxts here yet"), "{page}");
}

#[test]
fn an_empty_list_says_what_to_check_and_that_intxts_may_still_arrive() {
    let mut state = ReaderState::initial();
    state.listing = Some(Ok(vec![]));
    let page = render(state);
    for shown in [
        "No shared intxts here yet",
        "Open Settings, then Node access.",
        "check that the three intxt reads and the one drawer you joined are granted.",
        "its intxts may still be on their way",
    ] {
        assert!(page.contains(shown), "{shown:?} is not in {page}");
    }
    assert!(!page.to_lowercase().contains("forge"), "{page}");
    assert!(!page.contains("Not granted yet"), "{page}");
}

#[test]
fn an_open_intxt_names_its_drawer_shows_its_documents_and_keeps_source_raw() {
    let mut state = state_with_entries(vec![]);
    let page = render(state.clone());
    for shown in [
        "Published record",
        "Drawer ",
        "drawer",
        "Read only, on this device",
        "1 record",
    ] {
        assert!(page.contains(shown), "{shown:?} is not in {page}");
    }
    state.show_details = true;
    let details = render(state.clone());
    assert!(
        details.contains("Shared with you, read only · offline copy on this device"),
        "{details}"
    );
    state.show_source = true;
    let page = render(state);
    for shown in [
        "ordinary documents in this drawer",
        "Documents in this intxt:",
        "doc-1 — net.intxt.title/main",
        "&#34;datum&#34;: &#34;net.intxt.title/main&#34;",
    ] {
        assert!(page.contains(shown), "{shown:?} is not in {page}");
    }
}

#[test]
fn a_large_activity_run_folds_and_paginates_with_show_more() {
    let mut calls = Vec::new();
    for i in 0..95 {
        let is_failure = i == 70;
        calls.push(json!({
            "seq": i + 1,
            "title": format!("File src/step_{i:03}.rs"),
            "name": "read_file",
            "kind": if is_failure { "execute" } else { "read" },
            "status": if is_failure { "failed" } else { "completed" },
            "input": format!("{{\"step\":{i}}}"),
            "output": if is_failure { "boom" } else { "ok" },
        }));
    }
    let big_turn = json!({
        "seq": 0,
        "at": "2026-12-21T10:00:00Z",
        "messages": [{"seq": 0, "kind": "userMessage", "text": "Audit everything."}],
        "toolCalls": calls,
    });
    let mut state = state_with_entries(vec![session_entry(big_turn)]);

    // Closed by default: summarizes 95 steps and still surfaces the one failed step.
    let closed = render(state.clone());
    assert!(closed.contains("95 steps — 94 read, 1 ran"), "{closed}");
    assert!(closed.contains("1 failed"), "{closed}");
    assert!(closed.contains("src/step_070.rs"), "{closed}");
    assert!(closed.contains("boom"), "{closed}");
    assert!(!closed.contains("src/step_000.rs"), "{closed}");

    // Expanded: shows the first page (40) and offers "Show 55 more".
    let (next, _) = state.next(Event::ToggleDetails("activity:turn-1:1".into()));
    state = next;
    let page1 = render(state.clone());
    assert!(page1.contains("src/step_000.rs"), "{page1}");
    assert!(page1.contains("src/step_039.rs"), "{page1}");
    assert!(!page1.contains("src/step_040.rs"), "{page1}");
    assert!(page1.contains("Show 55 more"), "{page1}");

    // Show more reveals 40..80 and leaves 15.
    let (next, _) = state.next(Event::ShowMore("activity:turn-1:1".into()));
    state = next;
    let page2 = render(state.clone());
    assert!(page2.contains("src/step_079.rs"), "{page2}");
    assert!(!page2.contains("src/step_080.rs"), "{page2}");
    assert!(page2.contains("Show 15 more"), "{page2}");

    // Show more again reveals the rest and hides the button.
    let (next, _) = state.next(Event::ShowMore("activity:turn-1:1".into()));
    state = next;
    let page3 = render(state);
    assert!(page3.contains("src/step_094.rs"), "{page3}");
    assert!(!page3.contains("Show 15 more"), "{page3}");
    assert!(!page3.contains("Show 0 more"), "{page3}");
}

#[test]
fn an_address_starts_directly_on_the_intxt_and_bad_addresses_show_a_notice() {
    fn addressed(props: (String, String)) -> Element {
        rsx! { DocumentReader { document: props.0, datum: props.1 } }
    }
    let render_address = |document: String, datum: String| {
        let mut dom = VirtualDom::new_with_props(addressed, (document, datum));
        dom.rebuild_in_place();
        dioxus_ssr::render(&dom)
    };

    let page = render_address(
        DocId::new([7; 32]).to_string(),
        datum_key(RECORD_INTXT, "main").to_string(),
    );
    assert!(page.contains("Reading Intxt"), "{page}");
    assert!(page.contains("aria-label=\"Refresh this intxt\""), "{page}");
    assert!(!page.contains("Back to shared intxts"), "{page}");
    assert!(!page.contains("Show pull requests"), "{page}");

    let refused = render_address("not a document".into(), "also not a datum".into());
    assert!(refused.contains(Notice::BAD_ADDRESS.title), "{refused}");
    assert!(refused.contains(Notice::BAD_ADDRESS.message), "{refused}");
    assert!(!refused.contains("Refresh this intxt"), "{refused}");
}

#[test]
fn stylesheet_is_admitted_by_surface_policy() {
    clay_surface::refuse_fetching_stylesheet(crate::STYLES)
        .expect("micro_intxt styles.css must never fetch or violate surface policy");
}

#[test]
fn reader_survives_an_event_storm() {
    let state = state_with_entries(vec![session_entry(turn()), commit_entry()]);
    Storm::with_props(panel, state).run_seeds(0..16);
}
