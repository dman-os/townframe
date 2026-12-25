use super::*;

fn summary(title: &str) -> IntxtSummary {
    // A document id is 32 bytes; its text form is a base32-like key, so use one the node
    // hands out in tests rather than inventing an invalid key.
    let index = DocId::new([7u8; 32]);
    IntxtSummary {
        index,
        drawer: "drawer".into(),
        title: title.into(),
        description: None,
    }
}

fn loaded(summary: &IntxtSummary) -> LoadedIntxt {
    LoadedIntxt {
        summary: summary.clone(),
        entries: Vec::new(),
        gaps: Vec::new(),
        source: Vec::new(),
    }
}

#[test]
fn a_refresh_lists_and_then_opens_the_chosen_intxt() {
    let state = ReaderState::initial();
    let (state, effects) = state.next(Event::Refresh);
    assert_eq!(effects, vec![Effect::List { visit: 1 }]);
    assert!(state.busy());

    let row = summary("Fix the flaky test");
    let (state, effects) = state.next(Event::Listed {
        visit: 1,
        intxts: Ok(vec![row.clone()]),
    });
    assert!(effects.is_empty());
    assert!(!state.busy());
    assert_eq!(state.listing.as_ref().unwrap().as_ref().unwrap().len(), 1);
    assert_eq!(state.open, None, "a list of one intxt is still a list");

    let (state, effects) = state.next(Event::Open(row.index.clone()));
    assert_eq!(
        effects,
        vec![Effect::Open {
            visit: 2,
            summary: row.clone(),
        }]
    );
    assert!(state.open.as_ref().unwrap().loaded.is_none());

    let (state, effects) = state.next(Event::Opened {
        visit: 2,
        loaded: Box::new(Ok(loaded(&row))),
    });
    assert!(effects.is_empty());
    assert!(state.open.as_ref().unwrap().loaded.is_some());
}

#[test]
fn an_addressed_intxt_opens_without_a_listing_and_takes_its_loaded_title() {
    let row = summary("Opening…");
    let (state, effects) = ReaderState::opening(row.clone());
    assert!(state.listing.is_none(), "no drawer list is needed");
    assert_eq!(state.open.as_ref().unwrap().summary, row);
    assert_eq!(
        effects,
        vec![Effect::Open {
            visit: 1,
            summary: row.clone(),
        }]
    );
    assert!(state.busy());

    let mut named = loaded(&row);
    named.summary.title = "Loaded title".into();
    named.summary.description = Some("Loaded description".into());
    let (state, effects) = state.next(Event::Opened {
        visit: 1,
        loaded: Box::new(Ok(named)),
    });
    assert!(effects.is_empty());
    let open = state.open.as_ref().unwrap();
    assert_eq!(open.summary.title, "Loaded title");
    assert_eq!(
        open.summary.description.as_deref(),
        Some("Loaded description")
    );
    let refreshed = open.summary.clone();

    let (state, effects) = state.next(Event::Refresh);
    assert_eq!(
        effects,
        vec![Effect::Open {
            visit: 2,
            summary: refreshed,
        }]
    );
    assert!(state.listing.is_none());
}

#[test]
fn a_stale_answer_is_dropped_and_back_leaves_the_open_intxt() {
    let row = summary("One intxt");
    let mut state = ReaderState::initial();
    state.listing = Some(Ok(vec![row.clone()]));
    let (state, _) = state.next(Event::Open(row.index.clone()));
    let (state, _) = state.next(Event::Back);
    assert!(state.open.is_none());
    assert!(!state.busy());
    let (state, effects) = state.next(Event::Opened {
        visit: 1,
        loaded: Box::new(Ok(loaded(&row))),
    });
    assert!(effects.is_empty());
    assert!(state.open.is_none());
}

#[test]
fn source_toggle_is_cleared_when_the_intxt_changes() {
    let row = summary("One intxt");
    let mut state = ReaderState::initial();
    state.listing = Some(Ok(vec![row.clone()]));
    let (mut state, _) = state.next(Event::Open(row.index.clone()));
    let (state_after, _) = state.next(Event::ToggleSource);
    state = state_after;
    assert!(state.show_source);
    let (state, _) = state.next(Event::Back);
    assert!(!state.show_source);
    let (state, _) = state.next(Event::Open(row.index));
    assert!(!state.show_source);
}

#[test]
fn details_flip_from_their_default_and_reset_when_the_intxt_changes() {
    let row = summary("One intxt");
    let mut state = ReaderState::initial();
    state.listing = Some(Ok(vec![row.clone()]));
    let (state, _) = state.next(Event::Open(row.index.clone()));
    assert!(state.is_expanded("tool:t:1", true));
    assert!(!state.is_expanded("tool:t:2", false));
    let (state, _) = state.next(Event::ToggleDetails("tool:t:1".into()));
    let (state, _) = state.next(Event::ToggleDetails("tool:t:2".into()));
    assert!(!state.is_expanded("tool:t:1", true));
    assert!(state.is_expanded("tool:t:2", false));
    let (state, _) = state.next(Event::SelectSection(ReaderSection::Changes));
    let (state, _) = state.next(Event::SetDiffStyle(DiffStyle::Split));
    let (state, _) = state.next(Event::SelectFile {
        commit: "abc".into(),
        file: Some("src/a.rs".into()),
    });
    assert_eq!(state.section, ReaderSection::Changes);
    assert_eq!(state.diff_style, DiffStyle::Split);
    assert_eq!(state.selected_file("abc"), Some("src/a.rs"));
    let (state, _) = state.next(Event::ToggleMetadata);
    assert!(state.show_details);
    let (state, _) = state.next(Event::ShowMore("activity:t:1".into()));
    assert_eq!(state.activity_limit("activity:t:1"), ACTIVITY_PAGE_SIZE * 2);
    let (state, _) = state.next(Event::Open(row.index));
    assert!(state.is_expanded("tool:t:1", true));
    assert!(!state.is_expanded("tool:t:2", false));
    assert_eq!(state.section, ReaderSection::Story);
    assert_eq!(state.diff_style, DiffStyle::Split);
    assert_eq!(state.selected_file("abc"), None);
    assert!(!state.show_details);
    assert_eq!(state.activity_limit("activity:t:1"), ACTIVITY_PAGE_SIZE);
}

fn tool(seq: u64, kind: &str, status: &str, title: &str, location: Option<&str>) -> TurnItem {
    TurnItem::ToolCall(Box::new(ToolCallView {
        seq,
        title: title.into(),
        name: Some(kind.into()),
        kind: kind.into(),
        status: status.into(),
        took: None,
        input: Vec::new(),
        cwd: None,
        locations: location.map(|p| vec![p.to_owned()]).unwrap_or_default(),
        diffs: Vec::new(),
        output: None,
        withheld: Vec::new(),
    }))
}

#[test]
fn consecutive_tool_calls_group_and_summarize_without_losing_failures() {
    let items = vec![
        message(0, "userMessage"),
        tool(1, "read", "completed", "File src/a.rs", Some("src/a.rs")),
        tool(2, "read", "completed", "File src/b.rs", Some("src/b.rs")),
        tool(3, "execute", "failed", "cargo test", None),
        message(4, "agentMessage"),
        tool(5, "edit", "completed", "File src/a.rs", Some("src/a.rs")),
    ];
    let grouped = blocks(&items);
    assert_eq!(grouped.len(), 4);
    assert!(matches!(grouped[0], TurnBlock::Message(_)));
    let TurnBlock::Activity { first_seq, items } = grouped[1] else {
        panic!("expected activity block");
    };
    assert_eq!(first_seq, 1);
    assert_eq!(items.len(), 3);
    let summary = summarize_activity(items);
    assert_eq!(summary.total, 3);
    assert_eq!(summary.failed, 1);
    assert_eq!(summary.withheld, 0);
    assert_eq!(summary.by_verb, vec![("read", 2), ("ran", 1)]);
    assert_eq!(summary.files, vec!["a.rs", "b.rs"]);

    let TurnItem::ToolCall(failed) = &items[2] else {
        panic!("expected tool call");
    };
    assert!(failed.default_open());
    let TurnItem::ToolCall(read) = &items[0] else {
        panic!("expected tool call");
    };
    assert!(!read.default_open());
    assert_eq!(read.compact_label(), "src/a.rs");

    // When a title is withheld and name only repeats the verb, prefer the public location
    // basename rather than rendering "Read read".
    let mut withheld_read = read.as_ref().clone();
    withheld_read.withheld = vec!["title".into()];
    assert_eq!(withheld_read.compact_label(), "a.rs");
    withheld_read.locations.clear();
    assert_eq!(withheld_read.compact_label(), "(title withheld)");
}

#[test]
fn a_unified_patch_splits_into_its_file_sections() {
    let patch = concat!(
        "diff --git a/one.mjs b/one.mjs\n",
        "--- a/one.mjs\n",
        "+++ b/one.mjs\n",
        "@@ -1 +1 @@\n",
        "-old\n",
        "+new\n",
        "diff --git a/two.mjs b/two.mjs\n",
        "--- a/two.mjs\n",
        "+++ b/two.mjs\n",
        "@@ -1 +1 @@\n",
        "-a\n",
        "+b\n",
    );
    let files = patch_files(patch);
    assert_eq!(
        files
            .iter()
            .map(|file| file.path.as_str())
            .collect::<Vec<_>>(),
        ["one.mjs", "two.mjs"]
    );
    assert!(
        files[0]
            .text
            .starts_with("diff --git a/one.mjs b/one.mjs\n")
    );
    assert!(files[1].text.ends_with("-a\n+b\n"));
    assert_eq!(
        patch_files("@@ -1 +1 @@\n-a\n+b\n")[0].path.as_str(),
        "Patch"
    );
    assert!(patch_files("").is_empty());
}

fn message(seq: u64, kind: &str) -> TurnItem {
    TurnItem::Message(MessageView {
        seq,
        kind: kind.into(),
        text: String::new(),
    })
}

#[test]
fn an_intent_heads_what_follows_it_up_to_the_next() {
    let shape = |kinds: &[&str]| -> Vec<(Option<u64>, usize)> {
        let items: Vec<_> = (0..)
            .zip(kinds)
            .map(|(seq, kind)| message(seq, kind))
            .collect();
        sections(&items)
            .iter()
            .map(|section| (section.intent.map(|intent| intent.seq), section.items.len()))
            .collect()
    };
    let (user, agent, intent) = ("userMessage", "agentMessage", "intent");
    assert_eq!(shape(&[]), []);
    assert_eq!(shape(&[user, agent]), [(None, 2)]);
    assert_eq!(
        shape(&[user, intent, agent, agent, intent, intent, agent]),
        [(None, 1), (Some(1), 2), (Some(4), 0), (Some(5), 1)]
    );
    assert_eq!(shape(&[intent]), [(Some(0), 0)]);
}

#[test]
fn a_tools_input_reads_by_field_with_its_text_unescaped() {
    let field = |name: &str, text: &str| InputField {
        name: name.into(),
        text: text.into(),
    };
    assert_eq!(
        input_fields(r#"{"command":"printf \"a\\n\"","timeout":1.5}"#),
        [field("command", r#"printf "a\n""#), field("timeout", "1.5")]
    );
    assert_eq!(input_fields("[1]"), [field("", "[\n  1\n]")]);
    assert_eq!(input_fields("not json"), [field("", "not json")]);
}

#[test]
fn a_time_is_shown_to_the_minute_in_utc() {
    for (at, shown) in [
        ("2026-12-23T23:51:36.123456789Z", "23 Dec 2026, 23:51 UTC"),
        ("2026-12-24T02:52:19+03:00", "23 Dec 2026, 23:52 UTC"),
        ("yesterday", "yesterday"),
    ] {
        assert_eq!(super::when(at), shown);
    }
}

#[test]
fn a_duration_needs_both_times() {
    let took = |ended| super::took(Some("2026-12-21T10:00:00.5Z"), ended);
    assert_eq!(took(Some("2026-12-21T10:00:00.9Z")).unwrap(), "under 1 s");
    assert_eq!(took(Some("2026-12-21T10:01:05.5Z")).unwrap(), "1 min 5 s");
    assert_eq!(took(Some("2026-12-21T12:01:05.5Z")).unwrap(), "2 h 1 min");
    assert_eq!(took(None), None);
    assert_eq!(took(Some("2026-12-21T09:00:00Z")), None);
}
