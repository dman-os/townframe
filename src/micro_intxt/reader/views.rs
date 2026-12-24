//! Presentational views for the read-only session reader.
//!
//! Layout and surface hierarchy follow the claytxt design language (ADR 057): semantic `--ct-*`
//! tokens via `styles.css`, no nested card borders, status-only chips, rendered Markdown with
//! inert authored links, and Pierre diff views for both committed and tool-reported patches.

use super::diff;
use super::diff::PatchDiff;
use super::markdown;
use crate::reader_state::AuthoredLink;
use crate::reader_state::CommitView;
use crate::reader_state::EntryView;
use crate::reader_state::Event;
use crate::reader_state::IntxtSummary;
use crate::reader_state::LoadedIntxt;
use crate::reader_state::MessageView;
use crate::reader_state::OpenIntxt;
use crate::reader_state::ReaderSection;
use crate::reader_state::ReaderState;
use crate::reader_state::Section;
use crate::reader_state::SessionView;
use crate::reader_state::SourceRecord;
use crate::reader_state::ToolCallView;
use crate::reader_state::TurnItem;
use crate::reader_state::TurnView;
use crate::reader_state::patch_files;
use crate::reader_state::sections;
use crate::reader_state::withheld_part;
use crate::state::Notice;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonSize;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::CardHeader;
use clay_dioxus_kit::Chip;
use clay_dioxus_kit::Separator;
use clay_dioxus_kit::Status;
use clay_dioxus_kit::TabItem;
use clay_dioxus_kit::TabPanel;
use clay_dioxus_kit::Tabs;
use dioxus::prelude::*;
use pierre_diffs_dioxus::DiffStyle;

pub(super) fn alert(notice: Notice) -> Element {
    rsx! {
        Alert { status: notice.status, title: notice.title, "{notice.message}" }
    }
}

/// The intxts shared with intxt in the node's granted drawer scope.
pub(super) fn list_page(state: &ReaderState, send: Callback<Event>) -> Element {
    let busy = state.busy();
    rsx! {
        match &state.listing {
            None => rsx! { p { role: "status", class: "ct-intxt-note", "Reading the intxts shared with Intxt…" } },
            Some(Err(notice)) => alert(*notice),
            Some(Ok(items)) if items.is_empty() => rsx! {
                Card { CardContent {
                    div { class: "ct-intxt-tight",
                        h3 { class: "ct-intxt-heading", "No shared intxts here yet" }
                        p { class: "ct-intxt-note", "Open Settings, then Node access. Under dayframe.intxt, check that the three intxt reads and the one drawer you joined are granted. If they are, its intxts may still be on their way: refresh in a moment." }
                    }
                } }
            },
            Some(Ok(items)) => rsx! {
                div { class: "ct-intxt-stack",
                    p { class: "ct-intxt-note",
                        "Ordinary Cabinet documents in drawers shared with you. Intxt keeps no copy of its own: "
                        "it reads the drawers you granted it, through this device's node, read-only."
                    }
                    ul { class: "ct-intxt-list", "aria-label": "Shared intxts",
                        for row in items {
                            li { key: "{row.index}", {intxt_row(row, busy, send)} }
                        }
                    }
                }
            },
        }
    }
}

fn intxt_row(row: &IntxtSummary, busy: bool, send: Callback<Event>) -> Element {
    let index = row.index.clone();
    let label = format!("Open intxt {}", row.title);
    rsx! {
        Card { CardContent {
            div { class: "ct-intxt-tight",
                div { class: "ct-intxt-spread",
                    h3 { class: "ct-intxt-heading", "{row.title}" }
                    Button {
                        variant: ButtonVariant::Secondary,
                        size: ButtonSize::Sm,
                        label,
                        disabled: busy,
                        onclick: move |()| send.call(Event::Open(index.clone())),
                        "Open"
                    }
                }
                if let Some(description) = &row.description {
                    p { class: "ct-intxt-note", "{description}" }
                }
                div { class: "ct-intxt-meta",
                    span { "Shared with you" }
                    span { "·" }
                    span { "Read only" }
                    span { "·" }
                    span { class: "ct-intxt-mono", "Drawer {row.drawer}" }
                }
            }
        } }
    }
}

pub(super) fn open_page(state: &ReaderState, open: &OpenIntxt, send: Callback<Event>) -> Element {
    let title = &open.summary.title;
    match &open.loaded {
        None => rsx! { p { role: "status", class: "ct-intxt-note", "Reading {title}…" } },
        Some(Err(notice)) => alert(*notice),
        Some(Ok(loaded)) => loaded_page(state, loaded, send),
    }
}

fn loaded_page(state: &ReaderState, loaded: &LoadedIntxt, send: Callback<Event>) -> Element {
    let toggle_label = if state.show_source {
        "Hide source"
    } else {
        "View source"
    };
    let stats = summary_stats(&loaded.entries);
    let has_diffs = has_any_diff(&loaded.entries);
    let has_session = loaded
        .entries
        .iter()
        .any(|entry| matches!(entry, EntryView::Session(_)));
    let has_commit = loaded
        .entries
        .iter()
        .any(|entry| matches!(entry, EntryView::Commit(_)));
    let description = loaded.summary.description.as_deref().map(markdown::parse);
    let source = state.show_source.then(|| {
        let records =
            serde_json::Value::Array(loaded.source.iter().map(SourceRecord::json).collect());
        serde_json::to_string_pretty(&records).unwrap_or_else(|_| "[]".into())
    });

    rsx! {
        Card { CardContent {
            div { class: "ct-intxt-stack",
                div { class: "ct-intxt-spread",
                    h2 { class: "ct-intxt-title", "{loaded.summary.title}" }
                    div { class: "ct-intxt-row",
                        if has_diffs {
                            Button {
                                variant: ButtonVariant::Ghost,
                                size: ButtonSize::Sm,
                                pressed: Some(state.diff_style == DiffStyle::Unified),
                                label: "Show unified diffs",
                                onclick: move |()| send.call(Event::SetDiffStyle(DiffStyle::Unified)),
                                "Unified"
                            }
                            Button {
                                variant: ButtonVariant::Ghost,
                                size: ButtonSize::Sm,
                                pressed: Some(state.diff_style == DiffStyle::Split),
                                label: "Show split diffs",
                                onclick: move |()| send.call(Event::SetDiffStyle(DiffStyle::Split)),
                                "Split"
                            }
                        }
                        Button {
                            variant: ButtonVariant::Secondary,
                            size: ButtonSize::Sm,
                            pressed: Some(state.show_source),
                            label: toggle_label,
                            onclick: move |()| send.call(Event::ToggleSource),
                            if state.show_source { "Hide source" } else { "View source" }
                        }
                    }
                }
                if let Some(parsed) = &description {
                    {markdown::render_blocks(&parsed.blocks)}
                    {authored_links_list(&parsed.links)}
                }
                div { class: "ct-intxt-meta",
                    span { "In drawer " span { class: "ct-intxt-mono", "{loaded.summary.drawer}" } }
                    span { "·" }
                    span { "Shared with you, read only" }
                    span { "·" }
                    span { "On this device" }
                    span { "·" }
                    span { "{loaded.source.len()} records" }
                    for stat in &stats {
                        span { "·" }
                        span { "{stat}" }
                    }
                }
            }
        } }
        if let Some(source) = source {
            Card { CardContent {
                div { class: "ct-intxt-tight",
                    h3 { class: "ct-intxt-heading", "Source" }
                    p { class: "ct-intxt-note",
                        "The raw records behind this page: ordinary documents in this drawer, exactly as this device's node served them. "
                        "Any other tool can read the same datums and project them differently; this reader is one view of them."
                    }
                    div { class: "ct-intxt-links",
                        small { "Documents in this intxt:" }
                        ul {
                            for (doc, line) in source_index(&loaded.source) {
                                li { span { class: "ct-intxt-mono", "{doc} — {line}" } }
                            }
                        }
                    }
                    pre { class: "ct-intxt-well", "{source}" }
                }
            } }
        }
        if !loaded.gaps.is_empty() {
            Card { status: Some(Status::Warning),
                CardHeader {
                    h3 { class: "ct-intxt-heading", "Not shown" }
                }
                CardContent {
                    ul { class: "ct-intxt-tight",
                        for gap in &loaded.gaps {
                            li { class: "ct-intxt-note", "{gap}" }
                        }
                    }
                }
            }
        }
        if has_session && has_commit {
            Tabs {
                items: vec![
                    TabItem::new("all", "All"),
                    TabItem::new("session", "Session"),
                    TabItem::new("changes", "Changes"),
                ],
                value: state.section.as_str().to_owned(),
                on_value_change: move |next: String| {
                    send.call(Event::SelectSection(ReaderSection::from_str(&next)))
                },
                label: "Intxt sections".to_owned(),
                TabPanel { value: "all".to_owned(),
                    div { class: "ct-intxt-stack",
                        {render_entries(&loaded.entries, ReaderSection::All, state, send)}
                    }
                }
                TabPanel { value: "session".to_owned(),
                    div { class: "ct-intxt-stack",
                        {render_entries(&loaded.entries, ReaderSection::Session, state, send)}
                    }
                }
                TabPanel { value: "changes".to_owned(),
                    div { class: "ct-intxt-stack",
                        {render_entries(&loaded.entries, ReaderSection::Changes, state, send)}
                    }
                }
            }
        } else {
            div { class: "ct-intxt-stack",
                {render_entries(&loaded.entries, ReaderSection::All, state, send)}
            }
        }
    }
}

fn render_entries(
    entries: &[EntryView],
    section: ReaderSection,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let visible = entries.iter().filter(|entry| {
        matches!(
            (section, entry),
            (ReaderSection::All, _)
                | (ReaderSection::Session, EntryView::Session(_))
                | (ReaderSection::Changes, EntryView::Commit(_))
        )
    });
    rsx! {
        for entry in visible {
            {match entry {
                EntryView::Session(session) => session_card(session, state, send),
                EntryView::Commit(commit) => commit_card(commit, state, send),
            }}
        }
    }
}

/// The documents behind the source, in the order the node served their first record, each with
/// the datum keys it holds. The index is the drawer-local face of the intxt: nothing here is
/// intxt-private storage, so another tool opening the same drawer sees the same documents.
fn source_index(records: &[SourceRecord]) -> Vec<(String, String)> {
    let mut documents: Vec<(String, Vec<String>)> = Vec::new();
    for record in records {
        match documents.iter_mut().find(|(doc, _)| doc == &record.doc) {
            Some((_, datums)) if datums.contains(&record.datum) => {}
            Some((_, datums)) => datums.push(record.datum.clone()),
            None => documents.push((record.doc.clone(), vec![record.datum.clone()])),
        }
    }
    documents
        .into_iter()
        .map(|(doc, datums)| (doc, datums.join(", ")))
        .collect()
}

fn plural(count: usize, one: &str, many: &str) -> String {
    if count == 1 {
        format!("1 {one}")
    } else {
        format!("{count} {many}")
    }
}

fn has_any_diff(entries: &[EntryView]) -> bool {
    entries.iter().any(|entry| match entry {
        EntryView::Commit(commit) => commit.patch.is_some(),
        EntryView::Session(session) => session.turns.iter().any(|turn| {
            turn.items
                .iter()
                .any(|item| matches!(item, TurnItem::ToolCall(call) if !call.diffs.is_empty()))
        }),
    })
}

fn summary_stats(entries: &[EntryView]) -> Vec<String> {
    let mut turns = 0usize;
    let mut tools = 0usize;
    let mut commits = 0usize;
    let mut files = 0usize;
    for entry in entries {
        match entry {
            EntryView::Session(session) => {
                turns += session.turns.len();
                for turn in &session.turns {
                    tools += turn
                        .items
                        .iter()
                        .filter(|item| matches!(item, TurnItem::ToolCall(_)))
                        .count();
                }
            }
            EntryView::Commit(commit) => {
                commits += commit.commits.len().max(1);
                if let Some(patch) = &commit.patch {
                    files += patch_files(patch).len();
                }
            }
        }
    }
    let mut stats = Vec::new();
    if turns > 0 {
        stats.push(plural(turns, "turn", "turns"));
    }
    if tools > 0 {
        stats.push(plural(tools, "tool call", "tool calls"));
    }
    if commits > 0 {
        stats.push(plural(commits, "commit", "commits"));
    }
    if files > 0 {
        stats.push(plural(files, "file changed", "files changed"));
    }
    stats
}

/// The line that tells a reader something was left out on purpose, and that it is not a fault of
/// the page or of the recording.
fn withheld_note(withheld: &[String]) -> Element {
    if withheld.is_empty() {
        return rsx! {};
    }
    let parts = withheld
        .iter()
        .map(|part| withheld_part(part))
        .collect::<Vec<_>>()
        .join(", ");
    rsx! { p { role: "note", class: "ct-intxt-note", "Withheld by the author: {parts}." } }
}

fn authored_links_list(links: &[AuthoredLink]) -> Element {
    if links.is_empty() {
        return rsx! {};
    }
    rsx! {
        div { class: "ct-intxt-links",
            small { "Links written in this message (not opened):" }
            ul {
                for link in links {
                    li { span { class: "ct-intxt-mono", "{link.label} → {link.target}" } }
                }
            }
        }
    }
}

fn session_card(session: &SessionView, state: &ReaderState, send: Callback<Event>) -> Element {
    rsx! {
        Card { CardContent {
            div { class: "ct-intxt-stack",
                div { class: "ct-intxt-tight",
                    div { class: "ct-intxt-spread",
                        div { class: "ct-intxt-row",
                            h3 { class: "ct-intxt-heading", "Agent session" }
                            if let Some(title) = &session.title {
                                span { class: "ct-intxt-note", "· {title}" }
                            }
                        }
                        div { class: "ct-intxt-meta",
                            span { "{session.harness}" }
                            span { "·" }
                            span { class: "ct-intxt-mono", "{session.session_id}" }
                        }
                    }
                    div { class: "ct-intxt-meta",
                        span {
                            "Working directory "
                            code { class: "ct-intxt-mono", "{session.cwd}" }
                        }
                        if !session.additional_directories.is_empty() {
                            span { "· Additional directories: {session.additional_directories.join(\", \")}" }
                        }
                    }
                    {withheld_note(&session.withheld)}
                }
                for (index, turn) in session.turns.iter().enumerate() {
                    if index > 0 {
                        Separator { decorative: true }
                    }
                    {turn_card(turn, state, send)}
                }
            }
        } }
    }
}

fn turn_card(turn: &TurnView, state: &ReaderState, send: Callback<Event>) -> Element {
    rsx! {
        section { class: "ct-intxt-stack",
            div { class: "ct-intxt-tight",
                div { class: "ct-intxt-spread",
                    div { class: "ct-intxt-row",
                        h4 { class: "ct-intxt-heading", "Turn {turn.seq + 1}" }
                        // `end_turn` is how a turn ends when nothing went wrong.
                        if let Some(stop) = turn.stop_reason.as_ref().filter(|stop| *stop != "end_turn") {
                            if let Some(status) = stop_status(stop) {
                                Chip { label: stop.clone(), status: Some(status) }
                            } else {
                                span { class: "ct-intxt-note", "{stop}" }
                            }
                        }
                    }
                    small { class: "ct-intxt-note",
                        "{turn.at}"
                        if let Some(took) = &turn.took { " · took {took}" }
                    }
                }
                for model in &turn.models {
                    small { class: "ct-intxt-note ct-intxt-mono", "{model}" }
                }
                if let Some(parent) = &turn.parent_turn {
                    small { class: "ct-intxt-note", "Follows turn {parent}" }
                }
                {withheld_note(&turn.withheld)}
            }
            for section in sections(&turn.items) {
                {section_view(&section, &turn.id, state, send)}
            }
        }
    }
}

fn stop_status(stop: &str) -> Option<Status> {
    match stop {
        "cancelled" | "error" | "refusal" => Some(Status::Danger),
        "max_tokens" | "max_turn_requests" => Some(Status::Warning),
        _ => None,
    }
}

/// One stated intent as a heading that opens onto what the agent did under it, or the items that
/// came before any.
fn section_view(
    section: &Section<'_>,
    turn_id: &str,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let items = section.items.iter().map(|item| match item {
        TurnItem::Message(message) => message_view(message),
        TurnItem::ToolCall(call) => tool_call_view(call, turn_id, state, send),
    });
    let Some(intent) = section.intent else {
        return rsx! { {items} };
    };
    let key = format!("intent:{turn_id}:{}", intent.seq);
    let expanded = state.is_expanded(&key, true);
    let steps = plural(section.items.len(), "step", "steps");
    let label = format!(
        "{} the {steps} under: {}",
        if expanded { "Hide" } else { "Show" },
        intent.text,
    );
    rsx! {
        Separator { decorative: true }
        section { class: "ct-intxt-intent",
            div { class: "ct-intxt-spread",
                span { class: "ct-intxt-kicker", "Agent's stated intent" }
                if !section.items.is_empty() {
                    Button {
                        variant: ButtonVariant::Ghost,
                        size: ButtonSize::Sm,
                        label,
                        onclick: move |()| send.call(Event::ToggleDetails(key.clone())),
                        if expanded { "Hide {steps}" } else { "Show {steps}" }
                    }
                }
            }
            h5 { class: "ct-intxt-heading", "{intent.text}" }
            if expanded {
                div { class: "ct-intxt-stack", {items} }
            }
        }
    }
}

fn message_label(kind: &str) -> &str {
    match kind {
        "userMessage" => "User",
        "agentMessage" => "Agent",
        "agentThought" => "Thought",
        "intent" => "Agent's stated intent",
        "notification" => "Notification",
        "localCommand" => "Local command",
        "interrupt" => "Interrupt",
        "spawnPrompt" => "Spawn prompt",
        "meta" => "Meta",
        "crossSession" => "Cross session",
        "compactionSummary" => "Compaction summary",
        other => other,
    }
}

fn message_view(message: &MessageView) -> Element {
    let parsed = markdown::parse(&message.text);
    let container = if message.kind == "userMessage" {
        "ct-intxt-prompt"
    } else {
        "ct-intxt-message"
    };
    rsx! {
        div { class: container,
            span { class: "ct-intxt-kicker", "{message_label(&message.kind)}" }
            {markdown::render_blocks(&parsed.blocks)}
            {authored_links_list(&parsed.links)}
        }
    }
}

fn tool_status(status: &str) -> Option<Status> {
    match status {
        "failed" => Some(Status::Danger),
        "completed" => Some(Status::Success),
        "in_progress" | "pending" => Some(Status::Warning),
        _ => None,
    }
}

fn tool_call_view(
    call: &ToolCallView,
    turn_id: &str,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let key = format!("tool:{turn_id}:{}", call.seq);
    let expanded = state.is_expanded(&key, call.default_open());
    let has_details = call.has_details();
    let unreported = call.unreported().join(", ");
    let toggle = key.clone();
    let toggle_label = format!(
        "{} details of {}",
        if expanded { "Hide" } else { "Show" },
        call.title,
    );
    let toggle_text = if expanded {
        "Hide details".to_owned()
    } else {
        let summary = call.details_summary();
        if summary.is_empty() {
            "Show details".to_owned()
        } else {
            format!("Show {summary}")
        }
    };
    let editing = matches!(call.kind.as_str(), "edit" | "create" | "add");
    rsx! {
        div { class: "ct-intxt-tool",
            div { class: "ct-intxt-spread",
                div { class: "ct-intxt-row",
                    strong { class: "ct-intxt-tool-title", "{call.title}" }
                    if let Some(name) = call.name.as_ref().filter(|name| *name != &call.title) {
                        code { class: "ct-intxt-mono ct-intxt-note", "{name}" }
                    }
                    span { class: "ct-intxt-note", "{call.kind}" }
                    Chip { label: call.status.clone(), status: tool_status(&call.status) }
                    if let Some(took) = &call.took {
                        small { class: "ct-intxt-note", "took {took}" }
                    }
                }
                if has_details {
                    Button {
                        variant: ButtonVariant::Ghost,
                        size: ButtonSize::Sm,
                        label: toggle_label,
                        onclick: move |()| send.call(Event::ToggleDetails(toggle.clone())),
                        "{toggle_text}"
                    }
                }
            }
            if editing {
                small { class: "ct-intxt-note", "Work in progress activity; the committed change is shown separately below." }
            }
            if let Some(cwd) = &call.cwd {
                small { class: "ct-intxt-note",
                    "Working directory "
                    code { class: "ct-intxt-mono", "{cwd}" }
                }
            }
            if !call.locations.is_empty() {
                small { class: "ct-intxt-note ct-intxt-mono", "Touched {call.locations.join(\", \")}" }
            }
            {withheld_note(&call.withheld)}
            if !unreported.is_empty() {
                small { class: "ct-intxt-note", "The agent's tool reported no {unreported}." }
            }
            if expanded {
                for field in &call.input {
                    div { class: "ct-intxt-tight",
                        small { class: "ct-intxt-kicker",
                            if field.name.is_empty() { "Called with" } else { "Called with · {field.name}" }
                        }
                        pre { class: "ct-intxt-well", "{field.text}" }
                    }
                }
                if let Some(output) = &call.output {
                    div { class: "ct-intxt-tight",
                        small { class: "ct-intxt-kicker", "Result" }
                        pre { class: "ct-intxt-well", "{output}" }
                    }
                }
                for (index, diff) in call.diffs.iter().enumerate() {
                    {
                        let normalized = diff::normalize_patch(&diff.path, &diff.patch);
                        rsx! {
                            div { key: "diff-{turn_id}-{call.seq}-{index}", class: "ct-intxt-tight",
                                small { class: "ct-intxt-kicker", "Reported diff · {diff.path}" }
                                if diff.lines_unknown {
                                    small { class: "ct-intxt-note", "The agent's tool did not say where in the file this is, so the line numbers are not the file's." }
                                }
                                PatchDiff { patch: normalized, diff_style: state.diff_style }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

fn commit_card(commit: &CommitView, state: &ReaderState, send: Callback<Event>) -> Element {
    let patch_key = format!("commit:{}:patch", commit.tip);
    let patch_expanded = state.is_expanded(&patch_key, true);
    let toggle_key = patch_key.clone();
    let patch_label = if patch_expanded {
        "Hide committed patch".to_owned()
    } else {
        "Show committed patch".to_owned()
    };
    let files = commit.patch.as_deref().map(patch_files).unwrap_or_default();
    let active_file = state
        .selected_file(&commit.tip)
        .filter(|selected| files.iter().any(|file| file.path == *selected));
    let commit_tip = commit.tip.clone();

    rsx! {
        Card { CardContent {
            div { class: "ct-intxt-stack",
                div { class: "ct-intxt-spread",
                    h3 { class: "ct-intxt-heading", "Committed change" }
                    div { class: "ct-intxt-meta",
                        if let Some(repo) = &commit.repository {
                            span { "{repo}" }
                            span { "·" }
                        }
                        code { class: "ct-intxt-mono", "{short(&commit.tip)}" }
                        span { "·" }
                        if let Some(base) = &commit.base {
                            span { "from {short(base)} to {short(&commit.tip)}" }
                        } else {
                            span { class: "ct-intxt-mono", "tip {commit.tip}" }
                        }
                    }
                }
                for meta in &commit.commits {
                    div { class: "ct-intxt-prompt",
                        strong { class: "ct-intxt-mono", "{meta.sha}" }
                        pre { class: "ct-intxt-commit-msg", "{meta.message}" }
                        small { class: "ct-intxt-note", "{meta.author}" }
                        if !meta.files.is_empty() {
                            small { class: "ct-intxt-note ct-intxt-mono", "Files: {meta.files.join(\", \")}" }
                        }
                    }
                }
                if commit.patch.is_some() {
                    div { class: "ct-intxt-stack",
                        div { class: "ct-intxt-spread",
                            div { class: "ct-intxt-row",
                                strong { class: "ct-intxt-heading", "Patch" }
                                if !files.is_empty() {
                                    small { class: "ct-intxt-note", "{plural(files.len(), \"file\", \"files\")}" }
                                }
                            }
                            Button {
                                variant: ButtonVariant::Ghost,
                                size: ButtonSize::Sm,
                                label: patch_label,
                                onclick: move |()| send.call(Event::ToggleDetails(toggle_key.clone())),
                                if patch_expanded { "Hide patch" } else { "Show patch" }
                            }
                        }
                        if patch_expanded {
                            if files.len() > 1 {
                                div { class: "ct-intxt-file-nav", role: "group", "aria-label": "Filter patch files",
                                    {
                                        let tip = commit_tip.clone();
                                        rsx! {
                                            Chip {
                                                label: format!("All files ({})", files.len()),
                                                selected: Some(active_file.is_none()),
                                                on_toggle: move |_: bool| send.call(Event::SelectFile {
                                                    commit: tip.clone(),
                                                    file: None,
                                                }),
                                            }
                                        }
                                    }
                                    for file in &files {
                                        {
                                            let path = file.path.clone();
                                            let tip = commit_tip.clone();
                                            let is_selected = active_file == Some(file.path.as_str());
                                            rsx! {
                                                Chip {
                                                    key: "nav-{commit_tip}-{file.path}",
                                                    label: file.path.clone(),
                                                    selected: Some(is_selected),
                                                    on_toggle: move |on: bool| send.call(Event::SelectFile {
                                                        commit: tip.clone(),
                                                        file: on.then(|| path.clone()),
                                                    }),
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            for file in files.iter().filter(|file| active_file.is_none_or(|selected| file.path == selected)) {
                                div { key: "patch-{commit.tip}-{file.path}", class: "ct-intxt-tight",
                                    h4 { class: "ct-intxt-kicker ct-intxt-mono", "{file.path}" }
                                    PatchDiff { patch: file.text.clone(), diff_style: state.diff_style }
                                }
                            }
                        }
                    }
                } else if let Some(note) = &commit.patch_note {
                    p { role: "note", class: "ct-intxt-note", "{note}" }
                }
            }
        } }
    }
}
