//! Presentational views for the read-only session reader.
//!
//! Layout separates five layers using claytxt's semantic tokens (`styles.css`):
//! 1. Description (title, author summary, publication scope line)
//! 2. Metadata / provenance (tucked behind `Details`, plus raw `View source`)
//! 3. Structure (quiet turn markers and `Intent` chapter headings)
//! 4. Content (user request behind a left rule, agent replies and commit messages on the open sheet)
//! 5. Activity (dense, unboxed, collapsible tool runs; only failures start open)

use super::diff;
use super::diff::PatchDiff;
use super::markdown;
use crate::reader_state::ActivitySummary;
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
use crate::reader_state::TurnBlock;
use crate::reader_state::TurnItem;
use crate::reader_state::TurnView;
use crate::reader_state::blocks;
use crate::reader_state::patch_files;
use crate::reader_state::sections;
use crate::reader_state::summarize_activity;
use crate::reader_state::total_withheld;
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
                div { class: "ct-intxt-tight",
                    h3 { class: "ct-intxt-heading", "No shared intxts here yet" }
                    p { class: "ct-intxt-note", "Open Settings, then Node access. Under dayframe.intxt, check that the three intxt reads and the one drawer you joined are granted. If they are, its intxts may still be on their way: refresh in a moment." }
                }
            },
            Some(Ok(items)) => rsx! {
                div { class: "ct-intxt-stack",
                    p { class: "ct-intxt-note",
                        "Ordinary Cabinet documents in drawers shared with you. Intxt keeps no copy of its own: "
                        "it reads the drawers you granted it, through this device's node, read-only."
                    }
                    ul { class: "ct-intxt-list", "aria-label": "Shared intxts",
                        for row in items {
                            li { key: "{row.index}", class: "ct-intxt-list-item", {intxt_row(row, busy, send)} }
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
    let drawer = short_id(&row.drawer);
    let description = row.description.as_deref().map(markdown::parse);
    rsx! {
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
        if let Some(parsed) = &description {
            div { class: "ct-intxt-summary",
                {markdown::render_blocks(&parsed.blocks)}
            }
        }
        div { class: "ct-intxt-meta",
            span { "Shared with you" }
            span { "·" }
            span { "Read only" }
            span { "·" }
            span { class: "ct-intxt-mono", "Drawer {drawer}" }
        }
    }
}

pub(super) fn open_page(
    state: &ReaderState,
    open: &OpenIntxt,
    send: Callback<Event>,
    addressed: bool,
) -> Element {
    let title = &open.summary.title;
    match &open.loaded {
        None => rsx! {
            div { class: "ct-intxt-spread",
                p { role: "status", class: "ct-intxt-note", "Reading {title}…" }
                if addressed {
                    {refresh_button(state, send)}
                }
            }
        },
        Some(Err(notice)) => rsx! {
            div { class: "ct-intxt-stack",
                if addressed {
                    div { class: "ct-intxt-row",
                        {refresh_button(state, send)}
                    }
                }
                {alert(*notice)}
            }
        },
        Some(Ok(loaded)) => loaded_page(state, loaded, send, addressed),
    }
}

/// The embedded page's Refresh button: the standalone panel has it in its own app bar.
fn refresh_button(state: &ReaderState, send: Callback<Event>) -> Element {
    rsx! {
        Button {
            variant: ButtonVariant::Secondary,
            size: ButtonSize::Sm,
            label: "Refresh this intxt",
            disabled: state.busy(),
            onclick: move |()| send.call(Event::Refresh),
            "Refresh"
        }
    }
}

fn loaded_page(
    state: &ReaderState,
    loaded: &LoadedIntxt,
    send: Callback<Event>,
    addressed: bool,
) -> Element {
    let source_label = if state.show_source {
        "Hide source"
    } else {
        "View source"
    };
    let details_label = if state.show_details {
        "Hide details"
    } else {
        "Show details"
    };
    let withheld_total = total_withheld(&loaded.entries);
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
    let short_drawer = short_id(&loaded.summary.drawer);
    let record_count = plural(loaded.source.len(), "record", "records");

    rsx! {
        header { class: "ct-intxt-header",
            div { class: "ct-intxt-spread",
                h2 { class: "ct-intxt-title", "{loaded.summary.title}" }
                div { class: "ct-intxt-row",
                    if addressed {
                        {refresh_button(state, send)}
                    }
                    Button {
                        variant: ButtonVariant::Ghost,
                        size: ButtonSize::Sm,
                        pressed: Some(state.show_details),
                        label: details_label,
                        onclick: move |()| send.call(Event::ToggleMetadata),
                        if state.show_details { "Hide details" } else { "Details" }
                    }
                    Button {
                        variant: ButtonVariant::Secondary,
                        size: ButtonSize::Sm,
                        pressed: Some(state.show_source),
                        label: source_label,
                        onclick: move |()| send.call(Event::ToggleSource),
                        if state.show_source { "Hide source" } else { "View source" }
                    }
                }
            }
            if let Some(parsed) = &description {
                div { class: "ct-intxt-summary",
                    {markdown::render_blocks(&parsed.blocks)}
                    {authored_links_list(&parsed.links)}
                }
            }
            div { class: "ct-intxt-meta",
                if withheld_total > 0 {
                    span { "Published excerpt ({plural(withheld_total, \"part\", \"parts\")} withheld)" }
                } else {
                    span { "Published record" }
                }
                span { "·" }
                if !short_drawer.is_empty() {
                    span { "Drawer " span { class: "ct-intxt-mono", "{short_drawer}" } }
                    span { "·" }
                }
                span { "Read only, on this device" }
                span { "·" }
                span { "{record_count}" }
            }
        }
        if state.show_details {
            {details_panel(loaded)}
        }
        if let Some(source) = source {
            section { class: "ct-intxt-source",
                div { class: "ct-intxt-tight",
                    h3 { class: "ct-intxt-heading", "Source" }
                    p { class: "ct-intxt-note",
                        "The raw records behind this page: ordinary documents in this drawer, exactly as this device's node served them. "
                        "Any other tool can read the same datums and project them differently; this reader is one view of them."
                    }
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
                    TabItem::new("story", "Story"),
                    TabItem::new("changes", "Changes"),
                ],
                value: state.section.as_str().to_owned(),
                on_value_change: move |next: String| {
                    send.call(Event::SelectSection(ReaderSection::from_str(&next)))
                },
                label: "Intxt sections".to_owned(),
                TabPanel { value: "story".to_owned(),
                    div { class: "ct-intxt-stack",
                        {render_entries(&loaded.entries, ReaderSection::Story, state, send)}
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
                {render_entries(&loaded.entries, ReaderSection::Story, state, send)}
            }
        }
    }
}

/// Secondary provenance metadata: drawer id, sharing state, session ids, harness, model, tokens,
/// working directory, timestamps and withheld fields. Kept out of the reading spine.
fn details_panel(loaded: &LoadedIntxt) -> Element {
    rsx! {
        dl { class: "ct-intxt-details", "aria-label": "Intxt details",
            if !loaded.summary.drawer.is_empty() {
                dt { "Drawer" }
                dd { class: "ct-intxt-mono", "{loaded.summary.drawer}" }
            }
            dt { "Access" }
            dd { "Shared with you, read only · offline copy on this device" }
            dt { "Records" }
            dd { "{loaded.source.len()}" }
            for entry in &loaded.entries {
                {match entry {
                    EntryView::Session(session) => rsx! {
                        dt { "Session" }
                        dd {
                            if let Some(title) = &session.title {
                                span { "{title} · " }
                            }
                            span { "{session.harness} · " }
                            span { class: "ct-intxt-mono", "{session.session_id}" }
                        }
                        dt { "Working directory" }
                        dd {
                            code { class: "ct-intxt-mono", "{session.cwd}" }
                            if !session.additional_directories.is_empty() {
                                span { " · additional: {session.additional_directories.join(\", \")}" }
                            }
                        }
                        if !session.withheld.is_empty() {
                            dt { "Withheld (session)" }
                            dd { "{withheld_list(&session.withheld)}" }
                        }
                        for turn in &session.turns {
                            dt { "Turn {turn.seq + 1}" }
                            dd {
                                span { "{turn.at}" }
                                if let Some(took) = &turn.took { span { " · took {took}" } }
                                for model in &turn.models {
                                    span { class: "ct-intxt-mono", " · {model}" }
                                }
                                if let Some(parent) = &turn.parent_turn {
                                    span { " · follows turn {parent}" }
                                }
                                if !turn.withheld.is_empty() {
                                    span { " · withheld: {withheld_list(&turn.withheld)}" }
                                }
                            }
                        }
                    },
                    EntryView::Commit(commit) => rsx! {
                        dt { "Git range" }
                        dd {
                            if let Some(repo) = &commit.repository {
                                span { "{repo} · " }
                            }
                            if let Some(base) = &commit.base {
                                span { class: "ct-intxt-mono", "{short(base)}..{short(&commit.tip)}" }
                            } else {
                                span { class: "ct-intxt-mono", "{short(&commit.tip)}" }
                            }
                        }
                    },
                }}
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
            (ReaderSection::Story, _) | (ReaderSection::Changes, EntryView::Commit(_))
        )
    });
    rsx! {
        for entry in visible {
            {match entry {
                EntryView::Session(session) => session_view(session, state, send),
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

fn short(sha: &str) -> &str {
    sha.get(..7).unwrap_or(sha)
}

fn short_id(id: &str) -> String {
    if id.len() > 12 {
        format!("{}…", &id[..8])
    } else {
        id.to_owned()
    }
}

fn withheld_list(withheld: &[String]) -> String {
    withheld
        .iter()
        .map(|part| withheld_part(part))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The line that tells a reader something was left out on purpose, and that it is not a fault of
/// the page or of the recording.
fn withheld_note(withheld: &[String]) -> Element {
    if withheld.is_empty() {
        return rsx! {};
    }
    let parts = withheld_list(withheld);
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

fn session_view(session: &SessionView, state: &ReaderState, send: Callback<Event>) -> Element {
    let show_turn_head = session.turns.len() > 1;
    rsx! {
        div { class: "ct-intxt-stack",
            for turn in &session.turns {
                {turn_view(turn, show_turn_head, state, send)}
            }
        }
    }
}

fn turn_view(
    turn: &TurnView,
    always_head: bool,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let abnormal_stop = turn
        .stop_reason
        .as_ref()
        .filter(|stop| stop.as_str() != "end_turn");
    rsx! {
        section { class: "ct-intxt-turn",
            if always_head || abnormal_stop.is_some() {
                div { class: "ct-intxt-turn-head",
                    div { class: "ct-intxt-row",
                        h3 { class: "ct-intxt-turn-title", "Turn {turn.seq + 1}" }
                        if let Some(stop) = abnormal_stop {
                            if let Some(status) = stop_status(stop) {
                                Chip { label: stop.clone(), status: Some(status) }
                            } else {
                                span { class: "ct-intxt-note", "{stop}" }
                            }
                        }
                    }
                    if always_head {
                        small { class: "ct-intxt-note",
                            "{turn.at}"
                            if let Some(took) = &turn.took { " · took {took}" }
                        }
                    }
                }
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

/// One stated intent as a chapter heading over the messages and grouped activity under it.
fn section_view(
    section: &Section<'_>,
    turn_id: &str,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let content = blocks(section.items).into_iter().map(|block| match block {
        TurnBlock::Message(message) => message_view(message),
        TurnBlock::Activity { first_seq, items } => {
            activity_block_view(turn_id, first_seq, items, state, send)
        }
    });
    let Some(intent) = section.intent else {
        return rsx! { {content} };
    };
    let key = format!("intent:{turn_id}:{}", intent.seq);
    let expanded = state.is_expanded(&key, true);
    let summary = summarize_activity(section.items);
    let toggle_label = if expanded {
        format!("Hide section: {}", intent.text)
    } else {
        format!("Show section: {}", intent.text)
    };
    let count_label = if summary.total > 0 {
        plural(summary.total, "step", "steps")
    } else {
        plural(section.items.len(), "item", "items")
    };
    rsx! {
        section { class: "ct-intxt-intent",
            div { class: "ct-intxt-spread",
                span { class: "ct-intxt-kicker", "Intent" }
                if !section.items.is_empty() {
                    Button {
                        variant: ButtonVariant::Ghost,
                        size: ButtonSize::Sm,
                        label: toggle_label,
                        onclick: move |()| send.call(Event::ToggleDetails(key.clone())),
                        if expanded { "Hide" } else { "Show {count_label}" }
                    }
                }
            }
            h4 { class: "ct-intxt-intent-title", "{intent.text}" }
            if expanded {
                div { class: "ct-intxt-stack", {content} }
            }
        }
    }
}

fn message_label(kind: &str) -> &str {
    match kind {
        "userMessage" => "Asked",
        "agentMessage" => "Agent",
        "agentThought" => "Thought",
        "intent" => "Intent",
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

/// One consecutive run of tool calls: a single call renders directly as one compact row, while
/// multiple calls collapse into one summary row so a session with thousands of steps stays
/// scannable. Any failed call inside a closed run stays surfaced right below the summary row.
fn activity_block_view(
    turn_id: &str,
    first_seq: u64,
    items: &[TurnItem],
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    if items.len() == 1
        && let TurnItem::ToolCall(call) = &items[0]
    {
        return rsx! {
            div { class: "ct-intxt-activity",
                {tool_row_view(call, turn_id, state, send)}
            }
        };
    }

    let key = format!("activity:{turn_id}:{first_seq}");
    let expanded = state.is_expanded(&key, false);
    let summary = summarize_activity(items);
    let summary_text = format_activity_summary(&summary);
    let toggle_key = key.clone();
    let more_key = key.clone();
    let limit = state.activity_limit(&key);
    let remaining = items.len().saturating_sub(limit);
    let chevron = if expanded { "▾" } else { "▸" };
    let aria_label = format!(
        "{} {summary_text}",
        if expanded { "Hide" } else { "Show" }
    );

    rsx! {
        div { class: "ct-intxt-activity",
            button {
                r#type: "button",
                class: "ct-intxt-tool-toggle",
                "aria-expanded": expanded,
                "aria-label": aria_label,
                onclick: move |_| send.call(Event::ToggleDetails(toggle_key.clone())),
                span { class: "ct-intxt-chevron", "{chevron}" }
                span { class: "ct-intxt-tool-summary", "{summary_text}" }
                if summary.failed > 0 {
                    span { class: "ct-intxt-tool-flag ct-intxt-tool-flag-failed",
                        "{summary.failed} failed"
                    }
                }
                if summary.withheld > 0 {
                    span { class: "ct-intxt-tool-flag",
                        "{summary.withheld} withheld"
                    }
                }
            }
            if expanded {
                div { class: "ct-intxt-activity-list",
                    for item in items.iter().take(limit) {
                        if let TurnItem::ToolCall(call) = item {
                            {tool_row_view(call, turn_id, state, send)}
                        }
                    }
                    if remaining > 0 {
                        div { class: "ct-intxt-more",
                            Button {
                                variant: ButtonVariant::Ghost,
                                size: ButtonSize::Sm,
                                label: format!("Show {remaining} more steps"),
                                onclick: move |()| send.call(Event::ShowMore(more_key.clone())),
                                "Show {remaining} more"
                            }
                        }
                    }
                }
            } else if summary.failed > 0 {
                // Keep failures visible even while the surrounding routine calls stay folded.
                div { class: "ct-intxt-activity-list",
                    for item in items {
                        if let TurnItem::ToolCall(call) = item {
                            if call.is_failed() {
                                {tool_row_view(call, turn_id, state, send)}
                            }
                        }
                    }
                }
            }
        }
    }
}

fn format_activity_summary(summary: &ActivitySummary) -> String {
    let steps = plural(summary.total, "step", "steps");
    let breakdown = summary
        .by_verb
        .iter()
        .map(|(verb, count)| format!("{count} {verb}"))
        .collect::<Vec<_>>()
        .join(", ");
    let mut line = if breakdown.is_empty() {
        steps
    } else {
        format!("{steps} — {breakdown}")
    };
    if !summary.files.is_empty() {
        line.push_str(&format!(" ({})", summary.files.join(", ")));
    }
    line
}

fn tool_row_view(
    call: &ToolCallView,
    turn_id: &str,
    state: &ReaderState,
    send: Callback<Event>,
) -> Element {
    let key = format!("tool:{turn_id}:{}", call.seq);
    let expanded = state.is_expanded(&key, call.default_open());
    let has_body = call.has_details()
        || !call.withheld.is_empty()
        || !call.locations.is_empty()
        || call.cwd.is_some()
        || call.took.is_some();
    let failed = call.is_failed();
    let verb = call.verb();
    let label = call.compact_label();
    let unreported = call.unreported().join(", ");
    let editing = matches!(call.kind.as_str(), "edit" | "create" | "add");
    let chevron = if expanded { "▾" } else { "▸" };
    let toggle_key = key.clone();
    let toggle_label = format!(
        "{} {verb} {label}",
        if expanded { "Hide" } else { "Show" }
    );
    let row_class = if failed {
        "ct-intxt-tool ct-intxt-tool-failed"
    } else {
        "ct-intxt-tool"
    };
    let well_class = if failed {
        "ct-intxt-well ct-intxt-well-bounded ct-intxt-well-failed"
    } else {
        "ct-intxt-well ct-intxt-well-bounded"
    };

    rsx! {
        div { class: row_class,
            if has_body {
                button {
                    r#type: "button",
                    class: "ct-intxt-tool-toggle",
                    "aria-expanded": expanded,
                    "aria-label": toggle_label,
                    onclick: move |_| send.call(Event::ToggleDetails(toggle_key.clone())),
                    span { class: "ct-intxt-chevron", "{chevron}" }
                    span { class: "ct-intxt-tool-verb", "{verb}" }
                    span { class: "ct-intxt-tool-label", "{label}" }
                    if failed {
                        span { class: "ct-intxt-tool-flag ct-intxt-tool-flag-failed", "failed" }
                    }
                    if !call.withheld.is_empty() {
                        span { class: "ct-intxt-tool-flag", "withheld" }
                    }
                }
            } else {
                div { class: "ct-intxt-tool-toggle-static",
                    span { class: "ct-intxt-chevron", "·" }
                    span { class: "ct-intxt-tool-verb", "{verb}" }
                    span { class: "ct-intxt-tool-label", "{label}" }
                }
            }
            if expanded && has_body {
                div { class: "ct-intxt-tool-body",
                    {
                        let mut meta_parts: Vec<(bool, String)> = Vec::new();
                        if let Some(name) = call.name.as_ref() {
                            meta_parts.push((true, name.clone()));
                        }
                        if let Some(took) = &call.took {
                            meta_parts.push((false, format!("took {took}")));
                        }
                        if let Some(cwd) = &call.cwd {
                            meta_parts.push((true, format!("cwd {cwd}")));
                        }
                        if !call.locations.is_empty() {
                            meta_parts.push((true, call.locations.join(", ")));
                        }
                        rsx! {
                            if !meta_parts.is_empty() {
                                div { class: "ct-intxt-meta",
                                    for (idx, (mono, text)) in meta_parts.iter().enumerate() {
                                        if idx > 0 { span { "·" } }
                                        span { class: if *mono { "ct-intxt-mono" } else { "" }, "{text}" }
                                    }
                                }
                            }
                        }
                    }
                    if editing {
                        small { class: "ct-intxt-note", "Intermediate edit; the committed change is shown separately below." }
                    }
                    {withheld_note(&call.withheld)}
                    if !unreported.is_empty() {
                        small { class: "ct-intxt-note", "The agent's tool reported no {unreported}." }
                    }
                    for field in &call.input {
                        div { class: "ct-intxt-tight",
                            small { class: "ct-intxt-kicker",
                                if field.name.is_empty() { "Input" } else { "Input · {field.name}" }
                            }
                            pre { class: "ct-intxt-well ct-intxt-well-bounded", "{field.text}" }
                        }
                    }
                    if let Some(output) = &call.output {
                        div { class: "ct-intxt-tight",
                            small { class: "ct-intxt-kicker", "Result" }
                            pre { class: well_class, "{output}" }
                        }
                    }
                    for (index, diff) in call.diffs.iter().enumerate() {
                        {
                            let normalized = diff::normalize_patch(&diff.path, &diff.patch);
                            rsx! {
                                div { key: "diff-{turn_id}-{call.seq}-{index}", class: "ct-intxt-tight",
                                    small { class: "ct-intxt-kicker", "Reported diff · {diff.path}" }
                                    if diff.lines_unknown {
                                        small { class: "ct-intxt-note", "Line numbers are not the file's." }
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
        section { class: "ct-intxt-commit",
            div { class: "ct-intxt-spread",
                h3 { class: "ct-intxt-heading", "Committed change" }
                div { class: "ct-intxt-meta",
                    if let Some(repo) = &commit.repository {
                        span { "{repo}" }
                        span { "·" }
                    }
                    if let Some(base) = &commit.base {
                        span { class: "ct-intxt-mono", "{short(base)}..{short(&commit.tip)}" }
                    } else {
                        span { class: "ct-intxt-mono", "{short(&commit.tip)}" }
                    }
                }
            }
            for meta in &commit.commits {
                div { class: "ct-intxt-commit-meta",
                    pre { class: "ct-intxt-commit-msg", "{meta.message}" }
                    div { class: "ct-intxt-meta",
                        span { class: "ct-intxt-mono", "{short(&meta.sha)}" }
                        span { "·" }
                        span { "{meta.author}" }
                    }
                    if !meta.files.is_empty() {
                        small { class: "ct-intxt-note ct-intxt-mono", "{meta.files.join(\", \")}" }
                    }
                }
            }
            if commit.patch.is_some() {
                div { class: "ct-intxt-tight",
                    div { class: "ct-intxt-spread",
                        div { class: "ct-intxt-row",
                            span { class: "ct-intxt-kicker",
                                "Patch · {plural(files.len(), \"file\", \"files\")}"
                            }
                        }
                        div { class: "ct-intxt-row",
                            if patch_expanded {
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
                                variant: ButtonVariant::Ghost,
                                size: ButtonSize::Sm,
                                label: patch_label,
                                onclick: move |()| send.call(Event::ToggleDetails(toggle_key.clone())),
                                if patch_expanded { "Hide patch" } else { "Show patch" }
                            }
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
                                PatchDiff { patch: file.text.clone(), diff_style: state.diff_style }
                            }
                        }
                    }
                }
            } else if let Some(note) = &commit.patch_note {
                p { role: "note", class: "ct-intxt-note", "{note}" }
            }
        }
    }
}
