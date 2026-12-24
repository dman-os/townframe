//! The read-only session reader as one value and one pure transition.
//!
//! Everything the session panel shows is a [`ReaderState`], and [`ReaderState::next`] is the only
//! thing that changes one: a press or an answer from the node goes in as an [`Event`], and what
//! has to be asked of the node comes out as [`Effect`]s. No transition touches a signal, a task
//! or the node, so the workflow is tested here without one.
use crate::state::Notice;
use big_cabinet_core::DocId;
use pierre_diffs_dioxus::DiffStyle;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// One intxt index a granted drawer lists, named by what its title record says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IntxtSummary {
    pub(crate) index: DocId,
    pub(crate) drawer: String,
    pub(crate) title: String,
    pub(crate) description: Option<String>,
}

/// One file section of a published unified patch. The split is over the immutable patch text
/// itself: it names files as the diff names them and never attributes a hunk to a turn.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PatchFile {
    pub(crate) path: String,
    pub(crate) text: String,
}

/// Split a unified patch at its `diff --git` sections. A patch without file headers stays one
/// unnamed section rather than disappearing.
pub(crate) fn patch_files(patch: &str) -> Vec<PatchFile> {
    let mut files = Vec::new();
    let mut current: Option<(String, String)> = None;
    for line in patch.split_inclusive('\n') {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            if let Some((path, text)) = current.take() {
                files.push(PatchFile { path, text });
            }
            let args = rest.trim_end_matches('\n');
            let path = args
                .split_once(" b/")
                .map_or(args, |(_, path)| path)
                .to_owned();
            current = Some((path, line.to_owned()));
        } else if let Some((_, text)) = current.as_mut() {
            text.push_str(line);
        } else if !line.trim().is_empty() {
            current = Some(("Patch".to_owned(), line.to_owned()));
        }
    }
    if let Some((path, text)) = current {
        files.push(PatchFile { path, text });
    }
    files
}

/// One link exactly as an agent wrote it in a message (`[label](target)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AuthoredLink {
    pub(crate) label: String,
    pub(crate) target: String,
}

/// One accepted record as the node served it, kept so a reader can inspect the source.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SourceRecord {
    pub(crate) doc: String,
    pub(crate) datum: String,
    pub(crate) authors: Vec<String>,
    pub(crate) value: Value,
}

impl SourceRecord {
    pub(crate) fn json(&self) -> Value {
        serde_json::json!({
            "doc": self.doc,
            "datum": self.datum,
            "authors": self.authors,
            "value": self.value,
        })
    }
}

/// A message inside a turn, as the harness recorded it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct MessageView {
    pub(crate) seq: u64,
    pub(crate) kind: String,
    pub(crate) text: String,
}

/// One reported change inside a tool call.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DiffView {
    pub(crate) path: String,
    pub(crate) patch: String,
    /// The patch's line numbers are not the file's: the harness did not say where the text is.
    pub(crate) lines_unknown: bool,
}

/// One named part of a tool's input, its text as it was and any other value as JSON. The name is
/// empty for an input that is not an object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InputField {
    pub(crate) name: String,
    pub(crate) text: String,
}

/// A tool's input, recorded as JSON text, by field: a command reads as the command and not as an
/// escaped string. Text that is not JSON is shown as it is.
pub(crate) fn input_fields(input: &str) -> Vec<InputField> {
    let field = |name: String, value: &Value| InputField {
        name,
        text: match value {
            Value::String(text) => text.clone(),
            other => serde_json::to_string_pretty(other).expect("a JSON value prints"),
        },
    };
    match serde_json::from_str::<Value>(input) {
        Ok(Value::Object(fields)) => fields
            .iter()
            .map(|(name, value)| field(name.clone(), value))
            .collect(),
        Ok(value) => vec![field(String::new(), &value)],
        Err(_) => vec![InputField {
            name: String::new(),
            text: input.to_owned(),
        }],
    }
}

/// How long something took, from the two times recorded for it. None unless both read as times.
pub(crate) fn took(at: Option<&str>, ended_at: Option<&str>) -> Option<String> {
    let at: jiff::Timestamp = at?.parse().ok()?;
    let ended: jiff::Timestamp = ended_at?.parse().ok()?;
    let seconds = ended.duration_since(at).as_secs();
    Some(match seconds {
        ..0 => return None,
        0 => "under 1 s".to_owned(),
        1..60 => format!("{seconds} s"),
        60..3600 => format!("{} min {} s", seconds / 60, seconds % 60),
        _ => format!("{} h {} min", seconds / 3600, seconds / 60 % 60),
    })
}

/// A recorded time as a reader is shown it, to the minute and in UTC, since a guest does not know
/// the reader's own zone. A time that does not read as one is shown as recorded.
pub(crate) fn when(at: &str) -> String {
    match at.parse::<jiff::Timestamp>() {
        Ok(at) => at.strftime("%-d %b %Y, %H:%M UTC").to_string(),
        Err(_) => at.to_owned(),
    }
}

/// A withheld part as a reader is told of it. A part this reader does not know is named as the
/// record names it.
pub(crate) fn withheld_part(part: &str) -> &str {
    match part {
        "turns" => "other turns of this session",
        "parent" => "the session this one came from",
        "parentTurn" => "the turn this one follows",
        "title" => "its title",
        "diffs" => "reported changes",
        other => other,
    }
}

/// A tool call inside a turn: what the harness named it, and the result it showed the model.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ToolCallView {
    pub(crate) seq: u64,
    pub(crate) title: String,
    pub(crate) name: Option<String>,
    pub(crate) kind: String,
    pub(crate) status: String,
    pub(crate) took: Option<String>,
    pub(crate) input: Vec<InputField>,
    pub(crate) cwd: Option<String>,
    pub(crate) locations: Vec<String>,
    pub(crate) diffs: Vec<DiffView>,
    pub(crate) output: Option<String>,
    /// What the author left out of this call, as the record names it.
    pub(crate) withheld: Vec<String>,
}

impl ToolCallView {
    /// What the harness reported nothing for, which nobody withheld.
    pub(crate) fn unreported(&self) -> Vec<&'static str> {
        [
            (self.input.is_empty(), "input"),
            (self.output.is_none(), "output"),
        ]
        .into_iter()
        .filter(|(absent, part)| *absent && !self.withheld.iter().any(|held| held == part))
        .map(|(_, part)| part)
        .collect()
    }

    /// Whether a tool call has any published payload to expand.
    pub(crate) fn has_details(&self) -> bool {
        !self.input.is_empty() || self.output.is_some() || !self.diffs.is_empty()
    }

    /// Failures, tool-reported edits, and explicitly selected command evidence start open;
    /// routine reads and searches stay compact until opened.
    pub(crate) fn default_open(&self) -> bool {
        self.status == "failed" || !self.diffs.is_empty() || self.kind == "execute"
    }

    /// Short description of the published details inside this call, for the expand button.
    pub(crate) fn details_summary(&self) -> String {
        let mut parts = Vec::new();
        if !self.input.is_empty() {
            parts.push("input");
        }
        if self.output.is_some() {
            parts.push("output");
        }
        if !self.diffs.is_empty() {
            parts.push(if self.diffs.len() == 1 {
                "diff"
            } else {
                "diffs"
            });
        }
        parts.join(", ")
    }
}

/// One item of a turn, in the order the harness recorded it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TurnItem {
    Message(MessageView),
    ToolCall(Box<ToolCallView>),
}

impl TurnItem {
    pub(crate) fn seq(&self) -> u64 {
        match self {
            Self::Message(message) => message.seq,
            Self::ToolCall(call) => call.seq,
        }
    }
}

/// Consecutive items of a turn under the intent the agent stated before them. What came before
/// the first stated intent has none, as has a whole turn whose agent stated no intent.
#[derive(Debug, PartialEq)]
pub(crate) struct Section<'a> {
    pub(crate) intent: Option<&'a MessageView>,
    pub(crate) items: &'a [TurnItem],
}

pub(crate) fn sections(items: &[TurnItem]) -> Vec<Section<'_>> {
    fn intent(item: &TurnItem) -> Option<&MessageView> {
        match item {
            TurnItem::Message(message) if message.kind == "intent" => Some(message),
            _ => None,
        }
    }
    let mut sections = Vec::new();
    let mut rest = items;
    let mut heading = None;
    loop {
        let end = rest
            .iter()
            .position(|item| intent(item).is_some())
            .unwrap_or(rest.len());
        if heading.is_some() || end > 0 {
            sections.push(Section {
                intent: heading,
                items: &rest[..end],
            });
        }
        let Some((next, after)) = rest[end..].split_first() else {
            return sections;
        };
        heading = intent(next);
        rest = after;
    }
}

/// One selected prompt turn of a session excerpt.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TurnView {
    pub(crate) id: String,
    pub(crate) seq: u64,
    pub(crate) at: String,
    pub(crate) took: Option<String>,
    pub(crate) parent_turn: Option<String>,
    pub(crate) stop_reason: Option<String>,
    /// The models that served the turn, each with its token counts where the harness gave them.
    pub(crate) models: Vec<String>,
    pub(crate) withheld: Vec<String>,
    pub(crate) items: Vec<TurnItem>,
}

/// A public agent session header and its published turns.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SessionView {
    pub(crate) harness: String,
    pub(crate) session_id: String,
    pub(crate) title: Option<String>,
    pub(crate) cwd: String,
    pub(crate) additional_directories: Vec<String>,
    pub(crate) withheld: Vec<String>,
    pub(crate) turns: Vec<TurnView>,
}

/// One selected commit's metadata.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CommitMeta {
    pub(crate) sha: String,
    pub(crate) message: String,
    pub(crate) author: String,
    pub(crate) files: Vec<String>,
}

/// A published Git range: its metadata and the unified patch carried inline.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CommitView {
    pub(crate) repository: Option<String>,
    pub(crate) tip: String,
    pub(crate) base: Option<String>,
    pub(crate) commits: Vec<CommitMeta>,
    pub(crate) patch: Option<String>,
    pub(crate) patch_note: Option<String>,
}

/// One ordered body entry the reader knows how to show.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum EntryView {
    Session(SessionView),
    Commit(CommitView),
}

/// A whole intxt index as the ordered entries it published.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct LoadedIntxt {
    pub(crate) summary: IntxtSummary,
    pub(crate) entries: Vec<EntryView>,
    pub(crate) gaps: Vec<String>,
    pub(crate) source: Vec<SourceRecord>,
}

/// The intxt open in the panel.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OpenIntxt {
    pub(crate) summary: IntxtSummary,
    /// The node's answer, once it has come.
    pub(crate) loaded: Option<Result<LoadedIntxt, Notice>>,
}

/// The read the panel waits for, with the visit that asked for it: an answer is taken only by
/// the read that is still out, so a superseded request cannot write over the newer one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Out {
    List { visit: u64 },
    Open { visit: u64 },
}

/// Which slice of an open intxt is shown: the full story in body order, just the agent session,
/// or just the committed changes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ReaderSection {
    #[default]
    All,
    Session,
    Changes,
}

impl ReaderSection {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Session => "session",
            Self::Changes => "changes",
        }
    }

    pub(crate) fn from_str(value: &str) -> Self {
        match value {
            "session" => Self::Session,
            "changes" => Self::Changes,
            _ => Self::All,
        }
    }
}

/// Everything the session panel shows.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ReaderState {
    /// The intxts shared with intxt in this node's granted scope; `None` while the first
    /// listing is out.
    pub(crate) listing: Option<Result<Vec<IntxtSummary>, Notice>>,
    pub(crate) open: Option<OpenIntxt>,
    pub(crate) out: Option<Out>,
    pub(crate) section: ReaderSection,
    pub(crate) diff_style: DiffStyle,
    pub(crate) show_source: bool,
    /// Collapsible blocks whose open/closed state was flipped from their default, keyed by their
    /// stable location in the open intxt.
    pub(crate) toggled: BTreeSet<String>,
    /// For multi-file committed patches, the file focused by commit tip (`None` = all files).
    pub(crate) selected_file: BTreeMap<String, Option<String>>,
    pub(crate) notice: Option<Notice>,
    pub(crate) visit: u64,
}

impl ReaderState {
    pub(crate) fn initial() -> Self {
        Self {
            listing: None,
            open: None,
            out: None,
            section: ReaderSection::All,
            diff_style: DiffStyle::Unified,
            show_source: false,
            toggled: BTreeSet::new(),
            selected_file: BTreeMap::new(),
            notice: None,
            visit: 0,
        }
    }

    pub(crate) fn is_expanded(&self, key: &str, default_open: bool) -> bool {
        default_open ^ self.toggled.contains(key)
    }

    pub(crate) fn selected_file(&self, commit_tip: &str) -> Option<&str> {
        self.selected_file
            .get(commit_tip)
            .and_then(|file| file.as_deref())
    }

    pub(crate) fn busy(&self) -> bool {
        self.out.is_some()
    }

    pub(crate) fn next(mut self, event: Event) -> (Self, Vec<Effect>) {
        let mut effects = Vec::new();
        match event {
            Event::Refresh => {
                self.notice = None;
                self.visit += 1;
                match &mut self.open {
                    Some(open) => {
                        open.loaded = None;
                        self.out = Some(Out::Open { visit: self.visit });
                        effects.push(Effect::Open {
                            visit: self.visit,
                            summary: open.summary.clone(),
                        });
                    }
                    None => {
                        self.out = Some(Out::List { visit: self.visit });
                        effects.push(Effect::List { visit: self.visit });
                    }
                }
            }
            Event::Listed { visit, intxts } => {
                if self.out != Some(Out::List { visit }) {
                    return (self, effects);
                }
                self.out = None;
                self.listing = Some(intxts);
            }
            Event::Open(index) => {
                let Some(Ok(items)) = &self.listing else {
                    return (self, effects);
                };
                let Some(summary) = items.iter().find(|item| item.index == index).cloned() else {
                    return (self, effects);
                };
                self.open = Some(OpenIntxt {
                    summary: summary.clone(),
                    loaded: None,
                });
                self.section = ReaderSection::All;
                self.show_source = false;
                self.toggled.clear();
                self.selected_file.clear();
                self.notice = None;
                self.visit += 1;
                self.out = Some(Out::Open { visit: self.visit });
                effects.push(Effect::Open {
                    visit: self.visit,
                    summary,
                });
            }
            Event::Opened { visit, loaded } => {
                if self.out != Some(Out::Open { visit }) {
                    return (self, effects);
                }
                self.out = None;
                if let Some(open) = self.open.as_mut() {
                    open.loaded = Some(*loaded);
                }
            }
            Event::Back => {
                self.open = None;
                self.section = ReaderSection::All;
                self.show_source = false;
                if matches!(self.out, Some(Out::Open { .. })) {
                    self.out = None;
                }
            }
            Event::SelectSection(section) => self.section = section,
            Event::SetDiffStyle(style) => self.diff_style = style,
            Event::SelectFile { commit, file } => {
                self.selected_file.insert(commit, file);
            }
            Event::ToggleSource => self.show_source = !self.show_source,
            Event::ToggleDetails(key) => {
                if !self.toggled.remove(&key) {
                    self.toggled.insert(key);
                }
            }
        }
        (self, effects)
    }
}

/// A press or an answer.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Event {
    /// The panel opened, or Refresh was pressed.
    Refresh,
    Listed {
        visit: u64,
        intxts: Result<Vec<IntxtSummary>, Notice>,
    },
    /// Open the intxt whose index is this document.
    Open(DocId),
    Opened {
        visit: u64,
        /// The answer, boxed: a loaded intxt is far larger than any other event.
        loaded: Box<Result<LoadedIntxt, Notice>>,
    },
    Back,
    SelectSection(ReaderSection),
    SetDiffStyle(DiffStyle),
    SelectFile {
        commit: String,
        file: Option<String>,
    },
    ToggleSource,
    /// Open or close one tool detail, intent section or patch block by its stable key.
    ToggleDetails(String),
}

/// What a transition asks of the node.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Effect {
    List { visit: u64 },
    Open { visit: u64, summary: IntxtSummary },
}

#[cfg(test)]
mod tests {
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
        let (state, _) = state.next(Event::Open(row.index));
        assert!(state.is_expanded("tool:t:1", true));
        assert!(!state.is_expanded("tool:t:2", false));
        assert_eq!(state.section, ReaderSection::All);
        assert_eq!(state.diff_style, DiffStyle::Split);
        assert_eq!(state.selected_file("abc"), None);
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
}
