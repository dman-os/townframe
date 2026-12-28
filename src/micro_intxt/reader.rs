//! The read-only session reader: the intxts a granted drawer shares with this micro, and one
//! intxt opened as its published records.
//!
//! Everything it shows came from Cabinet reads on the node: the drawer listing, the intxt index
//! (title and body order), and the public session/commit/record datums the body references. It
//! writes nothing, edits nothing and holds no capability; a missing grant is shown as missing
//! authority and a record that has not arrived or cannot be decoded is shown as a gap.
use std::collections::BTreeSet;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DatumReference;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::At;
use big_cabinet_core::doc::DatumListing;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumsRead;
use big_cabinet_core::drawer::service::ListDrawers;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::PanelPage;
use clay_mdk::ClientError;
#[cfg(target_os = "wasi")]
use clay_mdk::Context;
use clay_mdk::method_core::Unary;
use dioxus::prelude::*;
use micro_intxt_manifest::RECORD_BODY;
use micro_intxt_manifest::RECORD_COMMIT;
use micro_intxt_manifest::RECORD_COMMIT_ENTRY;
use micro_intxt_manifest::RECORD_INTXT;
use micro_intxt_manifest::RECORD_SESSION_ENTRY;
use micro_intxt_manifest::RECORD_TITLE;
use micro_intxt_manifest::RECORD_TURN;

use crate::protocol::ListDatums;
use crate::protocol::ReadDatums;
use crate::reader_state::CommitMeta;
use crate::reader_state::CommitView;
use crate::reader_state::Effect;
use crate::reader_state::EntryView;
use crate::reader_state::Event;
use crate::reader_state::IntxtSummary;
use crate::reader_state::LoadedIntxt;
use crate::reader_state::ReaderState;
use crate::reader_state::SessionView;
use crate::reader_state::SourceRecord;
use crate::reader_state::when;
use crate::state::Notice;

mod diff;
mod markdown;

mod records;
use self::records::AgentSessionRecord;
use self::records::BlobRecord;
use self::records::BodyRecord;
use self::records::GitCommitEntryRecord;
use self::records::GitCommitRecord;
use self::records::PromptTurnRecord;
use self::records::SessionEntryRecord;
use self::records::TitleRecord;

mod views;

/// What a request is sent through. Only a guest has a transport to the node, its `wasi:http` to
/// `dispatch.local`. The in-process MDK has none yet, so there is nothing to hold there and every
/// request answers [`Notice::NO_TRANSPORT`] unsent.
#[derive(Clone)]
struct Node {
    #[cfg(target_os = "wasi")]
    context: Context,
}

/// The session reader panel. `on_changes` switches to the forge's pull requests; `initially` is
/// the state it starts in: nothing, except under test.
#[component]
pub(crate) fn Reader(
    #[props(default)] on_changes: EventHandler<()>,
    #[props(default = ReaderState::initial())] initially: ReaderState,
) -> Element {
    let node = Node {
        #[cfg(target_os = "wasi")]
        context: use_context::<Context>(),
    };
    let state = use_signal(|| initially);
    let send = use_callback(move |event| dispatch(state, &node, event));
    use_hook(|| {
        if state.peek().listing.is_none() {
            spawn(async move { send.call(Event::Refresh) });
        }
    });

    let state = state();
    let busy = state.busy();
    let (title, refresh_label, body) = match &state.open {
        None => (
            "Intxts".to_owned(),
            "Refresh intxts",
            views::list_page(&state, send),
        ),
        Some(open) => (
            open.summary.title.clone(),
            "Refresh this intxt",
            views::open_page(&state, open, send, false),
        ),
    };
    rsx! {
        PanelPage { app_bar: rsx! {
            AppBar { title,
                leading: state.open.is_some().then(|| rsx! {
                    Button {
                        variant: ButtonVariant::Ghost,
                        label: "Back to shared intxts",
                        onclick: move |()| send.call(Event::Back),
                        "Back"
                    }
                }),
                trailing: rsx! {
                    // Offered from the list only: on a phone an open intxt's title needs the room.
                    if state.open.is_none() {
                        Button {
                            variant: ButtonVariant::Secondary,
                            label: "Show pull requests",
                            onclick: move |()| on_changes.call(()),
                            "Pull requests"
                        }
                    }
                    Button {
                        variant: ButtonVariant::Secondary,
                        label: refresh_label,
                        disabled: busy,
                        onclick: move |()| send.call(Event::Refresh),
                        "Refresh"
                    }
                },
            }
        },
            div { class: "ct-intxt-page",
                if let Some(notice) = state.notice {
                    {views::alert(notice)}
                }
                {body}
            }
        }
    }
}

/// One addressed intxt: started directly on its document and datum without reading the drawer
/// listing, and rendered embedded under the shell's panel (which owns the app bar). Invalid
/// addresses from an old or bad link show a notice instead of panicking.
#[component]
pub(crate) fn DocumentReader(document: String, datum: String) -> Element {
    let node = Node {
        #[cfg(target_os = "wasi")]
        context: use_context::<Context>(),
    };
    let index = addressed_index(&document, &datum);
    let (initial, start_effects) = match &index {
        Some(index) => {
            let summary = IntxtSummary {
                index: index.clone(),
                drawer: String::new(),
                title: "Intxt".into(),
                description: None,
            };
            ReaderState::opening(summary)
        }
        None => (ReaderState::initial(), Vec::new()),
    };
    let start_node = node.clone();
    let state = use_signal(|| initial);
    let send = use_callback(move |event| dispatch(state, &node, event));
    use_hook(move || {
        for effect in start_effects {
            let node = start_node.clone();
            spawn(async move {
                let event = run(&node, effect).await;
                dispatch(state, &node, event);
            });
        }
    });
    let Some(_index) = index else {
        return rsx! {
            div { class: "ct-intxt-page",
                {views::alert(Notice::BAD_ADDRESS)}
            }
        };
    };
    let state = state();
    let Some(open) = &state.open else {
        return rsx! { div { class: "ct-intxt-page" } };
    };
    let body = views::open_page(&state, open, send, true);
    rsx! {
        div { class: "ct-intxt-page",
            if let Some(notice) = state.notice {
                {views::alert(notice)}
            }
            {body}
        }
    }
}

/// The document a valid `OpenedDocument` address names, once both its document and datum parse.
fn addressed_index(document: &str, datum: &str) -> Option<DocId> {
    let index = document.parse::<DocId>().ok()?;
    datum.parse::<DatumKey>().ok()?;
    Some(index)
}

/// The one place the panel's state is written: `event` moves the state, and each request the
/// move asks for runs as a task of the panel whose answer comes back through here. Closing the
/// panel drops the tasks with it.
fn dispatch(mut state: Signal<ReaderState>, node: &Node, event: Event) {
    let (after, effects) = state.peek().clone().next(event);
    if after != *state.peek() {
        state.set(after);
    }
    for effect in effects {
        let node = node.clone();
        spawn(async move {
            let event = run(&node, effect).await;
            dispatch(state, &node, event);
        });
    }
}

/// One method as this micro, or [`Notice::NO_TRANSPORT`] where there is no transport.
async fn call<M>(node: &Node, request: M) -> Result<M::Output, Notice>
where
    M: Unary,
    Notice: From<ClientError<M::Error>>,
{
    #[cfg(target_os = "wasi")]
    {
        node.context.call(request).await.map_err(Notice::from)
    }
    #[cfg(not(target_os = "wasi"))]
    {
        drop((node, request));
        Err(Notice::NO_TRANSPORT)
    }
}

async fn run(node: &Node, effect: Effect) -> Event {
    match effect {
        Effect::List { visit } => Event::Listed {
            visit,
            intxts: list_intxts(node).await,
        },
        Effect::Open { visit, summary } => Event::Opened {
            visit,
            loaded: Box::new(load_intxt(node, &summary).await),
        },
    }
}

fn datum_key(tag: &str, slot: &str) -> DatumKey {
    DatumKey::from_text(tag, slot).expect("static thumbnails name valid datum keys")
}

fn main_key(tag: &str) -> DatumKey {
    datum_key(tag, "main")
}

/// One record set read from a document.
async fn read_datums(node: &Node, doc: DocId, keys: &[DatumKey]) -> Result<DatumsRead, Notice> {
    call(
        node,
        ReadDatums {
            doc_id: doc,
            at: At::Current,
            datums: keys.iter().cloned().collect(),
        },
    )
    .await
}

async fn list_datums(node: &Node, doc: DocId) -> Result<DatumListing, Notice> {
    call(
        node,
        ListDatums {
            doc_id: doc,
            at: At::Current,
        },
    )
    .await
}

/// The intxt indexes among the documents a node's granted drawers list.
async fn list_intxts(node: &Node) -> Result<Vec<IntxtSummary>, Notice> {
    let drawers = call(node, ListDrawers { capability: None }).await?.drawers;
    let mut summaries = Vec::new();
    let intxt_key = main_key(RECORD_INTXT);
    let title_key = main_key(RECORD_TITLE);
    for drawer in drawers {
        for listed in &drawer.docs {
            let read = match read_datums(
                node,
                listed.doc.clone(),
                &[intxt_key.clone(), title_key.clone()],
            )
            .await
            {
                Ok(read) => read,
                Err(Notice::NOT_HERE_YET) => continue,
                Err(error) => return Err(error),
            };
            let Some(DatumRead::Accepted { value, .. }) = read.datums.get(&intxt_key) else {
                continue;
            };
            if !value.is_object() {
                continue;
            }
            let (title, description) = match read.datums.get(&title_key) {
                Some(DatumRead::Accepted { value, .. }) => {
                    match serde_json::from_value::<TitleRecord>(value.clone()) {
                        Ok(record) => (record.title, record.description),
                        Err(_) => ("Untitled intxt".to_owned(), None),
                    }
                }
                _ => ("Untitled intxt".to_owned(), None),
            };
            summaries.push(IntxtSummary {
                index: listed.doc.clone(),
                drawer: drawer.drawer.drawer.to_string(),
                title,
                description,
            });
        }
    }
    Ok(summaries)
}

/// Reads as one open intxt, recording every accepted datum and every gap for the page.
struct Loader<'a> {
    node: &'a Node,
    source: Vec<SourceRecord>,
    seen: BTreeSet<(String, String)>,
    gaps: Vec<String>,
}

impl<'a> Loader<'a> {
    fn new(node: &'a Node) -> Self {
        Self {
            node,
            source: Vec::new(),
            seen: BTreeSet::new(),
            gaps: Vec::new(),
        }
    }

    async fn read(&mut self, doc: &DocId, keys: &[DatumKey]) -> Result<DatumsRead, Notice> {
        let read = read_datums(self.node, doc.clone(), keys).await?;
        let doc_text = doc.to_string();
        for key in keys {
            if let Some(DatumRead::Accepted { value, authors, .. }) = read.datums.get(key) {
                let datum = key.to_string();
                if self.seen.insert((doc_text.clone(), datum.clone())) {
                    self.source.push(SourceRecord {
                        doc: doc_text.clone(),
                        datum,
                        authors: authors.iter().map(|author| author.url.clone()).collect(),
                        value: value.clone(),
                    });
                }
            }
        }
        Ok(read)
    }

    fn gap_missing(&mut self, what: &str, read: Option<&DatumRead>) {
        let reason = match read {
            None | Some(DatumRead::Absent { .. }) => "is not present",
            Some(DatumRead::Pending { .. }) => "is not accepted on this device yet",
            Some(DatumRead::Rejected { .. }) => "was rejected by this node",
            Some(DatumRead::Undecodable { .. }) => "could not be decoded by this node",
            Some(DatumRead::Accepted { .. }) => "could not be decoded by this reader",
        };
        self.gaps.push(format!("{what} {reason}."));
    }

    async fn load_entry(
        &mut self,
        index_doc: &DocId,
        reference: &DatumReference,
    ) -> Result<Option<EntryView>, Notice> {
        let tag = reference.key().tag().as_str();
        let key = reference.key().clone();
        let doc = reference.document().resolve(index_doc);
        let label = key.to_string();
        match tag {
            RECORD_SESSION_ENTRY => Ok(self
                .load_session(&doc, &key, &label)
                .await?
                .map(EntryView::Session)),
            RECORD_COMMIT_ENTRY => Ok(self
                .load_commit(&doc, &key, &label)
                .await?
                .map(EntryView::Commit)),
            _ => {
                self.gaps.push(format!(
                    "The body entry {label} is a {tag} record this read-only reader does not show."
                ));
                Ok(None)
            }
        }
    }

    async fn load_session(
        &mut self,
        entry_doc: &DocId,
        entry_key: &DatumKey,
        label: &str,
    ) -> Result<Option<SessionView>, Notice> {
        let read = self
            .read(entry_doc, std::slice::from_ref(entry_key))
            .await?;
        let Some(DatumRead::Accepted { value, .. }) = read.datums.get(entry_key) else {
            self.gap_missing(
                &format!("The session entry {label}"),
                read.datums.get(entry_key),
            );
            return Ok(None);
        };
        let entry: SessionEntryRecord = match serde_json::from_value(value.clone()) {
            Ok(entry) => entry,
            Err(_) => {
                self.gaps
                    .push(format!("The session entry {label} could not be decoded."));
                return Ok(None);
            }
        };
        let session_doc = entry.session.document().resolve(entry_doc);
        let session_key = entry.session.key().clone();
        let listing = list_datums(self.node, session_doc.clone()).await?;
        let mut keys = vec![session_key.clone()];
        for key in listing.datums.keys() {
            if key.tag().as_str() == RECORD_TURN {
                keys.push(key.clone());
            }
        }
        let read = self.read(&session_doc, &keys).await?;
        let Some(DatumRead::Accepted { value, .. }) = read.datums.get(&session_key) else {
            self.gap_missing("The session header", read.datums.get(&session_key));
            return Ok(None);
        };
        let header: AgentSessionRecord = match serde_json::from_value(value.clone()) {
            Ok(header) => header,
            Err(_) => {
                self.gaps
                    .push("The session header could not be decoded.".into());
                return Ok(None);
            }
        };
        let mut turns = Vec::new();
        for key in &keys[1..] {
            let id = String::from_utf8_lossy(key.slot_bytes()).into_owned();
            match read.datums.get(key) {
                Some(DatumRead::Accepted { value, .. }) => {
                    match serde_json::from_value::<PromptTurnRecord>(value.clone()) {
                        Ok(turn) => turns.push(turn.view(id)),
                        Err(_) => self
                            .gaps
                            .push(format!("The turn {id} could not be decoded.")),
                    }
                }
                other => self.gap_missing(&format!("The turn {id}"), other),
            }
        }
        turns.sort_by_key(|turn| (turn.seq, turn.id.clone()));
        Ok(Some(SessionView {
            harness: header.harness,
            session_id: header.session_id,
            title: header.title,
            cwd: header.cwd,
            additional_directories: header.additional_directories,
            withheld: header.withheld,
            turns,
        }))
    }

    async fn load_commit(
        &mut self,
        entry_doc: &DocId,
        entry_key: &DatumKey,
        label: &str,
    ) -> Result<Option<CommitView>, Notice> {
        let read = self
            .read(entry_doc, std::slice::from_ref(entry_key))
            .await?;
        let Some(DatumRead::Accepted { value, .. }) = read.datums.get(entry_key) else {
            self.gap_missing(
                &format!("The commit entry {label}"),
                read.datums.get(entry_key),
            );
            return Ok(None);
        };
        let entry: GitCommitEntryRecord = match serde_json::from_value(value.clone()) {
            Ok(entry) => entry,
            Err(_) => {
                self.gaps
                    .push(format!("The commit entry {label} could not be decoded."));
                return Ok(None);
            }
        };
        let mut patch = None;
        let mut patch_note = None;
        if let Some(reference) = &entry.patch {
            let doc = reference.document().resolve(entry_doc);
            let key = reference.key().clone();
            let read = self.read(&doc, std::slice::from_ref(&key)).await?;
            match read.datums.get(&key) {
                Some(DatumRead::Accepted { value, .. }) => {
                    match serde_json::from_value::<BlobRecord>(value.clone()) {
                        Ok(blob) => match blob.inline {
                            Some(bytes) => {
                                patch = Some(String::from_utf8_lossy(&bytes).into_owned())
                            }
                            None => {
                                patch_note =
                                    Some("The published patch is not inline on this device.".into())
                            }
                        },
                        Err(_) => {
                            patch_note = Some("The published patch could not be decoded.".into())
                        }
                    }
                }
                other => {
                    self.gap_missing("The published patch", other);
                    patch_note = Some("The published patch is not available here.".into());
                }
            }
        } else {
            patch_note = Some("No unified patch was published for this range.".into());
        }
        let listing = list_datums(self.node, entry_doc.clone()).await?;
        let commit_keys: Vec<_> = listing
            .datums
            .keys()
            .filter(|key| key.tag().as_str() == RECORD_COMMIT)
            .cloned()
            .collect();
        let mut commits = Vec::new();
        if !commit_keys.is_empty() {
            let read = self.read(entry_doc, &commit_keys).await?;
            for key in &commit_keys {
                let sha = String::from_utf8_lossy(key.slot_bytes()).into_owned();
                match read.datums.get(key) {
                    Some(DatumRead::Accepted { value, .. }) => {
                        match serde_json::from_value::<GitCommitRecord>(value.clone()) {
                            Ok(commit) => commits.push(CommitMeta {
                                sha,
                                message: commit.message,
                                author: format!(
                                    "{} <{}> · {}",
                                    commit.author.name,
                                    commit.author.email,
                                    when(&commit.author.at),
                                ),
                                files: commit
                                    .files
                                    .iter()
                                    .map(|file| format!("{} {}", file.status, file.path))
                                    .collect(),
                            }),
                            Err(_) => self
                                .gaps
                                .push(format!("The commit metadata {sha} could not be decoded.")),
                        }
                    }
                    other => self.gap_missing(&format!("The commit metadata {sha}"), other),
                }
            }
        }
        commits.sort_by_key(|commit| (commit.sha != entry.tip, commit.sha.clone()));
        Ok(Some(CommitView {
            repository: entry.repository,
            tip: entry.tip,
            base: entry.base,
            commits,
            patch,
            patch_note,
        }))
    }
}

async fn load_intxt(node: &Node, summary: &IntxtSummary) -> Result<LoadedIntxt, Notice> {
    let mut loader = Loader::new(node);
    let intxt_key = main_key(RECORD_INTXT);
    let title_key = main_key(RECORD_TITLE);
    let body_key = main_key(RECORD_BODY);
    let read = loader
        .read(
            &summary.index,
            &[intxt_key.clone(), title_key.clone(), body_key.clone()],
        )
        .await?;
    let mut summary = summary.clone();
    if let Some(DatumRead::Accepted { value, .. }) = read.datums.get(&title_key)
        && let Ok(record) = serde_json::from_value::<TitleRecord>(value.clone())
    {
        summary.title = record.title;
        summary.description = record.description;
    }
    if !matches!(
        read.datums.get(&intxt_key),
        Some(DatumRead::Accepted { .. })
    ) {
        loader.gap_missing("The intxt index marker", read.datums.get(&intxt_key));
        return Ok(LoadedIntxt {
            summary,
            entries: Vec::new(),
            gaps: loader.gaps,
            source: loader.source,
        });
    }
    let order = match read.datums.get(&body_key) {
        Some(DatumRead::Accepted { value, .. }) => {
            match serde_json::from_value::<BodyRecord>(value.clone()) {
                Ok(body) => body.order,
                Err(_) => {
                    loader
                        .gaps
                        .push("The intxt body could not be decoded.".into());
                    Vec::new()
                }
            }
        }
        other => {
            loader.gap_missing("The intxt body", other);
            Vec::new()
        }
    };
    let mut entries = Vec::new();
    for reference in &order {
        if let Some(entry) = loader.load_entry(&summary.index, reference).await? {
            entries.push(entry);
        }
    }
    Ok(LoadedIntxt {
        summary,
        entries,
        gaps: loader.gaps,
        source: loader.source,
    })
}

#[cfg(all(test, not(target_os = "wasi")))]
mod tests;
