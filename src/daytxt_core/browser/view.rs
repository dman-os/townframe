//! The browser's three presentations: the list, the page that is open, and the context sheet over
//! it. Each draws [`State`] and sends [`Event`]s; none of them asks the node for anything.
//!
//! A row opens itself through the shell's list scaffold ([`ListRow`]), so what is open, what is
//! highlighted and what back returns to are one stack's. A row in the list previews, one in a page
//! or its context is followed.

use std::fmt::Display;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::doc::ChangeHash;
use big_cabinet_core::doc::DatumRead;
use big_cabinet_core::doc::DatumVersion;
use big_cabinet_core::drawer::node::DrawerRef;
use big_cabinet_core::drawer::views::DrawerView;
use big_cabinet_core::drawer::views::EntryKind;
use big_cabinet_core::drawer::views::EntryState;
use big_cabinet_core::drawer::views::MemberLevel;
use big_cabinet_core::drawer::views::Standing;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonSize;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Chip;
use clay_dioxus_kit::ListRow;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Renderer;
use clay_dioxus_kit::Status;
use clay_dioxus_kit::TabItem;
use clay_dioxus_kit::TabPanel;
use clay_dioxus_kit::Tabs;
use clay_dioxus_kit::part;
use clay_dioxus_kit::use_list_details;
use clay_dioxus_kit::use_pane_rack;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::Stylesheet;
use daytxt_views::presentation::Layout;
use daytxt_views::presentation::RowText;
use dioxus::prelude::*;
use micro_shell::Plate;
use micro_shell::PlateFigure;

use crate::browser::BrowseError;
use crate::browser::Coverage;
use crate::browser::document::DocumentRead;
use crate::browser::document::note_text;
use crate::browser::micro::Browser;
use crate::browser::people;
use crate::browser::route::Destination;
use crate::browser::state::Board;
use crate::browser::state::ContextTab;
use crate::browser::state::Draft;
use crate::browser::state::DraftId;
use crate::browser::state::Event;
use crate::browser::state::LIST;
use crate::browser::state::Load;
use crate::browser::state::NoteRow;
use crate::browser::state::Opened;
use crate::browser::state::Page;
use crate::browser::state::Selection;
use crate::browser::state::State;
use crate::browser::state::TILES;

const STYLES: &str = include_str!("styles.css");

pub(super) fn list(browser: Browser) -> Element {
    rsx! { List { browser } }
}

pub(super) fn page(browser: Browser) -> Element {
    rsx! { OpenPage { browser } }
}

pub(super) fn context(browser: Browser) -> Element {
    rsx! { PageContext { browser } }
}

/// The browser's state at this render; the calling component re-renders when it changes.
pub(super) fn use_state(browser: &Browser) -> State {
    let mut tick = use_signal(|| 0_u64);
    let changes = use_hook(|| browser.changes());
    use_future(move || {
        let mut changes = changes.clone();
        async move {
            // The sender outlives every view: the installed micro holds it.
            while changes.changed().await.is_ok() {
                tick += 1;
            }
        }
    });
    let _observed: u64 = tick();
    browser.state()
}

/// The state, and what the shell has open. Telling the state what is open is what makes it ask the
/// node for it. A list and a page both do, since either can be on screen without the other.
fn use_place(browser: &Browser) -> (State, Opened) {
    let state = use_state(browser);
    use_pane_rack(rsx! { PresentationSlot { reference: browser.navigation_rack().clone() } });
    use_hook(|| browser.mounted());
    use_drop({
        let browser = browser.clone();
        move || browser.unmounted()
    });
    let opened = browser.resolve(use_list_details().current().as_deref());
    use_effect({
        let browser = browser.clone();
        let opened = opened.clone();
        use_reactive!(|(opened,)| browser.dispatch(Event::Shown(opened)))
    });
    (state, opened)
}

/// An id as a person can compare it at a glance. The whole of it is in the context.
pub(super) fn short(id: impl Display) -> String {
    id.to_string().chars().take(8).collect()
}

pub(super) fn drawer_name(view: Option<&DrawerView>, drawer: &DrawerRef) -> String {
    if view.is_some_and(|view| view.realm_default) {
        "Default drawer".to_owned()
    } else {
        format!("Drawer {}", short(drawer.drawer))
    }
}

fn standing_name(standing: Standing) -> &'static str {
    match standing {
        Standing::Owner => "Owner",
        Standing::Member {
            level: MemberLevel::Edit,
        } => "Can edit",
        Standing::Member {
            level: MemberLevel::Read,
        } => "Can read",
        Standing::Relay => "Mother node · No read access",
        Standing::Lapsed => "Access ended",
    }
}

/// Whether the operator's standing lets them write here. The node decides; this keeps the shell
/// from offering what it would refuse.
fn writable(view: Option<&DrawerView>) -> bool {
    view.is_some_and(|view| {
        matches!(
            view.standing,
            Standing::Owner
                | Standing::Member {
                    level: MemberLevel::Edit
                }
        )
    })
}

/// The plate a drawer is known by.
fn plate(drawer: &DrawerRef) -> Plate {
    Plate::standing_for(&drawer.drawer.to_string())
}

fn slot(key: &DatumKey) -> String {
    let whole = key.to_string();
    whole
        .strip_prefix(key.tag().as_str())
        .and_then(|rest| rest.strip_prefix('/'))
        .map_or(whole.clone(), str::to_owned)
}

/// The id of a note as a list shows it.
fn note_id(row: &NoteRow) -> String {
    format!("{} · {}", short(&row.doc), slot(&row.key))
}

/// What a row says of its note: what the note is called, once that is read, and its id until then.
fn row_text(text: RowText, row: &NoteRow) -> String {
    match text {
        RowText::Identity => row
            .title
            .as_deref()
            .map_or_else(|| note_id(row), str::to_owned),
        RowText::Key => row.key.to_string(),
    }
}

pub(super) fn plural(count: usize, one: &str) -> String {
    if count == 1 {
        format!("1 {one}")
    } else {
        format!("{count} {one}s")
    }
}

/// Why something is not shown, with a way to ask again when asking again can help.
#[component]
fn Problem(browser: Browser, error: BrowseError) -> Element {
    let (title, lasting) = match &error {
        BrowseError::NotHere => ("Not on this device yet", false),
        BrowseError::Lapsed => ("Your access to this drawer ended", true),
        BrowseError::Denied => ("You don't have access to this", false),
        BrowseError::UnknownDrawer => ("This device doesn't know that drawer", true),
        BrowseError::Unsupported(_) => ("This build can't show it", true),
        _ => ("This couldn't be read", false),
    };
    rsx! {
        Alert { status: Status::Warning, title: title.to_owned(),
            p { "{error}" }
            if !lasting {
                Button {
                    variant: ButtonVariant::Outline,
                    onclick: move |()| browser.dispatch(Event::Refresh),
                    "Try again"
                }
            }
        }
    }
}

#[component]
pub(super) fn Shell(
    state: &'static str,
    title: String,
    trailing: Option<Element>,
    children: Element,
) -> Element {
    rsx! {
        div {
            class: "ct-drawers",
            "part": part("drawers", &[("state", Some(state))]),
            "data-state": state,
            Stylesheet { css: STYLES }
            PanelPage {
                app_bar: rsx! { AppBar { title, trailing } },
                div { "part": "drawers-body", {children} }
            }
        }
    }
}

/// The list position: the drawers, or the notes beside the note that is open.
#[component]
fn List(browser: Browser) -> Element {
    let (state, opened) = use_place(&browser);
    let beside = match &opened {
        Opened::Nothing | Opened::Unknown | Opened::At(Destination::Drawer(_)) => None,
        Opened::At(at) => Some(at.drawer().clone()),
    };
    if let Some(drawer) = beside {
        let name = drawer_name(state.drawer(&drawer), &drawer);
        return rsx! {
            Shell { state: "beside", title: name,
                Contents { browser, state, drawer }
            }
        };
    }
    let create = {
        let browser = browser.clone();
        move |()| browser.dispatch(Event::CreateDrawer)
    };
    let open_join = {
        let browser = browser.clone();
        move |()| browser.dispatch(Event::OpenJoinSheet)
    };
    let pending_total = state.total_pending_requests();
    // Alone, the list is the cabinet: each drawer by its plate. Beside the drawer that is open it is
    // the way to another one, and the page has the plate.
    let index = opened == Opened::Nothing;
    rsx! {
        Shell {
            state: "drawers",
            title: "Cabinet",
            trailing: rsx! {
                div { "part": "drawers-actions",
                    Button {
                        variant: ButtonVariant::Ghost,
                        onclick: open_join,
                        "Join"
                    }
                    Button {
                        variant: ButtonVariant::Outline,
                        disabled: state.creating_drawer,
                        onclick: create,
                        if state.creating_drawer { "Creating…" } else { "New drawer" }
                    }
                }
            },
            if let Some(error) = &state.drawer_problem {
                Alert { status: Status::Danger, title: "The drawer wasn't created", "{error}" }
            }
            if pending_total > 0 {
                div { "part": "people-banner", role: "status",
                    span { {people::requests_summary(pending_total)} }
                    Button {
                        variant: ButtonVariant::Outline,
                        size: ButtonSize::Sm,
                        label: "Review join requests",
                        onclick: {
                            let browser = browser.clone();
                            move |()| browser.dispatch(Event::OpenRequestsSheet)
                        },
                        "Review"
                    }
                }
            }
            match &state.drawers {
                Load::Loading => rsx! { p { role: "status", "Reading this device's drawers…" } },
                Load::Failed(error) => rsx! { Problem { browser, error: error.clone() } },
                Load::Ready(drawers) if drawers.is_empty() => rsx! {
                    p { role: "status", "No drawers yet. Create one to keep notes in, or open an invitation someone sent you." }
                },
                Load::Ready(drawers) => rsx! {
                    nav {
                        "part": if index { "drawers-cabinet" } else { "drawers-rows" },
                        "aria-label": "Drawers",
                        for view in drawers.iter() {
                            DrawerRow {
                                key: "{view.drawer.drawer}",
                                token: browser.token(&Destination::Drawer(view.drawer.clone())),
                                view: view.clone(),
                                plate: index.then(|| plate(&view.drawer)),
                                pending_requests: state.pending_count_for(view.drawer.drawer),
                            }
                        }
                    }
                },
            }
        }
    }
}

#[component]
fn DrawerRow(
    token: String,
    view: DrawerView,
    plate: Option<Plate>,
    pending_requests: usize,
) -> Element {
    let name = drawer_name(Some(&view), &view.drawer);
    let lapsed = matches!(view.standing, Standing::Lapsed);
    let detail = if lapsed {
        "Its contents are no longer shown here".to_owned()
    } else {
        plural(view.docs.len(), "document")
    };
    rsx! {
        ListRow { id: token, name: "Open {name}",
            if let Some(plate) = plate {
                PlateFigure { plate, captioned: false }
            }
            div { "part": "drawers-row",
                span { "{name}" }
                div { "part": "drawers-facts-line",
                    if pending_requests > 0 && !lapsed {
                        Chip {
                            label: plural(pending_requests, "request"),
                            status: Some(Status::Info),
                        }
                    }
                    span { "part": "drawers-detail", "{detail}" }
                    Chip {
                        label: standing_name(view.standing),
                        status: lapsed.then_some(Status::Warning),
                    }
                }
            }
        }
    }
}

/// What a drawer holds: its notes, everything it lists, or its people.
#[component]
fn Contents(browser: Browser, state: State, drawer: DrawerRef) -> Element {
    let select = {
        let browser = browser.clone();
        move |value: String| {
            browser.dispatch(Event::Select(Selection::from_str(&value)));
        }
    };
    // A place whose drawer is not the one the state is on yet is still being opened.
    let board = state
        .visit
        .as_ref()
        .filter(|visit| visit.drawer == drawer)
        .map_or(Load::Loading, |visit| visit.board.clone());
    let pending = state.pending_count_for(drawer.drawer);
    rsx! {
        Tabs {
            label: "What to list",
            items: vec![
                TabItem::new("notes", "Notes"),
                TabItem::new("documents", "All documents"),
                TabItem::new("people", if pending > 0 { format!("People ({pending})") } else { "People".to_owned() }),
            ],
            value: state.selection.as_str().to_owned(),
            on_value_change: select,
            renderer: use_renderer(),
            TabPanel { value: "notes",
                NotesBoard {
                    browser: browser.clone(),
                    drawer: drawer.clone(),
                    board: board.clone(),
                    layout: state.layout,
                }
            }
            TabPanel { value: "documents",
                Documents {
                    browser: browser.clone(),
                    drawer: drawer.clone(),
                    view: state.drawer(&drawer).cloned(),
                    board,
                }
            }
            TabPanel { value: "people",
                people::PeopleTab { browser, state, drawer }
            }
        }
    }
}

fn use_renderer() -> Renderer {
    use_context::<micro_shell::HostInputs>().renderer
}

#[component]
fn NotesBoard(browser: Browser, drawer: DrawerRef, board: Load<Board>, layout: Layout) -> Element {
    let board = match board {
        Load::Loading => return rsx! { p { role: "status", "Reading the notes…" } },
        Load::Failed(error) => return rsx! { Problem { browser, error } },
        Load::Ready(board) => board,
    };
    if board.rows.is_empty() {
        return rsx! {
            p { role: "status",
                if board.coverage == Coverage::Replayed {
                    "This device knows of no notes in this drawer."
                } else {
                    "Still reading the notes…"
                }
            }
        };
    }
    let (part, label, detail) = match layout {
        Layout::List { label, detail } => ("drawers-rows", label, detail),
        Layout::Tiles { label } => ("drawers-tiles", label, None),
    };
    let tiles = matches!(layout, Layout::Tiles { .. });
    rsx! {
        div { "part": "drawers-actions drawers-layout", role: "group", "aria-label": "Layout",
            for (name, shows, choice) in [("List", !tiles, LIST), ("Tiles", tiles, TILES)] {
                Button {
                    key: "{name}",
                    variant: ButtonVariant::Ghost,
                    pressed: Some(shows),
                    onclick: {
                        let browser = browser.clone();
                        move |()| browser.dispatch(Event::Arrange(choice))
                    },
                    "{name}"
                }
            }
        }
        nav { "part": part, "aria-label": "Notes",
            for row in board.rows.iter() {
                ListRow {
                    key: "{row.doc}/{row.key}",
                    id: browser.token(&Destination::Datum {
                        drawer: drawer.clone(),
                        doc: row.doc.clone(),
                        key: row.key.clone(),
                        pin: None,
                    }),
                    // Two notes can begin alike, so the id is part of the name.
                    name: match &row.title {
                        Some(title) => format!("Open note {title}, {}", note_id(row)),
                        None => format!("Open note {}", note_id(row)),
                    },
                    div { "part": "drawers-row",
                        span { "{row_text(label, row)}" }
                        if let Some(detail) = detail {
                            span { "part": "drawers-detail", "{row_text(detail, row)}" }
                        }
                    }
                }
            }
        }
    }
}

/// Everything the drawer lists. A document is here because it is listed, whatever is in it and
/// whether or not it has arrived.
#[component]
fn Documents(
    browser: Browser,
    drawer: DrawerRef,
    view: Option<DrawerView>,
    board: Load<Board>,
) -> Element {
    // A document is called what its first titled note is called.
    let title = |doc: &DocId| {
        let rows = &board.ready()?.rows;
        rows.iter()
            .find_map(|row| row.title.clone().filter(|_| row.doc == *doc))
    };
    let Some(view) = view else {
        return rsx! { p { role: "status", "Reading what the drawer lists…" } };
    };
    if view.docs.is_empty() {
        return rsx! { p { role: "status", "This drawer lists no documents." } };
    }
    rsx! {
        nav { "part": "drawers-rows", "aria-label": "Documents",
            for listed in view.docs.iter() {
                ListRow {
                    key: "{listed.doc}",
                    id: browser.token(&Destination::Document {
                        drawer: drawer.clone(),
                        doc: listed.doc.clone(),
                    }),
                    name: "Open document {short(&listed.doc)}",
                    div { "part": "drawers-row",
                        span { {title(&listed.doc).map_or_else(|| short(&listed.doc), |title| title.to_string())} }
                        // That it was made here goes without saying.
                        if let Some(detail) = match (listed.state, listed.kind) {
                            (EntryState::Lapsed, _) => Some("Listed by someone who no longer curates this drawer"),
                            (_, EntryKind::Owned) => None,
                            (_, EntryKind::Shared) => Some("Shared into this drawer"),
                        } {
                            span { "part": "drawers-detail", "{detail}" }
                        }
                    }
                }
            }
        }
    }
}

/// The details position: the page of whatever is open.
#[component]
fn OpenPage(browser: Browser) -> Element {
    let (state, opened) = use_place(&browser);
    let at = match opened {
        Opened::Nothing => return rsx! {},
        Opened::Unknown => {
            return rsx! {
                Shell { state: "unknown", title: "Cabinet",
                    Alert { status: Status::Warning, title: "Nothing is open here",
                        "This place belongs to an earlier session, or was never opened on this device. Pick a drawer to go on."
                    }
                }
            };
        }
        Opened::At(at) => at,
    };
    let context = {
        let browser = browser.clone();
        rsx! {
            Button {
                variant: ButtonVariant::Ghost,
                label: "Show context",
                onclick: move |()| browser.dispatch(Event::ShowContext),
                "Details"
            }
        }
    };
    let view = state.drawer(at.drawer()).cloned();
    match &at {
        Destination::Drawer(drawer) => {
            let lapsed = view
                .as_ref()
                .is_some_and(|view| matches!(view.standing, Standing::Lapsed));
            let drawer_id = drawer.drawer;
            rsx! {
                Shell {
                    state: "drawer",
                    title: drawer_name(view.as_ref(), drawer),
                    // Making a note is something to do to the drawer, so it is with its name and
                    // not in the row of tabs, which say what is listed.
                    trailing: rsx! {
                        div { "part": "drawers-actions",
                            if writable(view.as_ref()) {
                                NewNote { browser: browser.clone(), drawer: drawer.clone() }
                            } else if let Some(view) = view.as_ref().filter(|_| !lapsed) {
                                Chip { label: standing_name(view.standing) }
                            }
                            {context}
                        }
                    },
                    if lapsed {
                        Alert { status: Status::Warning, title: "Your access to this drawer ended",
                            p { "Its contents are no longer shown on this device." }
                            if let Some(error) = &state.dismiss_error {
                                p { "{error}" }
                            }
                            Button {
                                variant: ButtonVariant::Outline,
                                disabled: state.dismissing == Some(drawer_id),
                                onclick: {
                                    let browser = browser.clone();
                                    move |()| browser.dispatch(Event::DismissDrawer(drawer_id))
                                },
                                if state.dismissing == Some(drawer_id) {
                                    "Removing…"
                                } else {
                                    "Remove from list"
                                }
                            }
                        }
                    } else {
                        Contents { browser, state: state.clone(), drawer: drawer.clone() }
                        PlateFigure { plate: plate(drawer) }
                    }
                }
            }
        }
        Destination::Document { doc, .. } => rsx! {
            Shell { state: "document", title: format!("Document {}", short(doc)), trailing: context,
                match content(&state, &at) {
                    Load::Loading => rsx! { p { role: "status", "Reading the document…" } },
                    Load::Failed(error) => rsx! { Problem { browser, error } },
                    Load::Ready(read) => rsx! { Holds { browser, at: at.clone(), read } },
                }
            }
        },
        Destination::Datum { doc, key, pin, .. } => rsx! {
            Shell {
                state: "datum",
                title: format!("{} · {}", short(doc), slot(key)),
                trailing: context,
                if pin.is_some() { Pinned { browser: browser.clone(), at: at.clone() } }
                Value {
                    browser,
                    draft: state.open_draft().map(|(id, draft)| (id, draft.clone())),
                    content: content(&state, &at),
                    editable: pin.is_none() && writable(view.as_ref()),
                    tag: key.tag().to_string(),
                }
            }
        },
        Destination::NewNote { .. } => rsx! {
            Shell { state: "new-note", title: "New note",
                match state.open_draft() {
                    Some((id, draft)) => rsx! {
                        Editor { key: "{id:?}", browser, id, draft: draft.clone(), found: None }
                    },
                    None => rsx! { p { role: "status", "The draft was discarded." } },
                }
            }
        },
    }
}

/// What was read of `at`. The state follows the shell's stack by one step, so until it has caught
/// up what it holds is of another place, and is not this page's.
fn content(state: &State, at: &Destination) -> Load<std::rc::Rc<DocumentRead>> {
    state
        .page
        .as_ref()
        .filter(|page| page.at == *at)
        .map_or(Load::Loading, |page| page.content.clone())
}

#[component]
fn NewNote(browser: Browser, drawer: DrawerRef) -> Element {
    let actions = use_list_details();
    rsx! {
        Button {
            onclick: move |()| actions.open(browser.new_note(&drawer)),
            "New note"
        }
    }
}

/// The page shows one version, whatever has been written since.
#[component]
fn Pinned(browser: Browser, at: Destination) -> Element {
    let actions = use_list_details();
    rsx! {
        Alert { title: "An exact version",
            p { "This is the document as it was at one set of heads. It doesn't change." }
            Button {
                variant: ButtonVariant::Outline,
                onclick: move |()| {
                    let mut current = at.clone();
                    if let Destination::Datum { pin, .. } = &mut current {
                        *pin = None;
                    }
                    actions.open(browser.token(&current));
                },
                "Open the current version"
            }
        }
    }
}

/// The datums of a document, as links to each at the heads the document was read at when the page
/// is pinned, and to the current one otherwise.
#[component]
fn Holds(browser: Browser, at: Destination, read: std::rc::Rc<DocumentRead>) -> Element {
    let (drawer, doc, pin) = match &at {
        Destination::Document { drawer, doc } => (drawer, doc, None),
        Destination::Datum {
            drawer, doc, pin, ..
        } => (drawer, doc, pin.clone()),
        Destination::Drawer(_) | Destination::NewNote { .. } => {
            unreachable!("only a document holds datums")
        }
    };
    if read.datums.is_empty() {
        return rsx! { p { role: "status", "This document is here and holds nothing." } };
    }
    rsx! {
        nav { "part": "drawers-rows", "aria-label": "Contents",
            for (key, version) in read.datums.iter() {
                ListRow {
                    key: "{key}",
                    id: browser.token(&Destination::Datum {
                        drawer: drawer.clone(),
                        doc: doc.clone(),
                        key: key.clone(),
                        pin: pin.clone(),
                    }),
                    name: "Open {key}",
                    div { "part": "drawers-row",
                        span { "part": "drawers-detail", "{key.tag()}" }
                        span { "{slot(key)}" }
                        span { "part": "drawers-detail", "{version_name(version)}" }
                    }
                }
            }
        }
    }
}

fn version_name(version: &DatumVersion) -> String {
    match version.heads.as_slice() {
        [] => "no version".to_owned(),
        [head] => format!("version {} · {}", version.clock, short(head)),
        heads => format!("version {} · {} writes at once", version.clock, heads.len()),
    }
}

/// One datum's value: a note as its source, anything else as it is stored.
#[component]
fn Value(
    browser: Browser,
    draft: Option<(DraftId, Draft)>,
    content: Load<std::rc::Rc<DocumentRead>>,
    editable: bool,
    tag: String,
) -> Element {
    let note = match content.ready().and_then(|read| read.value.as_ref()) {
        Some(DatumRead::Accepted { value, .. }) => note_text(value),
        _ => None,
    };
    if let Some((id, draft)) = draft {
        return rsx! {
            if let Load::Failed(error) = content {
                Problem { browser: browser.clone(), error }
            }
            Editor { browser, id, draft, found: note }
        };
    }
    let read = match content {
        Load::Loading => return rsx! { p { role: "status", "Reading…" } },
        Load::Failed(error) => return rsx! { Problem { browser, error } },
        Load::Ready(read) => read,
    };
    if let Some(text) = note {
        return rsx! {
            if editable {
                div { "part": "drawers-actions",
                    Button {
                        variant: ButtonVariant::Outline,
                        onclick: move |()| browser.dispatch(Event::Edit),
                        "Edit"
                    }
                }
            }
            if text.is_empty() {
                p { role: "status", "This note is empty." }
            } else {
                // The source, whatever is written in it: a note's markup is never the shell's.
                pre { "part": "drawers-source", "data-kind": "note", "{text}" }
            }
        };
    }
    match &read.value {
        Some(DatumRead::Accepted { value, .. }) => rsx! {
            p { "part": "drawers-detail", "This build has no view for {tag}. This is the value as it is stored." }
            pre { "part": "drawers-source", "data-kind": "data",
                {serde_json::to_string_pretty(value).expect("a JSON value is written as JSON")}
            }
        },
        Some(DatumRead::Absent { .. }) | None => rsx! {
            p { role: "status", "The document no longer holds this." }
        },
        Some(DatumRead::Pending { reason, .. }) => rsx! {
            Alert { status: Status::Warning, title: "Not checked yet",
                "This device can't tell yet whether the writer was allowed to write this: {reason}"
            }
        },
        Some(DatumRead::Rejected { reason }) => rsx! {
            Alert { status: Status::Danger, title: "Not accepted",
                "Whoever wrote this wasn't allowed to, so it isn't shown: {reason}"
            }
        },
        Some(DatumRead::Undecodable { reason, .. }) => rsx! {
            Alert { status: Status::Danger, title: "Can't be decoded", "{reason}" }
        },
    }
}

/// A draft and what can be done with it. `found` is the note as it is stored now, which the draft
/// is weighed against when the save was refused.
#[component]
fn Editor(browser: Browser, id: DraftId, draft: Draft, found: Option<String>) -> Element {
    let actions = use_list_details();
    // The field owns its text once it is mounted: the draft follows what is typed and is never
    // written back into it, which would move the caret.
    let initial = use_hook(|| draft.text.clone());
    let new = matches!(id, DraftId::New(_));
    let conflict = draft.problem == Some(BrowseError::Conflict);
    let send = {
        let browser = browser.clone();
        let id = id.clone();
        move |event: fn(DraftId) -> Event| browser.dispatch(event(id.clone()))
    };
    rsx! {
        match &draft.problem {
            Some(BrowseError::Conflict) => rsx! {
                Alert { status: Status::Warning, title: "This note changed while you were editing",
                    p { "Nothing was written. The note as it is now is below your draft." }
                }
            },
            Some(error) => rsx! {
                Alert { status: Status::Danger, title: "Not saved",
                    p { "{error}. Your draft is kept." }
                    if new && draft.doc.is_some() {
                        p { "Its document was made. Saving again writes there and doesn't make another." }
                    }
                }
            },
            None => rsx! {},
        }
        textarea {
            "part": "drawers-field",
            "aria-label": "Note text",
            readonly: draft.saving,
            oninput: {
                let browser = browser.clone();
                let id = id.clone();
                move |event| browser.dispatch(Event::Typed(id.clone(), event.value()))
            },
            "{initial}"
        }
        div { "part": "drawers-actions",
            if conflict {
                Button {
                    variant: ButtonVariant::Destructive,
                    disabled: found.is_none(),
                    onclick: { let send = send.clone(); move |()| send(Event::Replace) },
                    "Replace it with mine"
                }
            } else {
                Button {
                    disabled: draft.saving,
                    onclick: { let send = send.clone(); move |()| send(Event::Save) },
                    if draft.saving { "Saving…" } else { "Save" }
                }
            }
            Button {
                variant: ButtonVariant::Ghost,
                disabled: draft.saving,
                onclick: move |()| {
                    send(Event::Discard);
                    // A page that was only its draft has nothing left to show.
                    if new {
                        actions.back();
                    }
                },
                "Discard draft"
            }
        }
        if let (true, Some(found)) = (conflict, &found) {
            h2 { "The note now" }
            pre { "part": "drawers-source", "data-kind": "note", "{found}" }
        }
    }
}

/// The context of the page that is open: its details, and what else its document holds.
#[component]
fn PageContext(browser: Browser) -> Element {
    let state = use_state(&browser);
    let Opened::At(at) = state.opened.clone() else {
        return rsx! { p { role: "status", "Nothing is open." } };
    };
    let holds = matches!(at, Destination::Document { .. } | Destination::Datum { .. });
    let details = rsx! { Facts { browser: browser.clone(), state: state.clone(), at: at.clone() } };
    // A drawer's page already lists what it holds, so there is nothing to choose between here.
    if !holds {
        return rsx! { Shell { state: "context", title: "This drawer", {details} } };
    }
    rsx! {
        Shell {
            state: "context",
            title: "This document",
            Tabs {
                label: "Context",
                items: vec![
                    TabItem::new("details", "Details"),
                    TabItem::new("contents", "Contents"),
                ],
                value: state.context_tab.as_str().to_owned(),
                on_value_change: {
                    let browser = browser.clone();
                    move |value: String| {
                        browser.dispatch(Event::SelectContextTab(ContextTab::from_str(&value)));
                    }
                },
                renderer: use_renderer(),
                TabPanel { value: "details", {details} }
                TabPanel { value: "contents",
                    match content(&state, &at) {
                        Load::Loading => rsx! { p { role: "status", "Reading the document…" } },
                        Load::Failed(error) => rsx! { Problem { browser, error } },
                        Load::Ready(read) => rsx! { Holds { browser, at: at.clone(), read } },
                    }
                }
            }
        }
    }
}

#[component]
fn Facts(browser: Browser, state: State, at: Destination) -> Element {
    let drawer = at.drawer();
    let view = state.drawer(drawer);
    let mut facts = vec![(
        "Drawer",
        format!("{} ({})", drawer_name(view, drawer), drawer.drawer),
    )];
    if let Some(view) = view {
        facts.push(("Your access", standing_name(view.standing).to_owned()));
        if matches!(at, Destination::Drawer(_)) {
            facts.push(("Lists", plural(view.docs.len(), "document")));
            facts.push(("Described by", drawer.descriptor.to_string()));
        }
    }
    let page = state.page.as_ref().filter(|page| page.at == at);
    let heads = page.and_then(Page::heads).map(<[ChangeHash]>::to_vec);
    if let Destination::Document { doc, .. } | Destination::Datum { doc, .. } = &at {
        facts.push(("Document", doc.to_string()));
    }
    let mut exact = None;
    if let Destination::Datum {
        drawer,
        doc,
        key,
        pin,
    } = &at
    {
        facts.push(("Key", key.to_string()));
        let version = page
            .and_then(|page| page.content.ready())
            .and_then(|read| read.datums.get(key));
        if let Some(version) = version {
            facts.push(("Version", version_name(version)));
        }
        if pin.is_none() {
            exact = heads.clone().map(|heads| Destination::Datum {
                drawer: drawer.clone(),
                doc: doc.clone(),
                key: key.clone(),
                pin: Some(heads),
            });
        }
    }
    if let Some(heads) = &heads {
        let heads: Vec<_> = heads.iter().map(ToString::to_string).collect();
        facts.push(("Read at", heads.join(", ")));
    }
    rsx! {
        dl { "part": "drawers-facts",
            for (name, value) in facts {
                div { key: "{name}",
                    dt { "{name}" }
                    dd { "{value}" }
                }
            }
        }
        if matches!(at, Destination::Drawer(_)) {
            {super::hosting::details(&browser, &state, drawer, None)}
        }
        if let Some(exact) = exact {
            div { "part": "drawers-rows",
                ListRow {
                    id: browser.token(&exact),
                    name: "Open this exact version",
                    "Open this exact version"
                }
            }
        }
    }
}
