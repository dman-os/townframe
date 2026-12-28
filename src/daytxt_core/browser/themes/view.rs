//! What Themes draws: the library, or the one theme its address names.
use std::rc::Rc;

use big_cabinet_core::DatumKey;
use big_cabinet_core::DocId;
use big_cabinet_core::ReferenceDocId;
use big_cabinet_core::drawer::node::DrawerRef;
use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Status;
use clay_dioxus_kit::use_pane_rack;
use clay_mdk::Capability;
use clay_mdk::Error;
use clay_mdk::Link;
use clay_mdk::Nsid;
use clay_mdk::PropValue;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::Stylesheet;
use clay_mdk::hooks::use_ref_status;
use clay_mdk::hooks::use_rows;
use clay_mdk::host::LightDomStylesheets;
use clay_mdk::host::refuse_fetching_stylesheet;
use daytxt_views::location::Location;
use dioxus::prelude::*;
use micro_shell::locations::Place;
use micro_theme_lab_manifest::EditorInputs;
use micro_theme_lab_manifest::SAVE;
use micro_theme_lab_manifest::SaveRequest;

use super::Shelves;
use super::StoredTheme;
use super::micro::Library;
use super::micro::Seed;
use super::preview::Preview;
use crate::browser::BrowseError;
use crate::tools;

const STYLES: &str = include_str!("styles.css");

/// The looks that come with the app, plainest first. The default is no theme at all.
const INCLUDED: [(&str, &str, &str); 5] = [
    ("Default", "One sheet of paper, and ink.", ""),
    (
        "Sheets",
        "Torn paper, the page you opened last on top.",
        include_str!("looks/sheets.css"),
    ),
    (
        "Curta",
        "A pocket calculator: a round dial and engraved labels.",
        include_str!("looks/curta.css"),
    ),
    (
        "Camera",
        "A field camera, held close.",
        include_str!("looks/camera.css"),
    ),
    (
        "Bench",
        "The same camera, set down on a pale bench.",
        include_str!("looks/bench.css"),
    ),
];

/// What "New theme" starts from: enough to see how a theme is written.
const STARTER: &str = "\
/* Set the app's tokens on :host. light-dark() gives a value for each mode. */
:host {
  --ct-color-canvas: light-dark(#fbf7ef, #1c1a17);
  --ct-color-surface: light-dark(#fbf7ef, #1c1a17);
  --ct-color-primary: light-dark(#8a3b1f, #e0a183);
}

/* Restyle a part of the app by its class. */
.ct-list-row {
  border-radius: 0;
}
";

/// What the mount's address asks for. The address is fixed for the life of a mount ([`Place`]).
enum Page {
    Library,
    New,
    Theme(DrawerRef, DocId, DatumKey),
}

impl Page {
    fn of(address: Option<&str>) -> Result<Self, &'static str> {
        let Some(address) = address else {
            return Ok(Self::Library);
        };
        match Location::from_fragment(address) {
            Ok(Location::Tool(tool)) if tool.contract == tools::THEME_EDITOR => Ok(Self::New),
            Ok(Location::Datum(datum)) => {
                let reference = datum.subject.location().reference();
                let ReferenceDocId::Concrete(doc) = reference.document() else {
                    unreachable!("an address names a concrete document")
                };
                if !reference.heads().is_empty() || datum.subject.location().fragment().is_some() {
                    return Err(
                        "This address names an older version of a theme, or a part of one. \
                                Only a whole theme as it is now can be opened here.",
                    );
                }
                let through = datum
                    .through
                    .as_ref()
                    .ok_or("This address does not say which drawer the theme is in.")?;
                Ok(Self::Theme(
                    through.drawer_ref(),
                    doc.clone(),
                    reference.key().clone(),
                ))
            }
            _ => Ok(Self::Library),
        }
    }
}

pub(super) fn library(library: Library) -> Element {
    let place = use_context::<Place>();
    use_pane_rack(rsx! { PresentationSlot { reference: library.navigation_rack.clone() } });
    let page = use_hook(|| Rc::new(Page::of(place.address())));
    match &*page {
        Ok(Page::Library) => rsx! { Gallery { library } },
        Ok(Page::New) => rsx! { NewTheme { library } },
        Ok(Page::Theme(drawer, doc, key)) => rsx! {
            OpenTheme { library, drawer: drawer.clone(), doc: doc.clone(), datum: key.clone() }
        },
        Err(reason) => notice("Theme", Status::Danger, reason),
    }
}

/// A page that has only something to say.
fn notice(title: &str, status: Status, text: &str) -> Element {
    rsx! {
        PanelPage { app_bar: rsx! { AppBar { title } },
            Stylesheet { css: STYLES }
            div { class: "ct-themes",
                Alert { status, "{text}" }
            }
        }
    }
}

/// Applies `css` and tells the reader only what they would not see: that it was refused.
fn use_apply(place: &Place) -> (Signal<Option<String>>, Callback<Rc<str>>) {
    let mut failure = use_signal(|| None::<String>);
    let place = place.clone();
    let apply = use_callback(move |css: Rc<str>| {
        let place = place.clone();
        spawn(async move {
            failure.set(place.apply(css.to_string()).await.err());
        });
    });
    (failure, apply)
}

fn open_editor(library: &Library, place: &Place, seed: Seed) {
    *library.kept.seed.borrow_mut() = Some(seed);
    place.open(tools::tool_address(tools::THEME_EDITOR));
}

#[component]
fn Gallery(library: Library) -> Element {
    let place = use_context::<Place>();
    let (failure, apply) = use_apply(&place);
    let shelves = use_signal(Shelves::new);
    let mut stopped = use_signal(|| None::<BrowseError>);
    use_future({
        let library = library.clone();
        move || {
            let library = library.clone();
            async move {
                let error = library
                    .session
                    .follow_themes(|read| {
                        let mut shelves = shelves;
                        if *shelves.peek() != read {
                            shelves.set(read);
                        }
                    })
                    .await;
                stopped.set(Some(error));
            }
        }
    });

    let applied = place.use_theme();
    let shelves = shelves();
    let stored: Vec<&StoredTheme> = shelves
        .values()
        .flatten()
        .flat_map(|shelf| &shelf.themes)
        .collect();
    let unreadable: usize = shelves
        .values()
        .flatten()
        .map(|shelf| shelf.unreadable)
        .sum();
    let closed = shelves.values().filter(|shelf| shelf.is_err()).count();
    // What is on screen but in no card: applied from the lab and never saved, or a saved theme that
    // was edited since.
    let unsaved = applied.as_ref().filter(|css| {
        !INCLUDED.iter().any(|(.., look)| look == css)
            && !stored.iter().any(|stored| stored.theme.css == **css)
    });

    let start = {
        let (library, place) = (library.clone(), place.clone());
        move |seed: Seed| open_editor(&library, &place, seed)
    };
    let fresh = start.clone();
    let trailing = rsx! {
        Button {
            variant: ButtonVariant::Outline,
            onclick: move |()| fresh(Seed { title: "New theme".into(), css: STARTER.into() }),
            "New theme"
        }
    };
    rsx! {
        PanelPage { app_bar: rsx! { AppBar { title: "Themes", trailing } },
            Stylesheet { css: STYLES }
            div { class: "ct-themes",
                p { "part": "themes-lead",
                    "Apply changes how the app looks on this device. A theme you save is kept in a drawer of its own, so you can share it from Cabinet."
                }
                if let Some(problem) = failure() {
                    Alert { status: Status::Danger, "Not applied: {problem}" }
                }
                if let Some(css) = unsaved {
                    section { "aria-label": "Current look",
                        h2 { "Current look" }
                        div { "part": "themes-grid",
                            Entry {
                                title: "Not saved",
                                note: "In use now, and not kept as a theme.",
                                css: Rc::<str>::from(css.as_str()),
                                in_use: true,
                                edit: "Save as a theme",
                                apply,
                                on_edit: {
                                    let start = start.clone();
                                    let css = css.clone();
                                    move |()| start(Seed { title: "My theme".into(), css: css.clone() })
                                },
                            }
                        }
                    }
                }
                section { "aria-label": "Your themes",
                    h2 { "Your themes" }
                    if stored.is_empty() {
                        p { "part": "themes-note",
                            "Themes you save, and themes in drawers shared with you, appear here."
                        }
                    }
                    div { "part": "themes-grid",
                        for theme in stored {
                            Entry {
                                key: "{theme.address()}",
                                title: theme.theme.title.clone(),
                                note: if theme.writable { "" } else { "Shared with you to read." },
                                css: Rc::<str>::from(theme.theme.css.as_str()),
                                in_use: applied.as_ref() == Some(&theme.theme.css),
                                edit: if theme.writable { "Edit" } else { "Edit a copy" },
                                apply,
                                on_edit: {
                                    let place = place.clone();
                                    let address = theme.address();
                                    move |()| place.open(address.clone())
                                },
                            }
                        }
                    }
                    if unreadable > 0 {
                        p { "part": "themes-note", "{unreadable} more cannot be read by this version of the app." }
                    }
                    if closed > 0 {
                        p { "part": "themes-note", "The themes of {closed} more drawers cannot be listed right now." }
                    }
                    if let Some(error) = stopped() {
                        Alert { status: Status::Danger, "Your themes cannot be listed: {error}" }
                    }
                }
                section { "aria-label": "Included",
                    h2 { "Included" }
                    div { "part": "themes-grid",
                        for (title , note , css) in INCLUDED {
                            Entry {
                                key: "{title}",
                                title,
                                note,
                                css: Rc::<str>::from(css),
                                in_use: applied.as_deref() == Some(css),
                                edit: "Edit a copy",
                                apply,
                                on_edit: {
                                    let start = start.clone();
                                    move |()| {
                                        start(Seed {
                                            title: format!("My {title}"),
                                            css: if css.is_empty() { STARTER } else { css }.into(),
                                        })
                                    }
                                },
                            }
                        }
                    }
                }
            }
        }
    }
}

/// One theme of the library: what it looks like, its source, and what can be done with it.
#[component]
fn Entry(
    title: String,
    note: String,
    css: Rc<str>,
    in_use: bool,
    /// What opening it in the editor is called here.
    edit: String,
    apply: Callback<Rc<str>>,
    on_edit: EventHandler<()>,
) -> Element {
    // The shell would refuse it too. Saying so here keeps the preview from fetching what the app
    // may not.
    let refusal = use_memo(use_reactive((&css,), |(css,)| {
        refuse_fetching_stylesheet(&css).err()
    }));
    let previews = try_consume_context::<LightDomStylesheets>().is_none();
    rsx! {
        article { "part": "theme", "aria-label": "{title}",
            if previews && refusal().is_none() {
                div { "part": "theme-preview", Preview { css: Rc::clone(&css) } }
            }
            header { "part": "theme-head",
                h3 { "{title}" }
                if in_use {
                    span { "part": "theme-in-use", "In use" }
                }
            }
            if !note.is_empty() {
                p { "part": "themes-note", "{note}" }
            }
            if let Some(reason) = refusal() {
                p { "part": "themes-note", "Cannot be applied: {reason}." }
            }
            div { "part": "theme-actions",
                Button {
                    variant: ButtonVariant::Outline,
                    label: format!("Apply {title}"),
                    disabled: in_use || refusal().is_some(),
                    onclick: {
                        let css = Rc::clone(&css);
                        move |()| apply.call(Rc::clone(&css))
                    },
                    "Apply"
                }
                Button {
                    variant: ButtonVariant::Outline,
                    label: format!("{edit}: {title}"),
                    onclick: move |()| on_edit.call(()),
                    "{edit}"
                }
            }
            Source { css }
        }
    }
}

#[component]
fn Source(css: Rc<str>, #[props(default)] open: bool) -> Element {
    rsx! {
        details { "part": "theme-source", open,
            summary { "Source" }
            if css.is_empty() {
                p { "part": "themes-note", "No CSS of its own: this is the app as it comes." }
            } else {
                pre { tabindex: "0", "{css}" }
            }
        }
    }
}

/// The editor on a theme that has no drawer yet.
#[component]
fn NewTheme(library: Library) -> Element {
    let place = use_context::<Place>();
    let applied = place.use_theme();
    // The seed is only in memory, so a reload starts from what is applied instead.
    let mut seed = use_signal(|| library.kept.seed.borrow().clone());
    use_effect(use_reactive!(|(applied,)| {
        let unset = seed.peek().is_none();
        if let Some(css) = applied.filter(|_| unset) {
            seed.set(Some(Seed {
                title: "My theme".into(),
                css: if css.is_empty() { STARTER.into() } else { css },
            }));
        }
    }));
    match seed() {
        None => notice("New theme", Status::Info, "Reading the current look…"),
        Some(seed) => rsx! { Editing { library, seed, stored: None } },
    }
}

/// The editor on the theme an address names.
#[component]
fn OpenTheme(library: Library, drawer: DrawerRef, doc: DocId, datum: DatumKey) -> Element {
    let read = use_resource({
        let library = library.clone();
        move || {
            let (library, drawer) = (library.clone(), drawer.clone());
            let (doc, datum) = (doc.clone(), datum.clone());
            async move { library.session.theme(&drawer, &doc, &datum).await }
        }
    });
    match read() {
        None => notice("Theme", Status::Info, "Opening the theme…"),
        Some(Err(error)) => notice(
            "Theme",
            Status::Danger,
            &format!("This theme cannot be opened: {error}."),
        ),
        Some(Ok(stored)) => rsx! {
            Editing {
                library,
                seed: Seed { title: stored.theme.title.clone(), css: stored.theme.css.clone() },
                stored: Some(stored),
            }
        },
    }
}

/// Theme Lab on one theme, and the saving it asks for. `seed` and `stored` are where it starts; a
/// save moves the stored version on from there.
#[component]
fn Editing(library: Library, seed: Seed, stored: Option<StoredTheme>) -> Element {
    let place = use_context::<Place>();
    let mut current = use_signal(|| stored);
    let save = use_hook(|| {
        let owner = library.clone();
        let guard = library
            .context
            .bind_callback(Nsid::literal(SAVE), move |request: SaveRequest| {
                let (library, place) = (owner.clone(), place.clone());
                async move {
                    let stored = current.try_peek().ok().and_then(|stored| stored.clone());
                    match stored {
                        Some(stored) if !request.copy => {
                            let saved = library.save_over(&stored, request).await;
                            // The page may have been left while this was being written.
                            if let (Ok(mut current), Ok(now)) = (
                                current.try_write(),
                                saved.as_ref().or_else(|e| e.1.as_deref().ok_or(())),
                            ) {
                                *current = Some(now.clone());
                            }
                            saved.map(drop).map_err(|(error, _)| error)
                        }
                        _ => {
                            let founded = library.save_new(request).await?;
                            place.open(founded.address());
                            Ok(())
                        }
                    }
                }
            })
            .expect("a mounted view belongs to a live activation");
        let handle = guard.capability().expect("the callback was just bound");
        Rc::new((guard, handle))
    });

    let shown = current();
    let (title, css, writable) = match &shown {
        Some(stored) => (&stored.theme.title, &stored.theme.css, stored.writable),
        None => (&seed.title, &seed.css, false),
    };
    let title = if shown.is_some() && !writable {
        format!("My {title}")
    } else {
        title.clone()
    };
    let css = Rc::<str>::from(css.as_str());
    let props = PropValue::encode(
        &EditorInputs {
            title: title.clone(),
            css: css.to_string(),
            writable,
            on_save: Link::at(0),
        },
        vec![save.1.clone()],
    );
    // Bound or not for the life of the activation, so the hook runs on every render or on none.
    let editors = library.editors.as_ref().map(use_rows);
    let editor = editors
        .as_ref()
        .and_then(|rows| rows.first())
        .map(|row| row.links[row.value.editor.index()].clone());
    match (editor, props) {
        (_, Err(_)) => rsx! {
            Unedited { title, css, why: "This theme is too long to edit here." }
        },
        (None, _) => rsx! {
            Unedited { title, css, why: "Theme Lab, which edits themes, is not installed." }
        },
        (Some(reference), Ok(props)) => rsx! { Lab { reference, props, title, css } },
    }
}

#[component]
fn Lab(reference: Capability, props: PropValue, title: String, css: Rc<str>) -> Element {
    match use_ref_status(&reference).blocked_reason() {
        // Theme Lab's own page carries the way out, so until it is there this page supplies one.
        None => rsx! {
            PresentationSlot {
                reference,
                props,
                placeholder_chrome: rsx! { PanelPage { app_bar: rsx! { AppBar { title } }, "" } },
            }
        },
        Some(reason) => rsx! {
            Unedited {
                title,
                css,
                why: "Theme Lab, which edits themes, cannot open: {reason}. You can turn it on in Settings.",
            }
        },
    }
}

/// A theme that can be looked at and applied, but not edited here.
#[component]
fn Unedited(title: String, css: Rc<str>, why: String) -> Element {
    let place = use_context::<Place>();
    let (failure, apply) = use_apply(&place);
    let in_use = place.use_theme().as_deref() == Some(&*css);
    let trailing = rsx! {
        Button {
            variant: ButtonVariant::Outline,
            disabled: in_use,
            onclick: {
                let css = Rc::clone(&css);
                move |()| apply.call(Rc::clone(&css))
            },
            if in_use { "Applied" } else { "Apply" }
        }
    };
    rsx! {
        PanelPage { app_bar: rsx! { AppBar { title, trailing } },
            Stylesheet { css: STYLES }
            div { class: "ct-themes",
                Alert { status: Status::Info, "{why}" }
                if let Some(problem) = failure() {
                    Alert { status: Status::Danger, "Not applied: {problem}" }
                }
                Source { css, open: true }
            }
        }
    }
}

impl Library {
    /// Saves over `stored`. After a conflict the failure carries the theme as it is now, so that
    /// saving again is a decision about that version and not a second failure.
    async fn save_over(
        &self,
        stored: &StoredTheme,
        request: SaveRequest,
    ) -> Result<StoredTheme, (Error, Option<Box<StoredTheme>>)> {
        match self
            .session
            .save_theme(stored, request.title, request.css)
            .await
        {
            Ok(saved) => Ok(saved),
            Err(BrowseError::Conflict) => {
                let now = self
                    .session
                    .theme(&stored.drawer, &stored.doc, &stored.key)
                    .await
                    .ok()
                    .map(Box::new);
                Err((
                    Error::Rejected(
                        "it was changed somewhere else since you opened it. Save again to replace \
                         that version, or save yours as a new theme to keep both."
                            .into(),
                    ),
                    now,
                ))
            }
            Err(error) => Err((Error::Rejected(error.to_string()), None)),
        }
    }

    /// Founds a drawer for the theme and stores it there.
    async fn save_new(&self, request: SaveRequest) -> Result<StoredTheme, Error> {
        let rejected = |error: BrowseError| Error::Rejected(error.to_string());
        let founded = self.kept.founded.borrow().clone();
        let drawer = match founded {
            Some(drawer) => drawer,
            None => {
                let drawer = self.session.create_drawer().await.map_err(rejected)?;
                *self.kept.founded.borrow_mut() = Some(drawer.clone());
                drawer
            }
        };
        let stored = self
            .session
            .put_theme(&drawer, request.title, request.css)
            .await
            .map_err(rejected)?;
        *self.kept.founded.borrow_mut() = None;
        *self.kept.seed.borrow_mut() = None;
        Ok(stored)
    }
}
