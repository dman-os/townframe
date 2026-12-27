//! The theme lab, authored once against the MDK's [`Context`]: the editor of one theme, and the home
//! of iterating on the design language. A theme is one stylesheet of CSS text. Whoever holds the
//! theme mounts the lab with its name and text ([`EditorInputs`]); the lab shows them as a draft,
//! previews the draft on the specimen board (every foundation and kit component page,
//! `clay_dioxus_specimens`), and offers two separate acts. Save hands the draft back to whoever
//! holds the theme, which stores it and changes nothing on screen. Apply sends it to the shell,
//! which restyles this device and stores no theme.
//!
//! The preview is the draft as this micro's own stylesheet (`Stylesheet`), which sits above the
//! host's applied theme in every mount. `unthemed_css` goes between the two, so the lab shows the
//! draft over the app's default look and not over whatever theme happens to be on. The host
//! refuses an applied theme that could make it fetch anything (`url(`, `@import`, `image-set(`,
//! ...); the preview is sanitized by the same rule on its way to the mount, so a draft's fetch paths
//! are silently absent from the preview and Apply reports the refusal.
//!
//! [`clay_mdk::export_micro!`] exports the lab as the `micro-client` guest on wasm32-wasip3 and as
//! the native `ACTIVATE` entry everywhere else.
use std::collections::BTreeMap;
use std::rc::Rc;

use clay_dioxus_kit::Alert;
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::Renderer;
use clay_dioxus_kit::Status as Tone;
use clay_dioxus_kit::unthemed_css;
use clay_dioxus_kit::use_pane_rack;
use clay_dioxus_specimens::AlertSpecimens;
use clay_dioxus_specimens::AppBarSpecimens;
use clay_dioxus_specimens::ButtonSpecimens;
use clay_dioxus_specimens::CardSpecimens;
use clay_dioxus_specimens::ChipSpecimens;
use clay_dioxus_specimens::DrawerSpecimens;
use clay_dioxus_specimens::Foundation;
use clay_dioxus_specimens::FoundationPage;
use clay_dioxus_specimens::ListDetailsSpecimens;
use clay_dioxus_specimens::ListRowSpecimens;
use clay_dioxus_specimens::NavButtonSpecimens;
use clay_dioxus_specimens::PanelPageSpecimens;
use clay_dioxus_specimens::ScrubStripSpecimens;
use clay_dioxus_specimens::SectionsSpecimens;
use clay_dioxus_specimens::SeparatorSpecimens;
use clay_dioxus_specimens::SheetSpecimens;
use clay_dioxus_specimens::TabsSpecimens;
use clay_mdk::Capability;
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::Stylesheet;
use clay_mdk::hooks::use_view_props;
use dioxus::prelude::*;
use micro_shell_manifest::ThemeSheet;
use micro_theme_lab_manifest::EditorInputs;
use micro_theme_lab_manifest::SHELL_GET_THEME;
use micro_theme_lab_manifest::SHELL_NAVIGATION_RACK;
use micro_theme_lab_manifest::SHELL_SET_THEME;
use micro_theme_lab_manifest::SaveRequest;
use micro_theme_lab_manifest::ThemeEditor;

/// What the view asks of the host: the shell's navigation rack, and the theme calls, which a
/// view may await (`Capability::call` runs them on a task of the incarnation).
#[derive(Clone)]
struct Host {
    navigation_rack: Capability,
    get_theme: Capability,
    set_theme: Capability,
}

async fn activate(context: Context) -> Result<(), Error> {
    let required = |binding: &str| {
        context
            .require(binding)
            .expect("a required binding is always resolved")
            .clone()
    };
    let host = Host {
        navigation_rack: required(SHELL_NAVIGATION_RACK),
        get_theme: required(SHELL_GET_THEME),
        set_theme: required(SHELL_SET_THEME),
    };
    context.publish_view::<ThemeEditor>(move || view(host.clone()))?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_theme_lab_manifest::manifest);

/// The lab's own stylesheet: the layout of its parts, the monospace field and the text roles, which
/// the kit has no component for. It names no colour that is not a kit token. While the draft
/// previews, the draft follows it in the same `Stylesheet` (a micro has one stylesheet, the
/// latest `Stylesheet`), so a draft rule beats a rule here.
const STYLES: &str = include_str!("styles.css");

/// A theme's name and text.
#[derive(Clone, PartialEq)]
struct Sheet {
    title: String,
    css: String,
}

/// The outcome the status line shows after the last Save or Apply.
#[derive(Clone, PartialEq)]
enum Status {
    Idle,
    Busy,
    Done(&'static str),
    /// The act that did not happen, and the reason as it was given.
    Failed(&'static str, String),
}

/// The lab's model and view in one root-scope render. `render` runs in a component scope of its
/// own for each mount, so these signals belong to one surface.
fn view(host: Host) -> Element {
    let props = use_view_props::<EditorInputs>();
    let supplied = Sheet {
        title: props.value.title.clone(),
        css: props.value.css.clone(),
    };
    let writable = props.value.writable;
    // What the shell applies now; read once on mount and again after each Apply. It only decides
    // whether Apply has anything to do.
    let mut applied = {
        let host = host.clone();
        use_resource(move || {
            let host = host.clone();
            async move { host.get_theme.call::<(), ThemeSheet>(&()).await }
        })
    };
    // The draft, `None` until the first edit: until then the fields follow the stored theme, and
    // Revert returns to that state.
    let mut draft = use_signal(|| None::<Sheet>);
    // What a save just stored. The library's own copy arrives a moment later as new inputs, and
    // until it does the fields must not fall back to the text they had before.
    let mut saved = use_signal(|| None::<Sheet>);
    use_effect(use_reactive((&supplied,), move |_arrived| saved.set(None)));
    let preview = use_signal(|| true);
    let mut status = use_signal(|| Status::Idle);

    use_pane_rack(rsx! { PresentationSlot { reference: host.navigation_rack.clone() } });
    let base = saved().unwrap_or(supplied);
    let sheet = draft().unwrap_or_else(|| base.clone());
    let dirty = sheet != base;
    let on = matches!(&*applied.read(), Some(Ok(theme)) if theme.css == sheet.css);
    let busy = status() == Status::Busy;
    let unnamed = sheet.title.trim().is_empty();

    let on_save = props.link(props.value.on_save);
    let save = {
        let sheet = sheet.clone();
        move |copy: bool| {
            let on_save = on_save.clone();
            let sheet = sheet.clone();
            status.set(Status::Busy);
            spawn(async move {
                let request = SaveRequest {
                    title: sheet.title.trim().to_owned(),
                    css: sheet.css.clone(),
                    copy,
                };
                match on_save.call::<SaveRequest, ()>(&request).await {
                    Ok(()) => {
                        // A copy is another theme: this one still has what it had.
                        if !copy {
                            saved.set(Some(Sheet {
                                title: request.title,
                                css: request.css,
                            }));
                        }
                        draft.set(None);
                        status.set(Status::Done("Saved."));
                    }
                    Err(error) => status.set(Status::Failed("Not saved", error.into_reason())),
                }
            });
        }
    };
    let apply = {
        let css = sheet.css.clone();
        move |()| {
            let host = host.clone();
            let sheet = ThemeSheet { css: css.clone() };
            status.set(Status::Busy);
            spawn(async move {
                match host.set_theme.call::<ThemeSheet, ()>(&sheet).await {
                    Ok(()) => {
                        applied.restart();
                        status.set(Status::Done("Applied to the whole app on this device."));
                    }
                    Err(error) => status.set(Status::Failed("Not applied", error.into_reason())),
                }
            });
        }
    };
    let edit = {
        let sheet = sheet.clone();
        move |change: &dyn Fn(&mut Sheet)| {
            let mut next = sheet.clone();
            change(&mut next);
            draft.set(Some(next));
            status.set(Status::Idle);
        }
    };

    // What the canvas shows, and the width it is framed at; both belong to this mount.
    let selection = use_signal(|| Selection::Foundation(Foundation::Colour));
    let frame = use_signal(|| Frame::Fill);
    let scheme = use_signal(|| CanvasScheme::Inherit);
    // The pages' sections register their mounted handles here (`FoundationSection`), and the
    // Tabs and ScrubStrip pages read the renderer. A micro renders under a browser engine on
    // every host that adopts its shadow root (Wry, the web build); Blitz never shapes this.
    use_context_provider(|| Signal::new(BTreeMap::<String, Rc<MountedData>>::new()));
    use_context_provider(|| Renderer::Browser);

    let sheet_css = if preview() {
        format!("{}\n{STYLES}\n{}", unthemed_css(), sheet.css)
    } else {
        STYLES.to_owned()
    };
    let bar_title = if unnamed {
        "Unnamed theme".to_owned()
    } else {
        sheet.title.clone()
    };
    let mut save_copy = save.clone();
    let mut save_this = save;
    let mut edit_title = edit.clone();
    let mut edit_css = edit;
    let trailing = rsx! {
        Button {
            variant: ButtonVariant::Outline,
            label: "Apply this theme to the app".to_owned(),
            disabled: on || busy,
            onclick: apply,
            if on { "Applied" } else { "Apply" }
        }
        if writable {
            Button {
                label: "Save this theme".to_owned(),
                disabled: !dirty || busy || unnamed,
                onclick: move |()| save_this(false),
                "Save"
            }
        }
    };
    rsx! {
        PanelPage {
            app_bar: rsx! { AppBar { title: bar_title, trailing } },
            // The draft is this micro's stylesheet while it previews, which the host adopts for
            // this mount alone. It follows the lab's own rules in the one stylesheet a micro has.
            Stylesheet { css: sheet_css }
            div { class: "ct-theme-lab",
                Navigator { selection }
                Canvas { selection: selection(), frame, scheme }
                ThemeInspector {
                    sheet,
                    dirty,
                    busy,
                    unnamed,
                    preview,
                    status: status(),
                    on_edit_title: move |value: String| edit_title(&|sheet| sheet.title = value.clone()),
                    on_edit_css: move |value: String| edit_css(&|sheet| sheet.css = value.clone()),
                    on_save_copy: move |()| save_copy(true),
                    on_revert: move |()| {
                        draft.set(None);
                        status.set(Status::Idle);
                    },
                }
            }
        }
    }
}

/// The inspector sidebar: draft name/CSS fields, save-as-new/revert actions, preview toggle and
/// status banner.
#[component]
fn ThemeInspector(
    sheet: Sheet,
    dirty: bool,
    busy: bool,
    unnamed: bool,
    mut preview: Signal<bool>,
    status: Status,
    on_edit_title: EventHandler<String>,
    on_edit_css: EventHandler<String>,
    on_save_copy: EventHandler<()>,
    on_revert: EventHandler<()>,
) -> Element {
    rsx! {
        aside { "part": "theme-lab-inspector", "aria-label": "Inspector",
            section { "part": "theme-lab-editor", "aria-label": "Theme",
                label { "part": "theme-lab-heading", r#for: "theme-name", "Name" }
                input {
                    id: "theme-name",
                    "part": "theme-lab-name",
                    value: "{sheet.title}",
                    oninput: move |event| on_edit_title.call(event.value()),
                }
                label { "part": "theme-lab-heading", r#for: "theme-css", "Theme CSS" }
                textarea {
                    id: "theme-css",
                    "part": "theme-lab-field",
                    spellcheck: "false",
                    rows: "14",
                    value: "{sheet.css}",
                    oninput: move |event| on_edit_css.call(event.value()),
                }
                div { "part": "theme-lab-actions",
                    Button {
                        variant: ButtonVariant::Outline,
                        disabled: busy || unnamed,
                        onclick: move |()| on_save_copy.call(()),
                        "Save as new theme"
                    }
                    Button {
                        variant: ButtonVariant::Outline,
                        label: "Revert to the saved theme".to_owned(),
                        disabled: !dirty || busy,
                        onclick: move |()| on_revert.call(()),
                        "Revert"
                    }
                    label { "part": "theme-lab-toggle",
                        input {
                            r#type: "checkbox",
                            checked: preview(),
                            onchange: move |event| {
                                preview.set(event.checked());
                            },
                        }
                        "Preview the draft here"
                    }
                }
                match status {
                    Status::Idle | Status::Busy => rsx! {},
                    Status::Done(done) => rsx! {
                        Alert { status: Tone::Success, "{done}" }
                    },
                    Status::Failed(act, reason) => rsx! {
                        Alert { status: Tone::Danger, "{act}: {reason}" }
                    },
                }
            }
        }
    }
}

/// What the canvas shows: one entry of the navigator.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Selection {
    Foundation(Foundation),
    Component(Component),
}

/// The kit components the board has a specimen page for.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Component {
    Button,
    Card,
    Alert,
    Chip,
    Tabs,
    Separator,
    AppBar,
    NavButton,
    ListRow,
    ListDetails,
    PanelPage,
    Sections,
    Sheet,
    Drawer,
    ScrubStrip,
}

impl Component {
    const ALL: [Component; 15] = [
        Self::AppBar,
        Self::Alert,
        Self::Button,
        Self::Card,
        Self::Chip,
        Self::Drawer,
        Self::ListDetails,
        Self::ListRow,
        Self::NavButton,
        Self::PanelPage,
        Self::ScrubStrip,
        Self::Sections,
        Self::Separator,
        Self::Sheet,
        Self::Tabs,
    ];

    fn title(self) -> &'static str {
        match self {
            Self::Button => "Button",
            Self::Card => "Card",
            Self::Alert => "Alert",
            Self::Chip => "Chip",
            Self::Tabs => "Tabs",
            Self::Separator => "Separator",
            Self::AppBar => "App bar",
            Self::NavButton => "Nav button",
            Self::ListRow => "List row",
            Self::ListDetails => "List details",
            Self::PanelPage => "Panel page",
            Self::Sections => "Sections",
            Self::Sheet => "Sheet",
            Self::Drawer => "Drawer",
            Self::ScrubStrip => "Scrub strip",
        }
    }

    fn render(self) -> Element {
        match self {
            Self::Button => rsx! { ButtonSpecimens {} },
            Self::Card => rsx! { CardSpecimens {} },
            Self::Alert => rsx! { AlertSpecimens {} },
            Self::Chip => rsx! { ChipSpecimens {} },
            Self::Tabs => rsx! { TabsSpecimens {} },
            Self::Separator => rsx! { SeparatorSpecimens {} },
            Self::AppBar => rsx! { AppBarSpecimens {} },
            Self::NavButton => rsx! { NavButtonSpecimens {} },
            Self::ListRow => rsx! { ListRowSpecimens {} },
            Self::ListDetails => rsx! { ListDetailsSpecimens {} },
            Self::PanelPage => rsx! { PanelPageSpecimens {} },
            Self::Sections => rsx! { SectionsSpecimens {} },
            Self::Sheet => rsx! { SheetSpecimens {} },
            Self::Drawer => rsx! { DrawerSpecimens {} },
            Self::ScrubStrip => rsx! { ScrubStripSpecimens {} },
        }
    }
}

/// The width the canvas renders at: the whole pane, or one of the kit's width classes, so a
/// sheet is judged at phone, tablet and desktop widths without resizing the window.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Frame {
    Fill,
    Compact,
    Medium,
    Expanded,
}

impl Frame {
    const ALL: [Frame; 4] = [Self::Fill, Self::Compact, Self::Medium, Self::Expanded];

    fn title(self) -> &'static str {
        match self {
            Self::Fill => "Fill",
            Self::Compact => "Compact · 390",
            Self::Medium => "Medium · 700",
            Self::Expanded => "Expanded · 960",
        }
    }

    /// The frame's width in CSS pixels, or `None` to fill the pane.
    fn width_px(self) -> Option<u32> {
        match self {
            Self::Fill => None,
            Self::Compact => Some(390),
            Self::Medium => Some(700),
            Self::Expanded => Some(960),
        }
    }
}

/// The scheme the canvas previews under. The canvas sets its own `color-scheme` (ADR 055 §4.2),
/// so a `light-dark()` value inside it resolves to the chosen scheme while the lab's chrome keeps
/// the host's.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CanvasScheme {
    /// No `color-scheme` of its own: the canvas follows the host.
    Inherit,
    Light,
    Dark,
}

impl CanvasScheme {
    const ALL: [CanvasScheme; 3] = [Self::Inherit, Self::Light, Self::Dark];

    fn title(self) -> &'static str {
        match self {
            Self::Inherit => "Follow app",
            Self::Light => "Light",
            Self::Dark => "Dark",
        }
    }

    /// The value of the frame's `data-scheme`, which the lab's stylesheet maps to `color-scheme`.
    fn attr(self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::Light => "light",
            Self::Dark => "dark",
        }
    }
}

/// The navigator: every section of the lab, grouped as the foundations and the
/// components. One entry is current; the canvas shows it.
#[component]
fn Navigator(selection: Signal<Selection>) -> Element {
    let mut selection = selection;
    let entry = move |title: &'static str, target: Selection| {
        rsx! {
            Button {
                key: "{title}",
                variant: ButtonVariant::Ghost,
                current: selection() == target,
                onclick: move |()| selection.set(target),
                "{title}"
            }
        }
    };
    rsx! {
        nav { "part": "theme-lab-navigator", "aria-label": "Theme lab sections",
            h2 { "part": "theme-lab-group", "Tokens" }
            for foundation in Foundation::ALL {
                {entry(foundation.title(), Selection::Foundation(foundation))}
            }
            h2 { "part": "theme-lab-group", "Components" }
            for component in Component::ALL {
                {entry(component.title(), Selection::Component(component))}
            }
        }
    }
}

/// The canvas: the toolbar, then the current section inside the chosen frame. It renders inside
/// the lab's mount, so the draft previewing as the lab's stylesheet restyles every cell before
/// anything is applied. One section at a time: everything in one render would be one oversized
/// batch.
#[component]
fn Canvas(selection: Selection, frame: Signal<Frame>, scheme: Signal<CanvasScheme>) -> Element {
    let mut frame = frame;
    let mut scheme = scheme;
    let width = frame()
        .width_px()
        .map(|px| format!("max-width:{px}px;"))
        .unwrap_or_default();
    rsx! {
        // Not a `main`: the shell's frame is the page's one.
        section { "part": "theme-lab-canvas", "aria-label": "Preview",
            div { "part": "theme-lab-toolbars",
                div { "part": "theme-lab-toolbar", role: "toolbar", "aria-label": "Canvas",
                    span { "part": "theme-lab-label", "Width" }
                    for each in Frame::ALL {
                        Button {
                            key: "{each.title()}",
                            variant: ButtonVariant::Outline,
                            pressed: Some(frame() == each),
                            onclick: move |()| frame.set(each),
                            "{each.title()}"
                        }
                }
            }
            div { "part": "theme-lab-toolbar", role: "toolbar", "aria-label": "Canvas scheme",
                span { "part": "theme-lab-label", "Scheme" }
                for each in CanvasScheme::ALL {
                    Button {
                        key: "{each.title()}",
                        variant: ButtonVariant::Outline,
                        pressed: Some(scheme() == each),
                        onclick: move |()| scheme.set(each),
                        "{each.title()}"
                    }
                }
            }
            }
            div {
                "part": "theme-lab-frame",
                "data-scheme": scheme().attr(),
                style: "{width}",
                match selection {
                    Selection::Foundation(foundation) => rsx! { FoundationPage { foundation } },
                    Selection::Component(component) => component.render(),
                }
            }
        }
    }
}
