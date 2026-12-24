use super::*;
use crate::browser::view::drawer_name;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonSize;
use clay_dioxus_kit::ButtonVariant;
use clay_mdk::hooks::Stylesheet;

#[component]
pub(super) fn Editor() -> Element {
    let Controls { state, send } = use_context();
    let runtime = use_context::<CompositionRuntime>();
    let view = state();
    let busy = view.busy;
    let mut address = use_signal(String::new);
    let mut switching = use_signal(|| false);
    let mut label = use_signal(String::new);
    rsx! {
        div { class: "ct-drawers",
            Stylesheet { css: include_str!("../styles.css") }
            section { "part": "drawers-body", "aria-label": "Navigation profile",
                if let Some(error) = &view.error { p { role: "alert", "{error}" } }
                if let Some(conflict) = &view.conflict {
                    p { "Your unsaved order and labels:" }
                    ol { for (_, title, _) in conflict.iter() { li { "{title}" } } }
                    p { "The current entries are below. Review before editing again." }
                }
                if let Some(fragment) = &view.created_view {
                    p { "The view was saved. Pin its address instead of creating another copy." }
                    input { readonly: true, "aria-label": "Saved view address", value: "{fragment}", "part": "people-input" }
                }
                if let Some(Selection::Selected(selected)) = &view.selection {
                    label { "Profile document"
                        input { readonly: true, value: "{selected.document}", "part": "people-input", "data-kind": "mono" }
                    }
                    p { "part": "drawers-detail", "Drawer {selected.drawer.drawer}" }
                }
                if let Some(rows) = &view.entries {
                    h2 { "Home and sidebar" }
                    for (index, (key, title, _)) in rows.iter().enumerate() {
                        Occurrence { key: "{key}", id: key.clone(), title: title.clone(), index, count: rows.len(), busy }
                    }
                    h2 { "Add an entry" }
                    div { "part": "drawers-actions",
                        for (name, contract) in runtime.tools.offers() {
                            Button {
                                key: "{contract}", variant: ButtonVariant::Outline, disabled: busy,
                                onclick: {
                                    let label = name.clone();
                                    let fragment = format!("#/tool/{contract}");
                                    move |()| send.call(Action::Pin(label.clone(), fragment.clone()))
                                },
                                "Pin {name}"
                            }
                        }
                    }
                    p { "Create a saved view of the themes in this profile’s drawer. Anyone with access to the drawer can read the view and saved stylesheets." }
                    div { "part": "drawers-actions",
                        Button { disabled: busy, onclick: move |()| send.call(Action::CreateView), "Create and pin Themes" }
                    }
                    label { "Label"
                        input { "part": "people-input", value: "{label}", oninput: move |event| label.set(event.value()) }
                    }
                    label { "Location"
                        input { "part": "people-input", placeholder: "#/view/…", value: "{address}", oninput: move |event| address.set(event.value()) }
                    }
                    div { "part": "drawers-actions",
                        Button { disabled: busy || label().trim().is_empty() || address().trim().is_empty(),
                            onclick: move |()| send.call(Action::Pin(label(), address())), "Pin location" }
                    }
                } else if let Some(Selection::EmptyV1 { drawer, .. }) = &view.selection {
                    p { "Setup is unfinished in drawer {drawer.drawer}." }
                    Button { disabled: busy, onclick: move |()| send.call(Action::Resume), "Resume setup" }
                }
                if view.loaded && (view.entries.is_none() || switching()) {
                    Choose { new: view.selection.is_none(), busy }
                }
                div { "part": "drawers-actions",
                    if view.entries.is_some() {
                        Button { variant: ButtonVariant::Ghost, disabled: busy, onclick: move |()| switching.toggle(),
                            if switching() { "Close profile chooser" } else { "Switch profile" }
                        }
                    }
                    Button { variant: ButtonVariant::Ghost, disabled: busy, onclick: move |()| send.call(Action::Reload), "Reload profile" }
                    if busy { span { role: "status", "Updating…" } }
                }
            }
        }
    }
}

#[component]
fn Choose(new: bool, busy: bool) -> Element {
    let Controls { send, .. } = use_context();
    let session = use_context::<CompositionRuntime>().navigation.unwrap();
    let drawers = use_resource(move || {
        let session = session.clone();
        async move { session.drawers().await }
    });
    let mut document = use_signal(String::new);
    let parsed = document().trim().parse::<big_cabinet_core::DocId>().ok();
    rsx! {
        h2 { "Choose a navigation profile" }
        if new {
            p { "Create a profile in a drawer you own, or enter an existing profile’s document ID and choose its drawer. The drawer’s readers can see your labels and locations." }
        } else {
            p { "Restore access and reload, or select an existing profile by document ID and drawer." }
        }
        label { "Existing profile ID"
            input { "part": "people-input", value: "{document}", oninput: move |event| document.set(event.value()) }
        }
        if !document().trim().is_empty() && parsed.is_none() { p { role: "alert", "Enter a document ID." } }
        match &*drawers.read() {
            Some(Ok(rows)) => rsx! {
                if !rows.iter().any(|row| row.standing == Standing::Owner) {
                    p { "To create a new profile, first create a drawer in Cabinet." }
                }
                for row in rows.iter().filter(|row| !matches!(row.standing, Standing::Lapsed | Standing::Relay)) {
                    div { key: "{row.drawer.drawer}", "part": "drawers-actions",
                        span { {drawer_name(Some(row), &row.drawer)} }
                        if new && row.standing == Standing::Owner && document().trim().is_empty() {
                            Button { disabled: busy, onclick: {
                                let drawer = row.drawer.clone();
                                move |()| send.call(Action::Setup(drawer.clone()))
                            }, "Create profile" }
                        }
                        if let Some(id) = parsed.clone() {
                            Button { disabled: busy, onclick: {
                                let drawer = row.drawer.clone();
                                move |()| send.call(Action::Select(ProfileRef { document: id.clone(), drawer: drawer.clone() }))
                            }, "Use this profile" }
                        }
                    }
                }
            },
            Some(Err(error)) => rsx! { p { role: "alert", "{error}" } },
            None => rsx! { p { role: "status", "Loading drawers…" } },
        }
    }
}

#[component]
fn Occurrence(id: DatumKey, title: String, index: usize, count: usize, busy: bool) -> Element {
    let Controls { send, .. } = use_context();
    let mut name = use_signal(|| None::<String>);
    let text = name().unwrap_or_else(|| title.clone());
    let (rename, up, down) = (id.clone(), id.clone(), id.clone());
    rsx! {
        div {
            input { "part": "people-input", "aria-label": "Entry {index}: {title}", value: "{text}", oninput: move |e| name.set(Some(e.value())) }
            div { "part": "drawers-actions",
                Button { size: ButtonSize::Sm, disabled: busy || title == text || text.trim().is_empty(),
                    onclick: move |()| {
                        let updated = name.write().take();
                        if let Some(value) = updated { send.call(Action::Rename(rename.clone(), value)); }
                    }, "Rename" }
                Button { size: ButtonSize::Sm, variant: ButtonVariant::Ghost, disabled: busy || index == 0,
                    onclick: move |()| send.call(Action::Move(up.clone(), index.saturating_sub(1))), "Move up" }
                Button { size: ButtonSize::Sm, variant: ButtonVariant::Ghost, disabled: busy || index + 1 == count,
                    onclick: move |()| send.call(Action::Move(down.clone(), index + 1)), "Move down" }
                Button { size: ButtonSize::Sm, variant: ButtonVariant::Ghost, disabled: busy,
                    onclick: move |()| send.call(Action::Unpin(id.clone())), "Unpin" }
            }
        }
    }
}
