//! Settings presentations: the list panel (the sections collection's rows, ordered and filtered
//! by the viewer's preferences) and the section panel (the presentation the shell has open,
//! mounted from its row link). The shell owns which one is shown and where.
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::ListRow;
use clay_dioxus_kit::PanelPage;
use clay_dioxus_kit::part;
use clay_dioxus_kit::use_pane_rack;
use clay_mdk::Error;
use clay_mdk::Operation;
use clay_mdk::OperationReceipt;
use clay_mdk::Row;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::Stylesheet;
use clay_mdk::hooks::use_facet;
use clay_mdk::hooks::use_rows;
use dioxus::prelude::*;
use micro_settings_manifest::ID;
use micro_settings_manifest::Section;

use crate::SettingsMicro;

/// The settings' own stylesheet: the layout of its parts, which the kit has no component for. It
/// names no colour, so a theme restyles the panels through the kit's tokens and parts.
const STYLES: &str = include_str!("styles.css");

#[derive(Props, Clone, PartialEq)]
pub struct SettingsListProps {
    pub micro: SettingsMicro,
}

#[expect(non_snake_case, reason = "Dioxus component naming")]
pub fn SettingsList(props: SettingsListProps) -> Element {
    use_pane_rack(
        rsx! { PresentationSlot { reference: props.micro.shell.navigation_rack.clone() } },
    );
    let preferences = props.micro.preferences(&use_facet(&props.micro.config));
    let mut receipt = use_signal(|| None::<OperationReceipt>);
    let mut error = use_signal(|| None::<String>);
    let mut track = move |result: Result<Operation, Error>| match result {
        Ok(operation) => {
            error.set(None);
            let initial = operation.current();
            receipt.set(Some(initial.clone()));
            spawn(async move {
                if let Some(completed) = operation.next(initial.revision).await.unwrap()
                    && receipt
                        .peek()
                        .as_ref()
                        .is_some_and(|current| current.id == completed.id)
                {
                    receipt.set(Some(completed));
                }
            });
        }
        Err(problem) => error.set(Some(problem.to_string())),
    };

    let rows = use_rows(&props.micro.sections);
    let mut available: Vec<&Row<String, Section>> = rows.iter().collect();
    if let Some(config) = &preferences {
        available.sort_by(|left, right| {
            (config.rank(&left.key), &left.key).cmp(&(config.rank(&right.key), &right.key))
        });
    }
    let shown: Vec<&Row<String, Section>> = available
        .iter()
        .copied()
        .filter(|row| {
            preferences
                .as_ref()
                .is_some_and(|config| !config.hidden.contains(&row.key))
        })
        .collect();
    rsx! {
        // The frame's region already carries the panel's title as its accessible name.
        PanelPage {
            app_bar: rsx! {
                AppBar {
                    title: "Settings",
                }
            },
        div {
            class: "ct-settings",
            "part": part("settings", &[("state", Some("list"))]),
            "data-state": "list",
            Stylesheet { css: STYLES }
            div { "part": "settings-preferences",
              Card {
                CardContent {
                  details {
                    summary { "Choose settings sections" }
                if preferences.is_none() { p { role: "status", "Settings preferences are loading." } }
                for row in &available {
                    {
                        let title = row.value.title.clone();
                        let hidden = preferences.as_ref().is_some_and(|config| config.hidden.contains(&row.key));
                        let toggle_micro = props.micro.clone();
                        let order_micro = props.micro.clone();
                        let toggle_name = row.key.clone();
                        let order_name = row.key.clone();
                        rsx! {
                            div { key: "{row.key}", "part": "settings-preference",
                                Button {
                                    variant: ButtonVariant::Outline,
                                    disabled: preferences.is_none(),
                                    label: format!("Show {title} section"),
                                    pressed: Some(!hidden),
                                    onclick: move |()| track(toggle_micro.edit(|config| {
                                        if !config.hidden.remove(&toggle_name) { config.hidden.insert(toggle_name.clone()); }
                                    })),
                                    if hidden { "{title}: hidden" } else { "{title}: shown" }
                                }
                                Button {
                                    variant: ButtonVariant::Outline,
                                    disabled: preferences.is_none(),
                                    label: format!("Move {title} first"),
                                    onclick: move |()| track(order_micro.edit(|config| {
                                        config.order.retain(|name| name != &order_name);
                                        config.order.insert(0, order_name.clone());
                                    })),
                                    "Move first"
                                }
                            }
                        }
                    }
                }
                if let Some(problem) = error() { p { role: "alert", "{problem}" } }
                if let Some(receipt) = receipt() { p { role: "status", "Settings operation {receipt.id}: {receipt.status:?}" } }
                  }
                }
              }
            }
            nav { "part": "settings-sections", "aria-label": "Settings sections",
                for row in &shown {
                    ListRow {
                        key: "{row.key}",
                        id: row.key.clone(),
                        name: "Open {row.value.title} settings",
                        "{row.value.title}"
                    }
                }
                if shown.is_empty() { p { "No settings sections are available." } }
            }
        }
        }
    }
}

/// The details of the Settings list: the section the shell has open. A presentation takes no
/// parameters, so it asks the shell which row is open when it mounts; the shell mounts it keyed
/// by that row, so a different row is a fresh mount and a fresh question.
#[derive(Props, Clone, PartialEq)]
pub struct SettingsSectionProps {
    pub micro: SettingsMicro,
}

#[expect(non_snake_case, reason = "Dioxus component naming")]
pub fn SettingsSection(props: SettingsSectionProps) -> Element {
    use_pane_rack(
        rsx! { PresentationSlot { reference: props.micro.shell.navigation_rack.clone() } },
    );
    let rows = use_rows(&props.micro.sections);
    let opened = props.micro.shell.opened.clone();
    let open = use_resource(move || {
        let opened = opened.clone();
        async move { opened.call::<_, Option<String>>(&ID.to_owned()).await }
    });
    let key = match &*open.read() {
        None => return rsx! { p { role: "status", "Loading section…" } },
        Some(Err(problem)) => return rsx! { p { role: "alert", "{problem}" } },
        Some(Ok(None)) => return rsx! { p { "Select a section." } },
        Some(Ok(Some(key))) => key.clone(),
    };
    let Some(row) = rows.iter().find(|row| row.key == key) else {
        return rsx! { p { role: "alert", "The {key} section is not available." } };
    };
    rsx! {
        section {
            class: "ct-settings",
            "part": part("settings", &[("state", Some("section"))]),
            "data-state": "section",
            "aria-label": "{row.value.title}",
            Stylesheet { css: STYLES }
            PanelPage {
                app_bar: rsx! {
                    AppBar {
                        title: row.value.title.clone(),
                    }
                },
                div { "part": "settings-detail",
                    PresentationSlot {
                        reference: row.links[row.value.detail.index()].clone(),
                    }
                }
            }
        }
    }
}
