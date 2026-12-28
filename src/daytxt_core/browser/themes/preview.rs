//! A theme on a small page of the app, without applying it.
use std::rc::Rc;
use std::sync::LazyLock;

use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::CardHeader;
use clay_dioxus_kit::unthemed_css;
use clay_mdk::host::MountTemplate;
use dioxus::prelude::*;

use super::micro::ID;

const STYLES: &str = include_str!("preview.css");

/// The preview of `css`, in a mount of its own so that nothing in the sheet reaches past it. The mount
/// carries the app's real part names, so a theme styles it with the rules it would style the app
/// with. It is a picture: nothing in it can be pressed, focused or read out.
///
/// `css` must already have passed the check the shell applies: a host mount's sheet is installed as
/// it is, and a preview may fetch no more than an applied theme may.
#[component]
pub(super) fn Preview(css: Rc<str>) -> Element {
    static MOUNT: LazyLock<MountTemplate> =
        LazyLock::new(|| MountTemplate::new(ID, "preview", &[]));
    let sheet = use_memo(use_reactive!(|(css,)| format!(
        "{}\n{STYLES}\n{css}",
        unthemed_css()
    )));
    MOUNT.clone().render(Some(sheet()), rsx! { Miniature {} })
}

/// A panel, its list and an open page, in the kit's own markup. The panes are written out because the
/// kit's scaffold comes with handles that measure and drag.
#[component]
fn Miniature() -> Element {
    rsx! {
        div { class: "miniature", inert: "true", "aria-hidden": "true",
            div { class: "ct-sections",
                div { "part": "sections-pane", style: "--ct-sections-weight:1",
                    nav { "part": "shell-sidebar",
                        Button { variant: ButtonVariant::Outline, onclick: |()| {}, "Home" }
                        Button { variant: ButtonVariant::Outline, current: true, onclick: |()| {}, "Notes" }
                        Button { variant: ButtonVariant::Outline, onclick: |()| {}, "Settings" }
                    }
                }
                div { "part": "sections-pane", style: "--ct-sections-weight:4.4",
                    div { class: "ct-list-details", "data-state": "split",
                        div { class: "ct-sections",
                            div { "part": "sections-pane", style: "--ct-sections-weight:2",
                                div { "part": "list-details-list",
                                    AppBar { title: "Notes" }
                                    for (name , state) in [("Hedgerow", "idle"), ("Field maple", "current"), ("Dog rose", "idle"), ("Sweet briar", "idle")] {
                                        button { class: "ct-list-row", "part": "list-row", "data-state": state, "{name}" }
                                    }
                                }
                            }
                            div { "part": "sections-pane", style: "--ct-sections-weight:3",
                                div { "part": "list-details-details",
                                    AppBar { title: "Field maple" }
                                    div { class: "miniature-page",
                                        p { "Leaves of five blunt lobes, gold by October." }
                                        Card {
                                            CardHeader { "Seen this week" }
                                            CardContent { "By the lower gate." }
                                        }
                                        div { class: "miniature-actions",
                                            Button { onclick: |()| {}, "Save" }
                                            Button { variant: ButtonVariant::Outline, onclick: |()| {}, "Share" }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
