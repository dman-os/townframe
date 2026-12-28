//! ListDetails (`ct-list-details`): the list/details scaffold.
//!
//! Parts: `list` and `details`. State: the root's `data-state` is `split` (side by side, the parts
//! sit in the panes of a `ct-sections`) or `stacked` (compact); a stacked list is `data-state`
//! `covered` while details lie over it, and `idle` otherwise. The skin layers a stacked pair:
//! the list is one stacking context on the content layer, below the details on the raised one,
//! and the skin hides the covered receiving pane so projected rows cannot retain focus.
//!
//! Compact hosts show one pane at a time: the details come on top of the list, which stays
//! mounted underneath (its scroll position and state survive) but is hidden from assistive
//! technology while covered. Wider hosts show both side by side inside [`Sections`]. With no
//! details the list fills the space either way. The list stays mounted as details open and
//! close (see the comment in [`ListDetails`]).
//!
//! The scaffold owns no navigation state. Whether details are open is the `details` prop;
//! opening and going back are requests made through [`use_list_details`] by whatever the
//! scaffold renders, and forwarded to `on_open` / `on_back`, so the owner of the navigation
//! stack hears of every push through one path. Which row is open is the owner's too (`current`);
//! rows read it through the same context to mark themselves (see [`ListRow`](super::list_row)).
//!
//! Public parts: list-details list-details-details list-details-list state-split state-stacked state-covered
//! Public parts: state-idle
use dioxus::prelude::*;

use super::part;
use super::sections::SectionPane;
use super::sections::Sections;
use super::sections::Split;
use crate::WidthClass;

/// What the list and the details can ask of the scaffold; obtained with [`use_list_details`].
#[derive(Clone, Copy, PartialEq)]
pub struct ListDetailsActions {
    open: Callback<String>,
    back: Callback<()>,
    current: Signal<Option<String>>,
}

impl ListDetailsActions {
    /// Bind the navigation owner's actions above both panes. Projected list rows live in
    /// that owner's tree, not underneath the slot in the scaffold's private tree.
    pub fn provide(
        current: Option<String>,
        on_open: impl FnMut(String) + 'static,
        on_back: impl FnMut(()) + 'static,
    ) {
        let open = use_callback(on_open);
        let back = use_callback(on_back);
        let mut open_row = use_signal(|| current.clone());
        if *open_row.peek() != current {
            open_row.set(current);
        }
        use_context_provider(|| Self {
            open,
            back,
            current: open_row,
        });
    }

    /// Ask for the row named `key` to be opened as the details.
    pub fn open(&self, key: impl Into<String>) {
        self.open.call(key.into());
    }

    /// Ask to leave the details.
    pub fn back(&self) {
        self.back.call(());
    }

    /// The key of the row that is open. Reading it subscribes the calling component, so a list whose
    /// content follows the open row re-renders when the owner opens another.
    pub fn current(&self) -> Option<String> {
        self.current.read().clone()
    }

    /// Whether the row named `key` is the one open. Reading it subscribes the calling component,
    /// so a row re-renders when the owner opens another.
    pub fn is_current(&self, key: &str) -> bool {
        self.current.read().as_deref() == Some(key)
    }
}

/// The actions of the nearest enclosing [`ListDetails`]. Panics outside one: a list row that
/// cannot open anything is a wiring bug.
pub fn use_list_details() -> ListDetailsActions {
    use_context::<ListDetailsActions>()
}

#[component]
pub fn ListDetails(
    width: WidthClass,
    list_name: String,
    list: Element,
    details_name: String,
    details: Option<Element>,
    /// The key of the row that is open in the details, if the owner knows one. Independent of
    /// `details` being present: a wide host shows a placeholder as details while no row is open.
    current: Option<String>,
    split: Split,
    on_resize: EventHandler<Vec<f64>>,
    on_open: EventHandler<String>,
    on_back: EventHandler<()>,
) -> Element {
    ListDetailsActions::provide(
        current,
        move |key| on_open.call(key),
        move |()| on_back.call(()),
    );
    rsx! { ListDetailsPanes { width, list_name, list, details_name, details, split, on_resize } }
}

/// The arrangement, without a navigation owner. A frame can place slot outlets here
/// while the supplier provides the row actions around its light children.
#[component]
pub fn ListDetailsPanes(
    width: WidthClass,
    list_name: String,
    list: Element,
    details_name: String,
    details: Option<Element>,
    split: Split,
    on_resize: EventHandler<Vec<f64>>,
) -> Element {
    // The list is the same element in every arrangement (the first pane of a `Sections` on a
    // wide host, the first child of one container on a compact host), keyed so opening and
    // closing the details never remounts it: a list that owns state or a mounted presentation
    // (a provider that would otherwise be released and started again) keeps both. Only a change
    // of arrangement, which is a different host width, rebuilds it.
    if width.fits_side_by_side() {
        let single = Split {
            weights: split.weights[..1].to_vec(),
            rules: split.rules[..1].to_vec(),
            ..split.clone()
        };
        let mut panes = vec![SectionPane {
            name: list_name.clone(),
            content: rsx! { div { "part": "list-details-list", {list} } },
        }];
        let (label, split) = match details {
            Some(details) => {
                panes.push(SectionPane {
                    name: details_name.clone(),
                    content: rsx! { div { "part": "list-details-details", {details} } },
                });
                (format!("{list_name} and {details_name}"), split)
            }
            None => (list_name, single),
        };
        return rsx! {
            div {
                class: "ct-list-details",
                "part": part("list-details", &[("state", Some("split"))]),
                "data-state": "split",
                Sections { label, panes, split, on_resize }
            }
        };
    }
    let covered = details.is_some();
    rsx! {
        div {
            class: "ct-list-details",
            "part": part("list-details", &[("state", Some("stacked"))]),
            "data-state": "stacked",
            div {
                "part": part(
                    "list-details-list",
                    &[("state", Some(if covered { "covered" } else { "idle" }))],
                ),
                "data-state": if covered { "covered" } else { "idle" },
                role: "region",
                "aria-label": "{list_name}",
                // Covered by the details, the list is out of reach of assistive technology.
                "aria-hidden": covered.then_some("true"),
                {list}
            }
            if let Some(details) = details {
                div {
                    "part": "list-details-details",
                    role: "region",
                    "aria-label": "{details_name}",
                    {details}
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "list_details_tests.rs"]
mod tests;
