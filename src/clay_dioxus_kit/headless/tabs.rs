//! Tabs (`ct-tabs`): one tab list choosing which of several panels is shown (WAI-ARIA tabs,
//! automatic activation).
//!
//! Parts: `list`, `tab`, `panel`. States: on a `tab` and a `panel`, `data-state` is `active` or
//! `inactive`, with `aria-selected` mirroring it on a tab; a `tab` may carry `data-disabled`.
//! Axis: `data-orientation` on the root. The tab list is data (`items`), not child components,
//! because roving focus needs the order and the disabled ones without measuring or registering
//! anything; the panels are children (`TabPanel`), shown when their `value` is the selected one.
//! The selection is controlled: the caller owns `value` and answers `on_value_change`.
//!
//! Keys, on a focused tab, after the pair of arrows that matches the orientation: next and
//! previous (wrapping, skipping disabled tabs), `Home` and `End` first and last. A key selects
//! as well as focuses (automatic activation), and `Enter`/`Space` on a button already click it.
//!
//! # Renderer limits
//!
//! * Moving focus and the roving `tabindex` (the selected tab `0`, the rest `-1`) need a renderer
//!   whose elements take focus; Blitz panics on `tabindex` (`KIT-052`), so both are gated on
//!   [`Renderer::takes_focus`]. On Blitz the arrow keys still change the selection, and every tab
//!   is a tab stop (they are native buttons).
//!
//! Public parts: tabs tabs-list tabs-panel tabs-tab state-active state-inactive orientation-horizontal
//! Public parts: orientation-vertical
use std::rc::Rc;

use dioxus::prelude::*;

use super::Orientation;
use super::part;
use super::sections::Renderer;
use super::use_focus_ring;
use super::use_instance_id;

/// One tab of the list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TabItem {
    /// Identifies the tab and its panel; ASCII letters, digits, `-` and `_` only, because it is
    /// part of an element id.
    pub value: String,
    /// The visible, accessible text of the tab.
    pub label: String,
    pub disabled: bool,
}

impl TabItem {
    pub fn new(value: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            label: label.into(),
            disabled: false,
        }
    }

    pub fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }
}

/// What a panel needs from the `Tabs` it sits in.
#[derive(Clone, Copy)]
struct TabsContext {
    id: usize,
    value: ReadSignal<String>,
}

fn tab_id(instance: usize, value: &str) -> String {
    format!("ct-tabs-{instance}-tab-{value}")
}

fn panel_id(instance: usize, value: &str) -> String {
    format!("ct-tabs-{instance}-panel-{value}")
}

/// The tab a key moves to from the tab at `from`, if the key moves at all. Pure: wraps at the
/// ends and skips disabled tabs. A list with no other enabled tab moves nowhere.
fn key_target(
    items: &[TabItem],
    from: usize,
    orientation: Orientation,
    key: &Key,
) -> Option<usize> {
    let (previous, next) = match orientation {
        Orientation::Horizontal => (NamedKey::ArrowLeft, NamedKey::ArrowRight),
        Orientation::Vertical => (NamedKey::ArrowUp, NamedKey::ArrowDown),
    };
    let enabled = |index: &usize| !items[*index].disabled;
    let count = items.len();
    let target = match key {
        Key::Named(named) if *named == next => {
            (1..count).map(|step| (from + step) % count).find(enabled)
        }
        Key::Named(named) if *named == previous => (1..count)
            .map(|step| (from + count - step) % count)
            .find(enabled),
        Key::Named(NamedKey::Home) => (0..count).find(enabled),
        Key::Named(NamedKey::End) => (0..count).rev().find(enabled),
        _ => None,
    };
    target.filter(|target| *target != from)
}

/// Refuses props that break an invariant (`KIT-023`): an empty list, a value that cannot be part
/// of an element id, two tabs with one value, or a selection that is not a tab.
fn validate(items: &[TabItem], selected: &str) {
    assert!(!items.is_empty(), "Tabs requires at least one tab");
    for (index, item) in items.iter().enumerate() {
        assert!(
            !item.value.is_empty()
                && item
                    .value
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
            "Tabs: tab value {:?} must be ASCII letters, digits, `-` and `_`",
            item.value
        );
        assert!(
            items[..index].iter().all(|other| other.value != item.value),
            "Tabs: two tabs share the value {:?}",
            item.value
        );
    }
    assert!(
        items.iter().any(|item| item.value == selected),
        "Tabs: the selected value {selected:?} is not a tab"
    );
}

#[component]
pub fn Tabs(
    items: Vec<TabItem>,
    /// The `value` of the selected tab.
    value: ReadSignal<String>,
    on_value_change: EventHandler<String>,
    /// The accessible name of the tab list.
    label: String,
    #[props(default)] orientation: Orientation,
    #[props(default = Renderer::Blitz)] renderer: Renderer,
    /// The panels.
    children: Element,
) -> Element {
    let selected = value();
    validate(&items, &selected);
    let instance = use_instance_id();
    use_context_provider(|| TabsContext {
        id: instance,
        value,
    });
    let ring = use_focus_ring();
    let takes_focus = renderer.takes_focus();
    let items = Rc::new(items);
    let tabs = items.iter().enumerate().map(|(index, item)| {
        let items = Rc::clone(&items);
        let own = item.value.clone();
        let active = item.value == selected;
        let disabled = item.disabled;
        rsx! {
            button {
                key: "{item.value}",
                r#type: "button",
                role: "tab",
                id: tab_id(instance, &item.value),
                "part": part("tabs-tab", &[("state", Some(if active { "active" } else { "inactive" }))]),
                "aria-selected": if active { "true" } else { "false" },
                "aria-controls": panel_id(instance, &item.value),
                "data-state": if active { "active" } else { "inactive" },
                "data-disabled": if disabled { Some("") } else { None },
                tabindex: if takes_focus { Some(if active { "0" } else { "-1" }) } else { None },
                disabled,
                onmounted: {
                    let own = own.clone();
                    move |event| {
                        if takes_focus {
                            ring.register(&own, event);
                        }
                    }
                },
                onclick: {
                    let own = own.clone();
                    move |_| {
                        if !disabled && !active {
                            on_value_change.call(own.clone());
                        }
                    }
                },
                onkeydown: move |event| {
                    let Some(target) = key_target(&items, index, orientation, &event.key()) else {
                        return;
                    };
                    event.prevent_default();
                    let target = items[target].value.clone();
                    if takes_focus {
                        ring.move_to(&target);
                    }
                    on_value_change.call(target);
                },
                "{item.label}"
            }
        }
    });
    rsx! {
        div {
            class: "ct-tabs",
            "part": part("tabs", &[("orientation", Some(orientation.as_str()))]),
            "data-orientation": orientation.as_str(),
            div {
                "part": "tabs-list",
                role: "tablist",
                "aria-label": "{label}",
                "aria-orientation": orientation.as_str(),
                {tabs}
            }
            {children}
        }
    }
}

/// The panel of the tab with the same `value`: its children are mounted only while that tab is
/// selected, and an inactive panel is `hidden`.
#[component]
pub fn TabPanel(value: String, children: Element) -> Element {
    let tabs = use_context::<TabsContext>();
    let active = tabs.value.read().as_str() == value;
    rsx! {
        div {
            role: "tabpanel",
            id: panel_id(tabs.id, &value),
            "part": part("tabs-panel", &[("state", Some(if active { "active" } else { "inactive" }))]),
            "aria-labelledby": tab_id(tabs.id, &value),
            "data-state": if active { "active" } else { "inactive" },
            hidden: !active,
            if active {
                {children}
            }
        }
    }
}

#[cfg(test)]
#[path = "tabs_tests.rs"]
mod tests;
