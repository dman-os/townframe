use std::cell::RefCell;
use std::rc::Rc;

use dioxus_storm::Storm;

use super::*;
use crate::headless::list_row::ListRow;
use crate::testing::Page;

#[derive(Clone)]
struct Probe {
    width: WidthClass,
    has_details: bool,
    calls: Rc<RefCell<Vec<String>>>,
}

#[component]
fn Row() -> Element {
    let actions = use_list_details();
    rsx! { button { onclick: move |_| actions.open("inbox"), "Inbox" } }
}

#[component]
fn Close() -> Element {
    let actions = use_list_details();
    rsx! { button { onclick: move |_| actions.back(), "Close" } }
}

fn app(probe: Probe) -> Element {
    let (open_calls, back_calls) = (Rc::clone(&probe.calls), probe.calls);
    rsx! {
        ListDetails {
            width: probe.width,
            list_name: "Settings",
            list: rsx! { Row {} },
            details_name: "Inbox settings",
            details: probe.has_details.then(|| rsx! { Close {} }),
            current: None,
            split: Split::new(vec![1.0, 2.0], 900.0),
            on_resize: |_| {},
            on_open: move |key| open_calls.borrow_mut().push(format!("open {key}")),
            on_back: move |()| back_calls.borrow_mut().push("back".into()),
        }
    }
}

fn render(width: WidthClass, has_details: bool) -> (Page, Rc<RefCell<Vec<String>>>) {
    let calls = Rc::new(RefCell::new(vec![]));
    let probe = Probe {
        width,
        has_details,
        calls: Rc::clone(&calls),
    };
    (Page::with_props(app, probe), calls)
}

#[test]
fn compact_with_details_shows_only_the_details_to_assistive_technology() {
    let (page, _) = render(WidthClass::Compact, true);
    assert!(page.has_role("region", "Inbox settings"));
    assert!(!page.has_role("region", "Settings"), "{}", page.outline());
    assert!(!page.has_role("button", "Inbox"));
}

#[test]
fn the_scaffold_names_its_arrangement_and_parts() {
    for (width, state, parts) in [
        (
            WidthClass::Compact,
            "stacked",
            vec!["list-details-list", "list-details-details"],
        ),
        (WidthClass::Expanded, "split", vec![]),
    ] {
        let (page, _) = render(width, true);
        let root = page.by_class("ct-list-details");
        assert_eq!(page.attr(root, "data-state").as_deref(), Some(state));
        if parts.is_empty() {
            // Side by side the parts are in the panes of the one `ct-sections` it holds.
            let sections = page.by_class("ct-sections");
            assert_eq!(page.parent(sections), root);
            for part in ["list-details-list", "list-details-details"] {
                let region = page.by_role(
                    "region",
                    if part == "list-details-list" {
                        "Settings"
                    } else {
                        "Inbox settings"
                    },
                );
                let inner = page.children(region)[0];
                assert_eq!(page.part_name(inner).as_deref(), Some(part));
            }
        } else {
            assert_eq!(page.parts(root), parts);
        }
    }
}

#[test]
fn a_compact_list_is_covered_while_details_lie_over_it() {
    let (page, _) = render(WidthClass::Compact, true);
    let details = page.by_role("region", "Inbox settings");
    let list = page.children(page.parent(details))[0];
    assert_eq!(page.attr(list, "data-state").as_deref(), Some("covered"));
    assert_eq!(page.attr(list, "aria-hidden").as_deref(), Some("true"));
    let (page, _) = render(WidthClass::Compact, false);
    let list = page.by_role("region", "Settings");
    assert_eq!(page.attr(list, "data-state").as_deref(), Some("idle"));
    assert_eq!(page.attr(list, "aria-hidden"), None);
}

#[test]
fn compact_without_details_shows_the_list() {
    let (page, _) = render(WidthClass::Compact, false);
    assert!(page.has_role("region", "Settings"));
    assert!(page.has_role("button", "Inbox"));
    assert!(!page.has_role("region", "Inbox settings"));
}

#[test]
fn wide_with_details_shows_both_and_a_handle_between_them() {
    for width in [WidthClass::Medium, WidthClass::Expanded] {
        let (page, _) = render(width, true);
        assert!(page.has_role("region", "Settings"));
        assert!(page.has_role("region", "Inbox settings"));
        assert!(page.has_role("separator", "Resize Settings and Inbox settings"));
    }
}

#[test]
fn opening_and_going_back_reach_the_owner_of_the_stack() {
    let (mut page, calls) = render(WidthClass::Expanded, true);
    let row = page.by_role("button", "Inbox");
    page.click(row);
    let close = page.by_role("button", "Close");
    page.click(close);
    assert_eq!(*calls.borrow(), ["open inbox", "back"]);
}

#[component]
fn Counter() -> Element {
    let mut count = use_signal(|| 0);
    rsx! { button { onclick: move |_| count += 1, "count {count}" } }
}

fn stateful(width: WidthClass) -> Element {
    let mut open = use_signal(|| false);
    rsx! {
        ListDetails {
            width,
            list_name: "Settings",
            list: rsx! {
                Counter {}
                button { onclick: move |_| open.set(true), "Open" }
            },
            details_name: "Inbox settings",
            details: open().then(|| rsx! { button { onclick: move |_| open.set(false), "Close" } }),
            current: None,
            split: Split::new(vec![1.0, 2.0], 900.0),
            on_resize: |_| {},
            on_open: |_| {},
            on_back: |_| {},
        }
    }
}

#[test]
fn opening_and_closing_the_details_never_remounts_the_list() {
    for width in [WidthClass::Compact, WidthClass::Expanded] {
        let mut page = Page::with_props(stateful, width);
        let count = page.by_role("button", "count 0");
        page.click(count);
        let open = page.by_role("button", "Open");
        page.click(open);
        let close = page.by_role("button", "Close");
        page.click(close);
        assert!(
            page.has_role("button", "count 1"),
            "{width:?}: the list lost its state\n{}",
            page.outline()
        );
    }
}

/// The shell's role: it owns which row is open and answers `on_open` / `on_back`.
fn owner(width: WidthClass) -> Element {
    let mut open = use_signal(|| None::<String>);
    rsx! {
        ListDetails {
            width,
            list_name: "Settings",
            list: rsx! {
                ListRow { id: "inbox", name: "Inbox", "Inbox" }
                ListRow { id: "sent", name: "Sent", "Sent" }
            },
            details_name: "Details",
            details: open().map(|key| rsx! { Close {} "{key}" }),
            current: open(),
            split: Split::new(vec![1.0, 2.0], 900.0),
            on_resize: |_| {},
            on_open: move |key| open.set(Some(key)),
            on_back: move |()| open.set(None),
        }
    }
}

#[test]
fn a_list_details_scaffold_survives_any_order_of_events_at_every_width() {
    for width in [
        WidthClass::Compact,
        WidthClass::Medium,
        WidthClass::Expanded,
    ] {
        Storm::with_props(owner, width)
            .viewport(900.0, 600.0)
            .run_seeds(0..32);
    }
}
