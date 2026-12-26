//! PanelPage (`ct-panel-page`): a panel's page, its app bar pinned over a body that scrolls, and
//! the navigation rack at its top-left.
//!
//! Parts: `rack` (when the pane has one), `bar` (holds the caller's app bar) and `body`. A
//! micro's presentation root is exactly its pane's size and clips what overflows it (the Clay
//! mount contract), so a body taller than the panel scrolls here or nowhere: the stylesheet makes
//! the page fill the root, keeps the bar out of the scroll and gives the body the height the bar
//! leaves. The rack sits at the pane's top-left in the bar's row, in a column of its own that is
//! as wide as the buttons the rack draws and 0 when it draws none, so the title starts after it
//! at its actual width without the pane being told anything about the rack. `data-rack` says
//! whether the pane has one.
//!
//! Where the rack comes from: a micro provides the shell's rack element once at its root with
//! [`use_pane_rack`], and every `PanelPage` under it reads that. The `rack` prop overrides it for
//! one page. The kit cannot name the shell's capability, so it holds only an element.
//!
//! Public parts: panel-page panel-page-bar panel-page-body panel-page-rack rack-true rack-false
use dioxus::prelude::*;

/// The rack element a pane's pages place at their top-left, provided by [`use_pane_rack`].
#[derive(Clone)]
struct PaneRack(Element);

/// Provides `rack` to every [`PanelPage`] below the calling component. Call it once at a micro's
/// root, before any early return.
pub fn use_pane_rack(rack: Element) {
    use_context_provider(|| PaneRack(rack));
}

/// The page of a panel micro: `app_bar` pinned at the top and `children` in a body that scrolls
/// within the panel, with the pane's rack (or `rack`, when given) at the top-left.
#[component]
pub fn PanelPage(app_bar: Element, rack: Option<Element>, children: Element) -> Element {
    let rack = rack.or_else(|| try_use_context::<PaneRack>().map(|provided| provided.0));
    let has_rack = if rack.is_some() { "true" } else { "false" };
    rsx! {
        div { class: "ct-panel-page",
            "part": super::part("panel-page", &[("rack", Some(has_rack))]),
            "data-rack": has_rack,
            if let Some(rack) = rack.as_ref() {
                div { "part": "panel-page-rack", {rack} }
            }
            div { "part": "panel-page-bar", {app_bar} }
            div { "part": "panel-page-body", {children} }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Page;

    fn app(_: ()) -> Element {
        rsx! {
            PanelPage { app_bar: rsx! { h1 { "Title" } },
                p { role: "status", "Body" }
            }
        }
    }

    fn provided(_: ()) -> Element {
        use_pane_rack(rsx! { button { "Rack" } });
        rsx! {
            PanelPage { app_bar: rsx! { h1 { "Title" } }, p { "Body" } }
            PanelPage { app_bar: rsx! { h1 { "Other" } }, rack: rsx! { button { "Own" } }, p { "Body" } }
        }
    }

    #[test]
    fn a_page_with_no_rack_has_no_rack_part() {
        let page = Page::with_props(app, ());
        let root = page.by_class("ct-panel-page");
        assert_eq!(page.part_name(root).as_deref(), Some("panel-page"));
        assert_eq!(page.attr(root, "data-rack").as_deref(), Some("false"));
        assert_eq!(page.parts(root), ["panel-page-bar", "panel-page-body"]);
    }

    #[test]
    fn the_provided_rack_comes_first_and_the_prop_overrides_it() {
        let page = Page::with_props(provided, ());
        let first = page.by_role("button", "Rack");
        let second = page.by_role("button", "Own");
        assert_eq!(
            page.parts(page.parent(page.parent(first))),
            ["panel-page-rack", "panel-page-bar", "panel-page-body"]
        );
        assert_eq!(
            page.parts(page.parent(page.parent(second))),
            ["panel-page-rack", "panel-page-bar", "panel-page-body"]
        );
    }

    #[test]
    fn the_bar_sits_beside_the_scrolling_body_not_inside_it() {
        let page = Page::with_props(app, ());
        let root = page.by_class("ct-panel-page");
        assert_eq!(page.parts(root), ["panel-page-bar", "panel-page-body"]);
        let [bar, body] = page.children(root)[..] else {
            panic!("the page is its bar and its body");
        };
        assert_eq!(page.parent(page.by_role("heading", "Title")), bar);
        assert_eq!(page.parent(page.by_role("status", "Body")), body);
    }
}
