use clay_surface::SurfaceTree;
use clay_surface::listeners_named;
use dioxus::html::EventData;
use dioxus::html::SerializedFormData;
use dioxus::html::SerializedHtmlEventConverter;
use dioxus::html::SerializedMouseData;
use dioxus_core::RenderTargetId;
use dioxus_core::VirtualDom;
use dioxus_storm::Storm;

use super::*;
use crate::state::Notice;

/// What only the forge browser draws, shown or hidden: the field that names its repository.
const BROWSER: &str = "aria-label=\"Repository\"";

/// The whole panel, driven by the names a person would use.
struct Screen {
    dom: VirtualDom,
    tree: SurfaceTree,
}

impl Screen {
    fn open() -> Self {
        dioxus::html::set_event_converter(Box::new(SerializedHtmlEventConverter));
        let mut screen = Self {
            dom: VirtualDom::new(Panel),
            tree: SurfaceTree::new(),
        };
        screen.dom.rebuild(&mut screen.tree);
        screen.settle();
        screen
    }

    /// A view's first listing is a task of it, and the answer another.
    fn settle(&mut self) {
        for _ in 0..3 {
            self.dom.render_immediate(&mut self.tree);
        }
    }

    fn send(&mut self, name: &str, event: &str, data: EventData) {
        let [element] = listeners_named(&self.tree, name, event)[..] else {
            panic!("not one {name:?} takes {event} in {}", self.html());
        };
        self.dom.runtime().handle_event_for_target(
            RenderTargetId::ROOT,
            event,
            dioxus_core::Event::new(data.into_any(), true),
            element,
        );
        self.settle();
    }

    fn press(&mut self, name: &str) {
        let data = EventData::Mouse(SerializedMouseData::default());
        self.send(name, "click", data);
    }

    fn html(&self) -> String {
        dioxus_ssr::render(&self.dom)
    }
}

/// The browser lists as it mounts, so a panel without one has asked the forge for nothing. In
/// process every request answers that there is no node connection, which shows it was made.
#[test]
fn the_panel_opens_on_sessions_and_reads_no_forge_until_the_browser_is_opened() {
    let asked = |page: &str| page.matches(Notice::NO_TRANSPORT.message).count();
    let mut screen = Screen::open();
    let page = screen.html();
    assert!(page.contains("Intxts"), "{page}");
    assert!(!page.contains("class=\"hidden\""), "{page}");
    assert!(!page.contains(BROWSER), "{page}");
    assert_eq!(asked(&page), 1, "the reader's own listing: {page}");

    screen.press("Refresh intxts");
    let page = screen.html();
    assert!(!page.contains(BROWSER), "{page}");
    assert_eq!(asked(&page), 1, "{page}");

    screen.press("Show pull requests");
    let page = screen.html();
    assert!(page.contains(BROWSER), "{page}");
    assert_eq!(asked(&page), 2, "and now the browser's: {page}");
}

#[test]
fn switching_hides_the_other_view_and_keeps_its_place() {
    /// The page from its one hidden view on. The sessions are drawn before the browser.
    fn from_hidden(page: &str) -> &str {
        assert_eq!(page.matches("class=\"hidden\"").count(), 1, "{page}");
        page.split_once("class=\"hidden\"").unwrap().1
    }
    let mut screen = Screen::open();
    screen.press("Show pull requests");
    let page = screen.html();
    assert!(from_hidden(&page).contains("Intxts"), "{page}");

    let typed = SerializedFormData::new("not a repository".to_owned(), Vec::new());
    screen.send("Repository", "input", EventData::Form(typed));
    screen.press("Refresh changes");
    let page = screen.html();
    assert!(page.contains(Notice::BAD_REPO.message), "{page}");

    screen.press("Show sessions");
    let page = screen.html();
    assert!(!from_hidden(&page).contains("Intxts"), "{page}");
    assert!(from_hidden(&page).contains(BROWSER), "{page}");

    screen.press("Show pull requests");
    let page = screen.html();
    assert!(from_hidden(&page).contains("Intxts"), "{page}");
    assert!(page.contains(Notice::BAD_REPO.message), "{page}");
}

#[test]
fn the_whole_panel_survives_any_order_of_events() {
    Storm::of(Panel).run_seeds(0..16);
}
