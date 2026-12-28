//! Only the launcher touches browser history. The shell owns visit and traversal semantics.
use std::rc::Rc;

use dioxus::prelude::*;
use micro_shell::history::Command;
use micro_shell::history::History;
use wasm_bindgen::JsCast;
use wasm_bindgen::JsValue;
use wasm_bindgen::closure::Closure;

/// Install the tab context and return any one-shot development panel seed.
pub(super) fn use_browser_history() -> Option<String> {
    // History state survives refresh, while private visits do not. Namespace the numbers
    // per page load so an old slot can never identify a new private row after reload.
    let prefix = use_hook(|| format!("daytxt:{}:", js_sys::Math::random()));
    let window = web_sys::window().expect("the shell runs in a window");
    let location = window.location();
    let initial = use_hook(|| location.hash().expect("a location has a hash"));
    let start = use_hook(|| {
        // Development URLs may select an installed panel, not hand a row to a guest.
        super::page_query()
            .get("open")
            .filter(|spec| initial.is_empty() && !spec.contains('/'))
    });
    let tab = use_context_provider(|| {
        let controls = window
            .match_media("(display-mode: browser)")
            .expect("valid display mode query")
            .is_some_and(|mode| mode.matches());
        let history = window.history().expect("a window has a history");
        let prefix = prefix.clone();
        let query = super::page_query();
        query.delete("open");
        let search = String::from(query.to_string());
        let href = location.href().expect("a location has an href");
        let mut base = href.split(['?', '#']).next().unwrap().to_owned();
        if !search.is_empty() {
            base.push('?');
            base.push_str(&search);
        }
        History::new(controls, initial, move |command| {
            match &command {
                Command::Go(delta) => history.go_with_delta(*delta),
                Command::Push(id, fragment) | Command::Replace(id, fragment) => {
                    let marker = JsValue::from_str(&format!("{prefix}{id}"));
                    let url = format!("{base}{}", fragment.as_deref().unwrap_or_default());
                    if matches!(command, Command::Push(..)) {
                        history.push_state_with_url(&marker, "", Some(&url))
                    } else {
                        history.replace_state_with_url(&marker, "", Some(&url))
                    }
                }
            }
            .expect("the page may navigate its own history");
        })
    });
    let listener = use_hook(|| {
        let history = window.history().expect("a window has a history");
        let on_visit = Closure::<dyn FnMut(web_sys::Event)>::new(move |event: web_sys::Event| {
            let id = history
                .state()
                .expect("a history slot has a state")
                .as_string()
                .and_then(|state| state.strip_prefix(&prefix)?.parse().ok());
            // Traversing between fragments can fire both events. popstate handles tagged
            // entries; hashchange also covers manual edits with no popstate.
            if event.type_() == "hashchange" && id.is_some() {
                return;
            }
            tab.arrive(id, location.hash().expect("a location has a hash"));
        });
        for event in ["popstate", "hashchange"] {
            window
                .add_event_listener_with_callback(event, on_visit.as_ref().unchecked_ref())
                .expect("a window takes listeners");
        }
        Rc::new(on_visit)
    });
    use_drop(move || {
        for event in ["popstate", "hashchange"] {
            window
                .remove_event_listener_with_callback(
                    event,
                    listener.as_ref().as_ref().unchecked_ref(),
                )
                .expect("a window takes listeners");
        }
    });
    start
}
