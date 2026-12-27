//! slides: a throwaway presentation micro. Its deck is one Lab note document holding an HTML
//! document; every top-level `<section>` is a slide and a `<style>` in it is the deck's CSS. The
//! micro parses that HTML and renders it as real DOM, so on Blitz the deck is laid out by the
//! host's own DOM and CSS engine (in the browser, by the browser's). The micro is the only code
//! around a deck: it pages through slides with the keyboard, taps and buttons, and edits the
//! source. Content carries no scripts. Until a deck is found on the node, the bundled demo deck
//! is shown.
//!
//! [`clay_mdk::export_micro!`] exports slides as the `micro-client` guest on wasm32-wasip3 and
//! as the native `ACTIVATE` entry everywhere else.
use clay_dioxus_kit::AppBar;
use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::PanelPage;
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::hooks::Stylesheet;

use dioxus::prelude::NamedKey;
use dioxus::prelude::*;
use micro_slides_manifest::SlidesView;

mod deck;
use deck::Event;
use deck::State;

mod markup;

/// Publish slides' one presentation.
async fn activate(context: Context) -> Result<(), Error> {
    let provided = context.clone();
    context.publish::<SlidesView>(move || view(&provided))?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_slides_manifest::manifest);

/// The micro's own stylesheet: the stage and its controls. A deck's `<style>` follows it.
const STYLES: &str = include_str!("styles.css");

fn view(context: &Context) -> Element {
    use_context_provider(|| context.clone());
    rsx! { Slides {} }
}

/// The panel: the deck's current slide, or its source in the editor.
#[component]
fn Slides() -> Element {
    let node = deck::Node {
        #[cfg(target_os = "wasi")]
        context: use_context::<Context>(),
    };
    let state = use_signal(State::bundled);
    let send = use_callback(move |event| dispatch(state, &node, event));
    // The search for a deck on the node, once the panel is up.
    use_hook(|| spawn(async move { send.call(Event::Load) }));
    let s = state();
    let title = format!("Slides {} / {}", s.slide + 1, s.count());
    let css: std::borrow::Cow<'static, str> = format!("{STYLES}\n{}", s.deck.style).into();
    rsx! {
        PanelPage { app_bar: rsx! {
            AppBar {
                title,
                trailing: rsx! {
                    if s.editing {
                        Button {
                            variant: ButtonVariant::Primary,
                            label: "Save the deck",
                            disabled: s.busy,
                            onclick: move |()| send.call(Event::Save),
                            "Save"
                        }
                        Button {
                            variant: ButtonVariant::Ghost,
                            label: "Stop editing without saving",
                            onclick: move |()| send.call(Event::Cancel),
                            "Cancel"
                        }
                    } else {
                        Button {
                            variant: ButtonVariant::Secondary,
                            label: "Edit the deck's HTML",
                            onclick: move |()| send.call(Event::Edit),
                            "Edit"
                        }
                    }
                },
            }
        },
            div { class: "ct-slides",
                Stylesheet { css }
                if let Some(notice) = &s.notice {
                    p { role: "status", class: "ct-slides-notice", "{notice}" }
                }
                if s.editing {
                    {editor(&s, send)}
                } else {
                    {stage(&s, send)}
                }
            }
        }
    }
}

/// The current slide, with the keyboard and tap zones that page through the deck.
fn stage(s: &State, send: Callback<Event>) -> Element {
    let slide = markup::render_all(s.slide());
    rsx! {
        div {
            class: "ct-slides-stage",
            "part": "slides-stage",
            tabindex: "0",
            onkeydown: move |event| {
                match event.key() {
                    Key::Named(NamedKey::ArrowRight | NamedKey::ArrowDown | NamedKey::PageDown | NamedKey::Enter) => {
                        event.prevent_default();
                        send.call(Event::Next);
                    }
                    Key::Named(NamedKey::ArrowLeft | NamedKey::ArrowUp | NamedKey::PageUp | NamedKey::Backspace) => {
                        event.prevent_default();
                        send.call(Event::Prev);
                    }
                    Key::Named(NamedKey::Home) => send.call(Event::Prev),
                    Key::Named(NamedKey::End) => send.call(Event::Next),
                    _ => {}
                }
            },
            button {
                "class": "ct-slides-zone ct-slides-prev",
                "aria-label": "Tap the left edge to go back",
                onclick: move |_| send.call(Event::Prev),
            }
            {slide.into_iter()}
            button {
                "class": "ct-slides-zone ct-slides-next",
                "aria-label": "Tap the right edge to go on",
                onclick: move |_| send.call(Event::Next),
            }
        }
    }
}

/// The deck's source in one field, saved as a whole.
fn editor(s: &State, send: Callback<Event>) -> Element {
    rsx! {
        textarea {
            "class": "ct-slides-editor",
            "aria-label": "The deck's HTML",
            rows: "28",
            oninput: move |event| send.call(Event::Change(event.value())),
            {s.draft.clone().unwrap_or_default()}
        }
    }
}

/// The one place events are handled: each request a change asks for runs as a task of the
/// panel, and its answer comes back through here.
fn dispatch(state: Signal<State>, node: &deck::Node, event: Event) {
    for request in deck::reduce(state, event) {
        let node = node.clone();
        spawn(async move {
            let event = deck::run(&node, request).await;
            dispatch(state, &node, event);
        });
    }
}
