//! intxt: the first intxt application, one panel that opens on the sessions shared with it and
//! can also browse the open changes of a repository on a forge. Both only read: looking at a
//! change records no intxt, no Cabinet copy and no link back to the forge.
//!
//! Every read goes to the node as this micro's own call to `dispatch.local`, which the
//! host binds to the handles the operator's grants give intxt. The micro holds no capability,
//! no `#net` grant and no forge token, and names none; what it has not been granted answers as
//! missing authority and is shown as that. The forge service on the node owns the network.
//!
//! [`clay_mdk::export_micro!`] exports intxt as the `micro-client` guest on wasm32-wasip3 and
//! as the native `ACTIVATE` entry everywhere else.
mod browse;
mod protocol;
mod reader;
mod reader_state;
mod state;

use clay_dioxus_kit::use_pane_rack;
use clay_mdk::Capability;
use clay_mdk::Context;
use clay_mdk::Error;
use clay_mdk::hooks::PresentationSlot;
use clay_mdk::hooks::use_view_props;
use dioxus::prelude::*;
use micro_intxt_manifest::IntxtDocument;
use micro_intxt_manifest::IntxtView;
use micro_intxt_manifest::OpenedDocument;
use micro_intxt_manifest::SHELL_NAVIGATION_RACK;

/// intxt's own stylesheet: prose, tool rows, sunken wells and diff wrappers, built only from kit
/// tokens.
pub(crate) const STYLES: &str = include_str!("styles.css");

/// Publish intxt's presentations: the panel's own view and the addressed document view.
async fn activate(context: Context) -> Result<(), Error> {
    let provided = context.clone();
    let navigation_rack = context
        .require(SHELL_NAVIGATION_RACK)
        .expect("a required binding is always resolved")
        .clone();
    context.publish::<IntxtView>(move || view(&provided, &navigation_rack))?;
    let provided = context.clone();
    context.publish_view::<IntxtDocument>(move || document_view(&provided))?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_intxt_manifest::manifest);

/// Which read-only surface the panel shows: the shared-session reader or the forge browser.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Sessions,
    Changes,
}

/// The panel in its root scope: what its views take from the host, around [`Panel`].
fn view(context: &Context, navigation_rack: &Capability) -> Element {
    // The panel uses this micro's context for its calls to the node.
    use_context_provider(|| context.clone());
    // On a phone the panel covers the shell, so the rack in its page is the only way out of it.
    use_pane_rack(rsx! { PresentationSlot { reference: navigation_rack.clone() } });
    // Wasm guests emit the public diffs-container element; linked in-process builds resolve it here.
    #[cfg(not(target_os = "wasi"))]
    use_context_provider(|| {
        pierre_diffs_dioxus::DiffContainer(clay_surface::render_diff_container)
    });
    rsx! {
        div { class: "ct-intxt",
            clay_mdk::hooks::Stylesheet { css: STYLES }
            Panel {}
        }
    }
}

/// The addressed document view in its root scope: one intxt opened by the shell from its document
/// and datum. The shell's panel already owns the app bar, so this renders only the reader's page
/// content under intxt's wrapper and stylesheet.
fn document_view(context: &Context) -> Element {
    let props = use_view_props::<OpenedDocument>();
    let document = props.value.document.clone();
    let datum = props.value.datum.clone();
    // The reader uses this micro's context for its calls to the node.
    use_context_provider(|| context.clone());
    // Wasm guests emit the public diffs-container element; linked in-process builds resolve it here.
    #[cfg(not(target_os = "wasi"))]
    use_context_provider(|| {
        pierre_diffs_dioxus::DiffContainer(clay_surface::render_diff_container)
    });
    rsx! {
        div { class: "ct-intxt",
            clay_mdk::hooks::Stylesheet { css: STYLES }
            reader::DocumentReader { document, datum }
        }
    }
}

/// The two views and which one is shown. It opens on the shared sessions. The forge browser asks
/// for its first listing as it mounts, so it is not mounted until the reviewer first opens it:
/// someone who only reads sessions makes no forge read and needs no forge grant. From then on
/// both views stay mounted with the inactive one hidden, so switching keeps the reviewer's place:
/// the repository, open change, open intxt, View source choice, collapsed details and scroll
/// state.
#[component]
fn Panel() -> Element {
    let mut mode = use_signal(|| Mode::Sessions);
    let mut changes_opened = use_signal(|| false);
    let current = mode();
    let show_sessions = move |()| mode.set(Mode::Sessions);
    let show_changes = move |()| {
        changes_opened.set(true);
        mode.set(Mode::Changes);
    };
    rsx! {
        div { class: if current == Mode::Sessions { "flex flex-col h-full" } else { "hidden" },
            reader::Reader { on_changes: show_changes }
        }
        if changes_opened() {
            div { class: if current == Mode::Changes { "flex flex-col h-full" } else { "hidden" },
                browse::Browse { on_sessions: show_sessions }
            }
        }
    }
}

#[cfg(all(test, not(target_os = "wasi")))]
mod tests;
