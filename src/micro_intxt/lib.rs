//! intxt: the first intxt application, one panel that browses the open changes of a repository
//! on a forge and opens one to read what the forge says about it. Looking at a change records
//! nothing: no intxt, no Cabinet copy and no link back to the forge.
//!
//! Every forge read goes to the node as this micro's own call to `dispatch.local`, which the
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

use clay_mdk::Context;
use clay_mdk::Error;
use dioxus::prelude::*;
use micro_intxt_manifest::IntxtView;

/// intxt's own stylesheet: prose, tool rows, sunken wells and diff wrappers, built only from kit
/// tokens.
pub(crate) const STYLES: &str = include_str!("styles.css");

/// Publish intxt's one presentation.
async fn activate(context: Context) -> Result<(), Error> {
    let provided = context.clone();
    context.publish::<IntxtView>(move || view(&provided))?;
    Ok(())
}

clay_mdk::export_micro!(activate, micro_intxt_manifest::manifest);

/// Which read-only surface the panel shows: the forge browser or the shared-session reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Changes,
    Sessions,
}

/// The panel in its root scope. Both views stay mounted once the reader has been opened, with the
/// inactive one hidden, so switching between Changes and Sessions keeps the reviewer's place: the
/// repository, open change, open intxt, View source choice, collapsed details and scroll state.
fn view(context: &Context) -> Element {
    // The panel uses this micro's context for its calls to the node.
    use_context_provider(|| context.clone());
    // Wasm guests emit the public diffs-container element; linked in-process builds resolve it here.
    #[cfg(not(target_os = "wasi"))]
    use_context_provider(|| {
        pierre_diffs_dioxus::DiffContainer(clay_surface::render_diff_container)
    });
    let mut mode = use_signal(|| Mode::Changes);
    let mut sessions_opened = use_signal(|| false);
    let current = mode();
    let show_sessions = move |()| {
        sessions_opened.set(true);
        mode.set(Mode::Sessions);
    };
    let show_changes = move |()| mode.set(Mode::Changes);
    rsx! {
        div { class: "ct-intxt",
            clay_mdk::hooks::Stylesheet { css: STYLES }
            div { class: if current == Mode::Changes { "flex flex-col h-full" } else { "hidden" },
                browse::Browse { on_sessions: show_sessions }
            }
            if sessions_opened() {
                div { class: if current == Mode::Sessions { "flex flex-col h-full" } else { "hidden" },
                    reader::Reader { on_changes: show_changes }
                }
            }
        }
    }
}
