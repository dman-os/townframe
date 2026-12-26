//! Renders unified diffs with `pierre_diffs_dioxus::FileDiffView`, falling back to a sunken
//! `<pre>` when a patch has no parseable hunks (binary changes, rename-only headers, or unusual
//! tool output).

use dioxus::prelude::*;
use pierre_diffs_dioxus::DiffInput;
use pierre_diffs_dioxus::DiffStyle;
use pierre_diffs_dioxus::FileDiffView;

/// Ensure a tool-reported patch carries file headers so `DiffInput::from_patch` can parse a
/// hunk-only patch (`@@ -1,2 +1,2 @@ ...`).
pub(super) fn normalize_patch(path: &str, patch: &str) -> String {
    let trimmed = patch.trim_start();
    if trimmed.starts_with("diff --git ") || trimmed.starts_with("--- ") {
        patch.to_owned()
    } else {
        format!("--- a/{path}\n+++ b/{path}\n{patch}\n")
    }
}

/// One file diff rendered via Pierre's `FileDiffView`. Parses the patch in a memo so toggling
/// layout or unrelated UI state keeps the `Rc<FileDiffMetadata>` identity stable.
#[component]
pub(super) fn PatchDiff(patch: ReadSignal<String>, diff_style: DiffStyle) -> Element {
    let parsed = use_memo(move || {
        let text = patch.read();
        DiffInput::from_patch(&text).ok()
    });
    match parsed() {
        Some(input) => rsx! {
            div { class: "ct-intxt-diff",
                FileDiffView::<()> {
                    input,
                    diff_style,
                }
            }
        },
        None => {
            let raw = patch();
            rsx! { pre { class: "ct-intxt-well", "{raw}" } }
        }
    }
}
