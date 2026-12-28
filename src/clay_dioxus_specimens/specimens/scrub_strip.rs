use std::collections::BTreeMap;
use std::rc::Rc;

use clay_dioxus_kit::Renderer;
use clay_dioxus_kit::ScrubStrip;
use dioxus::prelude::*;

use crate::foundations::FoundationSection;
use crate::specimens::jump_to;

const LETTERS: [&str; 26] = [
    "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P", "Q", "R", "S",
    "T", "U", "V", "W", "X", "Y", "Z",
];

/// `ScrubStrip`: an A to Z list with the strip pinned to the right edge of the window. Press and
/// drag the edge (or tab onto it and use the arrow keys, Home and End) to jump between letters.
/// The strip measures the window itself.
#[component]
pub fn ScrubStripSpecimens() -> Element {
    let anchors = use_context::<Signal<BTreeMap<String, Rc<MountedData>>>>();
    let renderer = use_context::<Renderer>();
    rsx! {
        ScrubStrip {
            items: LETTERS.to_vec(),
            renderer,
            label: "Letters".to_string(),
            on_select: move |index: usize| jump_to(anchors, format!("letter-{}", LETTERS[index])),
        }
        for letter in LETTERS {
            FoundationSection {
                key: "{letter}",
                id: format!("letter-{letter}"),
                title: letter.to_string(),
                description: format!("Entries under {letter}."),
                p { "Press the right edge of the window and drag to scrub the letters." }
            }
        }
    }
}
