use clay_dioxus_kit::Button;
use clay_dioxus_kit::ButtonVariant;
use clay_dioxus_kit::Card;
use clay_dioxus_kit::CardContent;
use clay_dioxus_kit::CardFooter;
use clay_dioxus_kit::CardHeader;
use clay_dioxus_kit::CardVariant;
use clay_dioxus_kit::Status;
use dioxus::prelude::*;

use crate::foundations::FoundationSection;
use crate::specimens::Row;

/// `Card`: the four variants (the sunken one inside a tonal card) with all three parts, and a card with only its content.
#[component]
pub fn CardSpecimens() -> Element {
    rsx! {
        FoundationSection {
            id: "card-variants".to_string(),
            title: "Variants".to_string(),
            description: "data-variant tonal|sunken|plain|outlined; part card-header|card-content|card-footer.".to_string(),
            div { class: "grid grid-cols-[repeat(auto-fit,minmax(16rem,1fr))] gap-4",
                for (variant , name) in [
                    (CardVariant::Tonal, "Tonal"),
                    (CardVariant::Plain, "Plain"),
                    (CardVariant::Outlined, "Outlined"),
                ] {
                    Card { key: "{name}", variant,
                        CardHeader { "{name}" }
                        CardContent { "A card groups related content and sets itself off from its surroundings." }
                        CardFooter {
                            Button { variant: ButtonVariant::Ghost, onclick: |()| {}, "Dismiss" }
                            Button { onclick: |()| {}, "Open" }
                        }
                    }
                }
                Card { key: "sunken", variant: CardVariant::Tonal,
                    CardHeader { "Sunken, inside a tonal card" }
                    CardContent {
                        Card { variant: CardVariant::Sunken,
                            CardContent { "A sunken card is a well one step below the surface it sits in; it never sits on the canvas." }
                        }
                    }
                }
            }
        }
        FoundationSection {
            id: "card-statuses".to_string(),
            title: "Statuses".to_string(),
            description: "data-status info|success|warning|danger, the colour roles Alert and Chip use; absent is neutral.".to_string(),
            div { class: "grid grid-cols-[repeat(auto-fit,minmax(12rem,1fr))] gap-4",
                for (status , name) in [
                    (Status::Info, "Info"),
                    (Status::Success, "Success"),
                    (Status::Warning, "Warning"),
                    (Status::Danger, "Danger"),
                ] {
                    Card { key: "{name}", status: Some(status),
                        CardHeader { "{name}" }
                        CardContent { "What the card says about its content." }
                    }
                }
            }
        }
        FoundationSection {
            id: "card-parts".to_string(),
            title: "Parts are optional".to_string(),
            description: "A card needs none of its parts.".to_string(),
            Row { label: "content only".to_string(),
                Card {
                    CardContent { "Only content." }
                }
                Card { variant: CardVariant::Outlined,
                    CardHeader { "Header and content" }
                    CardContent { "No footer." }
                }
            }
        }
    }
}
