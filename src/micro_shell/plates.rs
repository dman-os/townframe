//! The app's illustrations: seven botanical plates, one for each day of the week on the home panel
//! and one for each drawer in the drawer browser. Where they come from and what was done to them is
//! in `assets/plates/README.md`.

use dioxus::prelude::*;
use jiff::civil::Weekday;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Plate {
    /// The species, as the plate's own title gives it.
    species: &'static str,
    /// Its English name.
    name: &'static str,
    image: Asset,
    /// The image's size in pixels, which reserves its place before it has loaded.
    size: (u32, u32),
}

impl Plate {
    /// The plate that stands for the thing `id` names, on every device and in every session. There
    /// are seven, so two things can share one: it helps to recognise a thing, never to identify it.
    pub fn standing_for(id: &str) -> Self {
        let sum: u32 = id.bytes().map(u32::from).sum();
        let day = i8::try_from(sum % 7).expect("a remainder of seven fits");
        Self::of_day(Weekday::from_sunday_zero_offset(day).expect("a remainder of seven is a day"))
    }

    pub(crate) fn of_day(day: Weekday) -> Self {
        let (species, name, image, width) = match day {
            Weekday::Sunday => (
                "Gentiana lutea",
                "Great yellow gentian",
                asset!("/assets/plates/gentiana.webp"),
                1087,
            ),
            Weekday::Monday => (
                "Menyanthes trifoliata",
                "Bogbean",
                asset!("/assets/plates/menyanthes.webp"),
                1104,
            ),
            Weekday::Tuesday => (
                "Symphytum officinale",
                "Comfrey",
                asset!("/assets/plates/symphytum.webp"),
                1232,
            ),
            Weekday::Wednesday => (
                "Viola tricolor",
                "Heartsease",
                asset!("/assets/plates/viola.webp"),
                1113,
            ),
            Weekday::Thursday => (
                "Aconitum napellus",
                "Monkshood",
                asset!("/assets/plates/aconitum.webp"),
                1019,
            ),
            Weekday::Friday => (
                "Atropa belladonna",
                "Deadly nightshade",
                asset!("/assets/plates/atropa.webp"),
                1243,
            ),
            Weekday::Saturday => (
                "Taraxacum officinale",
                "Dandelion",
                asset!("/assets/plates/taraxacum.webp"),
                1067,
            ),
        };
        Self {
            species,
            name,
            image,
            size: (width, 1440),
        }
    }
}

/// A plate, with its species and source under it when it is `captioned`. Parts: `plate`,
/// `plate-image`, `plate-caption`, `plate-species`; the mount it is in lays them out. The drawing
/// says nothing the text around it does not, so it has no text alternative.
#[component]
pub fn PlateFigure(plate: Plate, #[props(default = true)] captioned: bool) -> Element {
    let (width, height) = plate.size;
    rsx! {
        figure { "part": "plate",
            img { "part": "plate-image", src: plate.image, width, height, alt: "" }
            if captioned {
                figcaption { "part": "plate-caption",
                    span { "part": "plate-species", "{plate.species}" }
                    span { "{plate.name}. From Köhler’s Medizinal-Pflanzen, 1887." }
                }
            }
        }
    }
}
