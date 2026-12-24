use crate::ThemeMode;
use dioxus::prelude::*;

/// Not minified: the Dioxus CLI minifies a bundled stylesheet with lightningcss at the `defaults`
/// browserslist, which lowers every `light-dark()` to the `var(--lightningcss-light, a)
/// var(--lightningcss-dark, b)` toggle pair. The toggles are decided once, on `:root`, by
/// `prefers-color-scheme`, so the palette arrives in every subtree already resolved and an element's
/// own `color-scheme` (the theme lab canvas's Scheme toggle, ADR 055 section 4.2) cannot flip it.
/// The browsers the kit targets (WebKitGTK, Android WebView, evergreen web) have `light-dark()`.
const TAILWIND_CSS: Asset = asset!(
    "/assets/tailwind.css",
    AssetOptions::css().with_minify(false)
);

/// The text face, which the identity sheet's `@font-face` rule names by path: a stylesheet adopted
/// into a shadow root resolves `url()` against the document, and a hashed name could not be written
/// there. Preloading it puts it in the bundle and has it ready for the first paint.
const FACE: Asset = asset!(
    "/assets/fonts/goudy-bookletter.woff2",
    AssetOptions::builder().with_hash_suffix(false)
);

/// Loads the generated Material variables and claytxt's semantic aliases.
#[component]
pub fn FoundationStyles() -> Element {
    rsx! {
        document::Link {
            rel: "preload",
            r#as: "font",
            r#type: "font/woff2",
            crossorigin: "anonymous",
            href: FACE,
        }
        document::Link { rel: "stylesheet", href: TAILWIND_CSS }
    }
}

/// Injects a user or subtree theme stylesheet without changing the token contract.
#[component]
pub fn ThemeStyles(css: String) -> Element {
    rsx! {
        document::Style { "{css}" }
    }
}

/// Establishes the inheritance boundary for a theme family and mode.
#[component]
pub fn ThemeRoot(family: String, mode: ThemeMode, children: Element) -> Element {
    rsx! {
        FoundationStyles {}
        div {
            class: "ct-theme theme-{family} {mode.class_name()}",
            {children}
        }
    }
}
