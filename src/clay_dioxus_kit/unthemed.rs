//! The app's look without the end user's theme, for a mount that previews another one.
use std::sync::LazyLock;

/// A stylesheet a mount puts ahead of a theme it previews, so the preview shows that theme over the
/// app's default look and not over the theme that is applied now.
///
/// The applied theme reaches every mount in two ways, and each is undone here. Its rules live in
/// the `user` layer the mount adopts: a stronger selector in that same layer rolls each property
/// back to the layers below. Its tokens are custom properties, which `all` does not reset, so the
/// tokens' defaults are declared again in a layer above it. The mount's own rules carry no layer and
/// win over both. A token the applied theme sets on a part, rather than on `:host`, is the one
/// thing that still shows through.
pub fn unthemed_css() -> &'static str {
    static CSS: LazyLock<String> = LazyLock::new(|| {
        let mut css = String::from(
            "@layer user { :is(#_, *), :is(#_, *)::before, :is(#_, *)::after { all: revert-layer; } }\n",
        );
        for sheet in [
            include_str!("styles/tokens.generated.css"),
            include_str!("styles/palette.generated.css"),
            include_str!("styles/tokens.css"),
            include_str!("styles/identity/daytxt.css"),
        ] {
            for block in sheet.split(":root {").skip(1) {
                let (body, _) = block.split_once('}').expect("a token block closes");
                css.push_str("@layer unthemed { :host {");
                css.push_str(body);
                css.push_str("} }\n");
            }
        }
        css
    });
    &CSS
}

#[cfg(test)]
mod tests {
    use super::*;

    // The mount sanitizes its sheet, so what the preview gets is what survives that.
    #[test]
    fn the_defaults_of_every_token_are_restated_and_fetch_nothing() {
        let css = unthemed_css();
        clay_surface::refuse_fetching_stylesheet(css).unwrap();
        for token in [
            "--ct-color-canvas:",
            "--ct-dimension-spacing-4:",
            "--ct-card-radius: 0;",
            "--daytxt-wash:",
        ] {
            assert!(css.contains(token), "{token} has no default");
        }
        assert!(!css.contains(":root"));
        assert_eq!(css.matches('{').count(), css.matches('}').count());
    }
}
