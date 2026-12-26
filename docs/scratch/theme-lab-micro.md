# Theme lab micro

Status: Built: the editor of one theme, mounted by Themes. Saved themes are Cabinet datums. The
applied theme is still a configuration facet of the shell.
Owner: claytxt lane
Scope: the end user's theme editor as a micro of the daytxt app (`micro_theme_lab`), what it asks
of the panel that mounts it, and how a theme reaches the app.
Updated: 2026-12-24

The theme lab edits one theme: a name and one stylesheet, as text in a plain monospace
`textarea`. It previews the draft on its own board of specimens (every foundation and kit component)
and offers two separate acts, Save and Apply. It is also where the design language is worked on.

## How it is reached

The lab has no panel, so it is not listed on Home or in the sidebar. **Themes**, a trusted panel built
into the shell (`src/daytxt_core/browser/themes/`), is the library: it lists the looks that come
with the app and the themes in your drawers. It opens the lab on one of them, on a copy of an included
look, or on a new theme.

| Address | Opens |
| --- | --- |
| `#/tool/org.example.dayframe.themes.open.v1` | the library |
| `#/tool/org.example.dayframe.themelab.editor.v1` | the lab on a new theme |
| `#/datum/<reference>/via/<drawer>/<descriptor>` | the lab on a saved theme |

All three open the Themes panel, which then mounts the lab. A micro cannot claim an address
([ADR 092](../adrs/2026-12-24-places-openings-and-shells.md) §5).

## What it asks of its host

The contract is `src/micro_theme_lab_manifest/lib.rs`.

- It contributes one row to a collection it declares, `org.example.dayframe.themelab.editors`. The row
  has a title and a link to its view, `editor`. A library reads the row without starting the lab;
  mounting the view is what starts it. Themes uses the first row it finds.
- The view takes `EditorInputs`: the theme's `title` and `css`, whether this theme is `writable`, and
  `on_save`, a callback.
- To save, the lab calls `on_save` with a `SaveRequest`: `title`, `css` and `copy`. `copy` makes a new
  theme and leaves the opened one alone. Themes answers when the theme is stored, or with the reason
  it is not. When `writable` is false the lab offers only "Save as new theme".
- It requires three things of the shell: the navigation rack for its app bar, and the `get-theme` and
  `set-theme` calls.

So the lab never learns which drawer a theme is in and has no access to it. Themes does the saving,
with its own access. If the lab is missing or turned off, or the theme is too long to hand over (64
KiB), Themes still shows the text and can apply it.

## The layers

A mount's cascade, lowest precedence first.

1. **App and kit.** The interpreter flattens the host document's stylesheets into one shared sheet in
   `@layer host`, which every mount's shadow root adopts.
2. **End-user theme.** `@layer user { ... }`, one shared sheet that every mount adopts too. It outranks
   the kit and the app's own look, and loses to a micro's own rules.
3. **Micro.** The micro's own stylesheet, sanitized by `clay_surface`. It has no layer, so its rules
   beat both. The host puts it on the mount as `data-ct-sheet`.

The operator's wording was "a user sheet last". The theme is instead *in a layer* above the kit, and
not after the micro. The reason is the lab: it previews its draft as its own stylesheet, and an applied
theme that came last would beat the draft in the lab's own mount. The cost is that a micro's own rules
are not themeable. Most micros are styled by the kit, so the theme reaches nearly everything; a micro
that hard-codes colours in its own sheet keeps them.

## How a theme is applied

The applied theme is one configuration facet of the shell (`micro_shell_manifest::ShellTheme`, value
`ThemeSheet { css }`, binding `shell-theme`), in the store of all other configuration, so it survives a
restart. The shell observes it and, once per change:

- checks the CSS against the fetch rule (below) again, since the facet may have been written elsewhere.
  A sheet that fails is not applied;
- renders it once as `clay_dioxus::UserStylesheet`. In a browser that is
  `ct-style[data-ct-user-sheet]`, which the interpreter turns into the shared sheet. The shell is itself
  a mount, so shell and micros change together. The document outside the mounts does not adopt it, so a
  theme sets its tokens on `:host`, not `:root`. Under Blitz, which has no shadow roots, it is a `<style>`
  in the document.

Two typed calls of the shell reach it, and a micro may require them: `get-theme` returns the
`ThemeSheet` applied now, and `set-theme` checks one, writes it and returns once the write has settled,
or is rejected with the reason. The lab's Apply uses them. Themes, being native, uses the same check
through `Place::apply`. Neither stores a theme in Cabinet.

## How the draft is previewed

The lab's stylesheet is, in order, `clay_dioxus_kit::unthemed_css()`, its own rules, and the draft. The
first takes the applied theme off this mount: it rolls the theme's rules back and states every token's
default again. So the lab shows the draft over the app's default look, not over the theme that is on. One
thing still shows through: a token that the applied theme sets on a part instead of on `:host`.

The draft styles the whole lab, editor included, and nothing outside it until Apply. "Preview the draft
here" turns it off, for a draft that makes the editor unreadable. Revert returns to the saved theme. The
board can be framed at several widths and in light or dark.

## The fetch rule

Theme CSS may not make the host fetch anything. It is the existing guest rule, which
`clay_surface` enforces on everything a guest hands the host: the wire's attribute vocabulary
(`render.rs`) has no `src`/`srcset`, an SVG `use` takes only a same-document `href`, an inline
`style` value that can fetch is refused, a micro's stylesheet loses every fetch path
(`stylesheet.rs`, `sanitize_stylesheet`), and `GuestDom` refuses `<link>`/`<script>` head
elements (so `document::Stylesheet` and `document::Style { href }` fail). The theme gets the
same rule as a refusal instead of a repair, because a theme is text a person wrote and is about to apply, so a silently dropped `url(` is a
mistake worth showing:

- `clay_surface::refuse_fetching_stylesheet(css) -> Result<(), String>` walks every token at
  any nesting depth and refuses `url(` (quoted, unquoted, escaped, any case), a bad url,
  `image-set(`, `-webkit-image-set(`, `image(`, `src(`, `cross-fade(`, `-webkit-cross-fade(`,
  and any at-rule outside the kept set (`@import`, `@font-face`, `@namespace` and the rest).
  Custom properties are included (`var()` would carry a url into another property).
- `set-theme` calls it before anything is stored; the error is the call's rejection and the lab
  shows it beside the text. The frame calls it again on what the facet holds.
- A draft's preview is sanitized by the existing guest rule on its way to the mount, so a draft
  with a fetch path previews without it and Apply names the refusal.

Tests: `clay_surface::stylesheet::tests::a_theme_with_any_fetch_path_is_refused_not_repaired`
and `an_inert_theme_is_accepted_whole`.

## Storage

A saved theme is an `org.example.daytxt.theme` datum (`daytxt_views::Theme`) in a drawer of its own:
a drawer is what is shared. A save over one is checked against the version that was read, so an edit made
elsewhere in between is a conflict and not lost. The CSS is one string value, so two people's edits do
not merge.

## Default enablement

A discovered package is admitted disabled until a user enables it in Settings. The lab is the one
exception: `daytxt_core::enabled_on_admission` names it, for both launchers. It is a stand-in until the
general default for installed micros lands; delete it then.

## Not done / open

- An Automerge Text datum for the CSS, which a collaborative editor could merge.
- A theme's `:host` rules under Blitz have not been tried. There is no shadow root there for them to match.
- More than one installed editor: Themes takes the first row, with no choice offered.
