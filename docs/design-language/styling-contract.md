# Styling contract

Status: approved by the operator 2026-11-18; applied by every kit component (`Button`, `Tabs`, `Card`, `Separator`, `Alert`, `Chip`, `ScrubStrip`, `AppBar`, `Drawer`, `ListDetails`, `ListRow`, `NavButton`, `PanelPage`, `Sections`, `Sheet`) and by our micros except `micro_review` (see [What is left](#what-is-left)).

A component's appearance is a stylesheet, and a stylesheet is something an end user can replace. The contract says what a component emits so that a stylesheet, any stylesheet, can restyle it without touching code. It is written for the DOM and CSS, not for Rust: a micro written in Solid or React meets the same contract by emitting the same vocabulary (see [Other frameworks](#other-frameworks)).

The kit's own skin is one such stylesheet. If a visual change needs a Rust edit, the component broke the contract.

## The five rules

1. **Component code owns structure and behaviour; CSS owns every visual.** The headless part renders the DOM, ARIA, focus, keyboard handling and events. It names no colour, size, spacing, radius, font, shadow, motion or layout that is not needed to make the behaviour work.
2. **The public theming surface is three things.** The `--ct-*` tokens, the stable part and state names (below), and CSS layers. Nothing else (a class a Rust file made up, the nesting depth of the DOM, a tag name) is promised to a theme.
3. **Layers order the cascade: reset, tokens, kit, identity, user.** A micro's own unlayered rules sit above all of them. See [Layers](#layers).
4. **No inline styles.** Geometry that is computed at run time (a pointer position, a measured extent) reaches CSS as an inline CSS custom property (for example `style="--ct-strip-push: 12px"`) that the stylesheet reads. An inline declaration of any other property is a bug.
5. **The kit's skin is a stylesheet keyed on part names and states.** It is not Tailwind utility strings in Rust and not a skin struct of class strings.

Consequences a reviewer can check:

- A headless part contains no class literal except its root's `ct-<component>`, and no utility string.
- A skin selector is a root class, a `part` token and a `data-*` state, never a tag or a position (`div > span:nth-child(2)`).
- A skin never uses `!important`. Layers, not weight, decide who wins, so a user rule needs no weapon to beat the kit.
- Every animation is a CSS `transition` or `animation` that the stylesheet declares and `prefers-reduced-motion` removes. Rust never runs a timer to animate.

## Part naming

One component is one root and some named parts.

| Thing | Spelling | Example |
|---|---|---|
| Root | `class="ct-<component>"`, kebab-case, on the root element only | `ct-button`, `ct-scrub-strip` |
| Internal part | `part="<component>-<part>"`, kebab-case, on the part's element; the component is the root class without `ct-` | `part="tabs-tab"` |
| The one enumerated state of a part | `data-state="<state>"` | `data-state="active"` |
| Boolean state | a bare data attribute, present or absent | `data-disabled` |
| Orientation | `data-orientation="horizontal" \| "vertical"` | on `ct-tabs`, `ct-separator` |
| A stylistic axis the caller picks | `data-variant`, `data-size` | `data-variant="outline"` |
| A semantic axis the caller picks | `data-status` | `data-status="warning"` |
| A property computed at run time | an inline custom property, `--ct-<component>-<what>` | `--ct-strip-push` |

Rules for the names:

- Part names are the component's nouns, not its looks: `list`, `tab`, `panel`, `label`, `marker`, `bubble`; never `blue-bar` or `left`.
- A part token is qualified by its component because `::part()` is flat per shadow root (a `tab` of `ct-tabs` and a `tab` of another component would be one name), and is selected inside a root as `.ct-<component> [part~="<component>-<part>"]`. A component that stands in for a kit one by hand (a micro's button) uses the kit component's tokens. See ADR 059. Components nest (a `Card` holds a `Button`), so a parent's rule that must not reach a child component's parts uses the child combinator or `:where()`.
- **Axes are also part tokens.** `::part()` takes no attribute selectors, so every enumerated `data-*` axis on an element (`data-state`, `data-variant`, `data-size`, `data-status`, `data-orientation`, `data-placement`, `data-width`, `data-kind`, `data-rack`) is mirrored in the element's `part` as `<axis>-<value>`, after the part's name: `part="tabs-tab state-active"`, `part="button variant-outline size-md"`. A component's root carries `part="<component>"` and its axes the same way, so an outside page selects `ct-tabs-host::part(button variant-outline)`. The `data-*` attributes stay (the skins and ARIA mirroring read them); the kit's `part(name, axes)` builds the value, and the test harness asserts the two agree on every part it reads. Boolean state (`data-disabled`) is not mirrored: use the native pseudo-class where there is one. See ADR 059.
- States go on the element the user perceives as changing, and describe the state, not the cause (`active`, not `clicked`). Attributes that carry meaning to assistive technology stay ARIA (`aria-selected`, `aria-pressed`, `aria-current`); `data-state` mirrors them so a stylesheet has one vocabulary.
- A native pseudo-class is used where one exists (`:hover`, `:active`, `:focus-visible`, `:disabled`), because a theme can then be written for a component it has never seen. State that has no pseudo-class gets a `data-*`.
- Adding a part, state or axis value is compatible. Renaming or removing one is a breaking change to every theme and is treated like a public API change.

### Style a nested micro from the page

Use `::part()` on the **outer** mount that is visible in the page. For example, open Layout → Lab. Its `view` endpoint declares `parts: ["lab-experiment"]`. This ordinary page CSS styles the buttons inside Lab and pressed kit buttons in Layout:

```css
:root [data-ct-mount]::part(view-lab-experiment) { border-radius: 1.5rem; }
:root [data-ct-mount]::part(button state-on) { outline: 2px solid currentColor; }
```

Lab emits `part="lab-experiment"`; the host writes `lab-experiment:view-lab-experiment` on the Lab mount and `view-lab-experiment` on enclosing mounts. It doesn't forward the list's `lab-experiments` name. That doesn't make the list private: a stylesheet in the immediate parent's root can still use `::part(lab-experiments)` directly on the Lab host. Equal names select a group; they never identify a capability or a single instance. A guest can emit `part`, never `exportparts`.

For the kit, maintain the `Public parts:` lines in each headless module alongside its emitted tokens; the build unions them, including axes, for every shadow boundary. For a micro's own names, `parts` is an optional list of up to 64 distinct names; each name and the binding prefix are at most 64 ASCII bytes, starting with a lowercase letter and continuing with lowercase letters, digits or hyphens. This constraint on a binding applies only when it exports names. Rust declarations use `ComponentDecl::PARTS`; other guest languages use the same JSON and HTML.

No sheet needs to enter a shadow root for this to work. An outside `::part` rule participates in the browser's shadow cascade (normal outer author declarations beat normal inner ones). This is separate from the **in-root** cascade below: a micro's unlayered draft still outranks the shared `user` layer. On Blitz there is no shadow boundary; use `[part~="lab-experiment"]` in its light DOM instead.

### Examples

```html
<!-- Button: variants and sizes are axes, the label is a part. -->
<button class="ct-button" type="button" data-variant="outline" data-size="md">
  <span part="button-label">Save</span>
</button>

<!-- Tabs: the state is on the tab and on the panel it controls. -->
<div class="ct-tabs" data-orientation="horizontal">
  <div part="tabs-list" role="tablist" aria-label="Sections">
    <button part="tabs-tab" role="tab" data-state="active"   aria-selected="true">Overview</button>
    <button part="tabs-tab" role="tab" data-state="inactive" aria-selected="false" tabindex="-1">Activity</button>
  </div>
  <div part="tabs-panel" role="tabpanel" data-state="active">...</div>
</div>

<!-- Alert: the status is a semantic axis. -->
<div class="ct-alert" role="status" data-status="success">
  <span part="alert-icon" aria-hidden="true"></span>
  <div part="alert-content"><p part="alert-title">Saved</p><p part="alert-body">...</p></div>
</div>

<!-- ScrubStrip: geometry is computed, so it arrives as custom properties. -->
<div class="ct-scrub-strip" data-state="engaged" style="--ct-strip-thumb: 812px">
  <span part="scrub-strip-marker" data-state="active" style="--ct-strip-push: 96px; --ct-strip-dy: -34px">K</span>
</div>
```

### What a theme can do

Because every visual is a rule over this vocabulary, and a `user` layer rule beats a `kit` layer rule at any specificity:

```css
@layer user {
  /* Lowercase every button. */
  .ct-button { text-transform: lowercase; }

  /* Replace the outline button's border highlight with an underline. */
  .ct-button[data-variant="outline"]:hover {
    border-color: transparent;
    text-decoration: underline;
    text-underline-offset: 0.3em;
  }

  /* Square tabs with a bottom rule on the active one. */
  .ct-tabs [part~="tabs-tab"] { border-radius: 0; }
  .ct-tabs [part~="tabs-tab"][data-state="active"] { box-shadow: inset 0 -2px 0 var(--ct-color-primary); background: none; }

  /* A different success colour everywhere (alerts, chips, any later component). */
  :host { --ct-color-success: oklch(0.62 0.17 150); }
}
```

The host adds the `@layer user` around a theme; an end user writes only the rules inside it.

## Write a theme

A theme is one stylesheet. Edit one in Themes, or start from "New theme".

- **Set tokens on `:host`.** In a browser every part of the app, the shell too, is a mount with its own shadow root, and each adopts the theme. `:host` is that mount. `:root` is the page, which does not adopt the theme, so a `:root` rule in a theme matches nothing. Set the colour roles (`--ct-color-…`); the palette steps behind them are worked out before a theme arrives.
- **Give both modes at once** with `light-dark()`: `--ct-color-canvas: light-dark(#fbf7ef, #1c1a17);`. Light and Dark is the reader's setting, not part of the theme.
- **Restyle parts** by the names in this contract, such as `.ct-list-row` or `[part~="tabs-tab"]`.
- **Refused, with the reason shown:** `url(` in any form, `src(`, `image(`, `image-set(`, `cross-fade(`, and every at-rule except `@media`, `@supports`, `@container`, `@layer` and `@keyframes`. So no `@import` and no `@font-face`: a theme cannot load anything. Draw with gradients, borders and shadows.
- **Faces you can name:** "Goudy Bookletter 1911" (the app's own), "Routed Gothic", "Routed Gothic Wide" and "Libre Franklin" (weights 100 to 900). Fonts on the reader's device work too, with a fallback.
- **Home gives you the day.** `[part~="home-page"]` carries `--home-day`, `--home-month`, `--home-year` and `--home-weekday` (Monday is 1) as plain numbers, for `calc()` or `counter()`.
- **A micro's own stylesheet beats a theme,** because its rules have no layer. `!important` in a theme beats their ordinary rules. Use it for that and nothing else; against the kit you never need it.
- **Previews show a sample.** A card in Themes draws a sidebar, a list with one current row, app bars, a card and two buttons. It does not draw Home, sheets, drawers, tabs or alerts. Theme Lab shows every kit component, but not Home or other micros. Apply the theme to see those.

```css
:host {
  --ct-color-canvas: light-dark(#fbf7ef, #1c1a17);
  --ct-color-primary: light-dark(#8a3b1f, #e0a183);
}
.ct-list-row { border-radius: 0; }
```

## Layers

Order, lowest precedence first:

| # | Layer | Contents | Where it comes from |
|---|---|---|---|
| 1 | Tailwind's own (`theme`, `base`, `components`, `utilities`) | preflight, and the utilities the showcase and the micros not yet converted still use | the Tailwind bundle (`src/clay_dioxus_kit/assets/tailwind.css`) |
| 2 | `reset` | `box-sizing`, margin and padding resets | `styles/reset.css` in the same bundle |
| 3 | `tokens` | every `--ct-*` custom property: the generated foundation, then the Material theme-provider adapter | `styles/tokens.generated.css` (from `src/clay_dioxus_kit/styles/tokens/*.tokens.json` by `x/design-tokens.ts`) and `styles/tokens.css` |
| 4 | `kit` | the contract components' skins, one file per component | `styles/kit/<component>.css` in the same bundle |
| 5 | `identity` | the app's own look (ADR 057): the component tokens (`--ct-<component>-radius\|border\|shadow\|fill`) and any rule over the part vocabulary a token cannot express | `styles/identity/daytxt.css` in the same bundle |
| 6 | `user` | the end user's theme | the shell's `ShellTheme` facet, applied by `micro_shell::view::use_theme` |
| 7 | unlayered | a micro's own stylesheet | the micro, sanitized by `clay_surface` |

`@layer reset, tokens, kit, identity, user;` is declared once, after Tailwind's import, so Tailwind's layers sit below ours and `user` still outranks a utility (which is what a theme must do to restyle a component still on utilities).

How each reaches a mount ([ADR 059](../adrs/2026-11-26-web-components.md), layer 3):

- **Host document.** `FoundationStyles` links the bundle once. Layers 1 to 5 are ordinary document layers. In a browser the shell itself is mounted in a shadow root; its shared theme is not an inline document style.
- **A micro mounted in a shadow root.** The Dioxus interpreter flattens the document stylesheets into one shared constructable sheet in `@layer host` (`host.theme ... host.reset`, `host.tokens`, `host.kit`, `host.identity`). Each generated mount adopts that sheet, the shared `@layer user` sheet, and its private unlayered sheet, in order. The frame publishes the checked theme once through `ct-style[data-ct-user-sheet]`; changing it replaces the shared sheet's rules, not the mounts. A guest's sanitized CSS arrives on the host's `data-ct-sheet`; native CSS comes from `ct-style[data-ct-sheet]` inside the mount. The declared order `@layer host, user;` puts the user above the kit and identity, while unlayered rules still win for draft previews.
- **A renderer without shadow roots (Blitz).** The mount's sheet and the shell's one layered theme are light-DOM `<style>` elements in the same document cascade.
- **Measured components.** The host collapses a transparent mount with `display: contents`, but a virtualized `diffs-container` needs a layout box. Its checked `stylesheet` input becomes the private sheet. The host sets `data-ct-box` to exempt the generated element from the reset; a guest never writes that marker or any `data-ct-*` or `data-dioxus-*` attribute.
- **A micro in another framework.** It cannot bring the kit's stylesheet (a guest's stylesheet is its own, sanitized, unlayered sheet) and does not need to: the host document's sheets are adopted into its mount, so emitting the vocabulary is enough.

The two names do not collide: the layer that holds all host sheets in a shadow root is `host`, so the contract's own layer reads `host.kit` there and `kit` in the host document. (It was once also called `kit`, which read `kit.kit`.) The identity sheet is bundle CSS like the kit, so it is `identity` in the document and `host.identity` in a mount, always between `host.kit` and the user's theme. A theme's `@layer user` rule beats a kit or identity rule in both places: in the document `user` is declared after `identity`; in a mount the theme is a top-level `user` layer after `host`.

Where tokens are set: custom properties inherit through shadow roots, so a token the app's own sheets set on `:root` in the host document reaches every mount. An applied theme is not a document sheet. Each mount adopts it, so it sets tokens on `:host` ([Write a theme](#write-a-theme)). That includes the colour roles: the foundation derives them from the palette on `:root` in the `tokens` layer (`palette.generated.css`, ADR 055), so a theme's `:host { --ct-color-primary: ... }` replaces them. A theme sets the roles, not the palette: a role's `var()` is already worked out on `:root` when it is inherited, so a `--ct-palette-<ramp>-<step>` set on `:host` changes only what names that step directly. (The app's own identity sheet sets the palette on `:root`, where every role does follow it.) The palette values are `light-dark()`, which a custom property carries unresolved to the element that uses it, so the roles follow that element's `color-scheme`; the root takes its `color-scheme` from the mode class a descendant carries (the `.ct-theme.dark` element of `ThemeRoot`) through `:root:has(.dark)`, so an engine without `:has()` keeps only the light default there.

Component tokens and the identity sheet (ADR 057): a choice two reasonable themes would disagree on (a radius, a border, a shadow, a fill) is a per-component token, `--ct-<component>-radius|border|divider|shadow|fill`, that the skin reads and `styles/tokens.css` lists with its quiet default (no border, no shadow in the flow). The app's look is the `identity` layer, `styles/identity/daytxt.css`, which sets those tokens and restyles parts where a token is not enough; the kit stays structure, states and legibility. A theme that wants bordered cards writes `--ct-card-border: 1px solid var(--ct-color-border)` and nothing else. The tokens are custom properties, so they work set on `:root` in the app's own sheets, on `:host` in a theme, or on any subtree, and reach every shadow-root mount by inheritance; the identity rules themselves are bundle CSS, so in a mount they arrive as `host.identity`, after `host.kit` and before the user's theme, with the same ordering argument as the kit.

## Other frameworks

The contract is the attribute vocabulary and the stylesheet, so a Solid or React component is conforming when its DOM matches. Nothing here depends on Dioxus.

```tsx
// Solid
<button class="ct-button" type="button" data-variant={props.variant ?? "primary"}
        data-size={props.size ?? "md"} data-disabled={props.disabled ? "" : undefined}
        disabled={props.disabled}>
  <span part="button-label">{props.children}</span>
</button>

// React
<div className="ct-scrub-strip" data-state={engaged ? "engaged" : "idle"}
     style={{ "--ct-strip-thumb": `${thumbY}px` } as React.CSSProperties}>
```

What a port must do:

- Emit the same root class, `part`, `data-state`, `data-*` axes and ARIA as the Rust part. Each headless module's docs (`src/clay_dioxus_kit/headless/<name>.rs`) list the parts, states and axes of its component, and its tests are the executable statement of them.
- Set `data-*` booleans as present-or-absent (`data-disabled=""`), never `="false"`.
- Compute dynamic geometry in JS and write it as an inline custom property of the documented name. The stylesheet decides what to do with it.
- Own behaviour the same way: keyboard map, roving focus, `aria-*`. The kit's tests list the keys.
- Not import or restate any skin. It gets the kit skin and the user theme from the host document.

A guest micro (any language) sends its tree over the wire, whose vocabulary admits open `data-*` names and a raw `style` of custom properties (`clay_surface::render`), so the same markup is legal there.

## Blockers to theming

Things that stop a theme from restyling the app today, seeded 2026-11-18. Counts are approximate (grep over the source at the time; the point is the size of the job).

| Blocker | Size | Status |
|---|---|---|
| The old `ui` crate's inline `style:` strings (tiles, `ArcIndex`, `CanvasProbe`) | 63 | Removed with the crate in the lane that wrote this contract. `ArcIndex` returns as `ScrubStrip` with no inline style. |
| Tailwind utility strings as the skin of the old kit components (`app_bar`, `drawer`, `list_row`, `nav_button`, `panel_page`, `sheet`, `sections`, `list_details`) and their `*Skin` structs | about 30 | Fixed 2026-11-18: each is a headless part and `styles/kit/<name>.css`; `Layer`, `SCRIM` and `styles/motion.css` are gone with them. |
| Tailwind utility strings in `micro_theme_lab`, `micro_shell`, `micro_settings`, `micro_sample`, `micro_counter`, `micro_lab`, `micro_layout` | about 60 | Fixed 2026-11-18: kit components, and a micro stylesheet (`styles.css`, one `ct-<micro>` root and local `part`s, layout and token-built looks only) for what the kit has no component for. `micro_toolbar` emits the `ct-button` vocabulary by hand (see below). |
| Tailwind utility strings in `micro_review` (and `review_mock`) | about 37 | Open; the intxt lane converts it from this document. |
| Tailwind utility strings in `daytxt_core/lifecycle.rs` (the Settings lifecycle section), `clay_mdk/tests.rs` (a fixture) and the showcase's layout glue (`flex`, `gap`) | about 15 | Open; not on the lane's list. The showcase's glue is by design (the contract's specimens are cells in a page). |
| A micro stylesheet that names `--ct-color-*` tokens (the `micro_sample` text field, the `micro_lab` experiment rows, the `micro_theme_lab` field and text roles) outranks the `user` layer, so a theme restyles them only through the tokens, not by part. | 3 micros | Open; needs the design-session items below (a text input, a list-row primitive that can stand alone, text roles) so these stop being local looks. |
| `Button` cannot carry `aria-description`: it is not in the guest wire vocabulary (`clay_surface::render`), which a kit component is held to, so `micro_toolbar`'s unavailable-because-X button emits `ct-button`, `data-variant`, `part="button-label"` itself. | 1 micro | Open design question: admit `aria-description` to the wire vocabulary, then give `Button` a `description` prop. |
| The status roles (`info`, `success`, `warning`, `danger`, with `on-` pairs) are provisional (FOUND-012: Material has no equivalent, so `info` follows its secondary colour, `danger` its error, and the other two keep authored values). Checked 2026-11-18 as text on the Material surface: `info` and `danger` pass in every scheme (5.8 to 14.4:1); `success` was 3.05 to 3.19:1 in the three dark schemes and now takes green 400 there (6.3 to 6.6:1, ink on it 6.3:1); `warning` is 8.1 to 8.5:1 on dark and **1.8:1 on the light schemes**, which fails AA as text (it is used as a border and a tint, with `--ct-color-text` for the words, so no kit skin reads it as text today). | 2 token files, `tokens.css` | Open for `warning` as text on light: it needs a text-safe role or a darker light value (a design question). The type scale is three sizes (`--ct-dimension-font-size-{sm,md,lg}`). |
| `url()` is refused in a theme and in a micro's sheet, and `@font-face` and `@import` with it. Custom fonts and images cannot be themed. | n/a | Open. Needs a design: `data:` or `blob:` font and image sources, admitted by `clay_surface::refuse_fetching_stylesheet` (which exists to stop the host fetching on a guest's behalf, so a payload carried inline is a different case). |
| The `reset` layer sits above Tailwind's `utilities` (the contract's layers are declared after Tailwind's so that `user` outranks a utility), so a reset rule beats a utility on the same property. The reset only sets `box-sizing` and zeroes `html`/`body` margin and padding. | 1 file | Open; harmless today, revisit if a utility must override it. |
| Focus pseudo-classes (`:focus-visible`, `:focus-within`) did not show in the headless sway/WebKitGTK check, where the webview never becomes the active page, though the keys reached the focused element. The skins' focus rings and `ScrubStrip`'s keyboard reveal are therefore verified by unit tests only. | n/a | Open, verification gap. |
| A micro's own unlayered rules outrank `user`, so a micro that hard-codes colours in its own sheet is not themeable. | by design | Decision recorded in `docs/scratch/theme-lab-micro.md`; revisit if micros start styling themselves. |
| Blitz has no shadow roots, no `prefers-reduced-motion`, and its CSS transitions and `color-mix()` coverage is unverified. A theme's animation may not play there. | n/a | Open, renderer limit (never shapes the contract). |
| The web shell's CSP (`style-src-elem 'self'`) forbids inline document styles. | web shell | The shell and guests adopt the shared theme without relaxing CSP. Document content outside those mounts does not adopt it. |
| `x/design-tokens.ts` authors tokens only. A component-level token (`--ct-button-radius`) has no authoring path, so the kit's skins read foundation tokens directly. | n/a | Open; add component tokens only when a reusable primitive needs a stable contract (FOUND-011). |

## What is left

Design-session items (decide the vocabulary first; none is built):

- Text roles and typography beyond three sizes (`--ct-dimension-font-size-{sm,md,lg}` only): headings, body, muted and subtle text, an emphasis weight, a type scale a theme can step. Micros build their text from the colour roles locally today.
- Line clamping (`-webkit-line-clamp` or a `max-lines` axis) for a title or a summary that must stop at N lines.
- A stack or gap layout primitive (a flex column or row with a `--ct-dimension-spacing-*` gap): every micro stylesheet is mostly this today.
- A scroll-container part (an element that scrolls on its own axis, with the scrollbar and the shadow cues a theme can restyle); `PanelPage`'s body is the one instance.
- An inline-code component (monospace run, background, padding) over `--ct-font-family-mono`.
- A text input component (the `micro_sample` field and the `micro_theme_lab` textarea), a standalone list row, and the `warning` text role named above.
- Not designed: `aria-description` in the guest vocabulary; directionality; a way to hand safe-area insets to guests.

Not converted yet: `micro_review` (the intxt lane) and the other sites in the blockers table above. The README's legacy rules (`KIT-011` to `KIT-013`) are retired: every component follows `KIT-200` to `KIT-205`.
