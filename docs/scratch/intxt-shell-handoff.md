# Handoff: opening an intxt from the shell

Status: for the Intxt lane. Describes `demo/claytxt-thursday`; what is a suggestion says so.
Owner: claytxt lane
Updated: 2026-12-24
Scope: what to merge, how an address reaches your view, how themes reach it, and what does not work yet.

## Merge

Merge `demo/claytxt-thursday`. It did not touch `micro_intxt*`, `intxt_core` or `micro_layout*`. What it changed under you:

| If you used | Now |
| --- | --- |
| `micro_theme_lab_manifest::{VIEW, PANELS_BINDING, ThemeLabView}`, `?open=dayframe.theme-lab` | Theme Lab has no panel: `EDITOR`, `EDITORS_BINDING`, `ThemeEditor`, and `#/tool/org.example.dayframe.themes.open.v1` |
| `Session::write_note` | `Session::write_datum`, for any datum kind |
| `daytxt_native::ENABLED_ON_ADMISSION` | `daytxt_core::enabled_on_admission(id)`, both launchers |
| "rejected: …" in front of a failed call's reason | The provider's own words (`Error::into_reason`) |
| The shell's Back and Forward in a web test | Gone in an ordinary browser tab: use `page.goBack()` |
| The `popstate` code in `daytxt_web/shell.rs` | `src/daytxt_web/shell/history.rs` |

Imports in `daytxt_core` and `daytxt_native` were reordered, so expect dull conflicts. If you branched between `9de65b5cc` and `27edc635e`: Arrange Home, `browser/profile.rs` and saved Themes views are gone ([ADR 092](../adrs/2026-12-24-places-openings-and-shells.md) says what stayed).

## Make an address open your thing

**What a guest cannot get today.** Intxt is a wasm guest that contributes to Layout, not to the shell, and Layout mounts it with no props. No address, drawer or subject reaches it. It cannot claim an address or open one; the shell's `navigate` call takes a panel key, not an address. It has the `#method` grants it declares and no drawer access.

**Recommendation, not a decision:** do what Themes does with Theme Lab. A small trusted native panel owns the address and the drawer access, and mounts Intxt's view with props. Copy [`themes/micro.rs`](../../src/daytxt_core/browser/themes/micro.rs) and [`themes/view.rs`](../../src/daytxt_core/browser/themes/view.rs).

1. **Declare what the guest takes**, as [`micro_theme_lab_manifest`](../../src/micro_theme_lab_manifest/lib.rs) does: a props type, a view with `PROPS_SCHEMA` and `ParameterizedView`, and a collection of your own whose row links to that view. The guest uses `publish_view` and `use_view_props`. Layout still needs its view without props.
2. **Write the panel** under `src/daytxt_core/browser/`, where the private drawer helpers of `Session` are. It is a locked `InstalledMicro` with `MicroId::local(ID)`, one `ShellPanels` row keyed by the same `ID`, `Socket::List`, and a view without props. Its ID must not be `dayframe.intxt`. Add the new dependency to `src/daytxt_core/guardrails.toml`.
3. **Install it in both launchers**, next to `themes_micro`: `hosted_runtime` in `src/daytxt_native/lib.rs`, `node_catalog` in `src/daytxt_web/shell.rs`.
4. **Bind the tool** in `Tools::new` ([`tools.rs`](../../src/daytxt_core/tools.rs)): the address with no subject.
5. **Route the datum** in `Router::resolve` ([`browser/locations.rs`](../../src/daytxt_core/browser/locations.rs)), by tag, as `is_theme` does.
6. **Read [`Place`](../../src/micro_shell/locations.rs)** in the panel.

```rust
// tools.rs
pub(crate) const INTXT: &str = "org.example.dayframe.intxt.open.v1";
bind("Intxt", INTXT, crate::browser::INTXT_ID, crate::browser::INTXT_VIEW),

// browser/locations.rs, before the catch-all
Location::Datum(datum) if intxt::is_intxt(datum.subject.location().reference().key()) =>
    tools::INTXT.to_owned(),

// browser/intxt/view.rs — a sketch: each `?` is a notice to the reader
let place = use_context::<Place>();
match Location::from_fragment(place.address()?)? {
    Location::Datum(at) => {
        let drawer = at.through.as_ref()?.drawer_ref(); // absent: say so, do not search drawers
        // Read it with `Session::document(&drawer, doc, Some(key), At::Current)`, then:
        let props = PropValue::encode(&IntxtInputs { /* … */ on_open: Link::at(0) }, vec![callback])?;
        rsx! { PresentationSlot { reference, props } } // `reference`: the link in your collection's row
    }
    _ => /* the tool address: the list */
}
```

`StoredTheme::address` in [`themes.rs`](../../src/daytxt_core/browser/themes.rs) shows how to build `#/datum/<reference>/via/<drawer>/<descriptor>`. The callback comes from `context.bind_callback` and may return a value. Props hold 64 KiB and 16 links: pass what the first screen needs and serve a long Body or patch through the callback.

`Place` gives `address()`, `open(address)` (follows a link; Back returns), `use_theme()` and `apply(css)`. The main position is a new mount for each address, so yours never changes, and anything unsaved goes with the mount unless you keep it outside (`Kept` in Themes).

## Themes and your view

The applied theme reaches every mount, yours included, in `@layer user`.

- Use kit components and `--ct-*` tokens; write no colours, fonts or radii of your own. The utilities now in `browse.rs` are fine: they sit below the theme.
- Name what you draw yourself, `part="intxt-…"`, so a theme can reach it as `[part~="intxt-change"]`. List it in `ComponentDecl::PARTS` for pages outside your mount.
- If you add a stylesheet, keep it to layout. Its rules have no layer, so they beat the theme.

The previews in Themes do not show Intxt: apply a theme to check it. More in [Write a theme](../design-language/styling-contract.md#write-a-theme).

## Security

- Following an address opens a trusted panel and grants nothing. The node still checks each read.
- Mounting the guest starts it. So the panel shows what it found and a button that offers to open it; an address or a drawer never mounts, installs or enables anything by itself. The shell has no such button yet: it is yours to build.
- Relays can read a drawer's descriptor. Never put a Body or anything private in it.
- `RoleKind::Sensitive`, for metadata relays must not read, is a reserved name. No drawer has it yet.
- Any installed micro can add a row to your collection, and Themes simply takes the first. Check whose view you hand an intxt to.

## Known limits

- Only tool addresses and themes open. Any other address, including most of what a Body points to, says "Nothing on this device can show this address yet."
- `Place` exists in the main and details positions, not in sheets.
- Only local packages can be bound as tools. A guest the node publishes is `<did>/<name>`, which `bind_panel` refuses.
- A guest that is not enabled cannot be mounted. Of the packages found at start, only Theme Lab is enabled for the reader.
- Themes refuses pinned heads and positions in an address. If you do not support a pin, refuse it too; never show current content for it.
- A reload keeps the address, not private rows or drafts. Two tabs of one origin cannot both run the node.

## Evidence

On 2026-12-24, before this was committed:

- `cargo nextest run -p daytxt_core -p micro_shell -p clay_dioxus_kit -p micro_theme_lab`: 290 passed. Clippy on the same crates: no errors.
- A packed release in Chromium: [`locations.spec.ts`](../../src/daytxt_web/e2e/locations.spec.ts) 3 of 3 (addresses, reload, Back and Forward), `mounts.spec.ts` 2 of 2, `people.spec.ts` 1 of 1. That build had every theme except Bench.

Not run: `intxt.spec.ts` on this branch, the shell on native, and a trial merge with your branch.

ADR 092 on this branch replaces the version pushed at `bce3e1567`. If you planned from that one: `#/app/<surface>`, places offered from a manifest and the shell document are **not** built. Use the addresses above.
