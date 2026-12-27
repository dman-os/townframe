---
name: blitz-dioxus-native-limits
description: Check and work around the upstream limits of Blitz / dioxus-native that constrain what daytxt can build. Use when an app idea depends on pointer capture, DOM measurement, keyboard focus, CSS transforms, custom widgets, scrolling, or accessibility bounds, or when a Blitz/dioxus-native API panics or silently does nothing.
---

# Blitz / dioxus-native limits

`src` runs on a pinned, pre-release Blitz stack. Several ordinary DOM capabilities are
missing, and a few APIs **panic** rather than degrade. Knowing this up front changes design decisions
(a feature can be impossible for reasons unrelated to the app code), so consult this list before
committing to an approach that depends on one of these.

## Verify first — this is a cache, not a spec

Two failure modes have already burned real cycles here, so treat every entry as a *claim to re-check*:

1. **The local checkout is not necessarily the crate being resolved.** A session concluded "Blitz has
   no CSS transforms, hit-testing ignores them" from a stale reading, and then found that the build
   resolved `blitz-dom 0.3.0-beta.2` **from crates.io** while `../blitz` was a different tree. That
   wrong conclusion survived two rounds of design work and changed a recommendation.
2. **Versions move.** `feat/dayframe` patches `dioxus`/`dioxus-native` to local paths but takes
   `blitz-*` from crates.io. A limit recorded here may be fixed, and a workaround may be obsolete.

Before relying on an entry:

```sh
cargo tree -i blitz-dom --workspace        # which blitz version is actually resolved
cargo tree -i dioxus-native --workspace
```

Then read the resolved source, not `../blitz`. When you confirm or refute an entry, **edit this file**.
Record the version you checked, because "verify" without a version is worthless next month.

## The API contract traps

### Measuring the DOM from Dioxus code: don't

`get_client_rect()` internally takes a **mutable** borrow of the document (`doc_mut()` →
`doc.borrow_mut()`), so calling it from `onmounted` or an event handler panics with
`RefCell already borrowed`. The API's own neighbouring comment says to use it from background tasks
("Returns `None` if the document is currently mutably borrowed") but the rect getter does not use
`try_doc()`. A related measurement attempt reported `0x0`, because a node has no resolved layout at
mount.

Consequences and the pattern to use instead:

- **Don't measure.** Express the geometry so it needs no window size. A drag band flush with an edge
  and full height gives distance-from-that-edge and offset-from-that-edge from its own relative
  pointer coordinates — no window dimensions required.
- When a viewport really is needed, **ask the window, not the DOM**: `dioxus_native::use_window()`
  with `surface_size()` / `scale_factor()`, subscribing to `SurfaceResized` and `ScaleFactorChanged`.
  Pass the result **down as a prop**, so shared UI crates stay renderer-agnostic and the native shell
  owns the platform call. (`winit` 0.31 renamed these: `Resized` → `SurfaceResized`,
  `inner_size()` → `surface_size()`.)
- Verified 0.8.0-alpha / `blitz-dom` 0.3.0-beta.2.

### Linux accessibility: enable the backend; semantic actions are not wired; `has_changes` fixed

`blitz-shell` still disables defaults on `accesskit_xplat`. Accessibility alone does not enable its Unix backend; desktop explicitly enables `accesskit_xplat = "0.2.1"` defaults on Linux. Once enabled, initial AT-SPI registration works (`InitialTreeRequested` builds the first tree). In `blitz-shell 0.3.0-beta.8`, `has_changes` is a real bool cleared by `clear_changes()` after `update_tree(&inner)` (`window.rs:448-452`), so post-mount DOM mutations reach AT-SPI. `build_accessibility_tree` on an unresolved document also no longer panics (the beta.4 `ElementStyles::primary()` unwrap is gone); `blitz_limits.rs` pins that both unresolved and resolved documents build. One upstream defect remains:

1. `BlitzShellEvent::Accessibility → ActionRequested` (`blitz-shell-0.3.0-beta.8/src/application.rs:136-138`) is still an empty `// TODO`. An accessibility CLI click can therefore report dispatch success without changing the UI. Do not use that receipt as evidence of an interaction; verify the resulting state.

### `tabindex` and keyboard focus (corrected K7: no longer panics; see the dayframe-shell ledger "K7 Blitz focus")

The old panic (`set_focus` taking `doc_mut()` while the document was borrowed during render) is fixed in the dioxus fork `a3e1e68` (regression test `task_polled_during_render_can_access_document`). Pinned Blitz `0.3.0-beta.8` (`dman-os/blitz` `1f0624c`) has: `MountedData::set_focus` (focus and blur, `dioxus-native-dom/src/events.rs:299`), Tab/Shift+Tab traversal in pure document order (`blitz-dom events/keyboard.rs:21`, `traversal.rs:195`), `:focus` and `:focus-within` styling, and focus/blur/focusin/focusout events for Tab and pointer focus. Still missing: events for programmatic focus (TODO at `events.rs:302`), `inert`, positive-`tabindex` ordering, and `:focus-visible` (hard-coded `false` in `blitz-dom/src/stylo/dom.rs:294`), and `get_focussed_node_id` falls back to the root, so Tab with nothing focused lands on the first stop in the document. Tab can be contained by a `keydown` handler that `prevent_default`s and calls `set_focus`. Evidence and tests: ledger "K7 Blitz focus", `src/daytxt_desktop/e2e/blitz_limits.rs` `mod focus`. CSS animations and transitions run (`stylo.rs:83-120`); beta.8 also emits `transition*`/`animation*` events (`stylo/animations.rs`), but `dioxus-native-dom` still drops them (`dioxus_document.rs` returns `None`; `convert_transition_data`/`convert_animation_data` are `unimplemented!`), so host code still cannot observe `transitionend`.

### No pointer capture — a drag that leaves its box stops receiving events

`handle_pointer_move` hit-tests every move, and only pan/text-select/scrollbar-thumb get special
`DragMode` treatment. So a drag which travels outside the originating node's box silently stops
delivering. This blocks anything drag-like by default.

Workaround, portable to a browser: on `pointerdown`, flip `pointer-events: auto` on a **full-window
overlay** for the duration of the gesture. Because Blitz re-hit-tests each move independently, every
subsequent move lands on the overlay however far the pointer travels. Also add a `pointerleave`-style
terminator so a release outside the app cannot leave the gesture stuck engaged.

### Two coordinate spaces, and the wrong one silently drifts

`element_coordinates()` is relative to the **event target**, and the target can change mid-gesture
(band → overlay) as the pointer crosses an edge. `page_coordinates()` is document-space and
target-independent. Blitz builds both via `to_logical(scale)`, i.e. logical px, matching CSS/viewport
units. Use `page_coordinates()` for anything that spans a gesture.

## Things that are missing vs. things people assume are missing

| Capability | Status |
|---|---|
| `scroll_to` / `scroll` from dioxus-native | **Returns `NotSupported`** in the pinned version, though `blitz-dom` has `Document::scroll_to` / `scroll_node_by` and the scroll offset is already honoured by paint, hit-testing and the wheel path. A ~10-line patch in dioxus-native makes panning O(1) instead of a style-dirtying transform. Check before assuming; if still true, this is the cheap win for any camera/pan work. |
| CSS `transform` / `translate` / `scale` / `rotate` + `transform-origin` | **Supported**, resolved in spec order (`transform-origin × (translate·rotate·scale·transform) × origin⁻¹`), applied as a stack during paint, and hit testing applies the **inverse**, and it creates a stacking context. Layout **size** is unaffected, which is what a camera wants; glyphs are transformed in the scene graph so scaled text stays crisp (but a 15px title at 0.3 zoom is a crisp, illegible hairline — geometry cannot solve "overview"; shed content instead). |
| Cost of a transform-based camera | The transform itself is near-free (~5–8 µs, near-flat over 3.3× tree size). The real cost is **style invalidation**: the camera node is an ancestor of the whole world, so dirtying one inline style restyles everything. Panning by `left`/`top` dirties the same traversal, so the property is irrelevant — only the *frequency* is. An idle camera costs nothing. |
| AccessKit geometry | `blitz-dom` / `blitz-shell` carried **no `Bounds` at all** in the version checked — AccessKit has no geometry, so "a11y bounds are in world coordinates under a transform" is currently a non-issue. This is the kind of entry most likely to invert upstream; re-check it if a11y positioning ever misbehaves. |
| Custom widgets | API exists (`Widget` trait: `connected`/`disconnected`, `attribute_changed`, `can_create_surfaces`, `requires_redraw` for a continuous redraw loop, `handle_event(&UiEvent)`, `intrinsic_sizes`, `paint -> Scene`; `PaintScene::draw_glyphs` can draw text). Two hard constraints: `CustomWidgetAttr` is **write-once** (the boxed widget is `take()`n when the attribute lands, so live state must flow via string attributes or a shared `Rc<RefCell<..>>`), and widgets have **no accessibility tree** (literal TODOs in the trait for `accessibility_tree`). Making the world's content a custom widget therefore throws away the AT-SPI story. Treat it as the escape hatch of last resort, not the default. |

## Design consequences worth remembering

- Prefer **DOM + real elements** (buttons, lists, headings, labels) for anything that should be
  semantically inspectable. The a11y tree *is* the agent interface for this app.
- Prefer **content shedding over geometric scaling** when zooming out: fewer nodes, still-legible
  text, same roles. As a bonus, layout cost falls as you zoom out, which is the opposite of the naive
  argument against a layout-space camera.
- Because there is **no pointer capture and no pointer injection**, anything drag-shaped must be
  verified by the operator. See `.agents/skills/daytxt-native-dev-loop` for the protocol.
- A patch to `blitz`/`dioxus-native` is viable (local `[patch]` precedents exist), but the bar should
  be "this blocks two features", not "this is annoying".

## Related

- `docs/wiki/blitz-gap-log.md`: the log of gaps that blocked or bent our work, kept for a focused
  upstream push. When a gap here costs a feature, add it there too.
- `.agents/skills/daytxt-native-dev-loop` — how to build, screenshot and inspect the app.
- `docs/adrs/2026-10-23-dayframe-dx-architecture.md` — renderer duality (Blitz ambition, wry prod) and the
  rule for when forking upstream is justified.

## Verified against

- `dioxus 0.8.0-alpha.3` (dioxus fork `b3af70ee`, `clay/blitz-beta8`), `blitz-dom 0.3.0-beta.8` and `blitz-shell 0.3.0-beta.8` (`dman-os/blitz` `1f0624c`, `beta8-form-fix`). Recorded 2026-12-21 (beta.4 entries in the gap log date from 2026-10).
