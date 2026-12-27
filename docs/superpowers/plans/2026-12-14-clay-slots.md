# Clay Web Component slots implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Let a supplier fill an independently implemented frame with live, supplier-owned controls using standard named and default slots.

**Architecture:** Preserve one logical child sequence for template walks and edits. Project explicit `slot` children to the binding's light DOM and other children to its shadow root. The host keeps the frame's private presentation in its own tree; the supplier can edit only its supplied content. A slot is not a grant or an activation API.

**Tech stack:** Dioxus interpreter fork, Clay's retained mutation tree and Dioxus adapter, Playwright and Wry.

**Spec:** [ADR 059 §2.4](../../adrs/2026-11-26-web-components.md#24-slots-for-nesting-micros). Follow public styling acceptance; don't change Daytxt installation, provider selection, or contextual authorization.

## Global constraints

- An ordinary nested mount needs no slot. `slot=""` explicitly fills the default slot. Preserve native slot fallback and reassignment; do not copy the supplied DOM into the receiver.
- No tag, dependency on a cartridge registry, generated CSS hook or new wire node kind is required from a supplier. `ct-` and host attributes remain reserved.
- Keep browser, desktop WebView, Android and light-DOM evidence distinct. Do not make SSR or the editor prerequisites.

## Review focus

- A dynamic placeholder replaced with slotted content must not keep the placeholder's physical parent.
- Mixed light and shadow template children must keep their logical indices through clone and reorder.
- Changing a slot name must preserve the element, its state and handlers.
- Unmounting and reconnecting must not duplicate listener delivery.
- A consumer must not be able to address the frame's own nodes or modify host attributes.

### 1. Interpreter projection in `dman-os/dioxus`, based on `6cc735d`

- [x] Extend `packages/interpreter/tests/shadow_roots/index.html` through real edits: append mixed children, replace placeholders, move across anchors, clone and `child(index)`, rename/remove `slot`, check `assignedElements()`, fallback, focus, single click/change delivery and reconnect. Include a conventional custom element whose shadow tree remains untouched.
- [x] Run both module and desktop bundle modes against the current interpreter. A named button must initially fail `button.parentNode === frame`. On `6cc735d`, the final harness reported 52/62 in each Chromium mode, including this failure.
- [x] Update `packages/interpreter/src/ts/core.ts` insertion, walk, cloning and dynamic attributes together. Limit bookkeeping to interpreter-owned mixed hosts. Leave foreign hosts and ordinary DOM paths alone.
- [x] Regenerate `packages/interpreter/src/js` via `build.rs` and run the harness in Chromium, Firefox and WebKit. Publish the tested fork commit for review before updating Cargo pins.

### 2. Supplier-owned content over the existing Clay wire

- [x] In `src/clay_surface/tree/tests.rs`, keep mount internals opaque and reject plain replay. Before changing the wire adapter, the two focused positives (explicit attachment and nested surface routing) both failed. The final retained-tree coverage includes refusing an attached assignment removal or non-element child, moving a row out and back with the same ID, cloning the receiver and retiring the original supplier ID.
- [x] In `src/clay_surface/tree/validate.rs` and `src/clay_surface/render.rs`, validate the supplier's children without representing the provider's private content in that tree. Keep the existing depth, work and retained-byte checks. Project only the supplier's children with the supplier's dispatch and handles.
- [x] Carry that projection alongside the private presentation through `src/clay_dioxus/lib.rs` and `src/clay_surface/render/parts.rs`. Exercise native and engine-driven mounts in `src/clay_dioxus/tests.rs`, including withdrawal and denied private-tree traversal. Run focused nextest and all-target Clippy for both crates.
- [x] In `src/clay_mdk/hooks.rs` and `src/clay_mdk/wire.rs`, keep the existing lazy `PresentationSlot` redemption and unavailable chrome separate from HTML slot fallback. The Dioxus adapter currently appends a childless `MountComponent` under a wrapper. Test that supplier nodes reach the component itself, not its wrapper, and that disabling the provider still releases the lease (`src/clay_mdk/wasm/tests.rs`). No special MDK attribute should be required on the wire.

### 3. Real frames and release acceptance

- [x] Exercise the shell list/details and navigation rack in `src/daytxt_web/e2e/slots.spec.ts` before migrating the frames in `src/micro_shell/view.rs`. Check native assignment, fallback after removal, keyboard focus, activation exactly once, and a live state update by the supplier. Preserve the light-DOM layout for non-shadow renderers.
- [x] Check Wry focus and event routing in the application. At wide width on a private display, keyboard Settings row → details, one Back → list without the details control, Forward → details. No Android claim.
- [x] Run the release Chromium suite with the three Drawers origins and record actual results in `docs/scratch/clay-pr-ledger.md`.
