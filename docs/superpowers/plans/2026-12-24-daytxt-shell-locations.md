# Shell locations and Themes implementation plan

**Status (2026-12-24):** kept as a record. The arrangement on Home (choosing a profile, pinning, Arrange Home) and the saved Themes view were built, tried and withdrawn. Home and the sidebar list the installed panels. Themes is now a trusted panel that lists themes and opens each at its own address, with Theme Lab as its editor. Addresses, tool contracts and browser history stayed. See [ADR 092](../../adrs/2026-12-24-places-openings-and-shells.md) §§4–5.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Use an explicitly selected Cabinet arrangement in the running shell and demonstrate the difference between a tool (Theme Lab) and a saved view (Themes).

**Architecture:** The trusted composition supplies projected entries, local bindings and a native content surface to the shell. Store only bootstrap identity locally. A named theme is a portable Cabinet datum, independent of the current shell configuration sheet. Applying CSS remains an explicit user action through the existing validator.

**Tech Stack:** Rust, Dioxus, Cabinet, Clay, Web History API, nextest.

**Spec:** [ADR 092](../../adrs/2026-12-24-places-openings-and-shells.md) §§3–6.

## Global Constraints

- No Intxt changes, no release work, no broad greening. No arbitrary guest subject handoff. Keep paper, Light/Dark and the unconfigured catalog.
- No address chooses the profile. Do not apply a theme when browsing a drawer, following a URL or receiving synchronized data. Never place CSS or opaque row tokens into history.

## Review Focus

- No setup side effects until explicit consent; missing configuration never founds a second profile.
- Keep unsupported entries and repeated targets; removing a pin must not conceal a recovery path.
- Match tool providers by admitted identity and presentation, not label or a winning key alone.
- Reject foreign tags and mismatched view contexts before querying a source.
- A history traversal must not push another visit or reveal a private row.

---

### Task 1: Theme definition and query

- [x] Test a real saved view over multiple theme datums mixed with notes, a foreign source and a missing definition. Use `src/daytxt_views` codec fixtures and `src/daytxt_core/browser/themes.rs` node tests.
- [x] Add `Theme {version,title,css,extra}` and `Query::themes()` with a separately constrained evaluator. Save a view, query and presentation in one document and resolve them at one frontier in the confirmed drawer. Use a separate scoped theme query; do not broaden note access.
- [x] Run focused nextest and clippy for both crates.

### Task 2: Host history

- [x] Test push, replacement, traversal, overlays and invalid fragments without serializing panel keys or rows.
- [x] Replace the browser back guard in `src/daytxt_web/shell.rs` with a `micro_shell` history context. Route browser events through the same location dispatcher as entry presses; maintain native controls.
- [x] Run shell tests and wasm clippy.

### Task 3: Trusted projection and tools

- [x] Test catalog binding against competing and withdrawn registrations, plus profile selection and reopen over a local store.
- [x] In `src/daytxt_core`, bind explicit no-input tools, offer profile setup and checked edits to the shell, store only local selection. In `src/micro_shell/view.rs` present the same ordered entries in Home and Sidebar with recovery access to installed panels.
- [x] Use `src/daytxt_web/shell.rs` and `src/daytxt_native/lib.rs` node compositions. Verify focused shell and composition tests.

### Task 4: End-to-end example

- [x] Exercise the Themes saved view, save the current sheet as a named theme, inspect rather than apply on open, and use the shell's validated apply path on demand. Test reload, history and absence of implicit styling; document evidence and limits.
