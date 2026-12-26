# Datum-backed navigation implementation plan

**Status (2026-12-24):** kept as a record. The profile and its adapter in `daytxt_core` were built, tried and withdrawn. Home and the sidebar list the installed panels. The address formats in `daytxt_views` stayed and the shell uses them; the profile, table, navigation, entry and view records are still registered but nothing reads them. See [ADR 092](../../adrs/2026-12-24-places-openings-and-shells.md) §4.

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A caller can save a personal navigation arrangement in Cabinet, read it back without the original panel catalog, and address its targets independently of labels.

**Architecture:** Portable Lexicons in `daytxt_views` and a trusted node adapter in `daytxt_core::browser`. Panels remain the rendering protocol. No guest or URL can nominate the user's profile.

**Tech Stack:** Rust, Cabinet Lexicons and XRPC, nextest.

**Spec:** [ADR 092](../../adrs/2026-12-24-places-openings-and-shells.md), revising the proposed vocabulary: location, view, tool, entry, table, tab, visit.

## Global constraints

- Use native Cabinet ids, `DatumPin` and open Lexicons; never store handles, row keys, credentials, invitation material or local tab state. No guest activation during resolution.
- Real node, explicit drawer, checked writes. No changes to the contract of `shell.panels`, host history or runtime config. No claim of twin sync or UI wiring in this slice.
- Work in the existing Git worktree. No push, no full suite or release work. Use `nix develop --command env TMPDIR=/tmp/opencode-1000 cargo ...`.

## Review focus

- An unknown target survives a round trip but cannot acquire a route.
- Pinned heads and drawer pairs survive a route round trip; `self` must not escape the defining document.
- Two entries may name the same location without conflating their labels or position.
- An unavailable implementation does not remove a shortcut or grant access.
- A stale profile edit cannot overwrite a newer arrangement or write via another drawer.

---

### Task 1: Portable targets and canonical fragments

**Files:** `src/daytxt_views/location.rs`, `src/daytxt_views/tests/location.rs`, `src/daytxt_views/lib.rs`, `src/daytxt_views/tests.rs` (module declarations, UNIVERSE and exact ID test). No unrelated changes. No dependency additions.

**Interface:** `daytxt_views::location::Location` open union: `Drawer(DrawerLocation { through: query::FixedDrawer })`, `Document(DocumentLocation { document: DocId, through: Option<FixedDrawer> })`, `Datum(DatumLocation { subject: DatumPin, through: Option<FixedDrawer> })`, `View(ViewLocation { definition: DatumPin, through: Option<FixedDrawer> })`, `Tool(ToolLocation { contract: String })`, `Unknown`. Payloads public with `extra: Extra`, camelCase, default authority `org.example.daytxt`. View definition must address `org.example.daytxt.view` with no fragment. Tool is a no-subject panel entry contract (valid NSID, no provider ID). `Location::fragment(&self) -> Result<String, ...>` and `Location::from_fragment(&str) -> Result<Self, ...>`.

- [x] Write negative and positive tests using the crate codec_round_trip helper, including unknowns, slash in slot, pinned heads, explicit vs direct, wrong view tag, malformed paths, noncanonical escape, `self` and unsupported members. Run `cargo nextest run -p daytxt_views --all-features location` red.
- [x] Implement open records and canonical `#/drawer/<id>/<descriptor>`, `#/doc/<id>`, `#/datum/<escaped dtxt:datum:…>`, `#/view/<escaped dtxt:datum:…>`, `#/tool/<contract>`. Optional suffix `/via/<id>/<descriptor>` only for doc/datum/view. Encode nested references as one path segment (only ASCII unreserved literal, uppercase percent escapes); use existing Cabinet Location/DatumPin for heads. Don't silently drop unsupported extra fields on encoding. No relative or arbitrary URLs. No handwritten base encodings.
- [x] Rerun tests and `cargo clippy --all-targets --all-features -p daytxt_views`. Manager handles API snapshots, integration and commit.

### Task 2: Arrangement and view records

**Files:** `src/daytxt_views/{navigation.rs,lib.rs,tests.rs,tests/navigation.rs}`.

- [x] Pin exact declaration inventory and codec fixtures for profile, table, navigation, entry, view. Run `cargo nextest run -p daytxt_views --all-features navigation` red.
- [x] Implement a profile graph stored at distinct keys in one document. Resolve only correctly typed, current `self` links in the arrangement, in order. Refuse duplicate identities, dangling links and unknown required semantics without destroying unknown entries. Distinguish a view referencing a presentation from a tool contract.
- [x] Rerun tests, focused clippy and update API snapshot if tracked.

### Task 3: Real node read and checked edit

**Files:** `src/daytxt_core/browser/{profile.rs,profile/tests.rs,tests.rs}`, `src/daytxt_core/browser.rs`. Share the drawer validation in `session.rs` and the document error mapping in `document.rs`.

- [x] Add real-node tests for creation, loading via a fresh session, duplicate targets, edit/reorder/remove, wrong drawer and stale writes. Run `cargo nextest run -p daytxt_core browser::profile` red.
- [x] Implement a host-only profile adapter for explicit selection, scoped `CreateDoc`, nonoptimistic `ReadDatums` and `IfDocUnchanged` edits. Return the receipt; reject malformed graphs and partial reads. No implicit create on miss.
- [x] Rerun targeted tests and clippy. Update the ledger with evidence and remaining UI, catalog and history boundaries; check patch and commit locally.
