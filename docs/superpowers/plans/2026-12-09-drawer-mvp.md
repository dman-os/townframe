# Drawer MVP Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make sandboxed `micro_lab` create, join, share, synchronize, reload, and revoke real Keyline drawers on the nodules browser/node architecture.

**Architecture:** Focused node commits sit directly on `3e1e0e153`; claytxt prep is ported above them. An unstable cartridge-wide steward grant unlocks all current and future drawers, while realm-aware persistent dialing restores owner-centred peer sessions after reload. Operator and guest traffic use separate browser ports.

**Tech Stack:** Rust, Keyhive/Keyline, Iroh, Wasm components, `wcmp_wasi`, `big_node_web`, Dioxus, Playwright, Nix.

**Spec:** `docs/superpowers/specs/2026-12-09-drawer-mvp-design.md`

## Global Constraints

- Standard git only inside Agent Duel; never `jj`.
- Preserve published PR tips and do not push without operator direction.
- Use the short `TMPDIR=/tmp/opencode-1000` before `nix develop` / `nix build` so mbx's socket stays below `SUN_LEN`; keep worktrees and logs under the session directory.
- Work on the laptop only; no Backblaze B2 and no `mothership-alpha` builds.
- Run narrow tests during development; never add `skip` to tests.
- Keep guest authority on permbinds, grants, live handles, and `dispatch.local`; no operator-side guest bridge.
- Keep the steward permission and current persistent-dial design explicitly unstable in the ledger.

## Review Focus

- A grant without a declared permbind use, or a use without a grant, must not confer steward power (Tasks 3 and 7).
- Two local individuals dialing the same remote must not overwrite each other's redial state (Task 4).
- Revocation must stop new edits from reaching the removed peer while an authorized online peer remains a positive control (Tasks 5 and 10).
- Guest-supplied authorization headers or a missing capability must never fall back to operator/root authority (Tasks 2 and 8).
- Reload must restore drawer-content sessions, not merely the standing-free node identity session (Tasks 4, 5, and 10).

---

### Task 1: Finish the prep commits

**Files:**
- Modify: pending manifestV2 files under `src/clay_mdk`, `src/big_cartridges_core`, manifest snapshots, `src/clay_node/e2e`, and `src/micro_lab_manifest`
- Modify: `src/clay_rt_wasmtime/{Cargo.toml,lib.rs,stdio.rs,tests.rs}`

**Interfaces:**
- Produces: clean commits on `stack/claytxt-115-drawer-prep`, ready to cherry-pick.

- [ ] Run the focused manifestV2 and stdio nextest targets and inspect the independent diff review.
- [ ] Fix any concrete review or test failure with a failing regression test first.
- [ ] Commit manifestV2 separately from bounded stdio capture; leave the prep branch otherwise unchanged.

### Task 2: Browser invites and guest-origin port

**Files:**
- Modify: `src/big_cabinet/keyline_drawers/invites.rs`
- Modify: `src/big_node_web/{node.rs,page.rs}`, `src/big_node_web/e2e/node.spec.ts`

**Interfaces:**
- Produces: browser-safe `openInvite` / `submitInviteBid`; a guest `MessagePort` using `Origin::Remote` and `Anonymous::Refused` beside the operator port.

- [ ] Add an ADR 077 browser scenario driven by pure XRPC and watch it fail at the `tokio` timer before replacing it with `n0_future::time::timeout`.
- [ ] Add a failing port-origin test proving anonymous guest traffic is refused and authenticated workload traffic is `Origin::Remote`; implement the second port.
- [ ] Run the narrow browser spec and targeted `big_cabinet` / `big_node_web` clippy; commit each concern separately.

### Task 3: Unstable drawer-steward authority

**Files:**
- Modify: `src/big_cartridges_core/{config.rs,manifest.rs}`, related protocol requests/tests
- Modify: `src/big_nodule_core/{config.rs,inventory.rs}`, `src/micros_nodule/lib.rs`
- Modify: `src/big_cabinet_core/{doc.rs,drawer/service.rs}`, `src/big_cabinet/keyline_drawers/host_service.rs`
- Modify: `docs/scratch/nodule-runtime-ledger.md`, `docs/scratch/dayframe-shell-ledger.md`

**Interfaces:**
- Produces: `#unstableDrawerSteward`, its explicit grant key, and wildcard drawer/document scopes honored by the drawer and docs services.

- [ ] Add failing tests for grant-without-use, use-without-grant, granted wildcard lowering, wildcard `ListDrawers`/Admin/create, and wildcard document reach.
- [ ] Implement the permbind, grant, lowering, service checks, and micros handle delivery without changing existing per-drawer roles.
- [ ] Record the unstable permission and deferred role/bid questions in the ledger.
- [ ] Run targeted nextest and clippy for touched crates; commit.

### Task 4: General realm-aware dial targets

**Files:**
- Modify: `src/big_node_core/peers.rs` and directly necessary call sites/tests

**Interfaces:**
- Produces: `PeersConfig.dial` entries for both node tickets and `(local individual, remote EndpointAddr, remote ContactCard)`; redial keyed by `(ours, peer)`.

- [ ] Add a failing focused test with two local individuals dialing one remote and a disconnect that must redial the correct realm target.
- [ ] Generalize dial-target types and route both variants through boot dialing and backoff while preserving node-ticket bootstrap.
- [ ] Run focused `big_node_core` nextest and clippy; commit without persistence or invite changes.

### Task 5: Durable invite/realm dial recording

**Files:**
- Modify: `src/big_node_core` boot/invite networking and node-local storage
- Modify: `src/big_cabinet/keyline_drawers/invites` only where the successful-dial boundary requires it
- Modify: browser restart/reload e2e coverage

**Interfaces:**
- Consumes: Task 4 realm dial targets.
- Produces: durable successful invite/admission targets loaded at boot and removed when membership is revoked.

- [ ] Add failing restart tests showing a realm target is redialed after reboot and a removed member's target is forgotten.
- [ ] Persist successful invite/admission targets at the network boundary, merge them with configured targets at boot, and delete revoked targets.
- [ ] Run the narrow restart test and targeted clippy; update the ledger and commit.

### Task 6: Port claytxt onto the node base

**Files:**
- Modify: the 74-file rebase intersection plus `Cargo.toml`, all three lockfiles, `src/nix/packages.nix`, `day_node`, `clay_node`, and `clay_rt_wcmp`

**Interfaces:**
- Consumes: Tasks 1–5.
- Produces: the existing claytxt prep stack compiling against Keyline drawers and the split node/runtime crates.

- [ ] Cherry-pick `9f05714ab..stack/claytxt-115-drawer-prep` onto the integrated node commits, preserving `stack/claytxt-115-drawer-prep` unchanged.
- [ ] Port `day_node` to `secret_utils_rs`, `big_hive::Config`, `big_node_core::peers`, and `core_component`; port `clay_node` to Keyline `drawer::service` and mandatory `WriteDatums.drawer`.
- [ ] Unify `wasm-bindgen = "=0.2.128"`, update Nix git output hashes, and synchronize all three lockfiles.
- [ ] Run focused `day_node` / `clay_node` tests and clippy, then the affected guardrails checks; commit port layers by concern.

### Task 7: Live guest authority and browser egress

**Files:**
- Modify: `src/clay_node/egress.rs`, `src/clay_rt_wasmtime/egress.rs`
- Modify: `src/clay_rt_wcmp/{documents.rs,lib.rs}`, `src/daytxt_web`

**Interfaces:**
- Consumes: Tasks 2 and 3.
- Produces: `MicroEgress` with live drawers/docs injection and a real authority host; WASI HTTP restricted to `dispatch.local` over the guest port.

- [ ] Add failing tests for every drawers/docs request receiving the current scoped capability, missing live handles producing `MissingAuthority`, and a guest `authorization` header being stripped.
- [ ] Replace `big_nodule::egress` with portable `big_nodule_exec::egress`, implement `AuthorityHost::drawer_created`, and inject live handles without exposing them to the guest.
- [ ] Replace local WCMP WASI stubs with `wcmp_wasi`, remove the no-egress assertion, and connect the guest-origin port.
- [ ] Run native and browser-focused egress tests and clippy; commit.

### Task 8: Lab drawer management UI

**Files:**
- Modify: `src/micro_lab/drawers.rs`, its manifest/permbinds and WIT-facing guest API usage
- Modify: `src/daytxt_web` only for composition and operator consent, never guest calls

**Interfaces:**
- Consumes: Task 7 live handles and ADR 077 XRPC methods.
- Produces: create/join/issue/admit/list/revoke and shared-note UI in the existing Lab micro.

- [ ] Read the claytxt design-language and signal-idiom skills before UI edits.
- [ ] Add failing guest tests for declared steward/method uses and truthful missing-authority, denied, empty, and non-synced states.
- [ ] Implement the smallest drawer workflow, keeping raw handles and operator authority out of the guest.
- [ ] Run `micro_lab` guest tests and native composition checks; commit.

### Task 9: Per-drawer consent regression

**Files:**
- Modify: focused existing claytxt authority/e2e tests and the smallest UI needed to select per-drawer versus steward consent

**Interfaces:**
- Produces: evidence that ordinary `#drawers` consent still reaches only one selected drawer and withdrawal removes it.

- [ ] Add a failing two-drawer test with only one granted drawer and assert the other is neither listed nor readable.
- [ ] Preserve that behavior after steward support, then withdraw the grant and assert `MissingAuthority` / denial rather than an empty successful drawer.
- [ ] Run the focused test and record the separate consent states in the ledger; commit.

### Task 10: Three-origin acceptance and measurements

**Files:**
- Modify: `src/daytxt_web/e2e` drawer specs and `src/daytxt_web/gui/bench/README.md`
- Modify: drawer MVP ledger results

**Interfaces:**
- Produces: repeatable owner / revoked-peer / online-control acceptance and laptop measurements.

- [ ] Drive the guest UI through create → invite → bid/admit → note edit → reload → revoke → new edit using isolated browser storage and distinct node identities.
- [ ] Assert the revoked peer misses the post-revocation edit while the online control receives it; keep same-origin leader-lock behavior in a separate test.
- [ ] Record edit-to-visible latency, bytes for a small edit and burst, idle CPU/memory, and the actual waiting/denied UI states.
- [ ] Run the drawer Playwright spec and existing focused web regressions; document exact commands and results.

### Task 11: Final review

**Files:**
- Review: the complete diff from `3e1e0e153` to the stack tip

- [ ] Inspect every agent commit and rerun its narrow test independently.
- [ ] Run affected guardrails checks and source formatting; ensure no published PR branch moved.
- [ ] Request an independent code review of the integrated stack, address findings with regression tests, and report any remaining failures by name.
