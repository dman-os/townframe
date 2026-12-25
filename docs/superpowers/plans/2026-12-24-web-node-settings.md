# Web Node Settings Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give Claytxt a compatible browser build input and live, read-only Node settings section.

**Architecture:** Carry the node stack onto `8f1643be0` in an isolated handoff series. Pass a build-time ticket to the existing worker, and use the trusted operator port in a locked local Settings contribution. Leave the router, guests and deployment to the other lanes.

**Tech Stack:** Rust, Dioxus, Clay, wasm-bindgen, Deno, Playwright.

**Spec:** [Web node settings and default mother](../specs/2026-12-24-web-node-settings-design.md)

## Global Constraints

- Preserve `stack/node-214-mother-load`, all four unrelated working-tree entries and `intxt-relay.service`. No final merge or deploy.
- Run heavy builds serially on mothership-alpha inside `env -u CARGO_TARGET_DIR nix develop`. No live mother in default tests.
- Use the existing Settings place, theme kit and operator port; no guest access, raw tickets, tokens, notes, unrelated realms or raw RPC errors in the inspector. No delivery claim.

## Review Focus

1. A drawer session is not a connection to the mother node principal.
2. The first status read must not create private configuration.
3. A browser URL cannot select a host, and an omitted ticket leaves network policy unchanged.
4. A failed read must invalidate old connected state; closed views must stop refreshing.
5. A second reader receiving an edit while the owner is still online does not prove hosting.

---

### Task 1: Carry node behavior without a read side effect

**Files:** `src/big_node_core/{peers.rs,public-api.txt}`, `src/day_node/lib.rs`, `src/big_hive/e2e/two_hives/interest.rs`, `src/big_cabinet/keyline_drawers/anchoring/store/{configuration,document}.rs`, `src/big_node/e2e/peers.rs`.

**Interfaces:** `PeersConfig::default_mother`, `GetNodeInfo`, `ListAnchorships` as at `b680c9072`; `DialTarget::Node` and `day_node::PeerSettings` as at `8f1643be0`.

- [ ] Prepare a Claytxt-based patch series using the delta `ec33798be..b680c9072`; retain both interest tests, deduplicate dial targets by session key and adapt CLI configuration in `day_node`.
- [ ] Test `assert!(store.records().await.unwrap().is_empty())` followed by a missing configuration locator check on a fresh store. Verify the failure before splitting locator lookup from creation; only found on write, and keep cold-start reads of existing agreements.
- [ ] Cover self/disabled/host configurations and one durable request after restart. Run `cargo nextest run -p big_node e2e::peers` and affected store tests. Regenerate changed public API snapshots, run native clippy, commit.

### Task 2: Static site input

**Files:** `x/daytxt-site.ts`, `x/daytxt-web.ts`, `x/daytxt-csp.ts`, `src/daytxt_web/e2e/node.spec.ts`.

**Interfaces:** `DAYTXT_DEFAULT_MOTHER_TICKET` → `--default-mother-ticket` → fourth argument to `boot`; `RELAY_URL` for development, `DAYTXT_RELAY_HOST` for release serving.

- [ ] Assert `expect(worker).not.toContain('searchParams.get("mother")')` and exercise the actual browser with a URL override and no configured ticket. Verify an opted-in test build fails to connect before wiring.
- [ ] Serialize the optional value as a JS literal in the generated worker. Match HTTP/WS or HTTPS/WSS to the configured relay only. No extra HTTP discovery or wildcard CSP.
- [ ] Run `deno check x/daytxt-site.ts x/daytxt-web.ts` and test builds with and without the fixture ticket; commit.

### Task 3: Trusted Node section

**Files:** `src/daytxt_web/{main.rs,shell.rs,node.rs,Cargo.toml,guardrails.toml,e2e/node.spec.ts}` and affected locks.

**Interfaces:** `node::micro(operator: Operator) -> InstalledMicro` registered alongside `access::micro`; typed operator reads projected into display data only.

- [ ] In Playwright assert `await expect(page.getByRole('button', {name:'Open Node settings'})).toBeVisible()` and test empty/connected cases before adding the section.
- [ ] Register a locked Settings section. Read device/network, mother, scoped sessions and requester agreements for visible non-default drawers. Match node sessions separately. Render loading, missing, unavailable and disconnected states. Serialize refreshes in a mount-scoped task using the host timer.
- [ ] Separate effective mother nodes from human members, show encrypted-only access, and add owner-only agreement details to This drawer and matching member detail. Check exact drawer and proxy matching, expiry, unknown states, absence, and reader privacy.
- [ ] Test that drawer-only connections don't imply mother connectivity, hidden rows and tickets stay absent, failed reads clear stale facts and unmount cancels updates. Check phone layout and theme inheritance. Run the isolated wasm clippy commands from `cargo x guardrails check-matrix --dry-run`, then commit.

### Task 4: Proof and handoff

**Files:** `src/daytxt_web/e2e/{people,node}.spec.ts`, `src/daytxt_web/README.md`.

**Interfaces:** `cipher_host_fixture <relay_url>` returns a public ticket and answers `holds <doc_id>`; reuse People & Sharing via independent browser contexts, trace off.

- [ ] With a controlled test mother verify live status changes and `expect(held).toBe('yes')` for a new document written while the admitted reader is offline. Close the owner before reconnecting the reader; assert the new text appears. Stop the fixture and verify the inspector reports disconnection.
- [ ] Run `pnpm exec playwright test e2e/node.spec.ts e2e/people.spec.ts --workers=1` from `src/daytxt_web` against the prepared test site. Record actual evidence separately from a live beta check.
- [ ] Run guardrails lint/API/doctor, report diagnostics against Claytxt's baseline, document the build flag and relay/CSP pair, commit and hand Claytxt the exact patch range.
