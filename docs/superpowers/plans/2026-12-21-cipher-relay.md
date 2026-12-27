# Cipher relay enrollment, sponsorship and scheduling implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

Owner: nodules / node runtime
Scope: Chunk 2, direct enrollment of one review drawer
Updated: 2026-12-21
Status: Proposed implementation sequence; no hosting or delivery claim

**Goal:** Alice sponsors R, an optional ciphertext host. Already-admitted Bob can retrieve an edit and its encrypted attachment from R after Alice leaves and R restarts. R never initiates a peer relationship.

**Architecture:** Keep sponsorship in private, durable local records. Use an authenticated administrative session for the two service calls and a different, drawer-specific pair for sync. The Dialer plans pulls on eligible inbound sessions; Hive and blob admission enforce the plan. An independently rooted service document supplies a route, not authority.

**Tech stack:** Rust, SQLite generated queries, Keyline, Hive, service protocol XRPC over Iroh, BigSync and inventory mirrors.

**Spec:** [ADR 087](../../adrs/2026-12-21-anchor-enrollment-and-sponsorship.md), [ADR 083 §3](../../adrs/2026-12-20-dialer-demand-contacts-and-scheduling-policy.md), [ADR 080 §2](../../adrs/2026-12-15-voluntary-anchors-and-drawer-reachability.md), [ADR 086 §1](../../adrs/2026-12-21-participant-identity-and-drawer-association.md).

## Global constraints

- Hosting RPCs are off by default, independent of volunteering to serve. Configure finite allowances at the host; no implicit public spend, account service or hard-coded provider. Supply expiry, reservation lifetime, retained byte/object limits and concurrent work limits explicitly in fixtures and configuration. Do not invent public retention terms.
- Only an owner grants Read **in Relays**, yielding Relay on drawer content and Read on Meta. No ManagerMeta, human profile placeholder, general metadata write or new invitation RPC. Keep ordinary direct sharing intact.
- One drawer, its required history, and its exact public main inventory of encrypted pins, no recursive selection. Unsupported dependencies are explicit. Public inventories can contain arbitrary bytes; the review writer must encrypt before pinning. Preserve [ADR 026's hash-fetch boundary](../../adrs/2026-10-31-drawer-native-blobs.md); don't claim the stock blob provider authenticates a hash GET.
- An inbound relationship permits service requests back to that peer on its live authenticated pair. No callback, configured redial or independent retry to establish a relationship from R. The transfer transport can use a separate stream/connection, as part-store XRPC and iroh-blobs do today.
- Activation means agreement and recoverable work, **not** holdings. Exact placement evidence/UI (ADR 084), public rollout, first admission without overlap and account-wide sponsorship are separate.

## Review focus

1. Automatic replication races the first policy update: no content during reservation, even on a warm path.
2. A crash or duplicate call during activation cannot mint another realm, service document or charge.
3. A different principal at the same endpoint cannot claim the sponsor's agreement or borrow a transfer route.
4. Exhaustion or withdrawal while connected cannot silently advance coverage, release another sponsor's retention, or spin on retries.
5. A member with only an inaccessible service-document ID cannot bootstrap. Verify the first introduction before taking the writer offline.

## Task 1: Close the automatic pull path before offering hosting

**Files:** `src/big_hive/facade/{content,net}.rs`, `src/big_hive/sync/{backend,policy}.rs`, `src/big_node_core/{realm_serving,peers}.rs`, `src/big_hive/e2e/`.

- [ ] Red: add `controlled_realm_starts_with_no_content_routes`. Grant standing and establish the pair; verify Keyhive updates and the allowed descriptor can arrive but a pre-existing note does not. Inspect installed routes at an acknowledged transition rather than sleeping. Contrast an ordinary realm.
- [ ] Add a restricted serving mode before registering a hosted device, including at boot. `Content` currently starts every driver with `content.ours`, then restores extra parts and object routes. For controlled realms start with no automatic part, allow only bounded bootstrap metadata from the named introducer, and replace authorized object routes by `(local, remote, session generation)`. Apply the same restriction to later route updates, promotion and reattachment. Keep Keyhive sync separate.
- [ ] In `peers.rs` feed a versioned pair snapshot to the planner from `Actor::slots`, including direction and session incarnation. Update on connect, replacement, end and unserve. Do not infer pair loss from aggregate `PeersEvent::Disconnected`. A stale end cannot close a replacement. At the serving and transfer boundaries intersect policy with current Keyline, never broaden it.
- [ ] Green: `cargo nextest run -p big_hive --lib controlled_realm` and `cargo nextest run -p big_node --lib e2e::relay e2e::peers`. Commit the opt-in mode separately from enabling it.

## Task 2: Durable intent, reservation and sponsorship

**Files:** `src/big_cabinet_core/anchoring.rs`, `src/big_cabinet/keyline_drawers/anchoring/{store,tests}.rs`, `src/big_cabinet/keyline_drawers/listing/sqlite/{migrations/011_anchoring.sql,queries,gen.rs}`, `src/big_cabinet/guardrails.toml`.

- [ ] Red: `retry_and_capacity_survive_reopen` races two requests for the last allowance slot, retries after lost replies and expiry, changes terms under a reused ID, and reopens storage after each transition. Assert one winner, one charge, stable IDs and terminal outcomes. Test independent sponsors sharing a drawer without sharing administration.
- [ ] Persist requester intent before any network effect: host principal and contact, private allowance reference, request ID, drawer reference, introducing realm device and exact terms. Host keys requests by authorized allowance and request ID; store canonical terms, opaque enrollment ID, reservation deadline, version, state, and a reference to a unique hosted realm per drawer. Never adopt an existing human realm. Index by realm and expiry. Do capacity checks and reservation in one write transaction before minting keys.
- [ ] Implement `reserve`, `activate`, `withdraw` and `expire` transitions with injected time and expected version. `reserved → preparing → active` is recoverable; commit active charge and obligation together, never charge a retry. Retain ended outcomes through the retry window. End only this reason, unpublish after the last applicable reason, never auto-revoke a grant or claim erasure. Provide host-local allowance, withdrawal and budget controls; no third remote method.
- [ ] Green: `cargo x sql gen src/big_cabinet/keyline_drawers/listing`, `cargo x sql check src/big_cabinet/keyline_drawers/listing`, `cargo nextest run -p big_cabinet --lib anchoring`. Record the new migration's BLAKE3 identity. Commit the store and recovery tests.

## Task 3: Verify the offered realm and found the service document

**Files:** `src/big_cabinet/keyline_drawers/{anchoring,host,realm,found,members}.rs`, `src/big_cabinet/keyline_drawers/anchoring/identity.rs`, `src/big_cabinet_core/anchoring.rs`, `src/big_cabinet/schema.rs`.

- [ ] Red: `activation_requires_exact_grant_and_service_identity` exercises wrong drawer, substituted device, non-owner grant, MemberRead instead of Relay, unrelated direct Read and interrupted founding. Verify an owner can read but cannot edit R's document and R cannot edit the descriptor or read manager custody.
- [ ] Share the proxy founding, card and group proof machinery with Cabinet admission. Do not call `prepare_admission` unchanged: it installs a realm and starts following before grant verification. Persist an offered realm separately, restrict bootstrap to the introducing device, recover the same offer after restart. Verify the drawer descriptor, actual proxy/device binding, Relays seat, effective content ceiling and Meta audience before binding. Block on conflicting standing and recheck on change.
- [ ] On a grant move or recovery, without waiting for completion RPC, found a service-only document with proxy Edit and Meta Read. Its datum binds drawer, group, device card, routes, offered service and validity, never sponsor or allowance. Persist the stable founding identity with the founding effect using Hive's transactional plan or recover it from a uniquely keyed local founding record. Update routes in place. Only after the populated document is recoverable may the store activate.
- [ ] Green: `cargo nextest run -p big_cabinet_core --lib anchoring` and `cargo nextest run -p big_cabinet --lib anchoring keyline_drawers::invites`. Commit identity and activation tests.

## Task 4: Two authenticated methods and requester recovery

**Files:** `src/big_cabinet_core/anchoring.rs`, `src/big_hive_iroh/{lib,route}.rs`, `src/big_node_core/{anchoring,lib,peers}.rs`, `src/big_node/e2e/anchoring.rs`.

- [ ] Red: `only_the_authorized_administrative_pair_can_enroll` checks hosting disabled, forged headers, stale session, another local identity at the same endpoint, unauthorized completion and revoked allowance. Pending before the grant; withhold the completion call, observe autonomous activation, then retry after reconnect and check identical agreement/document.
- [ ] Declare a dedicated service protocol: `requestAnchoring(RequestAnchoring) → Reservation` and `completeAnchoring(CompleteAnchoring) → Outcome` (pending, active with agreement and service reference, blocked, expired or withdrawn). Register only on the configured administrative principal's existing XRPC router behind `route::dispatch`; use verified `TransportContext::IrohSession`, never a caller field, to check allowance on both calls. Limit input sizes before proof import.
- [ ] Resume the private intent by phase: request the offer, validate terms and proof, welcome the proxy, require owner authority for `add_relay`, persist the contact and submit drawer demand to the Dialer, then query completion. Inspect existing grants before retrying; never reinstate a revoked grant. Report outstanding grants separately from host refusal. Join owned tasks before peers and storage shut down.
- [ ] Green: `cargo nextest run -p big_hive_iroh --lib route` and `cargo nextest run -p big_node --lib e2e::anchoring`. Commit protocol, clients and host wiring together.

## Task 5: Inbound scheduling and bounded acquisition

**Files:** `src/big_cabinet/keyline_drawers/dialer/hosting.rs`, `src/big_cabinet/keyline_drawers/{dialer,follow}.rs`, `src/big_node_core/{anchoring,blob_boot}.rs`, `src/big_blobs/admission/{runtime,coordinator}.rs`, `src/big_blobs/sync.rs`, `src/big_hive/sync/backend.rs`.

- [ ] Red: `inbound_plan_matches_recomputation` compares plan deltas to a naive set intersection after generated arrival/activation orders, selection changes, standing loss, time advance, budget suspension/restoration, two sponsors, and delayed disconnect. Assert no dial output, no idle deadline for blocked work and no effects for an unchanged snapshot.
- [ ] Feed the existing Dialer commitment, pair, scope, standing and capacity changes. Index by affected local realm. Emit only pair-scoped acquire/release deltas, never an anchor-side `DialAttempt`. Keep acceptance durable when a source disappears. Reconcile existing contents immediately, including when activation is last. A source need not sponsor. Withdraw stale permits before admitting new work.
- [ ] Gate Hive object routes and exact inventory routes, not recursive `select_drawer`. `blob_boot::RouteActor` currently replaces the local identity per remote peer; preserve the authorized pair per route without racing two writers on a shared cursor. Recheck at acquisition, not only when discovery runs. Reserve bounded object, byte and in-flight capacity before transfer, enforce actual received sizes at ingestion, release unused reservations on cancellation and fence late results. If size cannot be bounded, refuse the selection; don't treat an estimate as a hard limit. Suspend blocked routes without settling missing work or retrying the peer to cure quota.
- [ ] Green: `cargo nextest run -p big_cabinet --lib keyline_drawers::dialer`, `cargo nextest run -p big_blobs --lib admission` and the controlled-realm tests. Commit policy and its enforcement together.

## Task 6: Member discovery and disjoint-time proof

**Files:** `src/big_cabinet_core/drawer/node.rs`, `src/big_cabinet/keyline_drawers/{descriptor_doc,follow,dialer}.rs`, `src/big_node/e2e/{anchoring,mod}.rs`, `docs/scratch/nodule-runtime-ledger.md`.

- [ ] Red: `reader_recovers_unseen_note_and_pin_after_host_restart`. Record the reader's original heads and absence of the new blob. No `Cluster::reconnect`, manual relay admission or test dial after introduction. Also test the last route disappearing, replacement address under one principal and a foreign service document.
- [ ] Keep endorsement explicit: the owner records the expected principal/document binding, not the address, in the descriptor. While a direct path exists Bob obtains the endorsed document and usable first route. Verify editor root, audience, device and current standing before using it. Rebuild drawer demands from validated contacts on restart. Expired or withdrawn routes stop; no contact waits for introduction, a valid unreachable contact backs off. Preserve independent private contacts and direct sharing.
- [ ] Green: stop Bob, write a unique edit with an encrypted pin, delay bytes and verify absence, then inspect R's actual durable ciphertext history and bytes. Stop Alice, restart R on disk, then reopen Bob and verify retrieval and decryption. Reverse the writers. Assert R's plaintext/ManagerMeta denial, Bob's isolation from an unrelated drawer and no outbound relationship from R. This test observes storage directly, not an invented progress RPC.
- [ ] Run `cargo nextest run -p big_node --lib e2e::anchoring e2e::invites e2e::relay`, targeted Clippy on changed crates, portable build contracts, SQL checks, `cargo x guardrails lint`, `cargo x guardrails api --all --check` and `cargo x guardrails doctor` in the foreground via `nix develop`. Review API diffs before accepting them. Record observed evidence and remaining limitations, then commit.
