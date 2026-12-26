# Native intxt index implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Create one real intxt and rediscover its title, description and ordered body from a new native client without a PR, a cached index ID or a product field on the drawer descriptor.

**Architecture:** Restore the small content vocabulary from `e72467dd`, not the old drawer protocol. Use Cabinet's typed collection operations, as in `src/micro_lab/drawers.rs` on `54436865`, from an authorized native caller. Exercise a real node through `big_ndk_testing::TestNode::caller`; neither the constructor nor the reader gets a Keyline dependency.

**Tech Stack:** Rust, Cabinet XRPC, `big_ndk_testing`, nextest; `nix develop` with managed Cargo targets.

**Spec:** [intxt MVP ledger, first handoff](../../scratch/intxt-mvp-ledger.md#first-handoff-create--discover--reopen)

## Global constraints

- Base: `54436865d86281381046d347742038aca56b6f61` for integration. Keep other lanes' work out of the intxt diff. Use only `mothership-alpha` for remote work.
- `DrawerRef.drawer` names the root. Neither its descriptor nor the index document is the root's identity. No intxt datums in relay-readable metadata. No special cases in the host.
- No retries of an indeterminate allocation, fabricated authority, global drawer steward for a reader, or title-based deduplication. Do not promise a recoverable create without evidence at the allocation boundary.
- Use the production schema admission path. No schema bypass, compatibility shim, skipped test or broad user data scan. No public URL design, CLI, capture or UI in this slice.

## Review focus

1. A normal drawer or shared lookalike must not become an intxt.
2. A second owned candidate must not silently win by sort order.
3. A pending, rejected or incomplete index must not render as a valid empty body.
4. A lost create response must not cause a duplicate root or owned document.
5. Identical titles under different request keys must create distinct intxts.

---

### Task 1: A private, typed index and a fresh reader

**Files:** `Cargo.toml`, `Cargo.lock`, `src/intxt_core/{Cargo.toml,guardrails.toml,lib.rs,generic.rs,client.rs,tests.rs}`. Recover only the corresponding vocabulary and declarations from `e72467dd`; generate the crate's API snapshot under the current policy.

**Interface:** `Index { title: Title, body: Body }` is the decoded content, not November's pointer. The stored marker is `org.example.intxt/main`; `org.example.intxt.title/main` and `org.example.intxt.body/main` retain the existing Markdown and ordered `DatumReference` list shapes. Use `Caller<H: HttpTransport>::open(&self, root: &DrawerView) -> Result<Option<(DocId, Index)>, IntxtError>`; `None` means no observed intxt marker, not absence of permission or an empty index.

- [ ] Port the datum declarations and add tests in `tests.rs`. `index_roundtrip` asserts the admitted schema encodes and decodes `"Port the sync"`, `Some("Notes *in markdown*")`, an empty order and an order with two references in original order. `incomplete_index` asserts a present marker with missing, pending or rejected title/body fails distinctly from `Ok(None)`.
- [ ] Run `cargo nextest run -p intxt_core` to establish the failing contract before implementing the decoder. Validate declarations with the current `big_cabinet_core` admission/codec tests, not JSON serialization alone.
- [ ] Add `candidate_selection` tests: child/shared, delisted and lapsed rows do not qualify; two current owned marked docs yield an ambiguity error in either order. A late second page and a later removal must affect the result.
- [ ] Implement the reader. Use `PollDatums` for the exact marker key scoped to this drawer, non-transitively, `after=0`, `hold_ms=0` through `caught_up`; fold `Present`, `Removed` and `Leave`. Intersect with Cabinet's visible owned documents, then read marker/title/body together via `ReadDatums` at `At::Current`. Validate accepted versions. Do not inspect graph signatures or pick a winner among ambiguous candidates. A missing known index is unresolved to its caller.
- [ ] Verify `cargo nextest run -p intxt_core` and `cargo clippy --all-targets --all-features -p intxt_core`; commit the reader and its tests as one concern.

### Task 2: Native round trip through Cabinet

**Files:** `src/intxt_core/{client.rs,cartridge.rs,Cargo.toml}`, `src/intxt_nodule/{Cargo.toml,guardrails.toml,lib.rs,e2e.rs}`, workspace manifests and generated snapshots. Use the current registry fixture conventions in `src/big_ndk_testing/smoke.rs`.

**Interface:** A native creation request takes `Title` and a node-local `CommandId`; its result names the `DrawerRef` and owned `DocId`. An independent caller only needs the returned drawer identity, not the owned doc ID. The creation and read paths consume the same declarations.

- [ ] Port `create_intxt_writes_the_index_document_and_points_at_it` from `e72467dd:src/intxt_nodule/e2e.rs` as `native_index_roundtrip`. Assert an owned, visible index, no product keys on the descriptor, and exact content after a new `node.caller()` lists drawers and opens the root. Include an unrelated drawer and a shared marker as negative controls. Run `cargo nextest run -p intxt_nodule native_index_roundtrip` and verify the missing create path fails.
- [ ] Admit the three records via the real cartridge. Create the root with `CreateDrawer`, an owned doc via `PutDoc` with `doc: None`, and one `WriteDatums` through the explicit drawer for the three initial values. Verify `AddedDoc` is owned and visible. Use the caller's narrowed handles and respect denial. Never use `CreateDoc` with placement as a substitute: that creates a *shared* document on this base.
- [ ] Prove the native round trip. Record the command and outcome in the ledger. Keep the allocation routine private until the retry gate below is met.

### Task 3: Allocation retry gate before exposing create

**Files:** `src/intxt_nodule/e2e.rs`, `src/intxt_core/client.rs`. Cabinet allocation semantics are a nodules dependency, not an intxt storage implementation.

- [ ] Adapt `create_intxt_under_one_idempotency_key_creates_one_drawer` and add `lost_allocation_reply`: a test transport forwards a real allocation then drops only its reply, once for `CreateDrawer` and once for `PutDoc`. Reopen from a new caller. The same key must return the same root and index, a different key the same title but a different root; count actual roots and owned docs to detect orphans.
- [ ] Run `cargo nextest run -p intxt_nodule -E 'test(idempotency_key) | test(lost_allocation_reply)'`. Neither allocating request at `54436865` contains a `CommandId`. If the contract is absent, hand the failing case to nodules separately and stop this slice before publishing retry guarantees. Do not silently call create again or implement a parallel ledger in intxt.
- [ ] With the Cabinet contract confirmed, derive separate stable request keys for root, owned document and initial write, within the 256-byte command limit. Reuse them on replay. Verify conflicting content under a reused key is refused.
- [ ] Run `cargo nextest run -p intxt_core -p intxt_nodule`, `cargo clippy --all-targets --all-features -p intxt_core -p intxt_nodule`, `cargo x guardrails lint` and `cargo x guardrails api --all --check`. Commit only the native cut and its tests; coordinate the review base before pushing.
