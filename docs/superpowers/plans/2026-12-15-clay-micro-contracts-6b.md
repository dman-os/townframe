# Clay 6b reactive view inputs implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Mount the same independently contributed view twice with different typed inputs, change either without a remount and have the child invoke an explicitly supplied parent action.

**Architecture:** Validate values in the host and bind one latest-value feed to each redemption. The renderer carries the feed with the existing component grant, not in a DOM attribute or mutation payload. Each adapter reads the initial snapshot before rendering and delivers updates on the child's own turn.

**Tech Stack:** Rust, Lexicon, CBOR, WIT, Dioxus, Tokio watch, Wasmtime, WCMP (Wasmi and browser), Playwright.

**Spec:** [Layer 6b — Micro composition contracts](../specs/2026-12-15-clay-micro-contracts-6b-design.md). Read it with [ADR 059](../../adrs/2026-11-26-web-components.md). Start from `review/claytxt-slot-content-059` at `7e6195aa59f4a9df9ce882a91321125b2b28e833`, not the historical Drawers merge or the retained workspace HEAD.

## Global Constraints

- Internal `townframe:dayframe@0.4.0` breaks in lockstep. Rebuild all clients. No compatibility shim, package rename or installer world. Keep `presentation` independent of `capability-bank` and keep DOM mutations unchanged.
- The parent owns input values. The host validates and transfers them, not HTML attributes, JavaScript references or Dioxus signals. Selection, arrangement, grants and routing remain distinct. No global picker, bus, Drawers extraction, new JS runtime, external embedding or editor.
- No nested guest store entry, watch guard across guest code, or suspension in `mount`, `update-props`, `dispatch` or `unmount`. Do not change unrelated provider lifetimes. Keep existing cycle, handle, input and DOM budgets.
- `clay_host` has no renderer dependency. `clay_surface` never decodes values. `clay_dioxus` has only `clay_host` and `clay_surface` as internal dependencies. `clay_guest_session` has no Cabinet dependency. Preserve native, `wasm32-unknown-unknown` and `wasm32-wasip3` builds.
- Laptop only, plain `nix develop` with mbx, unset `CARGO_TARGET_DIR` and `RUSTC_WRAPPER`. Commands below assume this shell. Git only. Keep commits topical; never stage the retained workspace wholesale. Use crate-local tests. Prepare guests with `deno run --allow-all x/check-daytxt.ts --prepare-only` before engine tests and again after changing any guest or WIT.

## Review Focus

- A new selection during activation or just after the initial read cannot get lost, even if there is no subsequent update (tasks 4, 7).
- A corrected input must unblock a rejected initial attempt without a provider status change; a rejected live update must not reset local state (tasks 3, 7).
- Same bytes with a different callback must reach the child; a stale or foreign handle must not become callable by changing the index (tasks 2, 3, 6).
- Replacing a provider under the same row key must detach the previous feed and prevent late delivery to a recycled surface (tasks 4, 5, 7).
- A malicious or simply broken provider must not exhaust handle quotas, reenter another store or take down unrelated micros on update (tasks 5, 6, 8).

---

Paths below are relative to `src/` except `x/` and `docs/`. Each task starts with a negative control and ends with a tested commit. Record failing and passing commands and counts in the ledger, not just checkmarks here. If a test filter runs zero cases it has not passed.

### Task 1: Describe a parameterized view without activating it

**Files:** `clay_mdk/{decl.rs,manifest.rs,manifest/builder.rs,manifest/tests.rs,lexicons/org.example.clay.micro.manifestV2.json,native.rs}`, `clay_guest_session/capabilities.rs`, `daytxt_core/{requirements.rs,tests.rs}` and all view/declaration constructors (`git grep -nE 'Endpoint::View|DeclaredPublication \{' -- src/clay* src/daytxt* src/micro_*`).

**Interface:** `Endpoint::View { implements: Option<Nsid>, parts: Vec<String>, props: Option<LexRef> }`; `ComponentDecl::PROPS_SCHEMA: Option<&'static str> = None`. Use a companion `ParameterizedView: ComponentDecl` with `type Props: Serialize + DeserializeOwned + 'static` for Rust authoring, not unstable associated type defaults. `DeclaredPublication` adds `props_schema: Option<LexRef>` beside `contract`.

- [ ] Add `view_props_declaration` tests: `assert_eq!(wire["endpoints"]["card"]["props"], "org.example.cards#input")`; parameterless views omit the field. Reject malformed refs, foreign unrequested schemas and props on non-view declarations. Accept an explicitly requested foreign definition. Two views naming the same props definition without `implements` must not produce two required-view claimants.
- [ ] Run `cargo nextest run -p clay_mdk -p daytxt_core --all-features -E 'test(view_props_declaration)'`; expect the missing declaration or failed round trip.
- [ ] Update both serialization and `KnownEndpoint` decoding, builder, schema, sidecar authority check, declaration lowering and construction sites. Keep `Contract::Presentation` and persisted endpoint identities unchanged. Reserve `$cb/` for runtime handlers; reject static names in that prefix. Do not turn a schema reference into a runtime `requires` dependency on a provider.
- [ ] Run the same test and the manifest tests including `the_manifest_lexicon_admits_and_states_the_wire`; expect passing round trips and unchanged no-props wire. Commit `feat(clay_mdk): declare typed view inputs independently of routing`.

### Task 2: Validate declared values on the actual ingress paths

**Files:** `clay_guest_session/{lib.rs,collections.rs,values.rs,tests.rs}`, `clay_host/collections.rs`, `clay_mdk/{Cargo.toml,host.rs,native.rs,native/declared.rs,native/values.rs,engine.rs,manifest.rs,manifest/builder.rs,lexicons/org.example.clay.micro.manifestV2.json}`, `daytxt_core/{lib.rs,tests.rs}`, `micro_{layout,settings,shell,toolbar}_manifest/lib.rs`, `micro_shell_manifest/declarations.rs`, `clay_rt_{wasmtime,wcmp}/collections.rs`.

**Interface:** Inject `Arc<dyn ValueValidator + Send + Sync>` via `Resources` and host `InitialContext`. `validate(&self, schema: &LexRef, body: &[u8], attachments: &[RowAttachment]) -> Result<(), String>` checks a bounded, structurally admitted value. Carry `CollectionContract` on `Grant<C>` so a writer knows the actual bound key and value definitions. Share the same validator with `install_declared_rows`. No host-optional success for an absent production schema.

- [ ] Add `view_props_value` cases for truncated/trailing CBOR, duplicate keys, excessive nesting, false JSON link objects, bad tag/index, unused handles, wrong endpoint kind and callback NSID. Add `declared_row_validation` with one bad row after a good one: `assert_eq!(rows_after, rows_before)` and no claimed key on rejected `put_value` or bad delete key. Test a real installation and an in-process writer, not just the helper.
- [ ] Run `cargo nextest run -p clay_guest_session -p clay_mdk -p daytxt_core --all-features -E 'test(view_props_value) | test(declared_row_validation)'`; pin current acceptance. `attachment_indices` returning `None` is not successful validation of typed CBOR.
- [ ] Reuse the bounded CBOR walk in `collections.rs`; require exactly one complete supported value, depth at most 64, text map keys, no duplicate keys or unknown tags. Props limits: 65,536 bytes, 16 attachments. Keep `CollectionLimits` for rows (1,024-byte key, 65,536-byte value, 32 attachments). Budget before decoding; never log payloads. Validate real tagged links before converting them to the human form. Only declared link fields may refer to attachments. Require every attachment to be referenced. Report structural, contract and quota failures separately.
- [ ] Compile positions once with **`big_cabinet_core::datum::compile_position`** and `PositionValidator::is_valid` like `clay_mdk/manifest/tests.rs::def_validator`. The draft's private codec path and datum `main`-only admission do not cover `#rootKey` or `#input`. Enable Cabinet's `schemars` only in the MDK host feature, not the guest. Store field-to-link expectations alongside the shape in the declaring contract (field path → presentation or callback NSID); require that metadata at schema admission, not a guest's runtime assertion. Validate `unknown` link fields explicitly. Resolve docs from admitted package declarations, not network fetches or a hardcoded host list of providers.
- [ ] Carry owned Lexicon documents and link expectations in the sidecar's manifest declaration, checking IDs against authority and rejecting conflicting definitions. Supply actual key/value definitions for Layout panels, Settings sections, shell panels and toolbar buttons from their manifest crates; bind the existing `org.example.clay.shell#rootKey` and `#root` in the composition. Test every built-in contribution through those declarations, including optional shell details, toolbar actions and empty sets. Keep existing collection IDs and stored endpoints. A missing definition refuses the affected declaration, not unrelated packages.
- [ ] Validate resolved static rows before any `install` for that supplier; dynamic writes before `admit_claim` in `RegistrationWriter`, including delete keys. Carry a structured invalid-value refusal to both guest adapters in the lockstep ABI change (task 5). Exercise invalid static and dynamic values without bypassing validation in production. Bare low-level byte transport tests keep their explicit transport-only setup.
- [ ] Repeat the focused command plus `cargo nextest run -p daytxt_core -p clay_guest_session`; expect no change to prior accepted state or valid boot. Commit `feat(clay): check contribution schemas before admission and writes`.

### Task 3: Bind validated snapshots to the redemption, not the publisher

**Files:** `clay_guest_session/{capabilities.rs,values.rs,tests.rs,lib.rs}`, `clay_mdk/{native.rs,engine.rs}`, `daytxt_core/lib.rs`, `clay_surface/{wire.rs,lib.rs,Cargo.toml}`.

**Interface:** `PropsFeed` wraps a watch receiver of `(u64, PropsSnapshot)` with `id()`, `current()` and `subscribe()`. `PropsSnapshot` privately erases `Arc<CollectionValue>` behind `Arc<dyn Any + Send + Sync>` at the renderer boundary only. Identity is per redemption, never the revision. `PresentationComponent::set_props(&self, next: CollectionValue) -> Result<(), CapabilityFailure>` publishes a checked snapshot. `CapabilityRef::redeem_presentation(&self, initial: Option<CollectionValue>)` yields the proxy or refusal. The raw session conversion checks `same_recipient` **before** `CapabilityRef::attachment` erases its recipient.

- [ ] Add `view_props_redemption`: `assert_eq!(activations(), 0)` after missing/invalid initial props, then redeem A and B concurrently, `assert_eq!(activations(), 1)` and `assert_ne!(a_feed.id(), b_feed.id())`. Check that rejected and equal updates leave revision unchanged; new callback identity with the same bytes advances only A. Close the recipient while starting; assert no leaked proxy.
- [ ] Run `cargo nextest run -p clay_guest_session --all-features -E 'test(view_props_redemption)'`; expect missing feed/redemption behavior.
- [ ] Build a read-only catalog keyed by `(MicroId, publication)` from admitted `DeclaredPublication`s; inject with the validator in `Resources`/`InitialContext`. For bound references retain the publisher's admitted metadata on publication. Validate before `Activator::acquire`, and after the await check recipient, provider, schema and attachment liveness again. No user lookup by tag. Prop-less declarations reject `Some`, parameterized ones reject `None`. Preserve mismatch/unavailable/revoked distinctions.
- [ ] Store the checked feed only on a parameterized proxy. Use `send_if_modified` with body bytes and attachment identity, checked revision increment, and no child calls. Keep comparison and watch mutation bounded; do not hold a watch borrow through a guest call. Surface invalid inputs through a bounded diagnostic. Migrate Rust callers to explicit `None` for unparameterized views; don't add an old overload. Keep the resource-counting drop paths intact.
- [ ] Repeat the focused tests and run `cargo nextest run -p clay_guest_session --all-features`; expect the same liveness/lease behavior with no props. Commit `feat(clay_guest_session): validate before activation and isolate input feeds`.

### Task 4: Carry the target through the renderer without new DOM operations

**Files:** `clay_surface/{wire.rs,lib.rs}`, `clay_guest_session/{presentation.rs,capabilities.rs}`, `clay_dioxus/{lib.rs,tests.rs}`, `clay_mdk/{context.rs,engine.rs,native.rs,wasm.rs,wcmp.rs,hooks.rs}`, both `clay_rt_{wasmtime,wcmp}/{lib.rs,collections.rs}` and their surface sinks/tests.

**Interface:** `clay_surface::MountTarget<C> { component: C, props: Option<PropsFeed> }` specializes to `MountTarget<ComponentRef>` outside `clay_surface`. `PresentationComponent::component()` returns that target. Make the host sink, tree, resource wrappers and nested `ComponentMount` carry it. The registry key, publication and cycle check still use `ComponentRef`. `SurfaceSession::update_props(&self, snapshot: PropsSnapshot) -> Result<(), PresentationError>` requires a handler for parameterized sessions.

- [ ] In `view_props_mount_identity`, record mount count, local state and render count per target. Assert that A updates in place, B's count stays fixed, a replacement feed for A mounts fresh, old A can't write to new A, and a recursive mount with a fresh feed is still rejected. Inject a write **during** initial mount; assert the last value arrives without a second write.
- [ ] Run `cargo nextest run -p clay_dioxus -E 'test(view_props_mount_identity)'`; expect a missing target or missed update.
- [ ] Thread `MountTarget` through the adapters; check `target.component` against the existing host, retain the opaque target on projection and key `MountedComponent` by `(component, feed.id())`. Don't derive the key from `Debug` of the payload. Use a cloned receiver and `borrow_and_update` **before** initial render, pass the owned initial snapshot to the factory, then await `changed()` on that same receiver. Terminate on withdrawal or closure. Never read first and subscribe later. Deliver on the renderer turn, not from `set_props`.
- [ ] Give linked native mounts the same mount-local subscription. Keep parameterless paths free of watchers. No edits to `Mutation` variants, tag admission, supplier-child validation or interpreter JS. Do not expose a parameterized engine mount until task 5 wires its handlers.
- [ ] Repeat the focused command and run `cargo nextest run -p clay_dioxus -p clay_surface`; verify existing cycle, withdrawal, slot and styling tests. Commit `feat(clay_dioxus): retain the input feed with each mounted target`.

### Task 5: Change the WIT and both guest engines together

**Files:** `clay_guest_session/wit/{capabilities,collections,presentation,documents}.wit`, `clay_rt_{wasmtime,wcmp}/{collections.rs,lib.rs}`, `clay_mdk/{lib.rs,guest.rs,guest/dom.rs,context.rs,engine.rs,wasm.rs,wcmp.rs,tests.rs}`, `clay_mdk/*_fixture.rs`, `clay_rt_wasmtime/{tests,lifecycle_tests}.rs`, `clay_rt_wcmp_wasmi/{tests,lifecycle_tests}.rs`, `clay_guest_session/lifecycle_conformance.rs`.

**Interface:** Use the spec §4 signatures. Move owned `encoded-value` to `capability-bank` for delivery and collection reads. For parent submission use a `prop-input` with the same body and `list<borrow<capability-ref>>` to preserve parent ownership. Resolve borrowed references to host attachments before awaiting. Check both binding generators on this shape first. `Engine::mount` receives `Option<PropsSnapshot>`; route updates with the active session's actual surface resource, not an ID from the guest.

- [ ] Add `view_props_engine` to the engine coverage: first render captures input, update on that surface succeeds, revoked surface refuses it, invalid links fail, insufficient handle budget rolls back partially minted references, and a bad export leaves another provider callable. Assert reference counts return to their starting value after teardown.
- [ ] Run `cargo nextest run -p clay_rt_wasmtime -p clay_rt_wcmp_wasmi -E 'test(view_props_engine)'`; expect no initial input/update export. Exercise a failing guest through each engine, not just an SDK mock.
- [ ] Update WIT, resource/error conversions (including invalid row values), `presentation-client`/`micro-client` imports, SDK exports, all raw fixtures and synthetic test hosts in one change. Regenerate through normal builds. Search `git grep -nE 'call_mount\(|redeem_presentation\(|impl .*presentation_events::Guest' -- src/clay*` for stragglers. No duplicate bank import or old return-shape fallbacks.
- [ ] Transfer `RowAttachment::Bound`/`Endpoint` through `mint_attachment` into the child's own session before calling its export. Check caps before inserting resources, unwind on failed transfer and reject stale targets. Pass initial values on `mount`; bind the update closure to the mounted surface and current provider. Check live instance, writer and revocation immediately before entry. Report quota/refusal without a host panic. Fault the child on a failing export or suspension, withdraw and release its sessions. WCMP's current `first_poll` panics on Pending: use a fallible poll at this boundary and test it explicitly.
- [ ] Seed each `MountEntry` before its first render, install a reactive cell in `MountRoot` and update it inside the guest runtime. Flush that guest's mutations synchronously. Do not use `notify_views()` to broadcast props. Bind only a mount's own signal, not `GuestDom::new_with_props`'s publication-wide capture.
- [ ] Rebuild guests and repeat the focused tests on both engines, `cargo nextest run -p clay_mdk --all-features -E 'test(a_guest_slot_mounts)'`, and `cargo clippy --all-targets --all-features -p clay_rt_wcmp -p clay_rt_wasmtime -p clay_mdk`. Commit `feat(clay): deliver validated initial and live props over the micro ABI`.

### Task 6: Bound callbacks the parent can retire

**Files:** `clay_mdk/{context.rs,native.rs,guest.rs,lib.rs,native/tests.rs}`, `clay_guest_session/{capabilities.rs,tests.rs}`, `clay_rt_{wasmtime,wcmp}/collections.rs`.

**Interface:** `Context::bind_callback<Req, Resp, Handler, Fut>(contract: Nsid, handler: Handler) -> Result<BoundCallback, Error>` with the `publish_call` bounds. `BoundCallback::capability(&self) -> Result<Capability, Error>` yields a recipient-local reference. Return a reference for a statically declared callback before its lease moves into the staged list. No new endpoint kind.

- [ ] Add `view_props_callback`: send a typed request, retain a child copy, replace props, then drop the guard. Assert that copy now reports `Revoked`, a new guard uses a different key, and a queued stale call cannot reach the replacement. Test dropping an unpolled call, closing the parent, and repeating bind/drop beyond the publication limit without increasing counts.
- [ ] Run `cargo nextest run -p clay_guest_session -p clay_mdk --all-features -E 'test(view_props_callback)'` and pin the missing runtime guard.
- [ ] Allocate monotone `$cb/<seq>` keys scoped to the incarnation, using `publish-call` and existing owner driver dispatch. Do not use the SDK's manifest-only `publish_call` staging path for runtime closures. Keep the lease and handler registration together, with weak backreferences; remove the handler and revoke when the guard drops. Refuse a queued call whose key has retired before execution. Drop handler-map borrows before awaiting. Never expose a runtime handler through durable registration or NSID lookup.
- [ ] Repeat callback tests, including native and guest call paths. Check that dropping a snapshot alone releases its references but does not revoke a still-owned shared action. Commit `feat(clay_mdk): scope callback publications to their owner guards`.

### Task 7: Give authors a reactive slot and a typed local read

**Files:** `clay_mdk/{hooks.rs,context.rs,lib.rs,guest/dom.rs,native/tests.rs,wasm/tests.rs,README.md}`.

**Interface:** `PropValue::encode<P: Serialize>(&P, Vec<Capability>) -> Result<PropValue, Error>`, optional `PresentationSlotProps::props`, `use_view_props<P: DeserializeOwned + 'static>() -> ViewProps<P>` with `.value` and `.link(Link)` from the same revision. Bind typed `ParameterizedView::Props` on publish. Return invalid input to the supplier through slot error chrome while keeping a valid child mounted.

- [ ] Add `view_props_slot`: pause redemption with a controlled gate, replace A1 with A2, release and assert `first_render == A2`. Send invalid, valid and equal inputs. Assert corrected input unblocks an initial failure without status change; invalid live input preserves child local count, and an unchanged prop doesn't trigger the export. Replace a row link under the same key while the previous request is pending.
- [ ] Run `cargo nextest run -p clay_mdk --all-features -E 'test(view_props_slot)'`; expect absent prop APIs or wrong first render.
- [ ] In `follow_provider` track the reference generation and latest requested and accepted snapshots separately. Cancel stale work on replacement. Recheck current props after await and before showing the child. Wait on corrected input for `InvalidProps`, on status for unavailable/retry, and on revocation or changed inputs while mounted. Coalesce pending values; don't remount for a revision. Keep the last valid input for restart only while its links remain valid. Avoid a task per render.
- [ ] Read the current snapshot locally from the provider's mount scope and cache its decode per revision. No shared heap assumptions, async fetch on render or stale signal borrow. Document one parent/child API example, guard lifetime and the difference between an ID and a grant.
- [ ] Rebuild the fixture and repeat tests on native and Wasmtime. Commit `feat(clay_mdk): update typed view inputs without remounting`.

### Task 8: Prove independent composition in the release browser

**Files:** `clay_mdk/{Cargo.toml,context_micro.rs,context_fixture.rs,props_fixture.rs,props_manifest.rs,emit_props_manifest.rs,wasm/tests.rs}`, `clay_rt_wcmp_wasmi/lifecycle_tests.rs`, `x/daytxt-packages.ts`, `daytxt_web/e2e/props.spec.ts`, `docs/scratch/clay-pr-ledger.md`, `docs/adrs/2026-11-26-web-components.md`.

**Interface:** In the e2e package set only, emit separate consumer/provider sidecars. Consumer declares a durable test collection. Provider contributes a view link. Shared test input: `{ label: String, itemId: String, compact: bool, onSelect: Link }`; callback request `{ itemId: String }` and empty response. No product route, extra Lab grants or dependency on provider IDs in consumer code. Use the existing test-only package switch, not a new production entrypoint.

- [ ] Write `view_props_pair` and `e2e/props.spec.ts` before wiring packages. Open the fixture through the shell; assert discovery without activation, two distinct initial labels, visible supplier controls, A's local counter and same DOM node after changing A, B render count unchanged, then one explicit callback from A updates B. Disable the provider, change inputs, re-enable, verify fresh current props. Check a failing update removes that incarnation, not the parent or an unrelated provider. Do not claim that a sibling of the same failed incarnation survives.
- [ ] Run `cargo nextest run -p clay_mdk -p clay_rt_wcmp_wasmi --all-features -E 'test(view_props_pair)'` and `pnpm -C src/daytxt_web exec playwright test e2e/props.spec.ts --workers 1 --trace off` against the old packages; pin the missing contract/fixture rather than a server or boot error.
- [ ] Package both guests in `x/daytxt-packages.ts` like the existing trapper only for the e2e site. Also prepare them for engine tests. Use a fixture-only observable render count and child-local counter, not an ambient debug endpoint. Repeat the focused tests after rebuilding. Confirm ordinary site packaging excludes both.
- [ ] Rebuild with `DAYTXT_WEB_TRAPPER=1 deno run --allow-all x/daytxt-web.ts --build`. Verify identical assets across three isolated origins and one relay. Run `pnpm -C src/daytxt_web exec playwright test --grep-invert @bombadil --workers 1 --trace off` including the existing independent peer, reload and per-drawer revocation canary; no changed deadlines, no invitation traces.
- [ ] Run nextest and `cargo clippy --all-targets --all-features` for each touched Rust package; check all three lockfiles. Run `cargo x guardrails lint`, `cargo x guardrails api --all --check`, `cargo x guardrails doctor`, `cargo x guardrails check-matrix`, web TypeScript/Biome and `nix flake check` with new files tracked. Inspect failures and record actual target-specific results. Commit `test(clay): prove reactive view contracts across two independent guests` and a separate evidence entry. Only fast-forward a topical review ref; do not merge.
