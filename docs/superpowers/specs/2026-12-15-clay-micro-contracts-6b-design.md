# Layer 6b — Micro composition contracts

**2026-12-15 · Approach A approved, not shipped.** Restored from the design discussion after the ignored draft was lost on worktree transfer. The [implementation plan](../plans/2026-12-15-clay-micro-contracts-6b.md) records the source checks and implementation choices separately.

Builds on [ADR 030](../../adrs/2026-11-04-micro-lifecycle-and-manifest-contract.md), [031](../../adrs/2026-11-04-manifest-declared-collections-and-lazy-capabilities.md), [050](../../adrs/2026-11-18-cartridge-surfaces-and-the-micro-manifest.md) and [059](../../adrs/2026-11-26-web-components.md).

## 1. Intent

One micro should be able to display two copies of an independently authored view, give them different inputs and react to their actions. Updating one copy should not reset its state, wake an unrelated provider or redraw the other copy. An author needs only the public collection, view and callback declarations. Neither side shares memory with the other, even if a particular host happens to link both into the same process.

Layers 3, 5 and 6 already provide live custom elements, public CSS parts and supplier-owned children. `GuestDom` gives each mount its own surface identity, render target and `MountRoot` scope. What's missing is getting **values and explicitly delegated actions** into that scope. `GuestDom::new_with_props` captures one value for the whole publication; it is not per-mount input.

## 2. Who knows what

- A container reads a durable registration collection. Its key and value have target-defined schemas; its value includes metadata and link indices. The host stores lazy endpoint identities separately. Reading the title or checking status doesn't start a provider. Two compatible rows coexist: the link in the chosen row selects the endpoint. The target decides whether to show all, filter, pick, order or remember anything. For example, Layout's `LayoutConfig.visible` retains registration IDs even if a provider goes away. A shared collection per interface is a convention a micro can provide, not a new Clay registry.
- An HTML frame knows its holes and fallback, not the supplier's state and handlers. The supplied controls are light children of the frame element **inside the supplier's shadow tree**. A direct nested mount needs no HTML slot. `PresentationSlot`, the SDK helper that redeems a view, is not an HTML `<slot>`.
- Direct dependencies still use existing requirement resolution. No new host auto-selection, saved arrangement format, routing or enablement/substitution UI. The common single-claimant case is independent of collection-based composition.
- No general message bus, Drawers extraction, contextual-app authorization, editor, standalone SSR or external-page API here. Use fixtures, not a rewrite of the MVP. Keep Lab, shell, Drawers, peer sync, consent and revocation working. Layer 7 still has to decide who can bind from an outside page.

## 3. Approaches

**A — per-redemption inputs (chosen).** A live `PresentationComponent` owns one validated stream of current props. The component resource used for mounting denotes the published view **and** that stream. Initial props are available before first render. Updates are independent of surrounding parent DOM mutations and may coalesce; no atomic transaction across two guests is promised.

**B — props as DOM mutations.** Would order props with the parent's other edits, but would put attachment handling in the retained DOM path and require splitting WIT interfaces to avoid an import cycle. A property setter shouldn't need a DOM-tree operation to deliver a capability.

**C — volatile collections for every parameter.** Useful for shared live data, but adds collection grants, keys and cleanup just to supply a small private value. Keep collections for discovery and shared state, not mandatory per-widget plumbing.

## 4. Contracts and constraints

### Declaration and validation

A `#viewEndpoint` may name a `props: LexRef` independently of `implements` and `parts`. The manifest builder lowers `ComponentDecl::PROPS_SCHEMA` (default `None`). The package must own the schema or explicitly request it. A typed SDK declaration ties the Rust value to its schema; parameterless views take no payload. The host knows the installed declaration **before activation** and checks the served publication against it. A missing schema is not permission to accept arbitrary bytes.

Use the collection encoding: a CBOR body plus an ordered list of handles. Tag `43000` wraps an index. The manifest spelling is `{"$type":"org.example.clay.micro.manifestV2#link","index":0}`. Body bytes alone convey no authority. In particular, a lookalike JSON object is not a CBOR link. The declared field must allow the linked endpoint kind and, for a callback, the expected call contract. An `unknown` field in an otherwise valid Lexicon is not such a declaration.

1. Always bound bytes, links and nesting, require one well-formed value, check indices, live parent ownership and references, and enforce handle budgets. Keep the row key/value budgets distinct from the props limits. Missing inputs on a parameterized view, extra inputs on a parameterless one and invalid updates fail explicitly.
2. Inject a `ValueValidator` into `clay_guest_session`; the host compiles Lexicon definitions once, outside the renderer. All production compositions require the validator; bare transport tests can exercise structural validation separately. Fail closed on unknown or incompatible schema references. Validate static contribution sets before installation and dynamic keys/values before a write claims a key or changes state. Do not rely on decoding in the receiving guest.

IDs and display settings are small data. A drawer ID is **not** a grant to its contents. Bulk data still comes through authorized reads. A delegated action does confer authority to call that action, not general access to its owner. The child still acts with its own grants; this does not create per-mount security principals.

### Wire

Change both ends together in the internal `townframe:dayframe@0.4.0` build. Rebuild all guest packages and fixtures. No old-signature adapter or unrelated 0.5.0 vocabulary migration. The version string alone is not evidence that an old binary is compatible.

- `presentation` keeps `component-ref`, `mount-component(borrow<component-ref>)` and the same mutation variants. It does not import the bank.
- `capability-bank` imports `component-ref` and owns `encoded-value { body: list<u8>, capabilities: list<capability-ref> }`. `collections` reuses it. Add `invalid-props(string)` to `capability-error`.
- `capability-ref.redeem-presentation(props: option<encoded-value>)` is async and returns a `presentation-component` or `capability-error`. Its `set-props(props: encoded-value)` is synchronous, returning success or `capability-error`. Parent-to-host submission must not consume the parent's only reusable callback handle; use borrowed inputs or fresh owned references for the transfer.
- `presentation-events.mount(publication, placement, props: option<encoded-value>)` returns a surface or presentation error. `update-props(surface: borrow<surface>, props: encoded-value)` returns success or presentation error. Both are synchronous like `dispatch` and `unmount`. Bind the bank once in the composed world. No circular import via `collections`.

### Host and renderer

A `PropsFeed` carries a monotonically revisioned immutable snapshot per redemption, not per provider. The host uses a coalescing `watch` channel. `set-props` validates and updates the feed; **it never enters another store**. Success means accepted, not painted. The host delivers at a safe render turn, with no parent store lock or watch borrow held. Each individual guest export must finish on the first poll. Repeated equal body bytes and link identities cause no child delivery. A changed link with identical bytes is a change.

Use the generic `C` in `SurfaceTree<C>` and `Mutation<C>` for `MountTarget { component: ComponentRef, props: Option<PropsFeed> }`. The renderer looks up factories and checks recursive mounts by the original component; the child's render identity includes the feed identity, never its revision. Each independent `PresentationSlot` redeems separately. Copying a single target shares its inputs; copying it is not a new redemption. Keep the holder alive with the slot. Do not key by the derived `ct-<slug>-<hash>` name. That name is deterministic, not a secret or grant. Props, callback tokens and handles never appear in attributes, styles or DOM events.

Keep `clay_host` free of renderer/session dependencies, `clay_surface` free of capability and Cabinet types, `clay_dioxus` dependent internally only on `clay_host` and `clay_surface`, and `clay_guest_session` independent of the schema compiler. Carry a private opaque snapshot through the renderer boundary. Delivery is implemented by the session adapter that knows its payload type. Keep `native`, `wasm32-unknown-unknown` and `wasm32-wasip3` contracts intact.

## 5. What an author observes

1. **First render.** The parent supplies a typed value and links to `PresentationSlot`. Validate before starting a dormant provider. If inputs change during redemption, use the latest valid value before exposing the target. Subscribe before taking the first snapshot; a change during mount must not be lost. Each surface starts with initialized props, not an empty render followed by a patch.
2. **Reading.** In Dioxus, `use_view_props::<P>()` reads the current decoded value and recipient-local links from this mount's context. It subscribes only this mount. Share the decoded value within one revision. A parent changing A must not tick the shared presentation or B. A future Solid adapter could update a per-surface store; React could render a new snapshot into the same root. Neither is required or claimed to run here.
3. **Updating.** Deliver a whole snapshot, never a shared object or pointer. Consecutive changes may skip intermediate values. Preserve local component state, focus, listeners and supplier-owned children. Validation failure reports an error to the parent without replacing the last valid state. A corrected value must recover even if provider status never changes.
4. **Calling back.** The child resolves a link on the snapshot and asynchronously calls it with the declared request. A parent can supply a declared `#callbackEndpoint` or keep a live `bind_callback` guard for a closure scoped to the slot. The guard holds the publication and handler. Dispatch runs on the owner's executor via the call path; no direct synchronous reentry, global route or lazy resurrection of a bound closure. The SDK drops the prior snapshot's handles on replacement. **Release is not revocation:** copies deliberately retained by guest code are bounded by recipient quotas; dropping the owner guard or closing its incarnation revokes all derived handles. An already-started handler may finish; do not reuse its key for a replacement. A mount-scoped action must be owned by that mount's guard, not by a shared publication.
5. **End of life.** Cancel the subscription, release the mount's resources, and reject stale deliveries on revocation. No resurrection from a bound handle. A lazy slot follows status changes and re-redeems after recovery with current valid inputs, not an old surface's feed. Do not poll or loop on persistent failure. A child export failing, trapping or suspending faults that provider incarnation; all mounts of that incarnation may disappear. The parent and unrelated providers remain usable. A stale/invalid parent payload is not a child trap.

## 6. Proof

Use a guest container that discovers an independently packaged test view by row, not by implementation name. Show two placements in a slotted frame with different labels, item IDs, settings and actions. Change A without resetting its local counter or rendering B. Invoke an action from A which deliberately changes B. Verify equal updates, replacement links, invalid initial and live values, authority checks, quota cleanup, disable/re-enable, a failing update, restart and final release. Test native, Wasmtime, WCMP and the real release browser separately. Keep the three-origin Drawers canary. The plan defines the negative controls, commands and commit boundaries; none of these are acceptance results yet.
