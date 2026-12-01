# Service macro rework: declaration design and physical-cost audit

Design only. Nothing here is implemented except Part A (removing `Transport::Irpc`), which is
described at the end because it changes the code the audit reads. Line numbers are against the
tree after Part A (`agent/service-rework`), for files Part A did not touch they are identical to
`stack/automata-18-peer`.

Findings are tagged **DUMB** (just wrong or wasteful, cheap to fix), **WRONG TURN** (a design
choice that fights the use), or **WORK** (genuine, needs real design). "Measure" says what a
benchmark would settle; nothing was benchmarked.

## 1. What is declared today

A method is three or four separate statements that all have to agree:

1. the request struct (`#[derive(...)] #[serde(rename_all = "camelCase")] pub struct X { .. }`)
2. its `Method` impl, through `service_method!` (full NSID literal per method,
   `service_core_rs/protocol.rs:86-109`) or `method_core::methods!` (prefix + suffix,
   `method_core/lib.rs:236-251`)
3. the protocol enum, `declare_service_protocol!` (`service_core_rs/protocol.rs:56-86`), which lists
   every struct again
4. the host binding, `bind_service_protocol!` (`service_utils_rs/host.rs`) or `service_protocol!`,
   which lists every struct a third time and is what produces `Handler<P>` bounds, and the
   handler wiring (`handlers!` in `big_cartridges/lib.rs`), which lists it a fourth time

Inventory (extracted by script, regex over `service_method!(..)`, `methods! { .. }`,
`impl Method for` + `XrpcMethod::*`):

| form | declarations |
|---|---|
| `methods!` | 58 |
| `service_method!` | 33 (5 are `stream`, 2 of them production, 28 unary) |
| hand-written `impl Method` | 6 (tests/benches only) |

74 of the 97 are in production crates: `big_cabinet_core` (authority 9, doc 12 + 1 availability,
drawer 20), `big_cartridges_core` 10, `big_nodule_core` 11, `big_automata` 6 (3 replay, 3 sync rpc),
`big_blobs_core` 3, `big_dispatch_core` 2. About 9 production files declare protocol enums (`declare_service_protocol!`) and about 8 production
files bind them (`bind_service_protocol!`); 23 files invoke one of the three macros counting tests.

Two things the macros cannot express:

* **`long_poll`.** `XrpcMethod::long_poll()` exists (`method_core/lib.rs:113`) and the router picks its
  admission pool from it (`service_utils_rs/xrpc/router.rs:326-332`), but neither macro can set it.
  `grep '\.long_poll()'` finds exactly two call sites in the whole tree, both tests
  (`service_utils_rs/xrpc/tests.rs:65`, `service_utils_rs/e2e/cancellation.rs:44`). **No production
  method is a long poll as far as the router knows.** `PollDatums` (`big_cabinet_core/doc.rs:519`,
  held up to `MAX_HOLD` 15 s at `big_cabinet/doc/observe.rs:41`), `WatchCartridges`
  (`big_cartridges_core/protocol.rs:370`, held up to 15 s, `big_cartridges/registry.rs:92`) and
  `PageSession` (`big_automata/replay/responder.rs:104-125`, hold capped by
  `replay/server.rs:53`) all run in the ordinary pool. See section 5.
* **Streams in `methods!`.** `methods!` emits no `Subscription` impl, so the two streams that live
  beside `methods!` blocks (`ObserveCapability`, `ObserveDocAvailability`) are separate
  `service_method!(.. stream ..)` lines, which is also why the authority prefix is spelled twice in
  those two modules (`big_cabinet_core/authority.rs:461` vs `:472`, `doc.rs:511` vs
  `doc/availability.rs:41`).

## 2. Proposed shape (operator direction)

Declaration is the struct. NSID name is inferred, authority is a once-per-module constant, kind,
output, error, `long_poll` sit beside the struct.

### 2.1 Three ways to build it

| | attribute macro on each struct | derive | `strike!`-style block macro |
|---|---|---|---|
| shape | `#[method(procedure, output = Capability)] pub struct X {..}` | `#[derive(Method)] #[method(..)]` | `service_protocol! { authority = A; error = E; #[procedure -> Capability] pub struct X {..} .. }` |
| sees the struct | yes, rewrites or passes it through | yes, cannot change it | yes, owns it |
| can emit the protocol enum, METHODS, binding list | no: one item at a time, cannot see siblings | no | **yes**, one invocation sees every method |
| authority once per module | only as a path to a const repeated on every struct (`authority = AUTHORITY`) | same | **yes**, once in the block header |
| works on a struct defined elsewhere in the crate (`summary::PartSummariesRequest`) | no | no | yes, by path |
| stable Rust | yes | yes | yes (function-like macro, items as input) |
| `cargo x guardrails api` sees the struct | **yes** (token walk of a normal item) | yes | **no** (items inside a macro invocation are opaque to the walker) |
| derive/serde/schemars boilerplate once (`structstruck::each`) | no | no | yes |

The guardrails API walker is token level (`xtask/guardrails/contracts.rs` walks `proc_macro2` token
trees, no expansion): today `CartridgesProtocol` is already absent from
`big_cartridges_core/public-api.txt` because `declare_service_protocol!` hides it, but the ten method
structs are listed (`:88` is `WatchCartridges`). A block macro would hide the structs too, which are
the crate's actual wire contract. That is a real cost of the `strike!` shape, see 2.5.

Why a derive is out: a derive cannot add the enum, cannot rewrite, and `#[derive(Method)]` still needs
the same attribute for everything interesting.

Why plain attribute-per-struct is not enough: the whole point of the operator's direction, "declare
the authority once", and removing the third and fourth restatement (enum, binding), needs a macro that
sees all the methods of a protocol. Attributes are per-item. Inline-module attribute macros
(`#[service_protocol(..)] mod protocol { .. }`) do see siblings and are stable, but the protocol
modules here are file modules (`big_cartridges_core/protocol.rs`) and a file-level inner attribute
for a proc macro is unstable, so it would force an extra inline `mod` and move every path.

A defensible combination: a **block macro that owns the declarations** (cartridges style) with an
escape for foreign types (big_automata style), and a `const NSID` per struct so tests and the
public-api story do not depend on the macro. Operator's call, see section 7.

### 2.2 Proc-macro crate and cost

* The workspace already has a proc-macro crate, `src/macros` (`macros/Cargo.toml:10`,
  `proc-macro = true`; deps `proc-macro2`, `quote`, `syn` with `full`; guardrails role `tooling`,
  `allowed_dependencies = []`). It is a dependency of `big_cabinet_core`, `big_blobs_core`,
  `big_cartridges_core`, `big_nodule_core` and `datum_core`. It already implements the same naming
  rule: `#[datum(authority = "org.example.daybook" | Const::PATH, name = "..")]`, name defaults to
  `lower_camel(type ident)` (`macros/lib.rs:323-329`), a const authority is joined at compile time
  with `const_format::concatcp!` (`macros/lib.rs:331-348`), and the result is checked with a
  `const _: () = assert!(is_nsid(..))` (`macros/lib.rs:364-390`). The rework extends that crate: it
  is the precedent, and no new crate is needed.
* `structstruck 0.5.1` (already a workspace dep, 59 `strike!` uses in 6 crates) is built on `venial`,
  not `syn`. It cannot carry method metadata itself, it only flattens nested type declarations and
  forwards `#[structstruck::each[..]]` attributes. "strike!-style" therefore means our own block macro
  with the same ergonomics, or wrapping one `strike!` call. `macros` uses `syn` `full`; wrapping
  `strike!` inside the new macro would drag `venial` along with `syn`, so write the parser on `syn`
  (it is already compiled for `macros`).
* Compile-time cost, qualitatively: the proc-macro crate and `syn full` are already built once per
  profile and cached by mbx. `big_automata` and `big_dispatch_core` do not depend on `macros` today;
  they gain one edge, `service_core_rs` (which must stay buildable for wasm guests) does not need it
  because proc macros run on the host. Per-invocation expansion cost replaces three `macro_rules!`
  expansions per protocol and the `irpc::rpc_requests` attribute macro, which is the real cost
  centre of `declare_service_protocol!` (it is a second proc-macro pass over an enum with tens of
  variants). **Measure:** `cargo build --timings` of `big_cabinet_core` and `big_automata`, cold and
  incremental, before/after; and `-Zmacro-stats` on the crate that declares the 20-method drawer
  protocol.
* Each user crate needs `::method_core` (same as `service_method!` today, `protocol.rs:89`
  uses `::method_core::`). Mirror `datum`'s `runtime = path` override if a crate renames it.

### 2.3 Before / after: cartridges

Before (`big_cartridges_core/protocol.rs`, `big_cartridges/lib.rs`):

```rust
// protocol.rs:345 and :366 (two groups, ten lines, ten NSID strings)
service_method!(MintCartridgesCapability => Capability, CartridgesError,
    procedure("org.example.daybook.cartridges.mintCartridgesCapability"));
service_method!(GetCartridge => CartridgeRecord, CartridgesError,
    query("org.example.daybook.cartridges.getCartridge"));
service_method!(WatchCartridges => CartridgeChanges, CartridgesError,
    procedure("org.example.daybook.cartridges.watchCartridges"));   // a 15 s hold, no long_poll

// protocol.rs:352: the ten again
declare_service_protocol! { pub enum CartridgesProtocol => CartridgesMessage {
    unary { MintCartridgesCapability(MintCartridgesCapability), /* .. 9 more .. */ } stream {} } }

// big_cartridges/lib.rs:556: the ten a third time
bind_service_protocol! { pub struct CartridgesBinding for CartridgesProtocol => CartridgesMessage {
    unary { MintCartridgesCapability(MintCartridgesCapability), /* .. */ } stream {} } }

// big_cartridges/lib.rs:527: a fourth time
handlers! { MintCartridgesCapability => mint: Capability; /* .. */ }
```

Each struct also carries
`#[cfg_attr(feature="schemars", derive(JsonSchema))] #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]`.

After (block form):

```rust
pub const AUTHORITY: &str = "org.example.daybook.cartridges";

method_core::protocol! {
    authority = AUTHORITY;
    error = CartridgesError;
    protocol = CartridgesProtocol => CartridgesMessage;
    #[each(cfg_attr(feature = "schemars", derive(schemars::JsonSchema)),
           derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize),
           serde(rename_all = "camelCase"))]

    /// Publish one version. ..
    #[procedure -> PublishedCartridgeVersion]
    pub struct PublishCartridgeVersion { pub envelope: Cartridge }

    #[query -> CartridgePublisher]
    pub struct GetPublisher {}

    /// A long poll (ADR 023): held up to `WATCH_MAX_HOLD_MS`.
    #[procedure(long_poll) -> CartridgeChanges]
    pub struct WatchCartridges {
        #[serde(default, skip_serializing_if = "Option::is_none")] pub after: Option<CartridgesCursor>,
        #[serde(default)] pub limit: u32,
        #[serde(default)] pub hold_ms: u32,
    }
    // ..
}
```

The macro emits: the structs with the shared attributes, `impl Method` (NSID
`concatcp!(AUTHORITY, ".", "watchCartridges")`, schemas from `-> Output` and `error`), a `const
NSID` per struct, the `Protocol` enum + `METHODS`, and a callback macro (`cartridges_methods!`)
that the binding invokes, so `bind_service_protocol!` takes `for CartridgesProtocol` and no list.
The four lists collapse to one. Net: about 70 lines of restatement removed for ten methods.

If instead the attribute form is chosen, the per-struct line is
`#[method(procedure, long_poll, output = CartridgeChanges, error = CartridgesError, authority = AUTHORITY)]`,
the protocol enum and binding lists stay as they are.

### 2.4 Before / after: big_automata

`replay/wire.rs:127-129,133-142` (three methods, structs defined above at `:35-84`, `:96`):

```rust
service_core_rs::service_method!(UpdateSession => SessionUpdated, SessionError, procedure("org.townframe.bigsync.replay.updateSession"));
service_core_rs::service_method!(PageSession   => SessionPage,    SessionError, procedure("org.townframe.bigsync.replay.pageSession"));
service_core_rs::service_method!(CloseSession  => (),             SessionError, procedure("org.townframe.bigsync.replay.closeSession"));
service_core_rs::declare_service_protocol! { pub enum ReplayProtocol => ReplayMessage {
    unary { UpdateSession(UpdateSession), PageSession(PageSession), CloseSession(CloseSession) } stream {} } }
```

After: the three structs move into the block (they are the only reason they sit in this file) and
`PageSession` gains the declaration it never had, a held round:

```rust
pub const AUTHORITY: &str = "org.townframe.bigsync.replay";
method_core::protocol! {
    authority = AUTHORITY; error = SessionError; protocol = ReplayProtocol => ReplayMessage;
    #[each(derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize))]
    /// Open a session ..
    #[procedure -> SessionUpdated] pub struct UpdateSession { .. }
    /// One round: page some of the session's targets from the client's cursors.
    #[procedure(long_poll) -> SessionPage] pub struct PageSession { .. pub hold_ms: u32 }
    #[procedure -> ()] pub struct CloseSession { pub session_id: SessionId }
}
```

`sync/rpc.rs:88-90,92-103` is the hard case, and decides the escape hatch. The three methods are
implemented on structs defined in other modules (`summary::PartSummariesRequest`,
`bucket::GetChangedBucketsRequest`, `bucket::LeafBucketsRequest`), with **different** protocol
variant names (`PartSummaries`, `ChangedBuckets`, `LeafBuckets`) and wire names
(`partSummaries`, `changedBuckets`, `leafBuckets`), neither equal to the lowerCamel of the struct
ident. They also are "reads, but procedures" because their parameters are maps and lists
(comment at `sync/rpc.rs:87`). Block form with a foreign-type entry:

```rust
pub const AUTHORITY: &str = "org.townframe.bigsync.rpc";
method_core::protocol! {
    authority = AUTHORITY; protocol = SyncRpcProtocol => SyncRpcMessage;
    #[procedure(name = "partSummaries", variant = PartSummaries, error = summary::PartSummariesError)]
    use summary::PartSummariesRequest -> summary::PartSummariesResponse;
    #[procedure(name = "changedBuckets", variant = ChangedBuckets, error = bucket::BucketsError)]
    use bucket::GetChangedBucketsRequest -> bucket::GetChangedBucketsResponse;
    #[procedure(name = "leafBuckets", variant = LeafBuckets, error = bucket::BucketsError)]
    use bucket::LeafBucketsRequest -> bucket::LeafBucketsResponse;
}
```

Note `error` is per method here (two different errors), so `error =` in the header is a default, not
a constant. And the variant name decides the serde tag of the protocol enum, which is a wire name
too, see 2.5.

### 2.5 Naming: inference and every exception

Rule (the one `datum` already uses, `macros/lib.rs:323`): lowercase the first character of the
ident. `WatchCartridges` is `watchCartridges`. The NSID name segment is checked to be
`[A-Za-z][A-Za-z0-9]*` by the existing `is_nsid` const assert.

Edge cases of the rule itself:

* **Leading acronym.** `HTTPFetch` becomes `hTTPFetch`, `IOStats` becomes `iOStats`. No existing
  method has a leading acronym (every ident in the inventory starts `Upper lower`), so the rule is
  safe today, but the macro should reject an ident whose first two characters are uppercase and ask for
  `name = ".."` rather than minting an ugly wire name. Same for ident `X`.
* **Interior acronyms** (`GetDocID`) pass through as written (`getDocID`). atproto lexicon style is
  camelCase with acronym words capitalised as words; this is a style choice, not a bug.
* **Digits** (`GetV2`) pass. A leading digit is impossible in a Rust ident.
* **Raw idents / underscores.** `r#type` and `snake_case` idents are not method names; the macro
  should refuse an ident containing `_`.
* **Collisions.** Two methods of one authority with the same ident cannot exist in one block (the Rust
  struct names would collide) but can across blocks that share an authority. The router catches the
  duplicate only at mount (`XrpcRegistrationError::DuplicateOperation`, `router.rs:424,439`), so the rework
  should keep a registry test over every protocol.
* **Generic structs** cannot be methods (the NSID is per type); the macro should refuse generics.

**Every existing method whose NSID last segment is not `lowerCamel(struct ident)`** (from the
inventory script, full list):

Production, these need an explicit `name = ".."` override or a wire change (operator's call, a wire
rename breaks every deployed client, the Kotlin app, the `day_cli` e2e `.md` files and the lexicon
snapshots):

| struct | file:line | wire name today | inferred |
|---|---|---|---|
| `PartSummariesRequest` | `big_automata/sync/rpc.rs:88` | `org.townframe.bigsync.rpc.partSummaries` | `partSummariesRequest` |
| `GetChangedBucketsRequest` | `big_automata/sync/rpc.rs:89` | `..rpc.changedBuckets` | `getChangedBucketsRequest` |
| `LeafBucketsRequest` | `big_automata/sync/rpc.rs:90` | `..rpc.leafBuckets` | `leafBucketsRequest` |
| `PutBlob` | `big_blobs_core/protocol.rs:67` | `org.example.daybook.blobs.put` | `putBlob` |
| `ReadBlob` | `big_blobs_core/protocol.rs:68` | `..blobs.read` | `readBlob` |
| `StatBlob` | `big_blobs_core/protocol.rs:78` | `..blobs.stat` | `statBlob` |
| `MintDispatchCapability` | `big_dispatch_core/lib.rs:210` | `org.example.daybook.dispatch.mintCapability` | `mintDispatchCapability` |

Test-only (free to rename, listed so nobody is surprised): `CallRelay` (`big_ndk_testing/smoke.rs:170`,
`..test.relay`), `Hold` (`service_utils_rs/e2e/cancellation.rs:41`, `..hold.get`), `Probe`
(`e2e/runtime.rs:55`, `..probe.get`), `Race` (`host.rs:328`, `..race.get`), middleware `Query`
(`middleware.rs:105`, `..middleware.test`), `EchoQuery`/`EchoProcedure`
(`xrpc/tests/iroh_wire.rs:23-24`, `..test.echo` / `..test.write`).

83 of the 97 declarations (and 67 of 74 production ones) already match the rule exactly. The
`blobs` methods are the interesting ones: three methods that dropped their noun suffix, all in one
file, plausibly a deliberate "short names under the `blobs` authority" convention. A wire change here
is cheap if the client population is only this repo, which is the operator's decision to make.

Two more names the macro would own and that today are free-form:

* **Protocol enum variant names** are not the struct ident in `sync/rpc.rs` (`PartSummaries(summary::PartSummariesRequest)`
  at `:94-96`). They are also the serde external tag of the enum, which `protocol_wire.rs` pins as a
  wire snapshot (`{"ObserveDocAvailability": {..}}`, `big_cabinet_core/protocol_wire.rs:187`). Inferring
  the variant from the struct ident changes that tag for `sync/rpc.rs`; either keep a `variant =`
  override or accept the tag change (it is an in-process / iroh-irpc surface only; confirm
  `BigSyncIrpc` is separate, `big_sync/rpc.rs:226`, it is).
* **The authority prefix** is a plain `&str` const; the macro should assert `is_nsid` on the
  concatenation, as `datum` does.

### 2.6 How tests then refer to names; snapshots; public-api

* Tests that need a method's name use `Type::XRPC.nsid` today (12 files outside the service crates,
  e.g. `big_node/e2e/dispatch.rs`, `big_node/e2e/listeners.rs`, `day_cli/cmds/drawers.rs`). That stays
  valid because `Method::XRPC` is unchanged. Add `const NSID: &'static str` on the same impl so the
  common case does not go through the whole `XrpcMethod`. Nothing else in tests changes.
* Literal NSID strings (65 occurrences in 19 `.rs`/`.md`/`.snap` files outside the declarations:
  22 in `method_lexicon/tests.rs`, 5 in `big_cabinet_core/protocol_wire.rs`, the `day_cli` e2e markdown,
  3 `method_lexicon` snapshots) are wire assertions. They keep passing as long as no wire name
  changes, and they are the regression test for the inference rule, so keep them.
* Lexicon snapshots (`method_lexicon/snapshots/*.snap`) are projected from `Method::XRPC` and
  `schemars`; unchanged if the NSIDs and the output/error types are unchanged. `-> Output` is emitted
  with the same `stringify!` the macro uses today (`service_core_rs/protocol.rs:93`), so `output_schema` strings are
  byte-identical.
* `public-api.txt` (walker is token level): the attribute form is invisible to the change (struct
  stays a normal item; the attribute tokens appear in the item's text, so every method struct line in
  every `public-api.txt` changes once, a one-time bless). The **block form removes the method structs
  from the listing entirely** (items inside a macro invocation are not walked), which silently
  weakens the API contract on exactly the wire types. To keep the contract, either teach the walker
  to descend into this one macro (it already tokenises macro bodies, `contracts.rs:356-376`), or
  keep the struct definitions outside the block and put only metadata in it. This is the strongest
  argument for the attribute form on the struct, and the strongest for the block form is that only it
  can drop the protocol enum and binding restatement. Part A already changes
  `service_core_rs/public-api.txt` (the `Irpc` variant), so the bless churn is anyway one bless per
  touched crate.

### 2.7 Call-site count

* Declarations to rewrite: 74 production, about 23 test/bench (97 total, section 1).
* Files with `declare_service_protocol!` / `service_protocol!` / `bind_service_protocol!`: 23, of which
  about 9 production declaration files and 8 production binding files (the rest are tests).
* Protocol modules that spell their authority twice (the bug the constant fixes): 2
  (`big_cabinet_core/authority.rs`, `big_cabinet_core/doc.rs`+`doc/availability.rs`).
* Hand-written lists of methods outside the declaration: `bind_service_protocol!` x8,
  `handlers!`-style wiring x1 (`big_cartridges/lib.rs`), per-service `Handler` impls (unchanged),
  `big_cabinet_core/protocol_wire.rs:131-150` (a `unary::<X, Proto>()` list asserting every method
  is in a protocol; this test becomes unnecessary if the macro emits both).
* Consumers of `Protocol::METHODS`: `method_lexicon/lib.rs` (the lexicon catalogue lists methods by
  hand, `:284` includes `cartridges::WatchCartridges`), `big_dispatch` (router by NSID through
  `visit_unary`). A `protocol!` block that emits a `const METHODS` makes the hand catalogue in
  `method_lexicon` derivable, a fifth restatement.
* Runtime call sites of `client.call(..)`: unchanged. The rework is entirely declaration-side; no
  caller, handler or transport signature changes. The only ripple is `P::XRPC` const shape (unchanged)
  and the optional `NSID` const.

### 2.8 `long_poll` in the declaration

`#[procedure(long_poll)]` sets `XrpcMethod::long_poll`. The macro should additionally require the
request type to have a `hold_ms: u32` field when `long_poll` is set (a held call without the hold
parameter is a bug) and warn on the converse (a `hold_ms` field without `long_poll`: the three held
methods today, section 1). Do not infer `long_poll` from the field silently; make it explicit and
checked.

## 3. Physical cost, one call per transport

Counting is of allocations/copies/serialisations visible in source. Exact numbers need the
benchmark lane; every row says what to measure.

### 3.1 Direct (`Transport::Direct`, in process)

Path: `Client::call` (`service_client_core_rs/client.rs:127`) -> `Transport::call`
(`service_client_native_rs/transport.rs:105`) -> `InlineRoute::route_inline` -> `Host::unary`
(`service_utils_rs/host.rs:100`) -> `Host::invoke` -> `invoke_inner` (`host.rs:70`) -> `Handler::call`.
Serialisation: **none**, the `Envelope` moves into the handler. No spawn for a unary call, the
handler runs on the caller's task; a held Direct call is exactly one parked future on the caller.

Per-call heap work, unary:

* `oneshot::channel()` for the reply (`transport.rs:116`): 1 allocation.
* `Box::pin` of the whole transport future (`transport.rs:113`), `Box::pin` of the route future
  (`BoxFuture`, `host.rs` `route_inline`), `Box::pin` of the handler future (`host.rs:93`): 3
  allocations. All three are deliberate (comments at `transport.rs:203-208` and `host.rs:82-90`:
  debug-build stack overflow through nested in-process hops), so **WORK, not dumb**, but they are
  paid in release too. Measure: release-build alloc count per Direct call with a counting allocator;
  decide whether the boxing can be `cfg(debug_assertions)` only.
* `RequestContext` is cloned three times for a single Direct call: `client.rs:134`,
  `transport.rs:109`, `host.rs:80`. Each clone copies the `TraceContext`, which is a
  `HashMap<String, String>` (`service_core_rs/context.rs:28`): when a trace is active that is a table
  allocation plus one `String` per key and per value, 3 to 5 allocations per clone (traceparent only, or with tracestate), 9 to 15 per call; with
  no trace the map is empty and costs nothing. The `CancellationSignal` clone is an `Arc` bump.
  **DUMB.** The `Envelope` already owns the context; the clones exist to keep a copy after
  `request` is moved. A `Clone`-cheap `Arc<TraceContext>` (or `Option<Arc<str>>` for the one
  traceparent string) fixes the fan-out and also helps XRPC. Measure: allocations per call with and
  without an active tracing-opentelemetry layer.
* `TraceContext::parent()` re-parses `traceparent` through a freshly built `TraceContextPropagator`
  on every `request_span` (`host.rs:41-60`, `context.rs:86-90`) and `TraceContext::from_headers`
  extracts then re-injects (`context.rs:39-50`), which is a parse and a serialise to produce the
  string it was given. **DUMB** when no subscriber is attached (the span is disabled, the parse is
  wasted). Cheap fix: check `span.is_disabled()` before `set_parent`; store the parsed context.
* A root context is expensive: `RequestContext::root()` (`context.rs:105`) builds a
  `CancellationSignal` (`cancellation.rs:405`: `Arc<CancellationState>` with two `std::sync::Mutex`,
  a `Notify`, a tokio `Notify`), and three `Uuid::now_v7()` (request id, signal id, signal token).
  Per call, the caller's choice, but every `RequestContext::root()` in the tree pays it
  (`big_blobs/workers.rs:528` per poll page, for example). **WORK** (measure: `now_v7` cost under
  contention, one shared monotonic counter).
* The `tracing::info_span!` with `request_id = %..` is created per call (`host.rs:42`); cost is the
  callsite check when disabled, a `Display` format when enabled.
* Deadline timers: a `tokio::time::timeout` in `within_deadline` (`transport.rs:214`) and, only if the
  handler is still pending after its first poll, a `Sleep` from `context.expired()` (`context.rs:185`)
  inside `invoke_inner`'s `select!` (`host.rs:91-97`, biased, so a handler that answers on first poll
  never registers one). A call with a budget that waits pays up to two timer-wheel registrations.
  **WORK** (a single deadline owner would do; both are needed today because the transport must hold
  the deadline for guests, `transport.rs:200-208`).
* `spawner.track()` takes a `std::sync::Mutex` (`lifecycle.rs:119-126`, `closed.lock()`) on every call
  to check the closed flag, then a `TaskTracker` token (atomic). **DUMB-ish**: a global mutex per
  host acquisition on a hot path where an `AtomicBool` plus the tracker would do. Measure: contended
  `track()` throughput at 8-64 concurrent Direct callers.

Streams (Direct subscription) additionally: one spawned pump task per subscription
(`host.rs:150`, via `Spawner::spawn`, which also wraps in `catch_unwind` and
`with_current_subscriber`), an `irpc` mpsc channel of the client's buffer, and three stacked
`unfold` adapters per event on the client (`transport.rs` `frames` + `bounded`, `client.rs:221`), each
with its own `select!`/`timeout` when a budget is set. **WORK**: one per-event `timeout` allocation
path (`transport.rs:228`) that re-creates a `Sleep` per frame instead of one deadline sleep for the
stream. **DUMB** (small): `bounded` calls `timeout(budget, frames.next())` per event, a fresh timer
registration each time.

### 3.2 XRPC over TCP / Unix (`Transport::Xrpc`)

Client (`service_client_native_rs/xrpc/client.rs`, `service_client_core_rs/xrpc.rs`):

* `encode_request` (`service_client_core_rs/xrpc.rs:214`): a `format!` for the path, a query `String` or `serde_json::to_vec`
  body, a `HeaderMap`, five `to_string`/`HeaderValue::from_str` header builds
  (`request_id.to_string()`, `remaining.as_millis().to_string()`, copies of traceparent, tracestate,
  authorization, idempotency key). About 8-12 small allocations per call, all unavoidable in the shape
  but not zero-cost; **WORK** at most. `write_context_headers` could write `x-request-id` with
  `HeaderValue::from_bytes` from a stack buffer.
* `base_url.join(&encoded.path)` (`client.rs:142-143`) parses a URL per call: **DUMB** (build the URL
  once per method, or pass path+query to the client builder).
* reqwest builds a new `Request` and the body is `Vec<u8>` -> `Body` (one copy only if reqwest does
  not take the `Vec`; assume it does).
* The connection is **reused** (reqwest's HTTP/1 pool, keep-alive on). One in-flight request per
  connection: HTTP/1 does not multiplex, so N concurrent calls = N TCP/Unix connections; held calls
  therefore each hold a connection (section 5).
* `read_response_body` (`client.rs:327`) collects chunks into a growing `Vec` (up to
  `max_response_bytes`), copying each chunk; `response.headers().clone()` (`client.rs:159`) clones the
  whole header map to read `x-request-id` and metadata. **DUMB** (borrow the map).
* Decode: success is `serde_json::from_slice::<O>` direct (good, `xrpc.rs:279` comment). The error
  path goes `from_slice::<Value>` -> `from_value::<XrpcErrorEnvelope>(value.clone())` -> `.details().get(..).cloned()`
  -> `from_value::<E>` (`xrpc.rs:297-322`): two full clones of the error body and three passes.
  **DUMB but cold** unless errors are hot (a `429` flood is, section 5).
* **Byte-heavy fields travel as JSON arrays of numbers.** `PutBlob.bytes: Vec<u8>` and
  `BlobRange.bytes: Vec<u8>` (`big_blobs_core/protocol.rs:20-24`, `:47-50`) have no `serde_bytes`/base64
  attribute, so `serde_json` writes `[12,255,0,...]`: about 3.5 text bytes per payload byte and a
  `Vec<u8>` element-by-element parse at the receiver. `MAX_PUT_BYTES` is 8 MiB
  (`protocol.rs:8`), `MAX_READ_BYTES` 1 MiB: an 8 MiB put is about 28 MiB of JSON text, which has to fit
  `XrpcRouter::max_body_bytes` (the iroh fixture sets 1 MiB, `web_fixture.rs:125`; `big_dispatch/xrpc.rs:51`
  takes the limit from its caller), so an 8 MiB put needs a router limit above 28 MiB to cross XRPC at all. **WRONG TURN** for any blob path that is meant
  to cross XRPC; Direct is unaffected. Measure: Direct vs Xrpc `ReadBlob` of 1 MiB, wall and CPU.

Server (`service_utils_rs/xrpc/router.rs`, `serve.rs`):

* One hyper HTTP/1 connection task per accepted connection (`serve.rs:176` `connections.spawn`),
  keep-alive on. axum extracts `Path<String>` (`router.rs:508`: a `String` allocation of the NSID per
  call), the `BTreeMap<String, ..>` lookup, then `request_context` parses headers into owned `String`s
  (`service_core_rs/xrpc.rs:82`, `header_string` `to_owned` for up to six headers) and `TraceContext::from_headers`
  extracts+reinjects (above).
* `axum::body::to_bytes` (`router.rs:597`) then `body: body.into()` (`router.rs:627`) converts
  `Bytes` into `Vec<u8>` for `XrpcRequest.body`; unless the `Bytes` is uniquely owned that is a full
  copy of the body. **DUMB** (keep `Bytes`; `serde_json::from_slice` takes `&[u8]`). Measure: 1 MiB
  procedure body.
* `context.clone()` and `metadata.clone()` into the `XrpcRequest` (`router.rs:625-626`) although the
  originals are not used afterwards except `context.remaining_budget()`/`request_id`
  (`router.rs:636`): **DUMB**, one clone (HashMap + two `Option<String>`) per call.
* Response: `serde_json::to_vec` (`router.rs:152`), `json_response` builds `content-length` via
  `to_string` -> `HeaderValue::from_str` (`router.rs:876`) and a `request_id.to_string()` header
  (`router.rs:884`): axum/hyper set `content-length` themselves for a `Vec<u8>` body, so the manual one
  is redundant work. **DUMB**.
* `host.invoke` runs the same envelope path as Direct (section 3.1), so everything there applies again
  on the server, including the three boxes and the context clone.
* A second and third deadline timer: `tokio::time::timeout(remaining, call)` (`router.rs:636`) around
  the whole handler, plus the body-read `select!` with `context.expired()` (`router.rs:592`) that is
  armed before the body is read. With a budget a held XRPC call carries four timers in all:
  client `within_deadline`, server body-read `expired()`, server `timeout`, and `invoke_inner`'s
  `expired()`. **WORK**: one deadline, enforced at the edge, propagated as the budget header (it
  already is).
* Admission is a `try_acquire_owned` on a `Semaphore` (`router.rs:578-580`) taken **before** the body
  is read (`router.rs:597`), so a client that opens a request and drips its body holds a slot for as
  long as its own `x-timeout-ms` says, and nothing else bounds that read time when the client sets no
  budget. **WRONG TURN** (acquire after the body is in hand, or bound the body read independently).

Subscriptions (WebSocket upgrade, same route), which are the worst of it:

* The client opens a **new TCP/Unix connection per subscription** (WS cannot share), speaks a
  hand-written handshake, and reads the response head **one byte at a time** with `read_exact` into a
  one-byte buffer (`xrpc/client.rs:264-270`): about 100-150 `read` syscalls to read a 100-150 byte 101
  response, plus `head.ends_with` per byte. **DUMB.** Wrap in `BufReader` or read into a buffer until
  `\r\n\r\n`.
* Per event, server: `serde_json::to_string` of the frame (`router.rs:248`), a `Vec` for the WS header
  and two `write_all` calls plus a `flush` on the raw socket (`ws.rs:47-77`): 2 syscalls per event, no
  coalescing, one `irpc` mpsc channel of capacity 1 between the pump and the writer
  (`router.rs:403`), so every event is a wake-up ping-pong between two tasks. **WORK** (batching).
* Per event, client: `read_exact` for the 2-byte head, then extension, mask, payload: at least 2
  reads per frame on an unbuffered stream, `vec![0u8; len]` for the payload and a second
  `assembled` `Vec` it is copied into (`ws.rs:83-132`), `String::from_utf8`, then
  `serde_json::from_str::<Value>` of the whole frame, then `serde_json::from_value::<P::Event>(event.clone())`
  (`client.rs:288-301`): the event is parsed to a `Value` tree, cloned, then re-parsed into the typed
  value. **DUMB**, three passes and one deep clone per event. Deserialize `SocketFrame` directly.
* The client masks with a collect into a second `Vec` (`ws.rs:67-71`) per outgoing frame; it only
  sends close/pong, so ignore.

Measure for all of 3.2: wall and CPU per call for a tiny `GetPublisher` and a 1 MiB `ReadBlob`,
Direct vs Xrpc/Unix vs Xrpc/TCP, with and without a trace layer; allocation counts via a counting
allocator; `strace -c` for the WS handshake and event loop.

### 3.3 Iroh (`Transport::Iroh`, unary only)

Path: `IrohHttp::call` (`service_client_iroh_rs/lib.rs:332`) -> `Xrpc::call` (`encode_request`, the
same encode as 3.2) -> `IrohHttp::exchange` (`lib.rs:245`).

* **Per call: one QUIC bi-stream open and one HTTP/1 handshake.** `open_bi` (`lib.rs:247-249`) is cheap
  (QUIC stream creation is a frame, the connection is retained, 0 extra RTT), but
  `hyper::client::conn::http1::handshake` (`lib.rs:251-253`) builds a full hyper client connection
  (read buffer, state machine, header parsing buffers) for exactly one request, and `connection:
  close` is forced (`lib.rs:263-264`). On the server `keep_alive(false)` is forced
  (`xrpc/iroh.rs:48`) and a whole `http1::Builder::serve_connection` is built per stream, a task is
  spawned per stream (`iroh.rs:116`, `streams.spawn`), and an axum `Router` clone with the connection's
  `Extension` layer is made per **connection** and cloned per stream. **WRONG TURN, mild**: QUIC streams
  are already framed; HTTP/1 on top costs a request-head format, a parse, and the connection state per
  call. It was chosen so the same axum router serves TCP, Unix and iroh. **WORK** to replace; the cheap
  middle is to keep it and fix the allocations around it. Measure: per-call latency and CPU, iroh vs a
  loopback Unix socket on the same router, for a 100 B and a 1 MiB body.
* **Per call: an actor round trip to read an `Arc`.** `ConnectionCommand::Acquire` sends on an
  unbounded mpsc, the actor task wakes, runs `acquire()` which only clones the retained connection
  (`lib.rs:166-175`), and answers on a fresh `oneshot` (`lib.rs:233`): one `oneshot` allocation, one
  command allocation, two task switches, per call, to return a clone of an `Arc` in the common case.
  **DUMB**: a `Mutex<Option<Connection>>`/`watch` fast path with the actor only for connect.
* `format!("/{}", request.path)` plus `Request::builder().uri(..)` parse per call (`lib.rs:257`):
  **DUMB** (encode the path with the leading `/` already).
* `Bytes::from(request.body)` is a move, free. `collect_body` (`lib.rs:302-316`) copies every frame
  into one `Vec`, the response body is then parsed from `&[u8]`: one copy per response. **DUMB-minor**
  (collect into `Bytes` / `BytesMut`).
* The deadline is one `n0_future::time::timeout` (`lib.rs:340`), good, and the server drops the
  handler on STOP_SENDING (`xrpc/iroh.rs:36-50`, `send.stopped()`), so cancellation costs no extra
  frame.
* No spawn per call on the client: the connection driver is polled beside the exchange
  (`lib.rs:283-297`), so a call is zero spawns and one `try_join`. Good.
* Subscriptions are unsupported on iroh (`transport.rs` returns an error), so a subscribe over iroh
  needs a separate mechanism; per the crate docs this is deferred.

### 3.4 Admission and cancellation bookkeeping

* **Direct has none.** No permit, no queue. Concurrency is unbounded; the caller's task is the only
  resource. That is correct for in-process callers, and is the argument for Part A's removal of the
  irpc path: its `Admission` (unary and stream semaphores plus a cancellation ledger,
  `TaskActivity` with three `SeqCst` atomic counters and a `Notify::notify_one` on **every** counter
  change) existed to bound a queue that nothing in production used.
* XRPC: one `Semaphore::try_acquire_owned` per call (lock-free fast path) and a permit per held call.
  Per-call context cancellation is a per-signal `Notify`: `cancel()` is O(1) per call
  (`cancellation.rs:263`, `notify_waiters` on the signal's own list). But `is_cancelled()` and every
  iteration of `cancelled()` call `canonical()`, which takes a `std::sync::Mutex` and clones an
  `Option<Arc>` unconditionally (`cancellation.rs:324-330`, used at `:350-375` and `:377-382`). That
  lock is the transport-bound cancellation path of the removed irpc admission; with no consumer left
  it is pure overhead on `validate()` (called at `client.rs:135`, `host.rs:79` and the XRPC edge) and
  on every held call's `select!`. **DUMB** after Part A.
* The host's own `spawner.cancelled()` in `select!` registers a node in `CancellationToken`'s waiter
  list: O(1) per call, O(n) wake on stop, which is fine.
* The cancellation ledger in `service_core_rs/cancellation.rs` (`AdmissionLedger`,
  `CancellationReceiver`, `CancellationTransport`, 600 lines and 370 lines of tests, plus
  `ContextError::{CancellationAlreadyAdmitted, CancellationCapacityExceeded}`) was the transport-side
  half of the irpc admission. After Part A nothing calls `begin_transport_request`; see section 6.

## 4. Admission, 429 vs queue, the limits

| surface | at the limit | where |
|---|---|---|
| XRPC unary (TCP/Unix/iroh, router) | **429** immediately, no queue, `Unavailable` body, no `Retry-After` | `router.rs:578-592` |
| XRPC subscription | 429 | `router.rs:703-712` |
| TCP connections | the accept loop acquires the permit **before** `accept` (`serve.rs:157-164`), so past 1024 connections new peers sit in the kernel listen backlog: queue by accident, no signal | `serve.rs:62`, `:157` |
| iroh connections | `try_acquire_owned`, connection **rejected** | `xrpc/iroh.rs:59-67` |
| iroh streams | `acquire_owned().await`: **queue**, and it is the accept loop that waits, so while one stream waits no further stream of that connection is even accepted | `xrpc/iroh.rs:107-115` |

Defaults: ordinary pool 64, long-poll pool 32 (`router.rs:267-268`); production code that builds a
router (`big_dispatch/xrpc.rs:51`) passes only the body limit, so it gets those. The iroh example
configures 4 connections and 16 streams (`big_automata_iroh/examples/web_fixture.rs:139`).

**Fairness.** Tokio's `Semaphore` is FIFO-fair, but the router uses `try_acquire`, so there is no
waiter queue at all: admission is "whoever polls when a permit is free", and the permit is held
through the **body read** (section 3.2). The iroh stream queue is fair but couples streams across
connections through one semaphore; a connection that holds all permits with parked polls starves
every other peer's calls.

**WRONG TURNS found here**

1. **Pool sizes do not compose with the iroh stream limit.** A held poll holds a stream permit
   (`iroh.rs:116`) for its whole hold. With `max_streams` below the long-poll pool (16 vs 32 in the
   fixture) the long-poll pool is unreachable, and once `max_streams` held polls are parked every
   other call on the node, including a `Get` that would be admitted instantly by the router, waits in
   the stream queue behind them. The long-poll pool protects nothing on iroh because the stream
   semaphore is checked first and is not classed.
2. **`429` is reported to the client as outcome-unknown for every procedure.** The body is
   `{"error":"Unavailable"}`, which is not the method's typed error, so `decode_response` falls to the
   `Http` branch with `outcome_unknown: operation.kind == Procedure` (`service_client_core_rs/xrpc.rs:318-322`).
   A `429` (and any pre-handler refusal) definitely did not run the handler. `PollDatums`,
   `WatchCartridges` and `PageSession` are procedures, so their caller is told the outcome is unknown
   when the server refused to start them. **DUMB** (map 429/503 to `outcome_unknown: false` and
   surface `Retry-After`).
3. **No production method is flagged `long_poll`** (section 1), so the three real long polls consume
   the 64 ordinary slots. At 64 held polls every unary call on the node, `GetDrawer` included, is
   refused with 429. The 32-slot long-poll pool is currently an unused feature.

## 5. Long-poll review

A held unary call is: (client) one reqwest future + one TCP/Unix connection or one QUIC stream +
a `timeout` timer; (server) one hyper connection task (spawned, `serve.rs:176`) with its read/write
buffers, the axum handler future, one admission permit, up to three timers (section 3.2), a
`TaskTracker` token, one `Notify` waiter node for the context and one `CancellationToken` waiter node
for the host, plus the handler's own state. Direct: one parked future on the caller's task and no
connection.

The handler's own cost and wake-up:

* **`PollDatums`** (`big_cabinet/doc/observe.rs:53-232`): opens a frontier reader per call
  (`datum_set.rs:228-255`), takes a big_repo `interest` per named document (`observe.rs:95-106`) for
  the whole hold, one `timeout_at(deadline, reader.next())` timer. Wake: every reader waits on one
  shared `Arc<Notify>` of the frontier (`big_sync/keyed_frontier/sqlite_read.rs:200`), woken by
  `notify_waiters()` after each commit (`sqlite_generic.rs:149,480`). **O(n) wake in held polls, by
  design**, and each woken reader runs `committed_revision()` and `read_page` (two SQL queries,
  `sqlite_read.rs:203-218`) whether or not the commit touched its namespaces; a held poll whose
  predicate selects nothing in the commit still pays both, then re-parks. At n held polls a commit
  costs about 2n SQL round trips, serialised by the SQLite pool. **WORK** (per-namespace notifies, or
  one fan-out reader that routes revisions to waiters).
* **`WatchCartridges`** (`big_cartridges/lib.rs:493-520`): a `tokio::sync::watch` receiver
  (`registry.rs:127`, `send_replace` at `:364`), one `timeout`. `send_replace` wakes all receivers,
  **O(n)**, each then does a full `changes_after` through the registry's single actor mailbox
  (`registry.rs:541-565,595-603`: a boxed closure, a `oneshot`, an mpsc send), so n watchers serialise
  n queries through one task per change. The watcher also resubscribes per call
  (`self.registry.subscribe()` is itself an actor round trip, `:562`). **WORK**; the cheap part is
  **DUMB**: compare the received `seq` before querying.
* **`PageSession`** (`big_automata/replay/responder.rs:94-130`): a `store.watch()` per responder and
  `wait_past(until)` against one sleep for the hold (a good detail, one timer for the whole hold,
  `responder.rs:105-106`). The comment at `responder.rs:121` states the herd on purpose: the commit
  may be on routes the round does not name, the loop then reads again. **WORK** (route-filtered wake).

Latency (expected, not measured):

| held calls | Direct | XRPC TCP/Unix | iroh |
|---|---|---|---|
| 1 | one future, wake in one `Notify` hop plus one query; commit-to-answer is dominated by the query | plus one connection, one hyper task; serialisation of the answer | plus one stream and a spawned task |
| 100 | 100 futures; each commit costs 100 wakes and about 200 SQL queries (PollDatums) through the SQLite pool: commit-to-answer tail grows with the query queue | **36 of them are refused if they are ordinary** (64-slot pool, section 4 item 3); if they were flagged, 32 admitted and 68 refused with `429` and a wrong `outcome_unknown` | 16 streams (fixture) then the **stream queue stalls every call on every connection** (section 4 item 1) |
| 10,000 | 10,000 parked futures is fine memory-wise (roughly a few KiB each, measure); each commit is 10,000 wakes and 20,000 queries, the tail is seconds and the SQLite pool is saturated for every other writer-reader on the node | unreachable: 1024 connections (`serve.rs:62`), then the listener stops accepting, which stalls **all** XRPC traffic (ordinary calls queue behind held connections in the kernel backlog, not 429) | unreachable; connection and stream admission are single-digit in the fixture |

What each held call costs, summarised: a **task** (XRPC and iroh servers, not Direct), a **buffer**
(hyper's per-connection buffers, sizes not measured), and **one to four timers**. Wake is **O(n) per
commit in all three handlers** (shared `Notify`/`watch`), plus a per-waiter query; cancellation is
O(1) per call (per-call `Notify`), host stop is O(n) once.

**WRONG TURN, summary:** the long-poll design assumes the poll count is small and treats a held poll
as an ordinary request with a special pool. The pool is not wired to the methods, is not honoured on
iroh, is not the binding limit on TCP (connection limit and the unflagged ordinary pool bind first),
and every poll implementation re-polls on every commit. If the intended scale is O(1000) clients per
node, held polls should be a subscription (a fan-out reader per namespace/predicate class, one
wake per commit), not n pollers.

**Measure (settle with the benchmark lane, `x/bench.ts`, `.agents/skills/benchmarking` once it
lands):**
1. commit-to-wake latency (p50/p99) and SQL queries per commit with 1, 100, 1,000 held `PollDatums`
   over Direct, to confirm the 2n figure and find where the SQLite pool saturates;
2. RSS per held call, Direct vs XRPC/Unix vs iroh, to price "a task and a buffer";
3. throughput of ordinary calls while k polls are held, for k = 0, 32, 64, 128, with and without
   `long_poll` flagged, on XRPC and iroh, to prove the starvation of sections 4/5;
4. allocations per Direct call (counting allocator), release build, with and without a trace layer;
   the context clone fan-out (section 3.1) is the first thing to fix if it shows;
5. `ReadBlob` 1 MiB over Direct, Unix, TCP, iroh with the current `Vec<u8>` JSON array vs a
   base64/binary encoding.

## 6. What Part A does and what is left over

Implemented in this branch (`agent/service-rework`): `Transport::Irpc` + `Transport::irpc`,
`IrpcAdapter`/`irpc_adapter.rs`, `Dispatch` (`Inline` | `Admitted`), `Admission` and `TaskActivity`
(`service_utils_rs/admission.rs`), `TransportContext::Irpc`, the admitted branches of `Host::unary`
and `Host::stream`, and `ServerBinding::route` (duplicated `InlineRoute::route_inline`). Tests: the
irpc-specific ones (queue-depth admission, stream capacity, adapter stop, expired admission, lost
reply, queue-full deadlines) are deleted with the code they tested; the behaviours `Direct` shares
(caller drop cancels the handler, context cancel, expired budget, host stop cancels a call and joins an
idle subscription, span parentage, deadline on a held stream) are ported to `Direct` in
`service_utils_rs/e2e/cancellation.rs` and `e2e/runtime.rs`; the two `big_cabinet` cross-transport
tests lose their irpc leg.

Left over, for the operator to decide, not done here:

* `service_core_rs/cancellation.rs` (ledger, `CancellationReceiver`, `CancellationTransport`,
  `CancellationRequestGuard`, `begin_transport_request`, `cancellation_channel`,
  `RequestContext::with_cancellation_transport`, `ContextError::{CancellationAlreadyAdmitted,
  CancellationCapacityExceeded}`), `Subscribed.scope` in `service_client_core_rs` (now always `None`),
  and the transport-bound `canonical()` path in `CancellationSignal::cancelled()`. All of it served the
  irpc admission and has no production consumer now. Deleting it is a sizeable public-API break
  (`ContextError` variants are wire-visible) so it is left for a decision.
* `irpc` the crate stays: `Reply`/`EventReply`, `Service`, `WithChannels` and the `rpc_requests`
  message enums are the in-process envelope that `Direct` and the XRPC router use (`router.rs:403`).
  Removing it is the later "keep `Reply` for now" step.

## 7. Questions for the operator (not decided here)

1. Block macro (owns structs, drops the enum/binding/METHODS restatement, hides structs from
   `public-api.txt` unless the walker learns it) vs attribute on each struct (keeps the API listing,
   keeps the enum/binding lists)? Or the combination in 2.1.
2. The seven production exceptions (`putBlob`/`readBlob`/`statBlob`, `mintCapability`, the three
   `bigsync.rpc` names): override attribute, or a wire rename?
3. May protocol-enum variant names be derived from the struct ident (changes the serde tag of
   `SyncRpcProtocol`, an in-process surface)?
4. `#[procedure(long_poll)]` explicit and checked against a `hold_ms` field; and do the three real long
   polls get flagged in the same change (it alters production admission, so it deserves its own
   commit)?
5. The cancellation ledger left over from Part A: delete in a follow-up, or keep for a future
   cross-process cancel?
6. Blob bytes over XRPC: the 8 MiB `PutBlob` cannot cross a 1 MiB router today and would be 28 MiB of
   JSON if it could; is blob data expected over XRPC at all, or Direct/iroh-blobs only?
