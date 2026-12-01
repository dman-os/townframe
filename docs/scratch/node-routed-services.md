# Node-routed services: where big_automata's protocols belong

Status: Phase 1 design (findings and a proposal) and phase 2a (the move and rename, built). Section 6 records what the operator approved.
Owner: lane 132 (node-routed services).
Updated: 2026-12-01
Scope: where `big_automata`'s service protocols and their serving and calling halves live, and how they relate to the node's dispatch router. Written against `7ed247091`; prompted by the operator's review of PR #341 (`big_automata_iroh/client.rs`). Not `big_node`, which is nodules'.

## 0. Short answer

- The operator is right about the crate shape. `big_automata`'s protocols are the only
  service protocols in the tree that live in a heavy implementation crate, and
  `big_automata_iroh` is not iroh-specific except for one constructor.
- The "single router" half has a real wrinkle. `big_node`'s one router is `big_dispatch`'s,
  and it is a **capability-bearer, JSON-by-NSID, local-API** router. big_automata's calls are
  **peer-authenticated by transport identity** (the iroh endpoint is the per-context keyhive
  individual). Dispatch cannot carry that identity today, so the two are separate surfaces
  for a reason that is not accidental, though the crate split around it is.
- Moving the protocols into an `_rpc_core` crate is independent of that wrinkle and worth
  doing regardless: it is also what lets `method_lexicon` know the NSIDs.

## 1. How big_node composes services and serves the router

`src/big_node/lib.rs` (`register_built_ins`, ~442-493). Each hosted service keeps a
`service_client_native_rs::Client<SomeProtocol>`. One `big_dispatch::Router` (`self.dispatch.router`)
gets one built-in provider per service:

| provider id | protocol (core crate) |
|---|---|
| `builtin:authority` | `AuthorityProtocol` (`big_cabinet_core`) |
| `builtin:docs` | docs protocol (`big_cabinet_core`) |
| `builtin:drawers` | drawers protocol (`big_cabinet_core`) |
| `builtin:blobs` | `BlobsProtocol` (`big_blobs_core`) |
| `builtin:cartridges` | `big_cartridges_core` |
| `builtin:nodules` | `big_nodule_core` |
| `builtin:node` | `info::register`, hand-registered (no client behind it) |

Mechanism (`big_dispatch/service.rs`): `ServiceProvider::serve(&client)` walks
`Proto::visit_unary` and records one route per unary NSID. A route decodes the JSON input,
calls `client.call_with_metadata(Envelope::with_metadata(..))`, and encodes the output.
`register` looks every NSID up in `method_lexicon::builtin_methods()` and **panics if the NSID
is missing there**. `method_lexicon` depends on exactly the `_core` crates
(`allowed_dependencies = big_cabinet_core, big_blobs_core, big_cartridges_core,
big_dispatch_core, big_nodule_core, method_core, service_core_rs`).

Only unary operations are routed; subscriptions are not.

**Transports and identity.** `big_node/listeners.rs` serves the router through
`big_dispatch::xrpc_router(dispatch, Anonymous, MAX_BODY_BYTES)`, a single fallback
procedure that forwards `/xrpc/<nsid>` to `DispatchProtocol::Invoke`:

- Unix socket: kernel peer-uid check, only the node's own uid is admitted, and an
  anonymous request acts as the operator (`Anonymous::Acts(operator)`).
- TCP: `Anonymous::Refused`, a bearer token is required per request.

Identity through the router is the `Authorization: Bearer` capability. Dispatch verifies it,
checks its scope covers the NSID, and hands the provider a `Caller { authorization, actor, scope }`.
`ServiceProvider::call` then re-presents `caller.authorization` as metadata to the service, and
the service **checks it again itself** (the doc says dispatch "admits the caller to the NSID, it
does not vouch for the call"). The provider's request is `RequestContext::root()` plus the
remaining budget, and the client is the in-process `Transport::direct(.., CallOrigin::LocalNode)`.
So by the time a service runs, **no transport fact survives**: `TransportContext` is
`Direct { origin: LocalNode }`. `CallOrigin`/`TransportContext::Iroh` exist in
`service_core_rs/operation.rs` but dispatch neither reads nor forwards them.

**Over iroh to peers?** Not today. `big_node/peers.rs` owns the iroh endpoint and an iroh
`Router` with only subduction, big_sync RPC, repo sync and iroh-blobs ALPNs
(`peers.rs` ~372-395). It does not accept `IROH_XRPC_HTTP_ALPN` and never mounts the dispatch
router. ADR 033 §3 plans "XRPC over HTTP/WebSocket on Iroh" for remote clients with a bearer
capability per call, but it is not built. And `big_node` still runs on `big_repo`, not
`big_hive` ("How `big_node` uses it: Not yet", `big_hive_iroh/lib.rs`).

## 2. What is iroh-specific and what is not

`big_automata_iroh`:

| item | iroh-specific? |
|---|---|
| `serve.rs`: `ReplayService`, the six `Handler` impls, `boot`, `ReplayBinding`, `SyncRpcBinding` | No. Built on `service_utils_rs` (`Host`, `Handler`, `bind_service_protocol!`), `service_client_native_rs::{Client, Transport::direct}`. Its principal comes from an embedder closure over `(RequestContext, TransportContext)`. |
| `client.rs`: `PeerRpcClient<R, S>` | No. Generic over `UnaryTransport<..>`; implements `big_automata`'s `BigSyncRpcClient`. |
| `PeerRpcClient::over_iroh(IrohHttp)` | **Yes, the only iroh item.** One `impl PeerRpcClient<IrohHttp, IrohHttp>` block. |
| Cargo: `service_client_iroh_rs` (lib, for that constructor and `IrohHttp` in the docs); `iroh`, `iroh-relay` (dev only, e2e and the web fixture) | iroh only for the above |
| `e2e`, `examples/web_fixture` | iroh, by choice of the test transport |

So the crate is "the big_automata RPC binding" (client half + serving half) with one iroh
convenience. `big_automata_rpc` is accurate once `over_iroh` leaves (or it stays behind a
feature; see question 3).

`big_hive_iroh` is iroh through and through (it binds an `Endpoint`, an ALPN router, the
subduction handshake identity check, connection replacement policy). Its name is right. The
parts relevant here are small: `IrohHive::part_store()` mounts both bindings on an `XrpcRouter`
and wraps it with `iroh_protocol_handler`; `requester()` maps `TransportContext::Iroh{endpoint}`
to the `PeerKey` the store decides access by; `IrohRpc` is the dialing side.

Protocol declarations, by crate (`declare_service_protocol!`):

- `big_automata::replay::wire::ReplayProtocol` (3 methods, `org.townframe.bigsync.replay.*`)
- `big_automata::sync::rpc::SyncRpcProtocol` (3 methods, `org.townframe.bigsync.rpc.*`)
- `big_hive::keyhive_driver::wire::KeyhiveProtocol` (1 method, `org.townframe.bighive.keyhive.changed`)

Both big_automata protocols' wire types reach into big_automata's model:
`PartKey`, `ObjKey`, `PeerKey` (`ids.rs`, 445 lines), `Rev` (`rev.rs`, 487), `Fingerprint`
and `FingerprintSeed` (`fingerprint.rs`), `PayloadDigest`, `Generation`, `PartSummary`,
`LeafEntry`, `LeafPage` and `ObjPayload` (from `part_store.rs`, 752 lines, which also holds the
store traits), and `BucketSummary` (`part_store/bucket_summary.rs`, 162). The closure is leaf-like:
those files import only `crate::interlude` plus each other.

## 3. Can the node's router host big_automata with per-individual authentication?

**As built, no.** Exactly what is missing:

1. **Identity does not pass through dispatch.** The part store decides access by `PeerKey` from
   `TransportContext::Iroh { endpoint }` (`big_hive_iroh::requester`). Through
   `ServiceProvider` the service sees `Direct{LocalNode}`, so `requester` returns
   `Unauthenticated`. A provider kind that receives and forwards the transport fact (or a caller
   identity that is not a bearer capability) does not exist. `Caller` has no "authenticated
   peer" member.
2. **Dispatch's admission is a capability model with a domain-minted handle,** and a peer
   individual holds no capability from this node's authority. It would need an
   endpoint-authenticated variant of `Anonymous` (a listener-vouched identity, the way the Unix
   listener vouches the operator) that maps to a `Caller`, and a policy for what a peer may
   invoke. That is the ADR 037 "node-to-actor mapping" question, which is `big_node::peers`'
   record and is explicitly unsettled for hive individuals (ADR 066: connection identity is the
   keyhive individual, not the endpoint key).
3. **One router, many individuals vs one endpoint per individual.** ADR 066 forces one iroh
   endpoint per individual, and the part store is per `ServingNode` (`ServingNode::part_store()`).
   A shared service host would have to learn which local individual a call was addressed to;
   `TransportContext::Iroh` carries only the **remote** endpoint, not the local one. Either each
   individual gets its own host (what `IrohHive` does now: host and `XrpcRouter` per
   individual, mounted on that individual's endpoint ALPN), or the context grows a "local
   endpoint" fact.
4. **Payload shape.** Dispatch is JSON `Value` in/out, and the replay page is up to 16 MiB with
   `hold_ms` long-polls. It works (everything else is JSON too, and ADR 068 defers a binary codec), but
   it adds a decode/encode hop and ties a long-held call to dispatch's deadline.
5. **Lexicons.** `ServiceProvider::register` panics unless every NSID is in
   `method_lexicon::builtin_methods`. Registering big_automata (and `KeyhiveProtocol`) needs
   those NSIDs listed, which needs `method_lexicon` to depend on a core crate for them, which
   is the `_rpc_core` crate below (it cannot depend on heavy `big_automata`).
6. **The browser** hosts and calls the same protocols from the portable `service_utils_rs`
   core (`big_automata_web`, ADR 068 §5). `big_dispatch` and `big_node` are native, so
   routing the *only* serve path through dispatch would take that away. The binding crate
   must stay usable without dispatch.

What `service_utils_rs` already offers toward "services offered nicely on a single router":
`XrpcRouter::mount::<P, H>(host)` per unary method (any number of protocols on one router),
plus `iroh_protocol_handler`, plus `TransportContext::Iroh` stamping. So **a router mounting
many protocols over iroh already works**; `IrohHive::part_store()` is exactly that, for two
protocols. What is absent is the node-level composition: a place that owns the per-individual
endpoints and mounts every peer-facing service on each (big_node today owns one endpoint and
none of this).

So the two surfaces are really different:

| surface | who calls | identity | router |
|---|---|---|---|
| local API (UDS/TCP, later remote clients over iroh) | operator, nodules, clients | bearer capability, dispatch-admitted | `big_dispatch` |
| content protocols between nodes (subduction, replay, summaries, keyhive hint) | peer individuals | transport-authenticated keyhive individual | per-endpoint `XrpcRouter` |

The crate split makes the second look accidental only because the typed client sits in the
iroh crate; the separation itself follows from identity.

## 4. Proposal

### 4.1 `big_automata_rpc_core` (new)

Holds what `big_blobs_core` and friends hold: the protocol declaration and its wire
vocabulary, depending on `method_core`, `service_core_rs`, `serde` and little else, building for
`wasm32-unknown-unknown`.

Moves out of `big_automata`:
- `replay::wire` (`UpdateSession`, `SessionUpdated`, `PageSession`, `SessionPage`, `Route`,
  `Verdict`, errors, `ReplayProtocol`).
- `sync::rpc` protocol parts: `SyncRpcProtocol`, `summary`, `bucket` request/response/error types.
- Their transitive wire types: `PartKey`/`ObjKey`/`PeerKey` (ids), `Rev`, `Fingerprint`
  and `FingerprintSeed`, `PayloadDigest`, `Generation`, `ObjPayload`, `PartSummary`,
  `LeafEntry`/`LeafPage`, `BucketSummary`. `big_automata` re-exports them (or its modules switch
  to importing them), which is a breaking move of ids and revs. Per AGENTS.md I would change
  the paths rather than shim.

What stays in `big_automata`: the store traits (`PartStoreRead/Write/Serve`), laws,
the okv, drivers, machines, responder/server/client state machines, `BigSyncRpcClient`.
It depends on `big_automata_rpc_core`.

This also fixes the review's first complaint: a typed client crate then needs only
`big_automata_rpc_core` (plus `service_client_core_rs`) for its types, not `big_automata`
or the serving half.

Open sizing point: `ids.rs` and `rev.rs` are model types used by the whole crate. If the
operator prefers a thinner core, the alternative is a separate `big_automata_ids` (ids, rev,
fingerprint) beneath both. I would not split further without asking (symbol/crate
proliferation).

### 4.2 `big_hive_rpc_core`?

Only `KeyhiveProtocol` (one method, `KeyhiveChanged`) is declared by big_hive, and its error
type depends on `method_core` only. That is small enough that I would **not** create a crate
for it yet: either fold it into `big_hive_rpc` when one exists, or put it in
`big_automata_rpc_core` if the operator wants a single hive-wide content-protocol core. If a
second big_hive protocol appears (the facade design in `big-hive-facade-design.md` suggests
the facade will), a `big_hive_rpc_core` becomes right. This is a question, not a decision.

### 4.3 `big_automata_iroh` -> `big_automata_rpc`

Rename, per the operator. Contents: `PeerRpcClient` (generic) and `serve` (`ReplayService`,
`boot`, bindings), both depending on `big_automata_rpc_core` for protocols and on `big_automata`
only for the store trait (`PartStoreServe`), `Responder`, `ReplayServer`, `RpcResponder`. The
serving half cannot shed `big_automata`, because it runs the machines. `over_iroh` and the iroh
e2e/web fixture leave:
- `over_iroh` becomes a constructor in `big_hive_iroh` (it already has `IrohRpc`), or stays
  behind an `iroh` feature. `big_automata_web` also uses it, so it needs one home it can
  reach.
- the iroh e2e and `web_fixture` stay as tests/examples that depend on iroh as dev-deps (the
  fixture is a native peer for browser tests), or move to `big_hive_iroh`.

Dependents to update: `big_hive_iroh`, `big_automata_web`, root `Cargo.toml`
(workspace member), `x/big-automata-web.ts` and `x/big-hive-web.ts`, guardrails files,
public-api, ADR 068 and the three doc comments that name the crate.

### 4.4 How big_hive exposes services a node can register

Two exposures, matching the two surfaces in section 3:

1. **Peer-facing (what exists):** `ServingNode::part_store()` plus the `boot` host, mounted
   on a per-individual `XrpcRouter` and wrapped by `iroh_protocol_handler`. Generalise
   `IrohHive::part_store()` from "mount two bindings" to a list of mounted services
   (`KeyhiveProtocol` joins when the hint travels over XRPC), and the embedder only calls
   `IrohHive::register(router)`. That is the "all services on a single router" for the peer
   surface, per individual endpoint.
2. **Local-API (new, optional):** a `ServiceProvider`-compatible `Client<Proto>` per hive-level
   protocol (facade: register individual, open document, inspect) registered as `builtin:hive`
   on the node's dispatch router. That is where hive's operator-facing API would live, under
   the bearer-capability model, and it needs the NSIDs in `method_lexicon`, hence
   `*_rpc_core` crates. The replay/summary protocols themselves would **not** be registered
   there until section 3 items 1-3 are solved.

### 4.5 What nodules must do in `big_node` (their crate, not mine)

- Own the per-individual iroh endpoint(s) and call `IrohHive::register` on each endpoint's
  router; today `peers.rs` registers its own four ALPNs on one endpoint on `big_repo`.
- Decide whether `IROH_XRPC_HTTP_ALPN` on the node's own endpoint also serves the dispatch
  router (ADR 033 §3 remote clients). That is a different `XrpcRouter` from the per-individual
  content one. Both can coexist on different endpoints because ALPN plus one endpoint per
  individual keeps them apart, but the node's own endpoint is not an individual's.
- Add `Anonymous`-like handling for an endpoint-authenticated caller if peer individuals
  are ever meant to reach dispatch (section 3 items 1-2).
- Add the new core crates' NSIDs to `method_lexicon::builtin_methods` and its
  `allowed_dependencies`.
- Register any hive local-API provider (4.4.2) in `register_built_ins`.

## 5. Questions for the operator

1. Is the peer-facing content surface supposed to stay off dispatch (per-endpoint
   `XrpcRouter`, transport identity), with "single router" meaning the local API router plus
   one handler list per individual endpoint? Or should peer individuals be callers of dispatch,
   which needs section 3 items 1-3 designed together with nodules (transport fact in `Caller`,
   endpoint-authenticated admission, local-endpoint in `TransportContext`)?
2. The wire vocabulary of the protocols is the `big_automata` model (ids, rev, fingerprints,
   summaries). Move all of it into `big_automata_rpc_core` (my proposal), or split a smaller
   `big_automata_ids` first?
3. `over_iroh`: into `big_hive_iroh`, behind an `iroh` feature on `big_automata_rpc`, or somewhere
   `big_automata_web` also reaches? And do the iroh e2e plus `web_fixture` stay with
   `big_automata_rpc`?
4. `KeyhiveProtocol`: no `big_hive_rpc_core` yet (my proposal), or create it now so
   `method_lexicon` has its NSID?
5. Should replay's JSON-through-dispatch cost (item 4 in section 3) matter, i.e. is the
   deferred binary codec (ADR 068) a precondition for ever routing replay via dispatch?

## 6. Operator decisions

- **Phase 2a approved (lead, relaying the operator).** The uncontroversial half is done as a
  pure move and rename, with no behaviour change and nothing in `big_node`:
  - `big_automata_rpc_core` holds `ReplayProtocol`, `SyncRpcProtocol`, their request, response
    and error types, and the wire vocabulary (ids, `Rev`, fingerprints, `PartSummary`,
    `BucketSummary`, `PayloadDigest`, `Generation`, `ObjPayload`). `big_automata` re-exports none
    of it; dependents import from the core crate.
  - `big_automata_iroh` is `big_automata_rpc`. It names no transport now: the one iroh item,
    `PeerRpcClient::over_iroh`, was an inherent method on a type the crate defines, so it
    could not move to `big_hive_iroh` (the orphan rule) and became the transport-generic
    `PeerRpcClient::over_wire`, which `big_hive_iroh` and the browser host call with `IrohHttp`.
    The iroh e2e and the `web_fixture` example moved to `big_hive_iroh`, which already depends
    on `big_automata_rpc`, so there is no cycle.
  - **Not done: the method names in `method_lexicon`.** The core has a `schemars` feature with
    `JsonSchema` for every wire type (built and clippy-clean), but five of the six methods do not
    project to a Lexicon as declared (found by `method_lexicon`'s own
    `every_builtin_method_publishes_a_lexicon_that_passes_the_frame_check` with them listed):
    `updateSession` and `pageSession` carry `Vec<(TargetId, Route)>` and `Vec<(TargetId, Rev)>`
    (`prefixItems`), and the three sync rpc answers are a bare map (`partSummaries`,
    `leafBuckets`) or a bare array (`changedBuckets`), where a Lexicon body is an object. Fixing
    them changes the wire shape (pairs become structs, bodies become objects), which is a
    protocol change and not part of a pure move, so I left it for a decision. `closeSession`
    alone projects.
  - No `big_hive_rpc_core` yet (question 4 of section 5).
- **Still open:** whether peer individuals become dispatch callers (section 3, items 1 to 3:
  a transport fact in `Caller`, endpoint-authenticated admission, the local endpoint in
  `TransportContext`), and with it whether replay is ever routed through dispatch. Nothing in
  phase 2a presumes either answer: the peer surface still mounts per-endpoint `XrpcRouter`s
  (`IrohHive::part_store`) under transport identity.
