---
status: accepted
date: 2026-11-28
alias: ADR 068
related: [big-automata-membership-is-not-authorship, what-a-node-is, browser-runtime, dayframe-dx-architecture, xrpc-piece-interfaces]
---

# Cross-node RPC is declared as a service protocol, never as raw irpc

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-18, 2026-11-25 and 2026-11-27.
Decision 4 (removing the standalone irpc transport) belongs to the service-stack rework on another lane and had not landed on this stack at the time of writing. Checked 2026-11-28 at `7dcce3ed`: still not landed (`src/service_utils_rs/irpc_adapter.rs` exists and `big_cabinet` tests and the service e2e use `IrpcAdapter`).

**Evidence:** [`docs/scratch/adr-evidence/068.md`](../scratch/adr-evidence/068.md).

**Related:** [ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (the replay protocol this carries),
[ADR 033](2026-11-04-what-a-node-is.md) (the daemon on XRPC over a Unix socket),
[ADR 039](2026-11-19-browser-runtime.md) (the browser build the transport must satisfy),
[ADR 016](2026-10-23-dayframe-dx-architecture.md) (the irpc plan this narrows).

## Context

The old `big_sync` and `big_repo` made their remote calls with `irpc` directly, over QUIC (iroh). That was the plan in ADR 016: `irpc` and `irpc-iroh` spanning in-process and
daemon calls with postcard-typed contracts. It broke at the daemon hop, for a mechanical reason: `irpc`'s remote half is bound to QUIC. `RemoteConnection::open_bi` returns
`noq::SendStream`/`noq::RecvStream`, so it cannot run over a Unix socket, and ADR 033 put the daemon on XRPC over a Unix socket precisely for kernel peer-credential authentication.
The same limit applies to the browser, where the node has no raw QUIC and reaches peers through iroh relays over HTTP.

big_automata was ported to the service stack in 2026-11 (`service_core_rs`, `service_utils_rs`, `service_client_*`); big_hive had to follow, and it must run in a browser.

## Decision

### 1. Every cross-node call is declared with `declare_service_protocol!`

- A protocol is a `declare_service_protocol!` enum whose methods are `service_method!` declarations with a lexicon NSID (`org.townframe.bigsync.replay.updateSession`,
  `org.townframe.bighive.keyhive.changed`, ...). Nothing in big_automata or big_hive defines an `irpc` service by hand or calls `irpc` directly.
- The macro generates the typed contract once; the **transport** is chosen per hop: XRPC over HTTP is canonical, reached over iroh streams between nodes, a Unix socket for the daemon,
  and a direct in-process binding for tests and same-node calls. The `irpc` enum the macro emits is that in-process, same-node binding; it has no remote half in the browser.
- **This, over** hand-written irpc per crate: it cannot cross the daemon hop or the browser, and it fixes the wire to postcard types that only compile against the same build.
- It is a condition for leaving big_hive (the operator): big_hive must run in the browser, and "big_automata already runs in a browser, so big_hive should also easily run".

### 2. The replay protocol is three service methods; cancellation and principal are the transport's and the embedder's

- The replay protocol is `updateSession`, `pageSession`, `closeSession`, declared in `big_automata_rpc_core` (with the sync rpc protocol and the wire types they share, so a typed client or a Lexicon list needs no sync machines) and hosted by `big_automata_rpc`; the iroh binding is `big_hive_iroh`'s. A round is cancelled by the transport's request cancellation (there is no cancel
  message): safe because the server keeps no cursor (ADR 060 §5). **Which principal a caller acts as is decided by the embedder, not by the iroh endpoint**, so one transport can carry
  several identities (ADR 066). Revised 2026-11-28: that is now what the serving side does. `Sessions` holds, per peer, the principals it is connected as, with a default session per connection, so a peer may be connected as several of our individuals at once and a disconnect of one leaves the others (`0b7410e5`). The principal is still the embedder's word, not a field of each request.
- The sync calls (summaries, bucket list and leaves) are a sibling protocol, `SyncRpcProtocol`, on the same hosts.
- **This, over** an RPC that names a principal per request: the principal is a property of the connection/session the embedder establishes.

### 3. Rides on subduction versus rides on the service protocol

- **Subduction's own wire carries:** sedimentree sync, the keyhive rounds (`subduction_keyhive`, over the subduction connection, as the old code did) and ephemeral messages (wrapped from upstream
  `subduction_ephemeral` with its open policy; ephemeral is not stored). The handler that speaks sync, keyhive and ephemeral on one connection lives in the subduction fork.
- **The service protocol carries** everything subduction has no verb for: big_automata's part-store sync (its own connection over iroh) and big_hive's keyhive "changed" hint. Keyhive stays single-writer
  by routing the keyhive protocol's storage and ingest hooks through the keyhive driver.
- **This, over** a new keyhive protocol of our own: the old code already ran rounds over subduction's keyhive protocol on the subduction connection, and the lane that wired big_hive's production rounds was told to build on that and to stop and bring options if the protocol's shape forced a second keyhive instance.
  protocol is public to anyone with standing and benefits from XRPC's tooling.

### 4. The standalone irpc transport is removed; declarations move toward `structstruck` style (planned)

- `Transport::Irpc` was only `irpc::Client::local`, an in-process queue that duplicated the `Direct` transport with no production caller; it, `IrpcAdapter` and `Admission` are removed.
  Declarations will put method metadata on the struct, infer the NSID suffix from the identifier, and declare authority once as a constant. This is the service rework's cut A and cut B (a
  different lane); renames of wire names were approved by the operator.
- **Deferred:** a same-build binary codec on XRPC. Services and the router share the same Rust types and the lexicons are generated from them, so the only cost difference is JSON versus postcard
  plus HTTP framing. A same-build fast path would negotiate a build/protocol hash on connect, use postcard (or rkyv for large payloads) when it matches, and fall back to JSON. Built only if the service-stack
  audit or benchmarks show JSON costing real time.

### 5. The browser transport is iroh HTTP, relay-only

- In the browser the sync client is built on `service_client_iroh_rs`'s `Client<IrohHttp>` (HTTP/1 over QUIC, `n0_future`, relay-only), not on the native transport (`service_client_native_rs`, tokio `net`),
  so `big_automata_rpc`'s client (which names no transport; `big_hive_iroh` and the browser host hand it `IrohHttp`) builds for `wasm32-unknown-unknown`. A browser node also *serves* the protocols to its peers over iroh, from the portable core of `service_utils_rs` (no TCP or Unix serving).
  The service stack may be changed to support this (the operator's permission, 2026-11-18).

## Consequences

- One declaration yields a typed client, a server router and an in-process binding; the same protocol is reachable from the browser, the daemon and a peer.
- Two connections can exist between two peers: the subduction connection and the part-store service connection. With a connection per identity (ADR 066) the count multiplies.
- Anything above big_automata that wants a new cross-node call writes a `service_method!`, an NSID and a lexicon.
- A protocol revision is a wire change (renames were approved once); same-build postcard would add a compatibility handshake.

## Deferred

- The same-build binary codec.
- Removal of `Transport::Irpc`, `IrpcAdapter` and `Admission` (service rework cut A) and the structstruck-style declarations (cut B).
- Waking every held long-poll on every commit is O(n) (about two SQL queries per poll); moving held polls to subscriptions is deferred to the big_hive/big_repo phase.
- The `Send` bound on transport futures in a generic browser client.

## Review notes

These are critique, not decisions.

- **"Never irpc" is about declaration, not dependency.** The macro still expands to `irpc` derives, so every protocol crate names `irpc` (`big_cartridges_core`'s manifest says so). The rule that matters is "declare
  through the macro"; a reader could take "never irpc" to mean the crate disappears.
- **Cut A has not landed here.** `IrpcAdapter` still exists in `service_utils_rs` and is used by `big_cabinet` tests at this stack top. The ADR records it as decided; whether it is
  still wanted given the macro's in-process binding is the nodules lane's call.
- **Two transports to one peer.** Having the keyhive rounds on subduction and the part-store sync on a second service connection doubles handshakes per peer. Under ADR 066's connection per identity that is
  two connections per (identity, peer) unless the service protocol can ride the subduction connection. Not examined. Since 2026-11-28 the per-identity case exists (the Hub keys connections by (individual, peer, connection)), so the count is real and still unmeasured.
- **The principal mapping is the embedder's and nothing checks it.** "Which principal a caller acts as is decided by the embedder" is also where authorization happens; a bug there exposes a part. There is a
  responder test per law but I found no test that two principals cannot see each other's sessions across the service boundary.
- **Browser relay-only means every browser peer connection goes through an iroh relay.** That is a metadata exposure to the relay operator and a latency cost; it is a limit of the transport, not of this decision, but
  it interacts with ADR 067.
