# Nodule runtime and dispatch ledger

Status: Active
Owner: Townframe maintainers
Updated: 2026-12-15
Scope: The nodules lane's decision ledger: the standing decisions made with the operator, the current state of the stack, the to-do list, what is deferred and what awaits the operator. Read this first after any context compaction, together with AGENTS.md, `.agents/skills/pr-stacks/SKILL.md` and the ADRs it points at. History, measurements and per-slice landing notes are in `nodule-runtime-ledger-archive.md`.

## How to use this ledger

- Append decisions with the date. Never silently rewrite one; mark it superseded and say by what.
- A decision that an ADR now states is condensed here to its operative rule plus the ADR pointer. The ADR is normative; this ledger is the working log.
- Keep **Current state** and **To do** current whenever work starts or lands. Delete finished to-dos from the list (the git log is the record); put long-form reasoning in the archive, not here.
- Trimming: move text verbatim into the archive under a dated heading and leave a one-line pointer in the **Archive index**. Nothing is deleted.
- Don't re-ask settled questions. Check the archive's "Open questions" block before asking the operator something.
- The ledger is a stack-layer doc: a small update that records one layer's work rides in that layer; a substantial batch of decisions is its own docs layer (pr-stacks).

## Standing decisions

D-numbers are stable names; the archive holds each one's original text.

### Dispatch and the runtime (ADR 027, 045, 046)

- **D1/D2. The runtime models services, facilities and lifecycle; everything else is a binding.** Dispatch is the runtime's XRPC reverse proxy in `big_dispatch` (D17): stateless per call, ocap admission, NSID to provider resolution, readiness gating, then forward. Routing table modelled on wash `Router`: a sync snapshot lookup with a reverse index per provider, driven by the reconciler, unbind idempotent. Providers: `BuiltIn` (typed client) and `Wasm`. Settle runtime and dispatch design questions by gRPC/Envoy/wash/XRPC precedent and name it.
- **D2c. Router states.** A not-ready provider is uncallable by construction (`ProviderState::{Ready, NotReady}`). A disabled nodule is unbound, not registered NotReady. `Denied` is decided before lookup so callers cannot probe which methods exist. Authority prefixes match whole NSID segments.
- **D2/D2e/D39. One instance per dispatch; authority is a header.** A fresh wash instance per call (`pool_size: 0`). Nodule-to-nodule calls egress to the reserved authority `dispatch.local`; the caller identity is the workload's actor (from the unforgeable workload id), the guest supplies only a capability id, dispatch checks the cap's holder is that actor. No other egress except `#net` (D52-D56, ADR 049). The header contract on every hop: `Authorization: Bearer <token>` (bare capability id to and from a guest), `x-nodule-capability` (the nodule's own grant), relative `x-timeout-ms` re-derived per hop, `x-request-id` per hop, W3C `traceparent` for the chain, `idempotency-key`. An exhausted budget has one error, `ContextError::DeadlineExceeded`; an already elapsed deadline fails fast (gRPC).
- **D22. HTTP-shaped calls.** The caller's credential is a header and request context, never a body field. UDS peer credentials are an internal request extension, never a header a client could forge; reverse-proxy rule if a hop ever needs headers (strip client copies, then set). Peer credentials stay behind `cfg(unix)`; Windows later over TCP with a token. Resource capabilities that designate what is acted on (`capability: CapId` on doc, drawer and blob data operations) stay in the body.
- **D6. Physical rules.** No I/O on admission. Validate against the Lexicon at the edges only. No durable write per non-durable call. Keep the provider behind a service boundary so the Wasm host can move out of process.
- **D41. Method Lexicons (atproto precedent).** Every `Method` carries an atproto Lexicon emitted from its request/output/error types (`method_lexicon`); dispatch validates input before and output after `Provider::call` (400 `InvalidRequest`, 500 `InternalServerError`); GET query strings are coerced by the Lexicon's `parameters`. Errors: XRPC `error` is the outer variant name, `message` its Display. Bodies are objects (lists are wrapped), query requests are flat primitives.
- **D31. Transports.** Remote clients use HTTP and WebSocket over iroh; no TCP listener for clients, no TLS on TCP. GET/query through `/xrpc` is plain to-do work (done in D41 step 4).
- **D45 / ADR 045.** Method routes (`dispatch.route/<pattern>` datums, longest match wins, privileged `nodules.setMethodRoute`); slot takeover is an explicit dev hook (`node.json` `dev.allow_slot_takeover`, `day carts dev-takeover`), not a default. Methods declare `privileged`; a scope carries a monotone `privileged` bit and the `*` authority.
- **D46 / ADR 046.** Services other than the cabinet program on the docs service, not `big_repo`. The work list is four cabinet services: (A) membership/access watch plus list and get, (B) doc materialization watch, (C) doc interest/readiness lease, (D) the node's own peer id. Sync and transport plumbing stays below the cabinet.

### Cartridges: identity, manifest, config, init (ADR 028, 044, 047, 049, 050)

- **D8/D34. Plug is renamed cartridge ("cart").** One package format for every kind; micros and nodules are the classes of thing it contains. Config is node-local: syncing it is backup and never activates anything on another node. Manifest requests, configuration grants, capabilities are minted from grants: one auditable story, answerable statically.
- **D10-D13 / ADR 028.** The registry is a catalog (a grouped drawer), not an enabler; runtimes are its node_modules and own enablement, downgrades, grants and readiness. Id is `<DID>/<name>`; every fork is a new id; a substituting fork is an explicit node-local act; upgrades accept only monotone versions from the same id and never widen grants silently. Dependencies are by NSID (a breaking change is a new NSID; `minRevision` for growth); plugs vendor the Lexicons they depend on; the lockfile records resolution at enable time. Retention is by reference (the enabling runtime's own drawer pins the blobs), not leases.
- **D7 / ADR 047 §8.** Initializers: `initialization` is an ordered list, each entry with its own `key` and mode (`Once` per node per revision, or `EveryStart`); done-ness is host-local SQLite keyed (cartridge, key, revision); idempotency key `nodule/<cartridge>/<revision>/<key>`; the nodule is `NotReady(Initializing)` until its inits pass, `InitFailed` is retried on the next reconcile trigger. An initializer targets only an operation its own cartridge implements (foreign targets dropped 2026-11-17). Init calls run off the state actor and stale results are dropped by epoch.
- **D40/D57/D58 / ADR 050.** Cartridge = shared infrastructure (identity, Lexicons, components, permbinds, settings, grants) plus an open `$type` list of surfaces (nodule, micros, later editor, tiles); several micros are allowed. A micro's `requires` is replaced by permbinds plus `uses`; `publications` becomes `endpoints`; contributions are written by a micro's `initialization` or declared statically (both first-class); `#method` is routed by NSID, `#callback` is reachable only through a held link; built-in micros get synthesized host cartridges under the local DID. Contributions carry no authority yet: any micro may write any row for now, with per-contributor scopes kept as bookkeeping. Crates follow `<product>_core` / `_nodule` / `_micro`.
- **D42/D54 / ADR 044.** One config document per cartridge in the shared config drawer (cartridge-declared settings datums, one datum per grant, so each grant has its own signature and author) plus one per-node document for installs, pins and enablement. `install` holds a `DatumPin`. `resolveCartridgePin` resolves a pin as the revision it selects (the registry reads the envelope at the pin's heads and checks it as a publish does); `awaitCartridgeGrants` long-polls a cartridge's grants (operator only; revision is `<boot uuid>.<feed seq>`).
- **D52-D56 / ADR 049, FDR 009.** One permission model: a doc scope reaches drawers with separate read and write datum kinds; a doc named directly in a scope keeps its own kinds; `branch` needs the whole source, `merge` is checked per datum changed against the actor's write kinds; a drawer reach reads the drawer's own document (D55). Grants are per-cartridge datums in the person's nouns (drawer, cartridge, net, method, authority). A runtime grants itself first, then its children: a created drawer is owned by the `nodules` service actor, which grants the cartridge actor; a grant made from a capability lives only in memory, so the service's hold on a granted drawer is durable. A nodule may create its own drawers by default (XDG-style; check with the automata drawer rework before building). Missing authority is the cartridge's `MissingAuthority`, carried across cartridges; drawer and docs calls keep `Denied`.
- **Grants survive uninstall (2026-11-19).** Uninstall removes the install (pin, artifact references, dev takeover) and nothing else; settings and grants stay in the cartridge's config document and the service's durable drawer hold is released only when no accepted grant names the drawer. Removing them is explicit (`setCartridgeGrant` revoke, `clearCartridgeConfig`).
- **`#net` (D53/D56 / ADR 049 §3).** Deno `--allow-net` syntax: `host` any port, `host:port` one, no scheme, IPv6 as `[::1]:8000`. Loopback, link-local, the metadata address and private ranges are denied by default, and every address DNS returns is re-checked; the machine's loopback is reachable only through the sentinel host, gated by a per-cartridge port allowlist and a node switch. Redirects are checked per hop. `Cx::fetch` streams. Grant `grant/net/<host[:port]>`.
- **D47/D49.** Week focus was the permission model as one story and micro/nodule isomorphism. Sandbox and volume are Docker-shaped `localState` kinds (ADR 047 amendments b-d, proposed not accepted; ADR 051 carries the guest filesystem now).
- **Vocabulary (D56/D57/operator).** UI says cartridge; relay over backup; micro/nodule/host-boundary vocabulary is this lane's to lead, and claytxt is told before anything they use changes. Prefer WASI interfaces over bespoke host APIs; micro-to-micro stays host-mediated; WIT `implements` (labelled exports) is not usable for Rust guests yet (wit-bindgen #1551), so routines keep one `wasi:http/handler` export with routing inside. Shared code between `clay_mdk` and `big_ndk` goes in the shared crate; nodule-only things stay in the NDK.
- **D50.** Sidecars are stored as JSON text checked by their own `contentSchema` (ADR 021 §3). "Any JSON" datums are an existing Lexicon pattern: a record whose `value` is `unknown`. clay_collection's leased partial replication stays required (each micro has its own address space). This lane owns `clay_docs` (typed docs layer, the node-fed mirror, query mounts).
- **D51. Reviewable wire surfaces.** Every published Lexicon and sidecar is a checked-in snapshot with an evolution check (items 1-2, #170, plus per-item `since`/`deprecated`/`unstable`, unstable by default pre-release, stabilizing needs the operator's sign-off, ADR 021). Still to come: the manifest-contents snapshot (waits for real built-in cartridges) and the datum slot registry.

### Authority, identity, the operator (ADR 037, 043)

- **D4.** Authority is ocap throughout; do not hard-code drawer-only grants. Readiness is per service/provider.
- **D24/D28.** Installing a cartridge uses the caller's capability, not a standing service grant, and takes a cartridge in whatever form it arrives. Blob retention targets only inventories the node can write; a write keyhive refuses becomes a typed error mapped to `Denied`.
- **The operator is superuser only through its root capability (2026-11-19, #245 node-68).** The operator identity check was removed: there is no operator in service configs, and the operator converts its standing into whatever grant it wants through the root capability. This supersedes the old wording that a same-uid UDS peer "is the operator".
- **D43 / ADR 043.** The CLI is nobody by default; operator access needs a protected secret (keyring). Clients pair, then hold a persistent identity as a subsystem actor of their app; the credential is identity not authority; authority comes only from grants. The pairing ADR is sequenced with ADR 037 (b), channel identity. "Pairing" may be renamed "enrollment".
- **D33/D56.** Every keyring secret is scoped by node id; the node's identity seed lives in the keyring (via `secret_utils_rs`; a systemd-credentials backend exists, the kernel-keyring fallback warns), `node.json` keeps the public node id. Sockets are `$XDG_RUNTIME_DIR/day/<node id>.sock`.
- **D53.** iroh public relays (n0) stay off by default; an opt-in `node.json` setting may name our own relays.

### Data model, storage, perf rules

- **D27/ADR 020.** The datum gate verifies each signature at its introducing change and that the value at the combined signature heads equals the value now; hidden losing-conflict operations are not checked and there is no erasure guard (anyone with write access can break a doc; the gate defends against forgery). Reference defs are Lexicon defs (`org.example.daybook.defs`, `#datumPin` etc., ADR 035); dtxt: URLs are node-side (this lane owns everything below intxt).
- **D32/D33.** Datums follow Lexicon and Automerge scalars: no integer width formats (bounds only; `minimum >= 0` stores `Uint`), floats are one f64 decimal string, `F64` not `Float64`, no tuples or 128-bit/pointer-sized leaves.
- **D25.** Scale is a benchmark: set targets from napkin costs, measure in release, measure memory. Targets: note create about 5-20 ms and flat with drawer size; 10k notes replicate in tens of seconds to minutes. `big_node::e2e::costs` holds the harness; the growth pin must not be loosened.
- **D29/D30/D36. big_repo is a rewrite candidate** (after the upstream keyhive/subduction rewrite). Until then fix obvious costs in place and flag every wrong turn to the operator; fork fixes go straight into our keyhive/subduction forks (`townframe-changes`), ported at migration. No caches or LRUs before the low-hanging costs are fixed. Flagged and unfixed wrong turns are listed in the archive (D30 block).
- **D37.** Many nodes in one SQLite database is not a goal. Test threads under load and ledger housekeeping are the manager's call.
- **Command ids** are per-node retry protection (7-day ledger, `DONE_TTL_MICROS`), not cross-node identity; documented on `CommandId` and the create methods.
- **Concurrent document creation** (the intxt meta-doc race) is the cabinet's weak spot: get-or-create on the synced roster was rejected by the operator (fails with writers offline). Interim rule: `CreateMetaDoc` must never silently repoint an occupied `(root, kind, name)` slot; keep both or refuse with a typed error. Needs a general design conversation; coordinate with the automata drawer rework.

### Node shape and CLI (ADR 033, 038, 042)

- **D14-D20 / ADR 033.** A node owns its data and is its sync identity; `big_node` knows no users; services, clients and attachments; three access paths (in-process, UDS with a token handshake, network with a capability per call); nothing assumes one node per process; networking and peers belong to `big_node` with one key for keyhive and iroh and an embedder-supplied peer policy.
- **D21/D48 / ADR 038.** Sisters and mothers vocabulary is unsettled: first enumerate the P2P forcing functions (`docs/scratch/p2p-requirements.md`), then name the relationships. A plain node syncs only drawers it remembers with `mirror: true`; a relay mirrors every drawer it is made a member of. Inbound admission (F11): a non-relay node accepts inbound only from sisters.
- **D42 CLI.** `day node init|start|stop|status`, `day carts`, `drawers` (keyhive verbs: `add-member`, `revoke-member`, `remember`, `forget`), `exec`/`x`, `grants`, `dump`, `completions`; plural namespaces accept the singular. `day` never builds source. Whoever opens the node serves its socket under the lock (holder-serves, #100).
- **Client code vs methods (D42).** Default to client code writing with its own capability; a method is for durable or multi-step work and as an authority boundary for weakly privileged callers.
- **D35/ADR 042.** User-facing a cartridge offers commands; developer-facing they are XRPC methods. Local-only methods (`blobs.importFile`) are refused unless the call origin is local (ADR 042 §3).
- **D38.** `big` is the backend framework (nodule kit `big_ndk`), daytxt the app, dayframe the user's computer, webnode the browser deployable; where frame ends and node begins is undecided.
- **D48. PDS.** Starts as a separate service (off the shelf: rsky-pds, atproto-crates); every node is a PDS is rejected; the border between daytxt and the atmosphere is the question (draft ADR 048).

### CLI conventions (2026-11-19, D57 follow-up; landed #250 node-73)

- One fallible writer `Out` (`src/day_cli/out.rs`); a closed stdout exits 0. `--json` on every data command.
- Tracing at info only for a foreground `day node start`, otherwise warn unless RUST_LOG is set. INSTR is off by default (`instr=info` opts in).
- Exit codes are in the top-level `--help`. Colour only on a TTY, honouring NO_COLOR.
- `cargo x cli docs|man` generates `docs/cli/day.md` and the man pages; shadow-rs supplies `--version`.
- Miette is deferred until commands edit or consume text.

### Verbs (2026-11-19; #246 node-69)

- `day node start` runs in the foreground, `--bg` backgrounds it, there is no `run`, and the daemon module became `serve`. User-visible wording says "server".
- `day dump <what>` is a raw debug view of the node's drawers, docs, carts and grants (#247 node-70); it is a debug UI, not polished on purpose.
- Typed node calls: `NodeClient::call<M: Unary>`; commands no longer hand-build JSON.

### Guest VFS, ADR 051 (draft, #251; 2026-11-19)

- The guest filesystem is the working mount plus `materialize`. Every local state comes with locks (there is no single-writer rule). Visibility is private by default.
- Public permbinds are inheritable ("option 2", operator 2026-11-19).
- A virtual `wasi:filesystem` is deferred.

### Smaller 2026-11-19 decisions

- **Lexicon maps render as `unknown`**, consistent with the other scopes.
- **Sharp-edges (#249 node-72).** `DocsError::DocNotFound` and `UnknownHeads` carry `doc_id`. Open, recommended: ids on `UnrelatedHistory` and `Conflict` (yes); keep the `CommandId` name (yes); location and backtrace only under RUST_BACKTRACE.
- **`getNodeInfo`** should also report drawer ids (present, originated, config) so `day dump node` can walk them (To do).

### Operator policy (2026-11-24)

- PRs open as soon as possible. Push everything from the laptop and mothership, WIP included. Mothership is being retired for an x86 device. Each stack layer is the lane's own place to push freely.
- The lesson: 13 layers sat unpushed from 2026-11-19 to 2026-11-24.

### Operator decisions (2026-11-24, micros and the node SDK)

- **The micros layer is a cartridge (ADR 052 rewrite).** "Let us indeed try to make the micros layer itself a cartridge." The `micros` service is a nodule in the core cartridge, not native node code. It opens `micros/<cartridge>/<micro>` actors under its own actor (one segment per open) and mints narrowed dispatch, docs and blobs handles from handles it holds: ADR 049 §6.1's "a runtime grants itself first, then its children". What stays native: the authority, dispatch, the cabinet and the `nodules` host. Kept from the claytxt agreement: the `attach` batch form, `awaitHandles` over a set, mounts that never block, the actor capability staying in the host, the separate guest-egress listener stamping `Origin::Remote`, the daytxt cartridge for built-in micros, `review.json` going away. Re-mint is lazy: `awaitHandles` long-polls the grant feed and re-mints itself (no background follower); a native follower is the fallback if the trial fails. ADR 052 is the amended text; it carries the To-confirm list.
- **The core cartridge (ADR 053, new, draft).** The node's built-in surfaces ship as one preinstalled cartridge pinned to the node build, which cannot be uninstalled or disabled; its Lexicons become the source `node_type_libraries()` reads (admission, dispatch and `big_nodule_core` validation, the schema compiler, the wire-surface snapshot). Bootstrap rule proposed: admission reads the copy embedded in the binary, never the store; the store's record is for audit and is rewritten when it differs. Upgrades follow the monotone rule; a binary older than the install refuses to boot. Catalogue of what else moves (host-internal datum tags, built-in methods' Lexicons) is in the ADR. Supersedes the "core cartridge" to-do below. Open: who signs the preinstall, embedding vs fetching the micros component.
- **Descendant-scoped authority (node-78).** `openActor` and `mintCapability` stop being `privileged` when the new actor or the `subject` is strictly under the caller's own actor (`attenuateCapability` and `retractCapability` are already unprivileged). Plus an explicit runtime permbind, granted once at install of the core cartridge, that lets the micros nodule read other cartridges' installs and grants (`listCartridgeGrants`/`awaitCartridgeGrants`). Open: pinning `mintCapability`'s free-form `object` to a held handle.
- **`getNodeInfo` reports drawer ids (node-79).** Present, originated and config drawer ids, so `day dump node` can walk them (this is the existing to-do, now a layer).
- **ADR 053 accepted (2026-11-24, relayed by claytxt).** The micros component is embedded in the node binary (the GUI must work standalone, no network at startup). The core cartridge's id is `<node publisher DID>/core`, signed by the node's own key (`big_cartridges` publish signs unsigned envelopes in the node's namespace), so no build-time key exists and the id differs per node; nothing references it by id. A downgrade falls out of the registry's `Downgrade` rule.
- **Micros actors (2026-11-24, operator).** One subsystem actor per runtime: `micros` → `micros/<cartridge>` → `micros/<cartridge>/<micro>`, a sibling of `nodules/<cartridge>`. The node opens `micros` at boot and the core cartridge's nodule acts as it, so its micros are its own subtree and node-78's `openActor`/`attenuateCapability { subject }` reach them with no new privilege (holder binding is why it must be the nodule's own actor, not a handle it holds). A privileged micros subsystem was the rejected alternative. ADR 052 is reframed: the node manages micro installs and authority, Clay runs the micros; `micros.attach` is renamed `micros.handles` (node-82).
- **D83. No CLI-extension surface.** The node is a shared service plus an SDK; products (`day-intxt` and the like) are clients of the node, not extensions of `day`.
- **D84. Git-style plugins.** Standalone product binaries are `day-<name>` executables found on PATH; built-in subcommands win over a same-named plugin.
- **The SDK builds on `day_node`.** claytxt's `day_node` crate (`origin/stack/claytxt-55-ledger`, commit `99e39289`) already holds the node dir, `node.json`, the boot lock, booting in process and finding a running node's socket (`Reached::Attached`), shared by `day` and the GUI. What is left in `day_cli` is the typed client (`NodeClient`, `call<M: Unary>`); it goes into or beside `day_node` (proposed: a `client` module). The `big_node_client` crate proposal and lifting everything out of `day_cli` are withdrawn. Merge hazard: #239 (seed keyring) and #250 (CLI conventions) changed `day_cli/context.rs`, which claytxt moved into `day_node`; the second to land moves those hunks by hand.
- **The GUI attach plan.** The GUI is a client of whoever holds the node: `find_or_hold` attaches to a running `day` node's socket (operator authority over the Unix socket's peer credentials), or, with no holder, boots in process and serves the socket so `day` run next attaches to the GUI. It calls `micros.handles` and `awaitHandles` and signs for each micro with the `actor` capability the host keeps; micro calls go over the separate guest-egress listener. A holder handoff was rejected (ADR 052 §10). Order of work is ADR 052 §11.

### Webnode week (operator, 2026-12-01)

- **Priority:** big_node on the web, on big_hive. The port is the occasion to review and productionize the big crates, not to move code as is. Benchmarking comes with it.
- **Boot speed is critical, on the web above all.** The boot steps whose cost grows with the corpus (`docs/scratch/big-state-machines.md`) get fixed or moved off the boot path.
- **Cross-service transactions are a code smell.** Each fact has one owner; a service's own state (the hive's, for the cabinet) commits in one transaction; work that spans services is a wflow (#117). big_hive lives in `node.sqlite` and the cabinet is the only crate that talks to it.
- **Workers move onto the wflow path** (the blobs workers first). A wflow interrupted by a restart cleans up instead of continuing; job idempotency keys can be minted deterministically from the work they key.
- **Workers reuse landed machinery:** the walker and keyed scheduler where the daybook_core originals used them, and big_automata's machinery for eventually consistent systems as it fits.
- **Blob fetch retries:** a transiently failed fetch stays parked until an unrelated fact changes it. That is a bug: retry with backoff.
- **Catalogue every state machine in the big crates**, incrementally (`docs/scratch/big-state-machines.md`).
- **Not now:** durable capabilities. `owner.lock` stays.
- **To design (2026-12-01):**
  - **What "booted" means**, and the API for a request that reaches a nodule not yet ready (lazy start, waiting vs refusing), mapped onto the nodule lifecycle and on how claytxt's micros call nodules.
  - **Nodules start lazily.** Boot doesn't compile or start components; instances are already per call.
  - **The cartridge registry** rescans its drawer from the beginning on every boot and keeps a non-derivable `first_seen` record: redesign.
  - **Blob lifecycles**, including imported external files (what their removal means and what must happen then), and an ownership/retention redesign, soon.
  - **Nodule routines the way daybook_core ran them** (processors triggered by changes, on wflow). Initializers are routines.
  - **The web runtime** is wcmp (claytxt's) for components, and big_automata's iroh-on-web for the network.

### Webnode runtime seam (operator, 2026-12-04)

Settles "port wcmp `wasi:filesystem` + wash workloads + host plugins, strip wash further, or abstract". The answer is none of those as a port, because the abstraction already exists at the right level.

- **Own the web host; wash stays the native engine's host.** No wash port to wcmp, no further stripping, no new abstraction beyond `wasm_rt` (engine seam), `big_nodule_rt` (host logic) and `NodeComposition` (platform seam). wash's residual value (workload lifecycle and pooling, quotas, volume preopens over `std::fs`, an inbound HTTP server, plugins, OCI, OTEL) is native-only by construction and typed against a wasmtime store; the browser's equivalent is already ours. Our fork's delta stays exactly: in-process `Ingress::dispatch_request`, `EngineBuilder::with_guest_stdio`, the P3 trap backtrace.
- **`wasi:filesystem` over OPFS is opportunistic and upstreamable, not on the prize path.** It is the one host function genuinely missing on the web; it belongs in the wcmp ecosystem, not in townframe. Until it exists a spec carrying a mount is refused and a nodule that needs `/work` cannot run in the browser.
- **`#net` on the web: refuse for now.** *(Superseded 2026-12-14 for browser-compatible `#net` targets, and built 2026-12-15; see "Fetch isomorphism, host keyring, and MVP local-state bearers" and "Slice 1 landed" below.)* If a cartridge needs it, copy wash's `allowed_hosts` matcher and address policy (`egress_policy.rs`, engine-free) into the existing `authorize_net` path and put `fetch` behind it. That is the one place a copy is worth taking; a pluggable runtime would not reach it, because the browser cannot pin addresses and its client is `fetch`, not wash's hyper pool.
- **wash's workload layer and host plugins are not webnode concerns.** Workloads/pools/quotas are things the node already provides for its own nodules and a browser node has one tenant; plugins exist so a guest reaches named host services, while our services are in-process through `dispatch.local` (`big_nodule_rt::egress`). They belong to the wasmCloud-as-server ambition, which is deferred below.
- **wasmCloud as the server-side host is deferred until there are paying customers** (operator: "aspirational and might be a bad idea"). If ever, move *execution* behind `ExecutorDeps`/`wasm_rt` (control plane/data plane seam); never move the node into wash, because the node is a host, not a workload.
- **Documented aspiration, not scheduled:** the node itself compiles to a wasi target, so there are no per-platform node crates; the only platform-specific part is what launches new wasm units for nodules (a native executor, or the page's polyfill engine) plus the ordinary platform capabilities (clock, random, sockets). Same shape as `wasm_rt` today, widened until the node is a guest of a wasi host.

What the code says, at this date (so the decisions above are checked against facts, not memory):

- **There are no volume mounts beyond `/work`.** The native executor starts each workload with one wash `HostPath` volume mounted at `WORKING_MOUNT` (`/work`), made by `WorkingMounts` beside the blob store and removed with the workload (`big_nodule_wasm`, `big_nodule_blobs`). `localState` in the manifest is today a declared kind (`Sqlite`) that admission accepts and nothing in the big runtime provisions; the daybook runtime had that via the wash sqlite plugin.
- **Blobs reach a guest two ways.** `blobs.read`/`stat`/`put` over `dispatch.local` return bytes with no filesystem (body cap `MAX_BODY_OCTETS`, 64 MiB); `materialize` (ADR 051 §2) puts a blob into the workload's own `/work` as a file, waiting until the call's deadline and following the handle while the mount lives.
- **The blob-in-mount tests are native-only.** `big_node/e2e/nodule_wasm.rs::a_wasm_guest_materializes_blobs_into_its_working_mount` runs on the wash executor with `big_blobs_native::filesystem`; `big_nodule_rt`'s own suite boots with `mounts: None` and unit-tests `materialize` only against a fake mount. Deferring `wasi:filesystem` therefore breaks nothing today, but that e2e stays native, and a web executor booted without `Mounts` answers materialize `501` (and `wasm_rt_wcmp` refuses any `HttpSpec` carrying a mount). The core cartridge's guest imports only `wasi:http`, so the prize path is unaffected.
- **No scheduler and no resource API yet.** Dispatch routes an operation to the executor's provider, which calls the component; every call is a fresh instance (`pool_size: 0`). Nothing caps concurrency per cartridge, queues a call, or bounds it beyond the XRPC deadline header; `HttpSpec` carries only `max_body_octets` and `working_mount`. `wasm_rt::Limits` (fuel, memory) is declared but unenforced: both backends return the all-false default, wash runs stores at unlimited fuel, and only wasmtime's 64 MiB pooling memory cap applies; wcmp enforces nothing, so a looping guest wedges the page's worker until a watchdog exists.
- **wash host plugins are in use, but not in `big_node`.** The daybook runtime registers `DaybookPlugin`, `StatelessViewPlugin` and `wash_plugin_sqlite::SqlPlugin` (`daybook_core/rt.rs`), and `daybook_cli` adds `townframe:api-utils/http-service`; `wash_plugin_wflow` is the wflow host. `big_nodule_wasm` registers none: nodule guests reach the node through `dispatch.local`, served in-process by `big_nodule_exec::egress`.

### Fetch isomorphism, host keyring, and MVP local-state bearers (operator, 2026-12-14)

- **Isomorphize `wasi:http` (`fetch` and `dispatch.local`) across nodules and micros (owed soon).** Link `wasi:http/client@0.3.0` into both micro hosts (`clay_rt_wcmp` via `wcmp_wasi::http` and `clay_rt_wasmtime` via `wasmtime_wasi_http`) wired to the same `Egress` (`dispatch.local` + `authorize_net` + `NetClient`) over the actor and `{ dispatch, docs, blobs, drawers }` handles `micros_nodule` already mints. Nodules and micros then share one typed XRPC and `#net` `fetch` client, leaving Clay's bespoke WIT strictly for presentation surfaces and collections.
- **Host keyring service (owed soon) and threat-model boundary.** Follow up soon with a host keyring service backed by `CoreNode`'s `SecretStore` and `KekProvider`, separating opaque/bearer secrets (OS keyring natively; WebCrypto-sealed `secrets.sqlite` on web) from non-extractable host-managed keys (`sign`/`seal`/`open`, e.g. for DPoP), private to the owning cartridge by default with explicit `public`-permbind sharing when an auth-broker cartridge opts in. Keep provider-specific GitHub/forge auth logic out of the host runtime: protecting a guest's secrets from *other* guests is separate from hiding a guest-supplied secret from the owning guest itself. Generic host OAuth or sender-constrained auth can layer on later.
- **MVP bearer storage (`intxt` / `forges` MVP): private `localState` SQLite.** For the MVP, store PAT/bearer tokens in a cartridge-private `localState` SQLite database (`StateKind::Sqlite`, ADR 051 §3.1, provisioned host-side over `sqlite_rs` on both native files and webnode OPFS `WebDb`, never synced and refused to other cartridges). `forges` is one cartridge contributing both a `nodule` (headless typed forge reads holding `#net`) and a `micro` (sign-in/settings UI); `intxt` calls `forges` through `#method` permbinds and grants without holding `#net` or forge credentials.
- **`#net` browser-compatibility gating (`PermbindNet`).** Supersedes the blanket web `#net` refusal above: carry browser-`fetch` compatibility on `#net` permbinds so browser-workable targets (HTTPS, CORS-capable endpoints, no WHATWG-forbidden headers, no manual `3xx` `Location` inspection) share equivalent rules on native and web, while `#net` permbinds requiring non-browser HTTP cannot be granted on a webnode or lowered into active webnode `RoutineCapabilities` (`Required` routines stay `NotReady` with an explicit platform refusal rather than failing mid-call on opaque CORS errors; `Optional` native-only `#net` permbinds degrade cleanly).

### Slice 1 landed: the `#net` profile and the browser client (2026-12-15)

On `diag/heavy-lost-write`: `e1f79cb46` (ledger), `307105271` (the egress adapter), `fb6b133c7` (`PermbindNet.browser`),
`5c3223d38` (the shared policy, the platform value and both redirect loops), `f06937bd1` (the browser client) and `bfa9956d8`
(ADR 049 Review notes). Tested in `4be0351ef` (both redirect loops, behind `big_nodule_rt::egress::NetTransport`, against a
scripted destination) and in `src/big_node_web/e2e/node.spec.ts` (the `?port` scenario performs `#net` from the worker: refused
ungranted, granted through the page's `fetch`, a redirect followed, another host, plain HTTP and a `cookie` header refused; the
HTTPS fixture is `x/big-node-web.ts`'s second listener, reached as `net.example.org` by the spec browser's resolver rules). The
decision is in ADR 049's Review notes; this is what the code does and what it does not cover.

- **The egress adapter no longer answers a guest with a lie** (`wasm_rt_wasmtime::EgressAdapter`): every response header reaches
  `wasi:http`, and a transport failure or an over-cap request body is an `internal-error`, not a `502` a guest would read as the
  destination's answer. The more precise `http-request-body-size` is owed with the isomorphism work.
- **A `#net` permbind states which client performs it** (`browser`, true when absent). `big_nodule_exec::egress` holds the rules once:
  `authorize_net` answers with the `NetProfile` of the permbind that allows the request, and a browser-workable request is held to
  HTTPS, the browser's verbs, its forbidden request headers, URL credentials and hidden `Set-Cookie` on every platform.
  `MissingAuthorityLookup::authorize_net` takes the platform: a routine that takes both profiles for a host is allowed by the native one
  on a node that can perform it and by the browser one on a node that cannot, and a request only a native permbind allows is
  `NetRefusal::Unperformable` on a webnode, granted or not.
- **The platform is a value, not a `cfg`** (`NetPlatform`, `NodeComposition::net_platform`, `ExecutorDeps`, `NodulesConfig`, both
  executors' `boot`). `big_nodule_rt` refuses a native-profile request when its client follows redirects itself, so a composition
  that passes `Native` on a webnode fails loudly rather than silently following redirects the guest was to see.
- **The browser client** (`big_nodule_rt::net` on `wasm32`) is the worker's `fetch`: `credentials: "omit"`, `cache: "no-store"`,
  `mode: "cors"`, `redirect: "follow"`, `referrerPolicy: "no-referrer"`, the native two deadlines as an `AbortController` the
  worker's `setTimeout` fires, the body streamed and capped by `MAX_BODY_OCTETS` (a longer one is cancelled), and `Sent::reached`,
  the URL the answer came from, which `send_net` puts through `authorize_net` before the guest sees a byte.
- **A webnode files no grant request for a native-only permbind** (`GrantRequests::file`), and a written `grant/net` for one is inert
  at the call. `big_nodule`'s e2e pins both, with a browser-workable permbind filed and granted beside them.

What is not covered:

- **A browser-workable permbind does not reach the user's own machine.** The operator agreed (2026-12-15) that the
  browser profile widens no address (ADR 049 Review notes): admission refuses `localhost` and private addresses for every
  permbind, so a webnode's `#net` is public names only. A webnode reaching a local companion service over HTTPS would
  need a deliberate widening with a grant of its own.
- **On the web the intermediate hops cannot be authorized before they are made** (ADR 049 Review notes): the answer is withheld when
  the URL it came from is not authorized, and the request to that origin has already gone out.
- **The operator's 2026-12-14 wording is not built as written**: a `Required` native-only routine does not stay `NotReady` and an
  `Optional` one does not degrade, because a `#net` permbind carries no necessity to decide that with. What landed is the explicit
  refusal at the request and at the call; a cartridge that needs a native-only permbind still installs and its routine is still hosted.
- **`setCartridgeGrant` still writes** a `grant/net` for a native-only target on a webnode; only the call treats it as inert.
- **A body on `GET` or `HEAD`** is still sent by the native client and refused in the browser.

### Private observation and node relationships (operator, 2026-12-15)

**ADRs 080–082 accepted in direction (2026-12-15).** Next: settle MVP scope and sequencing before implementation. Resume from the
[agreed baseline](private-observation-ledger.md#2026-12-15--baseline-for-adr-review) and
[proposed ADRs and acceptance scenario](private-observation-ledger.md#proposed-adr-boundaries-and-first-delivery).
The December 9 realm-session gaps below are cases to explain, not an instruction to persist a connection per drawer.

- Default to efficient, private, zero-configuration operation at small scale. Compare per-drawer realms, context identities and
  alternatives against observed metadata and costs. Do not assume a mother is on the path to every resource.
- Keep authority, placement, observation, indexing and transport separate. A private drawer's activity is sensitive even to
  an outsider who knows its ID. Protect it where possible; assess timing and follow-up reads, not just identifiers.
- **First delivery direction:** voluntary anchors with anchor-authored offers, local realm-scoped dialing, exact live sync
  and common Bloom windows for watched inactive drawers. Hints accelerate discovery; independent authorized reconciliation
  remains the backstop. Measure idle cost even with no relevant changes. No superparts, inboxes or external distributor required.
- **Follow-up:** one proxy per drawer for relays too; keep the shard assignment out of the authority graph. Use existing
  `big_sync` for active interests. Test five-minute observation of the broader inactive set while online. See the
  [cost model and research leads](private-observation-ledger.md#a-concrete-budget-for-the-broad-set).
- **Level 1 structural privacy accepted.** Only anchors normally advertise reachability; membership alone publishes no
  route. Distinguish that from what an anchor learns on a dial. [ADR 080](../adrs/080-voluntary-anchors-and-drawer-reachability.md)
  records the agreed transport requirement: demonstrate independent outbound identities in the first delivery, measure
  before choosing the default and document remaining linkage. ADR 075 still uses one stable endpoint key today.
- **Offline writes drive dialing independently of observation.** Prioritize local changes still awaiting offload after reconnect
  or restart, even for closed drawers. A private backup need not satisfy delivery to other members. See the
  [offload case and anchor alternatives](private-observation-ledger.md#2026-12-15--offline-writes-anchor-recommendations-and-summary-routing).
- Relays currently read `Meta`; it isn't a place to hide a member-only route. Compare keeping endorsements in drawer data
  and [summary routing](private-observation-ledger.md#who-chooses-the-summary-channel) at the anchor before adding any new
  metadata authority. No change to Keyline or ADR 075 decided.
- **Dialing policy:** [ADR 081 §5](../adrs/081-realm-scoped-dialing-and-delivery-progress.md#5-earlier-requirements-the-policy-must-accommodate)
  carries forward parent/child replay coverage, selection and sponsorship catch-up, pending invite bids, admission
  delivery and manager fetching. These are policy requirements, not a claim of completed implementation.
- **Writer dials, anchor pulls.** [ADR 081](../adrs/081-realm-scoped-dialing-and-delivery-progress.md) separates
  processed progress from evidence of stored bytes. A committed cursor can pass a processed revocation. Verify what each
  backend's progress covers before retiring an outstanding write. [Reverse pulls and anchor-authored documents](private-observation-ledger.md#2026-12-15--reverse-pulls-and-anchor-authored-service-documents):
  the drawer endorses a reference; the anchor edits its own service description, readable through `Meta`. Test before
  requiring an assignment XRPC. Budget all selected channels, not the size of a single filter.
- **Observation is not implied by a grant or a copy.** [ADR 082](../adrs/082-private-change-observation-and-independent-distribution.md):
  document and relevant Keyline graph changes signal the same drawer. No separate blob signal in the baseline.
  Parent/child propagation and naming are [deferred](private-observation-ledger.md#2026-12-15--observation-accepted-stopping-point).
  Test exact per-context live sessions for active work and common drawer hints for explicit cold watches. Ephemeral seals
  document payloads, not subscriptions. See the [ten-anchor budget](private-observation-ledger.md#incremental-notifications-and-ten-anchor-client-budget)
  for filter memory versus wire cost, Talek deltas and limits of fast windows.

### Shelved to this week (D50/D56)

- The atmosphere border (D48, ADR 048 draft, the spaces experiment) and dpaths (FDR 001). The operator will talk to the other lanes before starting.

## Current state (2026-11-24)

- **On main** (`aa0fcdcc`): #93-#100 were squash-merged on 2026-11-19: ADRs 042-046 and this ledger (#93), `listDocDrawers`/packed signatures/size limits (#94), blobs over the wire (#95), capability binding and typed drawer errors (#96), method grants and no privileged ceiling (#97), ADR 045 routes and dev takeover (#98), `day node` replaces daemon/init/status (#99), holder serves (#100). Before them: #79-#84 (clay, dayframe, big_node, datum_core).
- **Open node stack** (all draft PRs, base chain linear): #105...#199 (node-09 ... node-55), then #233...#251 (node-56 ... node-74), and #252 (node-76, cleanup). The operator has reviewed through #114 (node-18). This ledger trim is the node-75 layer (`stack/node-75-ledger`).
  - node-09 .. node-55 carry (git log of the tip): ADR 047 manifest and cartridge config docs (044), byte bodies (042), routine capabilities, the ADR 049 permission model and its implementation (grants, `#net`, reach kinds), the wire-surface snapshots (#170), ADR 050.
  - node-56 .. node-74 carry: the durable service hold and the keyring identity seed, INSTR off by default, the operator as root capability only (#245 node-68), blobs scopes reaching drawers (#244 node-67), typed clients, the daemon rename and node start (#246 node-69), dump (#247 node-70), the `big_ndk_testing` operator caller (#248 node-71), sharp edges (#249 node-72), the CLI story (#250 node-73), the ADR 051 draft (#251 node-74).
- **Blob scope and drawer reach (#244 node-67):** `BlobsScope.drawers` reaches drawers monotonically under covers; `blobs.read` and `stat` admit a digest pinned in an inventory of a reached drawer. A docs scope's drawer reach reads the drawer's own document (D55).
- **CI:** draft PRs skip checks; only the tip is greened. Full suites run on GitHub CI; local runs are narrow.

## Handoff (2026-11-25 night)

- **#381 node-97, micros nodule** (on #379, tip `13048322`): verified on alpha. The wire is blessed, and the narrow 33/33 passes, the micros e2e included. claytxt has both mbx faults, the rmeta one and the nested-build target one; the workaround is `mbx clean` before the run. claytxt swaps `clay_node` onto `micros.handles`. Follow-up: drawer mirroring (ADR 052 §2 step 4).
- **#382 node-101, blob-binding crash** (on #94 lineup, tip `71ca81b5`): verified (big_blobs 197/197). The operator's node needs no repair, because the failed upsert rolled back. intxt has been pinged to restore the hooks and reinstall. Left open: the short-stale-ciphertext error in `CipherReader::open`, and the `setup_tracing` double panic.
- **#383 node-102, gate verdicts** (on #361): the design note `docs/scratch/gate-verdicts-in-the-index.md` is in, with six open questions. It waits on the operator's go.
- claytxt's cuts to main are ready: #384 (facet) → #385 (legacy exclude) → #386 (mltools). After they merge, line up #360 #361 #362 #364 #379 #381 #382 #383 into stack #101, rebase it onto main, and run `gh stack link`.

## To do

Items are open unless noted; verify against the stack before starting.

- **Next (2026-12-15):** choose the small-scale [observation default](private-observation-ledger.md#next-decisions-and-evidence).
  Start with two intermittent peers and two independently anchored peers. Determine what may be disclosed together before
  choosing the dialing policy. Keep Wikipedia, RSS and Discord as scale checks, not required infrastructure.

- **Late watermark stamping (2026-12-13): deferred for upstream discussion.** See [Keyhive gaps P3](big-hive-known-problems.md#p3-keyhive-fork-gaps) for the pre-revocation tree refresh, late witnesses, Byzantine fault tolerance on sparse networks, and missing evidence of Edit. No change to retention policy.
- **Cabinet allocation (2026-12-12).** One node-local command ID space, completed receipts kept for seven days. Send `<key>.createDrawer` in `CreateDrawer.command`; use the returned Drawer node id in `CreateDoc.placement = "owned <id>"`, `<key>.createDoc` in `CreateDoc.command`, and initial datums in that same call. No transport header, allocating `PutDoc`, or follow-up marker write. A fresh handle for the same authorized actor is fine; changed actor, operation or inputs are not. Replay returns the original `DrawerRef` or `WriteReceipt`. `drawer <id>` remains shared placement. Public Add requires an existing document and a curator, and returns a listed entry, not a submission status. **Clarification, 2026-12-13:** Only a live Shared supply conveying at least Read signed by a current target curator or higher qualifies for a shared listing. Someone else's supply can confer access but cannot list, even with a separate curator attestation. Owned listing still requires an Edit root in the drawer and a curator attestation. The re-listing rule is settled (ADR 079 §3): Add reverses observed applicable delistings, not unseen concurrent ones. The target device now signs the required access or acceptance and reversals in one guarded batch. Reversals name exact Relay occurrences; they neither cut plaintext grants nor confer authority over moderation. Removing a curator or rotating managers preserves observed decisions that would lapse on otherwise qualifying documents. It does not adopt a departing signer's Shared supply or late decisions.
  - **Why the old tests stayed green.** The withdrawn-supply test *required* the temporary refusal. The multi-curator scenario removed the positive signer, not the delister, and called internal attestation rather than Add. A single graph could not distinguish an observed reversal from a later, unseen delisting. On `59346c921` the existing ciphertext test passed alongside four failing new cases (owned/shared × Add under another curator's delisting/removing the delister). Keep the public action, projection rebuild, unchanged access and independent-replica assertions together; a row alone cannot prove that no extra grant was issued. The service contract tests separately pin what callers can request and see, not the roster's representation.
  - **Test the projection separately.** An inactive supply with no row must start listing when its backing grant arrives. Test this before a full rebuild can repair a missed invalidation. Check the graph's effective power in withdrawal fixtures: `revoke_doc_access` adopts downstream grants, which can leave a reader connected through the drawer. For publication races, hold an old judgment, complete a newer Add, then try to publish the old page and the old whole-drawer resync. This exercises the losing interleaving deterministically, without sleeps. Also hold a judgment that has *all* the certificates but still follows retired seats: publication must check the tracked curator generation, not only the cursor. A readable copy of metadata is not interchangeable with the descriptor bound at admission, even if both currently name the same drawer.
  - **Blob consumer regression.** The old store test covered a partial file only as a negative case (it is not readable), and the registration test covered a *finished* download. Neither exercised the document worker when a readable local plaintext and an incomplete inventory download coexist. The file store refuses to replace that prefix with a virtual entry. `a_partial_inventory_download_defers_local_registration_until_completion` interrupts a real import after its first verified leaf, checks the document reports missing bytes without publishing the pair, exercises recovery, and completes registration after the download. Build `test_nodule_guest` for `wasm32-wasip3` in release mode before running both `a_cartridge_published_on_one_node` consumers; a `test(drawer)` filter misses the Read case.
  - **`intxt` handoff.** Retry a lost reply on the same node with the same command and inputs. `CommandInFlight` means the original attempt has not settled; `CommandReused` means the command conflicts, not that the caller should allocate again. Cabinet's restart test `allocation_reopens_one_owned_document_after_both_replies_are_lost` covers the two calls together. In the consumer lane, adapt the lost-`PutDoc` case to owned `CreateDoc`, keep the fresh-capability retry and assert one drawer and one index document with the initial datums. Run `cargo nextest run -p intxt_nodule -E 'test(allocation::)'` there.
  - **Authority for `owned <id>`.** `CreateDoc` is a Docs method, so it takes a doc capability (`mintDocCapability`), not a host capability. A scoped handle must either list the exact string `owned <id>` in `scope.create` (any datum kind), or reach the drawer in `scope.drawers` with `Write` access and a non-empty write kind set (then only those kinds). On top of the handle, this node's realm in the drawer must stand in Curators at the moment of the call (member managers and owners count); it is checked on every call because curation can lapse while the handle lives, and minting a handle that names the placement checks it too. A plain Write member is refused `owned` and can still use `drawer <id>`. `BranchDoc` refuses `owned`.
  - **What the receipt means.** `WriteReceipt` stays `{ docId, heads }` for every Docs write. It carries no owned or listed flag: a completed receipt is replayed word for word for seven days and the listing can change in that time (the reason `AddedDoc.listed` was removed). A receipt for an `owned <id>` create means the document was founded with its Edit root in the Drawer node, this node's curator device attested it, and this node's listing had caught up, so `ListDrawers` shows it as owned and listed when the call returns. Later state (a delisting, the signer leaving Curators) is read from `ListDrawers`, not from a replayed receipt.
- **Invitation handoff (2026-12-12).** `day invite` exposes the [ADR 077](../adrs/077-keyhive-native-invites.md) bid flow, not a targeted offline grant. A link gives its holder the preview and ability to bid; store it privately. A recipient-specific offline protocol still needs to bind a grant to a fresh joiner-minted key, conceal the target's metadata from other holders and deliver the signed admission without a live manager. File permissions alone provide none of those protocol properties.

- Done 2026-11-24: `getNodeInfo` drawer ids and `day dump node` (node-79, #326); `openActor` unprivileged and `attenuateCapability { subject }` (node-78, #325); `node.json` `listen.tcp` (node-80, intxt C15).
- **Webnode and the executor (2026-12-04; the prize is the browser executor, in this order):**
  - Done 2026-12-04: browser executor (`big_nodule_rt` + `wasm_rt_wcmp::web()`, avoiding `clay_*`, with `micros_nodule_guest.wasm` and `test_nodule_guest.wasm` served as fetched web assets) plus `blobs.put`/`blobs.read` over `MessagePort`, proven end to end in `src/big_node_web/e2e/node.spec.ts`.
  - Done 2026-12-04: relay-only peers in `big_node_web` (`PeersConfig::relays`, `wasm32` `endpoint.online()`) with the endpoint key in the WebCrypto-sealed `SecretStore`, proven across reload and two browser contexts syncing a shared drawer through their realm proxies over `big_hive_iroh`'s `web_fixture` relay in `src/big_node_web/e2e/node.spec.ts`.
  - **A resource and scheduling API is owed soon** (see the seam section above): a per-routine or per-cartridge statement of what a call may consume, enforced as fuel/deadline/memory where the backend can and as a watchdog where it cannot (wcmp enforces nothing today), plus the concurrency policy dispatch applies. Long-running work should end up as routines on wflow, not as another bespoke queue.
  - **A real-mount test for `big_nodule_rt`** (`BlobMounts` over a filesystem store) so the engine-neutral executor proves `materialize` end to end, then re-point `big_node`'s blob-in-mount e2e at it; the web node follows once OPFS `wasi:filesystem` exists.
  - **Fetch / `wasi:http` isomorphism and `#net` parity (2026-12-14):** the egress adapter, the `wasm32` `fetch` client and `PermbindNet` browser-compatibility gating landed 2026-12-15 (see "Slice 1 landed" above). Still owed: link `wasi:http/client@0.3.0` into `clay_rt_wcmp` and `clay_rt_wasmtime` using the handles from `micros.handles`. (The browser e2e that performs a granted `#net` request from a worker landed with Slice 1.)
  - **MVP private `localState` SQLite and host keyring follow-up (2026-12-14, owed soon):** provision host-mediated `StateKind::Sqlite` `localState` (`visibility: private`, ADR 051 §3.1) over `sqlite_rs` on native and webnode OPFS `WebDb` (accounting for `big_node_web`'s OPFS `POOL_CAPACITY`) for the `forges` MVP PAT store; follow up soon with the host keyring service (`SecretStore` opaque secrets + `KekProvider` non-extractable keys, private by default with optional `public` permbinds).
  - Next: the native tidy-up — one native executor (`big_nodule_rt` + `wasm_rt_wasmtime`) and `big_nodule_wasm`'s direct wash host deleted once working mounts carry over.
- intxt citizenship C16-C18 (2026-11-24, from the web viewer #310 reading a node over TCP XRPC):
  - C16: there is no operator path to mint a dispatch capability (`dispatch.mintCapability` is not on XRPC), so the viewer carries three shared-secret handles per node.
  - C17: anonymous XRPC reads (readDatums/pollDatums/blobs.read) of drawers granted Read to keyhive's Public agent, with no bearer. Folded into C11.
  - C18: handles die at restart. This is by design (ADR 037 §4-5, no sturdyrefs). A viewer holding bearer handles across restarts is the sturdyref case ADR 037 says needs an operator decision. The leaning is C17 for public drawers, or an admitted viewer actor with a durable grant that authenticates its channel and gets handles minted on connect. This is an operator question; see below.
  - A 403 (not 404) for an unknown drawer under a handle that does not reach it is intended: a 404 would be an existence oracle.
- The typed client in `day_node`, the micros nodule (ADR 052 §11).
- Follow-ups queued in #252 from the #106-#114 review threads (answered 2026-11-24): an inline-SQL guardrail; the upload grace period as a node setting; `private_state` to `local_state` and dropping `Kv`; operation to method in the grant docs; a protocol header catalog, moving the `x-nodule-*` headers out of `service_core_rs`; NSID eradication (audit at `docs/scratch/nsid-audit.md`), its own layer later; a native local-client read path for blobs, added to ADR 051 §2.
- Cut the v1 seed migration (operator question below).
- Historical causal checkpoints log WARN "missing entry encryption key" and return a `MissingDocumentKeys` blocker even for checkpoint ids (`try_causal_decrypt`, `big_repo/runtime2/native.rs` ~1100); for `is_causal_checkpoint_id` ids log at debug and return no blocker. Same family as the relay's warn.
- Least privilege after D54: the nodule service's docs handle still reads the registry drawer (`registry_drawer` in `NodulesConfig`, `big_nodule/lib.rs`), which only the removed envelope read used. Drop the reach and the config field.
- A typed initializer input record (trigger install/upgrade/start; previous and current revision) for ADR 047 initializers; they receive `{}` today.
- A test that an any-JSON record (an `unknown`-valued Lexicon) round-trips through writeDatums/readDatums and `day`.
- `blobs.mintCapability`: a nodule actor with a method permbind on `blobs.put` cannot mint a blobs handle (only the operator or a blobs handle can); the guest-bodies test mints from the harness.
- The core cartridge (ADR 053): node-81 publishes and installs it at boot (defs Lexicon, a routine-less core nodule) and the nodules service refuses changes to it (`CoreCartridge`); node-84 makes its nodule act as `micros` and enables it at install. Next, the micros nodule layer: the guest crate, embedding it, the core grants the node writes at install (dispatch to `openActor`/`attenuateCapability` and the read-only runtime permbind to `listCartridgeGrants`/`awaitCartridgeGrants`), handing the guest its identity capability id, `micros.handles`/`awaitHandles`. The `uses` lowering moves to `big_nodule_core` in node-83; it still needs a wasm build of `big_nodule_core` and its deps for the guest.
- ADR 053 step 1 (`TypeLibraries` passed as a value) is skipped for now: the defs are one compile-time declaration both the binary and the core cartridge read, so passing it through four crates changes nothing. Revisit if a second provided library appears.
- Attach (now ADR 052's micros nodule, 2026-11-24; the list below is claytxt's original write-up): a GUI host using a daemon-held node (claytxt's write-up, `feat/desktop-node`): the daemon ensures micro actors, the GUI channel acts as the micro actor (ADR 037 q2), per-micro config datum, intxt installed by the daemon, durable micro actors. Check whether ADR 037 (b) channel identity is built.
- Host-side collection and document cache with preload hinting for the Clay host (the host warms its cache; nothing lands in a micro's address space until used).
- Concurrent meta-doc creation design (see Standing decisions), and an ADR 019 amendment (it documents LWW today).
- `day` boots with an empty `SchemaRepo`: no user datums without a cartridge.
- Wire surfaces: the datum slot registry (overlaps fail) and the manifest-contents snapshot.
- ADR 047 amendments (`#hosted`, lineage datum, fork grants narrowing, sandbox/volume `localState`): proposed at the end of ADR 047, not accepted.
- ADR 026 assumes one blob inventory per drawer; amend it only if per-participant inventories (intxt D70, unconfirmed by the operator) stand. The drawer-scoped blob read checks every inventory by kind either way.
- intxt's remaining NDK sharp edges: `wit/deps` is gitignored and `x/wit-fetch.ts` needs `wash`, which the dev shell lacks; peering means hand-editing `node.json` (may be claytxt's); `add-member` needs a live connection (keyhive contact cards would allow out-of-band invites).
- D46 survey actions: the audit lane's cabinet-service work list (A-D above); delete the three orphan proptest-regression files and run the live seeds once; guardrails: ban path dependencies, group dependency sections under internal headers, track exported macros in the public API; big_repo `public-api.txt` or its exemption; daybook_*/plug_* removal order (move clay/dayframe off `daybook_types`, decide workflows, port or drop plug routines, drop `daybook_ffi` with `daybook_compose`, then delete); crate renames approved 2026-11-12 (`method_core` to `method_core_rs`, `service_utils_rs` to `service_host_rs`), mechanical, queued.
- `day carts` has only `dev-takeover`: no `ls`, `install`, `enable`, `disable` or `uninstall` (they go through `day x <nsid>`). Tables in `day node status` are hand formatted (old `daybook_cli` used `comfy_table`).
- Keyhive/below-the-cabinet lane items: `wal_checkpoint(TRUNCATE)` every 5 minutes in big_repo maintenance (fights Litestream) and the catch-and-log at `native.rs:2484`; `INSERT OR IGNORE` too broad in `insert_commit`/`insert_fragment`; the conflict-identity invariant test; the keyhive archive loads everything at startup (`keyhive_storage.rs:11` FIXME); the big_repo wrong turns flagged in the archive's D30 block.
- Relay ops: node state inventory (seed, keyring wrapping key, keyhive DEKs, `node.sqlite`, `big_repo.sqlite`, blobs redb); no health endpoint, random QUIC port, no stop timeout; the alpha relay's status showed no connected peers while syncing (not investigated). Lingering and the secret store (approved on mothership, D56) move to its x86 replacement, so the relay survives a reboot there.
- Flakes and diagnoses needing an owner: `big_node` `long_test_seeded_partitions_restarts_and_grants_converge` (seed `0xb160de5eed00001`, `docs.recover()` "capability does not permit" on a restarted node, one failure then 3/3 pass); the guardrails `api` ordering drift since `a844e47c` (`service_core_rs`, `service_utils_rs`: the guard reports set diffs `+0/-0`; re-bless and make the guard report ordering) if still present at the tip.
- **Crash-unsafe drawer hold (#240, node-63; found 2026-12-01).** `State::hold_drawer` (`big_nodule/state/holds.rs`) grants the drawer to the service actor through the drawers service (a keyhive delegation in the repo's store), then upserts the hold row in big_nodule's own SQLite, then updates the in-memory map. A crash between the grant and the row leaves a standing grant no row names; `release_idle_drawers` walks only the rows, so nothing ever revokes it. Fix: write the hold row first (the intent), then grant idempotently, and make the reconcile converge both ways (a row without a grant: grant; a service grant no row names: revoke). `end_holds` (revoke, then delete the row) is already survivable. Broader question, open with the operator: how big services (and nodules) do transactional work together; see "Cross-service transactions" under Open questions.
- Test infra: big_node's guest e2e reads `test_nodule_guest.wasm` from a mbx-managed target that gc can delete; build the guest into a path mbx does not manage or have the test build it.
- Windows work collects in `docs/scratch/windows-todo.md` and lands as one PR on a Windows machine.

### dpaths import (operator, 2026-11-26; today's focus)

- Land dpaths feature by feature. First: **import** existing files from disk into documents, through **one lens**: file → Blob datum + dpath datum. No pauperfuse, no export lenses, no dtree yet. The vtree (#47's `pauperfuse`) stays the eventual engine for incremental materialization, for checkouts and for guests' custom VFS. The operator hasn't reviewed #47's pauperfuse or lens code and doubts its design.
- Slots use ADR 035's Go string-literal escaping (decided in the 2026-10-14 session), not URL encoding.
- Layers:
  1. `Dpath` in `datum_core` plus the `org.example.daybook.dpath` datum (`stack/node-108-dpath`, Sonnet lane);
  2. `day import <path…> --drawer <d> [--under /prefix]`:
     - mint blobs `put` and docs `create` at `drawer <id>`;
     - `blobs.importFile` over the descriptor socket (`NodeClient::import_files`, already written);
     - `CreateDoc { placement: "drawer <id>", datums: {Blob, dpath} }`;
     - re-import matches by dpath within the drawer (`HasKey` inside `InDrawer`): same digest → skip, different → `WriteDatums` with the new Blob;
  3. a dpath-prefix predicate (a range scan on `big_cabinet_datum_set_entries`' key index) for permbinds.
- The last #47 working session is atuin `01a12c3170da7a6ebba4b41f1c08dbaa` (2026-10-11/12).

## Deferred

- wflow service and durable procedures (D3: durable work goes through a wflow service; convention that durable mutations default to wflow; waits for the wflow rework in `../townframe-p3N`); POSIX providers; triage/processors and big_tasks (D5: tasks decide which node, dispatch decides whether and how locally); network/XRPC exposure; single-instance services.
- Drawer keyhive architecture (D26): revisit against upstream keyline patterns with the Keyline migration (roles at Edit, flat vs nested child drawers, rotating roles, steward pattern).
- Cabinet read/write options (2026-11-06): a gate-verdict cache keyed by datum heads, `readDatums` patch mode and splice input for Text, client-held Automerge, Automerge 0.12 authors, two-phase write. None is a pure win yet; no caches before the low-hanging costs. Details in the archive's Deferred block.
- Draft (unsigned) branches (parked by the operator); signatures in Automerge `extra_bytes`; node-attested attribution instead of datum signatures (needs an ADR 020 amendment).
- A virtual `wasi:filesystem` for guests (ADR 051). On the web this becomes a real `wasi:filesystem` over OPFS in the wcmp ecosystem (upstreamable), built when a cartridge needs `/work`; see the webnode seam section.
- **The node as a wasi target (aspiration, 2026-12-04).** One node codebase with no per-platform node crates: the node runs under a wasi host, and only the executor that launches nodules' wasm units (native wasmtime, the page's polyfill engine) plus clock/random/sockets stay platform-specific. Not scheduled; the wasmCloud question waits for paying customers, and then only execution moves behind `ExecutorDeps`/`wasm_rt`.
- Not offering node-local methods to other nodes at all (ADR 042 §3 only refuses at call time): mount them only on local transports' routers vs one router filtering by origin; ties into a "list providers/methods" operation and network exposure.
- Shelved to this week: the atmosphere border and dpaths (above).
- **Index frontiers (parked by the operator, 2026-11-26).** Several cabinet indexes are derived from the same change stream, and a read that combines them can see one ahead of another. That's the drawer-membership lost wakeup: the datum-set revision moved before `big_cabinet_drawer_docs` did.
  - Two tools.
    - **(A) One stream, one transaction:** derive the index inside the datum-set worker's `settle`, as reference edges already are and as drawer membership now is (node-107). Right when the index comes from the same stream and database and is cheap to compute inline.
    - **(B) Global cursors with read barriers:** the datum-set revision is the node's global counter. Every downstream index exposes a frontier, the **low watermark over its parked/unresolved work**, not its high-water mark. A read that combines indexes declares `as_of r` and waits until every frontier it touches has passed r. Polls already carry their page revision.
  - B is for indexes in other stores or processes, or ones that are expensive: blob placement versus rosters, keyhive membership versus docs, search, cross-node.
  - The trap: parked routes let a plain "settled through r" cursor lie. That's why `big-blobs-drawer-design.md` §11 rejected B for edges, so the frontier must be the minimum over unresolved work.
  - Prior art:
    - event-sourcing projections (RavenDB `WaitForNonStaleResults`, Marten, EventStoreDB checkpoints);
    - streaming watermarks (Flink, Beam);
    - frontiers and progress tracking in Naiad / differential dataflow / Materialize ("as of t" across sources);
    - closed timestamps and safe time (CockroachDB, Spanner);
    - Raft ReadIndex;
    - log-position tagging in ElectricSQL and Rocicorp Zero.
  - When picked up: a short ADR, "index frontiers", that could replace today's ad hoc `settled` watches.

### Operator review session (2026-11-24, deep work)

- **ADR 052:** the six proposals stand (trial of the micros nodule in the core cartridge with lazy re-mint, the runtime permbind, the guest-egress listener, `handles` returning the micro's actor, one daytxt cartridge for built-in micros, the typed client as a `day_node` module). The operator wants the point made explicit: most `big_*` crates except the cabinet, blobs and nodules should become cartridges, and the micros nodule is the pilot. The runtime changes it needs are few and general (a nodule learns its own actor capability; the node writes a preinstalled cartridge's grants; privileged reads trust a privileged grant). The real limit is that nodules are request handlers: anything that must observe (sync policy, sister mirroring, processors, index workers) waits for a long-lived nodule mode or tasks/wflow.
- **ADR 053:** go ahead; the bootstrap rule (admission reads the binary) is accepted. What the operator cares about most is the core cartridge as a **nameable dependency target** through the standard mechanism (`dependencies`, Lexicon resolution), not the provided-library special case. The per-node id built in #333 conflicts with that (see open question below).
- **ADR 051:** accepted; build it next. Revocation is per **mount** and immediate: a new open fails with "not found" (already modeled); files already open keep reading until closed (no new error model, the same as a container volume). Routines and long-running instances are treated alike. Defaults as proposed (`private`; micros' collections public).
- **Guest faults and logs:** keep it simple and mechanical; another layer comes on top later. Cartridge side landed as #342 (stdio tails stay node-side, out of the 502 body).
- **ADR 047 amendments:** lineage accepted; fork grant narrowing dropped; `localState` lives in ADR 051; `#hosted` folds into the system-cartridge design (open question below). Keep the permbind vocabulary small.
- **CLI:** Ctrl-C exits 130 for commands and 0 for a foreground server; `--version` comes from shadow-rs. No deployed nodes: no back-compat, so the v1 seed migration is cut.
- **Sharp edges (#249):** as recommended (ids on `UnrelatedHistory`/`Conflict`, keep `CommandId`, location/backtrace only under RUST_BACKTRACE).
- **Node-local methods:** mounted only on local transports' routers.
- **Next features:** land the dpaths datum and its semantics (from `feat/dpaths`, no FUSE or materialization), then the query language for permbinds: a permbind carries an ADR 025 predicate (drawers holding docs tagged X, docs under a dpath) and the consent UI shows it. Needs a dpath predicate and index, a drawer-level predicate form, and an ADR before building.
- **The header catalog** the operator asked for (#252 follow-ups) is not built yet; it is owed.

### Dependencies and substitution (operator, 2026-11-24, after the catalogue #345)

- **Requiring every dependency through a substitutable NSID was premature** (it amends ADR 028 §4; an ADR follows, with end-user cartridge authoring, next week). Its likely motive was patching or replacing a whole cartridge, which is a separate subsystem from configuring one resource.
- **Default: a dependency names the cartridge it depends on.** Substitution has two use cases so far:
  - **Hooks:** dev takeover and routes as a hook system, usually a proxy or middleware over methods.
  - **Whole-cartridge replacement:** an explicit local action, like Cargo's `[patch]`, through which dependents of the original reach the replacement.
- **Local state and collections:** no per-resource substitution. They are the owner's, reached by naming the owner, and replaced only by replacing the whole cartridge. Open: can a cartridge depend on another's local state while the owner is not enabled?
- **Grants on replacement:** they don't carry over automatically. The replacement UX asks, at replacement time, what carries over.
- **Byte-level artifact reuse:** dropped. Blobs are deduplicated by hash already, and no signature layer is needed.
- **Co-provision:** deferred until the replacement use cases are worked out.
- **Lexicon substitution:** open. When several unrelated cartridges refer to the same Lexicon and one is substituted, what about incompatibilities?
- **NSIDs:** an NSID names a Lexicon, nothing else (ADR 050 §2). Non-schema names (permbind keys, bindings, slots) get local names.
- **ADR 051 accepted, and `#hosted` parked**, as recorded above.
- **Identity work:** the identity-to-drawer-grant design is in progress (`docs/scratch/identity-drawer-grants.md`, node-93). Its requirements: method-agnostic DIDs (AT Protocol on a PDS, maybe a keyhive-backed DID later); resolving a DID to the principals that act for it; a group per context instead of one public device list (metadata privacy); offline granting through contact cards and prekeys.
- **Public reads redefined:** there's no anonymous or Public-agent path. "Public" means the relay hosting the viewer has read access, and the viewer is an ordinary client of that relay, with its own identity through ADR 043 pairing.
- **Security:** body capabilities weren't holder-checked (ADR 037 §2). Fixed in #348.

### Identity and drawer grants (operator, 2026-11-24/25; #349 `docs/scratch/identity-drawer-grants.md`)

- **One keyhive agent per node.** A person's public-facing principal is a **keyhive group per context**. Invites and prekeys grant that group. The person accepts by delegating from the group to their own nodes.
- **What a drawer's readers learn (corrected 2026-11-25):** keyline sync sends a subject's *closure* (every node that ever had standing over it and every certificate about those nodes). Granting drawer D to group G therefore shows every member of G to D's readers, including devices that never open D, plus any device later given standing over D. "Hidden until they join" was wrong. A device stays private only by being in no group D's closure reaches. A public front group with one front agent shields the device list from someone who merely invites, but not after accepting.
- **No lazy reveal:** a revocation cites the delegation it revokes, and delegations can be signed while their owner is offline, so delegations propagate eagerly. The only lever is when, and through whom, a delegation is issued.
- **Upstream** (inkandswitch/keyhive `main` `fef75a50`; keyline lives in it, `keyline/` and `design/keyline/`): any member delegates at or below its level; invites need no write access; #262 (CGKA Add carries an Invitation) and #264 (predecessor key chains) are merged. Our fork has neither and is 113 commits behind.
- **Discovery:** being made a member fetches nothing until `rememberDrawer`. There is no inbox (a spam vector; it belongs with messaging). The first build is an **invite ticket**: drawer id, `via` endpoints, the granter's node key and signature, an expiry, an optional label, and no device list. Also `day peers add-card`, because receiving keyhive contact cards is test-only today.
- **Shared interests on connect** (finding common drawers) is in tension with full privacy. The operator takes it to the keyhive maintainers.
- **The upstream keyhive/keyline move is automata's, eventually**, after big_sync and the other cleanup, including `big_repo` on wasm. Not this lane's.
- **Agents' identity depends on context;** ADR 043 pairing is accepted (per-client and per-agent actors). The identity doc stays thin on purpose.
- **Open (ADR 050 §2 amendment, next week):** with "no per-resource substitution for collections", §2's own rule (an NSID only if substitutable) would drop collections to owner-local names. Clay keeps `nsid#def` tokens until then.
- **The idle-exit ADR** (intxt, accepted): the registry is `utils_rs::activity`. intxt does the Client and Call holds and the CLI; this lane does Sync, Blob, Upkeep and Guest holds, after the micros nodule.

### Drawer invites, ADR 077 (2026-12-05)

- **MVP is the backend half.** Five `org.example.daybook.drawers` methods (`issueInvite`, `openInvite`, `submitInviteBid`, `listInvites`, `manageInvite`) over `ManagerMeta` records/decisions/custody, frozen prekey bundles, isolated usher/owner, commitment verification before binding `G''`, and expiry/duplicate/close/rotation exclusion. Claytxt uses those five and never the five-step handshake. ADR 077 is normative; the happy path is pinned by the Cabinet, node/blob, browser, strict-matrix and three-node Iroh runs.
- **Targeted offline handoff (deferred by operator 2026-12-13, not the ADR 077 link).** First exchange a fresh, joiner-generated unbound realm's public offer and verify its intended owner over a trusted channel. The joiner keeps the private keys. A manager must commit the direct grant before going offline; deliver the resulting signed evidence and drawer commitment privately to that exact offer, not to the shared invite reader. Acceptance must verify the issuing authority, target, role and offer binding before indexing the realm. A file containing a reusable reader seed is not that evidence. The open design question is how to authenticate the offer and deliver the private reply (an out-of-band exchange or a durable inbox). Prove it by stopping the manager before import, trying an unrelated recipient and a substituted offer, replaying after restart, and checking that a copied package discloses no target metadata. Offline import cannot prove the absence of a later revocation; normal Keyline reconciliation must still apply it.
- **No admission cap.** `max_admissions`/`InviteExhausted` are removed before the PR. Admission counting and single-use are distributed coordination and wait for big tasks; every reviewed bid is admitted. Cross-replica admission therefore needs no protocol: the same bid admitted twice writes the same idempotent grant and one visible decision, and two different bids admitted is intended. Conflicting role overrides are additive in Keyline (higher power wins); a single visible role is a policy nicety for later.
- **An ambiguous bid realm is rejected, not guessed.** A realm that roots more than one document lists as nothing and both decisions fail with `AmbiguousInviteBid`; each attempt mints a new realm. The deterministic replacement is to name the bid doc in the invite realm's founding metadata (like `ManagerMeta`), so review never enumerates rooted documents and the rubric cannot change as the set grows; recorded in ADR 077 Deferred.
- **Address lists are ordered preference lists.** First success, no retry after the chosen connection ends, no relay/anchor/preferred tags, no N-node dissemination in this version.
- **`dnode:` is Iroh-only.** HTTPS/WSS variants were speculative (no such sync transport exists, and the in-memory mesh was the only user); they are removed. The transport tag stays so a future transport is a variant.
- **The usher is read-only, forever.** It is a standalone individual granted `Read` on bid realms; managers hold its frozen key bundle in `ManagerMeta` and read bids through it. It never writes a document. Manager-side records and decisions are written by managers in `ManagerMeta`.
- **Shared identity on many connections is a lower-layer requirement.** Several nodes may serve/connect as the same invite individual, so `big_hive` and below must tolerate N sessions naming the same remote identity (today `peers` keys a slot by `(ours, peer)` and refuses `peer == ours`). This must be settled before managers can fetch bids as the usher or bidders can seed several nodes.
- **Redial and delivery are deferred behind programmable dialing.** No side retries the one-shot bid/admission dials today. Retries belong to a dial layer programmed by datums in drawers (targets, roles, backoff, session identity), not an ad-hoc follower loop. The data split is: the manager already has the bid's `device_card`/`invitee_addresses`; the bidder needs `bid_addresses`/`bid_node_card` saved with the unbound row. The alternative admission channel is granting the usher `Edit` on the bid document and writing the decision there (separate datum slot, so bid authorship stays visible), with the bidder watching the seeded nodes.
- **The distributed half is open** (details in ADR 077 Deferred): publish the Subduction first-contact fix and repin (any unacquainted peer needs it); a durable bid-fetch route for managers who are not the issuer (custody replicates, bid documents do not); durable admission delivery (inbox after the dial layer); sponsored inboxes with per-inbox budgets and unbound-proxy GC, so a leaked link cannot mint bid realms on manager nodes for free; then N serving nodes per invite and relay federation with cross-relay signatures/metering.
- **Verification runs on `mothership-alpha`.** The invite suites, guardrails `api`/`wire`/`lint`, `cargo x sql check --all`, Clippy on the four affected crates, and the real-Iroh node e2e all ran in `~/build/worktrees/node149-invites` on the shared x86 build host. Two gates are already red at the base commit `c36f22b72`, from the pre-base stack rather than the invite work: `cargo fmt --check` flags 67 files (none of this lane's 92 changed Rust files), and `cargo x sql gen --check --all` flags `src/big_blobs/retention` and `src/big_nodule` (this lane regenerated the third, `src/big_cabinet/keyline_drawers/listing`).

### Realm-first dialing and session gaps (2026-12-09)

- **Root cause pinned on PR #538 (`e2e::relay::a_phone_reads_a_drawer_through_a_relay_while_the_dev_node_is_offline`).** Every `BigNode` serves both a legacy node identity individual `I` (derived from `identity_seed`, zero standing in any drawer) and one realm proxy `(G, S, D)` per drawer (`docs/scratch/realm-proxies-design.md`) on its shared Iroh endpoint (ADR 075). `ops::serve` (`src/big_hive/keyhive_driver/hive/ops.rs`) filters every Keyhive event response by `own_events(serving_individual)`. When two nodes are linked only over `I ↔ I` (e.g. `relay ↔ phone` in `Topology::Line`), `I_relay` has zero drawer standing and answers every Keyhive round with `0` events even though `D_relay` on the same node already holds both the note ciphertext and `G_phone`'s `Read` grant.
- **Six codebase-wide gaps from the realm-first split:**
  1. **Bootstrap dialing and redial (`src/big_node_core/peers.rs`, `src/day_cli/cmds/peers.rs`):** `PeersConfig.dial` / `day peers add <ticket>` only stores `NodeTicket`s naming legacy `I`. `Peers::sweep` and the disconnect handler (`peers.rs:936`, `ours == self.local`) only dial and redial `I_local ↔ I_remote`. `Peers::connect_realm` (`peers.rs:263`) is one-shot with no redial and no persistence across restarts, so real nodes lose all `D ↔ D` realm sessions on disconnect or reboot (`e2e::ladder` only passed restarts because `Cluster::link`/`reconnect` manually re-ran `dial_realms()`).
  2. **CLI relay and drawer-realm commands (`src/day_cli/`):** `day node init --relay` writes `settings.relay`, which is display-only in `day node status`; `day drawers` (`ls`, `members`) has no commands for realm admission or realm-device dialing.
  3. **Member ↔ member sync when the owner is offline (`src/big_node/e2e/harness.rs`, `src/big_cabinet/keyline_drawers/invites/manage.rs`):** Both the e2e harness (`dial_realms`) and ADR 077 (`connect_individual`) only dialed `D_inviter ↔ D_invitee`. Non-owner peers never open `D_memberA ↔ D_memberB` (or `D_relay ↔ D_member`) sessions, stalling updates whenever the owner is offline.
  4. **ADR 077 admission delivery (`src/big_cabinet/keyline_drawers/invites/manage.rs`):** Admission makes one best-effort `connect_individual` to `invitee_addresses` and logs a warning if unreachable; there is no relay/inbox path or retry for `D''` to pull its admission later (already deferred in ADR 077).
  5. **`big_node_web` (`src/big_node_web/node.rs`):** No persistence or redial of realm sessions across reloads; Playwright tests shuttle `realmCard`, `introduceRealm`, and `welcomeRealm` by hand between tabs.
  6. **Blob sync and single-remote-key collision (`src/big_node_core/blob_boot.rs`, `src/big_node_core/peers.rs`):** `big_blobs` inventory sync pulls parts over active `(D_local, D_remote)` sessions, inheriting every gap above. In addition, `blob_boot::RouteActor` keys `sessions` and `drivers` by remote `PeerKey` alone (`HashMap<PeerKey, (Identifier, ...)>`) and `Peers::settle_peer_after_disconnect` collapses multiple local individuals talking to the same remote `peer` into one `PeersEvent`. Today that avoids colliding only because each drawer has a distinct `D_remote`; any future shared-identity mother/relay connection serving multiple drawers will clobber one drawer's blob driver with another's unless keyed by `(ours, peer)`.
- **MVP scope vs. roadmap:** Real-node realm dialing smartness in `big_node` (consistent persistent/programmable realm dialing and redial, plus `(ours, peer)` keying in `blob_boot`/`peers`) and multi-realm mother connections are on the roadmap and out of scope for unblocking Claytext on PR #538. For MVP, `Cluster::dial_realms` in `src/big_node/e2e/harness.rs` dials `D_from ↔ D_to` across every active link where both endpoints hold a realm proxy for that drawer, and `src/big_node/e2e/realms.rs` pins offline-owner member↔member sync and cross-realm isolation without complicating unrelated suites.

## Open questions for the operator

- **Cross-service transactions (2026-12-01).** The big services, and nodules across dispatch, need a way to do transactional work together; #240's drawer hold is the first case found. Goal: big_cabinet is the only crate that talks to big_hive. Candidate tools (microservice practice): put state with its owner so there is nothing to join; transactional outbox plus idempotent receivers; sagas with compensations; reservations (try/confirm/cancel); durable execution (wflow, #117; ADR-level D3 already defaults durable mutations to wflow); a shared per-node SQLite database so co-located services can share one transaction. Undecided, including whether the drawer hold belongs to the cabinet.

- **Stable core id:** one reserved id on every node whose provenance is the node binary (the registry accepts it only from the binary), so cartridges depend on it through `dependencies` and resolve Lexicons through them; changes #333's per-node id.
- **System cartridges:** generalize the core special cases into "the build preinstalls N cartridges, the node writes their grants, each may name a subsystem actor", with privileged methods trusting a privileged grant instead of only the operator root.
- **Remote readers over TCP (intxt C16/C18):** explained 2026-11-24 (a web viewer reading drawers over HTTP, its handles dying at restart); recommendation: an admitted viewer actor with a durable grant plus anonymous reads of Public drawers, not a sturdyref. Not yet decided.
- **Sisters and grants (ADR 038):** only the relay orientation is built; sister re-granting is not. It cannot be a nodule (it observes); the operator wants to discuss it with processors and tasks.
- **The atmosphere border (shelved):** ADR 048, dpaths' FUSE side and the spaces experiment wait for the lanes' talk.

## Archive index

`nodule-runtime-ledger-archive.md` holds, verbatim and in the original order (headings are dated 2026-11-24):

- D0-D13 and plan P: dispatch contract sketch, manifest shape, slice decisions, Wasm provider design, init, plugs/config/security direction, Clay's needs, the registry and malleable-plug decisions, the P1-P7 big_plugs plan.
- D14-D22, plan N1-N6, D3-D6: the node PR plan with its pinned findings and root causes.
- D23-D30: the keyhive CGKA fix, install-by-capability, scale and cost tables, the datum gate cut, the big_repo wrong-turn log and perf landing notes.
- "In flight" as of 2026-11-12: ADR 037/042/044/045/047 landing notes, boot-cost measurements, the #84 freeze.
- "Done" through 2026-11-06: P2-P6, init, slices 2a-2c, dispatch slice 1, the wasmCloud fork seam, review-fix batches.
- "To do (this PR)", the merge follow-ups, and the 2026-11-17/18 follow-ups (D50-D58 in full, plus filed todos).
- The 2026-11-19 operator session and slice follow-ups.
- D31-D49: transports, datum model creep, CLI answers, rename, big_ndk week, D39 headers, D40 manifests, D41 method Lexicons, D42 configuration, D43 client identity, D46 review survey, D47-D49.
- The old "Deferred" and "Open questions" blocks, including every settled question.
