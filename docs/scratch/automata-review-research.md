# Review thread research at the stack top

Status: research findings, not decisions; the operator's answers are in big-hive-remaining-work.md (C28-C34).
Owner: the automata lane (lead).
Updated: 2026-12-01
Scope: the operator's review threads on PRs #188-#215, checked against the stack top.

Stack top: `adcc7de6` (`stack/automata-125-sim-step2`). Paths below are at that commit unless a branch is named. Read-only; nothing edited, committed or posted.
Operator-supplied branch names were resolved as `origin/stack/automata-NN-*` (they are not local branches).

Notes on method: the local Claude transcripts on this machine are only 4 sessions (2026-11-27 to 2026-11-30). The "service utils improvement" discussion is not among them (see thread 9). Statements marked "not verified" were not traced in code.

---

## 1. #188 `okv/laws.rs:13` : hard limit on a page, a million items under one rev

**State at top:**
- There is no hard limit. `Limits` is explicitly "soft by exactly one revision" (`src/big_automata/rev.rs:66-74`). The first revision of a page is always taken whole, however big. L5 in the law table (`src/big_automata/okv/laws.rs:15`) pins that as a law, and `soft_limits` (`okv/laws.rs:468-503`) checks it.
- How it degrades, per backend:
  - SQLite okv (`src/big_automata_sqlite/okv.rs:179-262`): reads in statement chunks of at most `READ_CHUNK = 1024` (`:49`, `:193`), so there is no single giant query. But `Paging::fits` (`:151-158`) admits the first revision regardless, so the whole revision accumulates into one `Vec<Entry>` (`group`) and one `Page`. Memory and latency grow linearly with the revision. Once the page has entries it stops reading a revision as soon as it can't fit (`:243-248`), so only the *first* revision is unbounded.
  - SQLite part-store log (`src/big_automata_sqlite/log.rs:210-218`): for an oversized first revision it re-fetches that revision with `usize::MAX` rows (`fetch_merged(.., usize::MAX)`), after an extra 1-row probe query to decide `through`. Same linear growth.
  - Memory backend (`src/big_automata/okv/memory.rs:449-470`): same rule.
- No cap on the write side was found. `apply` takes any batch size (multi-row upsert statements), so a huge revision is reachable.
- The replay protocol's `MAX_PAGE_LIMIT = 1024` rows (`src/big_automata/replay/server.rs:56`) is therefore not a bound on a replay page either: "a page may exceed it by the rows of one revision" (`replay/wire.rs:64-66`). `Round::limits` also passes `max_bytes: None` (`server.rs:405-411`).
- Cursor granularity: `Page.through` is a rev, not a `(rev, key)` position, so a revision can't be resumed mid-way. The SQLite read keeps an internal `(rev, key)` keyset (`okv.rs:222-226`) but it never leaves the read.
- The comment is not stale: the design is unchanged since the PR.

**Why testing missed it:**
- It is not a bug the tests missed, it is the specified behaviour (L3 "atomic revisions" plus L5). The proptest generators are tiny by construction: batches of 1-3 mutations (`okv/laws.rs:943`, `vec(mutation(), 1..4)`), 0-2 byte values, limits 1-4 entries and 1-7 bytes (`rev/laws.rs:605-608`). Proptest's boundary probing does exercise "revision larger than the limit" (limit 1 against a 3-row rev), which is the semantic edge. It cannot reach "revision larger than the machine", because generation is biased to small sizes and nothing asserts a resource bound.
- The scaling suite (`src/big_automata/scaling/okv.rs`) checks linear allocation for many small revs and 256-row paging (`okv_log_paging_is_linear`), not one huge rev read.
- What would catch it: a resource-bounded law ("one read allocates at most O(limit + one rev)" and a stated cap on rev size), a scaling test at n and 10n rows in a *single* batch with page memory measured, and a write-side cap test. In other words, a property about cost rather than about contents.

**Answer:** There is no hard page limit; a page can be arbitrarily large when one revision is, and it degrades linearly in memory and time (and on the replay path, in response bytes, since payloads ride beside the rows). Chunked SQL keeps single statements bounded but not the page. Tests encode the soft-limit rule as correct and generate only tiny revisions, so no test asserts a resource bound.

**If work is implied:** M to L. Decisions: (a) cap the rev size at the write side (reject or split a batch above N rows; this changes atomicity of bulk writes), or (b) give revs an in-rev order and make `through`/cursor a `(rev, key)` position so a rev can be paged (changes `Page`, `RevSource`, the Quint model and the replay wire, so L), or (c) leave it and document it. Then add the cost law and a 10x single-batch scaling test (S).

---

## 2. #200 `part_store/laws.rs:12` : "reconstructs access" removed?

**State at top:** Yes, stale. The law table row is now `replay of the log reconstructs membership, and grants stamp no row | replay_reconstructs_membership` (`src/big_automata/part_store/laws.rs:12`). On the PR branch (`origin/stack/automata-07-part-store`, line 12) it read "reconstructs membership and access | `replay_reconstructs_membership_and_access`". The law function and its callers are renamed (`laws.rs:510`, `part_store/tests.rs:41`, `big_automata_sqlite/suite.rs:109`, `suite/plans.rs:220`). Grants are no longer log rows, and a separate law covers them: `grants_stamp_no_row_and_wake_polls_when_they_commit` (in the same table).

**Answer:** Yes, removed. Access is no longer reconstructed from the log; the log reconstructs membership only, and grants stamp no row.

**If work is implied:** None.

---

## 3. #201 `part_store/laws.rs:1` : opaque payload bytes? Keys opaque non-utf8?

**State at top:**
- Keys: yes, opaque bytes. `PartKey`/`ObjKey` are aliases of `ByteKey` (`src/big_automata/ids.rs:3-8, 192-193`), a byte string with a 32-byte inline form. Non-human-readable serde writes raw bytes (`ids.rs:80-86`); the text form is base58btc multibase for human-readable formats (JSON), deliberately independent of what the bytes say. Tests use `b"o:\x00\x01"` and `[4; 32]` keys (`ids.rs:373-377`). The SQL layer binds them as blobs.
- Payloads are not opaque: `pub type ObjPayload = serde_json::Value` (`src/big_automata/part_store.rs:149`).
  - In big_automata and big_automata_sqlite the only things done with a payload: store it as JSON text (`big_automata_sqlite/write.rs:386`, `serde_json::to_string`), compute `PayloadDigest` as blake3 over its RFC 8785 (JCS) canonical JSON (`part_store.rs:151-175`, `json-canon` dep) so `1` and `1.0` are one payload (tested at `laws.rs:1451-1456`), compare digests, ship it on the wire, and test for `null` as "no hint" (`sync/cursor.rs:156`, `peer.rs:1078` `unwrap_or_default`).
  - Code that looks inside: `big_hive/sync/backend.rs:171` (`heads_of`: parses `heads` of a tree payload, a peer's untrusted input), `big_hive/executor.rs:309-340` (`Frontier::to_payload/from_payload`), `big_hive/access_feed.rs:192-230` (`AccessDelta` payload), and the legacy `big_blobs/sync.rs:121` on the old `big_sync_core` type. So it is not only the sync backend: the executor and access feed write and read payload shapes too, but all of those are per-part-kind backends above big_automata. big_automata itself never inspects a payload beyond the digest and `is_null`.
- Wire (`replay/wire.rs:94`): `PageEvent::Changed.payload: ObjPayload` inside XRPC JSON. Opaque bytes in JSON would go through the ByteKey base58 form unless a different encoding is chosen, and base58 is quadratic for large inputs; base64 would be wanted.
- Footprint of `ObjPayload`/`PayloadDigest`: big_automata 24 files / 105 lines, big_automata_sqlite 5 / 24, big_hive 5 / 17.

**Answer:** Keys are opaque bytes already. Payloads are JSON values, and only the per-part-kind backends (big_hive's sync backend, executor frontier, access feed) look inside; big_automata and the SQLite layer only store, digest and forward them. Making them bytes is mechanical in big_automata but moves two things: canonicalization (the "equal JSON hashes equal" guarantee becomes the producer's duty, or the digest is just blake3 of the bytes), and the SQLite column (JSON text to BLOB, a migration) plus a JSON-friendly wire encoding.

**If work is implied:** M. Decisions: (a) digest over raw bytes (producers must be canonical) or keep canonical-JSON for JSON payloads; (b) wire encoding of bytes in JSON (base64, not the base58 key form); (c) a payload size cap goes naturally with this (ties to thread 11); (d) migration of the stored `payload` column (guardrails migration-identity rules).

---

## 4. #204 `replay/client.rs:167` : set-based route mutators vs hundreds of routes

**State at top:** The comment is stale for the client. `set_wanted(&BTreeSet<Route>)` (the PR branch's `client.rs:167`) no longer exists. `ReplayClient` has incremental `want`, `want_in`, `unwant`, `retry_blocked` (`src/big_automata/replay/client.rs:182-239`), each O(log routes); `PeerMachine::update` takes only deltas (`added_parts, removed_parts, added_objects, removed_objects`, `sync/peer.rs:447-475`). I did not find a remaining set-diff API.

Other places that scale with route count (hundreds of object routes), as far as I could confirm from code:
1. `Lanes::flush` is O(routes) per due lane, documented (`replay/lanes.rs:57-59`); `ReplayClient::round` iterates all acked routes (`client.rs:437-453`). A lane with a round in flight costs nothing.
2. A round names every route of its lane. There is no cap on targets per round; the request grows by one `(u32, u64)` pair per route. The session cap is `MAX_TARGETS_PER_SESSION = 16_384` (`replay/server.rs:43`); the scaling tests run at 1,638 and 16,380 *part* targets (`scaling/replay.rs`).
3. Per round on the SQLite server (`big_automata_sqlite/serve.rs:40-135`): one policy verdict per object route (`judge.object_verdict`), then one SQL statement per route (an `Arm` per object, chunked by parts; `log.rs:36-60, 181`; `fetch_merged` loops `for arm in arms`). Caught-up arms with `lo >= hi` return early without a query, but a woken round with N object routes still does N verdict calls and up to N statements. The long-poll hub wakes only the rounds whose interests a commit touched, but a woken round then re-reads all N of its routes.
4. A newly acknowledged object route joins the `Live` lane (`lanes.rs:226-232`) and goes into the *next* Live round; law 3 allows one round per lane in flight (`lanes.rs:30`), and a Live round is held up to `MAX_HOLD` = 15 s (`driver/run.rs:112-115`, `server.rs:59`). I found no mechanism that interrupts a held Live round when a route is acked, so opening an object interest while a held Live round is parked may wait for that round to return or for a commit on one of its routes. Not confirmed with a test; worth a targeted one.
5. `admit_into` does `update.generations.iter().find(..)` per part addition (`replay/server.rs:297`): O(additions x generations) per update. Fine at hundreds, quadratic near the 16k cap; the scaling test passes `generations: vec![]`, so it would not show it.
6. Update traffic: one update in flight at a time, additions coalesce in `pending` (`client.rs:244-290`), so a burst of interest opens becomes one update. Fine.
7. Long-poll: a waiter holds a sorted `Box<[K]>` of interests and an index by interest (`long_poll/machine.rs:78, 221-234`); a round of N routes parks N index entries and each re-park re-sorts N. ADR 068 already lists "waking every held long-poll on every commit is O(n)" as deferred.

**Answer:** The client mutators are already incremental, so that part of the comment is stale. The remaining scale risks are server-side per-round work (one verdict and one statement per object route, repeated on every woken round), the one-held-round-per-lane rule delaying a new object route's first read, and a quadratic find in `admit_into`. No scaling test covers object routes or the SQLite backend.

**If work is implied:** M. Decisions: whether to interrupt or cancel a held Live round when a route joins (changes the lane laws), whether to batch object-route arms into one statement, and an object-route scaling test at hundreds and thousands of routes (S).

---

## 5. #205 `service_client_iroh_rs/lib.rs:16` : XRPC subscriptions over iroh-http, full XRPC

**State at top:** The comment is unchanged and still accurate: "Unary calls only" (`src/service_client_iroh_rs/lib.rs:16-19`).
- Server side: per the comment, `service_utils_rs` upgrades an iroh exchange to its websocket subscription wire (not verified in router code).
- Native client: subscriptions are implemented over plain TCP/Unix HTTP upgrade (`service_client_native_rs/xrpc/client.rs:186-280`, framing in `xrpc/ws.rs`), with `wss` unsupported. `Transport::Iroh` answers a subscription call with `ClientError::transport("XRPC subscriptions are not carried over iroh")` (`service_client_native_rs/transport.rs:228-232`; variant doc "unary only" at `:45`).
- Missing pieces, per the crate doc: hyper's upgrade of the response over the iroh stream, and moving the websocket framing out of `service_client_native_rs` into a wasm-capable crate (whether `ws.rs` is free of tokio-net is not verified).
- The operator's second sentence is right: this is XRPC over iroh-http (HTTP/1 over one QUIC bi-stream per exchange). ADR 068 section 5 states it.
- big_automata itself uses only unary methods (all six are procedures), so nothing on this stack needs subscriptions yet. Held rounds are long polls (ADR 068 "Deferred" lists moving held polls to subscriptions).

**Answer:** XRPC has subscriptions, and the server side and the native TCP/Unix client carry them; the iroh client does not, so iroh-http is unary-only today. Full support means the client half of the websocket upgrade over `IrohHttpStream` plus moving the framing to a portable crate; no current consumer needs it.

**If work is implied:** M. Decisions: do it now (no big_automata/big_hive consumer; held polls are served by long-poll rounds) or when a browser subscription consumer lands; where the ws framing lives.

---

## 6. #205 `service_client_native_rs/transport.rs:1` : replace IRPC with our own postcard scheme? In the ledger?

**State at top:** I found no decision to replace IRPC with a postcard scheme of our own. What is recorded:
- ADR 068 (`docs/adrs/2026-11-28-cross-node-rpc-is-the-service-protocol.md`, decisions 1 and 4): every cross-node call is declared with `declare_service_protocol!`; **XRPC over HTTP (JSON) is canonical**, reached over iroh streams between nodes, a Unix socket for the daemon, direct in-process for tests. The standalone irpc *transport* (`Transport::Irpc`), `IrpcAdapter` and `Admission` are to be removed ("cut A"). **A same-build binary codec (postcard or rkyv) is explicitly deferred**, to be built only if the service-stack audit or benchmarks show JSON costing real time, negotiated by a build/protocol hash with JSON fallback.
- Elsewhere: `docs/scratch/prod-readiness-ledger.md` lines ~1000-1015 (operator 2026-11-25); `docs/scratch/big-automata-port-ledger.md` ~line 869 ("A postcard or other binary encoding can come later"; audit decision: "Codec later: a fixed encoding per method, atproto-style, with CBOR as the binary option"); `docs/scratch/big-hive-remaining-work.md` (main checkout, untracked) row C15: "ADR 068's decided removal of `IrpcAdapter`: still in use", S-M, no owner.
- Code at top: `Transport::Irpc` still exists (`service_client_native_rs/transport.rs:41-42, 55`), `IrpcAdapter` still has 14 references (`service_utils_rs/irpc_adapter.rs`, `e2e/irpc.rs`, `big_cabinet` tests), `Admission` is still exported (`service_utils_rs/lib.rs:51`). Neither cut A nor cut B has landed on this stack or on `main` (`aa0fcdcc`). ADR 068's header says the same.
- The operator may be remembering ADR 016's original plan (irpc + postcard-typed contracts spanning in-process and daemon), which ADR 068 superseded because irpc's remote half is bound to QUIC (`RemoteConnection::open_bi`) and cannot cross the Unix-socket daemon or the browser. The macro still expands to irpc derives, and irpc stays as the in-process envelope (`Reply`, `WithChannels`). I found no text saying "replace irpc with an own postcard-based scheme".

**Answer:** The ledger records removing the irpc transport (C15, ADR 068 decision 4, cut A) and deferring a binary codec; it does not record an own postcard scheme. If the operator remembers a stronger decision, it was made somewhere that is not in the ADRs, the ledgers or the transcripts available here.

**If work is implied:** S-M for C15 as scoped (remove `Transport::Irpc`, `IrpcAdapter`, `Admission`; port the e2e and the two `big_cabinet` cross-transport tests; the cancellation-ledger cleanup is left undecided in the design doc). A postcard scheme would be a separate, larger item; decision needed: is it wanted at all versus the deferred negotiated codec.

---

## 7. #215 `big_automata_iroh/lib.rs:14` : replace all mutexes in big_hive and below with surelock

**What surelock is:** `surelock` 0.1.1 (crates.io, by expede), "Deadlock-freedom for Rust". It prevents circular wait by acquisition through a `MutexKey`: `LockSet` for atomic multi-lock acquisition sorted by `LockId`, and compile-time lock levels (`LockAfter`). Locking happens inside a `lock_scope(|key| ..)` closure and is infallible (no `Result`, no poisoning). `no_std` compatible. It is already a workspace dependency (`Cargo.toml:215`, `Cargo.lock:16617`), used by `big_automata`, `big_repo`, `big_blobs`, `big_sync`, `utils_rs`, `daybook_core`, `daybook_cli`, `daybook_ffi` (about 227 mentions in `.rs`), and `clippy.toml:10` already bans holding a surelock guard across await. big_automata already uses it in `rev.rs`, `long_poll/driver.rs`, `part_store/memory.rs`.

**Counts of `Mutex`/`RwLock` type or constructor lines (grep heuristic, not exact; test, e2e, laws, sim and bench paths separated):**

| crate | std Mutex/RwLock, production paths | std, test/e2e/bench paths | tokio | async_lock | parking_lot | already surelock | `.lock()` call sites |
|---|---|---|---|---|---|---|---|
| big_hive | ~35 (1 is an `RwLock`: `facade/directory.rs:130,157,194`) | ~54 | 0 | 6 lines, one `Arc<async_lock::Mutex<_>>` at `facade/net.rs:1082` | 0 | 0 | 148 |
| big_automata | ~7 | ~16 | 0 | 0 | 0 | ~13 | 31 |
| big_automata_iroh | 2 (`serve.rs:68, 263`: the session table, `Mutex<ReplayServer>`) | 0 | 0 | 0 | 0 | 0 | 1 |
| big_hive_iroh | 0 | 2 (`e2e.rs:177,184`) | 0 | 0 | 0 | 0 | 11 |
| keyhive_sqlite | 0 | 1 (a test-suite log, `suite/plans.rs:39`) | 0 | 0 | 0 | 0 | 1 |
| keyline_sqlite | 3 (`memo.rs:38,44`, `store.rs:67`) | 1 (`suite/recording.rs:21`) | 0 | 0 | 0 | 0 | 4 |
| sqlite_rs | ~16: `native.rs` has about 14 `StdMutex` fields (`:359-360, 399-401, 447, 509-519`), plus `native/exec.rs:189`, `native/gate.rs:41`, `shared.rs:49`, `web.rs:459` | 0 | 1 (`tokio::sync::Mutex` `init_lock`, `native.rs:277, 516`) | 0 | 0 | 0 | 40 |

parking_lot is not used in any of the seven crates.

**Answer:** surelock is already in the workspace and in big_automata; the seven crates still use `std::sync::Mutex` almost everywhere (big_hive and sqlite_rs are the bulk), plus one tokio mutex (the sqlite_rs init lock) and one async_lock mutex (big_hive facade/net.rs, held across awaits). The mechanical swap is the std ones. The two async-held mutexes cannot move as they are: surelock guards are scoped closures and clippy forbids them across await, so they need a restructure so the lock is not held across await, which the keyhive-access serialization at `facade/net.rs:1078` may not allow.

**If work is implied:** L for all (about 150 std sites in big_hive and 40 `.lock()` in sqlite_rs; every site becomes a `lock_scope` closure, which reshapes code that returns guards, such as `ReplayService::server()` at `big_automata_iroh/serve.rs:93`). Decisions: scope (production only, or tests too), what to do with the async-held locks, whether lock levels (`LockAfter`) are wanted or only the scoped-guard API, and whether sqlite_rs (a foundation crate also built for wasm) takes the dependency.

---

## 8. #215 `replay/spec/server.md:1` : is this quint rust connect? Why not drive Rust from Quint directly?

**State at top (our approach):** Not quint-connect. The workspace pins `quint-connect = "=0.1.2"` (`Cargo.toml:320`) but no crate depends on it and no Rust file imports it at the stack top. Our pipeline, which `server.md` describes (all in `src/big_automata/replay/spec/`):
1. `server.qnt` models the `ReplayServer` machine alone.
2. `server.py regen` compiles it with `quint compile --target=tlaplus`, runs TLC (the jar bundled in Apalache) with `VIEW srv` and a wrapper that `PrintT`s every `(state, event, answer, next state)`, and writes `server.graph.json` (141 nodes, 1 MB, checked in; `regen --check` detects staleness).
3. `replay/server/tests/conformance.rs` (`include_str!` of the graph, `:24`) drives the real `ReplayServer` to each node by shortest paths and, for **every (node, event) pair**, checks the Rust answer and next state equal the model's (`every_edge_matches_the_model`, `reaches_exactly_the_graph`, `sessions_are_isolated`).
- Same pattern for the walker kit (`kit/walk/tests/conformance.rs`), the document machine (`big_hive/document/tests/conformance.rs`) and the keyhive boundary (`big_hive/keyhive_boundary/conformance.rs`). ADR 069 records the choice: "conformance of the Rust machine against the full graph of the model".
- `session.qnt` (client, server and a lossy network) is model-checked with TLC only; I found no Rust conformance for it (`replay.rs:129` cites it as the model).

**#117 (`feat/native-wflow`, open, `CONFLICTING`, head `b3b614d3`):**
- It uses quint-connect proper (`src/wflow_core/partition/authority/conformance.rs`): `impl Driver for AuthorityDriver` with a `switch!` over about 30 model actions, a mirrored `model.rs` (state projection), a coverage map that refuses a trace set that never reaches an action, and constants mirrored between model and Rust. quint-connect runs `quint run` (random simulation) to produce traces and replays each trace step by step into `Driver::step`, comparing model state to projected Rust state after each step. The model is 1,595 lines (`authority.qnt`). Per the ledger, its CI ran `quint typecheck`, `quint run`, and `quint verify --max-steps=3` (about 7.5 min).
- Our `formal-tools.nix`, the `quint-connect` pin and the devshell wiring came from #117 via #167 (`prod-readiness-ledger.md` ~lines 582, 621).

**Concrete comparison:**
- quint-connect: Quint drives Rust *by sampling*. Traces are random paths of bounded length; a sample can miss an edge, so it needs a coverage assertion; it needs a Driver with action-by-action glue plus a state-mirror struct; it needs the quint toolchain at test time. Strengths: works for machines too large to enumerate fully.
- Ours: TLC enumerates the *entire* reachable graph offline; the checked-in JSON means `cargo test` needs no quint; the Rust test checks the whole alphabet at every node, so it cannot miss an edge and also checks the Rust accepts *exactly* the model's events. Costs: the model must be small enough to enumerate (the server model is limited to one session id, generations 0..2, ids 0..2), a fixture to regen and review (1 MB JSON), and exhaustiveness only within the bounded configuration. The ledger cites flotilla-org/flotilla#3109, where full-graph conformance caught both planted bugs and trace replay caught one, and says quint-connect trace replay is "used only for code too rich for the full graph" (`prod-readiness-ledger.md` ~line 705).
- Why the Quint model does not drive Rust "directly": it is a model of the transitions, not something a test can call. Either path needs a Rust-side driver that maps abstract events to real calls. The difference is who enumerates (a random simulator at test time, or TLC once, offline).

**Answer:** It is not quint-connect; it is full-graph conformance, which ADR 069 chose over trace replay. quint-connect is used only in the open #117 (wflow authority) and is an unused workspace pin here. The two are alternatives; the graph approach is exhaustive on small machines and needs no quint at test time.

**If work is implied:** None unless the operator wants quint-connect for a machine too big to enumerate (a driver per machine, M each). `server.md` could say in a sentence why it is not quint-connect (S).

---

## 9. #215 `replay/wire.rs:127` : stringly stuff in service_core_rs, decisions neglected

**State at top:** `wire.rs:127-129` declares the three methods with a literal NSID string each: `service_core_rs::service_method!(UpdateSession => SessionUpdated, SessionError, procedure("org.townframe.bigsync.replay.updateSession"))`. The same appears in `sync/rpc.rs:76-78` with wire names (`partSummaries`, `changedBuckets`, `leafBuckets`) that do not follow the struct names. The method list is repeated in `declare_service_protocol!` (`wire.rs:133-142`) and again in the bindings (`sync/rpc.rs:217-228`, `big_automata_iroh/serve.rs`).

**The transcript:** The discussion about improving service utils is not in the 4 local Claude sessions (grep for `stringly`, `service utils`, `service_utils` found only this session's own lines and unrelated big_hive work). What exists instead:
- `docs/scratch/prod-readiness-ledger.md` (commits `376e7d35`, `41491071` on main, 2026-11-25/26): "Service rework cut points (agreed with the nodules PR marshal, 2026-11-25)" and "2026-11-26: service rework, cut A item from the operator via nodules".
- The design and audit doc `docs/scratch/service-macro-rework.md` (715 lines), from the branch `agent/service-rework`, which no longer exists in this repo or on origin. A copy sits in an unversioned directory: `/home/dman-os/mothership-evac/trees/wt-automata-rpc/docs/scratch/service-macro-rework.md`. It ends with 6 "questions for the operator (not decided here)", so its Part B shape is a proposal.
- ADR 068 decision 4.

**Decisions on record, and whether the stack top honors them:**

| Decision (source) | Honored at top? |
|---|---|
| Declarations move to a `protocol!` block with names inferred from the struct ident, authority declared once (cut B; ADR 068 d.4). Removes literal NSID strings and the 3-4x restatement of the method list | No. Literal NSIDs, `declare_service_protocol!` and binding lists still repeated (`wire.rs:127-142`) |
| Wire renames of the `bigsync.rpc` names (and blobs, dispatch), operator-approved | No (`sync/rpc.rs:76-78` unchanged) |
| Remove `Transport::Irpc`, `IrpcAdapter`, `Admission` (cut A; ADR 068; C15) | No (see thread 6) |
| `service_core_rs/xrpc.rs` stops naming nodules: six `NODULE_*_HEADER` consts move to a contract crate with a typed `GuestAuthority` (cut A item, 2026-11-26) | No (`service_core_rs/xrpc.rs:16` still defines them) |
| Flag `PollDatums`, `WatchCartridges`, `PageSession` as `long_poll` so the router admits them in the long-poll pool | No for `PageSession` (no `long_poll` in `wire.rs`; the macros can't set it) |
| `decode_response`: decode the success body straight into `O`, no `Value` | Yes (`service_client_core_rs/xrpc.rs:275-278`) |
| Typed endpoint identity, drop-as-cancel on every transport, wasm iroh client | Yes (commits `9b9e484f`, `1b04e2e7`) |
| Report 429 as `outcome_unknown: false` and surface `Retry-After`; drop extra `RequestContext` clones, one-byte WebSocket handshake reads, double event parse | Not checked |
| `RequestContext` string fields (`authorization`, `idempotency_key`, header `HashMap<String,String>`, `service_core_rs/context.rs:22-28`): the design doc audits them as allocation costs (3-5 allocations per clone) | No decision recorded to type them; untouched |

`wire.rs` also carries a stringly piece of its own: `SessionError::Invalid(String)`.

**Answer:** The record I can find (ledger cut A and B, ADR 068 decision 4, and the old service-rework design doc) says literal NSID strings and the repeated method lists were to go away through the `protocol!` block, and nodule-specific header consts were to leave `service_core_rs`. None of that landed, so `wire.rs:127` is the old form. I can't confirm which "stringly" decisions the operator means, because the conversation is not in the local transcripts; the list above is what is written down.

**If work is implied:** L for cut B (a new proc macro in `src/macros`, wire renames, public-api re-bless; it was the service-rework lane's job, "later"), S-M for cut A. Decisions: adopt cut B on this stack now or leave `wire.rs` until it lands; the 6 open questions at the end of the design doc; whether the operator can paste the original discussion.

---

## 10. #215 `big_automata_iroh/Cargo.toml:1` : crate misnamed?

**State at top:** On `origin/stack/automata-12-replay-responder` the crate held only the serving half (`ReplayService`, `boot`). Now it holds two halves (`src/big_automata_iroh/lib.rs:1-15`):
- `client.rs` (121 lines): `PeerRpcClient`, the `BigSyncRpcClient` implementation over typed `service_client_core_rs` clients of a host that serves both protocols. The only iroh-specific piece is the `over_iroh(IrohHttp)` constructor (`client.rs:68`); it builds for the browser.
- `serve.rs` (284 lines): `ReplayService` (a `Mutex<ReplayServer>`, the embedder's principal mapping) and `boot`, hosting `ReplayProtocol` and `SyncRpcProtocol` on `service_utils_rs`'s portable core.
- The protocols themselves are NOT in it: `ReplayProtocol`, `UpdateSession` etc. are in `big_automata::replay::wire` (`wire.rs:127-142`) and `SyncRpcProtocol` in `big_automata::sync::rpc`; the lib doc says "this crate adds no protocol semantics". So the premise that it holds the protocol itself is not what the code shows; it holds the service-stack bindings of the protocol.
- Production code names iroh only in `client.rs` (`IrohHttp`); `iroh` is a dev-dependency. Consumers: `big_hive_iroh`, `big_automata_web`.

**Answer:** The name over-promises iroh: the crate is the service-stack binding of the big_automata protocols (a typed client adapter and a service host), generic over transport apart from one constructor and its tests. It does not hold the protocol definitions (those are in `big_automata`). A neutral name would be something like `big_automata_service`.

**If work is implied:** S (rename the crate and its dependents `big_hive_iroh`, `big_automata_web`; `Cargo.lock` x3, `public-api.txt`, `guardrails.toml`, docs). Decisions: the name, and whether `big_hive_iroh` should follow (it does depend on `iroh`, so probably not).

---

## 11. #215 `part_store.rs:252` : byte budget on replay page reads?

**State at top:** No. (Line 252 at top is `LogSelector::Routes`; the comment concerns the replay read path.)
- Row count is bounded: `MAX_PAGE_LIMIT = 1024` rows per round (`replay/server.rs:56`, clamp at `:274`), overshooting by at most one revision.
- Bytes are not: `Round::limits` returns `max_bytes: None` with the comment "The page's bytes are not bounded here: a page is bounded in rows, and payloads ride beside the rows" (`replay/server.rs:405-411`). The machinery exists below it: `Limits::max_bytes` (`rev.rs:72`) is honored by every backend, but for the log it counts `log_row_bytes` of the key and entry, not the payload, which is fetched afterward.
- Payloads are arbitrary JSON with no size cap on write (`set_payloads`, `big_automata_sqlite/write.rs:323`; I found no payload size limit anywhere). So a page of up to 1024 payloads (plus an oversized first revision, thread 1) has no server-side byte bound.
- Other limits on the path: the router limits *request* bodies (`XrpcRouter::new(max_body_bytes)`, `service_utils_rs/xrpc/router.rs:304-359, 519, 637`); the iroh client limits *response* bodies (`IrohHttp::new(.., max_response_bytes)`, `service_client_iroh_rs/lib.rs:198-222`; the e2e and the web fixture use `1 << 20`). A response over the client cap fails the call; I found nothing that makes the client retry with a smaller `limit`, so such a page presumably fails again identically instead of progressing. Not confirmed with a test.

**Answer:** No byte budget on replay page reads: rows are capped at 1024 per round, payload bytes are not capped anywhere on the server, and the only byte limit on the path is the client's response cap, which turns an oversized page into a failed round. The row-based `Limits::max_bytes` exists in the read contract but the replay path passes `None`, and it would not count payloads anyway.

**If work is implied:** M. Decisions: a payload size cap at write (ties to thread 3) and/or a page byte budget that counts payload bytes (stored payload lengths could be summed in the read), and what an oversized single revision does (ties to thread 1). Add a test where a page exceeds the client's response cap.
