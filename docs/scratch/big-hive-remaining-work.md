# big_hive: remaining work

Status: the lead's working list; rows say whether each is decided, proposed or open.
Owner: the automata lane (lead).
Updated: 2026-12-01 (C52-C67)
Scope: everything left below big_cabinet for big_hive and big_automata.

The lead keeps this list. It is updated whenever a lane starts, lands or finds new work. Stack top: `adcc7de6` (125 slice 1), 2026-11-30. Retry vs lock: retry, operator 2026-11-29; rationale at the site in `keyhive_driver/hive.rs` `prepare`. As of 2026-11-28 late evening.

**Done** means it has landed on the stack and the lead has verified it: full suite, clippy, lint, api and matrix.

Sizes: **S** is under 2 hours for one lane. **M** is half a day. **L** is a day or more, or several lanes.

## The goal (the operator's words)
Everything below big_cabinet is closed: benched, stressed, simulated and running in the browser, ephemeral included. big_hive isn't touched again after big_cabinet starts.

## Built since (2026-11-29), linear and pushed; the top is `stack/automata-118-facade-finish` = `4a854766`
| Item | Branch | Notes |
|---|---|---|
| Access feed | 103 | Fixed a real regression: group reach now covers documents the operation doesn't name |
| Simulation steps 0–1 | 104 | 100 seeds × 2 runs give identical traces; keyhive `contact_card` fix pinned |
| Walker kit and Keyline `seq` | 111 | `Walk`, `Cohorts`, contract suite; Quint model with TLC in 114 |
| Pluggable access policy | 110 | Access rows are a plugin; membership-only log |
| Declared parts and Keyline policy | 113 | Judged on effective standing |
| Local arrivals part | 114 | `/seds` equivalent |
| Group-part worker | 115 | Membership by the walker; inline writes removed |
| StaleWrite race fix | 116 | A batch re-prepares when the CGKA graph grows under it |
| Document interest as object routes | 117 | Object lane part; `object_verdict` |
| Facade finish | 118 | `known_as`/`members_of`, the error story, `Connection::ended`, Replaced |

**In flight (2026-11-30 evening):** lanes 125/127/128 died at the weekly limit and were restarted as 125b (seed-4 `Eligible` ordering and shutdown-order nondeterminism, then crash-restart), 127b (strip unrelated fmt/graph churn from `8bd39783`, finish the rule-3 and residual laws) and 128b (finish the connection API from its uncommitted diff, plus the seed-14 survivor bug). Stack top `adcc7de6` (125 slice 1). Next free slot: 500-document part sync perf.

**In flight (2026-11-29 night):** stack top `92830a06` (… 121 generations `aa20ea35` → 126 plain Send `0b98d290` → 124 cost census `92830a06`, see `docs/scratch/big-hive-cost-census.md`). Running: 125 sim step 2 slice; 127 keyhive pin revert + verdict citation rule 3; 128 connection-management API (big_hive closes nothing). Next: perf of a 500-document part sync (24 s, 6 s writer hold: ~1.35k worker jobs per doc), revocation re-judging every part (O(k·D)), write cost growing with history, 2.2 MB heap per individual.

**Left:** the bench and cost census (C12); simulation step 2 (C13); GAP6 (C8); lane 91's holes (C10); `future_form` (C9); the renames (C14); Silcrow's block and ADR 071's laws; the heavy-stress `DuplicateSeqNumber` panic (parked); the jj rebase onto main (deferred until PRs).

## Landed 2026-11-29 ~02:00
`stack/automata-106-landed-1129` = `74ed55b1`: the checkpoint in the machine, cold hydration, the stress harness, `big_hive_iroh`, and the ADR refresh. The suite passed 1465 of 1467. Offline transfer passes alone (the failure was load; the canaries now run one at a time). The heavy relay stress has never been green, and lane 108 is diagnosing it.

**Batch 2** (`stack/automata-107-batch2-wip` = `95043b99`): founding with content, interest, and the browser full stack. Conflicts resolved; clippy clean. Still waiting for the access feed, then one full suite.

**Operator, 2026-11-29: features before greening.** Don't stress a half-built hive. The heavy relay stress lane is stopped. It had seen a duplicate-sequence panic, which is instrumented on `backup/automata-heavy-instr` (`6e3fcf40`) but not diagnosed. It's parked until the features are in. **What it found:**
- **A panic:** `committed changes apply: DuplicateSeqNumber(1, ActorID(..))` at `document/inputs.rs:765` (`apply_found`). The same actor wrote seq 1 twice with different contents.
- **A separate stall:** in the first settle, with a restarted node "losing" tokens, and one node's frontier at rev 109 behind its tree at rev 156.

Neither is diagnosed, and they aren't shown to be the same defect. The panic is the strongest lead.

**Stack top (2026-11-29):** the walker kit, `stack/automata-111-walker-kit` = `dad2ff2f`: the Keyline certificate `seq` plus `kit::walk` `Walk`/`Cohorts` with the contract suite and strict fake. It sits on the simulation, `69e2f9c3`. The Quint model of `Walk` isn't done.

## A. In flight (older entries kept for history)

| # | Item | Size | State |
|---|---|---|---|
| A1 | Checkpoint trigger moved into the Document machine; heads scope wired; GAP4 conformance fake made real | M | Lane running (TLC check and narrow tests) |
| A2 | Cold hydration serves what it can read (stress signature A); live and hydrated paths park the same way | S | Branch at `26280e85`. **Regression:** `1bfa1fd6` breaks two coordinator sim cases (a document expected Live now parks), and probably two stress tests. The lane is fixing it. |
| A3 | ADRs 060–070 refreshed against the top; evidence citations; stale ledger rows | S | Done on `stack/automata-100-adr-refresh` (12 commits, lint clean); lands with the B batch. The ledger's counts are not recomputed. |
| A4 | Browser full stack: two hives in workers over an iroh relay, syncing, ephemeral, reload | M | Lane running |
| A5 | Facade design revised with the operator's answers to D1–D8, and the size of D3 | S | Done (`7010eb99`) |

## B. Ready to land (next batch, one full suite)

| # | Item | Sha |
|---|---|---|
| B1 | Stress harness, the canary; its model expects what the watermark withholds | `8b673053` |
| B2 | Cold hydration (A2) | `9d0b322c` and its follow-up |
| B3 | `big_hive_iroh` on the caller's endpoint | `ee92c3bf` |
| B4 | Checkpoint into the machine (A1): the trigger is in the machine, the GAP4 fake matches real keyhive, TLC safety holds (209M states) | `81e307ef`; cold hydration rebases onto it |

## C. Still to build (refreshed 2026-11-30 against the stack top `adcc7de6`)

Sections A and B above have all landed (106, 107). Items marked done were checked against git on 2026-11-30.

**Done:** C1 facade and interest (`10cddcc9`, 117); C2/C2+/C3 founding with content, import and reservation (`61c687de`); C4 access feed; C5 `known_as`/`members_of` (`94adc3b6`); C6 one error story (`e6930a31`); C7 connection end (118; the API rework is lane 128b); C8 GAP6 frontier epoch (119, `b115a51b`); C9 plain `Send` (126); C10 lane 91's holes (120, 123, 127b); C11 granted-before-tree (`8f972dbc`); C12 bench and cost census (124); C13 simulation step 1 (104); C18 port ledger revived and corrected (`57270413`, `8877b8ab`); C19 declared group parts (113); C20 walker kit and group-part worker (111, 114, 115); C21 access as a Keyline-backed policy (110, 113).

**In flight:** 125b simulation step 2 (determinism, crash-restart); 127b citation determinism; 128b connection API plus seed 14; 129 part-sync read chatter (C26); 130 per-individual heap (C27).

| # | Item | Size | Depends on | Why |
|---|---|---|---|---|
| C13b | Simulation steps 2+ beyond lane 125b (see the simulation design) | L | 125b | Goal: simulated |
| C15 | ADR 068's removal of `IrpcAdapter`, `Transport::Irpc` and `Admission` (cut A); the rationale still stands (QUIC-bound remote half, one canonical XRPC stack) | S–M | | Review #205 |
| C16 | Verify that the new checkpoint has a counterpart to old big_repo's lowest-issuer ping-pong guard (ledger C3) | S | | Unverified; no commit found |
| C17 | A test that a peer's replay can never name a frontier object (ADR 063) | S | | No test found |
| C22 | What big_cabinet's datum store dropped compared with the old facet store | ? | big_cabinet day | |
| C25 | Revocation re-judges only the affected part | S | | Census section 4 |
| C23 | **Per-context keyring** (operator, 2026-11-30): each context has a *context individual* whose private key lives in a shared, mutable, local-first keyring and is used **only** to sign device additions, plus one *device individual per (device, context)* that does all ordinary work; device keys are never reused across contexts. A new device is admitted by the keyring holder signing it into every context. Rejected: every device holding every context individual (a keyring leak masquerades as and decrypts every context forever, strictly weaker than revoking one device). Open: build the keyring on Keyline/keyhive/big_hive; offline or online key store in the critical path of device addition; how it relates to the earlier "per-drawer group of my devices" decision; per-individual heap (2.2 MB) multiplied by contexts | L | design | Device addition and compromise recovery |
| C23 note | **Refined by the operator, 2026-11-30:** per context there is a group plus individuals (device individuals and the context key), all with keys used only in that context. No public key is shared across contexts, so even a device can't link two contexts. The earlier "per-drawer group of my devices" is this, with per-context device keys. That relationship is no longer open. | | | |
| C24 | **Super parts** (operator idea, 2026-11-30, undecided): a part whose objects are other parts or drawers; for each one the relay puts its latest cursor in the payload. One subscription to a relay-held super part then signals changes in N parts. **Aim:** on the relay-mediated default (Android), 1000 chats shouldn't need 1000 connections or replay sessions, nor the per-drawer sponsoring the super drawer needed. **Tension:** the super drawer was dropped for metadata, because members could see what joined it. A super part is relay-local, so only the relay can link your parts; that's the exposure already accepted for per-drawer relay grants. But connection identity is per context today (one connection per identity), so one subscriber across many contexts needs an unlinkable subscriber identity, or it links them at the relay. Compare with single-stream sync across rooms elsewhere. | M? | operator | Notification fan-in |
| C26 | **Part-sync read chatter:** a 500-document part takes 24 s, about 283 read leases and 1,350 worker jobs per document, with a 6 s writer hold. Census section 6 | M–L | | Perf, critical path to ready |
| C27 | **Per-individual heap:** 2.2 MB against keyhive's 250–650 KB, multiplied by contexts under C23 | M | | Perf, memory |
| C28 | **Hard page caps** (operator, 2026-11-30, from review #188): no page may be unbounded. Today every "soft by one revision" reader returns a whole first revision (okv `Limits`, the part-store log, replay). The direction is ordering rows within a revision with a `(rev, key)` cursor, because large revisions are realistic: one revocation can move thousands of rows. First inventory every system with the soft-by-revision rule and check that the change fits each; then a cost law and a 10x single-revision scaling test | L | | Review #188 |
| C29 | **Replay at hundreds of object routes** (review #204): a batched policy check instead of one per object route per round; one statement per round rather than one per route; the held Live round delaying a newly acked route; the quadratic `admit_into`; a scaling test at hundreds and thousands of routes | M | | Review #204 |
| C30 | **Opaque payload bytes plus byte budgets** (operator: obvious, zero back-compat; digest over the raw bytes, base64 inside object bodies) (reviews #201, #215): payloads JSON to bytes (digest, column migration, wire encoding), a payload cap at write, and replay pages budgeted in bytes that count payloads | M | | Reviews #201, #215 |
| C31 | **surelock everywhere below big_cabinet** (review #215): bump 0.1.1 to 0.3.x, which has async locks. Migrate every std, tokio and async_lock mutex in big_hive, big_automata(_iroh, _sqlite), big_hive_iroh, keyhive_sqlite, keyline_sqlite and sqlite_rs, tests included (mechanical). The bump also touches the other 0.1 users (big_repo, big_blobs, big_sync, utils_rs, daybook_*) | L | | Review #215 |
| C32 | **XRPC subscriptions over iroh-http** (review #205): the client half of the websocket upgrade over `IrohHttpStream`; the framing moved to a portable crate | M | a consumer | Ledgered, not now |
| C33 | **Multi-writer SQLite** (operator, 2026-11-30, to discuss): Turso/libSQL concurrent writes as the answer to writer-hold costs (group-part declare, part sync), rather than redesigning around one writer | ? | discussion | Census findings |
| C34 | **Rename `big_automata_iroh`** (review #215): it's the service binding (typed client plus host), not iroh-specific | S | | Review #215 |
| C35 | **Serving shape** (operator, 2026-12-01; UPDATED the same day: peers DO become dispatch callers, so one router for local and peer calls, a transport fact in the caller, endpoint-authenticated admission, serving MANY iroh endpoints. Build NOW): a connection's identity is its handshake (subduction, signed as the individual), not the router; the endpoint per individual comes from `SessionPrincipal::Node` binding and unlinkability. Not every individual is a contactable endpoint, and most reach peers through relays. Apps like p2p chat may need N endpoints: investigate how iroh's router copes with N endpoints (its relays must already) and whether several endpoints between two devices are efficient. Phase 2b, designed with nodules: a dynamic multi-endpoint host in `service_utils_rs` (endpoints, not individuals; raw and XRPC protocols on one endpoint); rename `ServingNode` to a per-individual name; big_node owns endpoints, dialling and the dispatch router for the local API | M–L | 132 phase 2a | Review #341 |
| C36 | **Write path per document** (DEFERRED, operator 2026-12-01) (lane 129): about 7 write transactions per document (executor 2.75, content key 1.15, `save_batch` 1, registration 1, group-part worker 0.6). The fix is group commit per subsystem (one transaction for many documents' work), not merging actors | M | | Census section 6 |
| C37 | **Slice the keyhive ingest** (DEFERRED, operator 2026-12-01) into transactions of about 250 events, in our driver (`keyhive_driver/hive/ops.rs`); no fork change. Needs a law that a failed slice leaves keyhive's memory consistent | S–M | operator | Census question 6 (4.9–5.3 s hold) |
| C38 | **No signature re-verification on load from our own store** (operator approved, 2026-12-01): ops were verified at ingest | S–M | | CPU of a serve |
| C39 | **An LRU or event-set cache in front of keyhive** (deferred, operator 2026-12-01) | — | later | |
| C40 | **A public multi-document write on the facade** (shape from nodules, provisional, 2026-12-01): closures over N live documents (N usually 2–3, at most about 50), locked in a consistent order, all or nothing, with `Changes` kept for external authors. **Plus an optional founding in the same plan.** Create plus grant-at-birth is already one founding (`NewDoc.parents`); the work is sharing one SQLite transaction between the founding's locked keyhive run and the coordinator commit, keyhive lock first. Membership changes on EXISTING principals in the same plan are out (L: post-change epochs, rotation). The cabinet's create/roster/grant crash ledger goes away One acting individual per document comes free: a `DocId` is a view per (individual, tree). Agreed with nodules 2026-12-01 | M | | Cabinet port |
| C41 | **Facade revision from nodules' critique** (2026-12-01; positions sent to nodules, operator to confirm): (1) one `get_doc` returns a handle even for an absent document; the handle is the hold and answers `availability`/`ready`; interest comes from `OpenOptions`; the `Interest` object stays for groups and parts. **Operator, 2026-12-01: keep separate `interest(by, Subject::Document)` and `availability` seams alongside the handle; the handle is the default path, but some cases want them apart.** (2) drop `with_document`; verbs `edit` / `read` / `read_at`. (3) `DocLookup`/`into_ready`/`NotFound` go. (4) `Known::Subject` becomes `Known::Delegated` (the cabinet will not record kinds; this is all it needs). (5) `members_of` returns a map keyed by resource. (6) `automerge_heads` everywhere public; frontier stays internal. (7) `declare` stays separate from interest (durable index vs runtime fetch) but is renamed for what it does (`index_group`?). (8) networking attached to the hive (`hive.attach(individual)` returns a per-individual server, honestly named; see C35). (9) `Embedder` documents what production must decide vs the defaults | M–L | 134, 135 | First real user |
| C42 | **A lint against `..` when destructuring a struct that owns senders or handles** (lane 133): `BigHive::shutdown`'s `..` dropped the group-part wake channel early, a race visible only on real threads. Also: no model covers shutdown or drop order (the sims are single-threaded) | S | | Lane 133 testing gap |
| C43 | **Ephemeral laws** (lane 133): fan-out only to the directly connected plus relaying via a subscribed hive, no echo, sealed payloads, subscription lifecycle, the policy tracking standing. E2e tests only today | S–M | | Testing gap |
| C44 | **Replay and sync XRPC bodies as objects** (zero back-compat): tuple pairs (`updateSession`, `pageSession`) become structs; bare map or array answers (`partSummaries`, `changedBuckets`, `leafBuckets`) become objects; then register the six methods in `method_lexicon`. For lane 132, after its rebase, then C30 | S | | Lane 132 finding |
| C45 | **Can two processes share one hive database?** (DEFERRED, operator 2026-12-01: unsure) (audit #1): commits wake readers only in-process (`watch`); `PRAGMA data_version` is unused; keyhive eviction can't see foreign moves. Either support it (poll `data_version`, re-hydrate) or enforce one process with a lock and say so | S (enforce) / L (support) | operator | Audit |
| C46 | **Conflict-identity tests for the 11 `INSERT OR IGNORE` sites** (mostly `keyhive_sqlite/session.rs`): an ignored conflict must carry identical content, or fail | S | | Audit #6 |
| C47 | **`EXPLAIN QUERY PLAN` assertions for the declared and group-part store and the feed cursor** (`declared_*`, `declare_principal`, `feed_cursor`, ...), which run per chunk on the worker's hot path | S | | Audit #8 |
| C48 | **Log scrub**: peer ids, doc ids and object keys in warn/info/debug (`facade/net.rs:726`, `hive.rs:185`, `durable_outbox/machine.rs:438`, ...). Also the relay-observer unlinkability law | S | | Audit #7 |
| C49 | **Browser: multi-tab reaching the leader worker, and at-rest secrets** (seed and KEK in unencrypted OPFS) | M | operator + nodules | Audit #5 |
| C50 | **Storage garbage collection** (prod-readiness 2026-11-28): trees no local principal can read, and withheld changes that can never be admitted; relays grow without bound | M–L | | Audit #3 |
| C51 | **Browser hosting: Web Locks leader election** (prod-readiness browser story, 2026-11-19): the leader tab's dedicated worker runs the node and holds OPFS; other tabs reach it over BroadcastChannel or MessagePort. Not built: `big_hive_web` is one tab and one worker | M | nodules (embedder) | Audit, browser |
| C52 | **(NODULES OWNS the implementation: a new feature, operator 2026-12-01; ours stops at the ADR draft) Secrets: hardware-bound KEK, short cleartext lifetimes, signer seam** (operator question 2026-12-01; HELD until the rebase on main, since nodules has related PRs landing; to be an ADR. Crates: `zeroize` and `secrecy` everywhere (wasm-friendly), RustCrypto `aes-kw` or `chacha20poly1305` for wrapping, `keyring-core` stores, platform crates for hardware wrapping behind the KEK trait, guarded memory (`secrets`, `memsec`) native-only behind a trait). Generic part goes in `secrets_rs` (rename to `secrets_utils_rs`?): a KEK provider over OS keyring, Secure Enclave/StrongBox/TPM wrapping keys and a browser backend (non-extractable WebCrypto key, WebAuthn PRF), envelope helpers, secret memory types, process hardening, an Ed25519 signer seam. big_hive part: the serving node holds a signer handle, not a cleartext key; learned content keys are evicted; the C23 context key is unwrapped only for device additions. No fork change: subduction `Signer<F>` and keyhive `AsyncSigner<F>` are already async seams. Keyhive decryption secrets stay in memory, mitigated by the 300 s idle close. An ADR draft is proposed | M–L | operator + nodules | Prod readiness |
| C53 | **The browser e2e runs in lanes' checks**: it was red unnoticed (the web fixture asserted a stamped row). Any lane touching big_hive, the forks or the wire runs `big_hive_web`'s and `big_automata_web`'s Playwright suites | S | | Testing gap |
| C54 | **Boot an individual's subduction node on demand**: the handshake names its target in the first message (`Signed<Challenge>{audience: Known(PeerId)}`), before the responder answers, so read it, boot that node and signer, and replay the frame into it (a wrapper on our side; no fork change). Endpoints stay up cheaply; nodes and signers stop after idle, like the keyhive instance (300 s). Shortens key residency (C52) | M | C35 design | Operator 2026-12-01 |
| C55 | **Measure an individual's boot and teardown**: keyhive instance open/close, serving node boot/stop (heap, CPU, wall, leases), with lane 130's census harness; then set `Config::idle` (300 s is too long, operator 2026-12-01) and the C54 node idle from the numbers | S | | Secrets residency |
| C56 | **Metadata-safe sponsorship (ADR 005 redesign)** (operator, 2026-12-01): sponsorship, the account document and the recovery principal per relay can link contexts, if not at our home relay then through the rest of the Keyline graph (who sponsors what, which account documents name which groups). Redesign so sponsored content, the keyring included (an ordinary document shared with the recovery principal), is indistinguishable and unlinkable | L | operator | Prod readiness, ADR 072 |
| C57 | **A handler-fault hook in the sim** (lane 135): sim_rs faults (cut, disconnect, latency, duplication) end or stall sessions but never fail a keyhive round, so the round retry has no real-stack test, only Hub and driver pins. Add frame corruption or a handler fault to the sim link | S–M | | Testing gap |
| C58 | **Protocol DX as a standard** (operator via nodules, 2026-12-01): declarations become a primitive cartridge authors use, not IR; no string NSIDs in `service_method!` when the request types carry them; review the API the way TC39 or the IETF would (fewer methods, nothing bespoke, no layer intermixing), good enough for AT Protocol app views. Includes cut B (design on `docs/service-macro-rework` @ af358217) | L | | Lane split: ours |
| C59 | **Readable public-api.txt**: drop the generated marker (GitHub hides those files from review); render symbols as readable markdown, doc comments where they don't swamp it | S–M | | Ours |
| C60 | **Document the big crates and remove the trash** | M | | Ours |
| C61 | **Weigh a zero-serialisation layer** between in-process direct calls and cross-process XRPC (for daemon clients moving thousands of rows) before cut A deletes irpc. Deferred | M | later | Ours |
| C62 | **A benchmark framework with CI gates** (deterministic counts, `x/bench.ts`, `.agents/skills/benchmarking`); we build it first, nodules uses it | M–L | | Ours |
| C63 | **(NODULES, alongside ADR 072) Rename `secrets_rs` to `secret_utils_rs`** (operator via nodules, 2026-12-01; same spirit as `sqlite_rs` → `sqlite_utils_rs`) | S | | Ours |
| C64 | **Measure what one more iroh endpoint costs** (operator via nodules, 2026-12-01): socket, home-relay connection, discovery publish, memory, at N = 1, 10, 100, 1000, to find the knee. The operator's take: an iroh identity is just a public key in a handshake, so many endpoints is likely fine; the real cost is relay-side address tracking and per-endpoint discovery. If too costly: shard a few keys across contexts, or rely on relay-mediated communication (most individuals needn't be directly contactable). Those are optimizations, not the default | S–M | | Feeds C35 |
| C65 | **Restore a strict founding crash test** (lane 134 weakened it): `a_founding_with_content_that_dies_at_any_write…` compared the whole database, failed because the hive writes in the background, and now only checks what the restarted hive lists, so leftover rows without a document go uncaught. Compare exactly the rows a founding owns (its hive_document, sedimentree, keyhive and Keyline rows for that document) instead | S | | Test strength |
| C66 | **Real-keyhive test of an epoch moving under a founding plan** (lane 134): the race between encryption and the locked run can't be hit on demand; only the executor check is pinned. Needs a cipher hook at the facade, or the sim | S–M | | Testing gap |
| C67 | **Plans over the cabinet's transaction** (operator, 2026-12-01): big_hive's tables live in the SAME SQLite database as big_cabinet's, so a plan can join the cabinet's writes. Also consider hive modifications in a plan (the `PlanOp` slot), and accepting an external transaction supplied by the caller | M | C40, nodules | Operator |
| C14 | Renames: `automerge_heads` (89b), then `sqlite_rs` | S each | last | |
| — | Heavy-stress `DuplicateSeqNumber` panic (parked under "features before greening"; due now) | M | | Stress |
| — | Fork hardening: make `Handler::is_ordered` required (`Hooked` dropped it silently) | S | | |
| — | Check whether keyhive and subduction rounds run over both connections of a pair (duplicate traffic) | S | 128b | |
| — | **Hand-off to the nodules lane:** big_node's dial-once logic (`src/big_node/peers.rs:~200`) can move onto `ServingNode::connections`/`replace`/`close_connection` (128b). The swarm log isn't on alpha, so tell them when they are reachable | S | nodules | Operator, 2026-11-30 |
| — | Declare chunk size `b`: 1000 (≤300 ms holds at k=10) or 250 (~100 ms, 1.6× slower); operator's call | — | operator | Census section 4 |

## Order (lead, 2026-11-30)
Running: 125b, 127b, 128b, 129, 130. Next free slots, in order:
1. First rebase onto main.
2. C28 inventory.
3. C29.
4. C30.
5. C31.

Then C25, the small items, and the stress panic. Delivery: `docs/scratch/automata-pr-plan.md`.

## D. Not ours, or not today

| # | Item | Owner |
|---|---|---|
| D1 | Fail-closed watermark on documents a revocation doesn't name; attestation proposal | Operator, with the keyhive authors ("Revocation watermarks for uncovered documents") |
| D2 | Removing `future_form` entirely, beyond C9 | Upstream keyhive and subduction |
| D3 | Silcrow wiring in townframe | Delayed by the operator; upstream PRs zifeo/silcrow#3 and #4 are open |
| D4 | Deletes, per-tree tallies, causal-stability stamps, the tombstone poll | Recorded in known-problems; deferred |

