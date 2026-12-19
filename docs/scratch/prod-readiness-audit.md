# Production-readiness audit below the cabinet (2026-12-01)

Status: audit findings (lane 136, read-only), not decisions; open items are carried into big-hive-remaining-work.md.
Owner: the automata lane (lead).
Updated: 2026-12-01
Scope: every item of prod-readiness-ledger.md that applies below big_cabinet, checked against the stack top 68c24a3f.


Read-only audit of `docs/scratch/prod-readiness-ledger.md` against the stack top `68c24a3f7` (worktree `~/scratch/wt-prod-audit`).
Scope: big_hive, big_automata*, keyhive_sqlite, keyline_sqlite, sqlite_rs, service_*_rs, big_hive_iroh/web, sim_rs, the keyhive and subduction pins.
Nothing was built or run. Every status comes from reading code, docs and `git log`. "Unverified" means I could not settle it by reading.

Paths are relative to `src/` unless they start with `docs/`. C-numbers refer to `docs/scratch/big-hive-remaining-work.md`.

Status words: done, partly, open, superseded, unverified, not ours.
Sizes: S under 2 h, M half a day, L a day or more.

Note on the workspace: below the cabinet runs on newer forks (keyhive `3de53ee2`, subduction `420680b7`, set in `big_hive/Cargo.toml:40-49` and the root `[patch.crates-io]`). The root workspace pins (keyhive `a84137d1`, subduction `5f418129`, `Cargo.toml:298-309`) stay on the old revs for big_repo only.

---

## 1. SQLite multi-process blockers (ledger lines 336-363)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| 1. Process-local wakeups (readers wait on a same-process `Notify`) | partly | In-process wake is a `tokio::sync::watch` fed from the commit: `big_hive/sedimentree.rs:178-203`, `big_hive/sedimentree/write.rs:824-840` (`committed`), `big_automata_sqlite/okv.rs:55-61`. `RevWatch` is explicitly runtime-free (`big_automata/rev.rs:118-135`). A foreign commit is seen only if some caller re-reads `latest_rev` "on a timer of the embedder's choosing" (`big_hive/sedimentree/rev.rs:8-10`). Nothing in the tree schedules that timer. Tested by `big_hive/sedimentree/suite/rev.rs:206` and `suite/differential.rs:123`, which read after a foreign commit with no watch having moved. | M. Needs: operator decision on whether any below-cabinet crate supports two processes on one DB at all. Day_cli's answer (#100, `aa0fcdccf`) is one holder serves, others connect, so the need may be moot. |
| Candidate fix: poll `PRAGMA data_version` | open (not adopted) | `grep data_version` in src finds only a doc comment (`big_automata/driver/backend_laws.rs:64`). `docs/scratch/big-hive-design.md:49` still says "other processes poll `PRAGMA data_version`". The code instead re-reads `latest_rev` (a SQL read, not O(1)), and no `SqliteDb` method exposes `data_version`. | S to add a `data_version` read to `sqlite_rs` and a poller in the embedder crates; M with the cross-process test. |
| 2. Manual `notify_changed()` after `apply_in_context` (correctness by convention) | partly | The cache is safe without it: `write.rs:824` "a store that is never told still answers correctly", validated against `rev` (`big_hive/sedimentree/tree.rs:26`). The wake is still a manual call, `Executor::committed` -> `trees.committed(batch)` (`big_hive/executor.rs:698`). A missed call delays a stream until the next read. | S. A law that every `Verdict::Committed` path calls it is the only gap. |
| 3. In-memory state must match disk: keyhive/CGKA, subduction tree cache, `tree_cache`, `admitted_head` | partly | Keyhive state is hydrated from rows on demand, evicted when a document's version row moves, and a stale preparation is refused at commit (`big_hive/keyhive_boundary.rs:122-129`, `keyhive_driver.rs:30-45`, `keyhive_boundary/spec/README.md:327`). `StaleWrite` is handled by re-prepare (`keyhive_driver/hive.rs:849`, ADR note `de418e2c4`). The sedimentree cache is rev-validated (`tree.rs:26`). The machinery is there, but no in-tree component detects a foreign move and sends `Evict`. The README says "In one hive only another process writing the same database moves the hub". | M. Same operator question as row 1. |
| `admitted_head` kept in memory | superseded | big_repo-only concept; big_hive has `rev`-stamped trees and `hive_document` rows. | none |
| 4. Single-writer-by-actor assumptions and the per-checkout lock file | partly | Writes take `BEGIN IMMEDIATE` (`sqlite_rs/native.rs:793`), `busy_timeout=5000` (`native.rs:460`). Sibling keyhive instances share a process-local insert lock (`keyhive_driver.rs:30`). The `StaleWrite` restart is process-wide (`hive.rs:22`). The checkout lock is a day_cli concern (#100). | Not ours (lock file); the rest is the row 1 decision. |
| Heavy-stress `DuplicateSeqNumber` panic | open | Parked in `big-hive-remaining-work.md` ("—" row), not in the C list. | M. Needs: operator to lift "features before greening". |
| big_blobs / big_cabinet wakeup sites | not ours | | |

## 2. Runtime shape: single-threaded, DST (ledger 378-410)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| runtime must work single-threaded (browser, wasmCloud) | done | Machines are sans-IO and the embedder spawns the loops (`big_hive/hub/driver.rs:222`, `document/driver.rs:9`, `keyhive_driver.rs:587`, `big_automata/driver/run.rs:173`). e2e loops run on `new_current_thread` + `spawn_local` (`big_hive/e2e.rs:23,135,1106`). A real hive runs in a browser worker (`big_hive_web/worker.rs`, `407884824`). All below-cabinet crates declare `wasm32-unknown-unknown` builds in `guardrails.toml`. | |
| sans-IO machines (samod-style) | done | ADR 062/064; `big_automata/driver.rs`, `big_hive/{document,hub,coordinator,keyhive_boundary}.rs`. | |
| `tokio::spawn`/`tokio::time` banned in shared code | done | grep outside tests/cfg finds none below the cabinet; only `big_automata/kit/calls.rs:309` under `#[cfg(test)]`. | |
| DST harness | done | `sim_rs` (clock, link, net, seed, trace, world); `4c7fc02dc`, `d60e0096f`. 100 seeds x 2 runs give identical traces (104, per the lead's ledger). Replay of seeds 2 and 4 with no shutdown workaround (`47c64ed2b`). Stress generator over 3-6 hives in the sim (`adcc7d60`), mid-burst kill (`7ed247091`). | |
| DST beyond step 1 | open | C13b. | L |
| Quint models for every machine | partly | Five `.qnt` specs: `big_automata/replay/spec/{session,server}.qnt`, `big_automata/kit/walk/spec/walk.qnt`, `big_hive/keyhive_boundary/spec/boundary.qnt`, `big_hive/document/spec/document.qnt`. None for the coordinator, hub, executor, outbox or part store machines. | M each. Needs: operator to say which machines warrant one. |
| Shutdown and drop order untested in the sim | open | C42, C43 (lane 133). | |
| Quint/TLC verification of `Walk` | done | `walk.qnt`; lead's ledger says TLC in 114. | |

## 3. W5 Performance and W6 Security

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| W5 "no benchmarks anywhere" | superseded | `big_automata/benches/{instr,wall}.rs`, `keyline_sqlite/benches/instr.rs`, `big_automata_sqlite/suite/bench.rs`, `big_hive/e2e/costs.rs`, `.github/workflows/bench.yml`, `x/bench.ts`, skill `.agents/skills/benchmarking`. | |
| W5 cost attribution below the cabinet | done | `docs/scratch/big-hive-cost-census.md` (`d8fd22ddc`, re-measured in `96f887fa5`). | |
| W5 follow-ups from the census | open | C26 (part-sync read chatter), C27 (heap), C25, C36, C37, C38, C39, C33. | referenced, not repeated |
| W6 review of authorization paths | partly | Fixed or enforced: readers and relays can write (P1, resolved); `retain` watermark enforced with documented residual holes (P2, `docs/scratch/big-hive-known-problems.md:24-40`, ADR 070); pluggable access policy (110); the audit is a Document machine command (`6a2ce6db7`); serving gates (P9a still has no e2e observable, known-problems line 91). No written review or threat model of big_hive as a whole exists. | M. Needs: operator to scope a review. D1 (fail-closed watermark) is owned by the operator and keyhive authors. |
| Keyhive fork gaps G1, G3, G4, A Read to Edit upgrade issuing no CGKA op | open | known-problems P3. | upstream |

## 4. big_repo cost items H1-H18, S1-S2 mapped to big_hive

| Old item | Status | big_hive equivalent / evidence | Size / needs |
|---|---|---|---|
| H1 admission reader polls with no wakeup | superseded | `RevWatch` fed from the commit; `LongPoll` machine with an interest index (`big_automata/long_poll.rs`, `c5f1eea01`). Cross-process wake: section 1. | |
| H2 full `doc.save()` per commit | superseded | A commit is one incremental ciphertext entry in the sedimentree, covered history pruned in the write tx (`big-hive-design.md:41`). The only whole save is the explicit export `big_hive/facade.rs:1781`. | |
| H3 one tx per change | partly | A multi-document plan commits in one transaction (`big_hive/e2e/plans.rs:25`). Still about 7 write tx per synced document: C36 (deferred). C40 for the public multi-doc write. | |
| H4 `load_doc_snapshot` rewalks and redecrypts all history | partly | Cold hydration serves what it can read (`d152a6ad0`, `1bfa1fd62`); census section 2 notes a write's cost still rises with history ("where, was not isolated", census question 3). Founding with a large history is quadratic and holds the exclusive lock (`big-hive-known-problems.md:176-183`). | M. Needs: operator to decide whether a large-history import must be fast. |
| H5 fresh `NativeCiphertextStore` per call | unverified | big_hive uses keyhive's `MemoryCiphertextStore` in the facade (`big_hive/facade.rs:462-469`). I did not trace whether the decrypt path loads per ancestor. | S to check |
| H6 quadratic `ReconcileReaders` over every doc | partly | Readers/groups are per declared part with the walker kit (111, 114, 115). Revocation still re-judges every declared part's documents (census question 1 = C25). | C25 |
| H7 per-doc frontier task replaced on every CGKA op | superseded | Frontier is published by the Document machine, with the keyhive epoch in the row (`b115a51b7`, C8). | |
| H8 swallowed send error (`register_bundle_lease`) | partly | The old site is gone. Remaining `.ok()` on sends in big_hive are oneshot replies to a caller that may have dropped (`hub/driver.rs:1314,1401,1814`, `document/driver.rs:1101,1107`) or a broadcast with no listeners (`document/driver.rs:1113`, commented). Unexamined: `facade/net.rs:517` and `:1092` discard a join result (`task.await.ok()`), `ephemeral.rs:586` `try_send` in Drop. | S: justify or unwrap those three. |
| H9 `put_doc` saves the whole doc twice | superseded | No hub `put_doc`; commit identity is content-addressed. | |
| H10 pending fragment work only in memory | unverified | The durable outbox exists (`big_automata/durable_outbox*`), but I did not map fragment requests onto it. | S to check |
| H11 nothing repacks old snapshots | superseded | Storage is the minimized tree; covering fragments prune in the write tx. | |
| H12 CGKA resolver liveness (lowest issuer offline) | open | C16 (counterpart to the lowest-issuer guard, "no commit found"). | S-M |
| H13 `wal_checkpoint(TRUNCATE)` fights Litestream | open, not ours | No checkpoint call exists in any below-cabinet crate (grep empty); the periodic call lived in big_repo maintenance. Relay ops sit in big_node. | |
| H14 `INSERT OR IGNORE` too broad; conflict-identity test missing | open | See section 5. | S |
| H15 keyhive archive loads everything at startup | done | Lazy per-document loading; `Keyhive::open` loads only identity and pending events (`big-hive-design.md:56-60`); `keyhive_sqlite`, `keyline_sqlite`. | |
| H16 relay ops inventory (node.json, health endpoint, stop timeout, Litestream/Helm) | not ours | big_node and ops. | |
| H17 relay status shows no peers while syncing | unverified | Not investigated; big_hive now has `ServingNode::connections` (128b, `72b9bfd18`). | S |
| H18 blob part bookkeeping behind a big_sync interface | not ours | | |
| S1 big_node stress `docs.recover()` "capability does not permit" | not ours | | |
| S2 member admitted by an owner who doesn't hold the doc can't decrypt | superseded | C11 (granted-before-tree, `8f972dbc`), the Edit refusal, ADR 065. | |

## 5. Conflict-identity invariant for remaining `INSERT OR IGNORE`

I count 11 code sites below the cabinet (the lead's number is 12; I could not find a twelfth beyond two SQL comments in `keyhive_sqlite/sqlite/migrations/001_init.sql:52,71`).

| Site | Key identity | Test? |
|---|---|---|
| `keyhive_sqlite/session.rs:551` `kh_key_pair` | public key; `sealed` bytes could differ | none |
| `keyhive_sqlite/session.rs:571` `kh_prekey_op` | (individual, digest) | none |
| `keyhive_sqlite/session.rs:591` `kh_cgka_op` | (doc, digest) | none |
| `keyhive_sqlite/session.rs:603` `kh_cgka_op_pred` | (doc, digest, predecessor) | none |
| `keyhive_sqlite/session.rs:680` `kh_pending_event` | (individual, digest) | none |
| `keyhive_sqlite/sqlite/queries/{content_key_put,individual_insert,learned_key_put}.sql` | key | none |
| `big_automata_sqlite/write.rs:315` `big_automata_parts` | part_key | none |
| `big_automata_sqlite/write.rs:465` `big_automata_pending` | (obj, part) | none |
| `big_hive_web/embedder.rs:104` `secret` | name; create-if-absent, read back after (intentional) | covered by the browser spec |

Status: open. The only related assertion is `keyhive_sqlite/suite/transactions.rs:232` (an already-held op does not move the epoch). No test inserts a second row with the same key and different bytes and asserts that the stored row, or an error, is the answer. Also `ON CONFLICT DO NOTHING` in keyline_sqlite (`write.rs:89`, `engine.rs:54`, `stratum2.rs:149`) and okv (`okv_namespace_open.sql`, `okv_register_consumer.sql`) has the same gap.
Size: S. Needs: the operator's call on whether a mismatch is a crash (invariant) or a refusal (for peer-supplied ops, where digest == hash of the bytes makes it moot).

## 6. Hash scheme review (ledger 864-878)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| The review itself (one canonicalization, multihash, domain tags everywhere) | open | No document exists. | S-M to write; operator to rule on JCS and multihash. |
| `PayloadDigest` | done | blake3 over JCS with tag `big-sync-payload-digest-v3\0` (`big_automata/part_store.rs:160-175`); refuses payloads JCS cannot represent. | |
| Checkpoint id | done | blake3 with tag `townframe/hive/checkpoint/id/v1` (`big_hive/cipher.rs:341`). | |
| Fingerprints | done | Seeded SipHash-2-4 (`big_automata/fingerprint.rs`). The `std::hash::Hash`-driven `Fingerprint::new` is `cfg(test | test-support)` only (`:165-180`). | |
| Untagged blake3 uses | open | Actor tag (`big_hive/hub.rs:357,1204`), bucket from key (`big_automata/ids.rs:268`), replay session chain (`big_automata/replay/client.rs:420`). All local derivations or public maps; none are domain-separated. | S |
| keyhive/subduction/sedimentree content addressing | unverified | Not read; upstream-defined. | |
| Mixed digest encodings (raw 32 bytes below, multihash in `utils_rs::hash`) | open | Raw 32-byte everywhere I read below the cabinet. | folded into the review |

`std::hash`-derived values or `HashMap` order crossing a process or peer:
- No `DefaultHasher`/`RandomState`-derived value is persisted or sent. The only use of `DefaultHasher` is `Map`/`Set` in `big_automata/lib.rs:7-20` with zero keys, so iteration order is stable per Rust version and insertion history, and is not stable across Rust versions.
- `Map` crosses the wire in two responses, `PartSummariesResponse` and `LeafBucketsResponse` (`big_automata/sync/rpc/summary.rs:12,17`, `rpc/bucket.rs:56`) and in the `PartSummary` struct. These are JSON objects keyed by id, so the receiver gets an unordered map; no digest is computed over their bytes (digests use JCS). Verdict: harmless, but their byte order varies with the Rust version.
- Ordered, deterministic: `part_store.rs:260-261,315` and `durable_outbox.rs:173` use `BTree*`.
- Not checked: big_hive's facade/hub wire types (I found no `HashMap` in a `Serialize` struct outside `big_automata`), and the forks.

## 7. Metadata privacy audit (ledger 880-909)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Threat model + inventory + ranked changes (the deliverable) | partly | `docs/scratch/big-hive-identity-privacy.md` (threat model, decisions); `big-hive-known-problems.md` P10 and "Privacy trade-offs we accept" (lines 96-108). No per-party "what can each link" inventory. | M |
| One node key for iroh endpoint, keyhive individual and signer | partly | Multi-individual landed (P9 fixed): one serving node and one endpoint per individual (`big_hive_iroh/lib.rs:3-9`, `big_hive/Cargo.toml`). The endpoint key is still the individual's key; a per-context individual and device keys are C23 (design, not built). | L (C23). Operator-owned design. |
| Several iroh endpoint keys per process, relay-registration cost | open | Embedder owns the endpoints (`big_hive_iroh/lib.rs:3-9`); C35 (serving shape, to investigate). | M |
| Principal proven per request/session, not by connection key | partly | The part-store service answers "as the identity of the iroh endpoint that made it" (`big_hive_iroh/lib.rs:23-26`). The handshake-signed identity vs router is C35. | |
| Relay-observer unlinkability law (no cross-drawer identity, prekey reuse) | open | Listed as a wanted law in `big-hive-identity-privacy.md`. No such test found (`grep -il unlink` in big_hive: nothing). | M |
| `PartSummary.latest_cursor` leak | done | Ledger line 905 (earlier). | |
| iroh discovery (DNS, pkarr) | unverified | big_hive_iroh does not configure discovery; the embedder's endpoint builder decides (big_node). | S |
| Logs and telemetry | open | See section 7a. | S |
| Browser nodes relay-only, relay sees everything | open | known trade-off, no mitigation. | |
| Relay learns membership timing, CGKA shape | accepted | known-problems lines 100-108; later layer ADR 067 s5. | |

### 7a. What the logs leak (below the cabinet, non-test code, 64 tracing sites)

- `big_hive/facade/net.rs:726,730,741` warn with `%peer` (peer id).
- `big_hive/keyhive_driver/hive.rs:185` is an info (not INSTR) log naming `?doc`, and content-ref prefixes and origin-known flags of items still closed.
- `big_automata/durable_outbox/machine.rs:438` warn with `%obj, %provider` (object key and peer).
- `big_automata/sync/bucket.rs:255,263` debug/warn with `{buck_id:?}` (bucket id, derived from an object key hash).
- `big_hive/keyhive_driver.rs:1634,1711,1723` debug with `doc`; `big_hive/facade/net.rs:2043,2051` debug with the ephemeral `topic`.
- The 54 `INSTR` sites (`big_hive/keyhive_driver/hive/ops.rs`, `hive.rs`) log counts, kinds and durations only, no identifiers.
- Errors logged with `?error` (e.g. `ops.rs:511`, `hive.rs:917`) can embed whatever the error's Debug prints; not enumerated.
- The keyhive and subduction forks' own logs: unverified.
- Part keys, object keys and doc ids are never logged at info/warn by big_automata's sync/replay paths; only the sites above.
Size: S to scrub or hash the identifiers at warn and above. Needs: operator ruling on whether local operator logs are in the threat model (the ledger lists "Logs and telemetry" as in scope).

## 8. SQL, UUID, brittleness and benchmark audits (ledger 911-947)

### 8a. SQL audit

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Every hot query has an `EXPLAIN QUERY PLAN` assertion | partly | Plan tests exist in `keyhive_sqlite/suite/plans.rs`, `keyline_sqlite/suite/plans.rs`, `big_automata_sqlite/suite/plans.rs` (plus okv and a partial-index test), `big_hive/sedimentree/suite/plans.rs`. All four record every statement the store runs and plan it, so coverage equals what the laws exercise. They are not name-keyed. Gaps below. | S |
| Commas-first formatting | partly | 8 of 159 query/migration files under the four crates contain a line ending in a comma (e.g. `keyline_sqlite/sqlite/queries/reach_seed.sql`); I did not check whether they are DDL or comments. Inline SQL in `keyhive_sqlite/session.rs` is commas-first. | S |
| Migrations reviewable | partly | big_hive 5, keyline_sqlite 3, keyhive_sqlite 1+ (`002_identity`). Not reviewed. | |
| No N+1 | partly | Census sections 4 and 6 name per-document read chatter: C26, C29. | |

Statements with no plan assertion (static comparison of `big_hive/sqlite/queries/*.sql` call sites against the recorders):
- `big_hive/declared.rs` and `group_parts/work.rs`: `declared_all`, `declared_one`, `declared_state`, `declared_set_state`, `declared_raise_keyline_head`, `declared_keyline_through`, `declared_trees_through`, `declare_principal`, `undeclare_principal`, `delete_declared`. The first two `*_through` reads run per chunk on the group-part worker's hot path (census section 4). The sedimentree recorder never runs this store.
- `big_hive/backend.rs:751,759`: `feed_cursor`, `save_feed_cursor` (access feed).
- `big_hive/facade/directory.rs:172` `documents` and `register_document` (`keyhive_driver/hive/ops.rs`).
- `changes_window` and `changes_beyond` (`big_hive/sedimentree/rev.rs`): the recorder calls `latest_rev` (`plans.rs:269`), but I did not find a read that pages the window. Unverified.
- In `keyhive_sqlite`, `keyline_sqlite` and `big_automata_sqlite`, nothing is missing by construction, but I cannot tell from reading which statements the recorders reach (for example `dek_rewrap` is reached at `keyhive_sqlite/suite/plans.rs:226`). Unverified per statement.
Needs from operator: nothing. A recorder over the declared store plus the feed and directory reads closes it, S.

### 8b. UUID audit

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| WebSocket mask from v7 | done | `09f680392`. | |
| Replay `SessionId` client-chosen `Uuid::new_v4` | done | `ReplayClient::new(session_id)` takes the driver's entropy; reset chains by blake3 (`big_automata/replay/client.rs:412-423`, `driver/run.rs:452`). | |
| Part generation ids | done | Random bytes through an injected rng (`big_automata/part_store.rs:332`). | |
| v7 request ids and cancellation tokens cross the wire (F5, low) | open | `service_core_rs/context.rs:107,134` (`request_id`), `cancellation.rs:114,250,408` (epoch, token), span id from the v7 low bits (`context.rs:67`). | S. Needs: operator ruling (low severity). |
| Re-audit after big_automata/big_sync are done | open | Deferred 2026-11-25; `docs/scratch/uuid-audit.md` unchanged since the first pass. | S |
| F2 (`Uuid7` actor/doc/grant ids), F4 (`command_id`) | not ours | big_cabinet. | |

### 8c. Brittleness

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Review itself | open | No write-up. | M |
| Timing-dependent tests | partly | Stress canaries run one at a time (`92b585e75`); big_hive's own tests are on the simulated clock. Real-time sleeps remain in `big_hive/e2e.rs:408,1195`, `facade.rs:1052` (a 2 ms poll in non-test code, `n0_future::time::sleep`). | S |
| Swallowed error paths | partly | Section 4, H8. | S |
| `wit/deps` environment coupling, shared mothership worktrees | not ours / unverified | | |

### 8d. Benchmarks at every layer

| Layer (ledger list) | Status | Evidence | Size |
|---|---|---|---|
| okv, part store, replay, rev stream, scheduler (allocation scaling n vs 10n, CI-gated) | done | `big_automata/scaling.rs` + `scaling/{okv,part_store,replay,rev,scheduler}.rs`; instr and wall benches. | |
| Bucket walk | partly | Part-sync benches in `big_automata/bench.rs` count wire bytes, rounds and allocations; no dirty vs clean scaling check named. Unverified. | S |
| SQLite part store and okv | partly | `big_automata_sqlite/suite/bench.rs`; the okv paging at 10k/100k rows is unverified. | S |
| Keyline | done | `keyline_sqlite/benches/instr.rs`, `suite/scaling.rs`, `workloads.rs`. | |
| big_hive write and sync paths | partly | Census cases `big_hive/e2e/costs.rs`, not a CI scaling gate; allocations/heap assert only for one individual (`a9e1c8f58`). | M |
| keyhive_sqlite | open | No bench or scaling test. | S |
| sedimentree store | partly | `suite/plans.rs::statements_per_write` pins statements per write; no time/alloc scaling. | S |
| Service stack (JSON of large pages) | open | None in `service_*`. | S |
| Cross-build tracking | done | `x/bench.ts`, `.github/workflows/bench.yml`. | |

## 9. Wire inspection (ledger 949-972)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Per-protocol and per-message byte counters | open | None in big_hive or the iroh crates. | M |
| What the peer sees in clear vs ciphertext | open | No inventory; known-problems "Privacy trade-offs" gives part of it. | M |
| Capture tool | partly | `sim_rs::link` has a byte tap (`sim_rs/link.rs:418-426`), used by `big_hive/e2e/nodes/sim.rs:77,335` for observation. `big_automata/bench.rs:435` reports wire bytes up and down for the part-sync workloads. | M: breakdown by protocol over a normal-use run. Needs nothing. |
| Codec decision (CBOR/postcard per method, by measurement) | open | See section 11. | |

## 10. Browser story (ledger 974-1000)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Send everywhere, `FutureForm` only at the subduction/keyhive boundary | done | `0b98d2901`, C9. | |
| `n0_future` runtime surface; no tokio spawn/time/net in shared code | done | Section 2. | |
| Dedicated worker, leader lock | done | `big_hive_web/worker.rs:88-89,220-238` (Web Lock `big-hive-web`). | |
| Other tabs' workers talk to the leader (BroadcastChannel/MessagePort) | unverified | No `BroadcastChannel` in `big_hive_web/*.rs`; the e2e spec covers one tab and reload. | M. Needs: operator to say if multi-tab is required for ship. |
| OPFS SQLite (sahpool) and `sqlite_rs` wasm backend | done | `160ac640a` (`sqlite_rs/web.rs`), `f415d3d28` (OPFS), pools of N databases. The old "sqlite_rs has no browser backend" gap is closed. | |
| `sqlite_rs` renamed `sqlite_utils_rs` | open | C14. | S |
| Browser full stack: two hives over an iroh relay, ephemeral, reload | done | `95043b997`; `big_hive_web/e2e/hive.spec.ts:34,124`. | |
| wasm-bindgen-test lane for drivers | unverified | | |
| Browser at-rest: seed and KEK in plain OPFS | open | Documented in `big_hive_web/embedder.rs:15` ("not encrypted"). | M (WebCrypto/passkey wrap). Needs: operator threat decision. |

## 11. Service transports and codecs, cuts A and B (ledger 1002-1062, 1086-1102)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Remove `Transport::Irpc`, `IrpcAdapter`, `Admission`, cancellation ledger | open | Still present: `service_utils_rs/{irpc_adapter,admission}.rs`, `TransportContext::Irpc` in `service_core_rs/operation.rs:66`, `service_core_rs/cancellation.rs`. ADR 068 records cut A as pending (`47656a196`). = C15. | S-M |
| Stop held polls starving ordinary calls | done | Separate long-poll admission semaphore (`service_utils_rs/xrpc/router.rs:306,344-361`); tests `xrpc/tests.rs:1789-1794`. | |
| 429 reported as `outcome_unknown: false`; `Retry-After` surfaced | done | `service_client_core_rs/xrpc.rs:70`; `retry_after` in `service_core_rs/operation.rs:77`, `xrpc.rs:128,161`. | |
| Flag `PollDatums`/`WatchCartridges`/`PageSession` `long_poll` | not ours | Those methods are cabinet and cartridge side; the flag exists (`XrpcMethod::long_poll`). | |
| `decode_response` decodes success body straight into `O` | done | `service_client_core_rs/xrpc.rs:277-292`. The error body still goes through a `Value` and a `value.clone()` (`:298-300`), as a deliberate leftover. | S to drop the clone |
| Drop extra `RequestContext` clones, 1-byte WebSocket handshake reads, double event parse | unverified | No clones of `RequestContext` in `service_utils_rs/host.rs`; others not checked. | S |
| `service_core_rs` names nodule headers (six consts) | open | `service_core_rs/xrpc.rs:16` `NODULE_*_HEADER`. Consumers are above the cabinet. | S. Needs: the nodules lane to move them (no wire change). |
| Cut B: `protocol!` block macro | open | Only `declare_service_protocol!` and `service_method!` exist (`service_core_rs/protocol.rs:50`, `big_blobs_core/protocol.rs:67`). | M-L |
| Cut B: wire renames (`blobs.put` to `putBlob`, etc.) | open, not ours | `big_blobs_core/tests.rs:398` still asserts the old NSID. | |
| Same-build binary codec on XRPC | open (deferred by design) | None. Built only if a benchmark shows JSON cost; no service-stack benchmark exists (8d). | |
| `Transport` over iroh-http subscriptions | open | C32. | |
| Rename `big_automata_iroh` | open | C34. | |
| Payload convergence law (memory backend LWW) | done | `big_automata/driver/backend_laws.rs:26,386,495` (law 7). | |
| okv in `big_automata_sqlite`, shares the part store tx | done | `big_automata_sqlite/okv.rs`, lib doc. | |
| Waking every held poll per commit (O(n)) | superseded | `LongPoll` interest index; hub told from staged rows (`c5f1eea01`). | |
| Port `costs.rs` onto `alloc_count` | superseded | big_hive has its own `e2e/costs.rs`; the big_node port is above the cabinet. | |

## 12. Upstream-support work and forks (ledger 429-499, 1180-1193)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| SQL Keyline (`keyline_sqlite`) with upstream conformance and a differential against `MemoryKeyline` | done | `ed1880b5d`; `keyline_sqlite/suite/{conformance,differential,plans,scaling,transactions}.rs`. | |
| `keyhive_sqlite` store | done | differential suite against `MemoryKeyhiveStore` (`keyhive_sqlite/suite/differential.rs:1`). | |
| CGKA prepare/apply in our keyhive fork | done | `prepare_encrypt` and `prepare_contents` in `big_hive/keyhive_driver/hive.rs:862`; the boundary machine's token/apply (`keyhive_boundary.rs`). | |
| Memory-before-disk in subduction_keyhive; persist-then-apply | partly | Reads and writes in big_hive run through the boundary's prepare/apply. The subduction_keyhive ingest path is in the fork. Unverified end to end. | |
| Re-base onto upstream and classify fork commits | partly | Pins moved to keyhive `3de53ee2` and subduction `420680b7`. `docs/scratch/fork-rebase-handoff.md` and `upstream-study-2026-11-26.md` exist; paths in the handoff point at another machine's checkouts and the doc says nothing was pushed. | M. Needs: operator for any outward PR. |
| Open an upstream PR for every still-relevant fix | unverified | The handoff mentions open upstream PRs #241/#236/#238/#239 (keyhive) and #299/#304 (subduction); I cannot see their state. | |
| ARK issue draft (concurrent-epoch gap) | unverified | | |
| Old pins for big_repo (`a84137d1`, `5f418129`) | open | Root `Cargo.toml:298-309`; retire with big_repo. | |
| `Handler::is_ordered` required (fork hardening) | open | lead's list, no C-number. | S |
| keyhive/subduction logs and instrumentation commits separate | unverified | | |
| `future_form` removal | not ours | D2 (upstream). | |
| Silcrow | not ours | D3. | |
| Version skew of upstream `subduction_keyhive` vs keyhive | unverified | | |

## 13. Storage garbage (ledger 1195-1200)

| Item | Status | Evidence | Size / needs |
|---|---|---|---|
| Collection pass for trees no local principal can read, and withheld changes that nothing can admit | open | `docs/scratch/big-hive-known-problems.md` P14 (line 123). The only deletion primitive found is `retire_tree` (`big_hive/sedimentree/write.rs`), for deleted trees. No collector. | L. Needs: operator timing ("after multi-individual support lands", which has landed) and D4 (deletes, tallies). |
| Per-tree byte and commit tallies for relay limits | open | D4, P12. | M |
| Document deletion | open | P11, D4. | |
| Unbounded pages and payload bytes (new) | open | C28, C30. | |

---

## Cross-cutting answers

- How big_hive wakes readers on commits. The commit path calls `SedimentreeStore::committed` (after the keyline/tree cache update), which does `watch::send_replace(rev)` (`big_hive/sedimentree/write.rs:824-840`, `sedimentree.rs:178`). `RevWatch` hands the new rev to every `RevStream` subscriber (`big_automata/rev.rs:118`). The okv store has its own `watch` per namespace (`big_automata_sqlite/okv.rs:55-61,303`). The group-part and scope paths use their own `watch` (`big_hive/scope.rs:138-181`).
- Would another process's commits ever be seen? Only by a poller that re-reads `latest_rev`. The code documents that this is the embedder's job; no embedder in the tree does it (day_cli serves from one holder). `PRAGMA data_version` is not used anywhere.
- Hash order crossing processes: see section 6. No std-hash-derived value crosses; `Map` field order on two responses varies by toolchain but is semantically unordered.

## Ranked open items that matter most for production

1. Cross-process commit visibility decision (rows 1 and 3 of section 1). If two processes may share one database, wakeups and keyhive eviction both fail silently; if not, enforce it with a lock in the hive and say so. Cheap to settle, costly to find in production.
2. Heavy-stress `DuplicateSeqNumber` panic. A real panic with no diagnosis, parked behind "features before greening"; it can be a data-integrity bug and the operator said it is due.
3. Storage garbage and deletes (section 13). Unreadable and withheld bytes accumulate without bound on relays.
4. Unbounded pages and payloads (C28, C30). Every reader is "soft by one revision", so one large revocation or payload can exhaust memory on a relay.
5. Browser multi-tab and at-rest secrets (section 10). A second tab has no verified path to the leader, and the seed and KEK sit in unencrypted OPFS.
6. Conflict-identity tests for the 11 `INSERT OR IGNORE` sites (section 5). Silent first-write-wins on the key and CGKA tables is the kind of defect that turns into a quiet fork; S in size.
7. Metadata: log scrub (S) and the endpoint-key/identity link (C23, C35). The relay-observer unlinkability law is also still unwritten.
8. Missing plan assertions on the group-part declared store and the feed cursor (section 8a). Those queries run per chunk on the worker's hot path; S.
9. CGKA resolver liveness (C16) and the unproven absence of replay naming a frontier object (C17). S each, both are on the correctness path.
10. Service cut A leftovers (C15) and the nodule header consts in `service_core_rs`. Dead code and a layering break; low risk, mechanical.
11. Writer-hold costs (C26, C36, C37, C33). Performance rather than correctness, but they cap relay scale; already owned by the lead.
