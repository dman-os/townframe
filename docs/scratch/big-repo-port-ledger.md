# big_repo port ledger

Status: Living ledger for the file-by-file port of `src/big_repo` into the new `big_repo::runtime`
module (replacing `runtime2`). Companion to `prod-readiness-ledger.md` (Phase 0, W2, W3) and
`big-automata-port-ledger.md` (same table format).
Owner: the automata lane (prod-readiness).
Scope: `src/big_repo` (62,317 lines of Rust in 77 files, as of `abc4f999`), plus the cabinet-side
automerge usage in the last section.
Updated: 2026-11-28 (revived against base `620ef81e`; sections 0, 1 status columns and 8 to 12 are new; sections 2 to 7 are the 2026-11-26 analysis, not re-verified). Read-only mapping: nothing here was built or run. Every claim is a `file:line`
reading of code, or says it is unverified. "Proposed home" columns are proposals for the operator.

Plan being served: `big_repo::runtime` is sans-IO and single-threaded-capable (browser,
wasmCloud), DST-testable, with storage (one SQLite database) as the coordination point. Local
multi-doc writes commit in one SQL transaction; remote writes flow through subduction.

Line-count totals by area: runtime2 20,159; store/sqlite 4,721; keyhive glue (`keyhive*`,
`handler.rs`, `wire.rs`, `rpc.rs`) 4,713; other (lib, changes, interest, ephemeral, backend,
encrypted_blob) 4,768; tests 27,956 (45% of the crate).

All paths below are relative to `src/big_repo/` unless they start with another crate name.
Upstream paths: `../subduction` is the `dman-os` fork checkout at the pinned `5f41812`; `../keyhive`
is the fork at `a84137d`; `automerge` is the registry crate 0.11.0 (`Cargo.lock:1125`).

Summary of the largest findings (details in the sections):

1. The "one SQLite database" is not quite true: keyhive **archives are files** on disk
   (`keyhive_storage.rs:1-8,886-899`), DEKs come from the OS keyring or 0600 files, and the
   keyhive object graph lives in memory (`keyhive.rs:150-157`, `MemoryCiphertextStore`).
2. A local write spans at least 5 SQL transactions per commit, plus a checkpoint pre-step, a
   fragment post-step and an async frontier publish; memory is mutated first at four places.
3. The sedimentree rows and the sedimentree-heads payload already commit in one SQL transaction
   (`store/sqlite/sedimentree.rs:642`). That is the part-store write the new design needs, and it
   exists today.
4. Local commits are not pushed to peers by subduction (`store_commit` has no network,
   `subduction.rs:1346`); propagation rides the part-store revision into big_sync
   (`backend.rs:~100`). Fragments use `add_fragment`, which does push.
5. Correction to the Decisions bullet: remote commit content does **not** skip the doc worker.
   `hub.rs:2309-2358` routes every received session to a (lazily spawned) worker, and on a
   writable node that worker hydrates the document and may write checkpoints
   (`doc_worker.rs:1508`). Only CGKA notifications skip cold workers (`hub.rs:2957`).
6. Keyline touches 5 files for `StaticEvent` bincode (6 decoders), 8 sites for keyhive's bincode
   `Envelope`, the `EncryptedContent` DRISL codec, 4 `Public` sites (2 behavioural), and the
   author-at-arrival gate that lives entirely in `subduction_keyhive` (`policy.rs`, not big_repo).
7. big_repo already materializes keyhive access into SQL (`reconcile_group_part_batch`,
   `store/sqlite/sedimentree.rs:171`). Read-time Keyline authorization would have to invalidate
   that projection by closure, not by event.
8. Hydration is a whole-history decrypt + `load_incremental` per cold load, with the doc worker
   evicted after 3 s idle (`runtime2/types.rs:11`). A `(doc, heads)` datum projection is hard
   mainly because remote writes cannot be projected in the commit transaction, and because the
   automerge heads and the sedimentree heads deliberately differ.
9. The cabinet touches automerge in exactly two places (the docs service and the datum-set index);
   big_blobs and big_nodule never do. Datum values are record-shaped, and no production schema
   declares Text or Counter. A datum write without hydration is **feasible with automerge's public
   API** for map/scalar/delete ops, if the projection stores op IDs (details in the last section).

---

## 0. Status on 2026-11-28 (revival of this ledger)

This ledger was a read-only mapping of 2026-11-26, before big_hive was built. On 2026-11-28 it was
brought up to date **against the code as it is now** (base `620ef81e`, tip of
`stack/automata-78-hive-ephemeral`; branches read with `git show` are cited as `<n>:path:line`, `65` =
`stack/automata-65-hive-stress`, `77` = `stack/automata-77-hive-iroh`). Read-only: nothing was built
or run. Sections 2 to 7 below are the 2026-11-26 analysis and were **not** re-verified; their
file:line citations are into `src/big_repo`, which is unchanged. What is new:

- section 1: a status column on every file row (the "remaining files");
- section 8: the public facade, one row per public item, both sides cited, with live users;
- section 9: the sync pipeline's semantics, old against new;
- section 10: the tests, per old file, with how each `sync_doc_with_peer` call was replaced;
- section 11: the stress, scenario by scenario, with every difference flagged;
- section 12: the IO systems of `runtime2` (the operator's "section 6"), judged equal/better/worse/missing.

Facts that corrected what the request assumed: `big_hive_iroh` is **not in the tree**, it is one commit
on branch 77 (`2fc19879`); `nothing but big_hive_web` consumes big_hive; `test2-port-catalog.md` CN3
cites `runtime.md` section 13 for "manual per-peer sync removed" and **section 13 does not say that**
(section 10.3); no dated operator utterance on test seams exists in the repo, only ADR064/ADR069
accepted by the operator on 2026-11-28 (section 8.8); the old tests that call `sync_doc_with_peer`
are 12 test files and 2 harness files, not 13 (section 10).

### Revisions at `7dcce3ed` (2026-11-28, docs lane `stack/automata-100-adr-refresh`)

The facade lane's review found rows that the code had overtaken. Corrected in place, each marked
"Corrected 2026-11-28" at the row:

- **Now built, previously `dropped` or `missing`:** F4c (the frontier scope: `heads_scope`, `set_heads_scope`; the other two scopes stay dropped), F28, F42, F43 and F55 (`sync_keyhive_with_peer`, `sync_doc_with_peer`, `SyncDocReceipt`; lane 85, `5737fd88`; the rows carried a "closed" note in the first cell but the cells still said `none` and `dropped`), F52 and F54 (a `Connection` from `connect`/`accept`, `close_connection`, a replacing reconnect; `99611241`), F53 (`replaced-by`: the sync calls fail fast with `Disconnected`/`NotConnected`).
- **Changed shape:** F6 (`local_peer_id` is gone: a hive has individuals, a serving node has `individual()`), F29 and F35 (`by` is the first argument of the facade calls; F38-F40 take none, stated), F34 (the keyhive driver supports idempotent reserved-key founding and the facade blocks it with two asserts and its own key generation).
- **Section 12, IO:** C11 (causal decrypt, `f991efa9`, `70093d0f`, `21198fae`), C12 (replaced by the batch and the learned-key table), C3 and C34 (the concurrent-epoch checkpoint, `dab760f8`, `214c289c`), C23-C25 (connections), and F21's "Not yet built" note.
- **`hidden_parts` (F4b):** not dead in the old big_repo; it is passed into the host store and used there, and every production caller passes an empty set.

The counts, the `missing` list and the "worse or missing" paragraphs below were **not recomputed**; where they
name F28, F42, F43, F52-F54, F4c, F6, C3, C11, C12, C23-C25 or C34 they predate this correction. The 82 branch
(`stack/automata-82-port-ledger`, `9873c3fd`) holds the older ledger (it is based on `620ef81e`); this version
is the one that carries lane 85 and the parity lane.

### Counts

Facade (section 8, 85 rows; rows with a split status are counted at their first status): `ported` 0,
`ported-changed` 26, `replaced-by` 15, `dropped` 18, `dropped-unapproved` 5, `missing` 21.
IO (section 12, 34 rows; first judgement of each row, mixed rows say so): better 13, equal 13,
worse 3, missing 4, mixed 1.
Tests (section 10.1, 19 rows): see the lists below; per-file verdicts are in the table.

### `missing` rows with live users (non-daybook production code first)

Each is a gap a migration of the user to big_hive would hit. IDs are rows of section 8.
big_cabinet: id reservation F30-F34 (`doc/create.rs:57`, `doc/commands.rs:12`, `doc/pipeline.rs:375,525`),
`get_group_by_id` F14 and `keyhive_agent_for_peer` F18 (`drawer/principal.rs:19,28`),
`get_doc_for_projection` F37 (`index/datum_set.rs:945`), `sync_demand` F44
(`doc/availability.rs:75`), `interest` F46 (`doc/observe.rs:95`), frontier revision store F70
(`index/datum_set.rs:18`). big_node: `drive_sync_demand` F45 (`peers.rs:425`), connection end
signal/handle F52, F53, F54 (`peers.rs:540-568,723`), `keyhive()` handle F7 (`peers/policy.rs:122`,
`peers.rs:839`), access delta stream F71 (`peers/access.rs:5`). big_blobs: `interest` F46
(`admission/runtime/observe.rs:61,89`), `keyhive()` F7 (`permissions.rs:28`), access stream F71
(`permissions.rs:3`), frontier store F70 (`workers.rs:25`), `automerge_doc_obj_id` F74
(`workers.rs:435`). day_cli: `scope_key`, `hidden_parts` F4a, F4b (`context.rs:484-485`).
daybook_core (legacy, ADR064 `:132`): F7, F14, F25-F26, F30-F34, F44, F52-F53, F61, F70-F71, F74.

### `dropped-unapproved` rows (no operator decision found)

F4a `scope_key` (live: day_cli, big_node, big_blobs, big_cabinet), F4b `hidden_parts` (live: day_cli,
big_node), F57 patch-bearing change feed and origins (live: daybook only; big_cabinet does not use
it), F58 domain listener (no users), F67 `with_document_with_origin` (no users). Also: the keyhive
**public agent** (AM10, live: daybook only) and `/seds` (F73), and `NT2` patch/path filters (a
`test2-coverage.md` row that itself says "Operator decision needed").

### Pipeline semantic differences (section 9)

P-1 "done" is "advertised heads are held", not "content reached the live worker"; P-2 synced no longer
implies readable; P-3 the head-equality shortcut no longer requires materialization and checks heads,
not ancestry; P-4 no outer timeout (old 30 s); P-5 retry is other-provider-first then 1-60 s backoff,
not durable; P-6/P-7/P-8 `NotFound`/`Unauthorized`/policy collapse into `NotServed`, subduction's
rejection stats are discarded, a refusal no longer triggers a keyhive round and the local-state
diagnostic is gone; P-9 `WorkerUnavailable` has no analogue (removed, not mapped); P-11 a
neither-add-nor-remove job hits `unimplemented!()`; P-12 improvement: malformed peer payloads no longer
panic; P-14 a different advert replaces a want's providers (branch 80b changes this); P-16/P-17 the
caller cannot choose the peer or the document (whole-part replay).

### Tests that no longer test the original guarantee (section 10)

**Closed by the parity lane (2026-11-28, section 10.4):** every group below now has native tests
through the public API, and the weakened ones are strengthened; what is left is listed in 10.4.
The state before that lane: Weaker: access_matrix stranger tests (post-connection write not
barriered), restart matrix (delivery
order no longer forced), revocation negative half (control-document ordering), edge ED3/ED4 (refusal
kind unobservable), conn_lifecycle CN2. None: capability (20 tests), cgka (17, CG1 also unbuilt),
convergence (7), ladder LD1/LD2/LD5, fragmentation at two hives, topologies triangle/cycle/mesh/
partition/duplicate/late-grant. `test2-coverage.md` EP1 is stale (now covered).

### Stress differences (section 11)

S-1 in-process transport, no iroh; S-2 current-thread runtime; S-4 restarts 3 % vs 8 %; S-6 relay by
per-document grants, not group membership; S-7 offline transfer is a different scenario; S-8 settles
over a full mesh, not sparse topologies; S-9 reconnect-before-old-ends excluded (it panics in big_hive,
section 10); S-10 hard internal deadlines (40/20/60 s) against none; S-11 no quiescence/freeze fence;
S-12 no network-rest fence; S-13 relay tree only non-empty, not equal; S-14 tree parity across editors
not asserted. New laws (S-15): nothing acknowledged is lost, values equal, no read after revocation,
restart loses nothing, relay never hydrates, model equals keyhive.

### IO rows that are worse or missing (section 12)

Worse: C11 causal decrypt (`keyhive_driver/hive.rs:695` non-causal; confirmed, other lane fixing), C17
doc-pull diagnostics, C24 multi-connection replacement and per-connection close (panics), C23/C25
no connection end signal. Missing: C3/C34 concurrent-epoch checkpoint and its resolver rule, C12
ciphertext store, C5 Public-agent write path, C14 id-first founding with initial content and keys,
C32 whole-document import.

---

## 1. Inventory

Status words: **keep**, **port** (into `runtime`), **big_automata** (moves there), **delete**,
**test-only**, **replace** (new design supersedes). All are `not started` unless noted.
"Consumers" are other crates found with `rg -w` on the symbol (external crates only). `runtime2`
is a private module, so its consumers are `BigRepo` (`lib.rs`) and the re-exports named.

### 1.1 runtime2

| File | Lines | Role | Consumers | Proposed home | Status (2026-11-28) |
|---|---:|---|---|---|---|
| `runtime2/mod.rs` | 188 | `Runtime2Config`, `TransportConnect`, `DocHeadState`, `MaterializationState`; re-exports | `DocHeadState`/`MaterializationState`: big_cabinet, daybook_core (`MaterializationState`) | port: config and states become `runtime` types | `replaced-by`: `Config` (`facade.rs:198`), `DocHeadState` (`facade.rs:267`, revisions not heads), `MaterializationState` -> Hub `Availability` (`hub/availability.rs:10`, not on `BigHive`); `TransportConnect` -> a `Transport` at `ServingNode::connect` (`facade/net.rs:1319`) |
| `runtime2/hub.rs` | 4271 | the hub actor: command/event loop, connections, keyhive sync rounds, doc-worker registry and eviction, quiescence, `finalize_allocated_doc` | via `BigRepo` | port, rewritten sans-IO: it awaits injected IO inline (`hub.rs:342-470`) so it is not sans-IO today | `replaced-by`: `hub.rs` (1,344) + `hub/{driver,rounds,peers,catalog,availability}.rs` (policy), plumbing in the drivers; test seams `dropped` (section 8.8); `finalize_allocated_doc` `missing` (F32) |
| `runtime2/doc_worker.rs` | 2314 | per-doc actor: hydrate (`load_doc_snapshot` 742), commit gate (1041), sync apply (1402), checkpoints (1523, 1616), fragments (1213) | via `BigRepo` | port, reshaped: hydration cache plus per-doc encrypt sequencer; the actor stops being the correctness boundary | `replaced-by`: `document.rs` (939) + `document/{driver,pump,inputs,edit}.rs`; the commit gate and `Broken` handles are gone (INV `:42`); whole-history hydrate per cold load: unverified |
| `runtime2/doc_worker/tests.rs` | 1127 | worker tests with `FakeRecoveryDocIo` / `FakeChainDocIo` (the only other `DocIo` impls) | - | test-only (port with the worker) | test-only: not compared test by test; machine laws are in `document/{sim,tests}.rs`, driver paths in `e2e/{writes,laws,write_equiv}.rs` |
| `runtime2/handle.rs` | 795 | `Runtime2Handle`: typed command senders (`commit_delta` 209) | `BigRepo` | port | `replaced-by`: `HubHandle` (`hub/driver.rs:399-632`) and `DocumentHandle` (`document/driver.rs`); `sync_doc_with_peer*` and `quiescence` `dropped` (F42, F77) |
| `runtime2/messages.rs` | 617 | `Runtime2Cmd`, `Runtime2Evt`, `DocWorkerMsg` | `Runtime2Evt` re-exported under `test-support` | port, shrinks with the new core | `replaced-by`: `Input`/`Command` enums (`hub.rs`, `document/inputs.rs`) with call ids |
| `runtime2/io.rs` | 355 | `DocIo`/`RuntimeIo`/`Timer`/`Clock` seams (the IO traits) | - | port: the seams become the sans-IO effect/storage surface | `replaced-by`: `Backend` (`backend.rs`), `Cipher` (`cipher.rs`), `Executor` (`executor.rs`) |
| `runtime2/native.rs` | 2829 | the only real IO backend: `NativeBigRepoIo` (persist 483, checkpoints 538, hydrate 883, causal decrypt 1044), iroh `TransportConnect`, keyhive maintenance loop, `spawn_native_runtime2` | via `BigRepo::boot` | split: SQL-bound persistence into `runtime` storage; iroh transport stays a native adapter; keyhive maintenance into `runtime`; `Sendable`-only today | split: persistence -> `backend.rs` + `sqlite/`; iroh -> `77:big_hive_iroh/lib.rs` (branch, not in base); `spawn_native_runtime2` -> `BigHive::open` (`facade.rs:391`); keyhive maintenance loop `dropped` (INV `:56`, ADR064 `:130`); ephemeral switchboard -> `NodeEphemeral` (`facade/net.rs:1167`) |
| `runtime2/support.rs` | 817 | type aliases (`BigRepoSubduction`, `BigRepoPolicy`), iroh connect helpers, `StagedAutomergeIngest`, encrypt helpers (465-722), `persist_cgka_updates_durably` (351), `CausalCheckpoint` codec (bincode, 299/308) | - | split: encrypt/decrypt and checkpoint codec port; iroh helpers stay in the adapter | split: encrypt/decrypt -> `cipher.rs`, `keyhive_driver/hive.rs:546`; `CausalCheckpoint` codec `dropped` (ADR065 `:127`); `persist_cgka_updates_durably` -> the keyhive transaction (ADR064 `:67`) |
| `runtime2/types.rs` | 903 | `LiveDocBundle`, `DocLookup`, `BigRepoSyncPolicy` (idle TTL 3 s at :11), `WorkerGroupScope`, public error types | `DocLookup`: big_cabinet, big_node, daybook_core; `WorkerGroupScope`: daybook_core; `NoWriteAccess`: big_cabinet | port selectively; the re-exported error/lookup types stay public API | `replaced-by`: `Rejected` (`document.rs:558`), `PlanError` (`coordinator.rs:167`), `DocLookup` (`facade.rs:259`); idle TTL 3 s -> Document idle TTL (value: unverified), 30 s sync grace kept (`hub.rs:294`); `WorkerGroupScope` `dropped` (F4c) |
| `runtime2/lease.rs` | 169 | `DocLease`, worker entries | `DocInterest` (big_blobs, big_cabinet) | port or replace with the new registry | `replaced-by`: `Held`/`Lease` (`hub/driver.rs:350,514,526`) over `big_automata::sessions::interest`; not on `BigHive` (F46) |
| `runtime2/tasks.rs` | 305 | `TaskRuntime`/`TaskSet`/`TokioTaskRuntime`/`TokioTimer` | - | replace: a sans-IO core spawns nothing; the native adapter owns tokio | `replaced-by`: `n0_future` spawns (`facade.rs:301` `Spawner`) |
| `runtime2/test_support.rs` | 214 | in-memory paired transports | - | test-only | `replaced-by`: `ChannelTransport` + `Cuttable` (`e2e/nodes.rs`, `65:e2e/nodes.rs:248`) |
| `runtime2/automerge_frontier_worker.rs` | 1397 | AFW: publishes materialized heads into the frontier scope (publish_heads 278) | `automerge_doc_obj_id`: big_blobs, daybook_core | replace or port: see section 2 (A11) and section 5; uses `ConcurrentDeltaWalker` + `TokioKeyedScheduler` + `Outbox` | `replaced-by`: the Document publishes its frontier (ADR063); `frontier_part_store` (`facade.rs:563`); the 30 s `await_cgka_ops_count` wait is gone |
| `runtime2/doc_revision_store.rs` | 652 | `AutomergeFrontierRevisionStore` (a `RevisionedStore` over the frontier scope) | `AutomergeFrontier{RevisionStore,Event,Selector}`: big_blobs, big_cabinet, daybook_core | big_automata rev stream; fate follows the frontier decision | `missing`: no `AutomergeFrontier{RevisionStore,Event,Selector,Target}`; live users blobs `workers.rs:25`, cab `index/datum_set.rs:18`, day (F70) |
| `runtime2/keyhive_admission.rs` | 314 | admission log as a `RevisionedStore`; parks on `tokio::sync::watch` (:37) | - | big_automata rev stream (process-local wakeup is a multi-process blocker) | `dropped` (INV `:46`; ADR064 `:30`, `:65-72`: the admission log walkers do not survive) |
| `runtime2/keyhive_access_stream.rs` | 1365 | ADR 013 access delta stream; reads keyhive at read time, no durable projection | `KeyhiveAccess{RevisionStore,Delta,Selector}`, `AccessSubject`: big_blobs, big_node, daybook_core | keep the concept: it is the Keyline-shaped pattern | `missing`: INV `:48` "concept kept ... re-homed on the change feed", nothing built; live users node `peers/access.rs:5`, blobs `permissions.rs:6` (F71) |
| `runtime2/keyhive_dispatcher.rs` | 513 | fan-out of payload-free "keyhive changed" hints per peer from the admission log; `Public` use :297 (diagnostic only) | - | port; uses `protocol.notification_targets` / `all_agent_events` | `replaced-by`: keyhive boundary `Notify`/`NotifyPeers` (`keyhive_boundary.rs:440`, law 4 `:159`), `HubHandle::keyhive_changed` (`hub/driver.rs:618`), `Notice::Notify` (`facade.rs:860`) |
| `runtime2/group_part_worker.rs` | 1026 | admission rows to group parts: writes membership + access rows (`reconcile_group_part_batch`) | `group_part_id`: big_cabinet, big_node, daybook_core | port as an admission-stream consumer; the SQL projection of access is the Keyline friction point | `replaced-by`: membership and access rows are written in the keyhive transaction (ADR064 `:67`; `facade/content.rs:10-17`) |
| `runtime2/causal_checkpoint_worker.rs` | 545 | seats readers and maintains causal coverage from admission rows; decodes `StaticEvent` (bincode :104, :352) | - | port as a consumer | `dropped` except the concurrent-epoch gap (ADR064 `:72`, ADR065 `:123-130`); the kept check is **`missing`**: "Not yet built" (`:130,185`), CG1 has no test |
| `runtime2/prekey_janitor.rs` | 128 | prekey pool policy | - | port | `replaced-by`: a boundary reaction inside the write plan (ADR064 `:70`); CG9, CG10 dropped (`test2-coverage.md`) |
| `runtime2/prekey_janitor_worker.rs` | 442 | admission-log consumer driving the janitor; `SerialDeltaWalker` (:107) | - | port; the one `SerialDeltaWalker` user | `dropped` (ADR064 `:70`; durable janitor cursor gone) |

### 1.2 store / sqlite

| File | Lines | Role | Consumers | Proposed home | Status (2026-11-28) |
|---|---:|---|---|---|---|
| `store.rs` | 1 | `pub mod sqlite` | - | keep | n/a (one-line `pub mod sqlite`) |
| `store/sqlite.rs` | 552 | `SqliteBigRepoStore` (wraps big_sync `SqliteCore`), `KeyhiveIncorporationSink` (:281), `publish` wake (:295), admission watermark | `SharedPartStore` (big_blobs, big_cabinet, big_node, daybook_core); `SqliteBigRepoStore` only named in big_sync docs | port: becomes the `runtime` storage module with an explicit `Tx` surface | `replaced-by`: `big_automata_sqlite::SqlitePartStore` + `big_hive/sqlite/` + `keyhive_sqlite`; `KeyhiveIncorporationSink` -> the keyhive driver's transaction |
| `store/sqlite/sedimentree.rs` | 1378 | `Storage<Sendable>` impl for subduction; `mutate_tree_in_tx` (:642); `reconcile_group_part_batch` (:171); causal-ciphertext index | - | keep and expose `*_in_tx` entry points: this is the batch-in-one-transaction substrate | `ported-changed`: `big_hive/sedimentree/{storage,tree,write,rev}.rs` (1,602 lines); the tree and its heads payload commit in one transaction (`sedimentree/write.rs`); `reconcile_group_part_batch` -> keyhive transaction |
| `store/sqlite/events.rs` | 492 | keyhive event log, admission rows, retention; `save_keyhive_event` (:69), `append_admitted_events` (:117) | - | port; folds into a SQL-backed Keyline | `replaced-by`: `keyhive_sqlite` (`store.rs`, `session.rs`); admission rows dropped |
| `store/sqlite/parts_cursors.rs` | 936 | `impl HostPartStore for SqliteBigRepoStore` | `shared/frontier/derived_part_store`: many | big_automata (`big_automata_sqlite` part store) | `replaced-by`: `big_automata_sqlite` (`SqlitePartStore`, `SqlitePeerCursors`) |
| `store/sqlite/secret_blobs.rs` | 196 | AEAD'd secret blobs (CGKA secrets, reservations, prekey sidecar), `begin_write` :124 | - | keep | `replaced-by`: `keyhive_sqlite` secret columns under a `KekSource` (`facade.rs:183-196`, `secret.rs`) |
| `store/sqlite/ids.rs` | 113 | blob/key encodings | - | keep | `ported-changed`: `big_hive/translate.rs` (`Directory`/`DocNames`) |
| `store/sqlite/tree_cache.rs` | 215 | transaction-scoped minimized-tree cache; epoch guard | - | keep; a stale-cache hazard once several processes share the database | `ported`: the tree cache keyed by `rev` (`sedimentree/tree.rs`, `Plant::StaleCache`); multi-process stale-cache hazard noted in the row stays open (unverified) |
| `store/sqlite/tests.rs` | 3607 | 68 tests: store, replay, parts, admission | - | test-only; the part-store tests belong with `big_automata_sqlite` | test-only: part-store tests belong to `big_automata_sqlite/suite.rs`; sedimentree tests to `sedimentree/suite.rs`; not compared |
| `sqlite/gen.rs` | 838 | generated query bindings (`cargo x sql gen`); 103 `.sql` query files | - | regenerate, never hand-edit | `ported`: `big_hive/sqlite/gen.rs` (299) generated from `big_hive/sqlite/queries/*.sql` |
| `sqlite/migrations/001..004` | (SQL, 262) | `001_init.sql` holds **big_sync's part-store schema** (`big_sync_*`, `delta_walker_progress`); `002` holds subduction trees/commits/fragments and the keyhive event log; `003` secret blobs; `004` watermark | - | split: part-store tables follow the part store | `replaced-by`: `big_hive/sqlite/migrations/001..004` (hive feed cursor, hive_document, fragment covers) plus the part-store, keyhive and keyline migrations (`BigHive::migrations`, `facade.rs:373`) |

### 1.3 keyhive glue, wire, rpc

| File | Lines | Role | Consumers | Proposed home | Status (2026-11-28) |
|---|---:|---|---|---|---|
| `keyhive.rs` | 1649 | `BigKeyhiveHandle` (in-memory `Keyhive`), group/doc/grant APIs, `can_write` (:666, uses `Public`), `MembershipReach`, `transitive_members_short_locked` (:1532) | `BigKeyhive{Handle,Group,Agent,Authority}`: big_cabinet, big_node, daybook_core | port; the largest Keyline rewrite | `replaced-by`: `keyhive_driver.rs` (1,535) + `keyhive_driver/{hive,access,codec,wire}.rs` + `keyhive_boundary.rs` + `keyline_sqlite`; the `BigKeyhiveHandle` accessor `missing` (F7); the **public agent** (`Public`) is not in the keyhive big_hive builds on (`test2-coverage.md` AM10): `dropped-unapproved`, live user day `drawer.rs:522` only |
| `keyhive/tests.rs` | 592 | 10 tests | - | test-only | test-only: not compared |
| `keyhive_storage.rs` | 1853 | archives on files, events and secrets in SQLite, DEKs from keyring/file; `DocReservation` (serde+bincode :56) | `KeyhiveFiles`: big_node | port into the SQL-backed Keyline; the FIXME at :11 (load all archives) goes away | `replaced-by`: `keyhive_sqlite` (archives are rows); `DocReservation` `missing` (F30-F34) |
| `keyhive_listener.rs` | 200 | keyhive listener to `Runtime2Evt`; `on_cgka_op` fires before the op is durable | - | port | `replaced-by`: `Notice` from the keyhive driver (`facade.rs:860`); the listener firing before durability is not carried (ADR064 `:127-129`) |
| `keyhive_conn.rs` | 91 | adapter from `Authenticated` conn to `KeyhiveConnection` | - | keep in the native adapter | `replaced-by`: `Link`/`Hooked` in `facade/net.rs:198-360` |
| `keyhive_files.rs` | 40 | `KeyhiveFiles { root, secrets }` | big_node | keep | `replaced-by`: `Embedder::keks` (`facade.rs:189`); `KeyhiveFiles` `dropped` with F5 |
| `handler.rs` | 306 | composed wire handler (Sync + Ephemeral + Keyhive) | - | keep in the adapter | `replaced-by`: `SubductionBuilder::build_composed` with `WireHandler` (sync, keyhive, ephemeral) (`facade/net.rs:40-49`) |
| `wire.rs` | 134 | `BigRepoWireMessage` codec over `MESSAGE_SCHEMA`/`EPHEMERAL_SCHEMA`/`KEYHIVE_SCHEMA` | - | keep; follows the keyhive schema bump | `replaced-by`: `subduction_composed` message families (`facade/net.rs:40-49`); `BigRepoWireMessage` `dropped` |
| `rpc.rs` | 440 | `REPO_SYNC_ALPN` keyhive-changed hints (irpc) | `spawn_repo_rpc`: big_blobs, big_cabinet, big_node, daybook_core | keep in the adapter | `replaced-by`: the keyhive-changed hint is a subduction notification (`Notice::Notify`, boundary law 4); the part-store service is `big_automata_iroh` (ADR068); `spawn_repo_rpc` users: blobs, cab, node, day |
| `backend.rs` | 341 | `impl big_sync::SyncBackend`: per-object sync task calls `runtime.sync_doc_with_peer_receipt` | `BigRepoSyncBackend`: big_cabinet, big_node, daybook_core | port: the driver side of big_automata; also the propagation path for local writes | `replaced-by`: `sync/backend.rs` + `sync/pull.rs`; semantics in section 9 |

### 1.4 changes, interest, policy, blobs, ephemeral, crate root

| File | Lines | Role | Consumers | Proposed home | Status (2026-11-28) |
|---|---:|---|---|---|---|
| `lib.rs` | 1762 | `BigRepo`, `Config`, `Storage`, `boot_inner` (:446), `BigDocHandle` (:1519, `with_document_with_origin` :1583), re-exports | all | port: split the facade from the handle; the document face stays here | `ported-changed`: `facade.rs` and `facade/*`; per-item rows in section 8 |
| `changes.rs` | 1746 | `ChangeListenerManager`, change/local/domain notifications and filters (module is `#[expect(unused)]`, `lib.rs:47`) | `BigRepoChangeNotification`, `BigRepoChangeOrigin`: daybook_core; `BigRepoLocalNotification`: big_cabinet, daybook_core; `BigRepoLocalFilter`, `BigRepoDocIdFilter`: big_cabinet, daybook_core; `BigRepoDomainNotification`: none | port; trim the unused half | `ported-changed`: heads and origin only (`document/driver.rs:186`); patch/filter/domain families `dropped-unapproved` (F57, F58) |
| `interest.rs` | 249 | `DocInterest`, `DocSyncDemand(Driver)`; 30 s sync grace (:12) | `DocInterest`: big_blobs, big_cabinet; `sync_demand`: big_cabinet(_core) | port | `missing` at the facade (Hub has `lease`, `ready`, `availability`; F44-F46) |
| `interest/tests.rs` | 444 | 2 tests | - | test-only | test-only: none ported (ED1 pending) |
| `access_policy.rs` | 6 | doc-comment-only module; policy is built into the part store | - | delete | `dropped` (a 6-line doc-comment module; the policy lives in `sync/policy.rs` `KeylinePolicy`) |
| `encrypted_blob.rs` | 105 | DRISL codec of `EncryptedContent` behind a `0x02` discriminator | - | port; serde-dependent (Keyline) | `replaced-by`: `cipher.rs` + `translate.rs`; whether the wire encoding is the same DRISL `EncryptedContent` is unverified |
| `ephemeral.rs` | 559 | ephemeral topic pub/sub over `subduction_ephemeral` | `BigEphemeral`: none outside | keep (or defer) | `ported-changed`: `ephemeral.rs` (715) + `NodeEphemeral` (`facade/net.rs:1167`): Keyline-gated, sealed under keyhive's epoch key |

### 1.5 tests

| File | Lines | Role | Status (2026-11-28) |
|---|---:|---|---|
| `test.rs` | 3915 | original 35-test suite; 86 big_sync references (the most of any file) | see section 10.2 |
| `test2/access_matrix.rs` | 1318 | tier 2: grants by level (uses `public_agent`, :926) | see section 10.1 (per-file guarantee verdicts) |
| `test2/capability.rs` | 2240 | tier 6: capability/adversarial | see section 10.1 (per-file guarantee verdicts) |
| `test2/cgka.rs` | 1834 | tier 6: CGKA, causal ordering | see section 10.1 (per-file guarantee verdicts) |
| `test2/conn_lifecycle.rs` | 493 | connection lifecycle | see section 10.1 (per-file guarantee verdicts) |
| `test2/convergence.rs` | 355 | tier 4 | see section 10.1 (per-file guarantee verdicts) |
| `test2/edge.rs` | 1743 | tier 9 edge cases | see section 10.1 (per-file guarantee verdicts) |
| `test2/encryption.rs` | 677 | tier 8 PCS | see section 10.1 (per-file guarantee verdicts) |
| `test2/ephemeral.rs` | 116 | tier 9 | see section 10.1 (per-file guarantee verdicts) |
| `test2/fragmentation.rs` | 247 | tier 6 | see section 10.1 (per-file guarantee verdicts) |
| `test2/freeze.rs` | 46 | quiescence freeze | see section 10.1 (per-file guarantee verdicts) |
| `test2/keyhive_rpc.rs` | 328 | keyhive-changed hint (uses `public_agent`, :61, :152) | see section 10.1 (per-file guarantee verdicts) |
| `test2/ladder.rs` | 577 | tier 1 | see section 10.1 (per-file guarantee verdicts) |
| `test2/notifications.rs` | 1212 | tier 7 | see section 10.1 (per-file guarantee verdicts) |
| `test2/restart.rs` | 825 | tier 5 | see section 10.1 (per-file guarantee verdicts) |
| `test2/revocation.rs` | 642 | tier 6 | see section 10.1 (per-file guarantee verdicts) |
| `test2/stress.rs` | 1553 | tier 10 randomized | see section 10.1 (per-file guarantee verdicts) |
| `test2/topologies.rs` | 1585 | tier 3 (uses `public_agent`, :620, :814, :944, :1201, :1566) | see section 10.1 (per-file guarantee verdicts) |
| `test2/mod.rs`, `harness/mod.rs` | 23 + 23 | module wiring | see section 10.1 (per-file guarantee verdicts) |
| `test2/harness/{converge 83, dump 58, fixtures 517, heads 183, keyhive 350, log_nickname 65, topo 1178}` | 2434 | harness; `fixtures.rs:69` builds the `Public` agent | see section 10.1 (per-file guarantee verdicts) |

Disposition of the tests: all **test-only**. They are 45% of the crate, most of them end-to-end
over real subduction/iroh with sleeps/polls (`fixtures.rs:55-63` busy-waits at 10 ms). The
sans-IO `runtime` should get a DST harness instead (see `.agents/skills/state-machine-verification`);
the tier suites become the conformance checks run against it. Per AGENTS.md, no test is skipped.

---

## 2. The write path (Phase 0 step 1)

Legend: **[A]** atomicity or durability lost here. **[M]** memory mutated before persist.
**[H]** async hand-off (channel or spawn).

### 2.1 Local write: cabinet to durable state

| # | Hop | Evidence | Loss |
|---|---|---|---|
| 0a | Cabinet stages the write on a dry-run: `with_document`, `transaction_at(base)`, `tx.rollback()` | `big_cabinet/doc/write.rs:108,133,136` | none, but a whole extra pass |
| 0b | Cabinet signs the claims outside the lock | `write.rs:144` | |
| 0c | Cabinet's real write: `with_document`, re-checks the condition, `set_actor`, `transaction_at(&base)`, `tx.commit_with(options)`. The command id rides as the change's message | `write.rs:147-159`; condition `pipeline.rs:333-364` | **[M]** the change is applied to the hydrated doc here |
| 1 | `BigDocHandle::with_document_with_origin` runs the closure under a sync lock, then reads `get_changes(&before_heads)` as raw change bytes | `lib.rs:1583,1612,1627` | **[M]** `operation(&mut doc)` at :1612 mutates the live bundle before anything is durable |
| 2 | `Runtime2Handle::commit_delta` sends `Runtime2Cmd::CommitDelta` and awaits a oneshot | `lib.rs:1656`, `runtime2/handle.rs:209` | **[H]** |
| 3 | Hub routes to the doc worker; spawns it lazily | `hub.rs:809`, `route_to_doc_worker` `hub.rs:3197` | **[H]** |
| 4 | Worker gates: handle validity, then `has_doc_write_access` (keyhive read) | `doc_worker.rs:1041,1077` | **[A]** a check-then-act: a revocation can land between this and the persist |
| 5 | Pre-step: if any parent predates the current epoch, write a causal checkpoint first (`ensure_frontier_checkpointed`), then rewire the batch's parents onto it | `doc_worker.rs:1123,1616`; `native.rs:538-670` | **[A]** a separate durable commit before the main batch (see 5a-5c) |
| 5a | `force_pcs_update` rotates the doc's CGKA in memory | `native.rs:394` | **[M]** |
| 5b | `persist_cgka_updates_durably`: secret blob tx, then one event tx **per event**, then one admission tx per exchange | `native.rs:409,652`; `support.rs:351`; secret `secret_blobs.rs:124`; event `store/sqlite/events.rs:69` via `keyhive_storage.rs:1162`; admission `events.rs:128` via `sqlite.rs:292` | **[A]** ≥3 transactions per update |
| 5c | Checkpoint commit: `subduction.store_commit` | `native.rs:662` | **[A]** its own transaction |
| 6 | `persist_local_commits`: **a sequential loop over the batch**: for each commit, encrypt, persist any CGKA update, `store_commit` | `native.rs:483,490-528` | **[A]** a crash mid-loop persists a prefix (H3) |
| 6a | Encrypt: `try_encrypt_content_keyed` calls `new_app_secret_for` on the in-memory CGKA, inserts the app key into `known_decryption_keys`, inserts the rotated secret, and fires `on_cgka_op` | `support.rs:552-615`; `../keyhive/keyhive_core/src/keyhive.rs:1099`; `principal/document.rs:693-698` | **[M]** four in-memory mutations before any persist |
| 6b | `on_cgka_op` sends `Runtime2Evt::CgkaOp` to the hub immediately, before the op is durable (6c); the hub starts materialization retries for existing workers | `keyhive_listener.rs` (`on_cgka_op`); `hub.rs:2207-2226` | **[H]** observable before durable. The FIXME at `hub.rs:2205` says a rotation may be several ops |
| 6c | CGKA op persisted (as 5b) | `native.rs:514` | **[A]** |
| 6d | `subduction.store_commit`: seal, `insert_commit_locally` (persist, then apply to the resident tree, under one shard lock), minimize | `native.rs:522`; `../subduction/subduction_core/src/subduction.rs:1346`; `subduction/ingest.rs:395-440` | persists in its own transaction |
| 6e | The storage transaction: tree row, causal-ciphertext index, commit row, **sedimentree-heads payload, and `/seds` membership**, all in one `BEGIN IMMEDIATE`; then a post-commit in-process wake | `store/sqlite/sedimentree.rs:1042-1056` (`save_loose_commit`), `:642-815` (`mutate_tree_in_tx`), wake `store/sqlite.rs:295-312` | **atomic** for these rows. The wake is a process-local `Notify` |
| 7 | Pending fragment requests are kept in worker memory | `doc_worker.rs:1169` | **[A]** lost on crash (H10) |
| 8 | In-memory notifications: sedimentree heads, local heads, patches | `doc_worker.rs:1176-1200` | **[H]**; lost on crash, consumers must reconcile from the frontier |
| 9 | Fragments: `process_pending_fragment_requests`, `store_fragment` re-reads loose commits from storage, encrypts, and calls `subduction.add_fragment` (store **and push to subscribers**) | `doc_worker.rs:1203,1213-1262`; `native.rs:923-962` | **[A]** a separate transaction. It runs before `resp.send` (:1203 precedes :1206), so commit latency includes it, and a failure here fails the whole commit although the commits are already durable |
| 10 | Response to the caller | `doc_worker.rs:1206` | |
| 11 | AFW publishes materialized heads: wakes on a part revision from step 6e (`on_part_delta` :840) or a local notification (`on_local_notifications` :892); calls `acquire_internal_doc_handle` (a hydrate if the worker was evicted), waits up to 30 s for the bundle's CGKA op count to catch up, reads `doc.get_heads()` from the live bundle | `automerge_frontier_worker.rs:278-374,296,321,373` | **[H]** asynchronous, may defer |
| 11a | Writes the frontier scope: `set_obj_payload` (tx), `add_obj_to_parts` (tx), `remove_obj_from_part` (tx **per stale part**) | `automerge_frontier_worker.rs:399,415,422`; `store/sqlite/parts_cursors.rs:135,455,463` | **[A]** three or more transactions, in a *separate* scope (`lib.rs:462-474`), at-least-once, with the walker ack a further transaction (`acknowledge_source` :785) |

Fan-out for **one** cabinet datum write on a node that must checkpoint: roughly 1 checkpoint
(≥3 key/event/admission transactions + 1 commit) + per commit (≥3 if it rotates + 1 commit) + 1 per
fragment + 3+ for the frontier. Subduction already has `store_commits_batch`
(`../subduction/subduction_core/src/subduction.rs:1642`, one `save_batch`), and the store has an
`InsertBatch` mutation (`store/sqlite/sedimentree.rs:660`) and `save_batch`
(`sedimentree.rs:1235-1258`); `persist_local_commits` uses neither (H3).

How local commits reach peers: `store_commit` is the no-network variant
(`subduction.rs:1330-1340`); no subduction push happens for a commit. The sedimentree-heads payload
written at step 6e bumps a part revision; big_sync's per-object task calls
`BigRepoSyncBackend::sync_obj`, which (after a head-equality shortcut) calls
`sync_doc_with_peer_receipt` (`backend.rs:~100-150`). So propagation is a consequence of the part
store, not of the write call. Fragments are the exception (`add_fragment`, step 9).

Crash-recovery that exists today: document creation stages a reservation row before any durable
effect and re-runs byte-identically (`hub.rs:365-466`, `keyhive.rs:1060-1135`); keyhive local
events rely on "startup full-projection reconciliation repairs any crash between mutation,
persistence, and durable admission" (`../subduction/subduction_keyhive/src/protocol.rs:1834-1838`).
There is none for step 5-6 prefixes; they are idempotent by content hash, and the cabinet's boot
pass reads the command id off the document (`big_cabinet/doc/commands.rs:11-20`).

Other write paths, for completeness. Create: `lib.rs:947` `allocate_id`, `:967` `commit_id`,
`hub.rs:342-470` (`stage_allocated_document`, `finalize_document_authority`, `persist_initial_document`
`native.rs:457-481`, then `delete_doc_reservation`): five separate durable steps, with
`initial_content.save()` called up to three times (`hub.rs:387,432,440`; H9). Grant:
`keyhive.rs:1311-1343`: in-memory `add_member_with_manual_content`, then one event transaction per
CGKA op and per delegation.

### 2.2 Remote write arriving through subduction

| # | Hop | Evidence | Loss |
|---|---|---|---|
| R1 | Subduction handler authorizes the put: the **commit's author** must hold `Edit` (pinned fork) | `../subduction/subduction_keyhive/src/policy.rs` (`authorize_put_with`, pinned `5f41812`) | arrival-time author gate (Keyline section) |
| R2 | `insert_commit_locally` into the same `Storage` impl: the same single transaction as 6e | `subduction/ingest.rs:395`; `store/sqlite/sedimentree.rs:1042` | atomic |
| R3 | `SyncSessionObserver::on_sync_session` does `try_send` into the hub's event channel and **drops the session with a warn** if the channel is closed | `runtime2/native.rs:2077-2092` | **[H]** best effort |
| R4 | Hub: `handle_sync_session_observed`; empty sessions are skipped; content-carrying ones go to `route_sync_session_apply`, which **lazily spawns a doc worker** | `hub.rs:2309-2358,2358-2455` | **[H]** |
| R5 | Worker `apply_sync_session`: if `Live`, hydrate the persisted tree (`hydrate_tree`), decrypt only the received refs, `apply_blobs_to_live` (`load_incremental` per blob), notify, retry blocked refs. If not live the content stays persisted but unhydrated | `doc_worker.rs:1402-1522` (1447, 1467, 1492) | **[M]** the live doc runs ahead of nothing (storage was first), but notifications are lost on crash |
| R6 | Then `reconcile_causal_coverage`: **on a node with write access, this hydrates the document even without a handle** and may mint a checkpoint (a local write, steps 5a-5c) | `doc_worker.rs:1508,1523-1612` | **[A]** a remote write triggers local writes in separate transactions |
| R7 | AFW as step 11 | | **[H]** |
| R8 | Keyhive events arriving: ingest into the in-memory keyhive **first**, then persist the event bytes, then report admission ("Publish events to durable storage only after the in-memory projection has ingested them") | `protocol.rs:1812-1822` | **[M]** by design; the sender retries on a crash |

Correction to the Decisions bullet in `prod-readiness-ledger.md` ("remote commits already skip the
doc worker; `hub.rs:2957`"): that line is `retry_existing_doc_materialization`, which is the CGKA
notification route. Content routes through R4-R6. Storage-side, R1-R2 are indeed pure storage
operations.

### 2.3 What this says about the new design

- The commit unit for the SQL transaction is already there: `mutate_tree_in_tx` takes a `Tx` and
  writes rows + heads payload + membership. The gap is the in-memory keyhive/CGKA mutations
  (6a), the per-event keyhive transactions (5b), and the secret blob. A SQL-backed Keyline plus
  CGKA secrets/ops in the same database removes all three, if encrypt can *stage* its mutations.
  `try_encrypt_content_keyed` as written mutates four things (6a), so it needs either staging in
  keyhive (we own `../keyhive`) or a "prepare / apply-after-commit" split.
- `known_decryption_keys` insertion at encrypt time (`document.rs:698`) means memory holds the key
  of a commit that may never persist; harmless (the key is derivable) but it is the same
  memory-ahead-of-disk class.
- Step 6b must move after commit. Today any observer of `CgkaOp` sees an op that is not durable.
- AFW's frontier is a second, asynchronous projection of what the commit transaction could write
  directly (the heads), except that AFW writes *automerge* heads (a hydrated-doc fact) and the
  commit writes *sedimentree* heads. They differ on purpose when key-only checkpoints exist
  (`doc_worker.rs:~1085-1092` comment).

---

## 3. big_sync usage

Method: 440 lines contain `big_sync` (including `big_sync_core`) across 36 files; 241 in production
files and 199 in test files (computed by file, so it differs from the lead's ~332). Production
use, grouped by what replaces it in big_automata:

| Group | Sites | Count (prod lines) | Replacement |
|---|---|---:|---|
| `SyncBackend` impl | `backend.rs` (`impl big_sync::SyncBackend` :83; `sync_obj`; `remove_obj_from_parts` is a deliberate no-op :90) | 18 | big_automata `driver` (the host side). `sync_obj` becomes the driver's "settle this object with that peer" callback; the head-equality shortcut moves with it |
| `HostPartStore` impl and part store | `store/sqlite/parts_cursors.rs` (`impl HostPartStore` :4), `store/sqlite.rs` (`SqliteCore`, `encode_access`, `ReadTarget`, `PartStoreStats`), `lib.rs` (`SharedPartStore = Arc<dyn HostPartStore>` :178), `sedimentree.rs` (`ObjPayload`, `MemberState`) | ~75 | big_automata `part_store` + `big_automata_sqlite`; the three scopes (`main`, `:automerge-frontier`, `:derived`, `lib.rs:455-486`) become three part stores |
| Frontier and delta-walker family: `RevisionedStore` | impls in `keyhive_admission.rs:45`, `doc_revision_store.rs:88`, `keyhive_access_stream.rs:214`, `automerge_frontier_worker.rs:452` (`LocalPartRevisionStore`) | ~60 | big_automata `okv` / `rev` stream: "a source implements `latest_rev`, `read`, `watch`; nobody writes a reader again" |
| `ConcurrentDeltaWalker` + `SqliteDeltaWalkerStateRepo` | AFW (:160,:179,:189), `group_part_worker.rs:114`, `causal_checkpoint_worker.rs:100` | ~30 | **needs the walker machine (build at first user)**: durable progress + retention registration (`events.rs:8-26,299`) + at-least-once ack. These three are the first users |
| `SerialDeltaWalker` | `prekey_janitor_worker.rs:107` | 5 | same: **walker machine**, serial variant; the only user, so a candidate to fold into the concurrent one with concurrency 1 |
| `KeyedFrontier` | none in big_repo production (cabinet's `index/datum_set.rs` uses `SqliteKeyedFrontier`) | 0 | `okv` evaluation already claims it (big-automata ledger, "Keyed frontier to okv") |
| `TokioKeyedScheduler` | AFW :211,:536,:1072; `group_part_worker.rs:127,225`; `causal_checkpoint_worker.rs:131,212` | 7 | big_automata keyed `Scheduler`; the tokio binding stays in the native adapter |
| `Outbox` | AFW :217,:547; `group_part_worker.rs:136,239` | 4 | big_automata `durable_outbox` (correlated outbox; ledger status "partial") |
| `Retry` | AFW (`scheduler::Retry`) | 1 | big_automata `scheduler` |
| `PeerKey`/`PartKey`/`ObjKey`/`BuckId` ids | `lib.rs:11-14`, many | ~20 | big_automata `ids` |
| `rpc::*` wire types | `store/sqlite.rs` (`BucketSummary`, `LeafBucket*`, `PartPage`, `PartEvent`, `ObjChanged`, ...) | ~20 | big_automata `rpc` (the part store's read verbs return them) |
| Walker-state SQL | `store/sqlite/events.rs:36-40`, `delta_walker_progress` table in `001_init.sql` | 3 | the walker machine's state repo |

Observations:

- big_repo is the **only user of `SerialDeltaWalker`** and one of three users of
  `ConcurrentDeltaWalker` (the others are the cabinet and blobs); the walker is the part of the
  frontier family the big_automata ledger marked "out of scope?" and that big_repo cannot do without.
- `LocalPartRevisionStore` (AFW :452) and `AutomergeFrontierRevisionStore` are projections that
  "re-implement reader plumbing" (big-automata ledger, `RevisionedStore` review); they are `map`
  combinators over `okv`.
- Process-local wakeups: `local_revision_wakeups: Notify` (`store/sqlite.rs:~105`),
  `admission_watermark: watch` (`:~120`), `keyhive_admission.rs:37`. All are same-process only
  (multi-process blocker 1/2). The candidate fix in the prod ledger (commit hook + `PRAGMA
  data_version`) lands in the storage module.
- `sync_obj` returns a `Noop` completion when advertised heads equal local heads and the doc is
  `Materialized` (`backend.rs:~120-140`), which makes the frontier/heads payload part of the sync
  contract, not just an index.

---

## 4. Keyline impact

Sources: local branch `upstream/keyline-take-2` in `/run/media/asdf/p3N/repos/subduction`
(commits `7d70668` port, `f644dac` "Check the requestor, not the author, on put", `199505e`,
`34d625d`, `0e47aa4` access trait #380, `a08f3bd` codec). The PR body itself was **not** read:
`gh pr view 342 -R inkandswitch/subduction` hung with no network access here and was killed. The
statements below about PR #342's behaviour are from those commit messages and the branch's
`policy.rs`/`access.rs`, not the PR text.

What the branch does (from the commit messages): `keyhive_core` 0.12 membership as Keyline
(`Power`: Relay < Read < Edit < Admin), no public agent, serde dropped for canonical `KH` frames,
events/archives/contact cards as frames, stored old-format entries skipped and kept, content ref
becomes `ChangeId` (a sedimentree commit id), `KeyhiveAccess` trait (`access.rs`), put checks the
**requestor** at `Relay`, wire schema `SUK\x01` (a `SUK\x00` frame is rejected).

### 4.1 Sites

| Concern | Site | What changes |
|---|---|---|
| `Public` principal | `keyhive.rs:670` (`can_write`), `native.rs:790` (`has_doc_fetch_access`) | behavioural: both grant through `Public`; they go away, or become the "app-public" capability pattern |
| | `runtime2/keyhive_dispatcher.rs:297` | diagnostic only (`dispatch_diag()` :262/:292); delete |
| | `test2/harness/fixtures.rs:69` `public_agent()`, used by `test2/keyhive_rpc.rs:61,152`, `access_matrix.rs:926`, `topologies.rs:620,814,944,1201,1566` (6 tests rely on public access) | rewrite those tests around an explicit reader principal |
| | outside the crate: `daybook_core/drawer.rs:500-522`, `daybook_core/sync/tests/stress.rs:1603-1622` | follow |
| `StaticEvent` bincode decode of the event log | `runtime2/causal_checkpoint_worker.rs:104,352`; `automerge_frontier_worker.rs:164`; `group_part_worker.rs:841`; `keyhive_access_stream.rs:439`; `prekey_janitor_worker.rs:87`; `keyhive.rs:613` (`event_subject_id`) | the log rows are written by `subduction_keyhive` (`protocol.rs:1857`, `bincode_serialize`). With frames these become `keyhive_codec` decodes; no on-disk compatibility needed (operator, 2026-11-17). Seven decoders is a symbol-proliferation smell: one decode helper |
| keyhive `Envelope` bincode (the plaintext+ancestor-keys wrapper inside each ciphertext) | encode `support.rs:465,516,612,722`; decode `native.rs:998,1036,1128,2792` | keyhive's own causal decrypt also deserializes it (`document.rs:768+`); moves with `keyhive_content` envelope bodies (#322). **This is the stored ciphertext format**: every commit already on disk is unreadable after the switch, which is allowed (no installs) |
| `EncryptedContent` codec | `encrypted_blob.rs:6-36` (DRISL via serde) | serde-derived on keyhive types; breaks when serde goes away |
| `CausalCheckpoint` | `support.rs:299,308` (bincode of our own struct) | independent of keyhive; keep or re-encode |
| `DocReservation` | `keyhive_storage.rs:56,994,1024,1043` (serde+bincode of our own struct) | independent of keyhive |
| `Access` type and levels | `keyhive.rs` (63 keyhive refs, 42 access/membership refs), `runtime2/keyhive_access_stream.rs`, `store/sqlite.rs:535` (`is_fetch_access`), `encode_access`/`decode_access` (`store/sqlite/sedimentree.rs:277`, `parts_cursors.rs:736,766`), `lib.rs` grant APIs, plus external `big_blobs/permissions.rs`, `big_cabinet`, `daybook_core` | `Access` becomes `Power`; "Write" is "Edit"; the part-member access column is a persisted encoding of it |
| Membership walks | `keyhive.rs:210-285` (`MembershipReach`), `:1519-1640` (`transitive_members_short_locked`, `groups_with_member` :1629), `docs_for_agent` :538 (H6 quadratic) | replace with `Keyline::closure`/`access_for_doc`; a SQL-backed Keyline gives `docs_for_agent` as a CTE |
| Keyhive in-memory type | `keyhive.rs:150-157` (`MemoryCiphertextStore`), `BigKeyhiveHandle::restore_from_storage_archive` :304 | the archive file format changes (`34d625d`); `keyhive_storage.rs` archives |
| Wire | `wire.rs` (`KEYHIVE_SCHEMA`), `handler.rs` | schema `SUK\x01`; both ends must upgrade |
| Policy type | `runtime2/support.rs:48-50` (`BigRepoPolicy = SubductionKeyhive<...>`), `lib.rs:~505` | generic over the new `KeyhiveAccess` trait (#380); our own impl can be SQL-backed |
| Author-at-arrival rejection | **none in big_repo.** The gate is `authorize_put_with` in the pinned `subduction_keyhive/policy.rs` (author needs `Edit`, error "insufficient access to put: requires at least Edit"). big_repo's own gates act on the *local* principal: `doc_worker.rs:1077,1524`, `native.rs:740-770` | the branch changes the pinned gate to requestor ≥ Relay |
| Diagnostics | `backend.rs:~170-260` (`LocalAuthorization` probing after a remote `Unauthorized`), `describe_local_policy_state` (`backend.rs:~19`) | rewrite against `Power` |

### 4.2 What read-time authorization would require of materialization

Today materialization applies **everything it can decrypt**, with no author check:
`load_doc_snapshot` (`doc_worker.rs:742`) decrypts every item in the tree and
`from_decrypted_plaintexts` (:304) loads them all; `apply_blobs_to_live` (:1654) does the same for
received blobs. The commit's author (the subduction signer of the commit, stored in the `signed`
column, `sedimentree.rs:538`) is never consulted. Under "whether an author's write counts is
decided at read time from commits and certificates", materialization would need:

1. **The author of each change.** The subduction author is the *node* signer, not a user
   (`subduction.rs:1346` seals with `self.signer`); the per-datum signer is the cabinet's actor
   inside dmeta. Which does Keyline judge? If the node key, the signed column must be surfaced
   to the materializer; if the actor, the cabinet gate (`big_cabinet/doc/gate.rs`) already does
   this per datum and the runtime need not.
2. **A deterministic filter over the change DAG.** "Which changes count" depends on the
   revocation's `retain` watermark (per-subject content heads, Keyline shift 7), so it is a
   function of *(doc history, Keyline closure of the doc)*. The materializer must apply the
   filter causally: excluding a change excludes its dependents or needs author masking
   (`maskAuthor`, automerge #1581).
3. **A projection key that includes the authorization state.** Any cache keyed `(doc, heads)`
   (AFW's frontier today, the proposed datum projection) is stale when a revocation lands
   without a new commit. The key becomes `(doc, heads, keyline digest/version of the closure)`.
4. **Invalidation by closure, not by event.** `reconcile_group_part_batch`
   (`sedimentree.rs:171`) persists access rows per part per principal, fed by the group-part
   worker from admission rows. Under Keyline a single certificate can change reach for arbitrarily
   many documents, so the "dirty hint, then recompute the closure" pattern of
   `keyhive_access_stream.rs` (reads keyhive at read time, `:1-30`) is the one to generalize; the
   persisted access rows should be derived caches with an explicit digest, not authority.
5. **Re-evaluation on late certificates.** A write is held until its certificates arrive
   (today `PendingMaterialization`, `doc_worker.rs:1269`); it must also flip when a *revocation*
   arrives. The hub's CGKA-op path (`hub.rs:2207`) is the existing trigger shape.
6. **Relay sponsorship is unaffected** (put needs Relay of the connected peer only), but relays
   still must not decrypt; read-time filtering cannot run on a relay, so a relay serves everything
   and readers filter.

---

## 5. Hydration cost, from code paths only

Reading a document: `BigRepo::get_doc` (`lib.rs:751`) to `GetDocHandle` (`hub.rs:803`) to the
worker's `acquire_handle` (`doc_worker.rs:603`) to `take_or_load_transient_doc` (:937) to
`load_doc_snapshot` (:742). The worker is evicted after 3 s idle
(`runtime2/types.rs:11`, `hub.rs:3275`), so every cold read pays this, and AFW pays it
again for any doc it must publish (`publish_heads` :296).

### 5.1 Cost sites

| # | Site | Evidence | Cost |
|---|---|---|---|
| C1 | Tree: resident cache `get_cloned` **clones the whole `MinimizedSedimentree`** (the metadata tree); a miss loads all loose-commit and fragment metas from SQL (no blobs) | `native.rs:883-921` (clone at :889, load :896-909) | O(tree) copy per hydrate |
| C2 | `ensure_minimized` and `topsorted_blob_order` over the tree | `doc_worker.rs:748-751` | O(tree) |
| C3 | Ciphertext fetch: one SQL read per item, **loose commit and fragment tried separately**, then `blob().clone().into_contents()` copies the blob out of the `Blob` | `native.rs:1521-1550` (clone :1536, :1546); row decode `sedimentree.rs:538-557` (`Signed::try_decode`, `Blob::new`), `:1093` `try_from_trusted` | 1 SQL round trip + 1 copy per item |
| C4 | Decode of the DRISL envelope copies the ciphertext into owned `Vec`s | `encrypted_blob.rs:23-36`; `native.rs:1030`, `:1062` | 1 copy per item |
| C5 | Recovered-key fast path: another `ciphertext.clone()` (`native.rs:1032`), AEAD decrypt, `bincode::deserialize` of the `Envelope` (copies the plaintext into `Envelope.plaintext`, :1036) | `native.rs:1009-1042` | 2 copies + AEAD |
| C6 | Causal path (`try_causal_decrypt`): entrypoint decrypted **twice** (`native.rs:1098` directly, then again inside keyhive's `try_causal_decrypt_content`, `document.rs:~782` calls `try_decrypt_content`), and its `Envelope` deserialized **twice** (`native.rs:1128`, keyhive `document.rs:~785`); `try_decrypt_content_keyed` clones the ciphertext again (`document.rs:746`) | `native.rs:1044-1230` | double AEAD + double decode + 2 copies, all under `kh_doc.lock()` held across the awaits at :1097 and :1141 |
| C7 | `NativeCiphertextStore` is **built per call** (H5): `load_and_cache` tries `load_fragment` then `load_loose_commit` (2 SQL lookups) per ancestor per walk; `contains_content` loads **full blobs** only to test presence (`load_fragment` + `load_loose_commit` in a `tokio::join!`) | `native.rs:1089`; `:183-214`, `:216-270` | 2 SQL + full-blob transfer per ancestor, no cross-call cache |
| C8 | Keys are remembered into keyhive's in-memory `known_decryption_keys` map with no bound | `native.rs:1211-1218`; `document.rs:721` | memory grows with history |
| C9 | The worker's `plaintexts: HashMap<Vec<u8>,Vec<u8>>` holds **every decrypted change of the document at once**, then moves them into `pending` | `doc_worker.rs:767,777-840,858-883` | peak memory ∝ whole history (H4's "30 MB per drawer load") |
| C10 | Decompress + apply: `Automerge::new()` then `doc.load_incremental(&plaintext)` per change/bundle in a fixed-point loop; automerge decompresses each change chunk and applies its ops | `doc_worker.rs:304-330` (`load_incremental` :322) | O(changes) decompress + column decode + op apply; no bulk `load` |
| C11 | Remote arrival on a writable node: `reconcile_causal_coverage` hydrates even without a handle | `doc_worker.rs:1508,1523-1545` | a full hydrate per remote write batch |
| C12 | Writes also copy: `get_changes(&before_heads)` and `change.bytes().into_owned()` (`lib.rs:1627-1634`), `index_causal_ciphertext` **decodes the whole blob to read one hash** (`sedimentree.rs:513-535`), `stage_automerge_ingest` copies each change (`support.rs:~245`) | | write-side copies |
| C13 | `put_doc` path: `initial_content.save()` up to three times (`hub.rs:387,432,440`) | H9 | create-side |
| C14 | The cabinet read path wraps a *read* in `with_document` (which does `get_heads` twice) and runs the gate per datum, whose `get_all_at` rebuilds a clock from explicit heads per call ("costing time proportional to the document", `big_cabinet/doc/gate.rs:388-394`) | `big_cabinet/doc/read.rs:36-60` | cabinet-level, beyond big_repo |

Staleness note on the prod ledger's items: H2 ("every commit stores a full `doc.save()`") does not
match `lib.rs:1615-1634`, where each loose commit carries only its change bytes; and H4's N(N+1)/2
is already addressed by walking descendants first (`doc_worker.rs:757-776` comment). Both are
worth re-measuring before they are treated as open.

### 5.2 What a measurement needs

The harness exists: `src/big_node/e2e/costs.rs` (805 lines): a counting `GlobalAlloc` (:66),
`measure()` (:225), a `Table` (:290), the `long_test_cost_table`, run in release with
`BIG_NODE_COSTS_NOTES=200 cargo nextest run --release -p big_node --no-capture -E 'test(/costs::/)'`.
It counts allocations (deterministic) and reports wall time. For hydration it needs:

1. A **cold-hydrate scenario**: N docs times M commits, then boot a fresh `BigRepo` on the same
   storage (or wait out the 3 s TTL) so the worker, `recovered_keys` and the resident tree are
   cold; separate the cases "keys cached" vs "cold keyhive".
2. **Phase counters inside `load_doc_snapshot`**: the INSTR lines already exist
   (`doc_worker.rs:743-744`, the final `INSTR load_doc_snapshot` info line with `instr_cached`,
   `instr_causal`, `instr_covered`, `instr_walk`); summarize with `x/instr-summary.ts`. Add
   per-phase timers for SQL read, decode, AEAD, bincode, `load_incremental`.
3. **Bytes allocated per byte hydrated** (copy count) from the counting allocator, by size class,
   to confirm C3-C6.
4. Release wall vs CPU, `strace -c` for SQL round trips (`perf-investigation` skill), and the
   instruction-count tier from the `benchmarking` skill for CI.
5. The two other scenarios the prod ledger names: cold index build over N encrypted docs
   (W5) and a drawer-scroll read of thousands of datums (cabinet level, C14).

### 5.3 Candidate levers

| Lever | Targets | What it needs |
|---|---|---|
| L1 Longer-lived hydrated cache (bytes-bounded LRU instead of 3 s TTL) | C1-C10 on warm reads | memory budget; invalidation when another process writes (`data_version`); the bundle's validity/broken flags already model staleness |
| L2 Persisted plaintext snapshot per `(doc, heads)` (`doc.save()`), loaded with `Automerge::load` | C3-C10 | encryption at rest under a local key (`secret_blobs` has the DEK machinery); invalidation on revocation (whiteout); recomputation for remote merges |
| L3 Materialized datum projection `(doc, heads)` written in the commit transaction | C14 and cold-index builds | see 5.4 |
| L4 Single decrypt+decode of the entrypoint | C6 | a keyhive API taking an already-decrypted entrypoint (we own `../keyhive`); bincode `Envelope` goes away with Keyline anyway |
| L5 One `CiphertextStore` per hydrate, existence queries instead of blob loads, one SQL for both kinds | C7 | `NativeCiphertextStore` lifetime change; `list_commit_ids`/`contains` queries (exist: `Storage::list_commit_ids`) |
| L6 Cheap blob handoff (`Arc<[u8]>` or take-by-value) | C3-C5 | a subduction `Blob` API change (cheap clone), or reading straight into the decode buffer |
| L7 Stop decoding to index | C12 | pass `pcs_update_op_hash` from the encrypt site into `insert_commit_rows` |
| L8 Batch persist (one transaction for N commits and their CGKA ops) | section 2 | `store_commits_batch` exists upstream; keyhive staging for the ops |
| L9 Parallel decrypt | C5-C6 | breaks the single-threaded goal and `kh_doc.lock()` is held across the walk; native-only |
| L10 Hydrate the doc from the fragment bundle only for cold docs; keep loose commits incremental | C9-C10 | sedimentree fragmentation depth tuning; fragments are already automerge bundles (`support.rs:213-259`) |

### 5.4 A `(doc, heads)` datum projection written in the commit's SQL transaction: what makes it hard

1. **Remote writes cannot be projected in their commit transaction.** Subduction stores the
   ciphertext (R2) before anyone decrypts; decryption needs keyhive/CGKA state that may not have
   arrived (`PendingMaterialization`, `doc_worker.rs:1269`). So there are two writers of the same
   table: the local commit (synchronous) and a worker for everything else. The key must make the
   second idempotent against the first.
2. **Which heads?** The projection key is the *automerge* heads of the merged document, but the
   commit transaction knows only the sedimentree heads, and the two differ on purpose when
   key-only checkpoints exist (`doc_worker.rs:~1085-1092`; the "head-divergence flake" note on
   `head_state`, :1315). A local write is made at base heads B on a document whose merged heads
   are H; the post-write heads include everything the node has merged. Only a hydrated doc (or a
   maintained op index) knows them, so the writer needs the current merged state at commit time.
3. **Two writers in different processes/transactions** each compute from their own base. Rows form a
   DAG of head sets; "current" needs a compare-and-set against the true merged heads, i.e. an
   explicit current-pointer row updated in the transaction, plus a rule when heads diverge.
4. **The schema is the cabinet's, not big_repo's.** What a "datum value" is (signatures, `dmeta`
   with lists, CID of the native encoding) is defined in `big_cabinet_core`. big_repo's commit
   would have to call a cabinet-supplied projection function inside its transaction, or the datum
   face moves into the cabinet and uses a big_repo "batch of rows + commits in one transaction"
   primitive. The second is the cleaner layering.
5. **Authorization state in the key** (section 4.2 item 3), and the revocation/whiteout rebuild.
6. **Plaintext at rest.** The ciphertext is what relays hold; a plaintext projection is only
   legitimate on nodes that can already decrypt and must not exist on a relay or for
   `partially_decrypted` docs (`doc_worker.rs` `partially_decrypted`; heads of the decryptable
   subset only).
7. **Write-lock length.** SQLite has a single writer; computing the projection inside
   `BEGIN IMMEDIATE` lengthens the lock. It must be computed before the transaction and passed in,
   which requires the base to be known before BEGIN, which is item 3 again.
8. **Reads that are not datum-shaped.** `BigDocHandle::with_document_read`/`hydrate_path_at_heads`
   have external callers (big_cabinet, big_node, daybook_core, rt, tables); a projection serves
   only the cabinet's datum face.
9. **A first build is still a full hydrate** (the cold index build in W5). The projection fixes
   steady state, not backfill; and a schema change in a datum type (`schema_compat`) forces a
   rebuild.
10. **Historical reads.** The docs service reads `At::Heads` (`doc.rs:478`, `read.rs`, `list.rs:45`
    uses `fork_at`); a projection of current state does not serve them.

Note that the cabinet already has a *membership/version* projection of datums:
`big_cabinet/index/datum_set.rs` stores `(doc, datum_key, doc_heads, datum_heads, clock)` fed from
the frontier stream (tables `big_cabinet_datum_set_docs/entries`,
`index/datum_set/sqlite/migrations/001_init.sql`). It does **not** store values; reads still hydrate.

---

## 6. Cabinet's actual automerge usage: scoping a key-value datum face

Question: `big_repo::runtime` offers a document face (the live automerge object) and a datum face
(KV-shaped); reads come from a projection keyed `(doc, heads)` written in the commit transaction;
writes are a batch of key to value puts/deletes across N docs in one transaction.

### 6.1 Who touches automerge, and how

Direct automerge access via `BigDocHandle` exists in **two places only**:

1. The cabinet docs service: `big_cabinet/doc.rs` (`handle` :465, `present_keys` :476 uses
   `get_at`/`map_range_at`), `doc/{read 126, write 182, pipeline 570, merge 139, branch 252,
   create 157, list 81, inspect 204, gate 428, claim_history 797}.rs`, and
   `big_cabinet_core/{dmeta/storage.rs 675, dmeta/native.rs 401, datum/codec.rs 1017 +
   codec/{target,walk,validation}.rs, datum/lexicon.rs}` which hold the storage codec.
2. The cabinet datum-set index: `big_cabinet/index/datum_set.rs` (1469): `with_document`
   at :959 and :1028; it diffs `get_changes(old_heads)` and decodes every op with
   `change.decode().operations` (:732-775), classifying by object path
   (`parents_at(..).path()` :751).

Everyone else goes through the docs protocol and sees only opaque `ChangeHash` tokens:
**big_blobs** (`documents.rs` uses `ReadDatums`/`WriteDatums` with `WriteMode::IfDocUnchanged`,
`:381`; `retention.rs:617`; `workers.rs:435` only watches `AutomergeFrontierEvent`),
**big_nodule** (only boots `BigRepo`; `e2e/schemas.rs:155` is a schema fixture), the cabinet's
own `datum_store.rs` client (`WriteMode::AtHeads`, `:415`) and the drawer service (all writes via
`WriteMode::AtCurrent`, `drawer.rs:733`, `drawer/create.rs:113`, `big_cartridges/registry.rs:990`).
`big_blobs/permissions.rs:153-237` uses raw automerge in a test fixture only. (daybook_core is
the legacy app and also uses `with_document_read`/`hydrate_path_at_heads`; it is outside this
question.)

Document layout (`big_cabinet/doc/pipeline.rs:119-260`): `ROOT["datums"]` is a map; each datum key
is a member holding the value; one reserved member `org.example.daybook.dmeta/main`
(`gate.rs:~47`) holds dmeta: `datums` (per-key metadata including a **`signatures` list**,
`updatedAt`/`deletedAt` lists), `docUuids`/`datumUuids` alias binding maps, and `actors` (each with a
`createdAt` list) (`dmeta/storage.rs:130-190,277-330,383-460,596-662`).

APIs in production code (not tests):

| Operation | Where | Notes |
|---|---|---|
| `transaction_at(PatchLog::null(), &base)`, `commit_with(message=command id)`, `rollback` | `write.rs:133-159`, `read.rs:73` (a read pinned at heads), `datum_set.rs` projection | every datum write is at explicit base heads; read-at-heads goes through a transaction because automerge offers no other pinned read (`datum_set.rs:1024-1027` comment) |
| `set_actor` | `write.rs:149` (actor derived per node and doc) | a per-actor `seq` is implied |
| Map `put`/`put_object`/`insert`/`delete`, `get_all` (conflicts), `map_range` | `pipeline.rs:125-152`, `dmeta/storage.rs` throughout | `ensure_object` creates maps and lists |
| Lists: `insert_object`, `insert`, `delete`, `length_at` | `dmeta/storage.rs:596-662` (signatures, timestamps), `claim_history.rs:494` | dmeta lists; also `x-automerge="list"` on one datum field |
| `get_all_at` / `get_at` / `map_range_at` / `list_range_at` / `length_at` | `gate.rs:98-107,398-420`, `claim_history.rs:478-779`, `inspect.rs:147`, `doc.rs:478` | conflict-aware historical reads |
| `get_changes`, `get_change_by_hash`, `get_change_meta_by_hash` (`max_op`), `get_heads`, `get_missing_deps` | `gate.rs:378-386` (`datum_version`), `merge.rs:86-89`, `datum_set.rs:732,958` | a datum's **version is a set of change hashes plus a Lamport clock**, not a revision number |
| `fork_at`, `merge` | `branch.rs:71,197`, `merge.rs:61,94`, `list.rs:45` | document-level CRDT operations |
| `parents_at(...).path()`, `change.decode().operations` | `datum_set.rs:732-775` | change-level op decoding already in production |
| Text, counters, marks | codec supports them (`datum/codec/target.rs:162-188,340-370`, `dmeta/native.rs:236-246`) | **declared by no production schema**: the 54 `#[macros::datum]` types in production crates are records; the only automerge storage marker is `x-automerge="list"` on `Blob.inline` (`big_blobs_core/datum.rs:16`). Text/Counter appear in codec tests and `big_nodule/e2e/schemas.rs:187` only |

Datum shapes (all KV/record-shaped): blobs (`Blob`, `BlobPin`, `Representation`,
`big_blobs_core/datum.rs`), drawer docs and rosters (`Drawer`, `DrawerRoster`, `DrawerDocEntry`,
`DrawerChildEntry`, `DrawerMetaDoc`, `KnownDrawerEntry`, `DrawerSuccessor`,
`big_cabinet_core/drawer.rs:25-417`), dmeta, cartridges, nodule config (`big_nodule_core/config.rs`).

### 6.2 What is KV-shaped and what needs CRDT semantics

| Class | Evidence | Share |
|---|---|---|
| Plain map-of-values: a datum is a JSON record of scalars and nested maps, written whole-value with per-field diff against the base (`reconcile_json_atomic`, `target.rs:101-`), read by `hydrate_value` | all 54 production types | the **datum payload itself**, effectively all of it |
| KV-shaped but with a signature protocol on top: each write also rewrites the datum's metadata (`signatures`, `updatedAt`, alias bindings, actor binding) in the same change, signed over the CID of the native value | `pipeline.rs:179-260` | every write; the *metadata is not KV in storage* (lists) but could be, by layout |
| Needs the change DAG: datum version = introducing change hashes + `max_op` clock; `IfDatumsUnchanged` compares them; the gate reconstructs claims at "introduction" heads | `gate.rs:1-34,378-386`, `claim_history.rs`, `pipeline.rs:343-359` | verification and conflict detection; an automerge **change exists per write** in any design that keeps `ChangeHash` as the version |
| Needs conflict surfacing: concurrent writers to one slot yield several current signatures and values; the gate reads every conflicting envelope (`get_all_at`) and reports all authors; whole-datum LWW by op id decides the visible value. The docs service itself offers no read of conflicted values (`gate.rs:19-22`) | `gate.rs:84-113,398-420` | needed for correctness of verification, not exposed to users |
| Genuinely collaborative CRDT: text, lists of independent elements, counters, marks | codec support only; no production schema; `Vec<T>` fields (5 in the drawer/blobs/cartridges/nodule types) are lists whose concurrent inserts would merge | **none required by a production datum today**; dmeta's own lists are replaced wholesale |
| Document-level: `fork_at` (branch), `merge`, history reads at arbitrary heads | `branch.rs`, `merge.rs`, `list.rs:45`, `At::Heads` | **must stay on the document face**. Merge brings the source's history in unexamined |

Conclusion: the *payload* is KV; the *machinery around it* (versions as change hashes, signatures
in lists, conflict-aware gate, branch/merge, historical reads) is not. A datum face can serve
current-state reads, `AtCurrent`/`IfDocUnchanged`/`IfDatumsUnchanged` writes, and listings.
`AtHeads` writes (`datum_store.rs:415`, used by the cabinet's datum-store client) and
`At::Heads` reads need the document face or a hydrate fallback.

### 6.3 Can a datum write skip hydration?

Version: automerge **0.11.0** from crates.io (`Cargo.toml:287`, `Cargo.lock:1125`); a commented-out
git "fragments" branch override exists (`Cargo.toml:410`); autosurgeon is a fork
(`Cargo.toml:397`).

What a change must contain (from `automerge-0.11.0/src/legacy/mod.rs:295-350`,
`change.rs:201-221`): `Change::from(ExpandedChange)` builds the binary change from
`ExpandedChange { operations: Vec<Op>, actor_id, hash: Option, seq, start_op: NonZeroU64, time,
message, deps: Vec<ChangeHash>, extra_bytes }`, and `Op { action: OpType, obj: ObjectId, key: Key,
pred: SortedVec<OpId>, insert: bool }`. **Every field is `pub`**, `OpId::new(counter, &ActorId)`
is `pub`, `Change` is re-exported at the crate root (`lib.rs:298,306`), and
`Automerge::apply_changes` / `load_incremental` (`automerge.rs:927,997`) ingest it. The conversion
panics only on out-of-order preds, which `SortedVec` prevents. Production code already uses the
inverse direction, `Change::decode()` (`datum_set.rs:735`), and builds `ObjId::Id(counter, actor, 0)`
from legacy ids (`datum_set.rs:751`).

What the writer must know without a loaded doc:

| Needed | Source today | In a projection |
|---|---|---|
| `deps` = current heads | `get_heads` | `(doc, heads)` row: yes |
| `start_op` > max op of all deps | `get_change_meta_by_hash(..).max_op` (`gate.rs:381`) | store `max_op` for current heads |
| `seq` and actor for the writing actor | the doc's per-actor change count | store last `seq` per actor (the actor is derived per node and doc, `write.rs:149`) |
| `obj` ids: the op ID of `datums` and of every nested map/list the write touches | `get_all` returns `(Value, ObjId)` (public) | store, per datum, the object ids of its subtree |
| `pred` for each put/delete: the op IDs of **all currently visible ops at that key, including conflicting ones** | `get_all` / `map_range` return value op ids | store, per object and key, the visible op id set |
| list element ids for deletes inside lists (dmeta signature/timestamp lists, `Vec` fields) | `list_range`, element ids | store per list; inserts at the head need none |

So the projection would hold an **op-id index of the live state** (obj, key to visible op ids), in
addition to values. It can be maintained *without loading the document*: decode each applied
change with `Change::decode()` and update `visible(obj, key) = ops not named in a later op's pred`
(causal order is given by the sedimentree topsort). For map keys, scalars, nested-map creation and
deletes this is exact. Counters: an increment's pred is the counter's put op id (also tracked).
Lists and text need element-order state (the sequence tree), so those are **not** feasible without
either storing the sequence or hydrating.

Verdict:

- **Feasible with the public API** for writes made at *current* heads consisting of map puts,
  nested-map puts, deletes, and (with extra tracking) counter increments, provided the projection
  stores `(heads, max_op, per-actor seq, obj ids, visible op ids)`. Evidence: public fields and
  `From<ExpandedChange> for Change` above; no `unsafe`, internals or fork needed.
- **Needs a fork or hydration** for lists and text edits (element ids) and for any write at
  historical heads (`AtHeads`, `transaction_at(base != current)`), because pred sets must be those
  visible at the base.
- **Unverified (no code was run):** (a) whether `Automerge::apply_changes` validates `obj`/`pred`
  against the doc or silently applies a malformed op (a wrong pred would not be caught at
  construction and could diverge replicas); (b) byte-equality of a hand-built change with one
  produced by `Transaction::commit` (matters only if two nodes derive the same change). A
  round-trip unit test in `big_cabinet_core` is the first thing to write: build the change from the
  projection and from a transaction on the same doc, apply both to fresh docs, and compare heads
  and `save()` bytes. The AGENTS.md guidance applies: write the test before the design.
- **dmeta's lists are the practical obstacle**: every datum write replaces `signatures`
  (`storage.rs:596-662`: delete old elements, insert a new map), so a no-hydrate write must
  delete the existing signature list elements by element id. Re-laying dmeta (per-datum scalar
  `signature` fields instead of a list, `updatedAt` as a scalar) removes the need for list element
  ids entirely and is allowed (no compatibility, no installs), but it changes the gate's
  "introductions of the signatures currently covering it" model, which relies on a list so that
  concurrent signers both persist (`gate.rs:1-34`). That is a cabinet design decision, not a
  runtime one.
- The cabinet signs over the CID of the *native value read back after the mutation*
  (`pipeline.rs:196-213`), so the value bytes are computed on the writer; no hydration is needed
  for that if the value is known (it is: it is the write's own input merged with the stored value
  for per-field diffs, which needs the stored subtree, hence the projection holds values too).

### 6.4 What the cabinet's write machinery would shrink to

Today:

| Piece | Size | Exists because |
|---|---|---|
| `Failure::{Refused, Ambiguous}` | `pipeline.rs:30-47`, `write.rs:164-165` | memory is ahead of disk: "the change may already be committed in memory while its persistence failed" |
| Command rows `pending to committed to done` with request digest | `doc/commands.rs` (276), `pipeline.rs:60-80` (`replay`) | idempotent retry **and** crash recovery |
| Boot pass `recover` / `recover_branch` | `pipeline.rs:371-570` (~200 lines) | read the outcome off the document: the command id is the change message (`write.rs:155`); a merge happened iff the target holds the source heads |
| Two-pass write (dry-run staging then commit, condition checked twice) | `write.rs:108-160`, `pipeline.rs:333` | refusals must surface before signing; the in-memory doc can move between passes |
| Create via reservation | `doc/create.rs`, `lib.rs:947-1013`, `hub.rs:342-470` | five durable steps (reservation, keyhive doc, events, sedimentree, delete reservation) |
| Drawer op ledger | `drawer/ledger.rs` (571, tests from :400), 7 `Op` variants (:36-87), `resume_*` per op (`drawer.rs:1067-1081`), 12 non-test `crash_at` points (`CrashPoint` :99-120 lists 8), `add_doc.rs:150-262` | an op spans roster datums in several drawer docs plus keyhive grants; `RosterWritten` ("the projection row never followed"), `RosterRemoved` ("the Keyhive grant was never revoked"), `DocGranted` |
| Revoke-then-grant narrowing | `add_doc.rs:~140-160` | no atomic "change access" |

Under a datum face with N-doc atomic commit (commit rows + roster datums + keyhive grants in one
SQL transaction, which needs the SQL-backed Keyline and staged CGKA):

- `Failure::Ambiguous` disappears: a failure is atomic. `Refused` is the only class.
- The command row shrinks to an **idempotency table** `(command, request digest, receipt)` written
  in the commit transaction. No `pending/committed` states, no boot pass, no change-message
  convention, no `recover*`. A retry either finds the receipt or finds nothing and runs again.
  (`CommandInFlight` remains only for concurrent duplicates in one process.)
- The two-pass write collapses to read the projection, check the condition as a SQL
  compare-and-set inside the transaction (replacing the in-memory re-check), sign, commit.
- Create becomes one transaction (allocate id, keyhive doc, events, sedimentree, initial datums);
  `allocate_id`/`abandon_allocation`/reservation rows go.
- Drawer ops (`AddDoc`, `RemoveDoc`, `AddChild`, `RemoveChild`, `Invite`, `Revoke`, `Create*`)
  become one transaction each: grant + roster entry in every affected drawer doc. The resumable
  saga, `Op` payloads, `CrashPoint`s and `resume_*` functions go; so does the revoke-then-grant
  window. What stays: the receipt/idempotency row; the post-commit *wait* for keyhive
  reconciliation (`add_doc.rs:~165`, `grant_doc_access` awaits derived state), which is a read of
  eventually-consistent derived state and not a saga step; and capability/authorization checks.
- `branch` and `merge` stay on the **document face** (`fork_at`, `merge`, history reads). Branch
  is create-with-initial-content plus a backlink write; merge brings foreign history unexamined
  and re-encrypts under the target's key, so it is not a datum op. Their command rows and recovery
  (`recover_branch`, `Detail::{Branch, Merge}`) remain, though they too can lose the
  Ambiguous class if their storage step is one transaction.

Caveats: (a) all of this requires the same prerequisites as section 2.3 (SQL-backed Keyline and
CGKA state; staged encrypt), without which the datum face would still leave keyhive events in
separate transactions; (b) the datum face must also emit the change that peers see (the
no-hydrate change builder of 6.3, or a hydrate), since remote peers expect automerge changes in
the sedimentree; (c) the gate/verification half of the cabinet (`gate.rs`, `claim_history.rs`)
still needs history for *remote* writes and is unaffected.

---

## 7. Open questions for the operator

1. **Atomicity scope.** Is "one SQL transaction for a local multi-doc write" meant to include
   keyhive state (CGKA ops, secrets, delegations) from day one, or may the first cut leave keyhive
   in its own transactions behind a durable intent row? Everything in section 2 turns on this.
2. **Keyhive archives as files.** Archives live on disk, DEKs in the OS keyring or files
   (`keyhive_storage.rs:886-899`), and the keyhive graph is in memory. For "one SQLite database as
   the coordination point", do archives move into SQL (they are compacted snapshots of the event
   log), and does the in-memory graph stay as a cache of the SQL Keyline?
3. **Remote content and the doc worker.** Remote writes already route to a doc worker
   (`hub.rs:2309-2358`), contrary to the Decisions bullet. Do you want remote content to stop
   hydrating on arrival (so `reconcile_causal_coverage`'s checkpoint minting, `doc_worker.rs:1508`,
   moves to a separate scheduled task), or is eager coverage on writable nodes intended?
4. **Propagation of local commits.** Local commits propagate through big_sync (a part revision
   triggers `sync_obj`), not through subduction push; fragments push. Keep this, or push commits at
   commit time and let big_sync reconcile? It decides whether the part-store write is part of the
   commit contract.
5. **AFW's fate.** Should the automerge-frontier scope survive (as an asynchronous projection of
   hydrated heads, ADR 024's change stream) or be replaced by a projection written in the commit
   transaction? The two heads notions differ with checkpoints (section 5.4 item 2); which is the
   public one?
6. **Who is the "author" for Keyline's read-time check?** The subduction signer is the node, the
   cabinet signs per actor in dmeta. Should the runtime filter by node signer, or leave per-datum
   authorship entirely to the cabinet gate?
7. **`Public` replacement.** Six big_repo tests and two daybook_core sites depend on the `Public`
   agent. Do we adopt the upstream "app-public" pattern (reader principal with a shipped secret)
   now, or only delete `Public` and rewrite those tests around explicit principals?
8. **Wire and archive compatibility with the Keyline subduction.** Moving to upstream
   `subduction_keyhive` (`SUK\x01`) breaks the wire with our fork. Do we wait for upstream to
   release, carry our own port, or rebase the fork onto `keyline-take-2`? (The PR text was not
   readable here; please confirm the intended review state of #342.)
9. **`AtHeads` writes and `At::Heads` reads.** They need the document face. Is it acceptable that
   the datum face rejects or falls back to hydration for them? Who uses `AtHeads` besides the
   cabinet's `datum_store.rs:415` client?
10. **dmeta layout.** Replace the `signatures` list with scalar fields to allow no-hydrate writes
    (6.3)? That changes the concurrent-signer semantics the gate relies on.
11. **Datum projection placement.** Does the projection live in big_repo (a callback inside the
    commit transaction) or in the cabinet on top of a big_repo "N docs of commits plus rows in one
    transaction" primitive (section 5.4 item 4 recommends the latter)?
12. **Quadratic and stale H items.** H2 and the N(N+1)/2 half of H4 look stale against the code
    (section 5.1 note). Re-measure before the dispositions are filled, or fix first?
13. **Part-store schema in big_repo migrations.** `001_init.sql` carries big_sync's schema. When the
    part store moves to `big_automata_sqlite`, whose migrations own it, and how do the three
    scopes share one database?
14. **Test strategy.** 28k lines of end-to-end tests over real iroh/subduction. Do you want the
    sans-IO `runtime` verified by DST plus a trimmed conformance subset of these tiers, with the
    rest deleted as the machines are ported?
15. **Runtime shape evidence.** The only `DocIo` implementations are `NativeBigRepoIo` and two test
    fakes, all `Sendable` (`native.rs:451`, `doc_worker/tests.rs:251,454`); `doc_worker.rs:67,197`
    and `types.rs:323,574` use tokio types directly. Confirms the lead's suspicion that runtime2
    is not single-threaded-capable today; do you want the `Local` form proven (a wasm build of the
    worker with a non-Send fake) before the rewrite?
## 8. The public facade: `BigRepo` against `BigHive` (2026-11-28)

Every public item of `src/big_repo/lib.rs` (and what it re-exports), against `src/big_hive/facade.rs`,
`facade/{net,content,edit,directory}.rs`, `ServingNode`/`NodeEphemeral` (`facade/net.rs`), and
`big_hive_iroh`. **`big_hive_iroh` is not in the base tree**: it is one commit on
`stack/automata-77-hive-iroh` (`2fc19879`, `git show` of `src/big_hive_iroh/lib.rs`), cited here as
`77:big_hive_iroh/lib.rs:line`; `big_automata_iroh` is the part-store service half
(`src/big_automata_iroh/{client,serve}.rs`).

Columns: old item (`lib.rs:line`); the old semantics (what it guarantees, what it waits for); the
big_hive equivalent; what changed; status; live users. Status words: `ported`, `ported-changed`,
`replaced-by`, `dropped` (an operator-accepted ADR or design sentence is cited), `dropped-unapproved`
(no operator decision found; the lines searched are named), `missing` (no equivalent, no decision).
"Users" are production sites found with `rg -w` outside `big_repo`, `big_hive` and `big_hive_web`,
excluding files under `tests/`, `e2e/`, `test2/`, `test_support`, `examples/`; inline `#[cfg(test)]`
modules are not separated, so a hit can still be a test. `cab` = big_cabinet, `node` = big_node,
`blobs` = big_blobs, `day` = daybook_core (legacy), `cli` = day_cli (reaches the repo only through
`big_node::Config` at `day_cli/context.rs:480-488`). `big_hive_web` is the only crate that depends on
`big_hive` (`big_hive_web/Cargo.toml:14`); **nothing else in the tree consumes big_hive yet**, so
every "missing" row below is a gap a migration of `big_cabinet`/`big_node` would hit.

Decision sources used, all read in this lane: **ADR064** = `docs/adrs/2026-11-28-big-hive-architecture-from-runtime2.md`
(Status line 3: "Accepted (operator, 2026-11-28), recording decisions of 2026-11-26 to 2026-11-27");
**ADR069** = `docs/adrs/2026-11-28-verification-strategy-for-big-automata-and-big-hive.md` (accepted
2026-11-28, decisions of 2026-11-17 and 2026-11-27); **ADR065** (write model); **ADR063** (frontier
part store); **INV** = `docs/scratch/big-hive-runtime-inventory.md` and **RT** =
`docs/scratch/big-hive-runtime.md`, which are lane-authored research ("Owner: the automata lane",
`inventory:7`), not operator decisions on their own.

### 8.1 Lifecycle, configuration, storage

| # | Old item | Old semantics (guarantees; waits for) | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F1 | `BigRepo`, `SharedBigRepo` (`lib.rs:304,343`) | The one object an app holds; `Clone` via `Arc`; owns runtime2, keyhive handle, three SQLite part-store scopes, change manager | `BigHive<D: SqliteDb>` (`facade.rs:347`) | Generic over the database; a second doc handle is `get_doc`, not `Clone`; opening starts no network (`facade.rs:20-23`, `net.rs:7-12`) | `ported-changed` | cab `peer_net.rs`, `doc.rs`; node `lib.rs:510`; blobs; day `repo.rs`; cli via node |
| F2 | `BigRepo::boot(Config) -> Res<(Arc, BigRepoStopToken)>` (`lib.rs:353`) | Builds stores, restores keyhive from archive or creates it, spawns runtime2 and the change manager; returns `Err` on storage faults; returns when spawned (it does not wait for peers or materialization) | `BigHive::open(&E: Embedder, Config) -> Arc<Self>` (`facade.rs:391`) | A database fault or a KEK that does not open what is stored is a **panic** (`facade.rs:386-390`), not an `Err`; the identity is made in one transaction (`facade.rs:893`); opening over a used database is a restart (resumes the Hub's saved feed cursor, `facade.rs:46-47`) | `ported-changed` | node `lib.rs:510`; cab `index.rs:122` (test boot); day; blobs |
| F3 | `BigRepoStopToken::stop` (`lib.rs:1502`) | Aborts connection tasks (5 s), stops runtime (5 s), stops change manager, detaches the keyhive listener cell; best-effort on the connection tasks (`let _res`) | `BigHive::shutdown(self: Arc<Self>)` (`facade.rs:588`) | No timeouts; reverse construction order; **panics** if any loop trapped or if any handle/node still holds the hive (`facade.rs:590-606`) instead of waiting; every `BigDocHandle` and `ServingNode` must be dropped/shut down first | `ported-changed` | node `lib.rs:842`; cab `index.rs:102`; blobs; day |
| F4 | `Config` (`lib.rs:213`) | Seed, `Storage`, `scope_key`, `hidden_parts`, three worker group scopes, test flag | `Config` (`facade.rs:198`): `identity_seed`, `hub`, `coordinator`, `keyhive`, `backoff`, `actor_base` | `node_identity_seed` becomes `identity_seed` and no longer derives the network identity (a node is started with `serve`); `actor_base` is new (the cabinet's actor naming, `facade.rs:210-219`) | `ported-changed` | cli `context.rs:480`; node `lib.rs`; cab; blobs; day |
| F4a | `Config::scope_key` (`lib.rs:218`) | Isolates several repos sharing one SQLite database (`test.rs:3877 repos_with_distinct_scope_keys_share_a_database`); names walker namespaces (`big-node-pr.md:98`) | none: one hive per database; `migrations()` (`facade.rs:373`) are unscoped | no multi-tenancy in one database; consumers that derive state keys from `scope_key` (`big_blobs::workers::WorkerConfig.scope_key`, `adrs/2026-11-04-what-a-node-is.md:195`) have nothing to derive from | `dropped-unapproved` (searched `docs/adrs`, `docs/scratch/big-hive-*.md`, `big-hive-design.md`: no sentence) | cli `context.rs:484` (`"day".into()`); node; blobs; cab |
| F4b | `Config::hidden_parts` (`lib.rs:219`) | Parts the host store never advertises or replays (day_cli passes an empty set; `/seds` in stress) | none (`rg hidden big_hive`: 0 hits outside comments) | there is no peer-visible part list to filter: parts are granted by Keyline (`facade/content.rs:8-26`). Corrected 2026-11-28: `hidden_parts` is **not dead in the old big_repo**: `BigRepo::boot` passes it into the host part store (`lib.rs:371`, `HostPartStoreConfig`), the store keeps it (`store/sqlite.rs:403`) and uses it to drop hidden parts from what it advertises and to refuse replay and bucket pages of them (`store/sqlite/parts_cursors.rs:25,205,295`; a unit test hides one, `store/sqlite/tests.rs:219-228`). **Every production caller passes an empty set** (`day_cli/context.rs:484`, `big_node`, `big_cabinet`, `big_blobs` and the test rigs: `Default::default()`); only the old stress hid `/seds` | `dropped-unapproved` (no decision found; the old stress hid `/seds`, `test2/stress.rs:526`) | cli `context.rs:485`; node |
| F4c | `automerge_frontier_group_scope`, `causal_checkpoint_group_scope`, `group_part_group_scope` (`lib.rs:221-227`), `WorkerGroupScope`, `GroupScopeController/Handle`, `set_automerge_frontier_group_scope` (`lib.rs:615`) | Which groups' documents each singleton worker processes; a relay grows/shrinks its scope at runtime | `Config::heads_scope: GroupScope` (`facade.rs:272`), `BigHive::set_heads_scope` / `heads_scope` (`facade.rs:815,822`), `GroupScope::{All, Parts}` (`scope.rs:90`); the checkpoint and group-part scopes are gone with their workers | ADR064 §4 (`:65-72`) drops the three workers; the **frontier** scope is kept: a node materializes and publishes automerge heads only for the group parts in its scope, and a change of scope is every document's epoch move plus a retraction (`8bd5e632`; ADR 063 decision 7). Corrected 2026-11-28: this row said "no scope knob remains" and `dropped` | `ported-changed` (frontier scope only; the other two `dropped`, ADR064 `:65-72`) | cli `context.rs:486-488` (defaults); day `blobs/encryption_worker.rs:873` (only real use) |
| F4d | `Config::keyhive_change_notifs` (`lib.rs:232`, `cfg(test)`) | Unwires the per-connection `SubscribeKeyhiveChanges` subscription so tests can hold a stale membership view | none | test seam | `dropped` (ADR069 `:69`, ADR064 `:132`: test seams not ported) | tests only |
| F5 | `Storage`, `Storage::memory`, `Storage::in_directory`, `KeyhiveStorage`, `KeyhiveFiles` (`lib.rs:240,259,272,296`; `keyhive_files.rs`) | The composition root opens the database and keyhive archive dir; archives are files, DEKs from keyring or 0600 files | `Embedder { db, keks, clock }` (`facade.rs:183-196`); keyhive state is rows (`keyhive_sqlite`) | the hive never sees a path; secrets are the embedder's `KekSource`; `big_node::Bindings::in_directory` (`big_node/lib.rs:166-181`) still builds `big_repo::Storage` | `replaced-by` | node `lib.rs:174`; blobs; cab; cli |
| F6 | `local_peer_id() -> PeerKey` (`lib.rs:604`) | The subduction/keyhive identity (one seed) | none: `local_peer_id` is gone. A hive has no single identity: `BigHive::individuals()` (`facade.rs:944`) lists the individuals it acts as and `ServingNode::individual()` (`facade/net.rs:1575`) is the one a serving node runs as (its peer id, by ADR 066 decision 2) | the old one-seed identity is now per individual (ADR 066, `833fe198`); a caller names the individual it acts as (`by`) and gets a node's identity from the node. Corrected 2026-11-28: this row named `local_peer_id() -> Identifier`, which no longer exists (only a test helper, `e2e/nodes.rs:159`) | `replaced-by` | blobs `workers.rs:190`; cab `peer_net.rs:133`; node `peers.rs:347`; day |
| F7 | `keyhive() -> &BigKeyhiveHandle` (`lib.rs:619`) | Direct handle on the in-memory keyhive: `agents_for_membered`, `membered_for_agent`, `get_group`, `agent_access_on`, `clone_keyhive` | `agent_access_on` (`net.rs:1031`), `keyhive_events_for` (`facade.rs:643`), `local_keyhive_contact_card` (`net.rs:1006`) | no handle; only effective-power and event-hash observables are public. No "list the agents of a document", "list the groups an agent is in" or "does this group exist" | `missing` | blobs `permissions.rs:28` (`agents_for_membered`); node `peers/policy.rs:122-123` (`membered_for_agent`), `peers.rs:839` (`groups_with_member`); cab `drawer/principal.rs`; day |
| F8 | `BigRepoSyncBackend`, `BigRepo::BACKEND_ID` (`lib.rs:124,346`; `backend.rs`) | The `big_sync::SyncBackend` an embedder registers with its big_sync worker; per-object sync task | `HiveSync`/`PeerBackend` (`sync/backend.rs`), wired inside `serve` (`facade/content.rs:253`) | not an embedder surface; see section 9 for the semantics | `replaced-by` | node `peers.rs:48`; cab `peer_net.rs:12`; day `sync.rs:326` |
| F9 | `shared_part_store() -> SharedPartStore` (`lib.rs:403`) | The main-scope part store (`Arc<dyn HostPartStore>`) every big_sync consumer must share, with authority-derived membership | `ServingNode::part_store() -> SqlitePartStore<D>` (`net.rs:1311`) | needs a started node; the type is `big_automata_sqlite::SqlitePartStore`, not `big_sync::HostPartStore`; its only stated use is binding the RPC server (`net.rs:1305-1310`) | `replaced-by` | node `peers.rs:366`; cab `peer_net.rs:65`; day `repo.rs:470` |
| F10 | `frontier_part_store()` (`lib.rs:409`) | Local-only scope of automerge-heads payloads; never registered with the RPC server | `BigHive::frontier_part_store()` (`facade.rs:563`), `frontier_part(group)` (`facade.rs:569`) | one frontier object per group part its document is in, in `frontier_part(group)`; nobody is granted it (executor law 6) | `ported-changed` | blobs `workers.rs:332`; cab `index/datum_set.rs:1048`; day `rt.rs:373` |
| F11 | `derived_part_store()` (`lib.rs:415`) | Local-only scope for consumer-derived non-document objects (daybook's processor runlog) | none | no accessor; a consumer would open its own `SqlitePartStore` scope on the embedder's database | `dropped` (daybook-only users; ADR064 `:132` "Daybook is legacy and ignored"; no item-specific decision) | day `rt.rs:705` (13 sites) |
| F12 | `database() -> Database` (`lib.rs:422`) | Hands consumers the repo's SQLite context for their own scopes | `Embedder::db()` (`facade.rs:186`): the embedder already owns it | n/a | `replaced-by` | node `peers/access.rs:56`; blobs `permissions.rs:66` |
| F13 | `big_sync_store_snapshot()` (`lib.rs:426`, `test-support`) | Test dump of the part store plus counts of CGKA secrets | none | test diagnostic | `dropped` (ADR069 `:69`: seams not ported) | day tests only |

### 8.2 Keyhive and membership

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F14 | `get_group_by_id([u8;32]) -> Option<BigKeyhiveGroup>` (`lib.rs:623`) | Resolves a persisted group; `None` if keyhive does not know it (the caller needs this to refuse a forged id) | `GroupId` is the argument everywhere (`facade.rs:810-843`); no lookup | an unknown group is only discovered when the membership call fails (`LockedError`) | `missing` | cab `drawer/principal.rs:28` (principal resolution), `drawer/add_doc.rs`; day `authority.rs:210` |
| F15 | `local_keyhive_agent()` (`lib.rs:634`) | The local agent as `BigKeyhiveAgent` for grants | `local_peer_id()` is the `Identifier` grants take (`facade.rs:636`, `825`) | the agent object is gone; the id is the agent | `replaced-by` | node `peers/policy.rs:122`; day `authority.rs:139` |
| F16 | `local_keyhive_contact_card()` (`lib.rs:646`) | Sync accessor; "Clone provisioning sends this before any repo-sync connection exists" | `BigHive::local_keyhive_contact_card()` async (`net.rs:1006`) | now async, still needs no node | `ported-changed` | blobs `permissions.rs:233`; day `sync/bootstrap.rs:603`; cli `cmds/devices.rs:51` |
| F17 | `receive_keyhive_contact_card(&card) -> BigKeyhiveAgent` (`lib.rs:651`) | Learns and durably persists a peer's card before a grant; returns the agent | `receive_keyhive_contact_card(&card) -> Result<(), LockedError>` (`net.rs:1020`) | durable under the session `OUT_OF_BAND`; returns nothing (the agent is the card's id) | `ported-changed` | blobs `permissions.rs:233`; day `sync.rs:939` |
| F18 | `keyhive_agent_for_peer(PeerKey) -> Res<Option<BigKeyhiveAgent>>` (`lib.rs:658`) | "Is this connected peer a known agent" | none (a round with a peer we hold no card of fails, `net.rs:66-68`) | no query for "card known" | `missing` | cab `drawer/principal.rs:19` (`Principal::Peer` resolution -> `UnknownPeer`) |
| F19 | `add_admin_member_to_group`, `add_admin_member_to_doc` (`lib.rs:663,672`) | Admin grants without exposing keyhive's `Access` | `add_member_to_group(.., Power::Admin)`, `grant_doc_access` (`facade.rs:825,775`) | `Power` (keyline) is public; the wrapper is unnecessary | `replaced-by` | day `authority.rs:142,263` (20 sites); cab tests |
| F20 | `create_group_with_parents` (`lib.rs:1070`) | Creates a group, then **waits for keyhive reconciliation** (`wait_for_keyhive_reconciliation`, `lib.rs:1086`) | `create_group_with_parents(Vec<Identifier>) -> Result<GroupId, LockedError>` (`facade.rs:810`) | founding is one transaction in keyhive; membership rows are written in it (`facade/content.rs:25`, ADR064 `:67`), so read-your-writes holds on return without a projection wait | `ported-changed` | cab `drawer/create.rs:271`; day `authority.rs:204` |
| F21 | `add_member_to_group` (`lib.rs:1123`) | Preflights each governed doc's frontier (`group_content_frontier`, `lib.rs:1085`), adds the member, for readers calls `ensure_causal_coverage` per affected doc, then waits for reconciliation | `add_member_to_group(Identifier, GroupId, Power) -> Result<(), LockedError>` (`facade.rs:825`) | no per-doc frontier preflight, no per-grant causal checkpoint (ADR065 decision 9: "no `ensure_causal_coverage`"; **the concurrent-epoch checkpoint it keeps is built** since this row was written: the Cipher decides, the Document's driver writes it after a read and after a local write, `dab760f8`, `214c289c`; the call itself still writes none: `add_member_to_group` only adds the member). Corrected 2026-11-28: the row said "Not yet built"; returns at local commit; the doc comment (`facade.rs:773-775`) says old also waited "with peers", but the old wait was the local projection watermark (`runtime2/handle.rs:361-381`): unverified claim in the new comment | `ported-changed` | cab `drawer/add_child.rs:77` |
| F22 | `remove_member_from_group` (`lib.rs:1172`) | Revokes over the current frontier of every governed doc, rotates keys, re-delegates what the removed member had delegated | `remove_member_from_group` (`facade.rs:843`, `Membership::Revoke{retain_others: true}`) | frontier-signed revocation: `a_revocation_records_the_heads_its_signer_holds_of_the_document` (`e2e/test2/revocation.rs:130`) | `ported-changed` | cab (`lib.rs:3` doc, callers in `drawer`) |
| F23 | `grant_doc_access` (`lib.rs:1202`) | Returns once keyhive reconciled (read-your-writes); concurrent grants overlap their waits; reader grants attempt a key-only causal checkpoint | `grant_doc_access(DocumentId, Identifier, Power)` (`facade.rs:775`) | returns on local commit; the Hub learns the epoch move from the notice pump afterwards (`facade.rs:771-773`: a parked doc wakes "a moment later, not before this returns"); no checkpoint | `ported-changed` | cab `drawer/add_doc.rs:151`; blobs `permissions.rs:244`; day `blobs/permission_writer.rs:981` |
| F24 | `revoke_doc_access` (`lib.rs:1236`) | Revokes using the current sedimentree frontier | `revoke_doc_access` (`facade.rs:793`, `retain_others: true`) | same shape; commits locally | `ported-changed` | cab `drawer/add_doc.rs:147`; blobs `permissions.rs:268`; day `drawer.rs:471` |
| F25 | `documents_in_group(&group) -> BTreeSet<DocumentId>` (`lib.rs:922`) | Documents a group administers (keyhive graph) | none | no query of the membership graph by group | `missing` | day tests only (`rg`: 2 hits, both tests); no live user |
| F26 | `has_keyhive_document(&DocumentId)` (`lib.rs:999`) | Whether the keyhive document of a reserved/committed id exists, without materializing a worker; used by the drawer's committed-vs-never-committed split | `doc_ids()` (`facade.rs:722`) lists only founded documents; `get_doc` is `Missing` otherwise (`facade.rs:730-735`) | "never lists a document whose founding has not committed" (`facade.rs:48-52`) answers the same question for a founded doc, but there is no reserved-but-uncommitted state to ask about | `replaced-by` (derived) | cab `doc/pipeline.rs:509`; day `drawer/reconciliation.rs:50` |
| F27 | `wait_for_keyhive_reconciliation()` (`lib.rs:848`) | Waits for the group-part projection watermark to reach the admission watermark as of the call ("may block for a long time") | none; membership rows are in the keyhive transaction | the wait is unnecessary locally; `HubHandle::reconcile(peer)` (`hub/driver.rs:624`) waits for a round with one peer but is **not on `BigHive`** | `replaced-by` | day `authority.rs:213`; tests: blobs, cab, node |
| F28 (**closed, lane 85**: `BigHive::sync_keyhive_with_peer(by, peer)`, `ServingNode::sync_keyhive_with_peer(peer)`; waits for the round's ingest and for the Hub to be told of its epoch moves; test `a_keyhive_sync_returns_when_the_peers_events_have_landed`) | `BigRepo::sync_keyhive_with_peer(PeerKey)` (`lib.rs:707`) and `BigRepoConnection::sync_keyhive_with_peer` (`lib.rs:1394`) | Waits for the peer's keyhive round (exchange plus durable incorporation of its admissions), then for reconciliation; does **not** wait for notification emission or rematerialization (`runtime2/handle.rs:361-381`); connection form fails fast if closed (`lib.rs:1395`) | `BigHive::sync_keyhive_with_peer(by, peer)` (`facade/sync.rs:165`) and `ServingNode::sync_keyhive_with_peer(peer)` (`facade/net.rs:1685`); rounds are also started by the Hub on connect and on `Notice::Notify` | a round that **began after the call**, waited until its events are durable and the Hub has been told which documents they moved (the old call did not wait for rematerialization either); errors `NotConnected`, `Lost`, `Failed`, `Draining`; a caller that drops the future never starts a round (Hub law 9b). Corrected 2026-11-28: this row said "no caller-driven round, no way to wait for one" and `dropped`, which was true only before lane 85 (`5737fd88`) | `ported-changed` (closed, lane 85) | day `sync/bootstrap.rs:422` (legacy); tests: blobs, cab, node |

### 8.3 Documents, identity allocation, head state, sync

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F29 | `create_doc(initial: Automerge)`, `create_doc_with_parents(initial, parents)` (`lib.rs:1047,1058`) | Founds a keyhive document with the **initial content as its first commit**, returns a live handle; coparents are admins at founding | `create_doc(by)`, `create_doc_with_parents(by, Vec<Identifier>) -> Result<DocumentId, LockedError>` (`facade.rs:1030,1038`; `by` is the acting individual, the first argument of every facade call since `833fe198`) | founds an **empty** document and returns only its id; the first write is a second transaction (`get_doc` + `edit`), so "document exists with this content" is no longer atomic; founding itself is one transaction that cannot leave a registry row behind (`facade.rs:48-52`), runs to its end even if the future is dropped (`facade.rs:671-672`) | `ported-changed` | blobs `permissions.rs:187`; cab `index.rs:123`; day `config.rs:780`, `repo.rs:1362` |
| F30 | `reserved_doc_ids()` (`lib.rs:930`) | Lists ids with a durable reservation row: the crash-recovery candidates between `allocate_id` and `commit_id`/`abandon_allocation` | none | there is no reserved state: the signing key is generated in `create_doc_with_parents` (`facade.rs:685-688`) and the registry row commits with the founding | `missing` (INV `:37` says the five-step protocol becomes "one create transaction"; no operator decision on the cabinet's use of it) | cab `doc/pipeline.rs:375`; day `drawer/reconciliation.rs:21` |
| F31 | `allocate_id()` (`lib.rs:947`) | Mints an id (verifying key of a fresh signing key) and writes a reservation row with empty staged content; touches no keyhive state; the id is **known to the caller before keyhive is asked** | none (`DocDirectory::reserve` is private, `facade.rs:689`) | a caller cannot name a document id before founding it | `missing` | cab `doc/create.rs:57`, `doc/branch.rs:91`; day `drawer/mutations.rs:132` |
| F32 | `commit_id(id, initial_content, initial_keys, coparents)` (`lib.rs:967`) | Idempotent: stages record, creates the keyhive document from the **reserved signer** with coparents, persists events and tree, materializes the handle, deletes the reservation last; a re-run reproduces byte-identical events; `initial_keys` carries a forked document's content keys | none | no id-first founding, **no `initial_keys` (fork of an encrypted history)**, no idempotent re-run after a crash; `content_keys` is missing too (F55) | `missing` | cab `doc/commands.rs:12`, `doc/branch.rs:125`; day `drawer/mutations.rs:220` (14 sites) |
| F33 | `abandon_allocation(id)` (`lib.rs:989`) | Deletes the reservation row; no keyhive operation; idempotent | none | nothing to abandon | `missing` | cab `doc/create.rs:76` (4 sites); day `drawer/mutations.rs:523` |
| F34 | `commit_reserved(id, coparents)` (`lib.rs:1013`) | Finishes a commit a crash interrupted, from the staged content in the reservation row | none callable: the **keyhive driver supports idempotent reserved-key founding** (a reserved signing key makes the document's identity its verifying key, and a retry after a crash finds the document an earlier attempt committed and answers `Founded::Document { created: false }` without changing anything; `keyhive_driver.rs:227-234`, `found_document` at `:693-702`) | the facade blocks it: `create_doc_with_parents` generates the key itself and asserts `created` and `made == id` after `found_document` (`facade.rs:1061-1062`), so no caller can re-run a founding or bring its own key. Crash recovery of a half-made founding is otherwise replaced by atomic founding (one transaction); no test pins a crash mid-founding (unverified: `rg crash` over `big_hive/e2e` names only the commit path, `e2e/writes.rs:290-370`). Corrected 2026-11-28: the driver half was not recorded | `missing` (driver built; the facade's two asserts and its own key generation block it) | cab `doc/pipeline.rs:525`; day `drawer/reconciliation.rs:68` |
| F35 | `get_doc(&id) -> Res<DocLookup<BigDocHandle>>` (`lib.rs:751`) | Acquires a caller lease on a (lazily spawned) doc worker and answers `Ready(handle)` with a **hydrated** live bundle, `PendingMaterialization` (stored but not yet decryptable), or `Missing` (unknown); `Err` on repository faults | `get_doc(by, &DocumentId) -> Result<DocLookup<BigDocHandle<D>>, Draining>` (`facade.rs:1090`; a handle is a view of the document as `by` reads it) | `PendingMaterialization` is gone (`facade.rs:253-258`): a held-but-unreadable or key-parked doc is `Ready` and its reads and writes are **refused or wait** (`facade.rs:726-729`); callers keyed on `Pending` lose their signal. The only error is `Draining` | `ported-changed` | cab `doc.rs:466`, `index/datum_set.rs:945`; day (44 sites); `big_hive_web/worker.rs:165` (the one big_hive consumer) |
| F36 | `DocLookup`, `GetDocError`, `NoWriteAccess`, `CreateDocError`, `PutDocError`, `KeyhiveSyncCancelled` (`runtime2/types.rs:44,103,111,119,145,277`; `lib.rs:77-87`) | The typed errors of the facade | `DocLookup::{Missing, Ready}` (`facade.rs:259`), `NotFound` (`facade.rs:283`), `Rejected` (`document.rs:558`), `PlanError` (`coordinator.rs:167`), `LockedError` | `NoWriteAccess` becomes `PlanError::Denied`/`Rejected::Denied` (keyhive refused to encrypt, `document.rs:580-582`); `CreateDocError`/`PutDocError`/`KeyhiveSyncCancelled` have no counterpart | `ported-changed` | cab `doc.rs:282` (`NoWriteAccess`), `doc/*` (`DocLookup`); day `rt/wash_plugin.rs:246` (`GetDocError`) |
| F37 | `get_doc_for_projection` (`lib.rs:767`) | Acquires a handle **without counting as a live caller**: received content stays out of the materialized bundle and no user-visible notification fires for a document nobody holds (`runtime2/handle.rs:179-185`); used by the datum-set index backfill | none: every `get_doc` holds the doc running (`Held`, `facade.rs:736-738`) | an indexer cannot read a document without becoming a "caller" of it; no projection read path | `missing` | cab `index/datum_set.rs:945` |
| F38 | `doc_head_state(id) -> Res<DocHeadState>` (`lib.rs:782`), `DocHeadState`, `MaterializationState` (`runtime2/mod.rs:166,179`) | Acquires a worker and a lease to answer; state `Pending/Materialized/PartiallyMaterialized/Missing`, `sedimentree_heads`, `materialized_heads` | `doc_head_state(&id) -> Option<DocHeadState>` (`facade.rs:1124`; takes no `by`: the tree's state is not an individual's view): `tree_rev`, `frontier_rev`, `loose_commits`, `fragments` | revisions, not heads: "caught up" is `frontier_rev == tree_rev` (`facade.rs:746-755` doc); **starts no document**; `None` if the hive holds no such doc; heads are read through `with_document_read` | `ported-changed` | cab `doc/availability.rs:7` (`MaterializationState`); day tests |
| F39 | `inspect_doc_head_state` (`lib.rs:790`) | Same, but **without** creating a worker; `None` when none exists | same function (`facade.rs:1124`, no `by`) | `doc_head_state` is already worker-free, so the old split disappears | `replaced-by` | cab `doc/availability.rs:63` (and tests) |
| F40 | `contains_sedimentree_id` (`lib.rs:917`) | Whether the repo stores a sedimentree with this id | `doc_head_state(&id).is_some()` / `doc_ids()` (`facade.rs:1124,1079`; neither takes `by`) | derived, not a call; ADR064 `:50-55` moves read-only questions out of the hub (the evidence file notes the "snapshot read path" is not located: `adr-evidence/064.md:§2 Gap`) | `replaced-by` | day `drawer/reconciliation.rs:44`; tests: cab, node |
| F41 | `doc_payload_heads` (`lib.rs:1486`) | The heads in the main-scope object payload (what big_sync advertises: sedimentree heads, `store/sqlite/sedimentree.rs:797`) | none public; the payload is the tree object's sedimentree heads (`sync.rs:33-47`) | internal to the wants/`holds` path (section 9) | `dropped` (an internal of the big_sync backend; no external use: `rg` 0 hits outside big_repo) | none |
| F42 | `BigRepo::sync_doc_with_peer(doc, peer) -> Result<SyncDocReceipt, SyncDocError>` (`lib.rs:712`) | One document's round with one peer; **waits for the exchange and for the round's received content to be routed into the doc worker**; resolves from a reconsider FIFO-ordered after that round's content apply (`runtime2/handle.rs:361-381`). Does not wait for other docs, rematerialization, membership emission or keyhive projection | `BigHive::sync_doc_with_peer(by, doc, peer) -> Result<SyncDocReceipt, SyncDocError>` (`facade/sync.rs:116`; `ServingNode::sync_doc_with_peer`, `facade/net.rs:1674`) | one document's pull from one peer over the acting individual's session (the same pull a fetch makes, no second pipeline), then a wait on `HubHandle::settled` until the Document applied what the tree holds or knows it cannot. The old call waited for the content to be routed into the doc worker; the new one waits for the Document to have **applied** it, which is stronger. Corrected 2026-11-28: this row said "caller-driven per-peer pulls are gone" and `dropped`, which was true only before lane 85. The hive's own sync is the driver's fetch, not an outbox want (`0d97dfb9`; section 9 predates it) | `ported-changed` (closed, lane 85, `5737fd88`) | day `sync/bootstrap.rs:312,315` (legacy bootstrap); blobs tests |
| F43 (**closed, lane 85**: `BigHive::sync_doc_with_peer(by, doc, peer) -> Result<SyncDocReceipt, SyncDocError>`; receipt `Applied`/`Stored`/`Pending{blocked}`; errors `NotFound`, `Unauthorized`, `Policy{local_state}`, `TransportError`, `Disconnected`, `Draining` (`WorkerUnavailable` removed: no doc workers); tests in `e2e/sync_api.rs`) | `BigRepoConnection::sync_doc_with_peer`, `sync_doc_with_peer_receipt` (`lib.rs:1406,1416`), `SyncDocError`, `SyncDocReceipt`, `SyncDocOutcome`, `SyncDocPolicyError` (`runtime2/types.rs:50-98`) | Same per-connection; fails fast with `IoError("connection is closed")` on a closed connection (`lib.rs:1407-1409`); receipt `Ready` / `Stored` / `Pending(blockers)`; errors `NotFound`, `Unauthorized`, `Policy(DocumentNotFound/InsufficientAccess/InvalidIdentifier/Other)`, `TransportError`, `IoError`, `WorkerUnavailable`, `Other` | `ServingNode::sync_doc_with_peer` (`facade/net.rs:1674`), `SyncDocReceipt` {`Applied`, `Stored`, `Pending { blocked }`} (`facade/sync.rs:62`), `SyncDocError` {`NotFound`, `Unauthorized`, `Policy { local_state }`, `TransportError`, `Disconnected`, `Draining`} (`facade/sync.rs:73`) | the receipt and the error classification are ported: `Ready` became `Applied` (stronger: the frontier is published), `Stored` and `Pending` keep their meanings, the refusal kinds come from the pinned subduction's `SyncStats::refusal` (`409235b2`), and `WorkerUnavailable` is gone because there is no doc worker. Corrected 2026-11-28: this row said the vocabulary "has no successor" and `dropped` | `ported-changed` (closed, lane 85) | blobs tests (`big_blobs`: 1 hit); day `sync/bootstrap.rs` |
| F44 | `sync_demand() -> DocSyncDemand` (`lib.rs:729`), `DocSyncDemand` (`interest.rs:68`) | A `watch` of the set of documents with a live interest lease; consumers read `documents()` / `changed()` | none | no demand set; routes are whole-part (`facade/content.rs:34-39`) | `missing` | cab `doc/availability.rs:75`, `big_cabinet_core/doc/availability.rs:23` (`DocAvailability.sync_demand`) |
| F45 | `drive_sync_demand(&worker, peers) -> DocSyncDemandDriver` (`lib.rs:733`), `DocSyncDemandDriver` (`interest.rs:72`) | Feeds the interest set into big_sync as **per-object routes** to each peer (`BigRepo::BACKEND_ID`), so a node syncs exactly the documents someone holds interest in, from peers that do not carry a shared part | none: "the Hub's per-document routes are subsumed by the part route ... object routes are accepted and do nothing" (`facade/content.rs:34-39`); `HiveSync::record` reaches `unimplemented!()` on a job with neither parts nor removals (`sync/backend.rs:279`) | **selective per-document sync is gone**: a peer replays the whole part it serves us; there is no way to ask for one document from a peer that does not serve it in a part | `missing` | node `peers.rs:425` |
| F46 | `interest(&Arc, doc) -> Res<DocInterest>` (`lib.rs:742`), `DocInterest` (`interest.rs:15`: `document_id`, `readiness`, `wait_until_ready`, `ready() -> BigDocHandle`) | An RAII lease with a **30 s sync grace** (`interest.rs:11`): keeps the doc worker alive and in the demand set; `wait_until_ready` waits for usability (`interest.rs:32`) | `HubHandle::lease` (`hub/driver.rs:526`), `ready` (`hub/driver.rs:597`), `availability` (`hub/driver.rs:588`); grace kept (`hub.rs:294`, 30 s) | the Hub has the machinery and the 30 s grace, but `BigHive` exposes none of it (the `hub` field is private, `facade.rs:348`); `get_doc` holds a doc running while the handle lives, which is not a lease | `missing` (at the facade; present in the Hub) | blobs `admission/runtime/observe.rs:61,89`; cab `doc/observe.rs:95`; node (via cab) |
| F47 | `inspect_stored_doc_blobs(id) -> Vec<Vec<u8>>` (`lib.rs:722`) | The stored ciphertext blobs of a doc (diagnostic) | none | the e2e suite scans the whole database instead (`e2e/test2.rs:54 stored_anywhere`) | `dropped` (INV `:36`: plain-read tasks "dropped as tasks; handles read a snapshot"; ADR064 `:50-55`) | tests: node, day |
| F48 | `document_sync_snapshot`, `DocumentSyncSnapshot`, `DocumentSyncStage` (`lib.rs:797,104,112`) | Stage `NotPersisted/Persisted/Indexed/Materialized` from head state, part count, payload presence | none | `doc_head_state` gives the nearest observables (`tree_rev > 0` persisted, `frontier_rev == tree_rev` caught up) | `dropped` (ADR069 `:69` diagnostics for test waits; INV `:36`) | day tests |
| F49 | `document_sync_diagnostics` (`lib.rs:830`) | Compact string for sync-timeout failures | none | the new stress builds its own (`stuck_diag`, `65:e2e/stress.rs`) | `dropped` (same) | day tests |

### 8.4 Connections

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F50 | `open_connection_iroh(endpoint, addr, peer_id, end_signal_tx) -> BigRepoConnection` (`lib.rs:1268`) | Dials over iroh (the runtime's `TransportConnect`), returns when the connection is established and registered; the hub is **peer-keyed**: a second connection to a peer replaces the first (`conn_lifecycle.rs:1-29`); reports the end through `ConnFinishSignal` | `ServingNode::connect(transport, rpc: impl PeerRpc, peer: Identifier)` (`net.rs:1319`, generic over a subduction `Transport`); iroh half: `77:big_hive_iroh/lib.rs:215 IrohNode::dial(EndpointAddr)` | `big_hive` names no transport; the embedder opens it (`net.rs:32-38`); the caller must also supply the **part-store RPC client** (`PeerRpc`, `facade/content.rs:107`), a second transport (`big_automata_iroh`); one endpoint per node identity (`77:big_hive_iroh/lib.rs:17-26`); iroh crate is **not in the base tree** | `ported-changed` (iroh half on branch only) | node `peers.rs:698`; cab `peer_net.rs:130`; day `sync.rs:1085` |
| F51 | `accept_connection_iroh(conn, endpoint, end_signal_tx)` (`lib.rs:1297`) | Accepts an inbound iroh connection, same registration and end signal | `ServingNode::accept(transport, rpc)` (`net.rs:1349`); `77:big_hive_iroh` accept loop | as F50; a peer connects to **one node of a hive at a time**: a second connection of one peer to another identity of the hive panics at the Hub's assert (`net.rs:27-30`, known limitation) | `ported-changed` | node `peers.rs:309`; cab `peer_net.rs:31`; day `sync.rs:54` |
| F52 (**closed, lane 85**: `Connection { peer, id }` from `connect`/`accept`; each connection's end is its `Link`'s first failure or disconnect, reported once) | `BigRepoConnection` (`lib.rs:1361`): `peer_id`, `peer_id()`, `closed_flag()`, `ConnFinishSignal{peer_id, closed, err}` (`lib.rs:1369`) | A connection handle with an identity flag so a superseded connection's end does not tear down its replacement (`Arc::ptr_eq` gate, `conn_lifecycle.rs:1-12`); `ConnFinishSignal` tells the embedder which connection ended and why (transport error) | `ServingNode::connect` and `accept` return a `Connection { peer, id }` (`facade/net.rs:201,1608,1637`); each connection's end is its `Link`'s first failure or disconnect, reported once (`99611241`) | the connection object exists and a peer may hold several at once; a reconnect replaces the peer's old connection, and a superseded connection's end disturbs nothing (the old `Arc::ptr_eq` gate is the Hub's `PeerRound` of (principal, peer, connection)). Corrected 2026-11-28: this row said "no connection object, no end signal" and `missing` | `ported-changed` (closed, lane 85) | node `peers.rs:289,540,568` (`ConnFinishSignal` drives per-peer teardown), `peers.rs:723` (`closed_flag`); day `sync.rs:730,768` |
| F53 (**closed, lane 85**: the fail-fast is `sync_*_with_peer` answering `Disconnected`/`NotConnected` for a peer with no connection; there is no per-connection `is_closed`) | `BigRepoConnection::is_closed()` (`lib.rs:1389`) | Reads the end flag; gates the sync calls | none per connection (`ServingNode::has_session` is `cfg(test)`); the fail-fast is `sync_*_with_peer` answering `Disconnected` / `NotConnected` for a peer with no connection | no public liveness query; the gate the old flag served is the typed errors of the sync calls. Corrected 2026-11-28 to match the "closed" note on this row | `replaced-by` (closed, lane 85) | cab `authority/cap.rs:476` (unrelated `is_closed`: unverified); day `sync.rs:730`; blobs tests |
| F54 | `BigRepoConnection::stop(self)` (`lib.rs:1429`) | Per-connection close: removes only this connection's registration (a superseded connection's stop must not affect the replacement); double stop is safe | `ServingNode::close_connection(&Connection)` (`facade/net.rs:1668`): closes exactly that connection and applies its end before it returns; `ServingNode::shutdown` ends every connection of the node | the node's pump closes it on its own loop (`de743c58`: no async mutex); a close of a superseded connection leaves the replacement alone, and a peer goes down only when its last connection ends (Hub law 14). Corrected 2026-11-28: this row said "none per connection" and `dropped` | `ported-changed` (closed, lane 85, `99611241`) | node `peers.rs` (stop path); cab `peer_net.rs`; day `sync.rs` |
| F55 | `BigRepoConnection::sync_keyhive_with_peer`, `sync_doc_with_peer*` | see F28, F42, F43 | `sync_doc_with_peer`, `sync_keyhive_with_peer` on `BigHive` and `ServingNode` | see F28, F42, F43 | `ported-changed` (as F28/F42/F43) | as F28/F42 |

### 8.5 Listeners, notifications, ephemeral

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F56 | `subscribe_local_listener(LocalFilter)` (`lib.rs:1448`), `BigRepoLocalNotification` (`changes.rs:60`: `DocCreated`, `DocImported`, `DocHeadsUpdated`, `DocMaterializationPending`, `DocMaterializationReady`), `BigRepoLocalFilter`, `BigRepoDocIdFilter` | Repo-wide stream of document lifecycle and materialization wake-ups; "use these as wakeups and re-read durable state"; registration dropped unregisters | `BigHive::frontier_part_store()` followed through big_automata's rev stream (`facade.rs:556-566`); per-doc `BigDocHandle::subscribe` (`facade.rs:1072`) | no repo-wide push; a consumer follows the frontier part store (ADR063). `DocCreated/Imported/MaterializationPending` events have no counterpart (NT7: dropped, `test2-coverage.md:118`) | `replaced-by` (ADR063) | cab `index/datum_set.rs:1079`, `doc/availability.rs:5`; day `drawer/queries.rs:178` |
| F57 | `subscribe_change_listener(ChangeFilter)` (`lib.rs:1458`), `BigRepoChangeNotification` (`changes.rs:39`: `DocCreated/Imported/Changed{patch, heads, origin}`), `BigRepoChangeOrigin` (`Local`, `Remote{peer}`, `Keyhive`, `Bootstrap`, `changes.rs:26`), `BigRepoOriginFilter`, `big_repo_path_prefix_matches` (`changes.rs:1215`) | Patch-bearing change feed with origin and path-prefix filtering; patches are diffed only when a listener has interest (`lib.rs:1639-1646`) | `BigDocHandle::subscribe() -> broadcast::Receiver<Notified{origin: Local\|Remote, heads}>` (`facade.rs:1072`, `document/driver.rs:186`, `document.rs:609`) | **no patches, no paths, no peer in the origin, no `Keyhive`/`Bootstrap` origin**, one handle per document (not repo-wide); a slow subscriber loses the oldest (`document/driver.rs:194`) | `dropped-unapproved` (NT2 in `test2-coverage.md:113` says "**Operator decision**" and records none; ADR064 `:132` covers daybook only) | day `stores.rs:8,71`, `config.rs:149`, `drawer/events.rs:195` (legacy only); cab: none |
| F58 | `subscribe_domain_listener` (`lib.rs:1469`), `BigRepoDomainNotification`, `BigRepoDomainFilter`, `BigRepoAccess`, `GroupId` (`changes.rs:111,133,158,227`) | Domain events (`BigRepoAccess`, group-id keyed) | none | `rg` finds no user of the listener or its filter anywhere outside big_repo; old ledger section 1.4 already marked the half "trim" | `dropped-unapproved` (no users; no decision) | none (`big_cabinet_core/drawer.rs:512` uses its own `GroupId`) |
| F59 | `ephemeral() -> BigEphemeral`, `BigEphemeral{,Event,Filter,Subscription,Topic}` (`lib.rs:685`; `ephemeral.rs:27-226`) | Topic pub/sub over subduction's ephemeral switchboard, fire-and-forget; **no keyhive gate on topics** | `ServingNode::ephemeral() -> NodeEphemeral` (`net.rs:1300`): `publish`, `subscribe`, `document_topic` (`net.rs:1186-1225`); `NodeSubscription::recv` (`net.rs:1244`) | per node, not per repo; a topic that is a document's `document_topic` is gated by Keyline and its payload is **sealed under keyhive's epoch key** (a relay forwards ciphertext; no key means `PublishError::NoKey`, never sent in the clear) (`net.rs:1198-1222`, `e2e/ephemeral.rs:476,551`) | `ported-changed` | none outside big_repo (`rg`: 0) |

### 8.6 `BigDocHandle`

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F60 | `BigDocHandle`, `document_id()` (`lib.rs:1519,1534`) | `Clone`; holds the repo and the live bundle; a caller lease while held | `BigDocHandle<D>` (`facade.rs:954`), `document_id()` (`facade.rs:973`) | **not `Clone`** (`facade.rs:949`: ask the hive for another); `Drop` closes the handle (`facade.rs:963`) | `ported-changed` | cab `doc.rs`, `index/datum_set.rs`; day (32 sites) |
| F61 | `content_keys() -> Vec<(Vec<u8>, [u8;32])>` (`lib.rs:1541`) | The key material of the doc's causal history, to seed a forked doc's `initial_keys` (`commit_id`) | none | no export of content keys; the fork-with-keys path is missing with F32 | `missing` | day `drawer/mutations.rs:1061` (branching); cab (`doc/branch.rs` forks through `commit_id`, F32) |
| F62 | `is_partially_decrypted()` (`lib.rs:1549`) | Whether the live handle lacks decryption keys | none; the Hub's `Availability::Parked` (`hub/availability.rs:17`) and `Rejected::Parked` (`document.rs:562-564`) | not exposed on the handle or the hive | `missing` | none (tests only: `test2/edge.rs:1046`) |
| F63 | `current_causal_epoch()` (`lib.rs:1554`) | The BeeKEM/PCS epoch the handle observed | none | not exposed (the epoch lives in the keyhive driver/executor) | `missing` | none (the `current_causal_epoch` hits in `daybook_core/index/doc_delta_store.rs:65` are a struct field, not this method) |
| F64 | `with_document_read(\|&Automerge\| -> R) -> R` (`lib.rs:1558`) | Runs under a **synchronous lock on the caller's task**; infallible; no `Send`/`'static` bound | `with_document_read<R,F>(F) -> Result<R, Rejected<Output>>` (`facade.rs:981`) | closure runs **on the document's loop**: `Send + 'static`, result returned through the call; can be refused (`Rejected::Unreadable`, `StaleHandle`, `Parked`) or wait for hydration (`facade.rs:975-992`); sees only committed state, held while a local change is not yet durable | `ported-changed` | cab `doc/create.rs:90` (13 sites); day (27 sites) |
| F65 | `export() -> Vec<u8>` (`lib.rs:1568`) | `doc.save()` under the same lock | `export() -> Result<Vec<u8>, Rejected<Output>>` (`facade.rs:995`) | fallible | `ported-changed` | blobs (12 sites); day (19 sites) |
| F66 | `with_document(\|&mut Automerge\| -> R) -> Res<R>` (`lib.rs:1575`) | The **caller owns the doc for the whole closure** (sync lock; remote changes wait); change bytes are taken from the doc and `commit_delta`'d; returns after the commit is durable; a refused commit is an error carrying `NoWriteAccess`; **fast-fails on a handle invalidated by an earlier rejected commit** (`lib.rs:1591-1602`) | `with_document(\|&mut Transaction\| -> Result<R, AutomergeError>) -> Result<R, PlanError<Infallible>>` (`facade.rs:1009`), `edit(DocEdit)` (`facade.rs:1029`), `ingest(Vec<Change>)` (`facade.rs:1060`) | closure gets a **transaction on the loop's doc**, not `&mut Automerge`; **remote changes may be applied while a local write is in flight**; closures that read-await-write must write at heads (`DocEdit::at`) or re-check; typed caller error; `DocEdit::commit_with` sets message/time (`facade.rs:57-83`); the "invalidated handle" gate is gone (INV `:42` `CommitRejected*` becomes unreachable) | `ported-changed` | cab `index/datum_set.rs:959`, `doc/write.rs`; cli `cmds/dump.rs:7`; day `drawer/meta.rs:624` (9) |
| F67 | `with_document_with_origin(f, origin)` (`lib.rs:1583`) | `with_document` with an explicit `BigRepoChangeOrigin` (so a notification carries `Remote`/`Keyhive`/`Bootstrap`) | none | origin is `Local` by construction; `ingest` is the external-author path (`facade.rs:1060`, origin: unverified) | `dropped-unapproved` (no users outside tests: `test.rs:1777`; no decision) | none |
| F68 | `reconcile_prop_with_actor(obj, prop, &T, actor)` (`lib.rs:1669`) | autosurgeon reconcile under a **per-call actor id** (`doc.set_actor`), returns the change hash | none: `with_document` + `autosurgeon::reconcile_prop(tx, ..)` inside a `DocEdit`; the actor is `Config::actor_base` per document (`facade.rs:210-219`), fixed | **per-call actor override is gone**; the hive picks the document's actor (and derives another after a commit of unknown outcome, hub law 12) | `replaced-by` (partial: the override is not reproducible) | day `stores.rs:33` |
| F69 | `hydrate_path`, `hydrate_path_at_heads` (`lib.rs:1699,1720`) | autosurgeon hydrate at a path / at heads under the sync read lock; returns the heads read | none: `with_document_read` + `autosurgeon::hydrate_path[_at]` | not provided; heads come back through the closure | `replaced-by` | day `stores.rs:43`, `config.rs:176` (17 sites) |

### 8.7 Other exports

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F70 | `AutomergeFrontierEvent`, `AutomergeFrontierRevisionStore`, `AutomergeFrontierSelector`, `AutomergeFrontierTarget` (`lib.rs:67-70`; `runtime2/doc_revision_store.rs`) | A `RevisionedStore` over the frontier scope: a typed stream of `(doc, heads)` changes with selector/target | none; the frontier part store is read as a `SqlitePartStore` (`facade.rs:563`) | the typed event/selector API is not reproduced; consumers re-build it over the rev stream | `missing` | blobs `workers.rs:25-28`; cab `index/datum_set.rs:18-21`; day `index/doc_delta_store.rs:4,31` (28 sites) |
| F71 | `KeyhiveAccessRevisionStore`, `KeyhiveAccessDelta`, `KeyhiveAccessSelector`, `KeyhiveAccessMemory`, `AccessSubject`, `AccessSubjectSet` (`lib.rs:71-76`; `runtime2/keyhive_access_stream.rs`) | ADR 013 access delta stream: who gained or lost access, read at read time | none (INV `:48`: "concept kept (read-time Keyline truth), re-homed on the change feed"; nothing built) | no stream | `missing` | node `peers/access.rs:5-28` (peer wake-ups, `adrs/2026-11-04-what-a-node-is.md:195`); blobs `permissions.rs:3-7`; day `blobs/permission_writer.rs:6-42` |
| F72 | `SqliteBigRepoStore` (`lib.rs:100`), `BigSyncStoreSnapshot` (`lib.rs:99`) | The part store implementation | `SqlitePartStore` (`big_automata_sqlite`) | replaced | `replaced-by` | big_sync `part_store/sqlite_core.rs:139` (docs only) |
| F73 | `seds_part_id()` (`lib.rs:188`), `group_part_id([u8;32])` (`lib.rs:192`) | `/seds` is the local index of saved sedimentrees (ADR 012 decision 12); `group_part_id` is the deterministic group part | a part is keyed by the **principal** it serves (`PartKey::new(principal bytes)`, `facade/net.rs:813`; "one group part per principal", `facade/content.rs:10-14`), not by the group; no `/seds` (`rg seds src/big_hive`: 0 hits) | the local presence index `/seds` has no counterpart; `doc_ids()` (`facade.rs:722`) is the registry | `replaced-by` (group part); `/seds` `dropped-unapproved` (no sentence found) | node `peers.rs:843`; cab `drawer/mirror.rs:14`; day `authority.rs:65` (14) |
| F74 | `automerge_doc_obj_id`, `automerge_obj_to_doc_id` (`lib.rs:96-97`) | Map a document id to its automerge `ObjId` and back (frontier-object keys) | none (`DocNames`, `translate.rs`) | not exported | `missing` | blobs `workers.rs:435`; day `drawer/queries.rs:80` |
| F75 | `BigKeyhiveAgent`, `BigKeyhiveAuthority`, `BigKeyhiveGroup`, `BigKeyhiveHandle`, `groups_with_member`, `pub use keyhive_core` (`lib.rs:130-135`) | Wrapper types so consumers need not name keyhive's | `Identifier`, `GroupId`, `Power` (`facade.rs:101-110` imports) | wrapper layer removed; `groups_with_member` has no counterpart | `ported-changed` (types), `missing` (`groups_with_member`) | cab `drawer/add_doc.rs:30`; node `peers.rs:839`; day `authority.rs` |
| F76 | `DocumentId = ObjKey`, `SharedPartStore`, `HubEventsHold` (`lib.rs:177,178,146`) | aliases | `DocumentId` is keyhive's (`facade.rs:112`) | `ObjKey` no longer names a document | `ported-changed` | everywhere |

### 8.8 Test seams

The seams are `cfg(any(test, feature = "test-support"))`. **Decision.** ADR064 `:132`: "Not ported: test seams such as `wait_for_quiescence`; public conditions replace them. Daybook is legacy and ignored." ADR069 `:69`: "Test seams such as `wait_for_quiescence` are not ported: a public condition replaces each." Both Accepted (operator, 2026-11-28) recording decisions up to 2026-11-27 (headers at `064:3`, `069:3`). Lane-authored precursors: RT `:106` and INV `:36,80`. **I could not find a dated operator utterance for this in the repo**: `adr-evidence/069.md:61-69` quotes the operator on test2 parity ("do we have parity with the big_repo test2?", `A:8701`) and the lead's redirect, and no line of either evidence file quotes the operator on seams. The acceptance of the two ADRs is the operator decision on record.

| # | Old item | Old semantics | big_hive | What changed | Status | Live users |
|---|---|---|---|---|---|---|
| F77 | `wait_for_quiescence(timeout)` (`lib.rs:861`) | Waits until all finite runtime work admitted has drained (pending materialization on missing keys allowed) **and** the change switchboard has fanned out every admitted notification (`lib.rs:868-873`) | none; public conditions (`read`, `until`, `agent_access_on`, `doc_head_state`); `BigHive::until_evicted` (`facade.rs:550`) is the nearest "idle" wait | no "everything admitted has settled" fence; see section 11 for what that costs the stress | `dropped` (ADR064 `:132`, ADR069 `:69`) | day `sync.rs:1262` (a prod-path helper, legacy); tests: blobs, cab, node, day |
| F78 | `wait_for_quiescence_freeze`, `unfreeze` (`lib.rs:876,893`) | Quiesce then **freeze** the hub (no events, non-unfreeze commands held) | none | the old stress used it as the alignment barrier (`test2/stress.rs:906-925`); nothing replaces it | `dropped` (same; ED18, FZ1 rows) | day tests |
| F79 | `hold_hub_events() -> HubEventsHold` (`lib.rs:902`) | Queues hub events so a test can force command/event races | none | the connection-race tests (CN4) are dropped | `dropped` (same; CN4 cites INV `:80`) | day tests |
| F80 | `fail_next_doc_lookup(id)` (`lib.rs:912`) | One-shot: the next `get_doc` fails as a repository error, to show a caller's recovery path propagates an unclassifiable failure | none | `get_doc` can only fail with `Draining` (`facade.rs:733`), so the case cannot arise; a caller's recovery path for a lookup failure no longer has a failure to test | `dropped` (same) | cab tests only (`doc/e2e`) |
| F81 | runtime seams `has_connected_peer_for_test`, `inject_keyhive_completion_for_test`, `quiescence_probe_barrier_for_test`, `fail_next_content_apply_route_for_test`, `resume_events_for_test` (`runtime2/handle.rs:583-721`), `fail_next_admission_for_test` (`store/sqlite/sedimentree.rs:426`) | race/fault injectors used by `edge.rs` (ED6, ED17, ED18) and `conn_lifecycle.rs` | none | ED6 `tier9_dropped_content_apply_fails_sync_receipt` has no analogue (no receipt, no mailbox that can drop) | `dropped` (same; ED6 cites RT 1 + Document law 5) | none |

### 8.9 New in big_hive (no old counterpart)

`BigHive::serve`/`serve_as` and `ServingNode` (`net.rs:1046,1067,1274`: a node per identity, a relay is a node whose identity holds only `Relay` standing); `DocEdit` and `BigDocHandle::edit`/`ingest`/`subscribe` (`facade/edit.rs`, `facade.rs:1029,1060,1072`); `keyhive_events_for` and `agent_access_on` (`facade.rs:643`, `net.rs:1031`); `doc_ids`, `until_evicted`, `migrations` (`facade.rs:722,550,373`); `Embedder`, `ActorBase`, `PeerRpc`, `Backoff` (`facade.rs:183,225`; `facade/content.rs:89,107`); `NodeEphemeral` sealing (F59); on `stack/automata-77-hive-iroh` only: `IrohNode::{start,dial,node,endpoint,shutdown}` (`77:big_hive_iroh/lib.rs:149-230`).

## 9. Pipeline semantics: a replayed object to local state

**Old.** big_sync's per-object task (one per `(peer, part, object)`) calls
`BigRepoSyncBackend::sync_obj(peer, obj, parts, remote_payload)` (`backend.rs:99-341`), which calls
`runtime.sync_doc_with_peer_receipt(doc, peer)` under a 30 s timeout (`backend.rs:142-148`,
`runtime2/types.rs:12`). That is `Subduction::sync_with_peer` (`runtime2/native.rs:1467-1509`) plus a
routing of the received session into the document's worker. The receipt resolves from a worker
reconsider FIFO-ordered after the round's own content apply (`runtime2/handle.rs:361-381`;
`hub.rs:2372-2455`), with outcome `Ready` (merged into the live worker), `Stored` (persisted, no
worker eagerly materialized) or `Pending(blockers)` (stored, keys missing)
(`runtime2/types.rs:88-96`, `doc_worker.rs:1797-1893`). So "a fetch is done" meant: **the exchange
succeeded and the content reached (or was routed to) the document worker**.

**New.** `PeerBackend::record` (`sync/backend.rs:275-331`) turns a peer's replay of our principal's
part into a durable **want** in the same transaction as the admission (`big_automata` outbox law 1,
`durable_outbox.rs:33-36`) and answers `Done` at once; `fetch` is unreachable
(`backend.rs:333-335`). The `big_automata` outbox follows the wants table, picks a connected provider
and calls `HiveSync::fetch` (`sync/backend.rs:195-236`), which runs `SubductionPull::pull`
(`sync/pull.rs:94-130`: `Subduction::sync_with_peer(session, tree, subscribe=false,
CallTimeout::Default)`). Subduction stores what it ingests through the hive's `SedimentreeStore`
and bumps the tree's `rev` (`sync.rs:`"The content side"); the Hub's change feed carries the rev to
a running Document, and a Document that is not running "reads the tree when it starts"
(`hub.rs` "Routing"). So "a fetch is done" means: **the pull succeeded and the local tree holds
every head the provider advertised** (`backend.rs:222-228`), then `land` deletes the want if it still
holds the fetched version (`backend.rs:253-262`, outbox law 12). Applying the content to a live
document is a separate, later, queued step.

### 9.1 Semantic differences, one by one

| # | Question | Old (`file:line`) | New (`file:line`) | Difference |
|---|---|---|---|---|
| P-1 | When is a fetch done? | after `sync_with_peer_receipt` returns `Ok` (`backend.rs:147`), then payload heads are re-read; `Noop` if local payload heads did not change else `ChangedObject` (`backend.rs:322-340`) | `fetch` returns `Fetched::Durable` only if `holds(advertised heads)` after the pull (`sync/backend.rs:222-228`), then `land` (`:253`) | New is stricter about **content** (the advertised heads are held; old never checked that the remote's advertised heads were reached) and looser about **application** (old receipt implied routing to the worker; new says nothing of the live document) |
| P-2 | Waits on the live document? | yes: the receipt resolves after the round's own content apply reached the worker (`runtime2/handle.rs:361-381`) | no: stored in the tree; the Hub's catch-up applies it, bounded by `Config::catch_up` documents at once (`hub.rs` "Catch-up") | **"synced" no longer implies "readable"**. The public signals are `doc_head_state` (`frontier_rev == tree_rev`, `facade.rs:757`) and, unexposed, `HubHandle::availability/ready` (`hub/driver.rs:588,597`) |
| P-3 | Head-equality shortcut | in `sync_obj`: skip (`Noop`) only when a remote payload exists, a local payload exists, the heads are equal **and** `doc_head_state.state == Materialized` (`backend.rs:123-139`); comment: equal heads "only prove logical convergence", a partially materialized tree may be missing blobs | in `record`: skip when the advert names heads and the local tree **holds** each (`sync/backend.rs:315-317`); `holds` = each head is a stored loose commit, a covering fragment's head, or absorbed by a covering fragment (`sedimentree/tree.rs:179-205`, `sqlite/queries/holds_head.sql`) | New has **no materialization precondition** and checks **heads only, not that their ancestry is stored** (unverified whether a head can be stored while an ancestor is missing; subduction's fingerprint sync should bring the closure, `pull.rs:94-130`). An advert with no heads is always pulled (`:315`). The skip also protects another peer's pending want from being superseded by an echo (`:311-317`) |
| P-4 | Timeout | 30 s around the whole round (`backend.rs:142-148`) -> `Err("timed out syncing doc")` | none in the outbox (`rg -i timeout big_automata/durable_outbox/` finds nothing); only subduction's `CallTimeout::Default` per call (`pull.rs:107`) | a hung call holds one of `C = 4` fetch slots (`durable_outbox/machine.rs:34-35`) until the call times out or the provider disconnects (outbox law 9). Old stress had its own 30 s ceiling; new has none (unverified: subduction's default value) |
| P-5 | Transport / IO errors | `IoError`/`TransportError`/`Other` -> `Err` -> big_sync reschedules the task (cadence: `docs/scratch/retry-cadence-map.md`, not compared) | `Err` -> provider marked tried, next connected provider starts at once, then backoff doubling `min..max` (1 s..60 s from `Backoff::default`, `facade/content.rs:96-102`); backoff is **not durable**: a restart makes every want due (outbox laws 10, 4) | different retry shape: other-provider-first; bounded concurrency `C=4`, `M=16` (`machine.rs:32-42`) |
| P-6 | Remote `NotFound` | `Err("remote doc was not found")` (`backend.rs:165-167`) | collapsed with `Unauthorized` into `NotServed` (`pull.rs:112-117`); the subduction `stats` (remote rejection kind, local policy rejections) are **discarded** (`_stats`, `pull.rs:107`) | the kind of refusal is no longer observable |
| P-7 | Remote `Unauthorized` | after the rejection: `sync_keyhive_with_peer(peer)` (`backend.rs:213`), then classify local access: still authorized -> `Err` (retry); local keyhive does not know the doc -> `Stale`; not authorized and no membership history -> `Stale`; not authorized with history -> settle as `Noop` (`backend.rs:168-298`) | `serving` is computed from our Keyline **before** the pull (`sync/backend.rs:206-214`); `NotServed` with `serving` -> `Fetched::Refused` (final for that provider, dropped from the want, no retry, no backoff, `:230-234`, outbox law 16); `NotServed` without it -> `Err` (retry: our gap, not the provider's refusal, `:196-205`) | **a refusal no longer triggers a keyhive round**; the keyhive pull runs independently from Hub rounds. A revocation is settled by dropping the provider, not by acknowledging a cursor; the provider's next advert re-adds it (`e2e/test2/revocation.rs:292`) |
| P-8 | Local policy rejection (`Policy(DocumentNotFound/InsufficientAccess/..)`) | `Err` with a description of the local keyhive and admission ledger (`describe_local_policy_state`, `backend.rs:22-82,300-318`): "did the defining event never arrive, or was it received and not applied" | indistinguishable from a remote refusal inside `pull`; resolved by `serving` (above); only a `debug!` on refusal (`sync/backend.rs:231`) | **the diagnostic that told which side of the keyhive pipeline failed is gone** (AGENTS.md: diagnose the keyhive pull first). A retry storm now carries no local-state line |
| P-9 | `WorkerUnavailable` | content persisted but the local worker was stopping -> `Err("local document worker unavailable ...")` so big_sync reschedules instead of "a false success" (`backend.rs:158-164`; `runtime2/hub.rs:2456-2517`) | no analogue: the pull writes through `SedimentreeStore`; a stopping Document loses nothing, the next one reads the tree (`hub.rs` "Routing"). ED6 is dropped for this reason (`test2-coverage.md:84`) | the failure mode is removed rather than mapped; the guarantee "no arrived commit is silently unapplied after drain" becomes Document law 5 (unverified here) |
| P-10 | `Pending(blockers)` (stored, keys missing) | `Ok(receipt)` -> `ChangedObject` (`backend.rs:310-340`): the object completes though undecryptable; the hub retries materialization on keyhive arrival | the want lands at "heads held"; a parked Document wakes on the epoch move (`hub.rs` law 4; `e2e/laws.rs:88`) | same shape; the retry is Hub-owned and keyed by epoch notices from the keyhive driver (`facade.rs:860-872`) |
| P-11 | Part hints and removals | hints ignored; `remove_obj_from_parts` acknowledges without mutating membership (`backend.rs:86-95,101-104`) | removal-only job -> `Done` (`sync/backend.rs:276-283`); **neither-add-nor-remove job reaches `unimplemented!()`** (`:279`) | a `todo!` on a job shape that "the hive opens no object routes yet" produces; reachability from a peer is unverified |
| P-12 | Malformed peer payload | `doc_heads_from_payload(remote_payload)` `expect`s the shape (`lib.rs:1752-1761`, called at `backend.rs:127`): a peer's malformed payload **panics the node** | validated by `identity_of` (`sync/backend.rs:90-113`); rejected, counted (`rejected_payloads`, `:155`), settled `Done` so the cursor is never wedged (`:285-310`; tests `sync/tests.rs` `no_malformed_entry_changes_nothing`, `many_malformed_entries...`) | improvement; no old test pinned the old panic |
| P-13 | Membership before fetch | not asked of the want; the pull's policy decided; rejection raced keyhive propagation and was retried (AGENTS.md "big_sync <-> keyhive racing") | "Whether we are a member of the object is not asked" (`sync.rs` record doc; `sync/backend.rs:318-322`); a notification of a document we are not yet a member of is fetched at once (`sync/tests.rs` `a_notification_of_a_document_b_is_not_a_member_of_is_fetched_at_once`) | same intent; what lands for a document we never read is disk only (P14 in `big-hive-known-problems.md:102`: no collection yet) |
| P-14 | Who advertises | one task per peer; a second peer's route is its own task | one want per object; a **different** advert replaces the providers (outbox law 2: "under a new identity the providers are the new advertiser alone") | at base, a writer's want can lose a provider when another peer advertises other heads. Branch `stack/automata-80b-wants-union` (4 commits ahead of base, `9e373e51`, `43bb80a0`) changes this and records P15 ("an offline provider keeps its heads in a want", `6309cc99`). Not in base |
| P-15 | Durability across a crash | big_sync cursors; a crash before the task completes re-runs it | the want row is durable with the admission (law 1); content durable before `land` (law 12); a crash between is one idempotent re-pull | equal intent; new is pinned by outbox law tests and `sync/tests.rs:a_landed_want_is_not_fetched_again_after_b_restarts` |
| P-16 | Per-peer vs per-object | `sync_doc_with_peer(doc, peer)` named the peer | `fetch` goes to "the next connected provider" (law 10); the caller has no say | a test that needed "pull from B, not C" cannot say it (topologies tests: see section 10) |
| P-17 | Selective sync of one document | interest-driven per-object routes (`drive_sync_demand`, F45) | whole-part replay only (`facade/content.rs:34-39`) | a node pulls **every** tree its part names, readable or not |
| P-18 | Materialization after sync | `Ready` receipt: worker hydrates/merges; frontier publishes via the AFW later | Hub catch-up task per stale readable doc, durable cursor (`hub.rs` "The durable cursor") | decoupled; a lag between "stored" and "readable" exists and is not bounded by the sync call |

### 9.1a Lane 85, phase 0: the hive's sync is the driver's fetch; the table above is the state before it

The operator's correction: the hive does not use the durable outbox (it is for systems that wait on
several signals before they can fetch, like `big_blobs`). `PeerBackend::record` returns `Settle::Fetch`
and the `PeerDriver` calls `PeerBackend::fetch` (the subduction pull); **the part's cursor passes an
item only after its fetch returned `Ok`** (`ObjectJobs::fetch_ended` settles on success only and a
failed fetch only arms the backoff, law 5/6/8; verified), `fetch_cap` (4) fetches run at once, and a
restart resumes from the cursor with the head-equality shortcut skipping what is held. No wants
table, no per-provider heads identity (lane 80b), no `Fetched::Refused`. Row by row:

| # | Status after phase 0 |
|---|---|
| P-1 | **changed**: done is "the fetch returned `Ok`": the pull succeeded and the tree holds the advertised heads (`PeerBackend::fetch`), then the cursor passes. No `land` |
| P-3 | **closed: no materialization condition, on purpose.** The shortcut is "the advertised sedimentree heads are held, so done" (`record` answers `Done`). The old `Materialized` gate (`backend.rs:125-140`) was about *decryption* (`MaterializationState`, `runtime2/mod.rs:177-188`), not missing blobs, whatever its comment said; heads are computed from the stored graph, so equal held heads are the same minimized tree (minimization only makes heads unequal); and the gate was a workaround for the old doc worker reconsidering blocked refs on a re-run, where a parked Document now wakes on a tree change or epoch move (Hub law 4). Reasoning at the site |
| P-4 | unchanged: no timeout of our own (subduction's `CallTimeout::Default`); a hung fetch holds one of `fetch_cap` slots |
| P-5 | **closer to old**: an `Err` holds the cursor and is retried on the driver's own backoff (`DriverConfig::min_backoff`/`max_backoff`, 1 s to 60 s by default, doubling), as `big_sync` rescheduled a failed task. No other-provider-first (each peer's driver fetches its own notifications) |
| P-6, P-7, P-8 | **closed, ported as old.** The sessions line of the subduction fork (`75c4cbb`, 0.21) never took the rejection kinds that the big_repo line (`5f41812`, 0.18.2: `53a427e`, `7b3b3a4`) has, and answered our own policy's denial (checked before the document id or inventory is sent: the live short-circuit), the peer's `NotFound` and the peer's `Unauthorized` all as one `Ok(None)`. Fork branch `keyline/refusal-kinds` (`029a0672`, on `75c4cbb`) adds `SyncStats::refusal: Option<SyncRefusal>` at the three sites, and `NotServed` carries it. `fetch` maps each as old `native.rs:1480-1500` and `sync_obj` did: **local policy** is a `Refusal::LocalPolicy` error, retried (P-8: its message and a `warn!` carry `Documents::local_state`, what our Keyline holds of the provider and of us, the old `describe_local_policy_state`); **NotFound** is a `Refusal::RemoteNotFound` error, retried (P-6); **Unauthorized** (P-7) runs **a keyhive round with the provider first (E17, `Reconcile`)**, then asks our Keyline of our standing (`Documents::entitlement`, replacing lane 74's pre-pull `serving`): `Revoked` (a delegation to us reached our Keyline and none is live) settles, `Unknown` and `Entitled` are `Refusal` errors, retried. Pinned by `a_refused_fetch_is_classified_by_our_keyline_after_a_keyhive_round`, `a_fetch_our_own_keyline_withholds_stores_nothing_and_is_retried`, and the `why` assertions of the stranger, untrusted-peer and revoked-peer pulls. The keyhive admission ledger (old P-8 also described it) is not in the line: our Keyline's view is what the hive has |
| P-11 | **answered**: a peer cannot trigger it; documented at the site (`sync/backend.rs`, `record`): a route-only job exists only for an object route of ours, and the hive adds part routes only |
| P-14, P-15 | **moot**: no wants, no providers list, no heads identity; durability is the cursor |

Not built, and why: a "retry now" nudge to `ObjectJobs` when a Keyline ingest names the document.
`ObjectJobs` has no way to nudge a held item, so it needs a new `PeerDriver` input, a machine
method and law, a change to its oracle and sim, and an API bless in `big_automata`, plus a hive-side
trigger from the keyhive driver's epoch notices. It is not small; the cost it saves is at most the
backoff cap (60 s) per held item.

### 9.2 What this means for "ported"

The pipeline is **replaced, not ported**: the old guarantee ("when `sync_doc_with_peer` returns, this
round's content reached the live document") has no counterpart; the new one ("the want lands only
when the advertised heads are held") is a statement about storage. Anything that asserted the old
guarantee must be restated as a wait on a public condition, and the places where it is not
possible are listed in sections 10 and 11. Items I could not verify: the value of subduction's
`CallTimeout::Default`; whether `holds` on heads implies ancestry; whether any peer-reachable job
shape hits `unimplemented!` at `sync/backend.rs:279`; Document law 5's test.

## 10. Tests: old `big_repo` suites against the new `big_hive` ones

Old: `src/big_repo/test.rs` (3,915 lines, the original e2e module), `src/big_repo/test2/*.rs`
(17 files, 164 `#[test]` plus 58 table cases) and `test2/harness/*`. New (base `620ef81e`):
`src/big_hive/e2e/test2/*.rs` (7 files, written for behaviour, `e2e/test2.rs:1-6`), the other
`src/big_hive/e2e/*.rs` (13 files), `src/big_hive/sync/tests.rs` (1,038 lines), and the stress on
`stack/automata-65-hive-stress` (`65:src/big_hive/e2e/stress.rs`, section 11). The mapping source is
`docs/scratch/test2-coverage.md` (182 lines, "Updated: 2026-11-27", one row per behaviour) and
`test2-port-catalog.md`; I **checked every test name those rows cite against the base tree** (all
exist, `rg -n 'async fn <name>'`), and re-derived the sync-call classification from the old sources.
`test2-coverage.md` is **stale in two rows**: EP1 (ephemeral) is now covered by `e2e/ephemeral.rs`
(8 tests, `:110-551`), and the stress row ST1 now has an implementation on branch 65.

**Which old files call `sync_doc_with_peer`.** The request said thirteen. By `rg -c` of code lines
(comments excluded): `test.rs` 30, `test2/{topologies 20, edge 16, capability 13, convergence 7,
ladder 5, notifications 5, revocation 3, encryption 3, conn_lifecycle 2, access_matrix 1, restart 1}`,
and the harness `converge.rs` 1 and `fixtures.rs` 3: **12 test files plus 2 harness files**.
`cgka.rs` and `fragmentation.rs` reach it only through helpers (`sync_doc_expect_ready`,
`sync_doc_bidirectional`, `converge`: 19 and 1 uses). The helpers themselves call
`sync_doc_with_peer_receipt` / `sync_doc_with_peer` (`harness/fixtures.rs:251,312-313`,
`harness/converge.rs:60-62`), so the direct counts understate the dependency: access_matrix 19
helper calls, capability 23, topologies 19, ladder 17, cgka 19.

**What replaced an explicit call.** Three mechanisms, in the new files: (a) **wait on the background
pipeline through a read**: `content::read(hive, doc, key)` polls `get_doc` + `with_document_read`
every 10 ms for up to 30 s and returns the value once it decrypts (`e2e/content.rs:19-48`);
(b) **`until(what, cond)`** polls a public condition every 5 ms for up to 30 s
(`e2e/nodes.rs:110-118`): `agent_access_on`, `doc_head_state`, equal heads
(`e2e/test2/topologies.rs:20-31`); (c) **dropping the case**. Neither (a) nor (b) is a barrier: they
cannot prove that something did *not* arrive, which is why the negative tests below use a "control
document" delivered on the same link. Both carry an internal 30 s timeout, which AGENTS.md says not
to add to tests (it asks for nextest's hard timeout): flagged, not changed here.

### 10.1 One row per old file

Verdict: **same** (the new test still fails when the old guarantee breaks), **weaker** (passes in a
case where the old failed; reason given), **none** (no test), **n/a** (the guarantee no longer
exists). Row counts are from `test2-coverage.md` (a row is one behaviour).

| Old file (lines, tests) | Direct sync calls (code lines) | New tests covering it (verified) | How the explicit calls were replaced | Same guarantee? |
|---|---|---|---|---|
| `test2/access_matrix.rs` (1318; 14 fns + 58 table cases) | `:439` (receipt follows the round's content apply) plus 19 helper calls | `e2e/test2/access_matrix.rs`: 23 `standing_cases` (`:172-205`) and `a_stranger_connected_{from_the_start,after_the_content}_learns_nothing` (`:256,261`) | (a): every `sync`/`quiescence`/`expect_ready` became `read()`. `:439` (AM4) dropped with the receipt | **Positive matrix: same for 23 of 58 cases.** AM9 keeps 7 of 24, AM10 (12 public-grant cases) is dropped because the pinned keyhive has no public agent (`test2-coverage.md` AM10): `dropped-unapproved`, no ADR; AM7 (`is_event_permitted` fail-closed) none. **Stranger tests weaker**: after the control document is read, `a` writes `held.later` (`:233`) and the test goes on to assert absence (`:238-248`) with no barrier, so the post-connection half can pass before the replay reached the stranger; the old `sync_doc_with_peer` returned `Unauthorized`, proof that the round happened. AM4 n/a |
| `test2/capability.rs` (2240; 20) | 13 (`:187,916,930,1054,1151-1153,1168,1577,1583,1846,2030,2036,2095`) plus 23 helper | **none directly.** Overlap: `e2e/test2/revocation.rs`, `e2e/content.rs:152`, `e2e/multi_identity.rs:396`, `e2e/authors.rs` (driver level), stress laws on branch 65 | not ported: 15 of 16 rows are "sim law" with no simulation built (`test2-coverage.md` CP2-CP16); CP4 `existing (partial)` | **none.** Two old checks were weak already: after a revoke they accepted `Ok` **or** `Unauthorized`/`NotFound`/`Policy` and asserted only on the `Ok` branch (`capability.rs:916-933,1054-1067`). The new stress excludes downgrade, regrant (`Acl::allows`: a lost node is never regranted) and two-path revocation (`Revoke` only without a group path), so CP1, CP9, CP11 stay uncovered there |
| `test2/cgka.rs` (1834; 17) | 0 direct, 19 helper | **none** | n/a | **none.** CG1 (concurrent member add + offline old-epoch write, "the one checkpoint case the design keeps") has no test **and no implementation**: ADR065 `:130,185` "Not yet built". CG2 (a parented document is immediately writable) is exercised implicitly by `access_matrix::found` (`:43-70`) and not pinned. CG4 (mint loop) none |
| `test2/conn_lifecycle.rs` (493; 8) | `:109` (helper `sync_doc_until_ready`), `:295` (closed connection fails fast) | `e2e/rounds.rs:146` (one lost-connection cycle, keyhive only), `e2e/hub_driver.rs:710,744,785`, stress Connect/Disconnect (65) | `:295` dropped (no connection object, F52-F54); `:109` became `read()` | **CN1 closed by lane 85** (`e2e/sync_api.rs` `a_reconnect_that_lands_before_the_old_connection_ends_replaces_it`; the second connection now replaces the first, as below describes the old Hub doing, and no longer panics). The text that follows is the state before it: **CN1 none, and the behaviour differed**: the old peer-keyed hub let a second connection of one peer **replace** the first (`conn_lifecycle.rs:1-29`); new `Sessions::open` **panics** `"a peer has one session at a time"` (`keyhive_driver/access.rs:148`) and `Content::attach` asserts `"a peer has one connection at a time"` (`facade/content.rs:318`) if a peer's second connection is established before the first session ended. The stress avoids it by waiting for both sessions to end before reconnecting (`65:e2e/stress.rs` `hang_up`). CN2 weaker (one cycle). CN3/CN4 n/a |
| `test2/convergence.rs` (355; 7) | `:56,203,204,256,290,308,309` | **none** (CV4 pending; CV1-3,5,6 "sim law") | not ported | **none.** Lost: re-sync is idempotent (`:56`, `:256`), delta sync advances only the new frontier (CV2), evict-then-sync (CV3), burst then one sync converges once (CV5), **concurrent edits while a sync is in flight** (`:290`, CV6). `notifications::concurrent_writes_are_heard_with_their_origins_and_end_at_the_same_heads` (`:157`) covers concurrent convergence only |
| `test2/edge.rs` (1743; 25) | 16 (`:219,286,305,375,416-417,516,577,623,729,818,879,920,939,1042,1134`) plus 4 helper | ED3, ED4: `access_matrix::a_stranger_*`; ED8 relay half: `topologies.rs:122`; ED7 partial: `e2e/hub_keyhive.rs:107`; ED2, ED6, ED15, ED16, ED18 dropped | `:305,375` (refusal kinds) became "`get_doc` is `Missing`, `doc_head_state` is `None`" (`access_matrix.rs:238-248`); `:577` dropped (ED6: receipt and mailbox gone); the rest not ported | **9 of 18 rows pending** (ED1 interest fetches bytes, ED5 handles survive reconnect, ED9 partial decrypt converges after upgrade, ED10-ED14, ED17). ED3/ED4 **weaker on the wire kind**: `NotFound` and `Unauthorized` are one `NotServed` (`pull.rs:112-117`), while `tier9_missing_doc_sync_returns_unauthorized` (`:375`) required `Unauthorized`/`Policy`. ED12 (a `get_doc` racing a session's delivery) none |
| `test2/encryption.rs` (677; 7) | `:210,536,538` | `e2e/test2/encryption.rs:54,89,114,144,181` | (a) `read()`; `:536` (fork then merge) not ported (EN6, pending with CV4) | **same** for EN1, EN2, EN4, EN5, EN7; **weaker** on internals the facade cannot see (`content_ref == postwrite head`, the 32-byte layout); EN3 n/a (checkpoint-on-grant removed, ADR065 `:127`); EN6 none |
| `test2/ephemeral.rs` (116; 2) | 0 | `e2e/ephemeral.rs:110,158,181,248,379,431,476,551` | n/a | **same and stronger**: adds Keyline gating of a document's topic, revocation stopping fan-out, a relay forwarding ciphertext, sealed payloads. (`test2-coverage.md` EP1 still says pending: stale) |
| `test2/fragmentation.rs` (247; 1) | 0 direct, 1 helper | one hive only: `e2e/fragments.rs:220-496`, `e2e/hub_keyhive.rs:254,333` | n/a | **none at two hives**: the old test forced a boundary commit and checked two repos converge and reload; the new ones run on a fake cipher in one world (`e2e.rs:1-25`). FR1 pending |
| `test2/freeze.rs` (46; 1) | 0 | none | n/a | n/a (dropped seam, F78) |
| `test2/keyhive_rpc.rs` (328; 4) | 0 | `e2e/test2/keyhive_rpc.rs:36,59,90` (KR1 and KR2 share one test) | n/a: the old tests already asserted notification-only convergence | **same** for the behaviours; the `SubscribeKeyhiveChanges` stream is gone (boundary law 4); echo termination of a forwarded change has no public observable (KR3) |
| `test2/ladder.rs` (577; 10) | `:208-209,259,500-501` plus 17 helper | `e2e/test2/notifications.rs:211` (LD3 only) | `:259` (a no-op sync notifies nobody) became `a_resync_that_brings_nothing_is_not_heard`; `:208-209` ("each call is a synchronization barrier") not ported | **3 of 5 rows pending, 1 sim law**: LD1 the basic rungs, LD2 divergent edits converge, LD5 long history rehydrate-diverge-reopen ("the largest single value") have **no new two-hive test**; `e2e/content.rs:51,92,205` cover a subset of LD1 |
| `test2/notifications.rs` (1212; 13) | `:447,578,589,1076-1077` | `e2e/test2/notifications.rs:77,109,157,189,211,254` | (a) `read()` then the subscriber's channel (30 s timeout, `:49`) | **same** for NT1, NT3, NT4, NT5; NT6 **weak half** (that no Document starts is a sim law); NT2 (patch/path filters), NT7, NT8, NT9 dropped: NT2 awaits an operator decision (`test2-coverage.md:113`) and none is recorded, so `dropped-unapproved` |
| `test2/restart.rs` (825; 12) | `:116` (helper `reconcile_payload_first`) plus 3 helper | `e2e/test2/restart.rs:99,138` and 8 `restart_cases` (`:76-96`) | (a) `read()` | **weaker**: the old matrix was restart point {remote restart on a live connection, offline updates catch up, reopen without sync, reopen with sync} x delivery order {membership-first, payload-first}, forced by calling `sync_keyhive_with_peer` and `sync_doc_with_peer` in a chosen sequence (`restart.rs:15-18`). New: all 8 cases restart **before the first connection**, and "content first / after the grant" is the order the *owner wrote* in, not the order the *reader received* in; the pipeline decides delivery, so **payload-before-membership delivery is not forced** at two hives. Driver-level parking is tested (`e2e/laws.rs:88`, `e2e/hub_driver.rs:535`) |
| `test2/revocation.rs` (642; 5) | `:111-112,347` | `e2e/test2/revocation.rs:130,159,196,252,292,327` | became `until_access` (the reader's own keyhive learns) + `tree_rev` unchanged + a **control document** read | **mostly same; negative half weaker**: absence of the post-revoke write is asserted after a control document on the same link arrives (`:159-190`, `:252-290`), but wants are per object and the outbox orders nothing across objects (laws 5, 7, 8), so the control can land first. RV1's "frontier carried in the revocation" is checked through its effect only (`:130`) |
| `test2/stress.rs` (1553; 3) | 0 (relies on the pipeline) | branch 65 (`e2e/stress.rs`, 1,576 lines) | n/a | section 11 |
| `test2/topologies.rs` (1585; 15) | 20 (`:127,268,628-629,832,851,963,1093,1207-1209,1277-1291,1511-1522`) plus 19 helper | `e2e/test2/topologies.rs:40,73,122,158,281` | per-hop `sync_doc_with_peer` chains (`b_a`, `c_b`, ...) became "write on A, `read` on C" through B (`:40-65`) and `until_converged` (`:20-31`) | **same** for line, star, relay, store-and-forward (TP1, TP2 partial, TP5, TP6). **Lost**: triangle, cycle, partial mesh, partition-then-heal (TP2 rest, TP3), duplicate delivery (TP4, `:832`), `late_peer_learns_grant_after_partition_heal` and its bisect legs (`:1511-1522`, TP7). The old calls named *which peer* to pull from; the outbox picks the provider (P-16), so "A pulls from B, not C" cannot be stated |
| `test.rs` (3915; ~40) | 30 (`run_sync_case`, `run_restart_reconnect_case`, `three_node_key_rotation...`, ...) | see 10.2 | | |
| `harness/converge.rs`, `harness/fixtures.rs` | `converge.rs:60-62`, `fixtures.rs:251,312-313` | `until_converged` (`e2e/test2/topologies.rs:20`), `read` (`e2e/content.rs:19`), stress `settle` (65) | fixed-point rounds (sync every directed link, quiesce, repeat until fingerprints are unchanged, `MAX_ROUNDS`) became polling a public condition | the old fixed point was **proved** by quiescence; the new one is "the condition holds" (stress: "fingerprint unchanged for 400 ms") |

### 10.2 The old e2e module `big_repo/test.rs`

Not in the catalogue (`test2-port-catalog.md` scope is `test2` only). Grouped, with the nearest new test:

| Old tests (`test.rs:line`) | Behaviour | New coverage | Verdict |
|---|---|---|---|
| `causal_coverage_deduplicates...` (246), `startup_audit_repairs...` (293), `grant_doc_access_checkpoint_survives_reopen_and_sync` (1546, 3 sync calls) | causal checkpoints on grant, audit, reopen | none: checkpoints dropped (ADR065 `:127`); the concurrent-epoch checkpoint is unbuilt | n/a, **none** |
| `local_commits_store_change_bytes_and_reload_from_fragments_and_loose_commits` (346) | local commit layout, reload | `e2e/writes.rs:53,126,204`, `e2e/hub_keyhive.rs:254,333` | same |
| `create_doc_with_group_parent_uses_public_group_api` (489) | create with a group parent | `access_matrix::found` group cases; stress `create_doc` (65) | same |
| `bucket_band_reconciles_after_offline_reopen` (552) | part-store bucket reconciliation after reopen | `big_automata` bucket tests, not compared | unverified |
| `allocate_commit_abandon_id_lifecycle` (668), `commit_reserved_finishes_an_interrupted_commit` (792), `abandon_allocation_deletes_the_reservation_and_touches_nothing_else` (856), `commit_rerun_after_restart_reproduces_byte_identical_events` (899) | the id reservation protocol and its crash recovery | none (F30-F34 missing); nearest: `e2e/hub_keyhive.rs:159` (`documents_founded_at_once_get_distinct_names_and_all_survive_a_restart`) | **none** |
| `concurrent_bidirectional_keyhive_sync_is_safe` (950), `authorized_peer_reads_encrypted_doc_after_keyhive_change_notification_without_reboot` (981), `granted_doc_requires_manual_sync_after_keyhive_notification` (1275, 2 sync calls) | keyhive rounds from both sides; notification-driven; "manual sync required" | `e2e/rounds.rs:135`; `e2e/content.rs:92` | same; the third **inverts**: the old test pinned that a grant needs a manual `sync_doc_with_peer`, the new design needs none |
| `client_keyhive_decrypts_postwrite_blob_after_edit_grant_sync` (1052) | EN2 | `e2e/test2/encryption.rs:114` | same |
| `concurrent_writers_with_edit_access_converge_after_bidirectional_sync` (1137, 3 sync calls) | concurrent writers converge | `e2e/test2/notifications.rs:157`; stress | same (weaker: no explicit bidirectional barrier) |
| `three_node_key_rotation_propagates_to_existing_reader` (1377, 5 sync calls) | key rotation reaches an existing reader | stress law "every reader holds every acknowledged write" (65) | **none** as a pinned test |
| `remote_change_and_head_notifications_survive_handle_reopen` (1751), `sync_with_peer_*` notification tests (3529-3730) | change and head notifications across reopen | `e2e/test2/notifications.rs:254`; heads only (F57) | **weaker** (no patches: the `DocChanged{patch}` family is `dropped-unapproved`) |
| `with_document_handles_concurrent_writers` (1821) | concurrent `with_document` writers | `e2e/write_equiv.rs`, `e2e/writes.rs` | **changed**: remote changes may now apply mid-write (`facade.rs:53-88`); the old exclusion is not a guarantee any more |
| `run_sync_case`, `run_restart_reconnect_case`, `big_repo_sync_backend_*` (3385-3482), `sync_with_peer_both_diverged_loses_remote_change` (3488), `sync_with_peer_survives_repo_restart_with_live_connection` (3509) | the big_sync backend: noop on equal heads, applies a remote update (empty / multiple part hints), remote payload missing, `put_doc` conflict recovery | `sync/tests.rs`: 20 tests on wants, `holds`, refusal, malformed payloads, retries (`a_want_stays_until_the_heads_it_advertised_are_held`, `a_provider_that_refuses_the_pull_is_dropped_and_not_retried`, `a_landed_want_is_not_fetched_again_after_b_restarts`, ...) | **same intent, different unit**; no test for `put_doc` conflict (no such operation) or part hints (ignored) |
| `stop_releases_the_database_despite_the_keyhive_reference_cycle` (3836) | stop frees the database | `facade.rs:588-606` panics if any holder remains | partial |
| `repos_with_distinct_scope_keys_share_a_database` (3877) | `scope_key` isolation | none (F4a missing) | **none** |

### 10.3 Did `big-hive-runtime.md` section 13 decide that manual per-peer sync is removed?

**No.** CN3 in `test2-port-catalog.md:98` (copied at `test2-coverage.md:66`) reads "D (API: manual
per-peer sync removed; `cmd_closed` replaced by draining, `runtime.md` 13)". Section 13 of
`docs/scratch/big-hive-runtime.md` is "The Hub machine (draft)" (`:416-441`). It says, on
connections (`:434-435`), "which connection is current per peer, and starting or stopping the sync
backend's per-peer drivers", and on draining (`:436-438`) "replaces runtime2's `cmd_closed` and the
test-only quiescence probes". Only the `cmd_closed` clause is in section 13; **nothing in it
mentions `sync_doc_with_peer`, a per-peer sync API, or its removal.** What does speak to it: INV
`:38` (lane-authored, "Owner: the automata lane"): `sync_doc_with_peer` "emits `DocSyncRoundDone` ...
to order it after session events | `SyncBackend::fetch`; the ordering hack goes"; ADR064 `:52-55`
(the ordering hacks are dropped); ADR069 `:60,65` (the bar is "B connects with no manual round";
test2 "drives every round by hand ... that big_hive, which syncs from notifications, no longer has");
ED2 (`test2-coverage.md:75`) repeats "D (manual sync API)". Who: `test2-port-catalog.md:3` lists
"Owner: operator + test2 port lane" and the CN3 sentence is the port lane's; the operator's own words
on test2 in the evidence (`adr-evidence/069.md:63-66`) are about parity and the choice of a behaviour
port, not about removing the call. So the removal of a caller-driven per-peer sync is an
**inference from ADRs 064/069 and INV, not an explicit decision**, and the CN3 citation is wrong.

### 10.4 The parity lane (2026-11-28, `stack/automata-88-test-parity`, on `4d2cd09a`)

The operator's meaning of "port" is that the new e2e suite covers the same **behaviours**, through
big_hive's public API. This lane wrote 55 new native tests in `src/big_hive/e2e/test2/` (capability 18,
cgka 11, convergence 6, ladder 6, fragmentation 1, conn_lifecycle 2, mesh 7, restart forced-order 4)
and strengthened five existing ones. They use the real keyhive through `e2e/nodes.rs` (`Node`, `link`,
and `Wire`, which cuts one transport so that two nodes are really apart and heals it with a fresh
connection) and lane 85's calls where an old test asserted **between** its rounds
(`sync_doc_with_peer` for "which peer, and has the Document applied it", `sync_keyhive_with_peer`
for "the round's events are ingested"); the background pipeline is waited on (a read, `until`)
only where the old test relied on it. No `FakeCipher`. `test2-coverage.md` is updated row by row.

| Old file | New | Verdict |
|---|---|---|
| `access_matrix` stranger tests | `access_matrix::a_stranger_*`: a barrier after the post-connection write (a keyhive round, then a pull of the held and of an absent document, refused as the same kind) | **same** (was weaker) |
| `capability` (20) | `capability.rs`, 18 tests (CP2-CP16 and the half of CP1 that holds) | **same** for 16 rows; CP1 and CP13 are findings F1-F3; the 2 ignored old tests are dropped (F6) |
| `cgka` (17) | `cgka.rs`, 11 tests | **same** for CG2-CG6, CG8; CG1 GAP4-pending (F5); CG7, CG9, CG10 dropped (design / janitor loop); CG11 half (F7) |
| `conn_lifecycle` CN2 | `conn_lifecycle`: four cycles over a cut and healed transport, plus the handle held across a reconnect (ED5) | **same** (was weaker); CN1, CN3 are lane 85's |
| `convergence` (7) | `convergence.rs`, 6 tests (CV1-CV6; CV3 and ED7 through a hive with a 5 ms idle TTL and `until_evicted`) | **same** |
| `fragmentation` | `fragmentation.rs`: two real hives, a tree with fragments, both reload | **same** |
| `ladder` LD1, LD2, LD5 | `ladder.rs`, 6 tests (LD5 writes until the tree holds a fragment, then rehydrates, diverges and reopens) | **same** |
| `restart` | `restart::forced_order_cases` (4): the reader asks for the payload while it holds no standing (refused, nothing stored), the nodes restart or not, then the grant arrives and the same ask applies | **stronger** (the order is forced by the calls, not by who wrote first) |
| `revocation` negative half | `assert_refused`: the revoked reader's pull of the document under test is refused before its tree is compared; the control document stays | **same** (was weaker) |
| `topologies` rest | `mesh.rs`, 7 tests (triangle, cycle, two roads to one node, partition and heal, cycle split in halves, late grant, payload before membership) | **same**, except the public-grant legs (F8) |

**Findings.** Each failing claim below was run as a narrow test on this lane's tree and failed as
stated; the tests are not in the tree, because a failing test would break the suite, and neither
`#[ignore]` nor a weaker assertion was used.

- **F1 (CP1). A downgraded editor's next write reaches the owner.** Old `tier6_downgrade_edit_to_read`
  asserted "post-downgrade write must not propagate to the owner". Here the owner applies it:
  its author has held `Edit` (ADR 070, the order-independent rule), and the `retain` watermark a
  revocation records is not enforced at read (known problems P2). Not small: enforcing it is the open P2.
  ```rust
  link(&a, &b).await;
  let doc = shared(&a, &b, Power::Edit, "downgrade-base").await;
  write(&b, doc, "phase", "editor-writes").await;
  a.revoke_doc_access(doc, b.local_peer_id()).await.unwrap();
  a.grant_doc_access(doc, b.local_peer_id(), Power::Read).await.unwrap();
  until_power(&b, b.local_peer_id(), doc, Some(Power::Read)).await;
  let _ = try_write(&b, doc, "status", "downgraded-try-write").await;
  a.node().sync_keyhive_with_peer(b.local_peer_id()).await.unwrap();
  assert_eq!(a.node().sync_doc_with_peer(doc, b.local_peer_id()).await.unwrap(), SyncDocReceipt::Applied);
  assert_eq!(peek(&a, doc, "status").await, None); // fails: Some("downgraded-try-write")
  ```
- **F2 (CP1, CP13). RESOLVED (lane 90, operator decision: refuse).** `HubHandle::submit` asks
  `Catalog::writable` (the acting individual's *current* effective power is `Edit` or more) for
  every document of a plan, single or several, before either route prepares anything, and answers
  `PlanError::Denied`; the old guard is `has_doc_write_access` (`big_repo/runtime2/native.rs:740`,
  `doc_worker.rs:1077`). Tests: `capability::a_node_that_holds_only_read_refuses_a_new_local_write`,
  `a_downgraded_editors_next_write_never_reaches_the_owner`, `a_relay_and_a_reader_are_refused_*`,
  `write_equiv::a_write_without_write_standing_is_denied_on_every_route_and_stores_nothing`; the
  author-filter cases of `access_matrix` and `two_hives` now author the reader's change with the
  refusal lifted (`BigHive::write_regardless_of_standing`, test only). Original finding: Old
  `tier6_offline_downgrade_stale_write_rejected` required "a node that has observed Read access must
  reject a new local write before persisting it" ("local access is not writable"). keyhive lets a
  reader encrypt, so there is no `PlanError::Denied`, and `access_matrix` relies on it (a reader's
  write reaches the owner's tree and the owner does not apply it). A design choice to confirm, or a
  gate in the Write coordinator on the acting individual's power. **Needs operator decision.**
  ```rust
  // after the downgrade above
  try_write(&b, doc, "attempt", "post-downgrade").await
      .expect_err("a node that holds only Read refuses to write"); // fails: the write commits
  ```
- **F3 (CP13). The owner admits an offline editor's write after the editor was downgraded.** A
  behaviour change from the old active `tier6_offline_downgrade_stale_write_rejected` (which pinned the
  current-membership policy) to what the old ignored `tier6_concurrent_offline_write_survives_downgrade`
  asked for. It is ADR 070's rule and is asserted as such
  (`capability::an_offline_write_made_under_edit_survives_a_downgrade_that_arrives_after_it`);
  the operator is asked to confirm that the old pin was meant to go. The revoke case is different
  and matches the old active test: the owner pulls from no peer it revoked (`SyncDocError::Policy`).
- **F4. RESOLVED (lane 90).** The call lends the document to the storage policy for the pull
  (`DocDirectory::lend`, seen by `document_of` only) and registers it once the pull stored
  content (`HiveSync::sync_doc`); a refused ask leaves no row, and `get_doc` is `Missing`,
  `doc_head_state` `None`, `doc_ids` unchanged for a held and an absent document alike
  (`access_matrix::a_stranger_*`, `restart::forced_order_cases`). Original finding: The call allocates
  the hive's number for the document (`directory.register`) before the pull, so a stranger that asks
  for the owner's document, or for one that does not exist, then holds an empty document: it is in
  `doc_ids()`, `get_doc` is `Ready` (every read `Unreadable`) and `doc_head_state` is `Some` with no
  commit. test2's stranger tests asserted `Missing` and `None`. Both ids behave alike, so there is no
  oracle, and the stranger names the id itself; but a typo leaves a row. The tests assert the new
  shape (`access_matrix::a_stranger_learns_nothing`). Lane 85's call: whether a refused ask should
  leave nothing. **Needs operator decision.**
- **F5 (CG1, ED9). GAP4.** Content concurrent with a member's invitation and with no descendant stays
  closed to the member: the reader's pull of the old-epoch write says `Pending { blocked }`
  (`cgka::an_offline_writers_old_epoch_write_...`, asserted and marked `GAP4-pending`, lane 84); with
  any descendant written the reader reads it through the descendant, which is asserted too. The old
  test asserted `Applied` with no descendant.
- **F6. Old ignored tests.** `tier6_concurrent_offline_write_survives_revoke` was `#[ignore]` in test2
  ("requires causal authorization of signed Sedimentree writes across revocation") and is still unmet:
  dropped with the old suite's own ignore, as pending.
- **F7. Dropped halves.** CG6 `tier6_grant_after_content_explicit_frontier` (a Keyline delegation has
  no `after_content`: `audience, subject, power, citation`; the checkpoint on grant is removed, design
  "No `ensure_causal_coverage`"); CG9 and CG10 (the prekey janitor loop is dropped, inventory);
  CG11's "pre-join blobs undecryptable directly" (keyhive internals; **needs operator decision** if a
  public observable of forward secrecy of pre-join epochs is wanted); CG7 and the "checkpointed exactly
  once" half of CG5 (the checkpoint design).
- **F8. Public grant.** `tier3_late_peer_learns_public_grant_after_partition_heal` and the public-agent
  legs of the cycle tests are dropped with AM10 (the pinned keyhive has no public agent); readers are
  granted by name. AM10 is `dropped-unapproved`: **needs operator decision**.

**Still uncovered, outside this lane's list:** AM7 (`is_event_permitted` fail closed, sim law),
ED10, ED11, ED12, ED17 (pinned regressions of runtime2's worker and admission, driver-level),
ST1 (the stress, on branch 65), the NT2 patch filters and the other `dropped-unapproved` rows above.

## 11. Stress: `test2/stress.rs` against `e2e/stress.rs`

Old: `src/big_repo/test2/stress.rs` (1,553 lines; a `StressFixture` impl, `:71-1353`, plus three
`long_test`s, `:1363,1380,1534`) driven by the shared runner `big_sync::stress_support::
run_randomized_stress` (`src/big_sync/stress_support.rs:632-822`) and the harness `test2/harness/
{topo,fixtures,converge}.rs`. New: `65:src/big_hive/e2e/stress.rs` (1,576 lines, branch
`stack/automata-65-hive-stress`, read with `git show`; **not in the base tree**), four tests
(`:1520,1526,1533,1574`). Neither file calls `sync_doc_with_peer`; both rely on the pipeline, so every
difference in what the pipeline guarantees (section 9) shows up as a difference in what the stress can
prove. Differences are numbered `S-n` and summarized at the end of this section.

### 11.1 Scenario by scenario

| Old scenario (`stress.rs`) | New scenario (`65:e2e/stress.rs`) | Same? |
|---|---|---|
| `long_test_..._tier10_stress_4_editor_converges` (`:1363`): 4 editors, one shared edit group, runner phases of `PHASE1/2/3_MUTATIONS / 2` = 24 / 12 / 16 mutations (`big_sync/stress_support.rs:18-20`), seed `0xB1A0_5EED_5EED_0002` (`stress.rs:37`) | `long_test_stress_four_editors_converge` (`:1520`): `churn_run("four editors", 0x4ed1, 4, false, PER_PR)`: 4 phases x 80 steps, at most 12 documents (`:411-415`) | different mix, larger (S-2, S-3, S-5) |
| `long_test_..._tier10_stress_3_editor_1_relay_converges` (`:1534`): 3 editors and a relay at index 3 (`relay_idx: Some(3)`, `peer_seed_offset: 64`), full 48 / 24 / 32 mutations | `long_test_stress_three_editors_and_a_relay_converge` (`:1526`), seed `0x3e1`, PER_PR; the relay host also serves a **second, serving-only identity** (`RELAY_ENDPOINT_SEED`, `:426`) that editors dial as a relay (`dial_endpoint`, `:87`) | relay model differs (S-6) |
| `long_test_big_repo_offline_transfer_converges` (`:1380`): bootstrap, node 4 holds the initial document, is **shut down**, the others mutate it 3 times and create a new document, node 4 **reopens from its disk**, asserts it did not receive anything while stopped and that the new document is absent, reconnects the full mesh, asserts alignment | `long_test_stress_offline_transfer_converges` (`:1533`): A writes while B is away (**B has never connected**), C (a carrier granted `Read` on what B may read, `make_carrier`, `:945`) holds it, A is cut, B connects through C alone and settles; then everybody back, `phases` rounds of churn | different scenario (S-7) |
| (none) | `long_af_test_stress_heavy_three_editors_and_a_relay_converge` (`:1574`): 10 phases x 300 steps, 30 documents (`:416-420`), "several minutes to tens of minutes" | new |

### 11.2 Harness, operations, topology, faults, convergence

| Aspect | Old | New | Flag |
|---|---|---|---|
| Runner | generic `StressFixture` trait, one runner shared with big_sync (`stress_support.rs:65-160`); journal printed at abort with the seed (`:809-818`) | self-contained `Cluster` (`:428`), journal and `TEST_SEED` printed on failure (`fail`, `:524`) | no shared runner now: big_sync's stress and big_hive's can drift |
| Transport | **real iroh endpoints** in process (`harness/topo.rs:54,274`) | in-process `ChannelTransport` pairs wrapped in `Cuttable` (`65:e2e/nodes.rs:248`), and part-store RPC as `InProcessClient` calls straight into the peer's part store (`e2e/nodes.rs:47-62`) | **S-1**: no QUIC, no real iroh, no connection-establishment race; the part-store RPC is not on the cut transport. `big_hive_iroh` has three real-iroh e2e tests (branch 77) and no stress |
| Seeds, runtime | one default seed for all three; `#[tokio::test(flavor = "multi_thread")]` (`:1362,1379,1533`) | seed per test (`0x4ed1`, `0x3e1`, `0x0ff1`, `0x4ea7`) overridable with `TEST_SEED`; `#[tokio::test]` = **current-thread runtime** (`:1519`; the doc says "the runtime is single-threaded", `:35`) | **S-2**: the old stress ran multi-threaded (real parallel interleavings); the new one cannot reveal a data race between threads. `hub_driver.rs:829` has one multi-thread test |
| Sizes | 24/12/16 (4 editors), 48/24/32 (relay): 52 and 104 mutations | 4 x 80 = 320 steps (a step is a move, ~40 of 95 weight is a write), heavy 3000 | **S-3**: larger runs, but writes are a minority of steps (see ops) |
| Nodes / identities | 4 nodes, seeds 1..4 (+64 for the relay run), disk storage in per-node temp dirs (`:496-531`, `StorageConfig::Disk`) | 4 editors, or 3 editors + relay host + its second identity; each `Node` has its own database that outlives the hive (`TestEmbedder`, `e2e/hub_keyhive.rs:46`) | equal footing on durability (a restart reopens the same database) |
| Access model | **one** shared edit group created by the first editor; every document is created with that group as its only parent (`:580-610`); editors are `Edit` members, the relay is a group member with `Access::Relay` (`:723`); "per-doc grants would be an anti-pattern" (`:602-607`); no revocation, downgrade or regrant | up to 2 groups, documents parented to a group one time in three, direct `Read`/`Edit` grants, revokes, group add/remove (`AclOp`, `:220`), a **model** of who may do what (`Acl`, `:242-360`) checked against the owner's keyhive each settle (`check_model_matches_keyhive`, `:1273`); the relay holds `Relay` standing by a **per-document** grant at creation (`:838-841`) | **S-6**: the relay path through group membership (the group-part index) is not exercised; instead the host and its endpoint hold per-document standing. Broader ACL churn is new coverage |
| Operations | create document (30 % when objects exist; `apply_random_mutation`, `stress_support.rs:361-479`), upsert a JSON payload through `with_document` + `autosurgeon::reconcile` (`:615-648`), a 1-15 ms sleep 25 % of the time, restart a random node 8 % of steps (`maybe_restart_node`, `:509`) | `Move` weights (`:721-742`): Create 8, CreateGroup 2, Acl 14, Write 40, Connect 12, Disconnect 8, Restart 3, Breathe 8 (churn off in the offline test's first phase); writes are put, delete, text splice, and **bursts of external changes through `ingest`** (`:969-1131`) | writes now include deletes, text and `ingest` bursts; restarts are ~3 % of steps against 8 % (**S-4**) |
| Topology | per phase: `choose_active_topology` picks a random subset (2..=live) of nodes; `connect_active_topology` disconnects **all**, makes a random chain over them and adds extra edges with p = 0.35 (`stress_support.rs:260-358`); nodes outside the subset are offline for the phase | single-link moves: Connect picks a random linkable pair, Disconnect a random held link (`:743-785`); `heal` before each settle connects **every linkable pair among the members** (`:686-697`) | **S-8**: old phases ran and settled over sparse random topologies, the new settle runs over a full mesh among the members; a sparse topology is tested only by the offline transfer and by `reachable()` waiving documents that a chain of standing nodes does not reach (`:1299-1316`) |
| Fault injection | node restart on disk; disconnect-all and reconnect; a node stopped while others mutate (offline test); nothing else | `Cuttable::cut` kills a transport **while a read is waiting** (`e2e/nodes.rs:248-300`), waits for both hives to end the session (`hang_up`, `:661-684`), restarts of a node and of the relay host with its endpoint (`restart`, `:1143-1186`); the old connection is never replaced by a second before the first ends (`linkable`, `:604-633`) | **S-9**: the case the old stress allowed (a peer reconnecting while the old connection is not yet dead) panics in big_hive (`keyhive_driver/access.rs:148`, `facade/content.rs:318`) and is excluded by construction |
| Settle between phases | `wait_for_settled`: poll every node's `observed_state` (sedimentree heads, `obj_parts`, payload heads per tracked doc) every 50 ms until unchanged for `STRESS_SETTLE_STABLE_ROUNDS = 20` rounds (1 s), no deadline unless `settle_timeout` (`stress_support.rs:23,554-630`; the tests pass `None`) | `settle(members)` (`:1208-1271`): heal, then loop: judge all laws, require `pending` empty **and** the heads fingerprint unchanged for 400 ms, **fail after `SETTLE_BUDGET = 40 s`** (`:423`); every call into a hive bounded at 20 s (`bounded`, `:187`), writes at 40 s, founding 60 s | **S-10**: new has hard internal deadlines (AGENTS.md says rely on nextest); a slow CI runner fails a run the old one would finish; a stability window of 400 ms is shorter than the old 1 s |
| Final convergence | `assert_cluster_alignment` (`:899-1352`): (1) **freeze, unfreeze and settle** on every node, "pin every node at its quiescent point" so a queued event cannot drift after the check (`:906-945`); (2) reconnect the **full mesh** and `wait_for_network_rest` (admission-consumer cursors reach the event tail, `harness/fixtures.rs:399-440`); (3) poll every 500 ms until **sedimentree heads equal on every node for every tracked document, relay included** (`:966-1132`); (4) editors' **automerge heads equal and every document `Ready`** (`:1152-1296`) | per phase `judge_doc` (`:1318-1492`): readers that may read and are `reachable` agree on automerge heads; if heads are equal the **values must be equal**; `frontier_rev == tree_rev`; every acknowledged write's token is present (`ledger.tokens`); the relay's tree is non-empty and **no Document ever started on it** (`running_documents() == 0`, asserted after every step, `:706-710`); revoked nodes hold none of the poison tokens (`probe_leaks`, `:1187-1206`) and eventually learn the revocation; a restart loses nothing it held (`Held`, `:1496`) | see S-11 to S-15 |

### 11.3 Every difference, flagged

- **S-1 Transport.** Old: real iroh (`topo.rs:54,274`). New: in-process channels and in-process part-store RPC. Nothing in the stress exercises QUIC, iroh relays, handshake over a real socket, or a part-store RPC that dies with its transport (unverified: whether a cut transport leaves the in-process RPC usable; the Hub detaches the peer's driver on session loss, `facade/net.rs:890-905`).
- **S-2 Runtime.** Old multi-thread, new current-thread. A cross-thread data race or a lock held across an await on a multi-threaded runtime cannot show.
- **S-3 Size and mix.** Old: 52 or 104 mutations; new: 320 steps of which about 42 % are writes (40 of 95), heavy 3000. New covers more creation, grants and churn; the per-document write count is comparable.
- **S-4 Restarts.** Old: 8 % of steps, and every restart **disconnects every pair first** then picks a fresh random topology (`stress_support.rs:509-552`). New: 3 of 95 weight; a restart hangs up only the restarted node's links and leaves the rest of the topology alone (`:1143-1160`).
- **S-5 Payload shape.** Old: whole-state JSON `autosurgeon::reconcile` per mutation (`:615-648`), which makes concurrent writers conflict at every key. New: key puts, deletes, text splices and external-author bursts through `ingest`. Different automerge conflict surface.
- **S-6 Relay.** Old: the relay is an ordinary node, member of the shared group with `Access::Relay`, which gives it the group-part index (`:602-607,723`). New: the relay host holds `Relay` standing on every document by a direct grant at creation (`:838-841`) and also serves a second identity; the group-part path for a relay is not exercised. New adds: relay never starts a Document, and ciphertext-only storage is asserted.
- **S-7 Offline transfer.** Old: a node that **had** the document is stopped and reopened from its disk, asserted not to have received while stopped and to lack the document created meanwhile, then catches up on reconnect (`:1380-1530`). New: a node that **never** connected before gets A's history through carrier C while A is gone. Not covered at base by either: a reopened stale node catching up (it appears only as a random `Restart` move).
- **S-8 Sparse topology.** Old settles and checks phases over random chains plus extra edges and a final random spanning topology (`stress_support.rs:352-358`) before the alignment reconnects the full mesh. New settles over a full mesh among members after every phase.
- **S-9 Reconnect race.** Old reconnected pairs immediately after disconnect (`disconnect_pair`, `connect_pair`); big_hive panics if a peer's second session starts before the first ends (F51/F52, `keyhive_driver/access.rs:148`), so the new stress waits (`hang_up`). This is a **production-reachable crash that the stress hides by construction**.
- **S-10 Deadlines.** Old waits unbounded ("the waits stay unbounded: the report is evidence for a kill that arrives from outside", `:313`), reports stalls every 5 s. New fails after 40 s of not being quiet, 20 s in any hive call, 40 s in a write, 60 s in a founding, 30 s in a handshake. A slow runner turns a late convergence into a failure; the old one only logs.
- **S-11 No fence.** Old proved quiet with quiescence + freeze + unfreeze + quiescence on every node (`:906-945`) because a latched keyhive notification could start a follow-up round after quiescence resolved ("the post-quiescence drift class"). New has no fence (`wait_for_quiescence` is dropped, F77): quiet is "no law pending and the heads fingerprint unchanged for 400 ms".
- **S-12 No network-rest fence.** Old `wait_for_network_rest` waited for each node's group-part consumer cursor to reach the admission tail (`harness/fixtures.rs:399-440`). New cannot observe "the outbox is empty": the wants table is not public (only `HiveSync::rejected_payloads`), and a want in backoff (up to 60 s, `facade/content.rs:96-102`) looks like "cannot read yet". A document that is never delivered **and is waived by `reachable()`** is never noticed.
- **S-13 Relay convergence weaker.** Old: the relay's sedimentree heads must equal every editor's for every tracked document (`:966-1132`, the relay is in `nodes`). New: the relay's tree must be non-empty (`tree_rev > 0` and `loose_commits + fragments > 0`, `:1462-1474`); it is never compared with the editors' trees.
- **S-14 Tree parity not asserted.** Old compared sedimentree heads across **all** nodes; new compares only **materialized automerge heads and values** among readable, reachable nodes. Two editors with equal materialized heads and different stored trees (a missing fragment, a different loose/fragment layout) pass the new check.
- **S-15 What the new one adds.** Nothing acknowledged is lost (`ledger.tokens`), equal heads imply equal values, no reader sees anything written after its revocation (`probe_leaks`), a revoked node learns and is refused, a restart loses no tree revision or readable token, the owner's keyhive agrees with the script's model, the relay never hydrates. None of these was asserted by the old stress.
- **S-16 Known open hang.** `big-hive-known-problems.md:63-65` (P8): "A second hang at seed 2 ("the hung write") is unexplained." The new stress converts hangs into 20/40 s failures, so an unexplained hang is a flaky failure there, not a stall. Branch `stack/automata-81-stress-ab` (21 commits ahead of `499ac5a7`, not in base) adds instrumentation for it.

**Pipeline guarantees the stress leaned on and no longer gets:** (1) a receipt-ordered "content reached the worker" (P-2): the new stress reads documents, which waits (`observe`, 5 s per read) and so conflates "not delivered" with "delivered but parked" (`Unready::Waiting`); (2) the Materialized-only head shortcut (P-3): a parked or partial document is re-fetched in old, never in new; (3) per-peer routing (P-14, P-16): the stress cannot say which peer served a document.

## 12. The IO systems (the operator's "section 6")

The operator asked for this as "section 6"; that number is taken by the cabinet automerge study
below, so it is section 12 here. Scope: the non-state-machine IO of `runtime2`: `native.rs` (2,829
lines: `NativeBigRepoIo`, `IrohTransportConnect`, `spawn_native_runtime2`), `support.rs` (817),
`io.rs` (355, the seams `DocIo`/`RuntimeIo`/`Timer`/`Clock`) and `tasks.rs` (305). Target:
**equal behavioural support, not one-to-one parity** (operator, this task). Judgement words: **equal**,
**better** (how), **worse** (how), **missing**. New-side files: `keyhive_driver/hive.rs` and
`keyhive_driver.rs` (the one keyhive instance and its transactions), `cipher.rs`, `backend.rs`,
`executor.rs`, `sedimentree/*`, `sqlite/*`, `facade/net.rs`, `facade/content.rs`, `sync/*`,
`ephemeral.rs`, `hub/*`. Evidence is the code read in this lane; "unverified" is said where a call
site was not followed.

### 12.1 Storage IO (`DocIo`, `native.rs`)

| # | Old capability (behaviour, guarantee; `file:line`) | big_hive now (`file:line`) | Judgement |
|---|---|---|---|
| C1 | `persist_initial_document`, `persist_local_commits` (`native.rs:455,483-537`; `support.rs:394-640` `encrypt_staged_automerge_ingest`, `encrypt_loose_commit_with_update_op`): encrypt each change with keyhive, write commits, content keys and CGKA ops; ledger section 2.1: at least five SQL transactions per commit, memory mutated first at four places | `Cipher::prepare_encrypt` (a batch, no keyhive memory changed, `cipher.rs:1-25`; `keyhive_driver/hive.rs:508`), `settle`/`apply` after the commit (`hive.rs:645`), `Backend::commit` writes the plan's rows in **one transaction** (`backend.rs:414`); a stale epoch re-encrypts (`e2e/writes.rs:370`) | **better**: one transaction, nothing in memory before disk (ADR064 `:127-129`), batch of N changes as one preparation |
| C2 | `persist_cgka_updates_durably` (`support.rs:351-393`): CGKA update ops and secrets durable before use | the rotation's CGKA op and secret are rows of the same commit (`cipher.rs:12-14`; `keyhive_driver.rs:71-74`) | **better**: atomic with the commits that need them |
| C3 | `persist_causal_checkpoint` and `establish_pcs_root` (`native.rs:369-423,538-672`): seal a key-only checkpoint under the PCS root, mint an update op only if this node is the lowest issuer of a conflicted root, "else two nodes ping-pong >1000 persists" (`:350-372`) | **the concurrent-epoch checkpoint is built** (`dab760f8`, `214c289c`; corrected 2026-11-28, the row said "Not yet built" and **missing**): checkpoint-per-grant stays dropped (ADR065 decision 9); the Cipher decides whether one is due (`cipher.rs:323`, `uncovered_heads` over keyhive's operation graph), the Document's driver writes it (`document/driver.rs:519`, `translate.rs:460`), its id a hash of the group's operation heads and what it covers, once per change of the tree's heads | **ported-changed** (the kept case, CG1). Whether the old lowest-issuer ping-pong guard has a counterpart is not verified: the new checkpoint's id is deterministic, so two members write the same commit, but I did not read a test of two nodes racing |
| C4 | `current_causal_epoch`, `current_cgka_ops_count`, `ciphertext_epoch` (`native.rs:673-739`) | `epoch` read from the store (`hive.rs:741`), the epoch is reported with a preparation (`cipher.rs:8`), `Notice::EpochMoved` (`facade.rs:860`); the epoch on the frontier row is "not yet built" (ADR065 `:185`) | **equal** (frontier epoch pending) |
| C5 | `has_doc_write_access` (`native.rs:740-770`): own editor access, **or** a document that grants the well-known Public agent editor access | keyhive refuses the encrypt, surfaced as `Rejected::Denied` (`document.rs:580-582`), alone and in a plan (`e2e/write_api.rs:160`) | **equal** for agents; the **Public-agent path is missing** (no public agent in the pinned keyhive, `test2-coverage.md` AM10) |
| C6 | `has_doc_fetch_access` (`native.rs:771-795`) and the policy for serving | `KeylinePolicy` over current Keyline standing at each request (`sync/policy.rs`, `sync.rs` "Authorization on the wire"); `editors_among` author filter at read (`backend.rs:228`, ADR070) | **better**: current standing, a revocation applies to the next request; authorship checked at materialization (a Read/Relay member's commits never apply, `e2e/authors.rs:149`). Residual: writes by an editor after its revocation still apply (P2, `backend.rs` doc) |
| C7 | `sedimentree_heads`, `durable_sedimentree_heads`, `hydrate_tree` (`native.rs:796-922`): recompute heads from SQL metadata rows, keep the hydrated tree resident; ledger finding: whole-history decrypt + `load_incremental` per cold load | `SedimentreeStore::tree/heads` with a `rev`-keyed cache (`sedimentree/tree.rs:165-220`), `Backend::read` returns only commits and fragments the Document has not seen (`backend.rs:365`) | **better**: incremental by `seen`, stale-cache hazard is a planted fault under test (`Plant::StaleCache`); a cold load still decrypts the whole history (unverified: no snapshot cache) |
| C8 | `store_fragment` (`native.rs:923-964`) and fragment encryption (`support.rs:641-760`, `fragment_nonce_context`) | fragments commit with their commits in one transaction (`e2e/hub_keyhive.rs:254,333`); a fragment judged non-covering is stored but not re-judged after a grant (P13, `rejudge_covering`, `backend.rs:340`) | **equal**; fragment encryption call site not followed (unverified) |
| C9 | `try_decrypt_content_keyed` (`native.rs:965-1008`): open one blob, "missing keyhive document = keys not arrived = pending, not fatal" | `Cipher::decrypt` -> `Decrypted::{Plain, NoKey}` (`hive.rs:683-712`); `NoKey` parks the Document (`hub.rs` catch-up, `e2e/laws.rs:88`); store faults trap (`Fail::Store`) | **equal** |
| C10 | `decrypt_with_cached_key` (`native.rs:1009-1043`): recovered-key fast path with no CGKA and no keyhive lock; any failure is a cache miss; the cache lived in the doc worker, in memory | the key is cached **durably** per `(doc, content_ref)` (`hive.rs:753-780`, `cache_content_key`) | **better** (durable, survives restart); the in-lock fast path is not reproduced (unverified: whether `decrypt` consults it before keyhive) |
| C11 | `try_causal_decrypt` (`native.rs:1044-1268`): keyhive's `try_causal_decrypt_content` over a `NativeCiphertextStore`; returns the entrypoint then its **decrypted causal ancestors**, recovered keys surfaced so a later local child commit can build its causal envelope, including ancestors recovered through a grant; the store finds every ciphertext of a CGKA Update through a durable index (`native.rs:158-340`) | **Built since this row was written** (corrected 2026-11-28; the row said non-causal and **worse**): `Cipher::decrypt` takes the batch as one call, opens every item under the CGKA key, then walks keyhive's `try_causal_decrypt_from_keys` from the ancestors the opened items list that are still closed (`keyhive_driver/hive.rs:928-940`; `f991efa9`), in any batch order; a key found through a descendant in an earlier batch is remembered (`70093d0f`) and then stored in `kh_learned_key` so the ancestor opens on its own when its ciphertext arrives, after a reload too (`21198fae`). Conformance: Cipher contract rules 10 and 10a (`cipher.rs:155`) and tests `c362720d`, `c1f9c838`. The Update-to-blob index (`commit_blobs_by_pcs_update`) is still not used by the decrypt path; the learned-key table does that job from the other side | **equal** for the history-inclusive grant behaviour (CG6, CG11, `test2/encryption.rs:210` post-grant decrypt): a reader granted after content was written, or holding only a later epoch's key, recovers ancestors through the causal envelope. Was **worse** (confirmed by the operator; fixed by the other lane). The `initial_keys` fork case (F32) is still unported |
| C12 | `NativeCiphertextStore` content_ref cache (`native.rs:158-340`): `contains_content`, `get_ciphertext[_by_pcs_update]`, `mark_decrypted` (4 tests `:2579-2801`: durable after mark, cache identity, prefers fragment over loose, rejects plaintext blob) | `MemoryCiphertextStore` used only when generating the identity (`facade.rs:915-922`); production decrypt needs no ciphertext store: the batch's closed items are the store of the causal walk (`hive.rs:933`), and what outlives a batch is the learned-key table (`kh_learned_key`) | **replaced by** the batch plus the learned-key table (corrected 2026-11-28: was **missing** together with C11); the four old tests have no one-to-one counterpart, their guarantees (durable after mark, a fragment preferred over a loose commit) are the Cipher contract's rules 10 and 10a |
| C13 | `contains_sedimentree`, `inspect_stored_doc_blobs`, `is_document_membership_target` (`native.rs:1354-1411`) | `doc_head_state`, `doc_ids` (`facade.rs:757,722`); the membership-target question is the Keyline standing read (`facade/directory.rs:281-299 serving`) | **equal** (derived, F40, F47) |
| C14 | `create_document`, `allocate_document`, `stage_allocated_document`, `finalize_document_authority`, `delete_doc_reservation` (`native.rs:1273-1345`): five-step founding with a durable reservation, initial content and keys staged | `found_document` in one keyhive transaction with the registry row (`facade.rs:673-715`) | **worse for the cabinet** (no id-first founding, no initial content/keys, no crash-resume, F29-F34), **better for atomicity** |
| C15 | `persist_prekey_state` (`native.rs:1346-1353`) and the prekey janitor (`prekey_janitor*.rs`, spawned `native.rs:2380`) | prekey ops are rows written in the keyhive transaction (`keyhive_driver.rs:71-74`, `hive.rs:1054-1110`); refill is a boundary reaction in the plan (`prekeys_remaining`, `keyhive_driver.rs:1014`; ADR064 `:70`) | **equal** (pool floor tested at the boundary: unverified here) |

### 12.2 Keyhive and subduction calls

| # | Old capability | big_hive now | Judgement |
|---|---|---|---|
| C16 | `sync_keyhive_with_peer` (`native.rs:1412-1433`): `initiate_sync_with_request` with a durable incorporation sink awaited inline before the protocol acknowledges (`native.rs:2114-2200`), then projection wait | `NetRounds::round` runs a `SyncMode::Full` round; it is over when the reply is ingested (`facade/net.rs:61-72,487`); ingest commits in the keyhive driver's transaction (no second store: `NoStorage`, `net.rs:44-49`); the Hub coalesces rounds, defers until the admitted head catches up, cancels on disconnect (`hub.rs` "Keyhive rounds") | **better**: coalesced, deferred, cancel-safe; **missing**: a caller cannot ask for or await a round (F28) |
| C17 | `sync_doc_with_peer` (`native.rs:1434-1513`): `Subduction::sync_with_peer` with `Default` call timeout, result classified into `Exchanged/NotFound/Unauthorized/Policy(kind)/Err` | `SubductionPull::pull` (`sync/pull.rs:94-130`) | **worse** on diagnostics (rejection kinds and local policy rejections discarded, `_stats`, section 9 P-6..P-8), **better** on result (advertised heads must be held, P-1), **equal** on the call |
| C18 | `KeyhiveNotifWiring`, `spawn_keyhive_change_subscription` (`native.rs:1571-1706`): per-peer `SubscribeKeyhiveChanges` irpc stream, a newer connection supersedes, "best-effort: failures logged, never fatal" | a keyhive `Notify` command targets only connected, eligible peers, once (`keyhive_boundary.rs:159,440`); the peer's node tells the Hub (`facade/net.rs:957`, `hub/driver.rs:618`) | **better**: no second RPC stream, targeting decided in the boundary; log-and-continue gone (AGENTS.md) |
| C19 | `Runtime2EvtBridge` `SyncSessionObserver` (`native.rs:2077-2113`) feeding session events to the hub, with the `DocSyncRoundDone` ordering hack (`hub.rs` ledger finding) | none: the pull writes the tree and the Hub's change feed carries the `rev` (`hub.rs` "Routing") | **better**: no ordering hack, no per-session re-read of the tree (ADR064 `:127`) |
| C20 | the keyhive listener to hub events (`keyhive_listener.rs`; `on_cgka_op` fires before the op is durable) | `Notice` from the keyhive driver after commit (`facade.rs:860-872`) | **better** (after durability) |
| C21 | keyhive maintenance: archive compaction on a schedule, log-and-continue on failure (`native.rs:2450-2490`; INV `:94-104`) | none: keyhive state is rows, not archives (`keyhive_sqlite`); no maintenance loop (INV `:56`) | **equal** (not needed; the cache is generation-checked as before) |
| C22 | the keyhive change dispatcher task, 100 ms / 1 s debounce (`runtime2/keyhive_dispatcher.rs`, spawned last `native.rs:~2470`) | boundary `NotifyPeers` decided at commit, debounce as `next_due` (INV `:49`) | **equal** (debounce values unverified) |

### 12.3 Connections, transport, ephemeral

| # | Old capability | big_hive now | Judgement |
|---|---|---|---|
| C23 | `IrohTransportConnect::connect`/`accept` (`native.rs:1711-1989`; `support.rs:112-170`): dial iroh, `subduction_iroh` handshake, register the connection with subduction, the keyhive protocol and the change subscription, return `(peer, closed flag, end watcher)` | `ServingNode::connect`/`accept` over any subduction `Transport`: signed handshake (nonce, `MAX_DRIFT` 600 s), session, keyhive handler, ephemeral, content attach, Hub peering (`facade/net.rs:848-884,1319-1375`); iroh in `77:big_hive_iroh` (not in base), part-store RPC in `big_automata_iroh` | **equal** on establishment; **better**: transport-agnostic (browser, in-process), pinned peer identity; **worse** (corrected 2026-11-28: `connect`/`accept` now return a `Connection`, F52; the end is reported once per connection, `99611241`), iroh half not in base |
| C24 | `close` (`native.rs:1990-2075`): subduction tracks **several connections per peer**; close exactly one by its flag; keyhive adapter ownership moves to a surviving connection | one session per peer: a second connection before the first ends **panics** (`keyhive_driver/access.rs:148`, `facade/content.rs:318`); `ServingNode::shutdown` ends all (`net.rs:1376`) | **equal** (corrected 2026-11-28; was **worse**: replacement and multi-connection crashed and there was no per-connection close): a peer's reconnect replaces its old connection, a peer may hold several, and `close_connection` closes exactly one (F54; `99611241`, accounting B1-B3, ledger CN1 closed) |
| C25 | connection end watcher (`lib.rs:1326-1359` `watch_connection_end`, `ConnFinishSignal`) | the node ends the session and tells the Hub (`net.rs:890-905`); nothing for the embedder | **equal** (corrected 2026-11-28; was **missing**): each connection's end is its `Link`'s first failure or disconnect, reported once, and `close_connection` applies it before returning (F52, `99611241`); `big_node/peers.rs:540-568` can use the `Connection` it is given |
| C26 | ephemeral switchboard task and `BigEphemeral` (`native.rs:2114-2200`; `ephemeral.rs`) | `ephemeral.rs` + `NodeEphemeral` (`facade/net.rs:1167-1260`) | **better**: Keyline-gated per document topic, payloads sealed under the epoch key (`e2e/ephemeral.rs:476,551`) |
| C27 | `spawn_native_runtime2` composition (`native.rs:2114-2528`): subduction listener/manager tasks, sync handler, keyhive handler, janitor, dispatcher, ordered shutdown on a stop token | `BigHive::open` (`facade.rs:391-548`) + `serve_as` / `Peers::start` / `NodeTasks` (`facade/net.rs:691-760,1067-1125`); reverse-order shutdown that **panics** on a trapped loop (`facade.rs:588-634`) | **equal** or **better** (the open/serve split lets a hive run with no network, `e2e/multi_identity.rs:483`) |

### 12.4 Time, tasks, seams

| # | Old capability | big_hive now | Judgement |
|---|---|---|---|
| C28 | `Timer`, `Clock` seams (`io.rs:11-18`), `StdClock` (`native.rs:2530`), `TokioTimer` (`tasks.rs:67-76`) | injected `Clock` from the `Embedder` (`facade.rs:186-195`), `Timer` over `n0_future::time` (`sync/timeout.rs:1-30`) | **better**: one clock for every machine, works in the browser, no `tokio::time` in shared code |
| C29 | `TaskRuntime`/`TaskSet`: `spawn`, `abort`, `stop(timeout)` (`tasks.rs:27-130`); `Runtime2StopToken::stop` 5 s timeouts, errors ignored for connection tasks (`lib.rs:1502-1511`) | `n0_future` `JoinSet` per loop family, joined at shutdown, a panicked loop panics the shutdown (`facade.rs:301-345,588-634`); every spawned future unwraps | **equal**; **worse** only in that shutdown has no timeout (a loop that never ends hangs it; unverified) |
| C30 | `ManualTime` test clock (`tasks.rs:168-250`, 3 tests) | `big_automata::kit::Clock` and the machines' simulators (`hub/sim.rs`, `document/sim.rs`, `coordinator/sim.rs`) | **better** (deterministic simulation of whole machines) |
| C31 | `DocIo`/`RuntimeIo` seams for fakes (`io.rs:96-360`; fakes `FakeRecoveryDocIo`, `FakeChainDocIo`, `doc_worker/tests.rs`) | `Backend`, `Cipher`, `OutboxBackend`, `Pull`, `Documents` traits with test doubles (`backend.rs:150-178`, `e2e.rs` `Faulty`, `FakeCipher`) | **better**: failures are injected at the commit (`Faulty`) |
| C32 | `StagedAutomergeIngest` / `stage_automerge_ingest` (`support.rs:185-262`): turn a whole `Automerge` into staged commits | `translate.rs` (`Directory`, `Translator`) and `DocEdit`/`ingest` (`facade/edit.rs`, `facade.rs:1060`); no whole-document stage | **equal** for edits; whole-document import (`create_doc(initial)`) **missing** (F29) |
| C33 | `sedimentree_heads_payload` (`support.rs:174-184`) and the heads payload (`store/sqlite/sedimentree.rs:797`) | `SedimentreeStore::head_payloads` in the same transaction as the tree change (`sync.rs:33-47`) | **equal** |
| C34 | `CausalCheckpoint` codec and ids (`support.rs:263-347`, 4 tests `:766-805`) | none | **ported-changed** with C3 (corrected 2026-11-28: the checkpoint's id is a hash of the group's operation heads and what it covers, `cipher::checkpoint_of`, `cipher.rs:339`; no `CausalCheckpoint` codec of the old shape) |

### 12.5 Summary of the IO judgement

Worse: **C11** causal decrypt (confirmed; ancestors, recovered keys, `initial_keys`), **C17** doc-pull diagnostics, **C24** multi-connection and per-connection close (panics), **C23** end watcher (also C25). Missing: **C3/C34** concurrent-epoch checkpoint and its resolver rule, **C12** ciphertext store, **C25** connection-end signal, **C5** Public-agent write path, **C14** id-first founding, whole-document import (**C32**). Better: C1, C2, C6, C7, C10, C16, C18, C19, C20, C26, C28, C30, C31.

## 13. Above the hive: what big_cabinet's datum store dropped from the old facet store

Found by the ADR 071 lane on 2026-11-29 while it surveyed walker use sites. This is not a big_hive port row. It is recorded here so the big_cabinet move onto big_hive does not lose it. The old store is `src/daybook_core/stores.rs` with `index/facet_set.rs`, `facet_delta.rs` and `facet_ref.rs`. The new one is `src/big_cabinet/datum_store*`. Each row is **open** until the operator decides it on the big_cabinet day.

| Row | Old facet store | big_cabinet datum store | Fate |
|---|---|---|---|
| K1 | `versions(from, to)`: the write points between two versions, with their authors | none | **open**: a consumer that needs history or authorship has nothing to ask |
| K2 | `local_writer_actor` and the local-write filter (tell a write we made from one we received) | none | **open** |
| K3 | A typed event diff over consecutive versions | none | **open** |
| K4 | `reload`, `apply_external_snapshot`, `try_mutate`/`mutate_sync` | none | **open** (probably subsumed by the hive's handle; to check) |
| K5 | Facet-set queries by blob digest and by branch id | none | **open** |
| K6 | `FacetDelta` provenance | none | **open** |
| K7 | `facet_ref` plug references | none | **dropped**: plugs-specific, legitimately gone |
| K8 | The facet store's walk: a `SerialDeltaWalker` that wakes an in-memory projection, which reloads idempotently (no cursor needed) | `DatumStoreHandle` long-polls with an in-memory `after`; no walker | **open**: the cursorless walk is ADR 071's `Start::Head` plus `ack(head)` |
