# Lock audit (C74)

Status: Findings. Read-only pass: nothing was fixed, and no code changed.
Owner: lane 153
Updated: 2026-12-01
Scope: every lock in `big_hive`, `big_hive_iroh`, `big_hive_web`, `big_automata*`, `keyhive_sqlite`, `keyline_sqlite`, `sqlite_rs` and `sim_rs`, plus the `subduction` and `keyhive` fork locks as `big_hive` uses them (revs `b7a9525` and `3de53ee`). Read from the tree at `ca3e51492` (stack `automata-139d`).

## Method

- Enumerated every lock-shaped type and acquisition (`Mutex`, `RwLock`, `Semaphore`, `OnceLock`, `surelock`, `async_lock`, the SQLite writer lease, hand-written gates) and read each acquisition site, tests aside. Test harness locks (`e2e*`, `suite/`, `tests/`, `rig.rs`, `world.rs`, `bench*`) are all `std::sync::Mutex` with `.expect` over plain collections, held for a few statements; they are not tabulated.
- "Held across await" was checked two ways: clippy (`await_holding_lock` is on by default and the whole stack is clippy-clean, so no `std` guard is held across an `.await` in a function body) and by reading. Clippy cannot see a guard held through a call into a blocking function, nor `tokio`/`async_lock` guards (see F3).
- `flock`/`fs2`/file locks: none in these crates (only `big_nodule`, `big_blobs`, outside scope). The only cross-process lock is SQLite's own file locking (F4).
- Poison behaviour: every `std` lock is taken with `.expect(..)`. The repo's panic handler brings the process down, so a poisoned lock is never observed in production; "poison" below says only whether a panic *under the guard* is possible, which would make the comment "never held across a panic" false.

## Table

Columns: `holds-await`: the guard (or lease) lives across an `.await`. `IO`: blocking IO or SQL under the guard. `C31`: what the surelock migration does with it (surelock is `0.1` in `Cargo.toml:216`; only `big_automata` uses it today: `long_poll/driver.rs`, `part_store/memory.rs`, `okv/memory.rs`, `rev.rs`).

### big_hive

| # | lock | guards | acquisition sites | holds-await / IO | nesting | panic under guard | risk | C31 |
|---|---|---|---|---|---|---|---|---|
| L1 | `Opened.signers`, `Opened.keks` (`facade.rs:343`) | per-individual signer / KEK handles | `facade.rs:350,360,401,414` | no / no (clone out) | none | no | low | migrate |
| L2 | `BigHive.registered` (`facade.rs:763`) | registered individuals | `952, 1332, 1342, 1364, 1451` | no / no | none | `assert!` after guard drop | low | migrate |
| L3 | `Spawner.loops` `Arc<Mutex<JoinSet>>` (`facade.rs:706`) | document-loop tasks | `711` spawn, `1210` abort_all, `1298` take | no / no | none | **yes**: `ended.expect(..)` reaping a panicked loop runs under the guard (F5) | low | migrate |
| L4 | `ConnEnd.link` (`net.rs:351`) | session id + first link failure | `381 mark`, `394 identify` | no / no | none (calls `try_send` under it) | **yes**: `tell` does `try_send(..).expect("the notice pump outlives the node")` under the guard (F5) | low | migrate |
| L5 | `NodeSpawn.tasks` (`net.rs:503`) | node-spawned tasks | `511 abort_all` (test), `520 spawn` | no / no | none | **yes**: reaping `expect` under guard (F5) | low | migrate |
| L6 | `Waits.rounds` (`net.rs:627`) | per-peer round answer channels | `645 expect`, `664 settle`, `717 Pending::drop` | no / no | none (`send_if_modified` wakes receivers under the guard) | `assert!` after drop | low | migrate |
| L7 | `Slot.nodes` (`net.rs:776`) | running nodes of the hive | `836 fill, 845 empty_out, 860 tell, 873 tell_node, 888 node, 898 content, 909 rounds` | no / no (`try_send` to unbounded) | none | `expect` on `try_send` under guard, by design: emptying under the lock is what keeps the pump's receiver open for `tell` | low | migrate |
| L8 | `Arc<async_lock::Mutex<Access>>` (`net.rs:1177`) handed to the fork's `KeyhiveProtocol` | the node's one keyhive handle, for every peer | fork `subduction_keyhive/src/protocol.rs:285, 322, 911, 980, 1022, 1082, 1172, 1193, 1223, 1247, 1257` | **yes: held across every `Access` call, i.e. a round trip to the keyhive driver; `1082` is `ingest_events`, a full exclusive locked operation (begin_write, run, commit)** / SQL via the driver | alone | no | **medium** (F2) | needs async surelock (0.3); lives in the fork |
| L9 | `Content.named`, `KeylineCatalog.named` (`content.rs:254`, `catalog.rs:92`) | docs already named to the keyhive driver | `content.rs:278,286`; `catalog.rs:166,179` | check, then `.await name_doc`, then insert: guard not held, a TOCTOU | none | no | info: benign, `name_doc` is idempotent (`keyhive_driver.rs:1783`) (F7) | migrate |
| L10 | `Content.object_routes`, `Content.verifying` (`content.rs:329,336`) | object routes by peer; parts being re-verified | `413, 423, 436, 495, 551` | no / no | none | no | low | migrate |
| L11 | `Interests.held` (`interest.rs:117`) | per-individual interest counts | `149, 166, 175, 196 (Counted::drop)` | no / no (`watch` publish builds a set under the guard) | none | `expect` in `Drop` under guard | low | migrate |
| L12 | `DocDirectory.index` `RwLock` (`directory.rs:129`) | doc <-> view index | write: `135 (Asking::drop), 248 reserve, 298 release, lend`; read: `322, 354, ...` | no / no | none; no re-entrant read found | **yes**: `reserve` asserts, `release`/`Asking::drop` `expect` under the write guard | low (read path is per frame via the policy) | migrate |
| L13 | `Registry.docs` (`hub/driver.rs:241`) | running document loops | `254, 261, 273, 278, 286, 299` | no / no (`send` is `try_send` on an unbounded channel) | none | `panic!`/`expect` under guard (`send_to`) | low | migrate |
| L14 | `Cache.state` (`sedimentree/tree.rs:80`) | minimized-tree cache + epoch | `lock()` helper: `epoch, at, latest, insert, evict, advance` | no / no | none | no | low | migrate |
| L15 | `Hive.state` (`keyhive_driver/hive.rs:631`) | open instances, preparations, the open locked transaction | ~25 sites (`765, 805, 814, 825, 838, 892, 1080, 1165, 1189, 1406, 1416, 1538, 1757, 2135, 2149, 2187, 2206, 2214`) | no / `2214 abandon` drops the open `Transaction` (a rollback) under the guard | none | `assert!` in `close` under guard | low | migrate |
| L16 | `Inst.persisted_pending`, `Inst.listed`, `Capture.secrets` (`hive.rs:554,566,391`) | waiting events written; keys listed but unopened; prekey secrets | `1848, 2173`; `1282, 1359`; `404, 410` | no / **`1282` holds `listed` across the `open_with` decrypt walk** | none | no | low (F6) | migrate |
| L17 | `Sessions.inner` (`keyhive_driver/access.rs:123`) | session table | `161, 176, 202, 215, 225, 236, 247` | no / no | none | no | low | migrate |
| L18 | keyhive driver logical locks: `Lock{holder, waiting}`, `shared_calls: AtomicUsize`, `exclusive: AtomicBool` (`keyhive_driver.rs:1476`, `hive.rs:644`) | the exclusive lock across machines; shared keyhive calls | `AcquireLock`, `ReleaseLock`, `SharedCall` | **yes**, by design: run -> commit spans loop turns | FIFO queue; breach panics (a check, not a wait) | panics on a broken promise | low (invariant, checked) | n/a (not a mutex) |
| L19 | `Facts.inner` (`big_automata/driver/facts.rs:48`) | per-(peer, part) synced facts + subscribers | `59, 87, 100` | no / no (`try_send` under it) | none | no | low | migrate |
| L20 | `iroh Standing` (`big_hive_iroh/lib.rs:285`) | standing connections per peer for the replacement policy | `285` | no / no | none | no | low | migrate |

### sqlite_rs, keyline_sqlite, keyhive_sqlite

| # | lock | guards | acquisition sites | holds-await / IO | nesting | panic under guard | risk | C31 |
|---|---|---|---|---|---|---|---|---|
| S1 | writer lease: `writer_gate` (1 permit), `reader_gate` (`max_readers_per_db`, default 2) (`native.rs`) | the single SQLite writer / read connections | every `begin_write` / `begin_read` (see F4 list) | **yes**: a `Transaction` holds the permit across awaits | gate permits are the outermost lock; nothing is acquired under one except the connection mutex (S4) | n/a | **medium** (F4) | n/a (custom gate) |
| S2 | `Gate.state` (`native/gate.rs:41`) | permit count + FIFO ticket queue | `69, 83, 105, 165, 189` | no / no (wakers cloned, woken after the guard is gone) | none | no | low: strict FIFO, so an alive but unpolled front waiter blocks later waiters by design | migrate |
| S3 | `init_lock` `tokio::sync::Mutex<()>` (`native.rs:522`) | one-time migrations | `593` | **yes**: guard held across writer-lease acquisition and the migration `call` | takes S1 writer under it | no | low: no cycle found (anything holding the writer has `initialized == true`; eviction needs the writer) (F3) | async surelock |
| S4 | per-slot `Arc<StdMutex<RusConnection>>` (`native.rs:453`) | a SQLite connection | `604, 692, 716, 727, transaction.rs:27,47,81,272, exec.rs:129,135` | no / **SQL under the guard**: on a pool worker, or on the executor thread under `Inline` | under S1 only | no | low (exclusivity is S1's; this mutex only makes the connection `Sync`) | migrate |
| S5 | pool `rx` `Arc<StdMutex<Receiver<Job>>>` (`native.rs:912`) | job queue shared by 4 workers | `922` | blocking `recv()` under the guard, by design (idle workers queue on the mutex) | none | no | low | migrate |
| S6 | `SerialQueue.state` (`exec.rs:203`) | in-order closures of one transaction | `212, 221` | no / no | none | no | low | migrate |
| S7 | `DbInner.writer / readers / overflow / last_used / initialized` (`native.rs:515-525`) | idle connection slots, eviction state | `drain_overflow 672-678`, `lease_inner 647-649`, `return_slot 584`, `Lease::drop 576`, `evict_if_idle 887-893`, `ensure_initialized 590-612` | no / no | **`overflow` -> `writer` / `readers`** in `drain_overflow`; elsewhere each taken alone. One consistent order | no | low | migrate, and the one real nest to express as levels |
| S8 | `RuntimeInner.databases`, `last_sweep` (`native.rs:405-407`) | database registry for idle eviction | `423, 440` | no / no | none | no | low | migrate |
| S9 | `INSTR_SQL_CALLERS` global (`native.rs:365`) | INSTR caller histogram | `394` | no / `force_capture` backtrace on every 16th lease runs just before | none | `.unwrap()` | low: INSTR, droppable | n/a |
| S10 | web `gate: tokio Semaphore(2^20)` + `readers: Mutex<usize>` (`web.rs:457-459`) | the one browser connection: writer takes all permits, a snapshot takes one | `begin_write 669`, `begin_read 681-686`, `WebRead::release 635` | **yes**: a snapshot or write holds its permit across awaits | `gate` then `readers` | `expect` in `Drop` | **medium: a read or a write requested while the same task holds the other self-deadlocks the browser worker (F1)** | async surelock for the mutex; the semaphore stays |
| S11 | `SharedTx.slot` (`shared.rs:49`) | the open write transaction routed handles share | `81, 95, 108, 116` | no / no (an `Arc<W>` clone is held across the call) | none | `close` panics if a call still holds it | low (documented) | migrate |
| S12 | `Memo.entries` (`keyline_sqlite/memo.rs:38`) | verified-certificate memo | `66, 85` | no / no (a clone under the guard) | none | no | low (F6) | migrate |
| S13 | `Route.staged` (`keyline_sqlite/store.rs:73`) | certificates staged until commit | `151, 162, 413` | no / no | none | no | low | migrate |
| S14 | `keyhive_sqlite` | no production lock (only `suite/plans.rs`) | n/a | n/a | n/a | n/a | n/a | n/a |

### big_automata*, sim_rs

| # | lock | guards | sites | holds-await / IO | nesting | risk | C31 |
|---|---|---|---|---|---|---|---|
| A1 | `ReplayService.server` `Mutex<ReplayServer>` (`big_automata_rpc/serve.rs:68`), `InProcess.server` (`in_process.rs:51`) | the replay session table, all clients | `serve.rs:94` via `server()`; `in_process.rs:141,157,176` | no / `sweep(now)` walks the whole table on every update, under the guard | none | low (F6) | migrate |
| A2 | surelock: `LongPoll.inner` (`long_poll/driver.rs:99`), `MemoryPartStore.state`, `MemoryOkv.state`, `Projection.scratch` (`rev.rs:287`) | long-poll machine; in-memory stores; page scratch | closures via `with`/`lock_scope` | no (`clippy.toml` bans a surelock guard across await) | none | low | already surelock 0.1; bump |
| A3 | `kit::calls::turn::OneTurn` `Semaphore(1)` (`calls.rs:231`) | test-support turn | `259` | **yes**, by design (it is the turn) | none | n/a: `test-support` only | n/a |
| A4 | `driver/memory.rs:43`, `part_store/memory/access.rs:43` | in-memory test doubles | `50-92`; `105` | no / no | none | n/a (compiled in, used as fakes) | migrate |
| A5 | sim_rs: `Link.profile / tap / rng / pipes`, `Pipe.last_due / pending`, `Network.links / profile`, `Trace.events` | simulated network state | `link.rs:160-457`, `net.rs:251-281`, `trace.rs:60,70` | no (the `recv` guards are per statement) | **`last_due` -> `rng`, `profile`** (`send`); **`links` -> `profile`** (`route`); `set_profile` takes `profile` and `links` in separate statements, so no inversion | low; `send` calls the user's tap closure **under the `tap` guard**, so a tap that re-enters `set_tap`/`send` self-deadlocks (test infra) | migrate |

### Fork locks, as big_hive uses them

| # | lock | guards | holds-await / order | risk |
|---|---|---|---|---|
| X1 | `subduction_core::Subduction`: `connections`, `multiplexers`, `subscriptions`, `outgoing_subscriptions`, `reconnect_backoff` (`async_lock::Mutex`, `subduction.rs:188-223`), `nonce_cache`, `remote_heads.recv_counter`, `multiplexer.pending`, `stored.terminal` (`spin::Mutex`) | peer sessions, per-connection muxes, subscriptions | order stated in the fork: `connections` (outer) -> `multiplexers` -> `subscriptions` / `outgoing_subscriptions` (`disconnect_all 742-754`, `register_connection 887-917`, `teardown 798`). Read at those sites, no inverse order found; `propagate_subscription` explicitly drops `connections` before `outgoing_subscriptions` and never holds either across `sync_with_peer`. The `connections` guard **is** held across `.await`s (`clear_stale_outgoing_claims`, `remove_session_from_subscriptions`), but only to take locks lower in that order | low (sampled, not exhaustive) |
| X2 | `subduction_keyhive::KeyhiveProtocol`: `keyhive: Arc<Mutex<K>>`, `peers`, `requested`, `syncpoints`, `awaiting_confirmation`, `cache` (`protocol.rs:126-142`) | per-node protocol state | `keyhive` is the L8 lock. The others are short map locks (57 `.lock().await`s, not individually read) | see F2 |
| X3 | `subduction_ephemeral::EphemeralHandler`: six `async_lock::Mutex` maps (`handler.rs:91-121`) | topic subscriptions, nonce cache, inflight sends | not read in depth | unaudited |
| X4 | `keyhive_core`, `keyline` (fork `3de53ee`) | keyhive's own internals | not read; big_hive reaches keyhive only through the driver loop (one task), so keyhive's locks are not contended by big_hive | unaudited |

## Lock orders, in one place

No inversion found. The nests that exist:

1. `sqlite_rs`: gate permit (S1) -> connection mutex (S4); `overflow` -> `writer` / `readers` (S7, only in `drain_overflow`).
2. Fork: `connections` -> `multiplexers` -> `subscriptions` / `outgoing_subscriptions` (X1).
3. sim_rs: `last_due` -> `rng`, `profile`; `links` -> `profile`.
4. Logical, not a mutex: the keyhive driver's exclusive lock is taken only with no keyhive call in flight; SQLite's writer is held from `Begin` to `Commit`; the protocol's `Mutex<Access>` (L8) is held across calls into the driver. The driver never calls back into the protocol while holding either (`Notice::Notify` is `try_send`), so no cycle.

## Findings, by severity

### F1 (medium; a testing gap with the largest blast radius): the browser backend's reader/writer exclusion is enforced by convention

`WebDb` has one connection and one semaphore: a write takes all `2^20` permits, a snapshot one (`web.rs:90, 669, 681`). So on the browser, a task that holds a snapshot and calls `begin_write` waits for itself, and a task that holds the writer and calls `begin_read` waits for itself. The worker is one thread, so the hive stops with no error and no panic. Native has a separate reader gate (`supports_concurrent_readers` is true), so **no native test can produce this**; only the playwright e2e can, and only on the paths it drives.

The code is disciplined about it: reads are ended before writes (`facade.rs:453-468`, `sedimentree/write.rs:939-944`), `apply_in` takes the caller's executor, and routed handles use `SharedTx::reader` precisely to avoid a second snapshot under the writer. I read the ~15 sites that open both kinds in one function (`facade.rs`, `sedimentree/write.rs`, `keyhive_driver/hive.rs`, `big_automata_sqlite/okv.rs`, `store.rs`) and found none that overlaps. That is a read of the current tree, not a guarantee: the next `begin_read` added under a transaction passes every native test and hangs the browser.

Not pinned red: there is no violation to pin. The pin to write is infrastructure: a `SqliteDb` wrapper over `Database` whose `begin_read` and `begin_write` share one exclusive-writer gate (the `web.rs` semantics), which the two-hive and sedimentree suites can run against, with a poll-once check (no timeouts) that fails fast instead of hanging. `suite/plans.rs`, `recording.rs` and `executor/suite/flaky.rs` already wrap `SqliteDb`, so the shape exists. Recommended as the C74 follow-up.

### F2 (medium; latency and flattened concurrency): the protocol's `Mutex<Access>` is held across a whole driver round trip, for every peer

`net.rs:1177` gives the fork `Arc<async_lock::Mutex<Access>>` (the comment there says it "guards nothing"). It does guard something: the fork takes the guard and awaits the call under it (`protocol.rs:285, 1022, 1082, ...`). `1082` is `ingest_events`, which `Access` answers by awaiting `Handle::ingest`, i.e. the whole exclusive locked operation: `AcquireLock`, `begin_write`, run, commit. Every other keyhive frame of every peer on that node (a `Serve` read, a pending-hash query, a contact card) queues behind it on the async mutex, although the driver is built to run shared-lock calls concurrently (`keyhive_driver.rs`, "The shared lock and the exclusive lock").

Because the driver would also queue shared calls behind an exclusive operation, the extra cost is the loss of shared-with-shared concurrency, plus FIFO head-of-line behind one slow peer's ingest. I found no deadlock: the guard holders wait on the driver loop, and the driver loop never awaits the protocol. Not pinned: observing it needs a two-peer node with a gated driver (`registration_gate`-style hook) and a real `KeyhiveProtocol`; I did not build that in a read-first pass. Candidate fix (not applied): hand the fork a non-locking `Access` (`Arc<Access>` where `Access` is already a cheap clonable handle), or make the fork's `keyhive` field `Arc<K>`. It is the fork's `Mutex<K>` shape that forces this; it is also where C31 cannot help.

### F3 (medium; tooling gap): the clippy ban on `tokio::sync::Mutex` guards does not fire

`src/clippy.toml` lists `tokio::sync::Mutex` in `await-holding-invalid-types`, but the lint matches the **held type**, which is `tokio::sync::MutexGuard` / `OwnedMutexGuard`. Evidence: `sqlite_rs/native.rs:593` holds `let _guard = self.inner.init_lock.lock().await;` across `lease_inner(true).await` and `runtime.call(..).await`, and `cargo clippy -p sqlite_rs --all-features` is silent. The `surelock::mutex::guard::MutexGuard` entry does name the guard and works. `async_lock` guards (every lock in the forks and L8) are not listed either. This hold is currently safe (S3: no cycle), but the config gives false assurance that futurelock-prone guards are caught. Fix, when the pass allows: list the guard types (`tokio::sync::MutexGuard`, `tokio::sync::OwnedMutexGuard`, `async_lock::MutexGuard`, `async_lock::MutexGuardArc`) and allow `init_lock` explicitly with its reasoning.

### F4 (medium; starvation and a cross-process panic): everything shares one SQLite writer, held across awaits

Writer holders that stay across awaits (all through `begin_write`/`parts.begin()`): the keyhive driver's `locked.tx` from `Begin` through `Run` to `Commit` (`hive.rs:1507, 1600, 2149`), the executor commits (`executor.rs:548, 652`), `sedimentree/write.rs:970, 996`, `declared.rs:202`, `group_parts.rs:592` and `group_parts/work.rs:303` (one chunk per transaction; now 250 per lane 152, ~100 ms), `facade.rs:485`, `big_automata_sqlite` (`store.rs`, `okv.rs`, `cursors.rs`) and `keyline_sqlite/store.rs:419`. The gate is strict FIFO, so a long hold delays every other writer; there is no re-entrancy detection, so a task that holds the writer and awaits another `begin_write` on the same database never returns (none found; same class as F1).

Two sharper edges, both unproven in practice:

- `busy_timeout` is 5000 ms (`ConnSlot::open`) and the keyhive driver treats a surviving `SQLITE_BUSY` as a panic (`keyhive_driver.rs`, "Errors"). In one process the gate prevents BUSY. With a second process on the same file (the day node/CLI split) a contended write blocks a pool worker for up to 5 s under its connection mutex, then panics. Four pool workers serve every database of the runtime. If more than one process may ever open a hive database, this needs a policy (a lock file, or refuse to open).
- `Inline` runs SQL on the executor thread under `connection.lock()` (S4): fine on one thread, a stall of the whole executor on a slow statement.

Not pinned: it is the designed single-writer model; the bound on hold time is the work-chunk sizes, which are lane 152's.

### F5 (low): "never held across a panic" is false at five sites; all are process-fatal anyway

A panic under the guard poisons the lock and the next acquirer panics with an unrelated message, so a crash reads as two. Sites: `Spawner::spawn` (`facade.rs:711`) and `NodeSpawn::spawn` (`net.rs:520`) reap a panicked task with `.expect` under the `JoinSet` guard; `ConnEnd::tell` (`net.rs:372`, via `mark`/`identify`) `expect`s a `try_send` under `link`; `DocDirectory::reserve`, `release` and `Asking::drop` assert under the write guard (a panic in a `Drop` can also abort during unwind); `Registry::send_to` panics under its guard. With the process-wide panic handler all of these end the process, so this is diagnostics, not correctness. If a panic were ever caught (a wasm host, a test harness using `catch_unwind`), the poison would cascade.

### F6 (low): CPU or sizeable work under a short lock

`Inst.listed` (`hive.rs:1282`) is held across the whole `open_with` decrypt walk, serializing concurrent hydrations of different documents under the shared lock (the comment says a few statements); `ReplayService.server.sweep` walks the whole session table under the global table mutex on every `UpdateSession` (`serve.rs:131`); `Memo` clears itself at `CAPACITY` (a cliff, not a bound); `Interests.publish` rebuilds a `BTreeSet` under `held`; the INSTR backtrace capture (`native.rs:380`) runs on every 16th lease on the caller's thread. None blocks the executor for long at today's sizes.

### F7 (info): check, await, insert on `named` (`content.rs:278-286`, `catalog.rs:166-179`)

Two concurrent first uses of a document both call `name_doc`. It is idempotent (`keyhive_driver.rs:1783` accepts the same `(keyhive_doc, who)` again), names are never removed, and the second reply is just a second ack. Benign; a comment at the site would help the next reader.

## Cross-reference to C31 (surelock migration)

- What it covers: L1-L7, L9-L17, L19, L20, S2, S4-S8, S11-S13, A1, A4 and A5 are short `std` mutexes over plain collections with no await; they migrate mechanically.
- What the migration should encode: the real nests are few (S7 `overflow` -> `writer`/`readers`; sim_rs `last_due` -> `rng`/`profile`, `links` -> `profile`); give them levels so a future inverse order fails to compile. Most locks have no nest and need none.
- What it cannot help: L8 and X1-X3 (the forks' `async_lock`; changing L8 needs the fork or a non-locking `Access`, F2), S1/S10 (the writer lease is a semantic lock, not a mutex), S3 (the one `tokio` guard held across awaits: needs surelock 0.3's async lock, and the clippy entries in F3 fixed first).
- Poison: surelock's behaviour on a panic under a guard should be checked before the sweep; F5's sites assume `.expect` poison semantics.
- Drop contexts: `Gate`'s `Permit::drop`, `Counted::drop`, `Asking::drop` and `Pending::drop` take locks in `Drop`; surelock's scope style needs a form that works there.

## Red pins

None added. The two hazards worth pinning are infrastructure rather than a test of present behaviour: F1 needs an exclusive-reads `SqliteDb` wrapper and F2 needs a gated two-peer node. No lock-order inversion, no guard held across an await that another task needs, and no `std` lock blocking the executor beyond `Inline`'s by-design case was found in the code read, so there is nothing to force red. Everything above that I did not read in depth is marked so (X3, X4, the 57 short `async_lock` map locks of X2).
