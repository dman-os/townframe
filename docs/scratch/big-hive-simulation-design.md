# big_hive whole-system simulation: design

Status: Design, with the operator's decisions in section 8; sections 1-7 are the research lane's proposal. Source tree: detached `a3a8c0a8`. Every claim carries `file:line` or says "unverified". Paths are relative to `src/` unless they start with `~`.
Owner: the automata lane.
Updated: 2026-11-28
Scope: deterministic whole-system simulation of big_hive and big_automata (executor, clock, network, crash points, scenario classes), to replace the stress harness as the main integration test.

Pins actually in use (the brief named `029a067`; the lock holds two subduction revs): `big_hive` imports `subduction_core::effects::config::Config` (`big_hive/facade/net.rs:104`), so it builds against subduction_core 0.21.0 at `029a067` (`Cargo.lock:16310`, `~/.cargo/git/checkouts/subduction-f25be48f3e0f6e8a/029a067`). The older `5f41812` (0.18.2, no `effects/`) is the root pin (`Cargo.toml:295`) for other crates. Keyhive for the hive is the keyline-era `841571b` (`Cargo.toml:411-415`, `~/.cargo/git/checkouts/keyhive-a06ceed0eb8b6077/841571b`).

---

## 0. Summary

1. **Most of the plumbing already exists.** The hive takes its clock, entropy, database, seeds and KEKs from an `Embedder` (`big_hive/facade.rs:221-246`). Every driver takes a `Clock` (`big_automata/kit.rs:13`) and spawns nothing (the embedder spawns). The facade's only spawn abstraction is `n0_future::task::spawn`, which is `tokio::spawn` natively (`n0-future-0.3.2/src/task.rs:4-7`). Subduction takes its spawner, timer, storage, signer and policy as effects. `Transport` is a 3-method byte trait. `PeerRpc` is a 6-method typed trait. `SqliteDb` is a trait whose `commit` is a static fn, so a fault wrapper is possible. `sqlite_rs` has an `Inline` executor (no threads).
2. **So the recommendation is not madsim and not turmoil.** It is a small harness on a **tokio `current_thread` runtime with a paused clock and a seeded RNG** (`tokio_unstable` is already on: `.cargo/config.toml:2,14,23`), plus our own simulated network (implementing `Transport` + `PeerRpc`) and our own faulting `SqliteDb`. Section 4.1 gives the reasoning and the one real reason to reconsider madsim.
3. **What blocks "same seed gives identical trace" today** (details in section 2, ranked in section 7): unseeded `rand::random()`/`Uuid::new_v4()` in big_automata drivers; `HashMap`/`HashSet` with `RandomState` as the crate-wide `Map`/`Set` alias; SQLite `Pool` worker threads (fixed by `Inline`); wall-clock reads inside subduction's iroh client/server and our `net.rs`/`ephemeral.rs`; two `futures::select!` (random branch order) in the pumps.
4. **Step 1 is small** (about 1 week): run an existing two-hive e2e under the paused-clock single-thread rig with seeded Embedder rng and Inline SQLite, hash a semantic trace, run twice, diff. The diff finds the remaining nondeterminism empirically; the audit below predicts what it will find.

---

## 1. What the daybook stress does, and why it found what big_repo's stress did not

Files: `daybook_core/sync/tests/stress.rs` (1,734 lines), `ladder.rs` (1,331), `tests.rs` (3,457).

### 1.1 What it drives

- **The whole app node, not the sync library.** `boot_sync_node` (`daybook_core/sync/tests.rs:1458-1561`) builds blobs repo, plugs repo, `DrawerRepo`, config, dispatch, progress, init and local-state repos, `Rt::boot` (with the production blob workers; `spawn_blob_workers`, `tests.rs:1411-1424`) and `IrohSyncRepo::boot`. It is the production boot path.
- **Real transport:** real iroh endpoints and routers; peers are connected through clone tickets (`stress.rs:367-425`).
- **A randomized app workload** (`stress.rs:18-26, 252-262, 1312-1600`): create doc, modify doc at heads, create branch from heads, modify branch, delete branch, put blob and attach. Targets are picked from what the node currently sees (`pick_doc_id`, `stress.rs:1626-1700`), so the workload is state-dependent. Writes use `update_at_heads` with heads read just before, so concurrent edits on other nodes produce real divergence and merges.
- **A scripted phase structure** (`stress.rs:33-250`): random connected partial mesh (45% extra edges, `stress.rs:264-287`), 32 mutations spread over 4 nodes, settle; then **offline transfer**: one random node is stopped (`stress.rs:140-153`), the others keep mutating (16 events), the node reopens from its on-disk repo (`open_sync_node`, `stress.rs:182`), the topology becomes a full mesh, settle.
- Seeded by `utils_rs::testing::test_seed(DEFAULT_STRESS_SEED)` (`stress.rs:41`): the script (events, targets, edges) is a pure function of the seed; the execution is not.

### 1.2 Fault injection

There is very little, and it is coarse:

- **Node stop and reopen** on the same repo directory (`stress.rs:140-190`).
- **Partial topology** (nodes not directly connected must converge through intermediaries).
- **Backoff shortened** through an env var (`DAYB_SYNC_MAX_BACKOFF_SECS=5`, `stress.rs:38-40`, marked FIXME there).
- Everything else is *ambient* nondeterminism of a real multi-thread tokio runtime (`#[tokio::test(flavor = "multi_thread")]`, `stress.rs:33`), real iroh timing and real SQLite worker threads. That ambient interleaving is the fault model: it is rich but unreproducible.
- There is no message drop, delay, duplication or reorder, no mid-operation crash, no storage failure, no partition other than "not connected yet" or "node stopped".

### 1.3 Invariants it checks (after each settled phase, `stress.rs:695-820`)

1. **Network rest**: each node's sync workers have nothing unsettled for the connected peers and required parts (`wait_for_network_rest`, `daybook_core/sync.rs:1237-1265`), then a quiescence freeze/unfreeze/settle barrier on every runtime (`stress.rs:719-767`).
2. **Drawer doc-set parity** and **branch-head parity** between every node pair (`wait_for_doc_set_parity`, `wait_for_doc_head_parity`, `stress.rs:1080-1215`).
3. **big_repo sedimentree head parity** per document, plus materialization state and a diff of the big_sync store snapshots (`assert_big_repo_sedimentree_parity`, `stress.rs:888-990`).
4. **Blob hash parity** across nodes (`assert_blob_parity`, `stress.rs:1217-1280`).
5. Failure diagnostics: stuck-doc reports with a diagnostic timeout and temp root retention (`stress.rs:431-690`).

All of these are **convergence-at-quiescence** checks. There is no continuous check, no "nothing acknowledged is lost" check, no authorization check (daybook stress has one user, no revocation).

### 1.4 Why it caught what big_repo's stress did not (inference from the code; the original findings history is not in the tree)

- **The app writes concurrently with sync.** Rt workers (blob pin/inventory derivation, dispatch, facets) write back into the same docs while sync is running. big_repo's stress drove only the library API.
- **State-dependent, branch-heavy workload.** Branch create/delete at heads, heads-based updates and blob attach hit sedimentree/materialization paths a flat put/get workload never reaches.
- **Whole-app restart.** Reopening the entire node from disk checks every persisted cursor, inventory and worker state together, not just the repo.
- **Real boot path**, so lifecycle ordering (e.g. the inventory-writer teardown law, `tests.rs:200-250`) and cross-component races exist at all.
- **Parity measured in the app's vocabulary** (drawer entries, branch heads, blobs), which sees divergence that library-level head equality hides.

The lesson for us: coverage came from **driving real higher-level code with a real workload and checking app-level observables**, not from more random library calls. A simulation must keep that property: run the real facade (`BigHive`, `ServingNode`), not a model of it.

### 1.5 Comparison with big_hive's stress (`stack/automata-65-hive-stress:src/big_hive/e2e/stress.rs`, 1,576 lines)

Stronger than the daybook stress in its checks:

- Laws judged after each quiet phase (`stress.rs` header, lines 1-50 of that file): convergence of heads and values among nodes that may read; nothing acknowledged is lost (unique commit-message tokens per write); relays hold ciphertext only (`running_documents == 0`); no reader sees anything after revocation (probed periodically); a restart loses nothing; the script's access model equals the keyhive's effective power.
- Fault surface: connections made and cut (`Cuttable`, `e2e/rounds.rs:26-86`), node restarts, grants/revokes direct and via groups, external-change bursts.
- Topologies: four editors; three editors + relay; offline transfer (`stress.rs:1519-1576`).

Weaker or the same:

- It states its own limit in its header: "What the seed does not fix: a document's identity (keyhive draws a fresh signing key for it), the wall-clock timing of the hive's own background tasks ... and SQLite's worker threads. ... a failure is reproduced by its seed, not by a trace." Its waits use a 40 s wall-clock budget (`SETTLE_BUDGET`, `stress.rs:423`).
- The `Cuttable` cuts only the subduction `Transport`. The part-store RPC is `InProcessClient` calling the peer's `InProcessServer` directly (`big_hive/e2e/nodes.rs:60-75`), so a "partition" in the e2e rigs still lets content RPCs through. A simulated network must cut both planes together.
- Faults are cut/restart only: no delay, drop, duplicate, reorder, no storage faults.

Direction: keep the laws (they are the valuable asset), replace the *driver of time, scheduling and faults* under them. The laws move into the simulation as continuous or phase-end checkers; the stress's generator becomes one workload among scenario classes.

### 1.6 Existing sim-like assets to build on

- Machine-level deterministic sims: `big_hive/document/sim.rs` (virtual clock, crash drops all machines and keeps the world, checks after every step; `SIM_TRACE=1`), `big_hive/coordinator/sim.rs`, `big_automata/durable_outbox/tests/sim.rs`. These prove the machines; the gap is the integration layer (real drivers, real stores, real keyhive, several hives).
- Driver-level fault backend: `HubWorld` with `fail_next(Fail::Before|After)` (`big_hive/e2e/hub_driver.rs`, used by `hub/driver_faults.rs:1-6`, `e2e/laws.rs:20-37`): the template for commit-point faults.
- `TestEmbedder` (`big_hive/e2e/hub_keyhive.rs:48-101`): the embedder seam, with `OsRng` and `web_time::Instant::now` to be replaced.

---

## 2. Nondeterminism audit

### 2.1 The schedule: who spawns, through what

| Site | Mechanism | Notes |
|---|---|---|
| Hub / Document / Keyhive / Coordinator / durable_outbox / long_poll / replay drivers | **Spawn nothing.** The loop future is returned for the embedder to spawn (`big_automata/kit/calls.rs:10-11`, `durable_outbox/driver.rs:4`, `big_hive/hub/driver.rs:193-198`, `big_hive/document/driver.rs:9`, `big_hive/keyhive_driver.rs:526`) | Good: the schedule belongs to the facade/embedder. |
| Facade loops | `n0_future::task::spawn` at `big_hive/facade.rs:641` (keyhive loop), `:737` (pump), `:762-763` (plans, hub), `:983` | `n0_future::task::spawn` is `tokio::spawn` natively (`n0-future-0.3.2/src/task.rs:4-7`); ADR 039 section 2 forbids direct `tokio::spawn` in shared code (`docs/adrs/2026-11-19-browser-runtime.md:55-65`). The grep over non-test big_hive/big_automata finds no direct `tokio::spawn`. |
| Document loops | `Spawner` over `JoinSet` (`facade.rs:517-531`, `JoinSet::spawn`), through the `Spawn` trait the Hub driver takes (`hub/driver.rs:198, 1400`) | Seam exists: a sim `Spawn` impl could record spawn order. |
| Content loops | `JoinSet` (`facade/content.rs:288, 331, 365`) | Same. |
| Net | `NodeSpawn::spawn` (`facade/net.rs:384-388`), listener/manager/router tasks (`net.rs:800-835`), node pump (`net.rs:1288`) | All `n0_future::task::spawn`. |
| Subduction | `Spawn<Sendable>` effect = `NodeSpawn` (`net.rs:395-398`); spawner trait `subduction_core/src/spawn.rs:24-28` | Injectable; ours already. |
| e2e rigs | `tokio::select!` in `Cuttable::recv_bytes` (`e2e/rounds.rs:75`), `tokio::select! { biased; ...}` in test helpers (`e2e.rs:1144`), `#[tokio::test]` (current-thread default) in `e2e/*`; `HubWorld` etc. | Random-branch `select!` in test code: replace with the sim transport. |

**Verdict on the schedule:** one abstraction (`n0_future` => tokio) and no direct tokio use in shared code. A tokio `current_thread` runtime executes tasks in FIFO order with no work stealing, so the *task schedule* is deterministic if (a) nothing wakes from another OS thread, (b) time is paused, (c) `select!` randomness is seeded. (a) fails today only because of `sqlite_rs` Pool workers (2.4). (c): `tokio::select!` draws from a thread-local RNG seedable with `tokio::runtime::Builder::rng_seed` under `tokio_unstable` (already configured at `.cargo/config.toml:2,14,23`); this API is unverified against the tokio version in use (1.52-1.54 in the registry), check at build time.

Random-order `futures::select!` (not biased) occurs at two non-test sites:
- `big_hive/facade.rs:1193` (notice/fault/stop pump),
- `big_hive/facade/net.rs:1319` (node pump: events/lost/stop).

`futures` seeds its shuffle from a global atomic counter hashed with `DefaultHasher::new()` (fixed keys), per thread (`futures-util-0.3.34/src/async_await/random.rs`), so it is deterministic *within a fresh process* but depends on how many threads/selects came earlier; under nextest (process per test) it is stable, in a shared process it is not. Fix: `select_biased!` (all driver code already uses it: `kit/calls.rs:125,154`, `durable_outbox/driver.rs:276`, `driver/run.rs:609`, `ephemeral.rs:573`), choosing an explicit priority. **Easy.**

### 2.2 Time

Machines are sans-IO and take `now` as a parameter (`hub.rs:8-10`, `keyhive_boundary.rs:3-10`, `document/inputs.rs:2`). Drivers read it from the injected `Clock = Arc<dyn Fn() -> web_time::Instant>` (`kit.rs:9-13`): `hub/driver.rs:1037,1049,1148,1364`; `keyhive_driver.rs:1327,1353,1917`; `coordinator/driver.rs:215`; `document/driver.rs:545,772`. Embedder supplies it (`facade.rs:231-234, 615`), shared by `SqlitePartStore::open(db, clock)` (`facade.rs:627`). `web_time::Instant` is std's `Instant` natively (`kit.rs:6-9`), so a paused-tokio clock (`tokio::time::Instant::now().into_std()`) can feed it. **A virtual `Clock` is one line in the embedder.**

Sleeps and timers go through `n0_future::time` (= `tokio::time` natively, `n0-future-0.3.2/src/time.rs:7-10`):
- driver wait arm: `kit/calls.rs:148` (sleeps `due - now`, so consistent with the injected clock as long as both are virtual);
- long-poll: `RuntimeTimer` `long_poll/driver.rs:33-42`, sleep at `:248`;
- facade polling: `facade.rs:778` (`until_evicted`, 2 ms poll);
- subduction call deadlines: our `Timer` (`big_hive/sync/timeout.rs:20-31`, `n0_future::time::timeout`).

Clock reads that do **not** go through the `Clock`:

| Site | What | Fix |
|---|---|---|
| `big_hive/facade/net.rs:1641-1645` (`now()`), used at the handshake `net.rs:1540` | `web_time::SystemTime::now()` for the handshake timestamp (peer drift limit `MAX_DRIFT = 600 s`, `net.rs:171`) | Take wall time from the `Embedder` (a second method, or derive from `Clock` + base). Easy. |
| `big_hive/ephemeral.rs:207-218` (`WallClock`), used `:486` and in the handler type `net.rs:~400` | Wall clock for ephemeral message age | Make `WallClock` an embedder-provided type parameter. Easy to moderate (a type parameter on `EphemeralStack`). |
| `subduction_iroh/src/client.rs:102`, `server.rs:105` | `TimestampSeconds::now()` | Not used by us: we call `handshake::initiate` ourselves with `now()` and `Nonce::random()` (`net.rs:1535-1542`) and iroh is outside the sim. |
| `subduction_core/src/multiplexer.rs:162`, `metrics.rs:144`, `storage/metrics.rs`, `peer/counter.rs:133` | `Instant::now`/`SystemTime::now` for request timestamps and metrics | Unverified whether any feeds a decision rather than a metric (`multiplexer.rs:162` stores `(Instant::now(), tx)`, likely request age). Check in step 1 by trace diff. Low risk. |
| `sqlite_rs/native.rs:924` (`last_sweep: Instant::now()`) and the idle-eviction sweep | Connection idle eviction on real time; `Inline` sweeps at lease time | Affects only whether a connection is open, not logical state. Ignore; trace must not record it. |
| `big_automata/kit/calls.rs:309,315` | `tokio::time::timeout` | In the part of the file after `:300`, likely a test module (unverified); paused tokio time covers it either way. |
| `big_hive/executor/suite*.rs:140,167`, `keyhive_boundary/conformance.rs:208,966` | `web_time::Instant::now` | Test-only suites. |

Backoffs are machine config evaluated against `now` (`hub.rs:316-324`, `keyhive_boundary.rs:294-298`, `document.rs:438-440`, `facade/content.rs:107-108`, `kit/scheduler.rs:19`); the e2e config shortens them (`e2e/nodes.rs:~270`, 20-200 ms). In virtual time these are free: no need to shorten them, which is itself a coverage gain (real backoff values get exercised).

### 2.3 Randomness

Injectable today: keyhive's entropy (`Embedder::rng`, `facade.rs:239-240`, wired at `facade.rs:632`; keyhive generic over `R: CryptoRng`, `keyhive_core/src/keyhive.rs:107,190`), identities (`Embedder::seed`), KEKs.

Not injectable (all in production paths):

| Site | Use | Trace impact |
|---|---|---|
| `big_hive/hub/driver.rs:545` | `Boot { nonce: rand08::random() }` | nonce only; low |
| `big_hive/facade/net.rs:1541`, `ephemeral.rs:485` | `Nonce::random()`, `rand08::random()` | bytes on the wire; the semantic trace must not contain them |
| `big_automata/driver/run.rs:444` | `Uuid::from_u128(rand::random())` PeerSync session id | low |
| `big_automata/driver/run.rs:680` | `FingerprintSeed::new(rand::random(), rand::random())` per leaf-buckets request | **medium**: seeds change which buckets differ, so the number/shape of rounds changes. |
| `big_automata/ids.rs:24` | `ObjKey::rand32()` | where used outside tests: unverified |
| `big_automata/durable_outbox.rs:231` | want `version: rand::random()` | version equality only; low |
| `big_automata/part_store.rs:291`, `replay/client.rs:391` | `Uuid::new_v4()` ids | low |
| `subduction_core/src/multiplexer.rs:117` | `getrandom` request ids | low; not seedable without patching |
| `keyhive_core/src/contact_card.rs:107`, `principal/individual.rs:427-521` | `thread_rng` | test modules only (the grep hits are in `#[cfg(test)]` sections; verified for `contact_card.rs:100-110` which is inside a test `mod`) |

**Hard problem:** `std::collections::HashMap/HashSet` with `RandomState`. The crate-wide alias `Map = HashMap`, `Set = HashSet` (`big_automata/lib.rs:7-8`) is used at about 70 sites (e.g. `sync/strategy.rs:44-49`, `driver/run.rs:250`, `sync/lifecycle.rs:150,183`); `keyhive_driver/hive.rs:364,1344,1875` and `hive/ops.rs:388` use `HashSet` of digests; keyhive's core has `Mutex<HashMap<IndividualId,...>>` etc. (`keyhive_core/src/keyhive.rs:131-155`). Whether any *iteration order* leaks into commands, frames or event order is **unverified** and exactly what a double-run diff will show. Fixes: change the alias to a fixed-hasher map (`HashMap<K, V, BuildHasherDefault<...>>`, constructors become `default()`; order then depends only on insertion history), or `BTreeMap` where keys are `Ord`. Inside keyhive/subduction/automerge: we own the forks (AGENTS.md) so a log line or a swap is permitted, but each is a patch lane. **Moderate to large**, but the double-run diff makes it incremental.

### 2.4 `sqlite_rs`

- Default executor is a pool of 4 OS threads (`sqlite_rs/native.rs:333-340, 884-914`); statements run on workers and the caller awaits a reply (`native.rs:33-36`). Under paused tokio time, auto-advance happens when the runtime is idle, which a pending worker reply does not prevent (unverified, but it is the classic hazard), and worker completion order races the schedule.
- **`Execution::Inline` already exists** (`native.rs:37-45`, `native/exec.rs:12-30, 51-70, 128-175`): SQLite is called on the polling thread, statement futures are ready on first poll, no background tasks (idle eviction is done at lease time, `native.rs:43`). It is selectable by `RuntimeConfig::execution` and by `SQLITE_RS_EXECUTION=inline` for suites using `test_support::execution()` (`native.rs:1228-1236`). **Zero code change needed for a sim; the e2e `TestEmbedder` builds its own `SqliteRuntime` with the default Pool (`e2e/hub_keyhive.rs:39-44`) and must switch.** Caveat from the docs: a writer held across an await that depends on another task of the same thread deadlocks under Inline (`native.rs:46-50`); a sim turns such a bug into a deterministic hang, which the harness must detect (no runnable task and no timer pending while work is outstanding: report with a task dump).
- The databases are real files (`ephemeral()` returns a file-backed temp database, `native.rs:92-93`). File IO order is deterministic given Inline; fsync cost is real time but not simulated time. Speed: fine for tens of thousands of statements; a memory-backed path is not needed for step 1 (unverified: a `:memory:` option; not required).
- **No fault injection** exists in `sqlite_rs` (grep for inject/fault/failpoint/vfs found nothing relevant). But `SqliteDb` (`sqlite_rs/handle.rs:41-60`) is a trait with `begin_write`, `begin_read`, associated `commit(tx)`, `rollback(tx)`; `BigHive<D: SqliteDb>` is generic (`facade.rs:600-640`, `Embedder::Db`). A `FaultyDb<D: SqliteDb>` wrapper can implement: fail before commit (transaction dropped: rolls back); **commit then error** (the "unknown outcome" the Document machine already handles, cf. `Fail::After`, `e2e/laws.rs:26-37`); and **crash points**: on a chosen commit, make every later call on that node fail/never complete and then restart the node from the file. Because a real SQLite commit is atomic and durable on the file, "crash before commit" = rollback and "crash after commit" = the committed file; torn writes are SQLite's job and trusted (the brief). Wrapper cost: wrapper for `Write`/`Read` associated types, which are `Executor`/`QueryExecutor` impls: moderate (about 300 lines; the associated types force delegating the `Executor` methods).
- What a wrapper cannot reach: code that uses `Database` concretely rather than `SqliteDb`. Unverified how many sites do (`big_hive/e2e/*` all use `Database`); the facade types are generic.

### 2.5 Subduction (`029a067`)

- Effects: `HasSpawner` (`subduction_core/src/effects/spawner.rs:1-11`, bound `Spawn<Async> + Clone`), `HasTimer` (`effects/timer.rs`, bound `Timeout<Async> + Clone`: `fn timeout(&self, dur, fut)`, `timeout.rs:34-43`), `HasStorage` (`effects/storage.rs`), `HasSigner` (`effects/signer.rs`), `HasStoragePolicy` (`effects/policy.rs`), `HasMinimizedTreeStore`; assembled by `effects::config::Config<Store, Policy, Sign, Timer, Sp, Trees>` (`effects/config.rs:28-44`). Our stack already fills all slots with our own types (`net.rs:393-400`: `SedimentreeStore<D>` for storage and trees, `KeylinePolicy`, `SubductionSigner`, `Timer`, `NodeSpawn`). **So a deterministic spawner, timer and storage can be supplied; we already supply them, and they delegate to n0_future/tokio, which is deterministic on a paused current-thread runtime.** Nothing to change in subduction for these.
- `Timeout` is a deadline wrapper, not a clock: it does not read time itself.
- Clock reads inside subduction handled by *parameters*: handshake `now` and `nonce` are arguments (`net.rs:1535-1542`), so they are ours.
- Hidden: `getrandom` for multiplexer request ids (`multiplexer.rs:117`), `Instant::now` for request age (`multiplexer.rs:162`), `SystemTime` in `peer/counter.rs:133` and `timestamp.rs:30` (the latter used by iroh client/server only). These do not affect semantics but appear in bytes; the sim's semantic trace excludes them. If we later want byte-identical wire traces: patch the fork to take a `Clock`/`Rng` (`subduction_ephemeral/src/clock.rs:1-24` already shows the pattern: `trait Clock { fn now(&self) -> TimestampSeconds }`, with a `fake` module behind `test_utils`).
- `Transport` (`subduction_core/src/transport.rs`): `send_bytes(&self,&[u8])`, `recv_bytes(&self) -> Vec<u8>`, `disconnect(&self)`, `Clone + PartialEq`, three associated error types. A simulated network pair is a straightforward implementation; the reference is `ChannelTransport` (`connection/test_utils.rs:477-502`, bounded `async_channel` of 64) and our `Cuttable` (`e2e/rounds.rs`).

### 2.6 Keyhive / Keyline (`841571b`)

- No spawns, no `tokio` outside tests (grep of `keyhive_core`, `keyhive_crypto`, `keyline`, `beekem` found only test modules), no `Instant::now`/`SystemTime::now` in production code (the grep hits are `#[cfg(test)]`: `cgka.rs:489`, `event.rs:175`, `listener/*.rs`, `certificate.rs:355`, `individual.rs:427-521` are in test modules; spot-checked, a full audit is unverified).
- Entropy is a generic `R: CryptoRng + RngCore` handed in at construction (`keyhive.rs:107, 190, 267, 296`); the hive passes `Arc::new(move || embedder.rng())` (`facade.rs:632`) so it is injectable. In the sim, `Embedder::rng` returns a ChaCha stream seeded from `(seed, node, counter)`.
- Its internal `Mutex` is async (`lock().await`, `keyhive.rs:1824, 3461-3641`): needs only a waker, so it is executor-agnostic.
- `HashMap`/`HashSet` fields (`keyhive.rs:131-155`; `principal/document.rs:64`): iteration-order leakage unverified. The `keyline` crate uses `BTreeMap` in the places looked at (`keyline/src/revocation.rs:4, 48, 128`, which explicitly relies on canonical order).
- So keyhive is deterministic **given a seeded rng and inputs delivered in a deterministic order**, modulo hash iteration. The earlier claim "a document's identity is not fixed by the seed" (hive stress header) is because `TestEmbedder::rng` is `OsRng` (`e2e/hub_keyhive.rs:89-91`), not because keyhive is uncontrollable.

### 2.7 The transport seams

- **Subduction link**: `Transport<Sendable>` (above). The hive accepts any `T: Transport<Sendable> + Send + Sync + 'static` in `connect`/`accept` (`e2e/nodes.rs:373-396` shows the use; `net.rs` `connect` at `:1525-1550`). iroh is not in the hive's signatures at all (daybook's iroh lives outside it).
- **Content RPC**: `PeerRpc` (`facade/content.rs:117-147`), 6 methods: `part_summaries`, `update_replay_session`, `page_replay_session`, `close_replay_session`, `get_changed_buckets`, `leaf_buckets`, each `BoxFuture<Result<...>>`. A simulated implementation owns the *server* side too: it holds the peer's `InProcessServer`/`ServingNode::part_store()` (`e2e/nodes.rs:59-75`) and forwards each call after a simulated delay, or returns `BigSyncRpcResult` transport errors for drop/partition. Both traits are `Send`-boxed async, so a sim impl is a few hundred lines.
- **Faults available at these seams, all seeded**: latency distributions per link and per direction; reordering (delivery queue ordered by sampled delivery time, not send time); duplication (re-deliver a frame; for RPC re-invoke the server, which must be idempotent: a good test); drops (for `Transport` a lost frame means a stalled stream, which in real iroh/QUIC is *not* a possible fault, since streams are reliable and ordered per connection; so model loss as **disconnect plus reconnect**, and reorder only *across* connections; see open question Q3); partitions (a link state that makes sends fail/never deliver and tears down both planes together); reconnect (new `Transport` pair + new `connect`/`accept`, as the restart tests do); asymmetric partitions; slow-link throttling (bandwidth queue).
- **iroh** stays out of the loop (trusted). n0 does publish a network simulator: **patchbay** (github.com/n0-computer/patchbay, docs at n0-computer.github.io/patchbay), which builds topologies from Linux network namespaces with real TCP/IP stacks, NAT policies and link conditions, and iroh's own tests use it (`iroh/tests/patchbay.rs`). It is real-kernel and real-time, i.e. a realism tool for the iroh layer, not a deterministic simulator; useful later as a smoke test of the daybook iroh embedder, not as a part of this design. (Found via web search; not read in depth.)

---

## 3. Scenario classes (properties, not scripts)

Common vocabulary. A **world** is the set of hives (each a `BigHive` + `ServingNode` + `Embedder` on its own file database), individuals (identities, `IndividualId`), documents (keyhive docs / drawers' content), and a **link graph** with a state per directed link (up, down, slow). A **write** is acknowledged when `BigDocHandle` write returns Ok; each carries a unique token. **Fairness assumption F** used by every liveness property: *eventually, all links among a connected component stay up long enough, no node is stopped forever, no storage fault repeats forever, and the scheduler is fair (every runnable task runs)*. A liveness property is checked as "within bounded **virtual** time after F is established (the quiet period), the stated condition holds"; because time is virtual the bound can be generous (hours) at no cost, which removes the wall-clock-budget flakiness of today's settle loops (`SETTLE_BUDGET`, hive `stress.rs:423`).

Laws reused as-is (from the hive stress header and the machine laws): convergence, nothing acknowledged is lost, relays hold ciphertext only, no read after revocation, restart loses nothing, model of access equals keyhive's. The machine laws (document laws 1-8, `document/sim.rs:35-46`; hub, coordinator, outbox laws) run as in-flight assertions already in test builds (debug asserts at the end of every flush, `document/sim.rs:36`).

Class-independent safety properties (checked continuously, i.e. after every simulated step on every node, not only at quiescence):
- **S1 No acknowledged write lost:** token acknowledged on doc D by writer W is held by every reader of D at quiescence, unless W was revoked before the writer's own keyhive learned of the revocation (the stress's existing exception).
- **S2 No unauthorized read, ever:** for every (node, doc) pair, content readable in the node's materialized document or in any frame the node can decrypt is permitted by the **oracle access model** (the script's model) at the time of the frame's causal position; relays never hydrate.
- **S3 No unauthorized state accepted:** a write by a principal without write power at its causal position never appears in a node that has learned the principal's power (poison-write probe, existing).
- **S4 Ciphertext-only observers:** the byte stream observed at a relay-observer tap contains no plaintext marker (ADR 067 section 6: "relay-observer ... only ciphertext, no identity in more than one drawer, no prekey reused", `docs/adrs/067-...md:80-86`).
- **S5 Idempotence under delivery faults:** duplicated or reordered frames/RPCs never change the final state (the final state is a function of the *set* of delivered events, not their order).
- **S6 Determinism:** same seed gives the same trace (section 4.5).
- **S7 No crash:** no task panics, no trap (`keyhive driver trapped`, `facade.rs:641-648`); a deadlock/hang is a failure (no runnable task while outstanding work).

### C1. One user, several devices (twins)

- **Topology:** one individual (or per-device identities in one per-drawer "my devices" group, ADR 067 section 2) on N=2..5 hives; optionally an always-on "mother" hive (ADR 056 section 3: twins normally meet through their mothers, devices dial mothers, mothers never dial them, `ADR056 section 5`); links: device-mother up/down; device-device only occasionally.
- **Workload:** every device writes its own and shared docs (puts, deletes, text splices, concurrent edits to one doc); devices go offline for a random duration, sleep and wake; a device is lost (never returns) and its authority is revoked from another twin; a new device joins via a grant.
- **Faults:** link churn, device restart, storage commit failure at any commit, mother down for long periods, duplicated/reordered RPCs, clock skew between devices (within and beyond `MAX_DRIFT`, `net.rs:171`).
- **Invariants:** *Liveness:* if device D is up and connected to a path of up nodes holding a state, D converges within bounded virtual time (F). *Delivery:* every acknowledged write reaches every other live device and the mother (S1). *Correctness:* the document value is the same on all devices for the same heads; a device with no path to the others still converges when a path returns; a revoked lost device receives nothing written after its revocation (S2/S3); a restart loses nothing.
- **Perturbations:** N, who is the mother, link-state schedule, write mix, restart points, which commit crashes, skew.

### C2. Shared drawer among collaborators

- **Topology:** M=2..4 individuals (one hive each, or several individuals per hive), plus optional relay; drawer = group-of-docs with roles (read/write/admin); a collection group with docs as members (`docs/wiki/drawer.md`, "How").
- **Workload:** the owner creates docs and the drawer; grants roles directly and through nested groups; collaborators write concurrently; admins add/remove members and docs; a collaborator who is added later must be able to read history (CGKA: see `cgka` tests `e2e/test2/cgka.rs`); invitations by capability (ADR 067 section 3) when keyline lands.
- **Faults:** grant/revoke racing with writes by the revoked party; partitions between collaborators (a grant visible to one side only); a hive restarting mid-handshake; duplicated delivery of membership events.
- **Invariants:** *Liveness:* every node that may read a doc and is connected to a holder converges (F); membership changes propagate: after F, every node's keyhive reports the same effective power for every (principal, doc) (existing "model of access is keyhive's" law). *Delivery:* acknowledged writes reach all readers. *Correctness:* no write by a principal without power at its causal position is accepted (S3); nobody reads content written after their revocation (S2); concurrent revocations and grants resolve the same on every node (keyline's convergence); an admin cannot grant more power than it has.
- **Perturbations:** role graph shape (direct vs group, nested depth), order and timing of grants vs writes, who partitions from whom, which events are duplicated.

### C3. Relay-hosted drawer with offline peers

- **Topology:** one relay hive (`Relay` standing: holds ciphertext only, ADR 005, ADR 026 section 8) and editors that are online at disjoint times (the **offline transfer** shape: A writes, A leaves, B connects through the relay only). Relay holds docs it is *given standing on* (sponsorship).
- **Workload:** editors write while others are away; blobs attached (drawer-native, ADR 026); sponsored sets grow; relay admission refused beyond quota (ADR 005 section 6-7) when implemented.
- **Faults:** relay restart; link flaps during an upload; relay storage commit failures; editor crash mid-push; an editor revoked while the relay still holds its ciphertext.
- **Invariants:** *Liveness:* an editor that connects to the relay eventually holds everything any other editor ever pushed to it, even if the pusher never returns (F restricted to the editor-relay link). *Delivery:* **write-to-safe** (ADR 056 K2): an acknowledged write that has been uploaded to the relay survives its author's loss. *Correctness:* relay never hydrates (`running_documents == 0`), never holds plaintext markers (S4), and its tree of every doc it has standing on is non-empty after F; a revoked editor cannot fetch post-revocation updates from the relay (policy enforced at the relay).
- **Perturbations:** schedule of online windows, which node is the relay, upload interruption points, relay restart points.

### C4. Revocation and downgrade

- **Topology:** a small group (3-5 nodes) with at least one relay and one lagging node.
- **Workload:** revoke a reader/writer/admin; **downgrade** (admin to write, write to read, read to relay-only); revoke through a group edge; revoke a member that is itself a group; revoke during active writing; a revoked node reconnects after the revocation.
- **Faults:** partition so that the revoker's decision reaches some nodes late; revoked node writes while offline then reconnects; duplicate/reorder membership events; restart of the revoker immediately after the revocation commit (crash point).
- **Invariants:** *Safety (the headline):* no revoked principal ever gets plaintext of anything written after the revocation's causal position (S2); the revoked principal's own pre-revocation content stays (by design); writes by a revoked writer made after its own keyhive learned of the revocation are refused (existing law); downgrade to relay-only still lets that node *hold* ciphertext but never hydrate. *Liveness:* after F, every node that can reach a holder has learned the revocation (so its reads refuse). *Delivery:* revocation events themselves are delivered like any other event (S5). *Correctness:* effective power equals the oracle for every pair after F; a revocation is not undone by a stale duplicate.
- **Perturbations:** who revokes, what is revoked (edge vs principal vs group), partition timing relative to the revocation commit, writes in flight.

### C5. Several individuals per hive (identity per drawer)

- **Topology:** H hives each hosting I individuals (ADR 067 section 2: an identity per drawer per device; ADR 066); `e2e/two_hives.rs`, `e2e/multi_individual.rs` exist.
- **Workload:** individuals on one hive write the same and different docs concurrently; each individual connects to peers independently (a peer connected to two individuals of one hive holds two independent connections, existing law 8, `two_hives.rs:322`); individuals created and registered at runtime.
- **Faults:** restart of the hive with some individuals unlocked (`KeyUnavailable`, `facade.rs:244-246`), seeds unavailable at open; concurrent bursts with the same actor base.
- **Invariants:** *Safety:* no two individuals of a hive share a key, endpoint or actor (laws 1, 9; ADR 067 section 6 unlinkability: a **structural check over the whole trace**, i.e. no identity, prekey or actor key appears in more than one drawer); *Liveness:* each individual converges as if it were alone on its hive (independence: individual X's availability does not depend on Y's keys being unlocked). *Correctness:* attribution of every change names exactly its author's individual.
- **Perturbations:** I, H, which individuals are locked at restart, concurrency bursts.

### C6. Offline transfer

- **Topology:** the classic shape: A writes, B is away, A leaves, B returns and connects only via carrier C (a hive that holds what A wrote) and D (`stress.rs:1532-1572`, hive stress).
- **Workload:** each phase gated by "nodes online" masks drawn from the seed; carriers chosen by `make_carrier` (a grant at relay level).
- **Faults:** carrier restart with partial pull, half-finished replay sessions (`replay/*`), link flap during a page, duplicated pages, commit failure while landing a pulled tree.
- **Invariants:** *Liveness:* B eventually holds everything A pushed to any online carrier before leaving (F restricted to B-C); resumption: an interrupted pull continues from its cursor without refetching what landed (**no regression to full reload**; checkable by counting bytes). *Delivery:* nothing is delivered that B may not read; carrier never decrypts. *Correctness:* B's state equals the join of everything held by the carrier set.
- **Perturbations:** which node is the carrier, interruption points, duplication.

### C7. Selective mirroring and subset drawers (ADR 019/026, forward-looking)

- **Topology:** an origin drawer O with many docs; a node wanting a subset S (a "subset drawer", ADR 019 section "Subset drawers and catch-up") or a relay sponsorship accepting a subset under quota.
- **Workload:** a mirror node selects inventories/docs (ADR 026 section 8 phase D walk: root selection inherited through child entries with local overrides); the owner adds docs to S's roster after the node has put them into its optimization group (the *catch-up* case: "the part event arrives and its cursor advances while D is unselected, and the later roster edit produces no new part event", ADR 019 lines near 620-640).
- **Faults:** roster edit racing the part event; restart between selection and fetch; carrier lacking the doc; authority change during mirroring; cursor ack vs adopted bytes divergence.
- **Invariants:** *Liveness:* every entry in S's roster that any connected carrier holds is eventually current at the required heads; every ciphertext digest pinned by a selected inventory eventually reaches a mirror authorized for it (ADR 026 "coverage is the union of selected inventory pins"). *Delivery:* **a cursor acknowledges observation, not adoption**: a part cursor never advances past work whose bytes are not durable (ADR 019: "a part cursor ... certifies neither adoption nor available bytes"). *Correctness:* the node never fetches unselected origin docs or holds per-object permanent subscriptions (resource bound: count of subscriptions and bytes fetched is bounded by the selection); removing one retention reason does not evict bytes another still needs; a mirror never reads what it only has relay rights on.
- **Perturbations:** subset size and churn, order of roster vs optimization-group events, mirror/anchor placement.
- **Status:** this class needs product code that is partly unbuilt (ADR 019 status line: implementation in progress; ADR 056 building waits on keyline). The sim should carry it as a stub scenario that fails loudly ("unimplemented") rather than being silently absent.

### C8. Topology and anchors (ADR 056, forward-looking)

- **Topology:** twins, mothers, anchors, per ADR 056 section 5: dial mothers at boot, dial anchors when a drawer is active; inbound rules table.
- **Properties:** *K1-K3 as bounded virtual-time measurements:* freshness (write-to-visible p95), offload (write-to-safe), availability (a reader can fetch the latest while all writer devices are asleep, given an anchor); *K4-K5 as counted ones:* eager connections at boot equals the number of mothers; no inbound from a non-member (**the node answers nothing**, ADR 056 F11). The simulation is the natural place to *measure* ADR 056's six indicators ("every e2e scenario for the topology reports the indicators it moves", ADR 056 section 1) because virtual time is exact.
- **Status:** building waits on keyline (ADR 056 status); design now, build with the product.

---

## 4. Harness design

### 4.1 Executor choice: our own thin harness on tokio `current_thread` + paused time

Options weighed:

| Option | Fit | Cost / risk |
|---|---|---|
| **tokio `current_thread` + `start_paused` + `rng_seed` (recommended)** | Our shared code already runs on `n0_future` = tokio. FIFO single-thread scheduling, virtual time that auto-advances when idle, seedable `select!` (under `tokio_unstable`, already enabled). No dependency swap; it is the same runtime the tests run on. `tokio` has `test-util` enabled in big_automata and big_repo dev-deps (`big_automata/Cargo.toml:73`, `big_repo/Cargo.toml:84`) | A seeded *scheduler* (random task order) is not offered by tokio: task order is FIFO. We get schedule exploration by **perturbing at the boundaries** (network delivery order, per-node start offsets, yields inserted by the sim network and sim storage, buggify delays), which is where interleavings come from in this system. Unverified: whether this explores enough; see Q5. |
| **madsim** | Real strength: libc interposition (`getrandom`, `clock_gettime`, `gettimeofday`) under `--cfg madsim` makes *hidden* randomness and time (subduction's `getrandom`/`SystemTime`, std `HashMap` seeds, keyhive deps) deterministic with no source patches; seeded task scheduling; fault injection of nodes. | Needs `madsim-tokio` substituted for `tokio` across the dependency graph (`n0_future`, `tokio_util`, `async_channel` are fine, but `n0-future` and every crate naming `tokio` must resolve to the madsim shim via `[patch]`), a whole-workspace `--cfg madsim` build alongside our existing `--cfg tokio_unstable`/wasm cfgs and mbx caching story (a separate cached target), SQLite (C, real file IO, real threads for Pool) is outside its model, and its tokio is a fork pinned to old versions (unverified vs. our 1.5x). High integration risk for a single-process rig. |
| **turmoil** | Simulated TCP/UDP between named hosts on top of paused tokio time. | Our boundary is `Transport`/`PeerRpc` (byte frames and typed calls), not sockets, and iroh is out of the loop; turmoil's socket model adds nothing we would use. It also needs a paused current-thread tokio, i.e. what we already have. |
| **Own executor** | Full control incl. seeded task order. | `n0_future::task::spawn` hard-wires tokio; every tokio primitive (`watch`, `Notify`, `time`) we use depends on the tokio driver. Reimplementing is large for no gain over the above. |

Decision: **tokio `current_thread` + paused clock**, own sim network and sim storage. Reconsider madsim only if the double-run diff keeps finding hidden randomness in third-party code that cannot be patched in our forks; a cheaper partial substitute is a custom `getrandom` backend (`--cfg getrandom_backend="custom"` is already the mechanism the wasm build uses, `.cargo/config.toml:2`) for a dedicated sim build (unverified feasibility with the mixed getrandom 0.2/0.3/0.4 in `Cargo.lock:7027-7054`).

### 4.2 Simulated clock

- `Embedder::clock()` returns `Arc::new(|| tokio::time::Instant::now().into_std())` (or the offset from a captured base). The paused runtime auto-advances to the next timer when every task is idle, so **time passes only when the system is idle**: retries, idle TTLs, backoffs and long-poll deadlines all run in virtual time, instantly.
- One shared clock for the whole world (all hives on one runtime). **Skew** is modelled by the *wall* clock (handshake timestamp, ephemeral age), which after the fix in 2.2 comes from the embedder as `wall = base + virtual_now + per-node skew`.
- Auto-advance requires an idle runtime: SQLite must be `Inline` (2.4), and no real-thread wakeups (no `spawn_blocking`; grep found none in shared code). A sim assertion: spawn count of OS threads stays at the harness's own.

### 4.3 Simulated network

`SimNet` owns one seeded RNG and a world-level link table. For each ordered pair a `Link { up, base_latency, jitter, bandwidth, dup_p, drop_p (disconnect), reorder window }`.

- `SimTransport` implements `Transport<Sendable>`: `send_bytes` puts the frame in the link's delivery queue with a sampled delivery time (`sleep` in virtual time, then push to the peer's `recv` channel). In-order per connection by default (matching QUIC streams); reorder only *between* connections. `disconnect` and a link going down end both ends (`RecvError`).
- `SimPeerRpc` implements `PeerRpc`: each of the 6 methods samples latency, may fail with the transport error, may be re-delivered to the server (duplicate), then calls the target hive's `InProcessServer`. It consults the **same link state** as the transport, so a partition cuts both planes (fixing the gap noted in 1.5).
- Connection setup: `connect`/`accept` over a fresh pair plus a fresh `SimPeerRpc` pair, exactly as `link_over` does (`e2e/nodes.rs:373-396`); reconnect policy is the scenario's (and the hive's own retries).
- A `Tap` per link can hand every frame to an observer (relay-observer for S4).
- Network faults scheduled by the **fault plan** (below), not sprinkled randomly at call sites.

### 4.4 Simulated storage with crash points

- Real SQLite files on `Inline`, wrapped by `FaultyDb<D>` (2.4). Fault kinds: `FailBeforeCommit`, `FailAfterCommit` (committed, caller sees error), `CrashAtCommit(n)` (the node's *process* is killed at this commit: all later operations of that node never complete, the node is dropped and reopened on the same file), `SlowCommit(d)` (virtual delay, reorders interleavings), and `ReadError` (a read returns an error; most should crash the program per AGENTS.md, so use sparingly and only where the code has an error path).
- **Crash = drop the hive** (`BigHive` + `ServingNode` + all tasks, links torn down) **and `BigHive::open` over the same file**, which is what `Node::restart` does (`e2e/nodes.rs:323-330`) minus the graceful `shutdown`. Today `restart` shuts down gracefully (`nodes.rs:312-321`); a crash needs *abort without shutdown*: drop the task set (`JoinSet` abort on drop is tokio's) while SQLite connections hold no uncommitted state. Hazard: pool-less Inline commits are synchronous, so "crash after the N-th commit" is exact.
- Crash points of interest: between the keyhive event commit and the notice to the Hub; between a tree landing and its frontier publication (the machine has an unknown-outcome path); between a pulled part's cursor and its bytes (C7 delivery law); between a grant's commit and its propagation.
- Torn writes and fsync loss are SQLite's concern (trusted).

### 4.5 Buggify knobs

FoundationDB-style, but a handful: a `Buggify` handle in the harness (not in production code) offering `chance(site)` backed by the seed, active only in sim builds. Production-code hooks are intentionally avoided. Instead the knobs live at the seams:

- network: latency spikes, reorder windows, duplicate rate, flap rate;
- storage: commit delay, commit failure rates per table family, crash probability at commit;
- scheduler: insert `yield_now` at the sim network/storage boundaries; start tasks (hive opens) at random offsets;
- config: shrink machine limits (page sizes, replay page size, `idle_ttl`, the document `machine` parameters `document.rs:438`, hub `interest_grace`), because small limits force the rare branches (the machines already take them as `Config`);
- clock: skew, jumps forward (suspend/resume of a device), within and past `MAX_DRIFT`.

Each knob has a per-seed intensity chosen from the seed (some seeds run "calm", some "hostile").

### 4.6 Seed replay, traces, shrinking

- **One seed** drives: world shape, workload generator, fault plan, per-node rng streams (`Embedder::rng` and seeds), sim network and storage faults, and tokio's `rng_seed`. Print it first; a failure prints the seed and the trace-hash.
- **The trace** is semantic and recorded at stable boundaries, not wire bytes: (node, virtual time, event kind, canonical payload hash) for: driver input fed, command emitted, call outcome, `BigDocHandle` write acknowledged / read result, link events, storage commit (table and row hash), crash/restart. The machines already produce these as inputs/commands (the document sim prints them with `SIM_TRACE=1`, `document/sim.rs:48-49`); the drivers can record at `feed`/flush points (`hub/driver.rs:1037-1049, 1364`, `document/driver.rs:545, 772`). Wire bytes contain nonces (`net.rs:1541`, `multiplexer.rs:117`) and are excluded.
- **Replay** = rerun with the seed: the trace hash must match (step-1 acceptance test, "double run").
- **Shrinking:** the workload and fault plan are *lists of timed operations* generated up front from the seed (not generated on the fly from the run state), so a failing run is a list `ops`. Shrink by delta-debugging `ops`: drop chunks, re-run (each run is deterministic and fast in virtual time), keep the removal if the same invariant still fails; then shrink numeric parameters (node count, durations). Operations that depend on state (e.g. "write to a doc this node can see") are expressed as *intents* resolved at execution against the current state with seeded choice, deterministically, so removal of earlier ops degrades gracefully (like `Skipped` outcomes in the daybook stress, `stress.rs:28-31`).
- **Triage output:** failing invariant, seed, minimized ops, a trace tail per node, and a task dump (hang detection: no runnable task and no pending timer with outstanding work).

### 4.7 Continuous invariant checking

- The harness has a **checker interface** `fn observe(&mut self, world: &World, ev: &TraceEvent) -> Result<(), Violation>` run after every step: S1-S5 are structurally continuous (e.g. S2 checks every read result and every observed frame against the oracle model as it happens).
- **Oracle models** (pure, reused): the script's access model (`Acl` in the hive stress, `stress.rs:203-364` of the stack file) as the oracle of effective power; the machines' own laws as debug asserts; the keyhive conformance model (`keyhive_boundary/conformance.rs`) and Quint model plan (ADR 067 section 6).
- Quiescence checks (convergence, tombstones, trees) run when the harness reaches a quiet point: no pending timers except idle TTLs, no frames in flight, every node reports idle (`BigHive::doc_head_state`, `until_evicted`, `facade.rs:772-780`). In virtual time, quiescence is directly observable: the runtime has no pending work except timers that the checker may fast-forward over.
- Liveness checks are **bounded-virtual-time** assertions after "healing" (all links up, all nodes running, faults off): the oracle states what must hold within T (generous), and failure prints the unsettled terms (like `dump_sync_state`, `daybook_core/sync/tests.rs:1651`).

### 4.8 What must change in our code (listed once; details above)

| Change | Where | Size |
|---|---|---|
| Embedder: virtual `Clock`, seeded `rng`, wall clock accessor | `facade.rs:221-246` (add `wall()`), `e2e/hub_keyhive.rs:76-101` (TestEmbedder becomes `SimEmbedder`) | small |
| Wall clock from embedder in handshake and ephemeral | `net.rs:1540,1641`, `ephemeral.rs:207-218, 486` (+ `EphemeralStack` type parameter, `net.rs:~400`) | small to moderate |
| Seeded entropy for drivers (a single `Rng` handle in `DriverConfig`) | `hub/driver.rs:545`, `driver/run.rs:444,680`, `durable_outbox.rs:231`, `ids.rs:24`, `part_store.rs:291`, `replay/client.rs:391`, `net.rs:1541`, `ephemeral.rs:485` | moderate (8-10 sites; touches big_automata public driver config: break and change per AGENTS.md, no shim) |
| `Map`/`Set` deterministic | `big_automata/lib.rs:7-8` alias; `keyhive_driver/hive.rs:364,1344,1875`, `hive/ops.rs:388` | moderate (compile-fix ripple through about 70 sites) |
| `select_biased!` at 2 sites | `facade.rs:1193`, `net.rs:1319` | trivial |
| SQLite runtime: `Inline`, and `FaultyDb` wrapper | `e2e` embedder (config only); wrapper new in a test-support module | small + moderate |
| Crash without graceful shutdown; abort of node tasks | `Node` rig (`e2e/nodes.rs`), `BigHive::loops` (`facade.rs:~517`, `Loops`) | moderate (a `kill()` path that drops loops and the `ServingNode` task set) |
| `SimNet` (`SimTransport`, `SimPeerRpc`), link table, tap | new, in a `big_hive::sim` test-support module | moderate (about 600-800 lines) |
| Trace recorder at driver boundaries | drivers expose an optional observer (feature `sim` or a `Fn` handed in via config) | moderate |
| Subduction forks: optional `Clock`/rng for multiplexer/metrics | `~/subduction` fork | defer (not needed for semantic traces) |

AGENTS.md compliance notes: no cfg-gating of functionality (the sim uses public injection points; the `sim` feature, if any, only adds an observer); every touched crate must still build for `wasm32-unknown-unknown` (memory: "nothing native-only"), which holds because the injections are trait/config based; `FaultyDb` and `SimNet` are test-support code under the existing dev-dependency discipline, not in xtask.

---

## 5. Incremental plan

Estimates are focused engineer-days for someone who knows the code; confidence is low-to-medium (the hidden-nondeterminism hunt in step 1 is the main variance).

### Step 0 (0.5 day): decide the executor and add the harness skeleton

- `big_hive::sim` test-support module: `World`, seeded RNG streams, runtime builder (`current_thread`, `start_paused`, `rng_seed`), `SimEmbedder`. No product change.

### Step 1 (about 5-8 days): two hives, one existing e2e scenario, identical traces from one seed

1. `SimEmbedder` (virtual clock, seeded rng, Inline SQLite on a temp file) replaces `TestEmbedder` for the new rig; `Node::open` takes an embedder. (1 d)
2. Replace the `select!` pair and fix the wall-clock sites that block the first scenario (2.2, `select_biased!`): handshake `now()`, ephemeral `WallClock`. (1 d)
3. Trace recorder at the Hub/Document/Keyhive driver feed points + `BigDocHandle` write/read results; trace hash. (1-2 d)
4. Pick the scenario: `e2e/rounds.rs`'s cut-and-reconnect test (`rounds.rs:150-167`, "both hives end the session ... connect again") or the grant-and-learn pair in `e2e/two_hives.rs`. Keep it as is except for the embedder, the sim transport pair (`SimTransport` + `SimPeerRpc` with zero faults) and virtual time. (1 d)
5. **Double-run test:** same seed twice in one process (fresh runtime each) and in two processes; compare trace hashes; on mismatch print the first divergent event with both neighbours. Iterate: each divergence found is one nondeterminism to remove (expected first: the unseeded driver rngs, `Map` order, fingerprint seeds). (1-3 d, the variance)
6. Acceptance: 100 seeds x 2 runs give 100 identical trace pairs; the scenario passes with latency/jitter on; wall time per run is dominated by SQLite, not sleeps.
- **Replaces:** nothing yet; it *adds* determinism proof, and the first part of the wall-clock retry/settle polling (`until`, 20-200 ms real backoffs) for that scenario.

### Step 2 (about 5-8 days): the network and storage fault surface, N hives

- `SimNet` with full link faults (latency, reorder across connections, duplication, disconnect, asymmetric partition), shared by both planes (2-3 d); `FaultyDb` (commit fail/after/crash; 2 d); `kill()` and crash-restart (1-2 d); fault plan + buggify knobs (1 d).
- N hives (3-6) with the world builder; the machine-level and e2e laws wired in as continuous checkers S1-S5 (reuse from the stress; 2 d).
- **Replaces:** the `Cuttable`-based cut tests and `hub_driver` fault tests become sim cases; the hive stress's `churn_run` runs *inside* the sim as the generator for C1/C2 (and lane 87's port of that stress should target this seam instead of `tokio::test` + wall time).

### Step 3 (about 10-15 days): scenario classes

- C1 (devices), C2 (shared drawer), C3 (relay with offline peers), C4 (revocation/downgrade), C5 (multi-individual), C6 (offline transfer): one generator + oracle per class, shared workload vocabulary (writes, grants, revokes, connect/disconnect, crash). About 1.5-2 days each.
- Shrinking (delta-debugging of ops, 2 days) and the CI profile: a fixed corpus of seeds per PR (fast, virtual time), a long soak (many seeds, nightly) using the mbx heavy lease etiquette (memory: weight-8 runs exclude others).
- **Replaces:** the hive stress (`long_test_stress_*`, `long_af_test_stress_heavy_*`) and `long_af_test_two_hives_..._under_random_writes_cuts_and_restarts` (`two_hives.rs:541`), whose real-time budgets and unreproducible interleavings go away. The e2e tier tests (`test2/*`) stay as readable behaviour tests; the sim does not replace their documentation value.

### Step 4 (later, with the product)

- C7 selective mirroring, C8 topology (measure K1-K6), invite-by-capability scenarios (ADR 067 section 3), the Quint-model conformance feed (ADR 067 section 6).
- Optional: daybook-level sim: boot the app (`boot_sync_node`) on `SimEmbedder` once daybook moves onto `big_hive`; today `daybook_core/sync/tests/stress.rs` runs on the older `big_repo`/`big_sync` + iroh stack and is outside this plan, so it **stays** until the app is on the hive.

### What the sim does not replace

- Real-iroh smoke tests (transport integration with the real network), the daybook stress until daybook is on the hive, and benchmarks (`perf-investigation`). The patchbay harness (section 2.7) is the right tool for a later iroh-layer realism test.

---

## 6. Open questions for the operator (reported, not decided)

1. **Executor:** is "tokio `current_thread` + paused time, perturbing at the boundaries" acceptable, versus taking on madsim for its libc interposition (no seeded task order from us, but hidden `getrandom`/time/`HashMap` seeds are covered for free) at the price of a madsim build graph? My recommendation is the former; the call depends on how much you want byte-identical (not only semantic) traces.
2. **Trace granularity:** is a semantic trace (driver feed points and acknowledged operations) enough for "identical traces", or do you want wire-byte identity (which needs seeded nonces/request ids in the subduction fork)?
3. **Drop semantics:** real links (QUIC) do not drop single frames within a connection; do you want only disconnect/reconnect and cross-connection reordering (my default), or also intra-connection loss to harden against transports we may adopt later (websocket relay, long-poll: `subduction_http_longpoll`, `subduction_websocket` are in the fork)?
4. **Product-code hooks:** is an optional trace observer in drivers (config-injected, always compiled) acceptable, or must production types carry no sim concept at all (then the recorder wraps the Embedder/Spawn/PeerRpc seams only, giving a coarser trace)?
5. **Schedule exploration:** FIFO single-thread plus boundary perturbation explores interleavings only where our sim injects delays/yields. If you want PCT-style randomized task priority, that needs our own executor or madsim; is the weaker form enough for the first two steps?
6. **Fault budget for storage:** are commit-level crash points (before/after commit, crash at commit N) the right granularity, or do you want a faulty VFS/fsync model (which is SQLite's domain; trusted per the brief, so I assumed no)?
7. **Unknown-outcome policy:** the Document machine tolerates a commit of unknown outcome (derived actor, `hub/driver_faults.rs`). Should `FailAfterCommit` be applied to *every* commit site in the sim (including keyhive and part-store writes), expecting each to be safe, or only to the sites designed for it? The former is stricter and will find product bugs.
8. **Clock skew:** what is the product stance on peers beyond `MAX_DRIFT` (600 s)? The sim can test either "refused handshake" or "tolerated"; we need the rule to state it as a law.
9. **Lane 87:** it is porting the hive stress to the current e2e rig; should it target the `World` seam of step 0-1 instead (so the port is the C1/C2 generator), or land first as is?
10. **Daybook:** should the daybook stress's workload vocabulary (branches at heads, blob attach, whole-app restart) be re-expressed as an app-level class once daybook runs on big_hive, so the "less cheating" property of that stress is kept?
11. **CI budget:** PR corpus size (suggest a few hundred seeds of the fast classes) and where soak runs live (alpha timer, mbx heavy lease).

---

## 7. Ranked blockers and ease of removal

1. **Unseeded entropy in the big_automata/hub drivers** (`driver/run.rs:444,680`, `hub/driver.rs:545`, `durable_outbox.rs:231`, `ids.rs:24`, `part_store.rs:291`, `replay/client.rs:391`; 2.3). The fingerprint seed changes round structure. Moderate: inject one `Rng` through driver configs (interface break, per AGENTS.md no shim); about 1-2 days.
2. **`RandomState` hash maps as the crate-wide alias** (`big_automata/lib.rs:7-8`, about 70 uses; `keyhive_driver/hive.rs`; keyhive internals). Unverified where order leaks, which is the problem. Moderate to hard: the alias swap is 1-2 days; third-party (keyhive, subduction, automerge) internals need the double-run diff and fork patches, days to weeks of tail risk.
3. **SQLite `Pool` worker threads** (`sqlite_rs/native.rs:884-914`) break schedule and virtual-time auto-advance. **Easy:** `Execution::Inline` exists (`native.rs:37-45`); only the rig changes. Residual: writer-held-across-await deadlocks become hangs (needs hang detection).
4. **Wall-clock and entropy in the connection and ephemeral path** (`net.rs:1541,1641`, `ephemeral.rs:207-218,485`; subduction `multiplexer.rs:117,162`, `peer/counter.rs:133`). Our part: easy (embedder accessor). Subduction's: only wire-level, defer.
5. **Random-order `futures::select!`** (`facade.rs:1193`, `net.rs:1319`) and test-rig `tokio::select!` (`e2e/rounds.rs:75`). Trivial, but a classic source of "same seed, different run".

Next risks (not blockers): the partition model today cuts only the subduction link, not `PeerRpc` (`e2e/nodes.rs:60-75` vs `e2e/rounds.rs:26-86`): the sim fixes this by design; crash-without-shutdown does not exist in the rig yet (`e2e/nodes.rs:312-330`).

## 8. Decisions (operator and lead, 2026-11-28)

These answer section 6. Where the operator left the call to the lead, it says so.

- **Executor:** tokio, current-thread, with a paused clock. No madsim, no turmoil, no patchbay. The operator thinks tokio is good enough; the lead agrees. The cost is that scheduling is perturbed at the network and storage seams rather than by choosing task order. That's accepted for this first cut.
- **Trace:** semantic only. The machines' inputs and commands, the messages between them, and acknowledged operations. No wire bytes.
- **Connection losses:** no separate modelling. A loss is a fault the simulated network injects, and the system's handling of it is checked at the connection's error boundary.
- **Drop semantics, and how the product code is hooked:** the lead decides at build time, choosing whichever is simpler to keep sound.
- **Schedule exploration:** the weaker first cut, meaning seeded perturbation at the seams. The goal is to move past stress tests, not to become a database simulator. Stronger exploration can come later.
- **Storage faults:** none. No faulty VFS; SQLite is assumed to work. Crash and restart stays, as a clean stop at a chosen step and a reopen from what's durable.
- **Unknown outcomes** (lead's decision): an operation whose result its caller never learned. Examples: a crash after a write's commit but before its reply; a connection lost during `sync_doc_with_peer` or a keyhive round; a fetch cut off mid-pull. The invariant is **atomic either way**. The operation is treated as possibly done, but a later observation must show it done entirely or not at all, and never half-applied. The checkers accept both outcomes.
- **Clock skew** (lead's decision): each simulated node gets a fixed offset in ±5 s from the seed, with no drift. That's enough to exercise timeouts, TTLs and backoff. Keyline and keyhive don't depend on wall time.
- **Lane 87's target** (lead's decision): it ports the existing stress harness as a canary only, until simulation step 3 replaces it.
- **The daybook vocabulary:** not used.
- **CI budget:** modest. A small seed corpus per PR and a larger sweep on demand. Don't overdo it.
- **Support code:** anything generic goes in a shared test-support crate, for use by other crates. That covers the simulated network and clock, the trace recorder and diffing, seed and shrink plumbing, and the Quint conformance helpers. No such crate exists yet; create one (for example `src/test_utils_rs`) when step 1 needs it.
