# wflow `big_automata` redesign & verification plan

Status: PR 1 (`stack/wflow-01-wdk-replay`), PR 2 (`stack/wflow-02-core-machines`), PR 3 (`stack/wflow-03-driver-dst`), PR 4 (`stack/wflow-04-sqlite-wasm-facade`), and PR 5 (`stack/wflow-05-e2e-web-adr`) complete; ADR 078 stays Proposed for operator review.
Owner: operator + wflow track
Updated: 2026-12-10
Scope: Rebuilding `wflow` (`src/wflow_wdk*`, `src/wflow_core`, `src/wflow_driver`, `src/wflow_sqlite`, `src/wflow`, `src/wflow_web`, `src/wash_plugin_wflow`, `src/test_wflows`) to `big_automata` standards (ADRs 027, 039, 062, 069), grounded in handwritten `main` and Restate.dev, replacing PR #117 (`origin/feat/native-wflow` @ `b3b614d30`).

---

## 0. Context & Grounding

- **PR #117 (`origin/feat/native-wflow` @ `b3b614d30`)** is 97 commits / 173 files from merge-base `04763f604`. It targets legacy `daybook_core` (now removed from the Cargo workspace), has no `wasm32-unknown-unknown` support, predates `big_automata` / `big_hive` / `sqlite_rs` (native + OPFS) / `sim_rs`, violates current guardrails (1,915-line `authority.rs` with 45 methods; 2,219-line `authority_runtime.rs`; `#[path]` test modules), and uses an Apalache depth-3 Quint spec (~7.5 min CI, cannot even cover a 4-step lifecycle).
- **Already migrated off #117 onto `HEAD`:** `src/nix/formal-tools.nix` (`quint` + bundled TLC) and `quint-connect`.
- **Starting point:** Build cleanly on `HEAD` as a fresh PR stack, porting the battle-tested semantics and host pieces from #117 rather than rebasing 97 stale commits.
- **Design anchors:**
  1. **Restate.dev** (original inspiration, `docs/DEVDOC/log.md` §"2025-11-08 | wflow details", `origin/feat/native-wflow:docs/scratch/restate-retention-research.md`): simple scalable partition log as ground truth, decoupled object-store snapshots + archived LSN, derivative materialized partition store, epoch-fenced attempts, inline `ctx.run` closures with `RunRetryPolicy` + `EntryRetryInfo`, key-only idempotency, bounded partition-default retry policies (`Pause | Kill`), and `inactivity_timeout` / `abort_timeout`.
  2. **Handwritten `main`** (`src/wflow_core`, `src/wflow_tokio`, `src/wflow`): domain-level store polymorphism (`LogStore`, `SnapStore`, `MetadataStore`), `Job` / `Wflow` / `Partition` / `Ingress` vocabulary, and the original e2e test suite (`src/wflow/test/*`).
  3. **Repo architecture & consumers:**
     - ADR 027: `wflow` as a service behind dispatch (`start`, cursored long-poll `watch`, signal/promise, `cancel`, `resume`); freezes nodule manifest revision + artifact digests at start; standard `wflow.JobRef` so nodules don't reinvent job observation (ATProto / AppView pattern).
     - ADR 039: browser runtime (`wasm32-unknown-unknown`), `n0_future::time`, `web_time`, `sqlite_rs::SqliteDb` on native + OPFS dedicated Web Worker.
     - ADR 062 & `src/big_automata/kit/calls.rs`: small sans-IO machines + one thin runtime-agnostic loop (`Pool<F>`, no `tokio::spawn`, **no `+ Send` bounds on generic store/host parameters** so native auto-derives `Send` and browser/JS `!Send` embedders work without `FutureForm` or `SendWrapper` inside the engine).
     - ADR 069 & `src/sim_rs/`: laws + naive oracle + differential proptest + small per-machine TLC `.qnt` specs with exported `.graph.json` full-graph conformance + planted bugs + `sim_rs` DST + public-API e2e parity ledger.
     - `docs/scratch/wflow-for-walker-jobs.md` & `docs/scratch/big-state-machines.md`: walkers launching wflow jobs (priority, node-wide concurrency cap, "stopped before replaced" drain, `WFLOW-CLEANUP` restart/cleanup needs, fast web boot).
     - General-purpose stress test: architecture must cleanly support native `big_*` workers, browser OPFS `big_*` workers, Wasm nodules, and a future standalone JS/Node/Browser or Python library.

---

## 1. Vocabulary Grounding

| Concept | Restate | Handwritten `main` | PR #117 (retire) | Target vocab |
| --- | --- | --- | --- | --- |
| Durable unit of work | Invocation / Workflow run | `Job` (`JobId`, `JobState`) | `Job` / `Submission` / `Receipt` | **`Job`** (with durable **`Receipt`** once settled) |
| Workflow definition | Service / Handler | `Wflow` (`WflowMeta`) | `Wflow` | **`Wflow`** (`WflowTarget` with key + optional frozen `pin`) |
| Executor | Service deployment | `WflowServiceHost` | `Host` / `Session` | **`Host`** + **`Session`** |
| Front door | Ingress | `WflowIngress` | `AuthorityRuntime` | **`Ingress`** / **`PartitionHandle`** (+ ADR 027 `wflow` service) |
| Partition engine | Partition Processor | `Partition` (`Reducer`) | `Authority` (`Proposal`/`Decision`/`Disposition`/`Intent`) | **`PartitionMachine`** (standard `big_automata` `Event` / `Command` / `Transition`) |
| Ground-truth log | Partition Log (Bifrost) | `LogStore` | `kvstore::journal::Journal` *(collides with per-job journal)* | **`LogStore`** (partition log) — reserve **`Journal`** for a job's recorded steps |
| Materialized state | Partition Store (RocksDB) | `PartitionJobsState` | In-memory `Authority` + KV result index | **`MaterializedStore`** (SQLite / Memory derivative cache) |
| Snapshots | S3 Snapshots + archived LSN | `SnapStore` (blob + CAS ptr) | KV `\x03` snapshot row | **`SnapStore`** + **`snapshot_cut`** / **`archived_lsn`** |
| Attempt fencing | Attempt + monotonic epoch | `run_id` *(unfenced)* | `Lease` | **`Lease`** / **`Attempt`** (epoch-fenced) |
| Steps | `ctx.run`, `sleep`, promise/signal | `effect`, `sleep`, `recv` | `effect`, `sleep`, `recv` | **`Step`** (`run`/`effect`, `sleep`, `recv`/promise) |

---

## 2. Disposition of PR #117 Review Comments & Audit Residuals

All 22 inline review comments on PR #117 (`b3b614d30`) and open items from `wflow-smell-audit.md` / `wflow-fix-ledger.md`:

1. **`kvstore/atomic` vs `okv` vs domain store polymorphism:** Retire `kvstore::atomic` and its `\0`..`\x03` prefix hacks + hybrid `Store::read(keys, range, limit)` signature. Use three clean domain store traits (`LogStore`, `SnapStore`, `MaterializedStore`). Do not force-fit onto `big_automata::okv` (different shape: per-key revisioned sync vs append log), but steal `big_automata`'s law suite + oracle + `sqlite_rs` patterns.
2. **Snapshots inside atomic KV tx:** Fixed by decoupling `SnapStore` (write snapshot blob asynchronously -> advance monotonic pointer `snapshot_cut` -> trim log `<= snapshot_cut` in bounded pages). Never couple multi-MB snapshots to hot-path log appends.
3. **`ByteKey` / `Mutation`:** Avoided by domain traits (no raw KV `Mutation { key, value: Option<_> }` in the core). If any KV adapter exists later, use `Mutation::Set | Remove`.
4. **Journal ergonomics (`Metadata` naming, `expected_frontier`, `ensure_live`, compaction safety, `#[path]` test files):** `LogMetadata` / `PartitionMeta`; `ensure_live()` helper; compaction safety enforced by `CompactorMachine` against `snapshot_cut` (and any registered reader pin); zero `#[path]` test modules (standard Rust submodules only).
5. **Vocab scramble (`kv -> atomic`, `Proposal`/`Decision`/`Disposition`/`Intent`):** Replaced with Restate + `main` + `big_automata` terminology (§1).
6. **`PayloadFingerprint` (custom 128-bit FNV-1a):** Dropped in favor of Restate's key-only idempotency (completed receipt *is* the dedup record; duplicate submit under the same key attaches/returns existing job/receipt).
7. **`RetryBudget::default()` all `None` footgun:** Removed. Partition-wide bounded defaults (Restate-style `InvocationRetryPolicy`: `initial_interval`, `factor`, `max_interval`, `max_attempts`, `on_max_attempts: Pause | Kill`), overridable per wflow/submission; unbounded requires explicit opt-in.
8. **`authority.rs` size (1,915 lines, 45 methods), bad symbol order, single `impl Authority`, `structstruck`:** Decomposed into small focused machines & submodules (`types.rs` with `structstruck::strike!`, `job.rs`, `machine.rs`, `snapshot.rs`), multiple cohesive `impl` blocks, strictly within repo guardrails (`<= 40` module/type items).
9. **Monolithic 1,595-line Apalache depth-3 `authority.qnt`:** Replaced by small per-machine TLC specs (`quint verify --backend=tlc`, exhaustive state graph in seconds) + exported `.graph.json` full-graph conformance + planted-bug mutants.
10. **Deleted e2e test suite (`src/wflow/test.rs` + 11 modules):** Restored with a full ADR 069 §5 public-API behavioral parity ledger running on real `sqlite_rs` (native + OPFS) and real native + Wasm hosts.
11. **Open smell-audit items fixed structurally:**
    - **#8 (single-thread `LocalSet` native executor):** Eliminated by portable native `Session` (no `LocalSet` thread).
    - **#13–15 (full-state JSON snapshot in KV + double-JSON encoding):** Eliminated by decoupled `SnapStore` + structured `WflowTarget` / typed `StepOutcome`.
    - **#19–20 (`submit` ack semantics, unused `start_at`/`end_at`):** Cleaned up in `PartitionMachine` + `Ingress` contract.
    - **#24 (unbounded namespace map in `SqliteFactory`):** Eliminated with `wflow_sqlite` over `sqlite_rs::SqliteDb`.
    - **`await_receipt` `Option` collapse (`Unknown` / `Stopped` / `Pruned` / `Corrupt`):** Replaced with explicit typed `WatchError` / `JobOutcome`.

---

## 3. Inventory of Existing PR #117 Runtime Pieces & Correctness Layers

In PR #117, `wflow_core` (`W1–W3`), `wflow_tokio/authority_runtime.rs` (`R1–R7`), `wflow_wdk*` + `wash_plugin_wflow` (`G1–G4`), and `wflow/kvstore/atomic.rs` (`S1`) interleaved seven distinct runtime concerns inside one 2,219-line Tokio actor:

- **W1 (`Authority`):** Pure durable transitions (`prepare -> publish -> recover`).
- **W2 (`Journal`) & W3 (`kvstore::atomic`) & S1 (`SqliteFactory`):** Prefix-encoded KV log + index + snapshot + background Tokio group committer + `flock`.
- **R1 (Commit pipeline & Halt):** `prepare -> append (4x inline retry) -> publish`, classifying authority `Rejection` vs durable `Halt::{Unavailable, Ambiguous, ForeignWriter}`.
- **R2 (Activation / Lease lifecycle — biggest hidden machine):** Tracks `Spawning -> Running <-> ParkedOnWait -> Gone` across `pending_spawns`, `running`, `sessions`, `waiting`, `spawn_failures`; fences late outcomes by lease; classifies `SpawnError::{Rejected, Unavailable}`; revokes & re-grants on unexpected session loss.
- **R3 (Deadline wheel):** `BTreeSet<(u64, DeadlineRef)>` for `Timer`, `Retry`, `Regrant`, `Prune`; hard-coded wall clock; no purge rate cap.
- **R4 (Snapshot & compaction scheduler):** Dirty count (`100`) / dirty interval (`60s`) / `yield_now()` compaction pages / `final_snapshot()`.
- **R5 (Boot & recovery):** Open log -> load snapshot -> page-read suffix -> recover -> validate host wflows -> fire due -> eagerly re-grant every job.
- **R6 (Result waiters & handles) & R7 (Mailbox & graceful shutdown):** Race-free waiter registration + mailbox drain with `Stopped`.
- **G1–G4 (WDK & Hosts):** `wflow_wdk` (`!Send` `Rc<Cell>`), **duplicated** guest replay/yield cursor state machine (`G2`) in both `wflow_wdk_native` and `wash_plugin_wflow`, single-thread `LocalSet` executor (`G3`), Wasmtime plugin (`G4`).

### The 5 Correctness Layers
1. **Durability & single-writer fencing (`LogStore` + Commit/Halt):** Nothing visible to sessions/waiters/callers before durable append; halt on `Fenced` or `Ambiguous`.
2. **Partition transition soundness (`PartitionMachine`):** Epoch/lease fencing, replay-divergence faulting, deterministic budgets/deadlines/retention with no wall clock inside the machine.
3. **Activation & session synchronization (`ActivationMachine` + `ReplayMachine`):** At most one active host slot per lease; stale outcomes dropped; single host-side `ReplayMachine` so native/Wasm/JS detect identical divergences and evaluate identical `RunRetryPolicy`.
4. **Scheduling, time & compaction liveness (`SchedulerMachine` + `CompactorMachine`):** Concurrency cap & priority, inactivity/abort timeouts, bounded in-flight purges, decoupled snapshot -> pointer -> trim never deleting un-snapshotted log entries.
5. **End-to-end storage & host parity (`wflow_sqlite` + `wflow` + `wflow_web`):** Real SQLite (native + OPFS) crash/fault parity + real native/Wasm host conformance.

---

## 4. Target Architecture

### 4.1 Crate & Target Layout

```text
partition (durable authority; log + materialized jobs)
     │ Start { one job's journal, args, retry_info, … } / Yield / Resume
     │ no partition round trip for a replayed step; may cross machines later
wflow host (owns an attempt's ReplayMachine and replay cursor)
     ├── native Session<F> ── in-process step port ── handler
     └── wash_plugin_wflow ── per-step WIT imports ── Wasm handler (PR 4)
                                                     WflowCtx / wflow_wdk
```

`wflow_wdk` (native, `wasm32-unknown-unknown`, `wasm32-wasip3`) contains the authoring API and the per-step vocabulary. `wflow_core` depends on it, not the reverse: it owns the protocol, replay machine and native `Session`; the host can run these without running a partition. There is no per-runtime engine. PR 4 maps the step port to WIT; the wash plugin will own replay, not forward `Start` into the component. The driver, SQLite store, facade and browser harness above these crates are later layers (§6); `wflow_tokio` and `wflow_sdk` stay in place until the migration.

### 4.2 Storage Split (Simple Log as Ground Truth; SQLite for Materialized State)

- **`LogStore` (ground truth — intentionally simple & scalable for SQLite, NATS, Bifrost, KV):**
  - `open(partition_incarnation) -> LogHeader { authority_epoch, frontier, archived_lsn }` (bumps epoch, fences prior writers).
  - `append(epoch, expected_lsn, entry_bytes) -> Result<u64, LogError::{Fenced, NotCommitted, Ambiguous}>`.
  - `read_range(from_lsn, limit) -> LogPage`.
  - `trim_through(archived_lsn, page_size) -> TrimProgress`.
  - No SQL indexes, no point lookups, no snapshot blobs.
- **`SnapStore` (decoupled, object-store friendly):**
  - `put_snapshot(partition_incarnation, cut_lsn, bytes) -> SnapRef`.
  - `commit_pointer(partition_incarnation, cut_lsn, snap_ref)` (monotonic CAS; advances `archived_lsn`).
  - `load_latest(partition_incarnation) -> Option<(u64, Bytes)>`.
  - `gc_older_than(cut_lsn)`.
- **`MaterializedStore` (derivative, rebuildable cache — SQLite shines here):**
  - `applied_lsn() -> u64`.
  - `apply(lsn, transition, index_effects)` (updates active jobs, runnable queue, receipts, deadline index, expiry index, monotonic observation revision).
  - Indexed queries: `get_receipt(key)`, `load_active_jobs()`, `due_deadlines(now_ms, limit)`, `expired_receipts(now_ms, limit)`, `watch_since(rev)` (ADR 027 long-poll seam).
  - Rebuildable from `SnapStore::load_latest` + `LogStore::read_range(snap_lsn + 1..)`.
  - On local single-DB SQLite (`wflow_sqlite`), an optional same-`SqliteDb` `BEGIN IMMEDIATE` write-tx composer can commit `LogStore::append` + `MaterializedStore::apply` atomically (single fsync, zero boot replay on clean stop) while keeping the three traits strictly independent.

### 4.3 The 5 Sans-IO Machines

1. **`PartitionMachine` (`wflow_core/partition/`):**
   - Split cleanly into `types.rs` (`structstruck`), `job.rs`, `machine.rs`, `snapshot.rs`.
   - `Job` carries `target: WflowTarget` (`wflow_key` + optional opaque `pin` for nodule revision/digest), `args_json`, `priority`, `policy: InvocationRetryPolicy`, `retention_ms`, explicit `phase: JobPhase` (`Runnable | Running { lease } | Waiting { lease: Option<Lease>, wait } | RetryBackoff { fire_at_ms } | Paused { reason } | Cancelling { ... }`), `steps: Vec<Step>` (`StepOutcome::Ok(json) | TerminalErr(err)`), `retry_info: EntryRetryInfo` (`retries_since_progress`, `retry_loop_started_at_ms`, `restarts_since_progress`), and wait/signal/promise state.
   - Restate semantics: key-only idempotency, partition-default `InvocationRetryPolicy` (`on_max_attempts: Pause | Kill`) + `Command::Resume`, `WaitKind::Timer | Recv { deadline_ms } | Promise { name, deadline_ms }`, durable `Prune` with frozen `retention_ms`.
   - Pure `prepare(Command) -> Decision` + `apply(Transition)` (never reads wall clocks).
2. **`SchedulerMachine` (`wflow_core/scheduler.rs`):**
   - Owns runnable queue ordered by `(priority, admitted_order)`, node-wide concurrency cap (`max_in_flight_leases`), unified deadlines (`Timer`, `Retry`, `Regrant`, `Prune` with Restate-style in-flight purge cap e.g. 32), and per-lease `inactivity_timeout` / `abort_timeout`.
3. **`ActivationMachine` (`wflow_core/activation.rs`):**
   - Owns process-local lease lifecycle (`Spawning -> Running <-> ParkedOnWait -> Draining -> Gone`), lease fencing, spawn error classification (`Rejected` -> `ActivationFailed`; `Unavailable` -> `Revoke` + exponential backoff), unexpected session loss recovery, and `Draining` completion tracking ("stopped before replaced").
4. **`CompactorMachine` (`wflow_core/compactor.rs`):**
   - Owns dirty transitions/age, decoupled async snapshot capture (`SnapStore::put_snapshot` -> `commit_pointer`), and bounded `LogStore::trim_through` paging with non-spinning backoff on `NotCommitted`.
5. **`ReplayMachine` (`wflow_core/replay.rs`):**
   - The execution host checks `StepMeta` at its cursor and latches the first fork (`Diverged / Truncated / Abandoned`). The handler specifies `RunRetryPolicy`; the host evaluates it against `EntryRetryInfo` (`After(delay) | GiveUp`). Only the partition records the outcome. Built: 12 laws, see §8.

### 4.4 External Events: Restate Primitives vs PR #117's `named_recv`

PR #117's `named_recv("approval")` is **not** a named promise or named channel—it only tags `StepMeta.name` for replay checking while popping from a single anonymous FIFO `VecDeque<Message>` (`send_message(key, id, payload)` has no name/topic, so out-of-order external messages silently cross wires).

Restate's three durable external-event primitives:

| Primitive | Address | Resolution | Best fit |
| --- | --- | --- | --- |
| **Workflow Promise** (`ctx.promise("review")`) | `(job_key, promise_name)` | **One-shot** (`resolve(val)` or `reject(err)` once; readable/peekable many times during retention) | Approvals, waiting for a named milestone, exposing intermediate results to shared handlers/observers |
| **Signal** (`ctx.signal("steering")`) | `(job_key, signal_name)` | **Multi-shot** (named FIFO queue per signal name; each wait pops the next event for *that* name) | Agent steering, repeated notifications, streaming inputs |
| **Awakeable** (`ctx.awakeable()`) | Generated unique callback token | **One-shot** (`resolve`/`reject` by opaque token) | External webhooks / third-party callbacks that don't know the job key |

**Recommended direction for `wflow`:**
- **Workflow Promises** (`ctx.promise("name").await` / `resolve_promise(key, name, val)` / `reject_promise(key, name, err)`) are tiny to add to `PartitionMachine` (`BTreeMap<String, PromiseState>`) and directly solve one-shot external coordination & nodule interaction (ADR 027).
- **Named Signals** (`ctx.recv("topic").await` / `send_signal(key, topic, id, payload)` — with default topic for unnamed `recv`) fix the cross-wire footgun of PR #117's anonymous FIFO while preserving multi-message `recv` semantics (`recv_message` / `recv_message_then_effect`).
- **Awakeables** can layer on top later as a generated token mapped to a named promise (`awakeable:<id>`), requiring zero new authority primitives.

### 4.5 Portable Driver Composition (`wflow_driver`)

Follows `src/big_automata/kit/calls.rs` laws 1–9:
- `start(log, snap, materialized, host, clock, config) -> (PartitionHandle, impl Future<Output = DriverExit>)`.
- Spawns nothing; polls `HostSpawn`, `SessionYield` (with `kit::calls::Aborts`), `SnapshotUpload`, and `LogTrim` inside `kit::calls::Pool<Call>`.
- **No `+ Send` bounds on `LogStore`/`SnapStore`/`MaterializedStore`/`Host` generics** (auto-trait leakage gives `Send` on native Tokio and `!Send` in browser/JS embedders).
- Uses `Pool::drive` (law 9) around inline store awaits so limited SQLite connection pools cannot deadlock.
- Fast boot: if `MaterializedStore::applied_lsn == LogStore::frontier`, skip log replay and load active jobs + next deadlines directly from SQLite; let `SchedulerMachine` drain runnable jobs under `max_in_flight_leases`.
- Typed `Halt` / `DriverError::Stopped` on `LogError::Fenced` or `LogError::Ambiguous`; clean stop flushes a final snapshot and drains remaining mailbox callers with `Stopped`.

### 4.6 Evolvability Seams (v1 vs v2)

- **In v1:** Restate vocab, domain store split (`LogStore`/`SnapStore`/`MaterializedStore`), key-only idempotency, partition-default `InvocationRetryPolicy` + `Paused`/`Resume`, per-step `RunRetryPolicy` + `StepOutcome::TerminalErr` + `EntryRetryInfo`, sequential steps + `recv_timeout`, priority + concurrency cap, `inactivity_timeout`/`abort_timeout`, `WflowTarget` pin field, `MaterializedStore` revision stream seam, portable native + `wasm32-unknown-unknown` driver + OPFS SQLite, full ADR 069 verification.
- **Seams baked into v1, implementable cleanly in v1 or immediately after:**
  - **Named Workflow Promises & Named Signals** (`WaitKind` + `promises` / per-topic `signals` map).
  - **Cooperative `Cancelling` / `WFLOW-CLEANUP`** (`JobPhase::Cancelling`, `RestartPolicy::{Resume, CleanupOnRestart}`, `ActivationMachine::Draining` already built for "stopped before replaced").
  - **Concurrent steps (`join`/`select`)** (v2+): keep session protocol correlation-ID-based so command/notification separation can evolve without breaking WDK wire shape.
  - **ADR 027 `wflow` service behind dispatch** (separate wiring PR once `wflow` lands): wraps `PartitionHandle` + `MaterializedStore` revisioned long-poll behind `wflow.{start, watch, resolvePromise, signal, cancel, resume}`.
  - **JS/Node/Browser library** (future): `wasm-bindgen` wrapper over `wflow_driver` + `ReplayMachine` + JS `Host` (`!Send` works out of the box).

---

## 5. Verification Plan (ADR 069 + `sim_rs`)

1. **Laws + Naive Oracle + Differential Proptest:**
   - Every machine (`PartitionMachine`, `SchedulerMachine`, `ActivationMachine`, `CompactorMachine`, `ReplayMachine`) has explicit laws, a naive reference oracle, and proptest differential suites.
2. **Quint + TLC Exhaustive Full-Graph Conformance + Planted Mutants:**
   - Three small focused specs under `src/wflow_core/*/spec/`:
     - `partition.qnt` (job lifecycle, epoch/lease fencing, waits, retries, pause/resume, prune)
     - `activation.qnt` (spawn/run/park/drain/loss/backoff)
     - `compactor.qnt` (snapshot upload -> pointer CAS -> log trim -> crash)
   - Verified with `quint verify --backend=tlc` (exhaustive whole state graph in seconds), exported to `.graph.json`, every edge `(node, event) -> (commands, node')` replayed against real Rust machines in `conformance.rs`, plus planted-bug tests proving invariants & edges catch regressions.
3. **Store Backend Law Suite + Fault Injection:**
   - Shared law suites for `LogStore`, `SnapStore`, and `MaterializedStore` run identically against `Memory*` and `Sqlite*` (native + `wasm32` OPFS), plus `sqlite_rs::faulty` injecting `NotCommitted`, `Ambiguous`, and crash-between-log-and-materialized faults.
4. **Deterministic Simulation (`sim_rs`):**
   - Full `PartitionDriver` (M1–M4 + memory stores + simulated `Host` with latency, crashes, hung steps, `Unavailable` spikes, duplicate yields) driven by `sim_rs::World` + `VirtualClock` + `Recorder` + `assert_replays`.
   - Proves liveness (timers, retries, inactivity/abort timeouts, prunes, compaction, crash/restart convergence) and runs `turn::OneTurn` (law 9 deadlock check).
5. **Public-API E2E Parity Ledger & Real Hosts (`wflow` + `wflow_web`):**
   - Explicit ADR 069 §5 parity table accounting for every test from `main`'s `src/wflow/test/*`:
     - `fails_once`, `fails_until_told`, `cancel_job`, `recover_from_log`, `recv_message`, `recv_message_then_effect`, `sleep_then_effect`, `sleep_then_succeed`, `keyvalue_plugin`, `effect_chain_perf`.
   - Run on **real `sqlite_rs`** (not only `MemoryStore`), with crash/reopen recovery, native-vs-Wasm (`test_wflows.wasm`) parity, and `wflow_web` Playwright OPFS browser e2e.

---

## 6. Proposed PR Stack

1. **PR 1 — authoring kit and execution host (`stack/wflow-01-wdk-replay`):** `wflow_wdk` (`WflowCtx`, `Bundle`, step port); `wflow_core` (session protocol, replay machine, native `Session`, and its law/oracle/differential/simulation suites).
2. **PR 2 — `wflow_core` machines + store traits + TLC specs:** `PartitionMachine`, `SchedulerMachine`, `ActivationMachine`, `CompactorMachine`, `LogStore`/`SnapStore`/`MaterializedStore` + memory oracles, TLC `.qnt` specs + full-graph conformance + planted mutants.
3. **PR 3 — `wflow_driver` + `sim_rs` DST:** Portable `kit::calls::Pool` driver (native + `wasm32-unknown-unknown`), `sim_rs` DST suite (replay determinism, liveness, fault injection, `OneTurn` law 9).
4. **PR 4 — `wflow_sqlite` + `wflow` facade + `wash_plugin_wflow`:** `sqlite_rs::SqliteDb` storage impls + store law suite + `sqlite_rs::faulty` tests; implement the guest step port with WIT imports, run `ReplayMachine` in `wash_plugin_wflow` and port `test_wflows`; retire `wflow_tokio` & `wflow_sdk`.
5. **PR 5 — E2E Parity Suite + `wflow_web` (Playwright OPFS) + ADR:** Full SQLite e2e parity ledger + native/Wasm conformance + browser OPFS Playwright test + concise architecture ADR.

---

## 7. Remaining Open Calls (Non-Blocking; Settle Before PR 2)

- **Job vs handler lifecycle:** A job outlives an attempt (and may outlive the host process). A waiting, backing-off or paused job can have no handler in memory and still need the same code when it next runs. A receipt need not keep a runner alive. [Restate versioning](https://docs.restate.dev/services/versioning) separates pinning an invocation from retaining its immutable deployment, and allows an explicit compatible re-pin on resume. For wflow, Wasm artifact retention/caching belongs above core; before PR 2 decide when a pin is required/resolved, what happens to a native job on binary upgrade or a missing pin, whether to support re-pin, and when a long-waiting job releases its pin. PR 1 does not decide those policies.
- **Speculation:** Replaying recorded steps saves partition traffic; it does not authorize two hosts to execute the next side effect. V1 keeps durability before visibility. A fence prevents a stale attempt's *commit*, not an external write its closure already made. Dry replay against another build would also need to prevent out-of-step I/O, not merely suppress fresh `run` closures. No speculative execution in this layer.
- **Cooperative `Cancelling` / `WFLOW-CLEANUP`:** Decide whether to land `JobPhase::Cancelling` + `RestartPolicy::CleanupOnRestart` inside PR 2 (v1) or right after PR 5 (seam is already in `JobPhase` and `ActivationMachine::Draining`).
- **Crate granularity:** Keep `wflow_driver` and `wflow_sqlite` as separate crates (matching `big_automata` / `big_automata_sqlite`) or fold `wflow_driver` into `wflow_core`/`wflow`.

---

## 8. PR 1 As Built: Authoring Port and Host Replay

1. **The execution host holds the journal and replay machine.** `Start` carries one job's recorded steps, not the partition log. A host can replay those steps without asking the partition; the partition remains the authority for new outcomes. In Wasm, asking the local host for each step keeps the journal out of guest linear memory. Moving the host to another machine should change the transport here, not the handler API; attempt fencing, reconnect and loss handling still belong to the later partition and driver layers.
2. **A session is a future the driver holds; there is no `wflow_wdk_native` crate.** `Session<F>` owns the wflow's future and the machine. `next_yield()` polls the wflow until the machine has something to say; `resume()` feeds the answer back. It spawns nothing and has no channel, so the PR 3 driver runs sessions in its `kit::calls::Pool` like any other call and cancels one by dropping it (laws 4 and 7 of `kit/calls.rs`). `Send` is the wflow future's to say: `Session` adds no bound and takes none away (tested both ways).
3. **WIT bindings and the plugin move together in PR 4.** The Wasm handler takes the same `WflowCtx` but its port is an import adapter, not a `Session`. The WDK contract includes both Wasm targets; the engine's contracts are native and `wasm32-unknown-unknown`.
4. **Dependency direction:** `wflow_core` consumes the WDK port vocabulary and `big_automata::kit`'s clock and instant. Handlers link no engine or partition protocol, and the WDK does not depend on the workspace.
5. **Authoring API.** `async fn(WflowCtx, Args) -> Result<Out, WflowError>`; the context is passed by value and its methods take `&mut self`, so steps are sequential by the borrow checker.
   - `cx.run(impl Into<Run>, || async { .. }) -> Result<T, TerminalError>`; `Run::named("x").retry(RunRetryPolicy { .. })`, and a `&str` is a run with no policy.
   - `cx.sleep(Duration)`, `cx.recv::<T>(signal)`, `cx.recv_timeout`, `cx.promise::<T>(name)`, `cx.promise_timeout`.
   - Values are plain serde JSON (main's `Json<T>` wrapper is gone). A run returns the value as read back from its JSON on the first attempt too, so every attempt sees the same value.
   - `WflowError::{Terminal, Transient}`; `?` on an `eyre::Report` is transient unless the report carries a `TerminalError`, so a step's terminal error stays terminal through a helper that returns `eyre::Result`.
   - **An attempt-ending event never returns to the wflow.** A run that failed and is to be retried, and a fault, leave the step's future pending; the session yields the end and drops the wflow. The code after the step does not run, so a failure cannot be swallowed into a result (#117's completion guard existed to catch that after the fact).
6. **The host evaluates the handler's retry parameters.** `EntryRetryInfo::next_retry` is called from the replay machine. Retry: `Yield::Failed { retry_after_ms: Some }`. Give up: the error becomes the step's durable `StepOutcome::TerminalErr`, which the wflow receives from `run` and may compensate for. No policy: `retry_after_ms: None`, and the partition's `InvocationRetryPolicy` decides. `max_attempts` counts the first try. There is no `Default`.
7. **Protocol.** `Start { job_id, wflow_key, args_json, journal, retry_info }`; `Yield::{Completed, Wait, Failed, Finished, Faulted}`; `Resume::{Committed, Resolved}`; every message names its step by journal index. `Start.journal` holds completed entries only: a wait that is registered and unresolved is yielded again by the next attempt, and the partition dedupes it by step index. That is a requirement on `PartitionMachine` (PR 2).
   - `EntryRetryInfo { retry_count, retry_loop_ms }` is the partition's count of failures since the last recorded step. A crash is not a failure. §4.3's `restarts_since_progress` is not in the protocol: no guest decision reads it.
8. **Faults.** `Diverged { step, expected, found }` (another kind or name at a recorded step), `Truncated { steps, recorded }` (returned short of the journal), `Abandoned { step }` (a step's future dropped before it settled, then another step taken or the wflow returned). `Fault::Panicked` for a Wasm trap is added with the Wasm host in PR 4; a panic in a native wflow is not caught and panics the driver's future, per the repo's rule that programming errors crash.
9. **Internal driver invariants vs external input.** A resume that does not answer the yield in flight (another step, the other kind, before the yield was taken, after the end) panics. `enter`, `returned` and `failed` accept any order of calls. Machine operations such as `ran` require a matching active step; the future WIT host must validate import order at the guest boundary, not let a malformed guest call panic the process.

### Verification done in PR 1

- The standalone WDK test calls `run` with a port that can return only the requested outcome. It exercises a handler without constructing a session, receiving any journal or linking core. The native `Session` tests below drive the real host implementation of the same port.
- `replay.rs` states 12 laws; `replay/tests/laws.rs` has a `law_N_...` test for each, and `#[should_panic]` tests for each driver misuse.
- `replay/oracle.rs` is a naive machine that keeps the attempt's history as a list and recomputes every answer from it. `replay/tests/differential.rs` drives both with the same generated inputs (2048 cases) and compares every answer. A fixed-seed test measures the generator's reach (of 400 runs of 60 inputs: 262 settle a fresh step, 123 settle three, 375 end, 25 are still going) and fails if it drops.
- `session/tests/sim.rs` runs generated wflows on the real `WflowCtx` and `Session` against a fake partition, dropping the session before and after each record. Asserted on every path: a recorded run's closure never runs again, yields number the journal in order, a policy's delays and give-ups are the ones it computes from the partition's own count, the wflow saw exactly what the journal records, a finished journal replays to the same result with no yield and no closure run, a fork is stopped at the step it happens at. Reach, fixed seed, of 400 jobs: 348 finish, 52 wear the partition out, 80 have a run given up on, 252 lose a session to a crash.
- No Quint model for `ReplayMachine` in this layer. It is one actor with sequential inputs, which the laws, oracle and differential cover; the interleavings worth a model checker are between sessions and the partition, and belong to `partition.qnt` in PR 2.
- Two mutations at the new port boundary were also caught: treating `Entered::Replayed` as `Fresh` ran the forbidden closure in `a_handler_replays_via_a_step_port_without_a_journal`; discarding the handler's retry policy in the native port broke `a_policy_that_gives_up_hands_the_wflow_a_recorded_error`.
- 19 planted bugs from the original replay suite, one at a time, each failed at least one test (the tests named are the narrowest that caught it; most were also caught by the differential and the simulation):

| Planted bug | Caught by |
| --- | --- |
| Replay hands over a step recorded under another kind or name | `law_2`, differential, `a_fork_is_caught_where_it_happens` |
| A replayed step does not advance the cursor | `law_1`, differential, simulation |
| A settled step does not advance the cursor | `law_3`, `law_4`, differential, simulation |
| A commit for another step is accepted | `law_4_a_resume_for_another_step_panics` |
| A run returns before its outcome is recorded | simulation, 6 scenarios |
| The failing try is not counted | `law_6`, differential, simulation |
| `max_attempts` allows one try too many | `max_attempts_counts_the_first_try`, `law_6` |
| A give-up ends the attempt instead of recording the error | `law_6`, differential, simulation |
| A resume does not reset the failure count | `law_7`, differential, simulation |
| The retry loop is not re-timed at a resume | `law_7`, `law_12`, differential, simulation |
| A failure dated in the past adds time | `law_12`, differential |
| A return short of the journal finishes the job | `law_8`, differential, `a_fork_is_caught_where_it_happens` |
| A step may be entered over an untaken settlement | `law_9`, differential |
| A failure after the end replaces the end | `law_10`, differential |
| An end does not replace an untaken yield | `law_10`, differential, `a_dropped_step_faults_the_job` |
| A resume does not wake the parked step | `a_resume_wakes_a_step_inside_a_nested_executor` |
| An ended session keeps its wflow | `a_session_yields_nothing_past_its_end` |
| A terminal error in a report turns transient | `a_terminal_error_stays_terminal_through_a_report` |
| A wait that timed out replays as a value | `a_recorded_value_of_another_type_is_a_terminal_error`, simulation |

  The first run of the retry-loop mutant slipped past the differential at 256 cases, which is why it runs 2048. The seeds proptest saved for the mutants are checked in under `src/proptest-regressions/`.

---

## 9. PR 2 As Built: Partition/Host Machines, Domain Stores & TLC Full-Graph Conformance

1. **Four sans-IO machines in `wflow_core` (legacy modules untouched for compatibility until PR 4):**
   - **`PartitionMachine` (`partition/{types,job,machine,snapshot}.rs`, 14 laws):** key-only idempotency & monotonic incarnations; `WflowTarget { wflow_key, pin: Option<String> }` recorded at admission; `HandlerUnavailable` and `AttemptFaulted` transition to `Paused` without burning retries; explicit `Resume` resets retries and may re-pin `target`; `live_pins()` counts only live jobs (never settled receipts); named per-topic FIFO signals with `(signal, message_id)` dedup + one-shot named promises with immediate resolution; cooperative `JobPhase::Cancelling` ("stopped before replaced"); bounded `InvocationRetryPolicy` (`OnMaxAttempts::{Pause, Kill}`); compact `Receipt` with frozen `retention_ms`; point-in-time `PartitionStateSnapshot`.
   - **`SchedulerMachine` (`scheduler.rs`, 8 laws):** priority-then-FIFO runnable queue, node-wide `max_in_flight_leases` cap, durable wall-clock deadlines (`Timer`, `Retry`, `Prune` with separate `max_in_flight_prunes` cap so purges never starve live jobs), and monotonic local timeouts (`Regrant`, `Inactivity`, `Abort`).
   - **`ActivationMachine` (`activation.rs`, 8 laws):** process-local slot lifecycle (`Spawning -> Running <-> ParkedOnWait -> Draining -> Gone`), lease fencing (dropping stale `SpawnSucceeded` handles), spawn error classification (`Rejected -> ReportHandlerUnavailable` vs `Unavailable -> RevokeAndBackoff` with capped exponential backoff), unexpected session loss recovery without burning retries, and `Draining { pending }` ("stopped before replaced").
   - **`CompactorMachine` (`compactor.rs`, 8 laws):** decoupled snapshot upload -> monotonic pointer CAS -> snapshot GC alongside bounded `LogStore::trim_through` paging, concurrent-append dirty tracking, graceful shutdown flush, and non-spinning exponential backoff on failures.
2. **Domain storage split (`store.rs`, `store/memory.rs`, `store/laws.rs`):**
   - `LogStore` (simple append-only ground truth with epoch fencing + paged `read_range` + bounded `trim_through`), `SnapStore` (decoupled blob uploads + monotonic `commit_pointer` CAS + active-preserving `gc_older_than`), and `MaterializedStore` (indexed `due_deadlines`, `expired_receipts`, `live_pins`, revisioned `watch_since` long-poll seam, and `rebuild_from_stores` parity).
   - RPITIT async methods with **no `+ Send` bounds** (verified with a `!Send` `Rc`-holding `LogStore` implementation and `wasm32-unknown-unknown` build).
   - Shared async law suite in `store::laws` gated behind `#[cfg(any(test, feature = "test-harness"))]` so PR 4's `wflow_sqlite` (native + OPFS) runs the exact same contract.
3. **Verification done in PR 2:**
   - **Laws + Naive Oracles + Differential Proptests:** every machine has named law tests, an independent naive oracle, and differential proptests passing at `PROPTEST_CASES=4000` (24,000+ multi-step traces across all machines, including JSON snapshot round-trips and epoch bumps).
   - **Quint + TLC safety and full-graph conformance are separate checks.** Rust replays 38,063 projected graph edges in total:
     - `activation/spec/activation.qnt` (`graphActivation`): 39 nodes, 900 edges; 2/2 spec mutants caught (`mutantReplaceWhileDraining`, `mutantIgnoreLeaseFence`); every edge + key isolation replayed in `activation::tests::conformance`.
     - `compactor/spec/compactor.qnt` (`graphCompactor`): 2,000 nodes, 6,939 edges; 2/2 spec mutants caught (`mutantTrimThroughFrontier`, `mutantAdvanceOnUpload`); every edge replayed in `compactor::tests::conformance`.
     - `partition/spec/partition.qnt` (`graphPartition`): the original Rust edge replay passed even though TLC rejected the base safety invariant. Revoking a cancelling lease settles the job to a receipt, which has no retry counter; `sCrashIsNotFailure` now compares counts only when the job stays live. The independent cancellation check is unchanged.
       - **Safety:** TLC exhausted 30,225 distinct states, including the bookkeeping for the last transition. Both mutants produced invariant counterexamples: `mutantIgnoreEpochFence` committed a step at stale epoch 1 under authority epoch 2; `mutantBurnRetryOnRevoke` increased retries from 0 to 1 while revoking a running job back to runnable.
       - **Conformance:** `partition.py regen --check` confirmed the unchanged fixture (1,230 nodes, 30,224 edges). Rust replayed every edge in `partition::tests::conformance`.
   - **Planted Rust mutants (12/12 caught, then reverted):**

| Planted bug | Caught by |
| --- | --- |
| Skip `authority_epoch` fence in `PartitionMachine::check_active_lease` | `law_3_epoch_and_generation_fencing`, `partition::tests::conformance` |
| `RevokeLease` increments `retry_count` on `Running` | `law_9_crash_revoke_does_not_count_as_failure`, `partition::tests::conformance` |
| `live_pins()` includes settled receipts | `law_13_and_14_receipt_retention_and_live_pins`, `store::tests` |
| `Prune` removes receipt before `retained_until_ms` | `law_13_and_14_receipt_retention_and_live_pins`, `partition::tests::conformance` |
| `SchedulerMachine::drain_grants` exceeds `max_in_flight_leases` | `law_1_and_2_priority_fifo_and_concurrency_cap` |
| `SchedulerMachine::next_wall_deadline_ms` reports blocked prune | `law_4_5_6_durable_deadlines_and_prune_cap` |
| `ActivationMachine` spawns immediately while `Draining` | `law_1_and_7`, `law_8`, `activation::tests::conformance` |
| `ActivationMachine` does not reset unavailable streak on spawn success | `law_3_and_4`, `activation::tests::conformance` |
| `CompactorMachine` trims through `frontier_lsn` instead of `archived_lsn` | `law_5`, `law_7_and_8`, `compactor::tests::conformance` |
| `CompactorMachine` advances `archived_lsn` on upload before pointer commit | `law_6`, `compactor::tests::conformance` |
| `MemoryLogStore::open` does not increment `authority_epoch` | `memory_log_store_obeys_all_laws`, `not_send_store_impl_works_without_shims` |
| `MemorySnapStore::gc_older_than` deletes active committed snapshot | `memory_snap_store_obeys_all_laws` |

---

## 10. PR 3 Implementation Plan: `wflow_driver` + `sim_rs` DST

Branch `stack/wflow-03-driver-dst` on top of PR 2. One concern per commit; tests first (watch them
fail), heavy runs on mothership-alpha (`ssh dman-os@mothership-alpha`, worktree under
`/home/dman-os/build/worktrees/`, plain `nix develop`, mbx). The laptop edits; alpha verifies.

### Design settled here

- **New crate `src/wflow_driver`** (plan §7 granularity call: separate crate, like
  `big_automata_sqlite`). Deps: `wflow_core`, `wflow_wdk`, `big_automata`, `async-channel`,
  `futures`, `serde_json`. Targets: native + `wasm32-unknown-unknown` in `guardrails.toml`.
- **Host seam lives in the driver** (`host.rs`), not core: `trait Host { type Session: HostSession;
  fn spawn(&self, start: Start) -> impl Future<Output = Result<Self::Session, SpawnError>>; }` and
  `trait HostSession { fn next_yield(&mut self) -> impl Future<Output = Yield>; fn resume(&mut self,
  Resume); }`. No `Send` bounds. `NativeHost<R, F>` adapts PR 1's route closure
  (`Fn(&str, WflowCtx, Json) -> Option<F>`) to `Host`; `Session<F>` implements `HostSession`
  directly. `None` from the route is `SpawnError::Rejected`. PR 4's Wasm host implements the same
  trait.
- **Two clocks**: `big_automata::kit::Clock` (monotonic `Instant`, drives `Pool::wait` timers and
  the machines' `mono_ms`) plus `WallClock = Arc<dyn Fn() -> u64 + Send + Sync>` (ms since epoch,
  the machines' `now_ms`). `start(log, snap, materialized, host, mono, wall, config)` — the plan
  §4.5 signature with the wall clock made explicit; sim tests build both from `VirtualClock`.
- **Durability before visibility, one pipeline**: every `Decision::Commit(t)` is serialized
  (`serde_json`, the encoding `rebuild_from_stores` already reads) → `LogStore::append` at
  `last_lsn + 1` → `PartitionMachine::apply` → `MaterializedStore::apply` → only then side effects
  (scheduler/activation feeds, session resumes, caller acks). The append+apply pair is an inline
  await run through `Pool::drive` (law 9). `LogError::Fenced`/`Ambiguous` halt the loop with a
  typed `DriverExit::Halted`; other store errors are outcomes the machines retry.
- **Boot**: `LogStore::open` bumps the epoch; `rebuild_from_stores` replays snapshot + log suffix
  into machine *and* materialized (it already applies to both), which is exactly the
  crash-between-append-and-materialize recovery. Fast path when `applied_lsn == frontier_lsn`:
  load active jobs + deadlines from the materialized store, skip replay.
- **Calls**: one `enum Call` (Spawn, SessionYield, SnapshotUpload, PointerCommit, SnapshotGc,
  LogTrim) executed by one `run_call` async fn; session yields tracked in `Aborts<(key, lease)>`,
  cancelled calls report `Done::SessionCancelled`. Pool outcomes feed the machines after the next
  flush (outbox pattern).
- **Handle**: `PartitionHandle` wraps `async_channel::Sender<Input>`; each command carries a
  oneshot reply the loop answers after the transition is durable + materialized (or with the
  noop/reject). Receipt observation stays on `MaterializedStore::watch_since` / `get_receipt`.

### Tasks (each: failing test first, then minimal code, then commit)

1. **Crate + host seam.** `Cargo.toml`, `guardrails.toml`, `lib.rs` laws, `host.rs` traits +
   `NativeHost`. Test: routes a known key to a `Session` that yields `Completed`; unknown key is
   `Rejected`; a `!Send` wflow future compiles through the seam.
2. **Boot + submit.** `driver.rs` `start`, `DriverConfig`, `DriverExit`, `PartitionHandle::submit`.
   Test: ack arrives only after append + materialize; duplicate key acks `AlreadyExists`; log
   entry decodes to `Transition::Admitted`; fenced open halts.
3. **Vertical slice.** Grant → spawn → poll → `RecordStep` → resume → `Finished` → `Settled` →
   receipt, leases released, scheduler cap respected. Test: one-run wflow settles; closure ran
   exactly once; receipt outcome matches; `applied_lsn == frontier_lsn`.
4. **Crash recovery + stale completions.** `sim_rs` crash after append before materialize; restart
   reconstructs the receipt without rerunning the recorded step. A yield from a revoked lease is
   rejected and its session dropped.
5. **Waits, timers, retries, cancel.** `RegisterWait`/`FireDeadline`/`WaitResolved`, signals and
   promises, `AttemptFailed`/`FireRetry`, pause/resume, cooperative cancel + drain,
   inactivity/abort timeouts. One named test per law touched.
6. **Compactor + prunes.** Upload → pointer CAS → GC + bounded trim wired to store calls; prune
   deadlines; final snapshot on clean stop.
7. **DST suite + mutants + matrix.** Seeded `sim_rs` scenarios (latency, crashes, hung steps,
   unavailable spikes, duplicate yields) with `assert_replays`; `turn::OneTurn` law 9 fixture;
   quiet-drain liveness; planted Rust mutants caught and reverted; clippy, `check-matrix`
   (native + `wasm32-unknown-unknown`), `guardrails api --bless`, lint/doctor.

### Progress (PR 3)

Each task lands as its own commit on `stack/wflow-03-driver-dst`, verified locally and on
mothership-alpha (`cargo nextest run -p wflow_driver`, clippy `-D warnings`).

| Task | Commit(s) | Pinning tests |
| --- | --- | --- |
| 1 host seam | `a15a2f2a4` | routes a known key; unknown key `Rejected`; a `!Send` wflow future through the seam |
| 2 boot + submit | `a15a2f2a4` | ack only after append + materialize; duplicate key `AlreadyExists` |
| 3 vertical slice | `d3f1c2b87` | one-run wflow settles; closure ran once; `applied_lsn == frontier_lsn` |
| 4 crash + stale | `ed6d67d2c`, `cd1837f35` | crash between append and materialize recovers the receipt without rerunning the step; a yield under a revoked lease is dropped, not applied |
| 5 waits/retries/cancel | `e737556ec`, `47af055ae`, `fbb5396a3`, `b263be536`, `13f89343e`, `142f62865` | durable timer fires a parked wflow; transient failure retries and replays recorded steps; signal/promise resolve a parked wait (queued + deduped); pause drains the session, resume regrants; cooperative cancel settles a `Cancelled` receipt (running, parked, paused); an inactive parked session gives up its lease without burning a retry and the wait still resolves; an abort timeout settles a cancel whose session has not reported. Every way a session ends goes through one place that closes the activation slot and settles a cancelling job or hands the lease back |
| 6 compactor + prunes | `c6d85e9e8`, `e3ec1800a` | restart takes back the lease a dead process held, and re-arms a pending timer, retry and receipt prune; a snapshot is taken at the threshold and the log trimmed behind it, and a fresh read model rebuilds from it; a clean stop takes a final snapshot |
| 7 DST + mutants + matrix | `344819d42` | kit law 9: an inline apply queued behind two pooled effects is served only because the loop drives its pool; the monotonic clock is read through the injected clock, so a clock ahead of the process's own still ages a dirty log into a snapshot (the simulation caught `Instant::elapsed` reading zero against a paused clock, spinning the loop forever); a partition under seeded trouble over 8 seeds (failing, slow and hung steps, late signals, processes dying mid-run, cancels, a clean stop), each seed replaying to the same trace, and the seeds together exercising retries, cancels, lapsed leases, crashes and parked waits. Planted mutants, each failing a named test: `Pool::drive` dropped from the apply, the materialize skipped, the lease revoke dropped from `session_stopped`, `RecoverStaleLease` dropped from `recover`, the clock read with `elapsed`. `check-matrix` native and `wasm32-unknown-unknown` pass; the API contract is blessed |

---

## 11. PR 4 Implementation Plan: `wflow_sqlite` + `wash_plugin_wflow` + `wflow` Facade

Branch `stack/wflow-04-sqlite-wasm-facade` on top of PR 3 (`863d9ba5e`). One concern per commit; tests first, heavy runs on mothership-alpha.

### Design settled here

- **New crate `src/wflow_sqlite`**: generic over `sqlite_rs::SqliteDb` (so native `Database`, browser `WebDb` in-memory/OPFS, Wasm `WitDb`, and `FaultyDb` all run unchanged). Schema & queries managed by `cargo x sql` (`sqlite/migrations/001_init.sql`, `sqlite/queries/*.sql`, generated `sqlite/gen.rs`), exporting `MIGRATIONS` and `MIGRATION_TABLE`. Targets: `native`, `wasm32-unknown-unknown`.
  - Three independent store handles (`SqliteLogStore<D>`, `SqliteSnapStore<D>`, `SqliteMaterializedStore<D>`) plus `SqliteWflowStore<D>` convenience bundle and `append_in` / `apply_in` transaction composers for atomic same-DB writes.
  - `SqliteMaterializedStore::apply` loads only the single touched `job_key` row and delegates transition reduction to a 1-key `PartitionMachine::from_snapshot` (O(1) SQL per transition, zero duplicated reducer logic). Indexed tables for `due_deadlines`, `expired_receipts`, `live_pins`, and `watch_since`.
  - `SqliteLogStore` maps pre-commit SQL failures to `LogError::NotCommitted` and `D::commit` failures to `LogError::Ambiguous`, verified with `sqlite_rs::faulty` (`FailBeforeCommit`, `FailAfterCommit`, `CrashBeforeCommit`, `CrashAfterCommit`, statement-level failures) and full `wflow_driver` crash/restart tests.
- **`Fault::Panicked` + WIT step-port boundary**:
  - Add `Fault::Panicked { message: String }` to `wflow_core::protocol::Fault`, `ReplayMachine::panicked`, and `ReplayMachine::active_step_kind` so `wash_plugin_wflow` validates guest import order without panicking the host.
  - Update `townframe:wflow` WIT (`src/wash_plugin_wflow/wit/main.wit`) to mirror `wflow_wdk::port::StepPort`: synchronous `enter`, async `ran` / `run-failed` / `wait`, and `bundle::run`.
  - Optional `wit` feature on `wflow_wdk` provides `WitStepPort` and `run_bundle::<B>`, keeping default `wflow_wdk` dependency-free.
- **`wash_plugin_wflow`**: owns `ReplayMachine` per active attempt and implements `wflow_driver::host::Host` / `HostSession`. Translates Wasm traps and malformed guest import calls into `Fault::Panicked` / `Yield::Faulted` without panicking the host process.
- **`test_wflows`**: ported from `wflow_sdk` to `wflow_wdk` (`features = ["wit"]`), keeping all test workflow behaviors (`fails_once`, `fails_until_told`, `sleep_then_succeed`, `sleep_then_effect`, `recv_message`, `recv_message_then_effect`, `cancel_job`, `effect_chain_perf`).
- **`wflow` facade & retirement**: rebuild `src/wflow` over `wflow_driver` + `wflow_sqlite` + `wash_plugin_wflow` (with both native and Wasm host wiring + test harness); retire `src/wflow_tokio`, `src/wflow_sdk`, and legacy modules in `src/wflow_core` (`gen`, `kvstore`, `log`, `metastore`, `snapstore`, legacy `partition/{effects,job_events,log,reduce,state}`).

### Tasks

1. **`wflow_sqlite` crate + store laws + `FaultyDb` fault tests + driver SQLite integration + planted mutants.**
2. **`Fault::Panicked` in `wflow_core` + updated `townframe:wflow` WIT + `wflow_wdk` `wit` feature (`WitStepPort` / `run_bundle`).**
3. **`wash_plugin_wflow` rewrite over `ReplayMachine` + `wflow_driver::host::Host` + `test_wflows` migration (updating `src/wasm_utils_rs/Cargo.toml` + lockfiles).**
4. **`wflow` facade rebuild + Wasm & native end-to-end tests + retire `wflow_tokio`, `wflow_sdk`, and legacy `wflow_core` modules.**
5. **Full verification: `cargo nextest`, `cargo clippy -- -D warnings`, `cargo x sql check --all`, `cargo x guardrails` (`lint`, `api --bless`, `doctor`, `check-matrix`), mothership-alpha run + mirror push.**

### Progress (PR 4)

Each task lands as its own commit on `stack/wflow-04-sqlite-wasm-facade`, verified locally and on `mothership-alpha`.

| Task | Commit(s) | Verification & pinning tests |
| --- | --- | --- |
| 1 `wflow_sqlite` | `3c7abb774` | `SqliteLogStore`, `SqliteSnapStore`, `SqliteMaterializedStore`, `SqliteWflowStore` + `append_in`/`apply_in` over `sqlite_rs::SqliteDb` (`cargo x sql` schema & queries). Fixed `sqlite_rs::FaultyDb` `is_write_sql` to skip leading SQL comments; strengthened `wflow_core::store::laws::assert_materialized_and_rebuild_laws` with a `RetryBackoff` deadline at `fire_at_ms = 500`. Shared store laws, `FaultyDb` pre/post-commit error & crash tests, and end-to-end `wflow_driver` SQLite recovery pass; 3/3 planted mutants killed (missing `LogError::Ambiguous` on commit failure, skipped `mat_deadlines` cleanup on transition apply, dropped `Retry` deadline indexing). |
| 2 `Fault::Panicked` + WIT + `wflow_wdk/wit` | `813d80b24` | Added `Fault::Panicked`, `ReplayMachine::panicked`, and `ReplayMachine::active_step_kind` (with replay oracle & law tests); updated `townframe:wflow` WIT to mirror `StepPort` (`enter`, `ran`, `run-failed`, `wait`, `bundle::run`); added optional `wflow_wdk/wit` feature (`WitStepPort`, `run_bundle`). |
| 3 `wash_plugin_wflow` + `test_wflows` | `fcc18bb47` | Rewrote `wash_plugin_wflow` around per-attempt `ReplayMachine` and `wflow_driver::host::Host` / `HostSession` (traps and invalid guest import order become `Fault::Panicked` without panicking the host); added `impl Host for Arc<H>` in `wflow_driver`; migrated `test_wflows` from `wflow_sdk` to `wflow_wdk` (`features = ["wit"]`) in `src/wasm_utils_rs/Cargo.toml`. |
| 4 `wflow` facade + retire legacy | `bbc2594dd` | Rebuilt `src/wflow` over `wflow_driver` + `wflow_sqlite` + `wash_plugin_wflow` with `WflowPartition`, `WflowTestContext`, and 12 e2e Wasm+SQLite+native-parity tests (`fails_once`, `fails_until_told`, `sleep_then_succeed`, `sleep_then_effect`, `recv_message` incl. buffered-before-wait, `recv_message_then_effect`, `cancel_job`, `effect_chain_perf`, `recover_from_log` via `crash()`/`abort()`). Fixed `Driver::on_yield` to resume+poll immediately on `Transition::WaitResolved` (with regression test in `wflow_driver`), erased `WflowWorkload` behind `BoundWorkload` to keep `Send` proofs shallow, retired `src/wflow_tokio`, `src/wflow_sdk`, and legacy `wflow_core` modules (dropping all 10 `LEGACY_DEBT` exemptions and `utils_rs`/`async-trait`/`tracing`/`loom`), and blessed `public-api.txt` for `wflow_wdk`, `wflow_core`, `wflow_driver`, and `wflow_sqlite`. |
| 5 verification + docs | `HEAD` | Full suite green: `x/wit-fetch.ts` clean; `test_wflows` `wasm32-wasip3 --release` build clean; `cargo clippy --all-targets --all-features -- -D warnings` clean across `sqlite_rs`, `wflow_wdk`, `wflow_core`, `wflow_driver`, `wflow_sqlite`, `wash_plugin_wflow`, `wflow`, `xtask`; `cargo nextest run` **239/239 passed** (`sqlite_rs` + `wflow_wdk` + `wflow_core` + `wflow_driver` + `wflow_sqlite` + `wash_plugin_wflow` + `wflow`); `cargo x sql check --all` ok (`src/wflow_sqlite`: 1 migration, 33 queries); `cargo x guardrails api --all --check` ok (all 42 contracts); `cargo x guardrails lint` 0 diagnostics on tracked files; `cargo fmt --check` clean; cross-target `check-matrix` verified (`wasm32-wasip3` for `test_wflows` and `wflow_wdk` with/without `wit`; `wasm32-unknown-unknown` for `wflow_wdk`, `wflow_core`, `wflow_driver`, and `wflow_sqlite` via `clippy` + `wasm-release` build); updated `CONTRIBUTING.md` repo guide and §11 ledger. |

---

## 12. PR 5 Design & Implementation Plan: Host Parity + Browser OPFS + ADR

Status: design approved by the operator, 2026-12-10. Branch `stack/wflow-05-e2e-web-adr` on PR 4
(`02bb9a147`). Execute in small TDD commits; builds, tests and Playwright run on mothership-alpha.

**Goal:** Prove the portable wflow stack behaves identically through native and Wasm hosts and survives
real browser OPFS close/reopen/reload, and record the architecture in an ADR.

**Architecture:** Native parity uses `NativeHost` and `WflowPlugin` over real `SqliteWflowStore<Database>`.
`wflow_web` is a test-only page + dedicated worker running `wflow_driver`, `SqliteWflowStore<WebDb>` and
`NativeHost`; Rust/WDK handlers compile directly to `wasm32-unknown-unknown`. Nested Wasm components stay
out of this layer: Wasmtime is native and browser components are ADR 018's separate `wcmp` concern.

**Tech stack:** Rust, `wflow_wdk`, `wflow_driver`, `wflow_sqlite`, `sqlite_rs::WebDb`, `wasm-bindgen`,
web-time, Web Locks, Deno, Playwright/Chromium.

### Approaches

- **Chosen: share the portable driver and native host in a dedicated worker.** This exercises the actual
  store traits, replay machine and driver with no browser-specific engine. OPFS requires the worker.
- **Rejected: page-only or in-memory browser smoke.** OPFS synchronous handles do not exist in a window,
  and memory storage cannot prove reload durability.
- **Rejected: nested Wasm component execution in PR 5.** It adds a second component engine and obscures
  the storage/host parity this layer is meant to isolate.

### Global constraints

- No `+ Send` bounds on portable store or host traits; spawn the browser driver with a local executor.
- Keep `LogStore`, `SnapStore` and `MaterializedStore` separate; durability precedes every visible ack.
- The worker holds one Web Lock for its lifetime before opening OPFS, as in `iroh_blobs_opfs_web`.
- Use existing `iroh_blobs_opfs_web` build/page/Playwright conventions and the pinned Playwright version.
- Do not edit legacy `plug_*` or `daybook_*` Rust code or the unrelated walker-kit scratch document.
- Back up each commit to `refs/heads/mirror/wflow-05` on mothership-alpha and run verification there.

### Review focus

- Reload submits the same job idempotently and never reruns the recorded pre-wait effect.
- A clean close takes its final snapshot; reopen and reload reconstruct the same parked wait.
- A replacement worker waits for the old worker's Web Lock instead of racing OPFS access handles.
- Store-law databases are unique per worker run so reload never mistakes law fixtures for pristine state.
- Browser exceptions, worker errors and console errors fail Playwright rather than passing silently.

### Task 1: Native/Wasm public-API parity ledger

**Files:** create `src/wflow/test/host_parity.rs`; modify `src/wflow/test.rs` and
`src/wflow/test/fails_once.rs`; modify this section with the behavior matrix.

- [x] Move `NativeParityBundle` and `test_native_vs_wasm_parity` out of `fails_once.rs` into a focused
  `host_parity.rs`, preserving the existing effect-chain and promise-then-effect assertions.
- [x] Add native equivalents of `sleep_then_succeed` and `recv_message_then_effect` to the same bundle;
  extend the parity test to compare receipt outcome and step count for effects, promises, durable timers
  and named signals on both hosts over real SQLite.
- [x] Record every legacy behavior (`fails_once`, `fails_until_told`, cancellation, log-only recovery,
  buffered/parked receives, promises, sleeps, effect chain and keyvalue) in a table naming its native,
  Wasm, SQLite, crash/restart and browser coverage; mark host-specific keyvalue coverage explicitly rather
  than claiming false parity.
- [x] On mothership-alpha run `cargo nextest run -p wflow host_parity` and
  `cargo clippy --all-targets --all-features -p wflow -- -D warnings`; expect all parity cases to pass.
- [x] Commit as `test(wflow): cover native and wasm host parity`.

#### Behavior coverage ledger

This table records host-level integration coverage in `src/wflow/test`; `—` means that layer is not
covered there, not that lower-level machine or store tests are absent.

| Legacy behavior | Native host | Wasm host | SQLite | Crash/restart | Browser |
| --- | --- | --- | --- | --- | --- |
| `fails_once` | — | `fails_once` | Real `Database` | — | — |
| `fails_until_told` | — | `fails_until_told` | Real `Database` | Clean stop/start over the same store | — |
| Cancellation | — | `cancel_job` | Real `Database` | — | — |
| Log-only recovery | — | `recover_from_log` | SQLite log; fresh snapshot/materialized stores are in memory | Ungraceful `crash()` followed by log-only rebuild | — |
| Buffered/parked receives and named signals | `host_parity`: named signal + effect only; no buffered-receive parity claim | `recv_message`, `recv_message_then_effect`, `host_parity` | Real `Database` | — | — |
| Promises | `host_parity`: promise + effect | `recv_message_then_effect`, `host_parity` | Real `Database` | — | — |
| Sleeps / durable timers | `host_parity`: `sleep_then_succeed` | `sleep_then_succeed`, `sleep_then_effect`, `host_parity` | Real `Database` | — | — |
| Effect chain | `host_parity` | `effect_chain_perf`, `host_parity` | Real `Database` | — | — |
| Keyvalue | Not applicable: WASI keyvalue is a Wasm-host capability; no native parity claim | `fails_until_told` and `cancel_job` through the WASI keyvalue plugin | Wflow state uses SQLite; keyvalue storage itself is in memory | Clean restart with shared in-memory keyvalue in `fails_until_told` | — |

No browser coverage exists at Task 1. Tasks 2–3 add the deliberately narrower `browser_recovery`
scenario (effect → named signal → effect) with OPFS close/reopen/reload; they do not turn the other
rows into browser parity claims.

### Task 2: `wflow_web` OPFS worker and durable scenario

**Files:** create `src/wflow_web/{Cargo.toml,guardrails.toml,main.rs,host.rs,worker.rs}` and
`x/wflow-web.ts`; modify root `Cargo.toml`, `Cargo.lock`, `CONTRIBUTING.md` and this ledger.

**Interfaces:** the worker uses `wflow_driver::driver::start`, `NativeHost::new`,
`SqliteWflowStore::open`, `assert_log_store_laws`, `assert_snap_store_laws` and
`assert_materialized_and_rebuild_laws`; the page reads `#status` and `#steps`.

- [x] Add the root workspace member and a wasm-only binary crate with an empty native `main`; declare only
  the browser build contract and internal dependencies on `big_automata`, `sqlite_rs`, `wflow_core`,
  `wflow_driver`, `wflow_sqlite` and `wflow_wdk`.
- [x] Implement the page/worker split after `iroh_blobs_opfs_web`: JSON step messages, panic/error
  reporting, a lifetime `wflow-web` Web Lock, `install_opfs_pool`, and `WebDb::open_opfs("wflow.sqlite")`.
- [x] Run all three shared store law functions against OPFS-backed stores with per-run unique law database
  names. Use `web_time::Instant::now` for `Clock` and `js_sys::Date::now` for `WallClock`.
- [x] Implement one `browser_recovery` WDK handler: a counted `run("durable_effect")`, a named `recv`, then
  `run("after_signal")`. First boot submits `browser-opfs`, waits until parked, asserts one effect call,
  stops cleanly, reopens on the same store and asserts the replay adds no effect call, then stops and posts
  `ready-to-reload`.
- [x] On the next worker incarnation, duplicate submit returns `AlreadyExists`, the same wait is restored,
  the new process's effect counter stays zero, a signal settles the expected receipt, and `done` is posted.
  An already-settled receipt on a later reload is verified without another signal.
- [x] Add `x/wflow-web.ts --build` using the locked wasm-bindgen CLI check and isolated feature resolver.
  On mothership-alpha run it plus `cargo clippy --config 'resolver.feature-unification="selected"'
  --locked -p wflow_web --target wasm32-unknown-unknown --profile wasm-release -- -D warnings`.
- [x] Commit as `feat(wflow_web): run durable workflows on browser OPFS`.

#### Browser recovery page contract

The page keeps `#status` at `running` until the worker posts either `ready-to-reload` after the
first boot's clean reopen, `ok` after a parked or settled reload, or `failed: ...`. Every successful
assertion appends one item to `#steps`; failures are never converted into successful steps.

The scenario uses signal `browser-signal`, message id `browser-signal-1`, and payload
`{"message":"hello from reload"}`. Its expected receipt has incarnation 1, target
`browser_recovery`, three steps, and a completed result containing the recorded `durable_effect`
and the `after_signal` value with that received payload. The parked and settled reload steps carry
the complete serialized receipt so the browser test can compare it exactly across incarnations.

### Task 3: Playwright OPFS reload test

**Files:** create `src/wflow_web/{package.json,playwright.config.ts,e2e/recovery.spec.ts}`; modify
`pnpm-workspace.yaml`, `pnpm-lock.yaml` and this ledger.

- [x] Add `@townframe/wflow_web` with `@playwright/test` 1.64.1, and a serial Chromium config whose web
  server is `deno run --allow-all ../../x/wflow-web.ts` on `127.0.0.1`.
- [x] Write `recovery.spec.ts`: fail on page/console/worker errors; load to `ready-to-reload` and assert the
  law, park, close and reopen steps; reload and assert `ok`, zero replayed durable-effect calls, the
  duplicate-submit outcome and exact receipt; reload once more and assert the settled receipt survives.
- [x] On mothership-alpha run `pnpm --dir src/wflow_web e2e`; expect the recovery spec to pass with no
  browser errors. Run `deno fmt --check x/wflow-web.ts src/wflow_web` and the pinned Biome checks.
- [x] Commit as `test(wflow_web): prove OPFS recovery across reloads`.

#### Tasks 1–3 implementation results

- **Task 1 (`91c292358`):** `cargo nextest run -p wflow host_parity` ran
  `wflow test::host_parity::test_native_vs_wasm_parity` and passed **1/1** (11 other `wflow` tests
  skipped by the filter). The four scenarios are six-effect chain (result `15`, six steps), promise plus
  effect (two steps), durable timer (one step), and named signal plus effect (two steps), comparing native
  and Wasm outcomes and step counts over real SQLite. `cargo clippy --all-targets --all-features -p wflow
  -- -D warnings` passed.
- **Task 2 (`e4916d0c6`, page-failure fix `e39ca1fa3`):** `deno run --allow-all x/wflow-web.ts --build`,
  the required `wflow_web` wasm-release clippy command, and `cargo x guardrails lint` passed. The page
  preserves and displays the first page, worker, bootstrap, or asynchronous failure instead of leaving a
  false `running` status.
- **Task 3 (`0ee90343e`, fixes `fc5aa85e2`, `66ffd0502`, and `6edc8359a`):** the real Chromium spec
  `e2e/recovery.spec.ts` / `OPFS reloads do not replay durable effects` passed **1/1** through three
  page/worker incarnations, with no page, console, or worker errors. Frozen pnpm install, wasm-release
  clippy, `deno fmt --check x/wflow-web.ts src/wflow_web`, `biome check src/wflow_web`, and
  `pnpm exec tsc --project src/wflow_web/tsconfig.json --noEmit` passed. The RED fixes moved Web Crypto
  lookup to the worker global, sized the persistent OPFS pool for all per-incarnation law databases and
  journals, and compared the nested receipt result as parsed JSON rather than by object key order.

### Task 4: Architecture ADR and final verification

**Files:** create `docs/adrs/078-wflow-runtime-architecture.md`; modify `CONTRIBUTING.md` and this ledger.

- [x] Write ADR 078 in ADR 000's shape: context, the three approaches above, numbered decisions for the
  store split, sans-IO machines, durability pipeline, host replay ownership, native/Wasm/browser targets,
  and compaction; consequences and deferred JS/component-host work. Status is Proposed for operator review.
- [x] Update the repo guide and PR 5 ledger with actual test names, commands and counts; mark PR 5 complete
  only after the checks below pass.
- [x] On mothership-alpha run `cargo nextest run -p sqlite_rs -p wflow_wdk -p wflow_core -p wflow_driver
  -p wflow_sqlite -p wash_plugin_wflow -p wflow`, `cargo clippy --all-targets --all-features` for those
  crates plus `wflow_web`, `cargo x sql check --all`, `cargo x guardrails doctor`, `cargo x guardrails lint`,
  `cargo x guardrails api --all --check`, `cargo x guardrails check-matrix`, and the Playwright spec.
- [x] Plant and revert one browser-recovery mutant: rerun the pre-wait effect during replay; expect the
  reload assertion on the zero effect counter to fail. Record the catch in the ledger.
- [x] Commit as `docs(wflow): record the portable runtime architecture`, then push the final mirror.

#### Task 4 verification evidence

The full runtime lane ran on mothership-alpha in clean detached worktree
`/home/dman-os/build/worktrees/wflow-05-generation-11-a-task-4-5762efc80` at `5762efc808ddaeafec2c26dbcb1077f67d337859`.
Every command used `env -u CARGO_TARGET_DIR nix develop -c ...`; the occupied `wflow-05` worktree was
not used. That commit differs from reviewed Task 3 HEAD `6edc8359a` only in `CONTRIBUTING.md`, ADR 078,
and this plan.

| Command / behavior | Result |
| --- | --- |
| `cargo build --locked --manifest-path src/wasm_utils_rs/Cargo.toml --release --target wasm32-wasip3 -p test_wflows` | PASS; release fixture built in 14.50 s before native tests |
| `cargo nextest run -p sqlite_rs -p wflow_wdk -p wflow_core -p wflow_driver -p wflow_sqlite -p wash_plugin_wflow -p wflow` | **239/239 passed, 0 skipped** in 11.751 s: `sqlite_rs` 104, `wflow_wdk` 1, `wflow_core` 83, `wflow_driver` 29, `wflow_sqlite` 8, `wash_plugin_wflow` 2, `wflow` 12 |
| Native `cargo clippy --all-targets --all-features` with the eight explicit `-p` arguments and `-- -D warnings` | PASS in 1 m 30 s |
| Browser `cargo clippy --config 'resolver.feature-unification="selected"' --locked -p wflow_web --target wasm32-unknown-unknown --profile wasm-release -- -D warnings` | PASS in 53.97 s |
| `cargo x sql check --all` | PASS for 40 SQL contexts; `src/wflow_sqlite`: 1 migration, 33 queries |
| `cargo x guardrails doctor` | PASS |
| `cargo x guardrails lint` | **0 diagnostics; 1546 source modules inventoried** |
| `cargo x guardrails api --all --check` | PASS for all 42 API contracts |
| `cargo x guardrails check-matrix` — first run | **FAIL (environment):** `No space left on device (os error 28)` creating `src/wasm_utils_rs/target/check/wasm32-unknown-unknown/wasm-release`; `/home/dman-os/build` had 0 available |
| Controller `/opt/mbx/current/bin/mbx gc` after dry-run | Cleanup succeeded: two managed target directories removed, 23.6 GiB released, 25 GiB available; no source/user files deleted |
| `cargo x guardrails check-matrix` — rerun at the same clean exact SHA after cleanup | **FAIL (environment):** `Not a directory (os error 20)` creating the root `target`; exit 101. Controller confirmed root/guest managed-target symlinks were dangling after gc removed their destinations; no code finding |
| `cargo x guardrails check-matrix --package <crate> --target <triple>` over `wflow_wdk`, `wflow_core`, `wflow_driver`, `wflow_sqlite`, `wflow_web`, `sqlite_rs`, `test_wflows`, `wflow` × the three targets | **PASS: 24 invocations, all exit 0**, 25 clippy commands. The zero-command cells are crates that declare no contract for that target, which a `--package` filter treats as a legitimate pass |
| `cargo x guardrails check-matrix --target native` | **PASS: exit 0, 149/149 commands** |
| `cargo x guardrails check-matrix --target wasm32-unknown-unknown` | **PASS: exit 0, 98/98 commands** |
| `cargo x guardrails check-matrix --target wasm32-wasip3` | **PASS: exit 0, 56/56 commands** |
| `pnpm install --frozen-lockfile --filter @townframe/wflow_web` | PASS; lockfile up to date, 93 packages linked |
| `pnpm --dir src/wflow_web e2e` before mutation | **1/1 passed**: `OPFS reloads do not replay durable effects`, 6.3 s test |
| `deno fmt --check x/wflow-web.ts src/wflow_web` | PASS; checked 5 files |
| `biome check src/wflow_web` | PASS; checked 4 files, no fixes |
| `pnpm exec tsc --project src/wflow_web/tsconfig.json --noEmit` | PASS; no diagnostics |

The 12 `wflow` tests include `test::host_parity::test_native_vs_wasm_parity`,
`test::recover_from_log::recovers_partition_from_log_only_without_duplicate_transitions`,
`test::fails_until_told::test_fails_until_told_survives_restart`,
`test::recv_message_then_effect::test_recv_message_then_effect_succeeds`,
`test::recv_message_then_effect::test_promise_then_effect_succeeds`, both buffered and parked receive
tests, both sleep tests, cancellation, `fails_once`, and the 24-step effect chain. `wflow_sqlite` ran all
three store-law tests, atomic commit, snapshot/trim/reopen, and all three fault/crash recovery tests;
`wash_plugin_wflow` ran the valid protocol roundtrip and malformed-import fault containment tests.

**Browser recovery mutant:** the prescribed handler-entry counter mutation was first caught after signal
settlement (`settlement did not replay the pre-wait effect`, left 1/right 0). That was not accepted as the
named catcher: a parked wait does not respawn its handler until the signal resolves, so the earlier zero-call
assertion had legitimately passed. Without changing the spec or removing any assertion, the uncommitted
mutant gained an early public `signal` call to drive replay before the existing named assertion. The rerun
failed in 4.6 s with:

```text
assertion `left == right` failed: a new process did not rerun the pre-wait effect
  left: 1
 right: 0
```

Playwright reported **0 passed / 1 failed**, identifying
`e2e/recovery.spec.ts:109:1 › OPFS reloads do not replay durable effects`; this was not a timeout. The
mutation was a single early public `signal` call added to `src/wflow_web/worker.rs` on top of the
prescribed handler-entry counter change; no spec assertion was touched.
`git checkout -- src/wflow_web/worker.rs` then removed the entire mutation; `git diff`, cached diff, and
`git status --short` were empty. The unchanged real spec passed **1/1** again (6.4 s test, 10.1 s total).

**Matrix coverage and why it ran split.** The three whole-workspace passes ran in
`/home/dman-os/build/worktrees/wflow-05-generation-11-a-task-4-matrix-fresh-5762efc80` at the same
`5762efc808ddaeafec2c26dbcb1077f67d337859`, split by `--target`. 149 + 98 + 56 = **303 commands**, which is
exactly what an unfiltered `--dry-run` enumerates, so the split covers the whole matrix selection. It had to
be split because one unfiltered run does not fit the machine: `/home/dman-os/build` is a fixed 58.8 GB
loop-backed ext4 volume (`/dev/loop0` over `/var/lib/build.img`), the mbx cache had passed its
`gc.max_total_size = 40GiB` budget, and automatic collection therefore pruned the managed target directories
of checkouts that were still mid-build, leaving `target` symlinks dangling — the cause of both failures
above. During the split runs `gc.auto` was temporarily `false` and `mbx gc` was run between passes (14.4 GiB
released before the second pass); only the dangling symlinks were removed by hand, never cache or source
data. `gc.auto` is `true` again.

PR 5 is **complete**: every Task 4 check passed, and ADR 078 stays **Proposed** for operator review. GitHub
CI has not run yet — all five stack PRs were opened as drafts, so the tip's CI greenness is still unproven.

#### Independent review of PR 5 and the fixes it produced

An independent read-only review of this PR found no blocking issue, two should-fix items, and several nits.
The two should-fix items and one swallow are fixed on the tip:

- `src/wflow_web/worker.rs` `lead()`: a rejected Web Lock request was unobserved. The request promise was
  dropped, `turn.recv()` never resolved, and the page sat at `running` until the five-minute poll timed out.
  The worker now asserts that the navigator really has the Web Locks API (a missing one reads as
  `undefined`, not as an error) and attaches a rejection handler that panics, so the worker panic hook posts
  `failed: …` to the page. `js_sys::Promise::catch` takes the closure itself; the promise it returns is
  dropped on purpose.
- `src/wflow_web/worker.rs` and `e2e/recovery.spec.ts`: the parked-reload step
  `reload: new process durable_effect calls = 0` could not catch the replay mutant, because recovery leaves a
  parked job parked and nothing respawns the handler before the signal arrives. It is now
  `reload: no effect call in the new process while parked`, with a comment saying what it does prove; the
  assertion after settlement remains the catcher.
- `src/wflow_web/host.rs`: a worker `error` event arriving after `ready-to-reload` or `ok` was dropped. Every
  error event now goes through `status()`, which keeps the first failure and otherwise overwrites the verdict.

Re-verified on mothership-alpha in the same lane, with the fixes applied: `deno run --allow-all
x/wflow-web.ts --build` PASS; `pnpm --dir src/wflow_web e2e` **1 passed (10.0 s)**;
`cargo x guardrails check-matrix --package wflow_web --target wasm32-unknown-unknown` **PASS (exit 0)**;
`cargo x guardrails lint` **0 diagnostics**; `deno fmt --check`, `biome check` and `tsc --noEmit` PASS.

Two checks could not be rerun there, both for environment reasons and neither caused by the diff:

- The standalone `cargo clippy --config 'resolver.feature-unification="selected"' --locked -p wflow_web
  --target wasm32-unknown-unknown --profile wasm-release -- -D warnings` fails in that lane because clang
  cannot overwrite `sqlite-wasm-rs` build-script objects that mbx restored read-only and hardlinked into its
  store (`Operation not permitted`), reproduced after `cargo clean -p sqlite-wasm-rs`. The matrix cell runs
  the same clippy over the same crate, target and profile with `--no-default-features` and passed.
- Native clippy of `wflow_web` was not rerun: `host.rs` and `worker.rs` are `#[cfg(target_arch = "wasm32")]`,
  so the native build does not compile them.

Left for the operator, not fixed here: no CI job runs the `wflow_web` Playwright spec; the OPFS pool capacity
of 32 covers exactly the three scenario incarnations; and `host_parity.rs` compares the signal outcome as a
JSON string where the browser spec compares parsed JSON.

#### CI finding: the shared fault double's write rule

The tip's first CI run failed `tests (automata and hive)`: 1803 tests, 1801 passed, 2 failed after all four
tries — `big_hive group_parts::tests::a_crash_at_every_write_of_the_worker_recovers_to_the_naive_recompute`
(`called Result::unwrap() on an Err value: injected fault at write 0`, `src/big_hive/group_parts/tests.rs:121`)
and `big_hive keyhive_driver::tests::locked::a_store_failure_in_the_locked_path_traps_the_driver_and_leaves_nothing`
(`assertion failed: cause.is_some_and(|cause| cause.to_string().contains("injected fault"))`,
`src/big_hive/keyhive_driver/tests/locked.rs:239`).

Cause: PR 4 changed `src/sqlite_rs/faulty.rs` to classify a statement as a write by its first keyword *after*
leading comments, so that `wflow_sqlite`'s own queries — which open with the `-- name: …` header `cargo x sql`
writes — could be faulted at all. That is a shared behaviour change: `big_hive` issues the same header-carrying
SQL, its statement counts shifted, and two of its fault calibrations broke. Reproduced on mothership-alpha: both
tests pass at the stack's base `81b50cd8b` and fail at the tip.

Fix: `FaultyDb::new` keeps the plain first-keyword rule, and the new `FaultyDb::over_commented_sql` reads past
leading comments; `wflow_sqlite`'s fault tests use it. Verified at the fixed tip on mothership-alpha:
`cargo nextest run -p sqlite_rs -p wflow_sqlite` **113/113**; both `big_hive` tests pass; native clippy with
`-D warnings`; `cargo x guardrails api --all --check` and `cargo x guardrails lint` clean; matrix cells for
`sqlite_rs` (native, `wasm32-wasip3`, `wasm32-unknown-unknown`) and `wflow_sqlite` (native,
`wasm32-unknown-unknown`) all exit 0.

Left for the `big_hive` owner: under the plain rule a statement that opens with a comment is never counted as a
write, so a store whose queries come from `cargo x sql` files is invisible to a statement-level arm unless it
asks for the commented rule.
