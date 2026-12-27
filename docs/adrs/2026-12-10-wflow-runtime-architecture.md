---
status: proposed
date: 2026-12-10
alias: ADR 078
related: [browser-guest-engine, cartridges-nodules-and-operation-contracts, browser-runtime, big-automata-machines-and-drivers, verification-strategy-for-big-automata-and-big-hive]
---

# wflow uses one portable durable-execution runtime across native, Wasm, and browser hosts

**Status:** Proposed for operator review.

**Evidence:** [`docs/scratch/wflow-automata-plan.md`](../scratch/wflow-automata-plan.md) §§8–12 records the implementation and verification ledger, including host parity, deterministic simulation, SQLite fault injection, and browser OPFS recovery.

**Related:** [ADR 018](2026-10-23-browser-guest-engine.md) (the separate browser component engine), [ADR 027](2026-11-05-cartridges-nodules-and-operation-contracts.md) (the deferred wflow service behind dispatch), [ADR 039](2026-11-19-browser-runtime.md) (dedicated-worker hosting and OPFS), [ADR 062](2026-11-28-big-automata-machines-and-drivers.md) (sans-IO machines and one driver loop), and [ADR 069](2026-11-28-verification-strategy-for-big-automata-and-big-hive.md) (the verification layers).

## Context

Durable workflows have two kinds of state with different ownership. The partition owns admitted jobs, recorded step outcomes, waits, retries, leases, and receipts. An execution host owns one attempt's handler future and replay cursor. Both must survive process loss without repeating a recorded effect, while a caller must not observe an outcome before it is durable.

The previous design interleaved these concerns with Tokio, storage prefixes, snapshot writes, scheduling, and host protocol handling. That made crash points difficult to choose in tests and tied the engine to native execution. Browser OPFS adds further constraints: synchronous access handles are available in a dedicated worker, JavaScript owns the event loop, and browser values may be `!Send`. Native Wasm components additionally need the same replay behavior as in-process Rust handlers without moving the journal into guest linear memory.

The implementation now spans `src/wflow_wdk`, `src/wflow_core`, `src/wflow_driver`, `src/wflow_sqlite`, `src/wash_plugin_wflow`, `src/wflow`, and the test-only `src/wflow_web`. The architectural question is which boundaries remain common across those targets and which runtime-specific work stays at the edges.

## Considered options

### 1. Chosen: share the portable driver and `NativeHost` in a dedicated browser worker

The browser runs the same machines, driver, store traits, SQLite implementation, and replay-aware `NativeHost` as native code. Rust/WDK handlers compile directly to `wasm32-unknown-unknown`; `WebDb` supplies OPFS storage and a local executor polls the driver. This exercises the production durability and replay boundaries without introducing a browser-specific workflow engine. It requires a dedicated worker and does not prove nested browser component execution.

### 2. Rejected: page-only or in-memory browser smoke

A page-only test cannot use the OPFS synchronous access handles required by this storage backend. An in-memory database can exercise control flow but cannot prove close/reopen/reload durability. Either smoke would therefore miss the browser behavior this layer exists to verify.

### 3. Rejected: nested Wasm component execution in PR 5

Running a `wasm32-wasip3` workflow component inside the browser would add a second component engine to a storage and host-parity test. Wasmtime is native, and browser components are ADR 018's `wcmp` concern. Combining those changes would make a failure ambiguous between OPFS, replay, and component-host adaptation without proving more about the portable driver.

## Decision

### 1. The log, snapshots, and materialized state are separate stores

`LogStore`, `SnapStore`, and `MaterializedStore` remain independent traits in `src/wflow_core/store.rs`.

- `LogStore` is the append-only ground truth. Opening a partition advances its authority epoch; appends are sequence-checked and epoch-fenced; reads and trims are paged.
- `SnapStore` owns snapshot blobs and a monotonically committed pointer. Uploading a blob does not make it visible.
- `MaterializedStore` is a rebuildable indexed read model for jobs, receipts, deadlines, live pins, and revisioned observation. It is never a second authority.
- Boot rebuilds both the partition machine and materialized state from the latest committed snapshot plus the log suffix (`rebuild_from_stores`). A same-database SQLite transaction may compose append and materialization, as `SqliteWflowStore::commit_transition_atomic` in `src/wflow_sqlite/lib.rs` offers; the driver itself appends and then applies in two steps (`Driver::commit`), so nothing in the portable path depends on that atomicity. Neither may merge the traits or make the materialized tables authoritative.

`src/wflow_sqlite` implements the same contracts generically over `sqlite_rs::SqliteDb`; native `Database`, browser `WebDb`, and fault-injecting backends do not get different workflow semantics.

### 2. Workflow decisions live in sans-IO machines and one portable driver

`PartitionMachine`, `SchedulerMachine`, `ActivationMachine`, `CompactorMachine`, and `ReplayMachine` in `src/wflow_core` accept typed inputs and emit typed decisions or actions. They perform no storage, network, task spawning, or wall-clock reads. Durable wall time and process-local monotonic time are inputs.

`src/wflow_driver/driver.rs` is the single owner of the partition-side machines. It spawns nothing, polls host and compaction calls in `big_automata::kit::calls::Pool`, and uses `Pool::drive` around inline store awaits so those calls continue making progress. The embedder chooses the executor. Portable store and host traits carry no `+ Send` bound; concrete native spawn sites check `Send` through auto-trait leakage, while browser code may remain local.

### 3. Every visible effect follows the durability pipeline

For every committed partition transition, `src/wflow_driver/driver.rs` performs this order:

1. serialize and append at the next LSN under the current authority epoch;
2. apply the transition to `PartitionMachine` and notify the compactor of the durable append;
3. apply the same LSN and transition to `MaterializedStore`;
4. only then issue scheduler/activation effects, resume a session, or answer a caller.

A fenced or ambiguous log append stops the driver with the corresponding typed exit; the driver must not continue writing from uncertain ground truth. A crash between append and materialization is repaired by log replay on boot. No acknowledgement, watch revision, receipt, or session settlement may bypass this order.

### 4. The execution host owns replay; the partition owns new outcomes

`Start` carries one attempt's completed-step journal. `ReplayMachine` in `src/wflow_core/replay.rs` answers matching recorded steps from that journal, advances the cursor, and rejects divergence, truncation, or abandonment. A replayed `run` returns its recorded value without executing its closure or round-tripping to the partition. Only a fresh step is proposed to the partition, and only the partition records its outcome.

`src/wflow_core/session.rs` and `src/wash_plugin_wflow` implement this ownership for Rust and Wasm component handlers respectively. `src/wflow_driver/host.rs` is their common seam. Lease and authority-epoch fencing reject stale attempts; a fence is not retroactive protection for external I/O that a fresh closure already performed, so speculative execution is not permitted.

### 5. Target boundaries select hosts and storage, not workflow semantics

- `wflow_wdk` supports native handlers, `wasm32-wasip3` component guests through its `wit` feature, and direct `wasm32-unknown-unknown` handlers.
- `wflow_core`, `wflow_driver`, and `wflow_sqlite` support native and `wasm32-unknown-unknown`; their declared target contracts are checked rather than hidden behind target-specific workflow behavior.
- Native `src/wflow` composes the driver with `NativeHost` or the Wasmtime-backed `WflowPlugin` and native SQLite.
- `src/wflow_web` is a test-only browser shell. Its dedicated worker takes the lifetime `wflow-web` Web Lock before opening OPFS, runs `NativeHost` and the portable driver with `spawn_local`, and uses `web_time` plus `Date.now` for the two clocks. Page reloads create new process-local host state over the same OPFS database.

The browser shell must not instantiate a nested workflow component or add a second replay engine. Browser component execution remains a separate host adapter decision under ADR 018.

### 6. Compaction is ordered, bounded, and subordinate to durability

`src/wflow_core/compactor.rs` maintains `trimmed_lsn <= archived_lsn <= frontier_lsn`. It must upload a snapshot, commit its pointer, and only then treat that cut as archived. Snapshot garbage collection follows pointer commitment and preserves the active snapshot. Log trimming proceeds only through the committed archived cut, in bounded pages.

Only one snapshot and one trim are in flight. Failures back off without spinning, appends during an upload leave the suffix dirty, and clean shutdown requests a final snapshot. No implementation may trim an un-snapshotted entry or treat blob upload alone as a recovery point.

## Consequences

- Native, Wasm-component, and browser hosts share replay and durability rules. A host change does not require a new partition engine.
- Storage backends can scale or change independently. SQLite is an implementation of the contracts, including OPFS, rather than the definition of workflow state.
- Crash recovery can be tested at append, materialization, session, snapshot, and reload boundaries. Machine laws, model conformance, deterministic simulation, real SQLite faults, native/Wasm parity, and Chromium OPFS recovery check different failure classes.
- The driver and traits deliberately avoid spawning and unnecessary `Send` constraints. Embedders own executor choice and must supply both clocks.
- Recovery replays handler code from the start, so replay checking remains on the hot path. Recorded effects are cheap in partition traffic but not free in handler execution.
- Separate stores require an explicit rebuild path and careful ordering. A materialized-store failure is not hidden by a successful log append.
- The current browser proof is deliberately narrow: direct Rust/WDK handlers, OPFS, close/reopen/reload, and one durable signal/effect scenario. It is not evidence of a production browser service or nested component host.

## Deferred

- A standalone JavaScript/Node/browser library may wrap the portable driver and implement `Host` for JavaScript handlers. Its public packaging, capability boundary, and executor integration are not decided here.
- Executing wflow components inside a browser requires the ADR 018 `wcmp` host stack and a WIT adapter equivalent to `wash_plugin_wflow`. That work must prove replay parity and browser failure isolation separately; PR 5 does not implement it.
- The ADR 027 wflow service behind dispatch, including revisioned long-poll observation and nodule integration, remains separate wiring above `PartitionHandle` and `MaterializedStore`.
