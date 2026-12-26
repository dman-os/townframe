---
status: accepted
date: 2026-11-28
alias: ADR 062
related: [big-automata-membership-is-not-authorship, browser-runtime, big-hive-architecture-from-runtime2]
---

# big_automata machines and drivers: one peer, one connection, one backend, one loop

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-24 and 2026-11-26.

**Evidence:** [`docs/scratch/adr-evidence/062.md`](../scratch/adr-evidence/062.md).

**Related:** [ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (the protocol these machines run),
[ADR 039](2026-11-19-browser-runtime.md) (the runtime rules the drivers follow),
[ADR 064](2026-11-28-big-hive-architecture-from-runtime2.md) (big_hive adopts this shape).

## Context

`big_sync_core`'s `BigSyncMachine` was one 5,866-line struct holding **N per-peer machines**. The
only state shared across peers was a stat machine's aggregates (`PartFullySynced`, `PartStale`,
`PeerFullySynced`, which nothing consumed: `daybook_core` ignored all three) plus a task table with no
global concurrency cap. In exchange it carried 14 "fishy" asserts against late events from peers that
had since been removed, a stat machine that mirrored other machines' state through 26 `mark_*` call
sites, handlers that juggled three structures mid-borrow, sub-machines that talked through command
buffers drained in four impl sections, a blocking cursor-persistence command, and `Instant`,
`eyre::Report` and `Uuid` inside machine events. Its tests could not choose crash points or reorder
outcomes.

The rewrite had to stay sans-IO (machines as data in, commands out) so it could be driven by a
simulation as well as a real transport, run in a browser, and be understood file by file.

## Decision

### 1. One machine per peer connection; whole-fleet questions live above it

- `PeerSync` is **one instance per peer connection**, owning its sub-machines (part lifecycle, replay
  client, lanes, cursor machine, one bucket machine per walking part, object jobs) and routing between
  them. Late events are rejected by **task identity** (the scheduler returns `None` for a stale report),
  not by asserts.
- "Waiting for full sync across peers" is the conjunction of per-(peer, part) facts, so it is built by a
  layer above (the driver or the embedder), not inside the machine.
- **This, over** a multi-peer machine: nothing used the cross-peer state, and it was the source of the
  fishy asserts. Deduplicating one object's fetch across peers is deferred.

### 2. The sub-machine rule

- A sub-machine owns its state **outright** and talks only through typed inputs and outputs. No
  sub-machine calls another or holds a copy of another's state; the parent routes. Commands are typed;
  the clock is passed in; no `Instant`, `eyre::Report` or `Uuid` crosses a machine boundary.
- **This, over** shared mutable context: the old machine's stat mirroring and mid-borrow juggling are
  the failure this rule exists to prevent.

### 3. Sync stats are derived, not told

- `synced(part)` is a pure function of queries the owning sub-machines answer (lifecycle phase, the replay
  verdict for the current cursor, outstanding object jobs, the bucket walk). A stats machine keeps only the
  last emitted value per part and, after each step, recomputes the parts the step touched and emits edges.
  A missed "touched" mark can only delay an edge, never corrupt state; test builds recompute every part and
  assert agreement. Waiters register as "query now, then subscribe", which removes the stranded-waiter
  class of bug.
- **This, over** stats told by sub-machines: the 26 `mark_*` call sites were the mirror.

### 4. Routes arrive incrementally; one machine owns every backend want

- The machine takes only `UpdatePeer { added/removed parts, added/removed objects }`; a fresh per-peer
  machine starts empty, so the first update is all additions. There is no full-set form and so no diff in
  the parent (`ReplayClient::set_wanted(&set)` becomes per-route add/drop). If an embedder diffs, that stays
  above the machine.
- `ObjectJobs` owns **every** per-object backend call and settles it, bucket-origin wants included (a
  bucket machine no longer tracks jobs). **This, over** a bucket machine that tracked syncs only: a
  removal went out untracked, the walk could upgrade, the parent persisted the cursor, and a crash lost
  the removal for good (the next session resumes by cursor and never re-diffs). A part upgrades from
  walking to cursor mode when the walk is done **and** it has no outstanding object jobs.

### 5. One driver per (peer connection, backend)

- A peer with two backends has two drivers and two replay sessions. The old worker routed parts to several
  backends, but every embedder ran one worker per backend anyway, and the only reason to merge them was the
  multi-peer stat machine, which no longer exists. `PeerDriver` is that driver.
- **This, over** one driver multiplexing backends: it would reintroduce the cross-backend state decision 1
  removed.

### 6. A driver adds nothing the machine did not ask for

- **One loop owns the machine.** Every input reaches it from one future, one input at a time; the machine
  is never borrowed across an await. In-flight calls are futures polled *inside* that loop, in sets whose
  types are inferred, never boxed `dyn Future` and never spawned tasks.
- **Every command executes once and every call's outcome is reported once** (an answer, `Lost` for a
  transport failure, `Cancelled`). A `Cancel` drops the call's future and the outcome is still reported, so the
  machine frees its slot.
- **The driver adds no concurrency and no queues**: everything in flight is something the machine issued, so
  the machine's bounds (window, fetch cap, one round per lane) are the driver's.
- **While waiting on a cursor write the loop keeps polling its calls**, because a call may hold what the write
  needs: a backend sharing a SQLite file with the cursor table holds the file's writer lease between
  statements, and only the loop polls calls. (Not obvious, and a deadlock found the hard way.)
  **Revised 2026-11-28: was a rule about cursor writes only, now a law of every driver (law 9 of the
  skeleton): a loop never awaits anything that can wait on one of its own calls without polling its
  pool meanwhile (`Pool::drive`).** The same deadlock came back in the Hub (the relay-only e2e hang
  under load), the peer driver's route updates (an inline cursor read) and the keyhive driver's
  evictions. Tests missed it because no fixture's connections were held across polls; `OneTurn` is
  the fixture now (`36d9f36d`, `549fb767`, `43ad6f61`, `b378910c`).
- **Losing the connection disconnects the machine** rather than repairing it: every call is cancelled and
  nothing is reported; a new connection is a fresh machine with a fresh session id, given the current routes
  as additions with their persisted cursors. Errors are `Lost` (transport) or `Failed` (backend) and retry
  inside the machine; anything else is a bug and panics.

### 7. Drivers are runtime-agnostic, and `Send` is the default: the rule, exactly

- `PeerDriver::start` spawns nothing and returns a handle plus the loop future; the embedder spawns it (`tokio::spawn` natively, `spawn_local` in the browser). It sleeps through `n0_future`. No tokio type appears in
  its API.
- **The rule for `Send`:**
  1. **There is no `future_form`.** Shared code is plain Rust, and types are `Send` automatically (a type with no `Rc` is `Send`); we write no `Send` bound on types or type parameters.
  2. **`Send`-ness is checked at the concrete spawn sites, through auto-trait leakage.** A future returned from a trait method on a *concrete* impl leaks its auto traits, so a driver generic over `B: SyncBackend` produces a loop future whose `Send`-ness is decided when it is monomorphized, and the concrete call site's `tokio::spawn` checks it (`service_client_core_rs`'s `UnaryTransport` works the same way).
  3. **Trait futures carry `+ Send` only where generic code must prove `Send` itself**: where a generic function spawns the future or stores it as `Send` (`-> impl Future<Output = T> + Send`, as in `okv.rs:115-157` and `part_store.rs:515-580` at `7dcce3ed`). The driver traits do not need it, because nothing generic spawns their futures.
- In the browser, shared code stays `Send` (ADR 039 section 1); `n0_future` spawns on tokio natively and locally in the browser, and browser-only values are made `Send` with a panic on cross-thread access, which cannot happen on a single-threaded target.
- What we rule out is `future_form` (the `Sendable`/`Local` split), not `Send`. The lead recommended dropping it for plain code; ADR 039 and the operator had already decided it ("We don't use future form. We are gonna be using send. That was a decision").
- **This, over** `future_form` throughout: it forces every trait to carry a form parameter and every call site to name it. `future_form` stays only where we implement keyhive and subduction trait impls.
- **One wording fix, not a bug:** the `driver.rs` docs said a browser backend "is not `Send`"; under `n0_future` that is just a local spawn. Done 2026-11-28 (`da6ef41f`): `src/big_automata/driver.rs` ("Runtimes", lines 62-77 at `7dcce3ed`) now states the rule above.

### 8. The machine convention is the convention for every machine

- A machine has one method per input kind, `flush(now, &mut Vec<Command>)`, `next_due()`, and a `CallId` on
  every outward call. A scheduler (`KeyedScheduler`) is something a machine **embeds**: the outbox holds one and
  turns its spawn queue into `Command::Fetch` and its stop queue into `Command::Cancel`. There is no generic
  task layer; each machine has its own `Command` enum.
- The same loop skeleton (mailbox, in-flight call set, timer, flush) lives in `kit` once (`kit/calls.rs`, `ee14b40d`; revised 2026-11-28: was "moves there once three drivers repeat it", it moved when the peer and outbox drivers were ported),
  rather than being copied. big_hive adopts this convention (ADR 064).

## Consequences

- The machine is deterministically testable: laws, a naive oracle, a whole-machine simulation with crashes,
  reordering and clock jumps, and planted-bug checks (ADR 069). The driver adds only the real transport and
  clock and has its own small law tests.
- One connection per peer, one driver per backend, means a peer with several backends holds several
  sessions; the peer caps the sessions a client may hold, so a new connection closes the replaced session
  best-effort and the peer's TTL sweeps the rest.
  Revised 2026-11-28: the serving side's `Sessions` is keyed by (peer, principal), because one peer may
  connect as several of our principals at once; a disconnect of one leaves the peer's others, and each
  connection has a default session (`0b7410e5`, P9 of the known-problems ledger).
- There is no global concurrency cap across connections. Each machine bounds itself; a cap across many peers
  is the embedder's.
- A cursor write lag is safe (it only replays from an older cursor) but means a crash replays work.

## Deferred

- ~~Extracting the common driver loop into `kit` (after the third repetition).~~ Done before this ADR was written (`ee14b40d`; the skeleton is `src/big_automata/kit/calls.rs`, shared by the peer, outbox, Hub and keyhive drivers). Revised 2026-11-28.
- Dedup of one object's fetch across peers.
- A browser client for the sync calls built on `service_client_iroh_rs` (ADR 068) rather than the native
  transport.

## Review notes

These are critique, not decisions.

- **The cap-across-peers gap.** The old table had "no global concurrency cap" and the rewrite did not add one
  (each machine bounds itself). With many peers a node can run `peers x fetch cap` fetches. Nothing above
  big_automata enforces a global limit today.
- **Derived stats recompute only "touched" parts.** The safety argument is that a missed mark delays an edge.
  Test builds recompute everything and assert; production does not, so a mistaken "touched" set shows only as
  latency. A debug counter for "edge emitted late" would make that visible.
- **Fresh machine on reconnect** means all in-flight fetches restart. Fine given idempotent backends, but a long
  fetch of a large object is repeated from scratch after every connection flap.
