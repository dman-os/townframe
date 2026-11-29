# ADR 071: The walker kit: per-key considered cursors over stamped sources, chunked and crash-safe

**Status:** Proposed. For operator review: the decisions that need an answer are collected in "Decisions for the operator". It **amends** [ADR 008](008-delta-walker.md): decisions 3, 4 and 7 (the `DeltaWalker`, delivery and progress state) are superseded, the rest of 008 is left to ADRs 061 to 065, which already replaced it.

**Related:** [ADR 061](061-big-automata-one-stamped-log.md) (the stamped log is the cursor),
[ADR 062](062-big-automata-machines-and-drivers.md) (sans-IO machines and drivers, law 9),
[ADR 063](063-the-frontier-part-store.md) (the frontier scope; decision 5 deferred a "small `Follower`"),
[ADR 060](060-big-automata-membership-is-not-authorship.md) (pending membership, replay and buckets),
[ADR 069](069-verification-strategy-for-big-automata-and-big-hive.md) (laws, oracle, simulation),
[ADR 013](013-keyhive-access-delta-stream.md) (the access stream that group parts replace on this path).
The group-part design this serves is `docs/scratch/big-hive-group-parts-design.md` on branch `stack/automata-105-group-parts-design` (`e42099eb`); this ADR **replaces its sections 2 and 3** (the inline small delta, the threshold `T`, `Rescanning`) with one worker.

## Context

big_hive keeps, for every declared group part, the **membership rows** (which documents the part lists) and the **access rows**
(which peers may pull it). One delegation can change tens of thousands of them, so they cannot be written in the Keyline
transaction. They are kept by a worker that is crash-safe, bounded in memory and in write-transaction size, and resumable.
The operator's direction (2026-11-29), binding:

1. The worker's cursor over Keyline is an **integer sequence on the certificates**, delegations and revocations, assigned at insert. No separate log table unless the column is shown insufficient.
2. Documents we hold arrive through a **local arrivals source** (old `big_repo`'s `/seds`), joined in the transaction that writes the tree.
3. The worker keeps part rows for **two payload families**: the sedimentree heads objects (what peers replay) and the automerge heads objects (the local frontier scope, `executor::frontier_part`, ADR 063). They are written in separate transactions.
4. Each declared part keeps **`considered_through`** per source. Incremental work is "certificates past the cursor"; backfill is the same thing from 0; readiness is caught up on both sources.
5. **Memory:** bounded pages, bounded write transactions, a cursor commit per chunk, nothing held across chunks.

ADR 063 decision 5 already refused to port the old walker family ("about 45 public symbols serving four calls") and proposed a
small `Follower`. This ADR is the criticism pass that decision said it lacked, and the kit that follows from it.

## The old delta walkers: what was wrong

Read: `big_sync_core/{concurrent_delta_walker,serial_delta_walker,delta_walker_state,delta_walker_sparse_state,watermark,scheduler,tokio_keyed_scheduler}.rs`, and the four users
`big_repo/runtime2/{group_part_worker,keyhive_access_stream}.rs`, `big_blobs/permissions.rs`, `big_cabinet/index/datum_set.rs`.

1. **Not sans-IO, whatever ADR 008 decision 3 says.** `ConcurrentDeltaWalker::next` and `ack` are `async fn`s that read the source and commit the state row. Every user calls them inside a `tokio::select!` arm, so a read can be cancelled mid-commit. The walker's workaround is `durable_pending`, "a watermark the book has already drained to but whose durable write did not commit", re-committed by the next entry point; its test needs a gated state double to reach the window. The walker owns no task, but it owns I/O, so its transitions cannot be driven by a simulation with crash points.
2. **The cursor is per consumer, not per key.** `DeltaWalkerProgress` is one `upstream_revision`. ADR 008 decision 6 promised "adding a target starts at cursor zero" and decision 7 listed `per_target_source_cursors`; the code has neither. A new key therefore cannot replay on its own, so every user wrote a second path: the group-part worker's `progress == 0` branch reads every document id into memory and reconciles them with `drive_buffered`; datum-set has `backfill_reference_tags`; blob permissions re-seeds everything (`seed_known`, `queue.rearm`) when `archived_through` outruns its cursor. Backfill and incremental processing are different code, so they disagree.
3. **One source only.** The walker's own doc says an application with several sources "owns several walkers and feeds their deltas into one task scheduler". Merging, and asking "is this key caught up on all of them", is each user's job.
4. **The work unit is the source item, not a bounded chunk.** The group-part worker turns one admission row into `affected_event`, which returns `document_ids_containing_group` as a `Vec` of every document the group governs, and a `HashSet` of them in `Task::ReconcileDocument`. Memory per event is unbounded in the fan-out, and nothing can be resumed inside an event. A decode that cannot resolve its proof chain is *parked with its source unsettled*, so the contiguous cursor stops behind it (head-of-line blocking by design).
5. **Every user hand-rolls the loop.** Datum-set's `drive` keeps `pending`, `running`, `ready_work`, `parked` and `early_wakes` sets and a `select!` over shutdown, completions, reads and a materialization-notification listener, to get one ordering rule (ack only after the effect is durable). Blob permissions' loop is serial, with several queries per delta and `rearm` calls. The group-part worker has its own `pending_sources`/`pending_documents`/`pending_group_parts`/`parked_decodes`/`Outbox`. "Notification wakes" race with the stream (the ledger records this class of bug); a worker that follows only a stamped stream has nothing to race.
6. **The state row and the retention floor were a second source of truth.** `docs/scratch/single-writer-watermark-audit.md`: "reconciled through N" was stored three times by two transactions, and an abort between the commits wedged a restart test for 111 s. Consumers must keep their progress row in the log's database because the log's prune floor is derived from them, and a cursor behind `archived_through` is unrecoverable (blob permissions repairs it with a full re-seed).
7. **`persist_ready` is a conflict-retry loop on a row that has one writer** (`StaleProgress`, re-read, retry), and an empty page can cost a cursor commit. Sparse state is untyped `Vec<u8>` keys and values.
8. **Portability and surface.** `TokioKeyedScheduler` spawns tokio tasks and `WatermarkMachine<(), K, (), (), u64>` carries four type parameters most callers fill with `()`; the group-part worker's loop is `tokio::select!` over `Arc<dyn Timer>`. None of it builds for `wasm32-unknown-unknown`. ADR 063 counted about 45 public symbols for four calls.
9. **A good idea, in the wrong place.** `SerialDeltaWalker::begin_settlement` puts the projection write and the cursor advance in one transaction. That is the right contract (ADR 008 decision 4, exactly-once when the state shares a transaction). It was an optional adapter; it should be the only mode.

## What big_automata already improved, and what the kit adopts

| big_automata improvement | In the kit |
|---|---|
| **Sans-IO machine, drivers do I/O** (ADR 062 decisions 2, 6, 8). The machine takes inputs and returns `Command`s with a `CallId`; every call reports once; a stale report is rejected by task identity. | The kit is a machine, `Walk`. It never reads a source or writes a row. A chunk is a `Command`; the backend runs it. This removes critique 1 outright: there is no cancellable commit inside the machine, and a simulation can crash between any two inputs. |
| **One stamped log is the cursor** (ADR 061). A source assigns monotone positions; consumers resume from them; replay and live are one path. | Sources are stamped sequences: Keyline's new `seq`, and the part store's rev. A key's cursor is a position in each. Backfill is the cursor at 0 (critique 2). The kit's `Pos` is a `u64`, like `Rev`. |
| **One loop owns the machine; calls are polled in a `Pool`, never spawned** (`kit/calls.rs`), with **law 9**: never await inline something that can wait on one of your own calls without `Pool::drive`. | The walker driver is `kit::calls` and nothing more. The one inline read it needs (a source's head) goes through `Pool::drive`; the chunk's own cursor write is *inside* the chunk's transaction, so there is no separate cursor write to await. |
| **`KeyedScheduler`**: one task per key, stopped-before-replaced, retry with exponential backoff on a driver clock. | Embedded for "one chunk in flight per key", retry and cancel. Not used: replace-merge and parking (a chunk is never superseded and a key never waits for a wake). |
| **`WatermarkMachine`**: a stream cursor that advances only past settled jobs. | **Not adopted for this worker, on purpose.** It exists for out-of-order completion within one stream. Chunks of one (key, source) are strictly sequential, so there is no gap to hold a prefix for. It stays what the Hub uses it for (per-item consumers). |
| **ADR 060 replay**: cursor first, a bucket walk only when diverged; a store's *generation* names its log. | Cursor-first is the kit's only mode. No bucket walk: the sets are local. No generation: a cursor and the source it indexes live in **one database**, so they restore together (an invariant, stated below). |
| **ADR 069**: laws, a naive oracle, a simulation with crash points, planted bugs. | The kit ships all four (see "Laws and tests"). |

What the kit does *not* take: a per-item, key-superseding consumer (datum-set, blob permissions). That is a different shape and is already covered by `RevStream` + `WatermarkMachine` + `KeyedScheduler`, composed the way the Hub does; ADR 063 decision 5's "port when a consumer needs it" stands. The kit is the **missing second shape**: per-key cursors over a source, in chunks. Datum-set's `backfill_reference_tags` is its second user.

## Decision

### 1. This amends ADR 008; it does not supersede it

Superseded: decision 3 (`DeltaWalker` = revisioned store + consumer state + walk policy), decision 4 (at-least-once, with the optional shared transaction) and decision 7 (`ConsumerProgress`, `WatermarkBook`, `DeltaWalkerStateRepo`) and migration step 6. Replaced by: cursors live **with the effect rows, in the effect's transaction** (exactly-once is the only mode), and the machine in decision 4 below.

Not superseded: 008 is mostly about revisioned stores and projection layers, which ADRs 061 and 063 to 065 had already reshaped into the part store log and `RevStream`. Marking all of 008 superseded would be false about decisions 1, 2, 5, 6, 8 to 11 that nothing replaced. The old walker files stay until the last user is ported (the group-part worker first), then are deleted with their state tables.

### 2. Keyline's certificates get a sequence, assigned at insert

A `seq INTEGER NOT NULL` on `keyline_certificates` (a new migration 003), unique-indexed, and `next_seq` and `last_revocation` columns on `keyline_meta`. One column is sufficient; no log table.

- **Per certificate, not per transaction.** `keyline_meta.version` moves once per transaction, however many certificates it adds. Using it as the cursor would make a page unable to split a transaction, and one founding batch can add every certificate of an organisation. A per-certificate `seq` lets a page be exactly `limit` rows.
- **Assigned inside the insert.** `insert_in` (`keyline_sqlite/write.rs`) already writes the batch as multi-row `INSERT ... ON CONFLICT DO NOTHING`. It reads `next_seq` once, binds `base + ordinal` as one more column of each row, and sets `next_seq = base + batch.len()` after. A duplicate row keeps its original `seq` and wastes its ordinal. **A cursor compares, it never counts**: gaps are legal.
- **Visible seqs are a prefix.** SQLite has one writer, so commit order is `seq` order and a reader sees every `seq` up to some value and none above it. This is what makes `seq > cursor` a correct resume, and it is a law of the column (below). A backend with concurrent writers would need a visibility bound; this one does not.
- **Revocations are in the same sequence**, and `keyline_meta.last_revocation` (the highest revocation `seq`) is maintained in the same insert. It is the cheap input of the serving gate (decision 7).
- **A page** is `WHERE seq > :after ORDER BY seq LIMIT :n` over an index on `seq`. A covering index (`seq, kind, subject, audience, revoke`) avoids a primary-key lookup per row; decide by the bench. Migration backfills existing rows in `(kind, digest)` order. That order is not history, which is harmless: nothing holds a cursor yet.
- **No retention.** Certificates are the source of truth and are not pruned, so no reader registry pins anything and nothing is "behind `archived_through`" (critique 6).

### 3. Local arrivals: a stamped local part, with one marker object per tree

The equivalent of `/seds`: **a local part of the part store, in a scope nobody is ever granted** (the `frontier_part` precedent, ADR 063 decision 2), joined in the transaction that writes the tree. The worker tails it with a `RevStream` over that part.

Joining the tree object itself to the part is not enough. The part store re-stamps an object's member rows on **every payload change** (ADR 061), so each write to a hot document would be an arrival event, and the worker would run a chunk, and a write transaction, for every local write. What the worker needs is *first arrival* and *removal*. So the part's member is a **marker object** per tree (`arrival_obj(tree)`, a constant payload), and the part store's own rules do the rest: re-writing a held payload and re-adding a live member stamp nothing, so the marker stamps once, at the transaction that first writes the tree, and again only if the tree is dropped (a tombstone).

- Written at both sites that write a tree's payload: the executor's `write_parts` (a local plan) and `SedimentreeStore::apply_batch` (remote ingest, which commits the tree and its heads payload in one transaction), so no tree exists without its marker.
- The source's head is **the part's own latest member-row rev**, not the store's latest rev (which moves on every write and would make every key lag forever).
- Alternatives rejected: (a) the tree object as the member, above; (b) a `big_hive_arrivals(seq, obj)` table, a second mechanism that the part store's log already is; (c) scanning `payloads` by key order, which has no position that survives a drop.

### 4. The kit: `Walk`, a machine of per-key cursors, in `big_automata::kit::walk`

The kit is one machine, one backend trait and one driver loop over `kit::calls`. It owns **no storage**: the durable cursors are columns of the consumer's own rows, written by the consumer's chunk in the chunk's own transaction.

```rust
/// A position in a source's stamped sequence. 0 is before the first item.
pub type Pos = u64;

/// What a key owes: its durable cursor for each source, read back at boot or given at declaration.
pub struct Progress<S>(pub Vec<(S, Pos)>);

pub struct Config {
    pub max_in_flight: usize,   // chunks at once; default 1, the writer is single
    pub max_keys: usize,        // keys per cohort chunk
    pub limit: NonZeroUsize,    // items a chunk may read
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

pub struct Walk<K: Ord + Clone, S: Ord + Copy> { /* sans-IO */ }

impl<K: Ord + Clone, S: Ord + Copy> Walk<K, S> {
    pub fn new(config: Config) -> Self;

    // inputs, one method per kind
    pub fn track(&mut self, key: K, at: Progress<S>);   // declare (all 0) or resume (durable values)
    pub fn untrack(&mut self, key: &K);                 // cancels its chunk; a late report is stale
    pub fn head(&mut self, source: S, head: Pos);       // monotone; a lower head is a bug
    pub fn done(&mut self, call: CallId, done: Vec<(K, Done)>);
    pub fn failed(&mut self, call: CallId, now: Instant);   // backend error, retried; others panic
    pub fn stopped(&mut self, call: CallId, now: Instant);  // the driver confirms a cancel ended

    // outputs and queries
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<K, S>>);
    pub fn next_due(&self) -> Option<Instant>;
    pub fn considered(&self, key: &K, source: S) -> Option<Pos>;
    pub fn caught_up(&self, key: &K) -> bool;    // for every source, considered >= head
}

pub enum Command<K, S> {
    /// Run one chunk. All `keys` are idle and sit at the same `after` on `source`.
    Chunk { call: CallId, source: S, after: Pos, keys: Vec<K>, limit: NonZeroUsize },
    Cancel { call: CallId },
}

/// What one key's chunk committed.
pub struct Done {
    /// The cursor the chunk committed: every item at or below it is considered for this key.
    /// Inside a fan-out item it is the last item fully considered.
    pub through: Pos,
    /// Items past `through` remain, or the chunk stopped inside one: run another chunk
    /// without waiting for a head to move.
    pub more: bool,
}

/// The one thing a consumer implements. It is a single transaction: read the page after
/// `after` (and the source's head, in the same snapshot), apply the effect for every key,
/// write each key's cursor. Roll back and report `Failed` if any step fails.
pub trait Backend<K, S> {
    fn chunk(&self, source: S, after: Pos, keys: &[K], limit: NonZeroUsize)
        -> impl Future<Output = Result<Vec<(K, Done)>, Failed>>;
    fn head(&self, source: S) -> impl Future<Output = Pos>;
}
```

Behaviour that is a decision, not a detail:

- **A chunk is one transaction containing the page read, the effect and the cursor write.** A crash loses at most that chunk, and a re-run is a repeat, never a gap. The effect must be idempotent anyway (the rows are written by set-based `ON CONFLICT DO NOTHING` and by deletes that are re-derivable), so the same chunk run twice, or after later certificates committed, ends in the same rows. The machine relies on neither: it only advances `considered` on `done`.
- **Cursor to the head, not to the last item.** A chunk that reads fewer than `limit` items returns `through = the head it read in the same snapshot`. An empty or filtered-out page therefore commits once and then the key is caught up; there is no cursor save per empty page, and the machine never issues a chunk for a key already at every head (law 3).
- **Fan-out is `more`.** One certificate may govern 20,000 documents. The chunk's work inside an item is resumable through the consumer's own columns (below); the kit only learns "go again". The machine's cursor never points inside an item.
- **Cohorts.** Keys that are idle at the same `(source, after)` go in one `Chunk`, up to `max_keys`. This is the case that matters at relay scale: with 1,000 declared parts a new certificate would otherwise cost 1,000 write transactions to read one row. A cohort is one transaction, and the page is read once. Keys diverge when their `through` differs (a fan-out `more`, or a part that started later) and are then separate chunks.
- **Which key next: round robin over lagging keys**, one chunk per key per round, sources alternating per key. A 50,000-document backfill therefore advances one chunk per round and never starves the live keys, which are small. No priority classes.
- **Concurrency: `max_in_flight = 1` by default and the machine does not need more.** The old walker ran 64 tasks because its work was asynchronous keyhive calls (decode, closure queries). The new work is entirely inside the single SQLite writer, so a second concurrent chunk only queues behind the first and raises foreground write latency. `KeyedScheduler` is enough: no new scheduler is needed. The cap is a `Config` field so a backend that is not writer-bound (datum-set's backfill, which decodes documents) can raise it.
- **Readiness** is the query `caught_up(key)`: every source's `considered >= head`. The driver republishes after each flush, as ADR 062 decision 3 says (derived, not told).
- **Errors:** `Failed` is a store contention or an external error and retries with backoff; anything else is an invariant break and panics the loop.
- **Pacing** between chunks (a `pause` to let foreground writers in) is *not* in `Config` until the bench shows foreground p99 inflation.

### 5. What the kit must not do

- Own, name or migrate any table. Cursors are the consumer's columns.
- Read a source, know an item, decode anything, or hold a page between chunks.
- Supersede by key, order across sources, or ack individual items. (A per-item consumer uses `WatermarkMachine`.)
- Wake on notifications. A head is a stamped position from the source's own watch.
- Provide priorities, a generic task layer, a "retry forever" mode, or a parking mode.
- Spawn, sleep through `tokio::time`, or read a clock (`kit::calls` conventions).

### 6. How the group-part worker uses it

**Keys and sources.** Key = declared part (the principal's bytes). Sources: `Keyline` (certificates by `seq`) and `Trees` (the local arrivals part by rev). The `declared` table (design note section 1) gains per-source cursor columns, `keyline_through` and `trees_through`, and the fan-out resume columns `(resume_seq, resume_after)`. `PartitionState::{Backfilling, Rescanning, Ready}` becomes `caught_up(part)`: there is no threshold `T` and no `Rescanning`, since every certificate is simply considered in chunks. A part is declared by inserting its row at `(0, 0)`; a restart `track`s every declared row with its stored values; **backfill is the same code as incremental, from 0**.

**What a chunk does** (one write transaction, rows bounded by the page and by one document-key range):

- *Keyline chunk, for a cohort of parts.* Read certificates `(after, after+limit]`. For each part, find the documents each certificate can have changed for it and bring the part's rows into agreement with the keyline reach **as it stands now**: `member(tree, P)` iff held and `reach(P, doc) >= Relay`; `member(frontier, frontier_part(P))` follows (below); `access(P, X)` iff `reach(X, P) >= Relay`. Reading *current* reach, not reach at the certificate, is what makes the chunk idempotent and order-free. A delegation's affected documents come from the documents its subject governs (and the subject itself). A **revocation's must be found from the subject side**, the documents that still hang under the revoked delegation's subject, because the cut path is gone from reach: the affected set cannot be found from `P`'s side. Where the affected documents exceed the chunk's row budget, the chunk writes up to the budget, stores `(resume_seq, resume_after)` in the part's row, returns `more`, and leaves `through` at the previous certificate; the next chunk re-reads that certificate and continues after `resume_after`.
- *Trees chunk.* Read arrivals `(after, after+limit]` in the local arrivals part. For each arrived tree and each part in the cohort, one `(doc, P)` reach probe decides the membership (the reverse-reach query of the design note, now bounded by the page). A tombstone removes the document's rows in every part (idempotent).
- Both chunks end by writing every key's cursors and verifying the key is still declared: **the cursor `UPDATE ... WHERE part = P` affecting no row is a rollback** (a chunk that raced `undeclare` writes nothing).

**Two payload families, and the pre-creation race.** For a held document `D` there are three objects: the tree object `T_D` (sedimentree heads payload, written by the transaction that saves the tree: `SedimentreeStore::apply_batch` for remote content, the executor plan for a local write), the arrival marker `M_D` (written with `T_D`, decision 3) and the frontier `F_D` (the automerge heads). **`F_D`'s payload is written in a different, later transaction** for remote content: the Hub's Document machine hydrates after the tree lands and commits a frontier-only plan (`Command::PublishFrontier`, `executor` module docs). For a local write it is the same transaction as the tree. It may also *never* be written: a relay does not materialize, an unreadable document is never hydrated, a blocked one is not published, an out-of-scope one is refused.

The rows the worker maintains for a declared part `P` are one family per object:

| Object | Part | Rows | Payload exists when the worker writes |
|---|---|---|---|
| `T_D` | `P` | membership, **and the access rows of `P`** (per part, not per object) | always: the worker acts on arrival |
| `F_D` | `frontier_part(P)` | membership only | **not necessarily**: the membership is created **pending** (ADR 060: no log row, no bucket entry) and goes live in the transaction that writes `F_D`'s payload |

There are **no access rows for `frontier_part(P)`**: nobody is ever granted a frontier-scope part (executor law 6), so no peer can be served one. If the operator meant local access rows, say so (decision 6).

Interleavings, every one of which must end in `member(F_D, frontier_part(P)) <=> member(T_D, P) && declared(P)`:

1. **Worker before frontier.** The worker adds `T_D` in `P` and pending `F_D` in `frontier_part(P)`. The frontier plan commits later; the part store makes the pending membership live in *that* transaction, stamped once, so a follower of `P` sees the frontier atomically with its payload. The executor's own copy of `like`'s parts is an idempotent re-add.
2. **Frontier before worker.** The frontier commits with the document's then-current parts, which do not yet include `P`. The worker later adds `T_D` and `F_D` to `P`'s scope; `F_D` has a payload, so the membership is live and stamped at that chunk. The follower sees it then.
3. **Local write of a new document.** The executor writes tree, marker, frontier and the plan's own group-part rows in one transaction, so the frontier joins `like`'s parts there (law 6, unchanged). The worker later finds them already present.
4. **Revocation.** The worker removes `T_D` from `P` **and** `F_D` from `frontier_part(P)` in one chunk. A pending removal writes no tombstone, a live one does. A frontier plan racing it reads `like`'s parts inside its own transaction (law 6), so it either sees the removal or is removed by it. The worker never drops a payload, so executor law 2 (dropping a payload that is a live member of a part is a bug) is not reachable from it.
5. **The frontier never lands.** The pending row stays, costing a row and no log entry, and is removed by the same revocation path. On a node that will never publish frontiers (a relay), pre-creating `D_local x k` pending rows is pure waste, so **the worker pre-creates only when the hive publishes frontiers** (decision 5; no such flag exists today).
6. **A stale chunk after `undeclare`.** Rolled back by the declared check above; `align_heads` retracts frontiers through ordinary removals, which are idempotent against the worker's.

The executor keeps writing frontier membership at payload time. That is two writers of one row family, kept convergent by one function (`T_D`'s parts, intersected with the declared set). It stays because it preserves ADR 063 decision 1's atomicity for new documents (interleaving 3). The structural law below pins that they never disagree.

**Per-part cursors, backfill and incremental.** `considered_through` per (part, source) is the kit's `considered`. A new part starts at `(0, 0)` and walks both sources from the start: the Trees walk enumerates every held document once (this alone derives every membership); the Keyline walk derives access and any membership an arrival missed. Both walks together are redundant, which is the price of one mechanism; the optimisation (start the Keyline cursor at the head captured before a one-query access seed, keeping the Trees replay) is **not** taken until the bench shows cost proportional to history, which a prefilter probe per certificate keeps to indexed point lookups.

**Readiness, and revocations.** Two predicates, deliberately different:

- `ready(P)` (reported by `declared()`, used by `Subject::Group`): `caught_up(P)`, both sources at their heads. Delegation and arrival lag only delay a document appearing.
- `servable(P)` (the responder's gate for a peer pull): `keyline_through(P) >= keyline_meta.last_revocation`. A revocation is the only certificate whose lag is a *safety* problem, since a stale row would list or serve what a revoked principal can no longer reach. So a part is refused (replay's existing refusal, which the client backs off from, design note section 5) until the worker has considered every revocation, and is served freely while only delegations or arrivals lag. This replaces the design note's inline deletion of access rows in the Keyline transaction, and removes its coupling of the Keyline transaction to every declared part.

Revocation in the window before the worker runs is therefore **refused, not instantaneous**: the Keyline commit makes `last_revocation` move, and the part is unservable from that commit. This is the property that must be tested (planted bug: a gate that reads `keyline_through` from before the commit).

**Memory.** One page of certificates, one document-key range and one set of rows per chunk; the machine holds `O(declared)` cursors and one `CallId` per in-flight chunk. Nothing persists between chunks except the cursor columns.

**Cross-lane note.** The access feed (`stack/automata-103-access-feed`) writes each subject's whole access set inline in the admission transaction, for consumers (blob permissions, `big_node`). It has the same unbounded fan-out as the inline small delta, in a different place. It is independent of this ADR (it does not use certificate `seq`) and is a candidate for the same chunked treatment later; this ADR does not change it.

### 7. Laws and tests

Kit (`kit/walk`, ADR 069 style: laws, a naive oracle that issues one chunk per key in key order, a simulation with crash points and reordering, planted bugs):

1. `considered` only moves forward, and only through a reported `done` of that call.
2. At most one chunk in flight per key; at most `max_in_flight` chunks; a cancelled chunk's key is busy until the driver confirms `stopped`.
3. No chunk is issued for a key at or past every head, and none carries an empty cohort.
4. A `Failed` chunk changes no cursor and retries with backoff.
5. `caught_up(key)` iff every source's `considered >= head`; a head only rises.
6. Round robin: a lagging key is issued within one round of the lagging keys, whatever the others' backlog.
7. A cohort's keys are idle, distinct, and share `(source, after)`.
8. `untrack` of an in-flight key makes its late `done` stale; `track` of a key with durable values resumes from them.
9. Crash equivalence: a machine rebuilt from the durable cursors at any step converges to the same final cursors as an uncrashed one, and the work lost is at most one chunk per in-flight call.

Keyline: `seq` is strictly increasing for new rows, a duplicate keeps its `seq`, a rolled-back batch leaves `next_seq` unchanged, and a concurrent reader sees a prefix; `last_revocation` equals the maximum revocation `seq`.

Group-part backend (the structural laws, since "tests share the author's blind spots"): for every declared `P`, after the worker is idle: `member(T_D, P) <=> held(D) && reach(P, D) >= Relay`; `member(F_D, frontier_part(P)) <=> member(T_D, P)`; `access(P, X) <=> reach(X, P) >= Relay`; no access row in a frontier part. Generated certificate/arrival/removal/declare/undeclare sequences, with the chunk size and cohort cap shrunk to 1 so boundaries land mid-fan-out, are compared with a full-recompute oracle. Fault injection fails a chunk's transaction at every statement and asserts no cursor moved ahead of its rows. Each numbered interleaving above is a deterministic test; the `servable` gate has a planted-bug test. Deterministic count gates (rows written per chunk is at most the budget) rather than timing, per ADR 069 decision 7.

## Decisions for the operator

1. **Amend, not supersede, ADR 008** (decisions 3, 4, 7 superseded). Recommended.
2. **Keyline `seq` is per certificate, with gaps, from a counter in `keyline_meta`** (not the per-transaction `version`). Recommended; the column is sufficient and no log table is needed.
3. **Local arrivals as a marker object per tree in a local part** (first arrival only), not the tree object itself (a chunk per local write) and not a table. Recommended; fallback is the tree object with a per-key "already considered" check, at the cost of a worker transaction per local write.
4. **Revocation safety by a serving gate** (`servable`: caught up past the last revocation), not inline access deletion in the Keyline transaction. This makes revocations **refused for the worker's lag**, not instantaneous. Recommended; the alternative reintroduces inline writes bounded by principals, and a Keyline transaction that touches every declared part.
5. **Pre-create the frontier membership (pending), only when the hive publishes frontiers.** Needs a `Config` flag (relay: off). The alternative is a third source tailing frontier arrivals, with a third cursor per part and a marker for frontiers.
6. **No access rows for `frontier_part(P)`** (law 6). The brief said "membership and access rows for the automerge-heads object"; confirm that local consumers need no access rows there.
7. **Cohort chunks** (many parts, one transaction) as a kit feature. Recommended; without them a relay's per-certificate cost is `max_declared` write transactions.
8. **`max_in_flight = 1`** and no new scheduler. Confirm that no declared-part work is expected outside the writer.
9. **Backfill from 0 on both sources**, redundancy accepted, until the bench says otherwise.
10. **Ownership of frontier membership stays with two convergent writers** (the executor at payload time, the worker from reach), pinned by the structural law. The alternative is the worker alone, which loses the atomic frontier-with-document for new documents.

## Implementation plan

Order is by dependency and by what can be proven alone.

1. **Keyline `seq`** (`src/keyline_sqlite`): migration 003 (column, `next_seq`, `last_revocation`, unique index, backfill), `write.rs` binds it, a `certificates_after(seq, limit)` page query and a `last_revocation()` read (`sqlite/queries/*.sql`, regenerate with `cargo x sql gen`), the suite laws above. About 150 lines of Rust plus SQL. Public API change, so `cargo x guardrails api --all --check`.
2. **`kit::walk`** (`src/big_automata/kit/walk.rs`, `walk/{tests,oracle,sim}.rs`): the machine over the existing `KeyedScheduler`, the `Backend` trait and a driver loop over `kit::calls` (about 150 lines). About 400 lines of machine, 600 of laws, oracle and simulation. Nothing in `big_hive` yet. Builds for `wasm32-unknown-unknown`.
3. **The local arrivals part** (`src/big_hive/executor.rs`, `sedimentree/write.rs`, `facade.rs`): the marker written with the tree at both sites, an accessor for a `RevStream` over it, laws (a marker stamps once, a tree rewrite stamps nothing). About 150 lines.
4. **The group-part backend** (a `group_parts` module in `src/big_hive`, plus a migration for the `declared` cursor columns): the two chunk implementations, `declare`/`undeclare`/`declared()`, wiring `Walk` into the Hub's loop beside its machines, and `ready`. About 600 to 900 lines plus the generated-sequence tests and oracle.
5. **Frontier pre-creation and the structural laws:** the `Config` flag, the pending membership writes, the interleaving tests. About 150 lines.
6. **The serving gate** (responder side of replay): `servable` and its planted-bug test. About 80 lines.
7. **The bench** (`keyhive_driver/tests/costs.rs` as in the design note, plus chunk limit, cohort cap): sets `limit`, the row budget per chunk, `max_keys` and `max_declared`. Count gates in CI, timings by hand.
8. Then delete the old walkers' group-part user, and the walker files with their last user.

## Consequences

- One mechanism for incremental work and backfill; the "initial build" path and the large-delta threshold disappear.
- Exactly-once effects and cursors, because they share a transaction; no cursor state outside the consumer's rows, so the audit's duplicate-watermark class cannot occur.
- A revocation is refused for the worker's lag rather than applied inline. If the worker stalls, parts stay unservable: a stalled worker is a liveness bug that must be visible (a lag gauge per source, a count of unservable parts).
- Frontier membership has two writers. The structural law is the only thing keeping them honest.
- Keyline gains a column and a migration; certificates are never pruned, which is now load-bearing for cursors.

## Deferred

- A pause between chunks, and a cap on the worker's share of the writer.
- The seed-jump backfill (a one-query access seed and a Keyline cursor at the head).
- Porting datum-set's `backfill_reference_tags` onto the kit, and per-item consumers onto `RevStream` + `WatermarkMachine` (ADR 063 decision 5).
- Whether the access feed (lane 103) should be chunked by the same kit.

## Review notes

These are critique, not decisions.

- **The affected-document set of a revocation is the weakest argument here.** It is found from the revoked delegation's subject, not from `P`; the design note's section 2 queries do not cover it. If keyline's `reach` for the revoked subject can itself be stale mid-transaction, the set is wrong. It needs a test that revokes a delegation two links above a held document.
- **`servable` makes every revocation a brief outage for every declared part**, including parts the revocation cannot affect, because the gate reads one number. A per-part test of "does this revocation touch me" is the same affected-set computation the chunk does; if outages show in the bench, the gate can become per part after the chunk has considered it.
- **The marker object is a third derived object per document** (`T`, `M`, `F`). It is the smallest thing that gives "first arrival" from the part store's own idempotence, but a reader will ask why. The doc comment at the write site has to state the re-stamp rule.
- **Cohorts assume parts mostly share a cursor.** If declarations are staggered, cohorts degrade to chunks of one and the per-certificate cost returns to `k` transactions during backfill only; steady state re-merges them when they reach the head together.
