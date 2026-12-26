---
status: proposed
date: 2026-11-29
alias: ADR 071
amends: [delta-walker]
related: [big-automata-one-stamped-log, big-automata-machines-and-drivers, the-frontier-part-store, big-automata-membership-is-not-authorship, big-hive-storage-and-the-write-model, verification-strategy-for-big-automata-and-big-hive, keyhive-access-delta-stream]
---

# The walker kit: a walk over a source, per-key progress as consumer state, certificates as hints

**Status:** Proposed. For operator review: the open decisions are at the end of "Decided and open". It **amends** [ADR 008](2026-09-15-delta-walker.md): decisions 3, 4 and 7 (the `DeltaWalker`, delivery and progress state) are superseded, the rest is left to ADRs 061 to 065, which already replaced it. Revised 2026-11-29 after two rounds of operator review (state split, multi-source survey, optional loop, certificates as hints, cursorless walks; then a concurrent walker with a prefix watermark, an access policy in place of access rows, and a testing plan).

**Related:** [ADR 061](2026-11-28-big-automata-one-stamped-log.md) (the stamped log is the cursor),
[ADR 062](2026-11-28-big-automata-machines-and-drivers.md) (sans-IO machines and drivers, law 9),
[ADR 063](2026-11-28-the-frontier-part-store.md) (the frontier scope; decision 5 deferred a "small `Follower`"),
[ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (pending membership, replay),
[ADR 065](2026-11-28-big-hive-storage-and-the-write-model.md) (what a revoked reader keeps),
[ADR 069](2026-11-28-verification-strategy-for-big-automata-and-big-hive.md) (laws, oracle, simulation),
[ADR 013](2026-10-02-keyhive-access-delta-stream.md) (the access stream the group-part path no longer uses).
The group-part design this serves is `docs/scratch/big-hive-group-parts-design.md` on branch `stack/automata-105-group-parts-design` (`e42099eb`); this ADR **replaces its sections 2 and 3** (the inline small delta, the threshold `T`, `Rescanning`) with one worker, and corrects its use of positive reach (see decision 5).

## Context

big_hive keeps, for every declared group part, the **membership rows** (which documents the part lists) and the **access rows**
(which peers may pull it). One delegation can change tens of thousands of them, so they cannot be written in the Keyline
transaction. A worker keeps them: crash-safe, bounded in memory and in write-transaction size, resumable.
The operator's direction, binding:

1. The cursor over Keyline is an **integer sequence on the certificates**, delegations and revocations, assigned at insert. No log table.
2. Documents we hold arrive through a **local arrivals source** (old `big_repo`'s `/seds`), joined in the transaction that writes the tree.
3. Two payload families: the sedimentree heads objects (what peers replay) and the automerge heads objects (the local frontier scope, ADR 063), written in separate transactions.
4. Each declared part keeps `considered_through` per source. Incremental work is "past the cursor"; backfill is the same from 0; readiness is caught up on both sources.
5. Memory: bounded pages, bounded write transactions, a cursor commit per chunk, nothing held across chunks.
6. (Review) **Per-key progress is consumer state, not walker state.** The walker owns the walk over a source. The loop that drives it is optional.

ADR 063 decision 5 already refused to port the old walker family ("about 45 public symbols serving four calls"). This ADR is the criticism pass it said was missing.

## The old delta walkers: what was wrong

Read: `big_sync_core/{concurrent_delta_walker,serial_delta_walker,delta_walker_state,delta_walker_sparse_state,watermark,scheduler,tokio_keyed_scheduler}.rs` and the four users `big_repo/runtime2/{group_part_worker,keyhive_access_stream}.rs`, `big_blobs/permissions.rs`, `big_cabinet/index/datum_set.rs`, plus `big_node/peers/access.rs`.

1. **Not sans-IO, whatever ADR 008 decision 3 says.** `ConcurrentDeltaWalker::next` and `ack` are `async fn`s that read the source and commit the state row. Every user calls them in a `tokio::select!` arm, so a read can be cancelled mid-commit. The workaround is `durable_pending` ("a watermark the book has already drained to but whose durable write did not commit"), and its test needs a gated state double to reach the window. A simulation cannot crash it between two inputs.
2. **The cursor is per consumer, and per-key state was bolted on.** `DeltaWalkerProgress` is one `upstream_revision`. ADR 008 decision 6 promised "adding a target starts at cursor zero" and decision 7 listed `per_target_source_cursors`; the code has neither. The sparse-state capability (`DeltaWalkerSparseStateTransaction`, untyped `Vec<u8>` keys) was the right idea, a per-key row written in the *same transaction as the cursor*, but it hung off the walker's transaction type instead of being the consumer's own table. Datum-set shows the cleaner form by accident: its `doc_state` row carries each document's heads, epoch and `cursor`, and `prepare` skips work when `previous.cursor >= work.cursor`. That is per-key progress as the consumer's state.
3. **One source only, so a new key needs a second code path.** A new key cannot replay on its own, so each user wrote a separate backfill (below). Backfill and incremental work are different code, so they disagree.
4. **The work unit is the source item, not a bounded chunk.** The group-part worker's `affected_event` returns every document a group governs as a `Vec`/`HashSet`; memory per event is unbounded in the fan-out and nothing resumes inside an event. A decode that cannot resolve its proof chain is parked with its source unsettled, so the contiguous cursor stops behind it.
5. **Every user hand-rolls the loop** and nothing is shared except the walker's quirks (below).
6. **The state row and the retention floor were a second source of truth** (`docs/scratch/single-writer-watermark-audit.md`): "reconciled through N" stored three times by two transactions, and an abort between the commits wedged a restart test for 111 s. A cursor behind the log's `archived_through` is unrecoverable (blob permissions and peers jump to the floor; blob permissions also re-seeds everything).
7. **`persist_ready` is a conflict-retry loop on a row with one writer**, and an empty page can cost a cursor commit.
8. **Not portable, large surface.** `TokioKeyedScheduler` spawns tokio tasks; `WatermarkMachine<(), K, (), (), u64>` carries four parameters most callers fill with `()`.
9. **One good idea, optional in the wrong place.** `SerialDeltaWalker::begin_settlement` puts the projection write and the cursor advance in one transaction. That is the right contract (ADR 008 decision 4) and should be the only mode.

## How the old sites handled more than one source

For each: the sources, how they were merged, how "caught up" was known, and what went wrong.

**Old group-part worker** (`group_part_worker.rs`).
- *Sources:* the keyhive admission log (a walker), plus a one-off full scan of `keyhive.document_ids()` when `progress == 0`, plus `/seds` and the tree store, which the *store* wrote at tree-save time and the worker never tailed.
- *Merge:* none. The scan ran to completion before the walker opened; `/seds` was kept correct by `reconcile_doc` recomputing a document's parts from keyhive at any moment, whichever arrived first.
- *Caught up:* the walker's `upstream_revision`; the scan had no marker of its own (`progress == 0` was the marker). The hub's quiescence fence compared `group_part_settled_seq` to the admitted head.
- *Went wrong:* the scan is not resumable (a crash mid-scan restarts it; it reads every id into memory); a group scope changed at runtime backfills nothing; the fence was once vacuous (the audit). The design worked only because every job recomputed from current state, which is the pattern recommended below.

**Datum-set index** (`datum_set.rs`).
- *Sources:* the automerge frontier (a walker, keyed by document), the set of reference-declaring tags (schemas), and a local listener for materialization notifications.
- *Merge:* sequenced. `backfill_reference_tags` runs to completion at boot, *then* the walker opens. The notification listener is a third arm of the same `select!`, feeding `parked`/`early_wakes` sets to patch the race between "document not ready" and "notification arrived".
- *Caught up:* per tag, a boolean row (`big_cabinet_datum_set_ref_tags`) written only when every document of the tag was extracted; per document, `doc_state.cursor`. A tag with one non-local document stays unseen and retries at the next boot.
- *Went wrong:* a tag newly declared while running is never backfilled (boot only); the frontier does not re-emit a settled document, so a skipped one is lost until restart (the doc comment says so); the wake race is hand-patched. A per-tag boolean is the degenerate form of a per-key cursor, and it cannot say "halfway".

**Blob permissions** (`big_blobs/permissions.rs`).
- *Sources:* the keyhive access stream (a walker keyed by subject), the registry of known inventories (`known_inventories`), a work queue, and the log's retention floor.
- *Merge:* serial in one loop. A `Group` delta runs `seed_known`, re-seeding **every** known inventory, then `rearm`; a `Document` delta seeds one if known. Boot runs `seed_known` unconditionally.
- *Caught up:* the walker ack, after the seed commits. If the cursor is below `archived_through`, it jumps to the floor and rearms everything.
- *Went wrong:* a delta is a hint, but the response to a group hint is full recompute of all inventories: O(inventories) per group delta, and a full recompute at every boot. No chunking and no per-inventory progress.

**`big_node/peers/access.rs`**.
- *Sources:* access deltas (a walker), plus the actor's own inputs: incoming connections, `connect` commands, connection-end signals, dial timers.
- *Merge:* **funnel**. The walker task forwards each delta into an unbounded channel; one actor `select!`s over every source and owns the state.
- *Caught up:* it is not tracked on purpose. The delta is acked once handed to the actor, because "a peer that connects later computes its parts from live keyhive state, so nothing is owed for a delta the actor never saw". The delta is a hint.
- *Went wrong:* the channel is unbounded (no backpressure); ack-on-handoff is only safe because of the hint model, which is written in a comment, not enforced.

**Others found.** The new `Hub` (`big_hive/hub.rs`) merges the sedimentree change feed with a startup query for stale documents and epoch moves. Each feed row is a `WatermarkMachine` job, "stale at startup" is one query, and staleness is a number per document. It is the cleanest of the existing merges: sources are hints and the question "is this document stale" is asked of current state. `sync/cursor.rs` keeps a `WatermarkMachine` stream per part with its cursor in the machine and persisted by `SaveCursor`; per-key cursors there are machine state, which is what this ADR deliberately does not copy.

### What they say

1. Every site that worked treated a source item as a **hint** and recomputed from current state (group-part's `reconcile_doc`, peers' "live keyhive state", the Hub's staleness). Every site that failed treated a delta as the thing to apply, or backfilled in a separate boot-time pass.
2. There is **no total order across sources and none is needed**. Sources were merged either by sequencing (datum-set), by a funnel into an actor (peers), or not merged at all (group-part). Sequencing cannot take a new key at runtime; a funnel hides progress inside an unbounded channel.
3. "Caught up" was a boolean per key at best and absent at worst. A per-key, per-source position is both resumable and answers readiness.

### The efficient pattern, and whether the kit ships it

**Independent walks per source, one row of positions per key, jobs recompute from current state.**

- Each source gets its own walk. A key's row holds one position per source (`keyline_through`, `trees_through`). Readiness is "every position at or past its source's head".
- Keys that sit at the same position share one walk: the page is read once and a job per key is derived from it (a cohort). A newly declared key starts at 0, forms its own cohort, and **merges into the live cohort when its position equals the live walk's issue position**. At steady state there is one cohort per source however many keys exist.
- A job recomputes the effect from current state, concurrently with others, on read connections. Completed jobs are batched into one bounded write transaction that also writes the positions. A crash loses at most uncommitted batches, and a re-run is idempotent.
- A short page commits the head it saw, so an empty or fully-filtered page costs one commit, once.
- One head watch per source, not per key.

The kit **ships** the walk and the cohort index (pure, small, optional), and the loop as an optional helper. It **documents** the rest (the hint rule and per-key rows), because those are the consumer's tables and the consumer's recompute.

## Walks that need no cursor

Not every walk resumes. The operator's example is the old facet store; there is no `daybook_core/store.rs`, the code is `daybook_core/stores.rs` (`FacetStore`, `FacetStoreHandle`) with its consumer in `plugs/events.rs` and `plugs.rs`, over `index/facet_set.rs`, `facet_delta.rs`, `facet_ref.rs` and `doc_delta_store.rs`.

**What it walks.** `FacetStoreHandle<S>` is an in-memory projection of one facet (the plugs config, `PlugsConfig`) of one drawer doc, hydrated at the branch's current heads. Its "revision consumer" is `spawn_plugs_config_consumer`: a `SerialDeltaWalker` over `PlugsConfigEventStore`, which wraps `FacetSetRevisionStore` selected to the single config route. Each revision is the facet's value at new heads; `apply_config_revision` calls `snapshot_decision`, and either `apply_external_snapshot` installs the revision's value or, if the drawer is already ahead, **discards it and `reload()`s from current heads**. So the walk is a *wake plus a state read*: "the config facet moved, read it again".

**Why the projection needs no cursor.** It is level-triggered. The value it wants is always the latest, a missed or repeated revision costs nothing because `reload` is complete and idempotent, and after a restart `FacetStoreHandle::load` hydrates at current heads with no history. Nothing is owed for a revision that was never seen.

**Where the old code still carried one.** The same walker also fed the *events* ("a plug was enabled, a version rejected"), which are edge-triggered, so it kept a durable `SqliteDeltaWalkerStateRepo` row (`PLUGS_CONFIG_CONSUMER_STATE_ID`) and `settle`d per revision. But `PlugsConfigEventStore::open` **replays the facet's history from the seed on every open** ("the diff folds from the seed regardless of `after`, and only entries past `after` are yielded"), so the cursor only suppresses re-emission of effects that are idempotent anyway (`activate_from_ref`). It is a cursor paid for twice: once in a state row, once in a replay from zero. What that consumer wanted was per-key state (the last applied heads of the config), not a walker cursor.

**What big_cabinet kept and dropped.** `DatumStoreHandle<S>` (`big_cabinet/datum_store.rs`) is the replacement and uses **no walker**. It long-polls the Docs protocol (`PollDatums`) from an `after` that lives only in memory ("the cursor is the only state"), taken *before* the initial read so a write in between is redelivered and folded; a lagged poll sets `needs_full_refresh`. It is the cursorless pattern, pushed behind a service protocol. The walker in big_cabinet is only `index/datum_set.rs`, a per-item durable consumer of the frontier (above); the standalone `datum_ref` worker, its per-tag cursors and its parked table were folded into it (ADR 024) and survive only as inert tables.

Dropped, going by the public surfaces (I found no counterpart in `big_cabinet`):

1. `FacetStoreHandle::versions(from, to)`: the facet's **write points between two heads, each with its author actor**. `DatumStoreHandle` has `snapshot`, `at(heads)`, `mutate` and `watch` (a stream of snapshots) only. A consumer can no longer see intermediate versions or who wrote them, and a watcher that lags sees the latest state, not the history.
2. `local_writer_actor` and the author filter that let a consumer ignore its own writes (`FacetStoreVersion::actor_id`).
3. The **typed event diff** over consecutive versions (`PlugsConfigEventStore`, the "two-version diff"). `DatumStore::diff` exists, but it is the write-side diff; nothing derives events from history.
4. `reload`, `apply_external_snapshot`, `latest_snapshot` and the `try_mutate`/`mutate_sync` variants (the external-push seam, replaced by the internal poll).
5. The facet-set queries `list_docs_for_blob_digest` and `list_docs_for_branch_id`, the branch-identity resolution, `FacetDelta`'s previous-to-current transition with dmeta provenance, and `facet_ref`'s plug references. The first three are not in `datum_set`'s query surface; the last is plugs-specific and legitimately gone.

Items 1 to 3 are the real loss: a consumer of a datum that needs the **history or the author** of changes, not only its latest value, has nothing to ask. The kit does not fix that (it is a datum-store API question), but it matters here because those are exactly the consumers that *would* need a cursor.

**What the kit takes from this.** Three consumer shapes exist, and the kit's `Walk` must serve all of them without a mode switch:

| Shape | Needs | Example |
|---|---|---|
| **Level-triggered** | "something moved past what I last read"; no durable cursor, no item | `FacetStoreHandle` projection, `DatumStoreHandle` |
| **Edge-triggered, per item** | each item once, resumable | datum-set frontier, blob permissions |
| **Edge-triggered, per key** | each key's own position | group-part parts |

So a cursor is **always the consumer's to persist and never the walk's**, a walk may start at the head, and skipping to the head is legal without reading a page. The level-triggered consumer then costs one comparison and no I/O (4a).

## Decision

### 1. This amends ADR 008; it does not supersede it (decided)

Superseded: decision 3 (`DeltaWalker`), decision 4 (at-least-once, with the optional shared transaction), decision 7 (`ConsumerProgress`, `WatermarkBook`, `DeltaWalkerStateRepo`), migration step 6. Replaced by: cursors live **with the effect rows, in the effect's transaction**, and the kit below. Decisions 1, 2, 5, 6, 8 to 11 of 008 stand as reshaped by ADRs 061 and 063 to 065. The old walker files stay until the last user is ported (the group-part worker first), then are deleted with their state tables.

It also amends, by decision 6, the access-rows half of [ADR 061](2026-11-28-big-automata-one-stamped-log.md) (Context item 3: access changes stamped on the same cursor) and the access rows of [ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md).

### 2. Keyline's certificates get a sequence (decided: per certificate, with gaps)

A `seq INTEGER NOT NULL` on `keyline_certificates` (migration 003), a unique index, and `next_seq` and `last_revocation` columns on `keyline_meta`. The column is sufficient; no log table.

- **Per certificate, not per transaction.** `keyline_meta.version` moves once per transaction however many certificates it adds, so using it as the cursor would let a page never split a transaction, and a founding batch can add every certificate of an organisation.
- **Assigned in the insert.** `insert_in` (`keyline_sqlite/write.rs`) already writes the batch as multi-row `INSERT ... ON CONFLICT DO NOTHING`. It reads `next_seq` once, binds `base + ordinal` as one more column per row, and sets `next_seq = base + batch.len()`. A duplicate keeps its original `seq` and wastes its ordinal. **A cursor compares, it never counts**: gaps are legal.
- **Visible seqs are a prefix.** SQLite has one writer, so commit order is `seq` order and a reader sees every `seq` up to some value and none above. This is what makes `seq > cursor` a correct resume; it is a law of the column.
- **Revocations share the sequence**, and `keyline_meta.last_revocation` is maintained in the same insert (diagnostics and the lag gauge).
- **A page** is `WHERE seq > :after ORDER BY seq LIMIT :n`; a covering index (`seq, kind, subject, audience, revoke`) avoids a primary-key lookup per row, and the bench decides. The migration backfills existing rows in `(kind, digest)` order, which is not history and is harmless since nothing holds a cursor yet.
- **No retention.** Certificates are never pruned, so no cursor can fall behind a floor (critique 6). That is now load-bearing.

### 3. Local arrivals: a stamped local part, one marker object per tree (decided)

The equivalent of `/seds`: a **local part** of the part store in a scope nobody is granted (the `frontier_part` precedent, ADR 063 decision 2), joined in the transaction that writes the tree, tailed with a `RevStream`.

Joining the tree object itself would not do: the part store re-stamps an object's member rows on every payload change (ADR 061), so every write to a hot document would be an arrival and a worker batch. The worker needs *first arrival* and *removal*. So the part's member is a **marker object** per tree (`arrival_obj(tree)`, constant payload), and the part store's own rules do the rest: re-writing a held payload and re-adding a live member stamp nothing, so the marker stamps once, in the transaction that first writes the tree, and again only on a tombstone.

- Written at both sites that write a tree's payload: the executor's `write_parts` (local plan) and `SedimentreeStore::apply_batch` (remote ingest), so no tree exists without its marker.
- The source's head is the **part's own latest member-row rev**, not the store's latest rev (which moves on every write and would keep every key lagging).
- Rejected: the tree object as member (above); a `big_hive_arrivals(seq, obj)` table (a second mechanism where the part store's log already is); scanning payloads by key (no position survives a drop).

### 4. The kit: three pieces, each usable without the others

All in `big_automata::kit::walk`, on `Pos = u64` (a Keyline `seq`, a part-store `Rev`). Nothing here owns a table or knows what an item is. **The walker is concurrent**: the design point is N jobs in flight, completing in any order, and a durable position that only ever moves over a contiguous settled prefix. (An earlier draft of this ADR chose one chunk in flight, because the effect is a write behind one writer. That conflated the compute with the write; the two are separated below.)

**4a. `Walk<K>`: the walker. One source, one cursor, jobs keyed by `K`.** It owns the walk: read-ahead of pages, the fetch cursor, the in-flight jobs, the settle bookkeeping, and the durable position.

It **folds in `WatermarkMachine`** rather than replacing it: `Walk` embeds `WatermarkMachine<K, (), Pos>` (one stream, the source), and the earlier choice not to use it is withdrawn. A page covering `(after, through]` opens a slot at `through`; each job the consumer derives from the page joins that slot; the slot is ready when every job joined to it has settled; the durable position is the highest slot with every earlier slot ready. A page with no jobs is ready at once. That is the old walker's design (ADR 008 decision 3: a transient fetch cursor ahead of the durable one, a watermark book draining the contiguous prefix) with the I/O taken out.

```rust
pub type Pos = u64;
pub enum Start { At(Pos), Head }

pub struct Config {
    pub limit: NonZeroUsize,       // items a page reads
    pub window: usize,             // pages read ahead of the durable position
    pub max_jobs: usize,           // jobs running at once (compute concurrency)
    pub batch: Batch,              // when completed jobs are written: max jobs, max rows
    pub min_backoff: Duration,
    pub max_backoff: Duration,
}

pub struct Walk<K: Ord + Clone> { /* sans-IO: WatermarkMachine + KeyedScheduler + the fetch cursor */ }

impl<K: Ord + Clone> Walk<K> {
    pub fn new(start: Start, config: Config) -> Self;
    pub fn head(&mut self, head: Pos);                           // monotone

    // reads: up to `window` pages outstanding, in position order, never past the head
    pub fn page(&mut self, call: CallId, page: Page<K>);         // (after, through] and the jobs it yields
    pub fn read_failed(&mut self, call: CallId, now: Instant);   // the same range is re-read

    // jobs: one task per key (KeyedScheduler); a hint for a key already running or queued
    // merges into its pending job (the hint rule, decision 5), so a key owes at most two
    pub fn job_done(&mut self, call: CallId, done: Done);        // computed; its write intent is held by the driver
    pub fn job_failed(&mut self, call: CallId, now: Instant);    // backoff, retry
    pub fn job_partial(&mut self, call: CallId);                 // ran, owes more (fan-out): not settled, runs again

    // writes: completed jobs are grouped for the single writer
    pub fn next_batch(&mut self) -> Option<WriteBatch<K>>;       // at most one outstanding
    pub fn settled(&mut self, batch: WriteBatch<K>);             // after the write committed
    pub fn batch_failed(&mut self, batch: WriteBatch<K>);        // the intents are retried; nothing settles

    pub fn flush(&mut self, now: Instant, out: &mut Vec<Command<K>>);
    pub fn next_due(&self) -> Option<Instant>;

    pub fn durable(&self) -> Pos;            // the watermark: the prefix everything settled through
    pub fn caught_up(&self) -> bool;         // durable >= head and nothing owed
}

pub enum Command<K> {
    Read { call: CallId, after: Pos, limit: NonZeroUsize },
    Run  { call: CallId, key: K, from: Pos, through: Pos },   // a job: the hints in (from, through] for `key`
    Cancel { call: CallId },
}

pub struct Page<K> { pub through: Pos, pub jobs: Vec<K> }

/// What the driver writes in one transaction: the jobs' held effects and, with them, the
/// position. `reaches` is the durable position the watermark will have once these settle.
pub struct WriteBatch<K> { pub jobs: Vec<(K, Pos)>, pub rows: usize, pub reaches: Option<Pos> }
```

How completed work is batched into write transactions. A job's compute (Keyline queries on read connections, decode, reach evaluation) runs concurrently and yields a **write intent** (rows to add and remove) that the driver holds. `next_batch` picks completed jobs, **oldest slot first**, until `batch.max_jobs` or `batch.max_rows`, and reports `reaches`, the watermark *as it will be once these settle*, a pure query over the slots. The driver opens one write transaction, applies the batch's intents, writes the position(s) (`reaches`, or each key's `through` for a per-key consumer), commits, and then calls `settled`. If the commit fails the intents stay and the batch is retried; **nothing is settled before its commit, so the durable position never passes an unwritten effect**. Only one batch is outstanding (one writer); computing the next batch's jobs continues meanwhile. The batch is the unit of bounded write transactions: at most `batch.max_rows` rows however many jobs completed.

The rules the machine enforces:

- **Per key, strictly in order.** A key has one running job; a later hint merges into its single pending job. The merged job runs only after the running one *settled* (not merely completed), so a key's compute always sees its own earlier effects. Across keys there is no order, and none is needed (the hint rule).
- **Out of order across keys, prefix for the position.** Jobs of different keys complete and settle in any order; the position advances only over the contiguous settled prefix.
- **Scheduling** is `KeyedScheduler<K, Seed>`: one task per key, `replace_with` to merge hints, backoff and retry for failed jobs, stopped-before-replaced for cancels. The driver drains the spawn queue up to `max_jobs` and hands back the rest with `requeue_spawned`. No new scheduler: the old concurrent walker's 64 tasks existed because its work was async keyhive calls; here the work is read-connection queries, which the bound below sizes.
- **Bounds.** Pages in flight or awaiting settlement: at most `window`. Jobs running: at most `max_jobs`. Jobs queued: at most one pending per key, so `O(keys)`. Held write intents: at most `batch.max_rows` per batch times the jobs that completed while a batch was writing, capped because `Walk` stops issuing jobs when completed-unwritten rows exceed `2 x batch.max_rows` (backpressure from the writer to the compute). Memory is therefore `window x limit` items, `max_jobs` computes and two batches of intents; nothing else is held across jobs.
- **Fairness across keys and cohorts.** A key is served once per round: the spawn queue is FIFO and a merged hint keeps its place, so a hot key does not repeat ahead of waiting keys. Across walks (below) the driver grants `max_jobs` slots to walks in rotation, so a large backfill cannot starve the live walk.
- **`caught_up`** is exact: `durable >= head` and no job or batch owed.

**A cursorless walk is the same type, used less.** The walk never persists anything: the consumer decides whether `durable()` is written down. A level-triggered consumer (the old `FacetStoreHandle`, `DatumStoreHandle`) does `Walk::new(Start::Head, ..)`, then reads its state (head first, then state, so a write in between is redelivered and harmless), and on each `head` move calls `skip(head)`, legal with nothing outstanding, and reloads. No page is read, no row is written and there is no mode.

**4b. `Cohorts<K>`: optional per-key state.** The index of which keys sit where, for a consumer with many keys. No storage, no I/O; the consumer's rows are the truth and this is rebuilt from them at boot. It is state, not a walker.

```rust
pub struct Cohorts<K: Ord + Clone> { /* positions grouped by position */ }

impl<K: Ord + Clone> Cohorts<K> {
    pub fn track(&mut self, key: K, at: Pos);          // declare (0) or resume (the durable value)
    pub fn untrack(&mut self, key: &K);
    pub fn settled(&mut self, key: &K, through: Pos);  // after the consumer's transaction committed
    pub fn position(&self, key: &K) -> Option<Pos>;
    pub fn caught_up(&self, key: &K, head: Pos) -> bool;
    /// Keys that share a position share one walk: the page is read once and a job per key is
    /// derived from it.
    pub fn groups(&self) -> impl Iterator<Item = (Pos, &[K])>;
    /// Keys that may join the walk whose next unissued page starts after `issued`: those whose
    /// position is exactly `issued`, so every page the walk issues later includes them.
    pub fn joinable(&self, issued: Pos) -> impl Iterator<Item = &K>;
}
```

A key joins a walk only at the walk's *issue* position, never at its durable position: pages between the two are already issued without it, and joining there would skip them. A backfilling key walks from 0 in its own walk, concurrently with the live walk, and joins when its position equals the live walk's issue position; when the live walk is idle (nothing appended) that happens, so a backfill converges while appends continue so long as it gets its share of slots. Per-key positions are written with the batch (each key's `through` of its settled job) and are what restart reads: a restart re-forms walks from the per-key rows, which are never behind the old walk's watermark.

**4c. `Drive`: an optional loop.** A helper for the shape "several sources, many keys, effects behind one SQLite writer", over `kit::calls` (`Pool`, law 9) and the machine's commands.

```rust
pub trait Backend<K> {
    fn read(&self, after: Pos, limit: NonZeroUsize) -> impl Future<Output = Result<Page<K>, Failed>>;
    /// Compute one job from current state, on a read connection. Returns the held write intent.
    fn run(&self, key: &K, from: Pos, through: Pos) -> impl Future<Output = Result<Done, Failed>>;
    /// One write transaction: apply the batch's intents and the positions.
    fn write(&self, batch: &WriteBatch<K>) -> impl Future<Output = Result<(), Failed>>;
    fn head(&self) -> impl Future<Output = Pos>;
}
```

`Drive` owns the `Walk`s of a consumer (one per live cohort per source), merges them through `Cohorts`, grants slots in rotation, and runs reads, jobs and the one write on a `Pool`; every inline await goes through `Pool::drive` (law 9, with the `OneTurn` fixture). **It is optional, and a hand-rolled loop is first-class**: `Walk` and `Cohorts` are plain values a consumer drives from its own `select!` with `Pool` and `Aborts`, as the Hub and the outbox drive their machines. Nothing in `Walk` or `Cohorts` imports `Drive`.

How each old site maps:

| Site | Pieces | Honest fit |
|---|---|---|
| Group-part worker (new) | `Cohorts` + `Walk<PartKey>` per cohort + `Drive` | The shape `Drive` is for. |
| Peers access feed | one `Walk<AccessSubject>`, hand-rolled loop | Fits. Its delta is a hint, so settling on hand-off to the actor is correct and now stated; its channel should be bounded, which is its own change. The actor's multi-input `select!` stays hand-rolled. |
| Blob permissions | one `Walk`, hand-rolled loop | Fits the walk, with jobs keyed by subject and the old serial loop becoming concurrent. Its per-inventory recompute on a group delta wants per-inventory positions, which is `Cohorts` with the inventory as key. |
| Datum-set frontier | `Walk<DocId>` for the cursor and watermark, own loop | The per-document supersession is the key-merge of a pending job; the parking and wake races stay its own (a parked key is `KeyedScheduler::park`). `Drive` does not fit. |
| Datum-set tag backfill | does **not** fit | Positions are `u64` stamps. Its source is a scan in document-id order with no stamp, so it would need an entries `seq` first. |
| `FacetStoreHandle` projection (legacy) | `Walk` at `Start::Head`, hand-rolled | Cursorless and level-triggered: wake, `reload`. |
| Plugs config events (legacy) | per-key state, not a walk | It refolds history from the seed on every open; what it wants is one row, the last applied heads. |
| `DatumStoreHandle` (big_cabinet) | none | Its walk is a long-poll cursor inside the Docs protocol, in memory, behind a service boundary. |
| Hub | none | Already on `WatermarkMachine`; untouched. |

### 5. Certificates are hints; jobs read the current Keyline, effective not positive (decided)

A certificate in the walk says "something about subject S and audience A changed". It is **not** the thing applied. When a job runs it recomputes each affected row from the Keyline as it stands in its read snapshot, so the result is current whatever order or lateness the hints arrived in, and running a job twice, or after later certificates committed, ends in the same rows. The same fact is what lets a key's pending hints **merge**: a job for the range `(from, through]` subsumes the jobs for its parts.

**Correction to the design note.** `keyline_reach` is stratum 1, *positive* reach with every revocation ignored and append-only. Membership must use **effective** standing: `is_disputed(subject)` picks `keyline_reach` for an undisputed subject and `keyline_live` for a disputed one (`keyline_sqlite/read.rs`, `Question::EffectivePower`; the hive's `KeylinePolicy` uses it for the same reason). So `member(T_D, P)` iff held and `effective_power(D, P) >= Relay`. In a set-based job the candidate rows come from positive reach (a superset that never misses a revoked row, since reach is append-only) and each is filtered by the effective test. This also settles which documents a revocation affects: those with a positive-reach row to the revoked delegation's subject, whose recompute may now drop them.

**Stale reads are corrected by later hints, not prevented.** A job computed at time t may commit after a certificate that arrived at t+1. That certificate's own hint is past this job's `through`, so it yields a later job for the key, which runs only after this one settled and recomputes. The state is eventually the function of the final Keyline; between, it may show the past. This is accepted (decision 6).

### 6. Access is a policy, not rows (decided by the operator)

**Access rows and `access_changes` are dropped.** Whether a principal is granted a part is not a stored fact the worker maintains; it is a verdict asked at read time. The log, the dirt counts and the summaries become **membership-only**.

```rust
pub enum Verdict { Granted(AccessLevel), Denied, UnknownPart }

/// Judged in the same read snapshot as the page it guards. `Tx` is the store's snapshot type
/// (the SQLite read transaction; `()` for the memory store).
pub trait AccessPolicy<Tx: ?Sized>: Send + Sync {
    fn verdict(&self, tx: &Tx, part: &PartKey, principal: &PeerKey)
        -> impl Future<Output = Res<Verdict>> + Send;
}
```

- **Every authorized read path** (`read_authorized`, `part_summaries`, `bucket_list`, `bucket_leaves`, `readable_obj_states`, the replay `admission`) asks the policy once per `(principal, part)` per round, memoized for the round. An object route is permitted iff the object is a live member of a part the policy grants. `Denied` and `UnknownPart` read nothing, and **the route's cursor is kept** (`part_store.rs:350`), so a subscription to an ungranted or undeclared part resumes from its backlog when it is granted. That is already how replay behaves and needs no change.
- **big_hive implements it** over the `declared` table plus Keyline in the same snapshot: not declared, or declared and not yet `ready`: `UnknownPart`; declared and ready: `Granted` iff `effective_power(P, principal) >= Relay` (the one-statement `is_disputed` fold over `keyline_reach`/`keyline_live`), else `Denied`. `ready` is a durable column the worker sets in the batch that takes both positions to the heads captured at declaration, and it never reverts; later lag is ordinary eventual consistency.
- **Eventual revocation is accepted.** A revocation takes effect for part reads at the first round after its commit, because the verdict is live and costs one indexed lookup; stale *membership* lags until its job settles. Both are bounded by what subduction refuses live: `KeylinePolicy::authorize_fetch` checks the requestor's effective standing over the document on every fetch, so a stale listing leaks only object ids and sedimentree heads, never content, and frontier parts are never served.
- **Wake sources.** A parked long-poll must wake when its verdict can change from not-served to served. The store's wakeups gain a producer interface:

```rust
pub enum PolicyChange { Any, Principals(Vec<PeerKey>), Parts(Vec<PartKey>) }
impl<S: PartStoreServe> S { pub fn policy_changed(&self, change: PolicyChange); }
```

  A parked poll registers `LogInterest::Principal(its principal)`, `LogInterest::Part(p)` per part route (already), and one `LogInterest::Policy` if it has object routes (replacing `LogInterest::Access`, which existed for the same reason). `Principals` wakes polls of those principals, `Parts` wakes polls with a route over those parts, `Any` wakes all. A spurious wake re-judges and parks again; waking too much is harmless.
- **Who feeds it: one hive-level producer into the store's wake bus** (a cloneable `PolicyWake` handle over `policy_changed`), not a task per peer. Three call sites:
  1. the **keyhive driver** (more exactly the executor's commit observer, since the executor commits certificates, including founding ones), after a commit that added certificates: `Principals(audiences)`;
  2. **declare and undeclare**: `Parts`;
  3. the **group-part worker**, when a part becomes `ready` (`UnknownPart` to served): `Parts`.

  **Evaluated against the worker feeding everything.** The worker only learns of a certificate after it reaches the job, so worker-fed principal wakes would delay every grant by the worker's lag and make worker health a liveness dependency for grants that involve no membership at all; and it would have to re-read the certificates to find the audiences the committer already holds. The committer knows the audiences at commit, the declarer knows the parts, and only the worker knows readiness, so each feeds what it alone knows, at the earliest moment. **Recommendation: the three-way split.** One caveat: `Principals(audiences)` is exact for a direct grant but not for a grant to a *group* audience, whose members' standing changes without their ids appearing in the certificate. Those parked polls wake at the poll's hold deadline instead of immediately (a bounded delay, never a missed grant); the committer may pass `Any` when a batch added a delegation to an audience it cannot show is an individual, trading wakes for promptness. Operator's call.
- **Size of the big_automata change.** About 250 references to access across about 25 files in `big_automata` and `big_automata_sqlite`:
  - *New:* the `AccessPolicy` trait, `Verdict`, `PolicyChange`, `LogInterest::{Principal, Policy}`: about 120 lines; a test policy for the memory store and conformance suite (`grant`/`deny` as a settable map): about 80.
  - *Rewritten:* `read_authorized`, `part_summaries`, `bucket_list`, `bucket_leaves`, `readable_obj_states` and the replay `admission` call the policy instead of joining `big_automata_access` (`serve.rs`, `read.rs`, the memory store): about 300 lines changed, `object_verdicts` returning `(object, part)` pairs and filtering by verdict.
  - *Removed:* `LogKey::Access`, `LogEntry::Access`, `access_changes` and the access part of the dirt counts (a wire change to `PartSummary`), the `grant`/`revoke` write APIs, `memory/access.rs`, the access table and its queries (`access_permits`, `access_rev`, `all_access_rows`) with a migration dropping the table, and the access arms of the oracle and the laws (`oracle.rs`, `laws.rs`, `laws/*`, about 80 references) and of the peer sim scenarios and replay tests (about 60). Net deletion, perhaps 800 to 1,200 lines.
  - *Then:* re-bless `public-api.txt` of `big_automata`, `big_automata_sqlite` and `big_hive` (`cargo x guardrails api --all --check`), and a wire-version note because `PartSummary` changes.
  - In all, about **1,500 to 2,000 lines touched, mostly deletion**, one to two days, and it is independent of the walker kit so it can land first.

### 7. How the group-part worker uses it (membership only)

**Keys and sources.** Key = declared part. Sources: `Keyline` (certificates by `seq`) and `Trees` (the local arrivals part by rev). The `declared` row holds `keyline_through`, `trees_through`, the declaration-time heads, `ready`, and the fan-out resume columns `(resume_seq, resume_after)`. `PartitionState::{Backfilling, Rescanning, Ready}` becomes `ready` plus `caught_up(part)`; there is no threshold `T` and no `Rescanning`. Declaring inserts the row at `(0, 0)`; restart `track`s every row at its stored values; **backfill is the same code as incremental, from 0** (decided).

**A job** is (part, hints in `(from, through]` of one source), computed concurrently on read connections:

- *Keyline job.* For the certificates in the range find the candidate documents (positive reach, decision 5), evaluate effective standing for each, and produce the membership rows to add and remove for the part, and the same for its frontier part. Where candidates exceed the row budget the job returns `job_partial`, stores `(resume_seq, resume_after)` in the part's row with its write, and runs again; the resume is the consumer's, outside the kit, because it is not a stamped position.
- *Trees job.* For the arrivals in the range, one effective-standing probe per arrived tree decides membership. A tombstone removes the document's rows in every part (idempotent).
- A job for a part undeclared meanwhile is dropped: the batch write's `UPDATE ... WHERE part = P` affecting no row rolls that job's rows back out of the transaction.
- **The write** is a batch of completed jobs in one transaction, bounded in rows, carrying each part's new position.

**Two payload families, and the pre-creation race.** For a held document `D` there are three objects: the tree object `T_D` (sedimentree heads payload, written with the tree: `SedimentreeStore::apply_batch` for remote content, the executor plan for a local write), the arrival marker `M_D` (written with `T_D`, decision 3), and the frontier `F_D` (automerge heads). **`F_D`'s payload is written in a different, later transaction** for remote content: the Document machine hydrates after the tree lands and commits a frontier-only plan (`Command::PublishFrontier`, executor module docs). For a local write it is the same transaction as the tree. It may also *never* be written: a relay does not materialize, an unreadable document is never hydrated, a blocked one is not published, an out-of-scope one is refused.

| Object | Part | Rows | Payload exists when the worker writes |
|---|---|---|---|
| `T_D` | `P` | membership | always: the worker acts on arrival |
| `F_D` | `frontier_part(P)` | membership (decided: no access of any kind, executor law 6) | not necessarily: the membership is created **pending** (ADR 060: no log row, no bucket entry) and goes live in the transaction that writes `F_D`'s payload |

**Pre-creation follows the heads scope** (decided): the worker creates `F_D`'s pending membership in exactly the parts the hive's heads scope admits (`GroupScope`; after the design note, `Declared`), the same filter the executor applies when it writes a frontier. A node that declares parts but publishes no frontiers (a relay on the default scope) pre-creates rows that never go live: a row each, no log entry; narrowing the heads scope is how it opts out, and the lag gauge should count pending frontier rows.

Interleavings, every one of which must end in `member(F_D, frontier_part(P)) <=> member(T_D, P) && admitted(P)`:

1. **Worker before frontier.** The worker adds `T_D` in `P` and pending `F_D` in `frontier_part(P)`. The frontier plan commits later; the part store makes the pending membership live in *that* transaction, stamped once, so a follower sees the frontier atomically with its payload. The executor's own copy of `like`'s parts is an idempotent re-add.
2. **Frontier before worker.** The frontier commits with the document's then-current parts, which do not yet include `P`. The worker later adds `T_D` and `F_D`; `F_D` has a payload, so it is live and stamped at that batch.
3. **Local write of a new document.** The executor writes tree, marker, frontier and the plan's group-part rows in one transaction, so the frontier joins `like`'s parts there (law 6). The worker later finds them present.
4. **Revocation.** A job removes `T_D` from `P` and `F_D` from `frontier_part(P)` in one batch. A pending removal writes no tombstone; a live one does. A frontier plan racing it reads `like`'s parts inside its own transaction, so it sees the removal or is removed by it. The worker never drops a payload, so executor law 2 is unreachable from it.
5. **The frontier never lands.** The pending row stays and is removed by the same revocation path.
6. **A job overtaken by `undeclare`** is dropped as above; `align_heads` retracts frontiers through ordinary removals, idempotent against the worker's.

**Two writers of frontier membership** (decided): the executor at payload time and the worker from effective standing, convergent by one function (`T_D`'s parts intersected with the admitted set) and pinned by a structural law. The executor's write stays because it keeps ADR 063 decision 1's atomicity for new documents (interleaving 3).

**Per-part cursors and readiness.** `considered_through` per (part, source) is `Cohorts`' position. A new part walks both sources from 0: the Trees walk enumerates every held document once (this alone derives every membership); the Keyline walk covers anything an arrival missed. Doing both is redundant, the price of one mechanism (decided); a cheaper start is deferred. `ready` is the one-way flag decision 6 reads.

**Cross-lane note.** The access feed (`stack/automata-103-access-feed`) writes each subject's whole access set inline in the admission transaction, with the same unbounded fan-out as the inline small delta, in a different place. It does not use certificate `seq` and is untouched here; a candidate for the same chunked treatment later.

### 8. Testing

The lesson of ADR 069 is that tests share their author's blind spots; each item below names the oracle or the fake that is *less* forgiving than the code.

**Machine laws, by proptest, over generated histories.** For `Walk` and `Cohorts` the generator produces: source histories (appends of 1 to n items, with seq gaps, and a final head); adversarial paging (page boundaries drawn anywhere the contract allows: any `through` in `(after, head]`, empty pages that advance `through`, a page re-served after a failure or a cancel); completion order (a permutation of the outstanding reads and jobs at every step, with failures and partials interleaved); write outcomes (commit, fail, and commit-then-lost-reply); and a **crash at every commit boundary** (drop the machine and the held intents, rebuild from the durable position(s)). A shrinker reduces to the smallest failing history.

**Against a reference oracle** (serial, in order, no concurrency, applies each item to a model state): after every step and at quiescence, (1) every item's effect is applied at least once and the final state equals the oracle's (idempotent at-least-once; effect application is counted per committed batch, and a crash may repeat a batch); (2) **the durable position never passes an unprocessed item**: for the durable position `d`, every item `<= d` has its effect in the *committed* model state; (3) the durable position is monotonic across crashes; (4) `caught_up` holds exactly when every position is at the head and nothing is owed; (5) bounds: pages outstanding `<= window`, jobs running `<= max_jobs`, one job per key running, held rows `<= 2 x batch.max_rows`.

**Cohort laws.** A key joins a walk only at the walk's issue position and **never skips an item** (every item after the key's position at join appears in a job for that key). A new key backfilling from zero while the live walk advances through generated appends **converges** (it joins, and its position equals the live position at quiescence) under the fair rotation. Two keys with equal positions are one group; settling onto another group's position never loses a hint.

**The hint law.** For the consumer's state `S` and any source history: the final `S` after any interleaving, any duplicate delivery (re-served pages, repeated hints, replay after a crash) and any merge of pending hints equals `f(final source state)`, where `f` is a one-shot recompute from the final source. This is the law that justifies merging and at-least-once; it is checked for the machine with a toy consumer and for the group-part worker with the real one.

**A Quint model of `Walk`** with conformance traces, as the Document machine has (`document/spec/document.qnt`, exported graphs, a conformance test replaying every edge against the Rust machine; the `quint` and TLC tooling is in the dev shell). Configurations small enough to export: two keys, three pages, window 2, one failure, one crash. The model states the watermark, the per-key order and the batch invariant and lets TLC explore the whole graph.

**Strict fakes.** The source fake may repeat pages and split them anywhere its contract allows, and answers `through < head` for a short page; a fake is more lenient than the real source in no direction. The same **source contract suite** runs against the fake and the real implementations (the Keyline `certificates_after` query, the part-store `RevStream` over the arrivals part), so a fake cannot drift (ADR 069 decision 2). The write fake fails and half-succeeds (commit then lose the reply) at every statement. Deterministic simulation for crash and restart: ADR 069's machine simulations (`durable_outbox/sim`, `sync/peer/sim`) run the machine with the clock and the calls injected. I could not find a crate named `sim_rs` in this tree; if the operator means a different simulator, the machine's inputs and commands are the whole interface and it plugs in unchanged.

**The group-part worker oracle.** A naive recompute from the final state: after quiescing, `member(T_D, P)` iff `D` is held and `effective_power(D, P) >= Relay` and `P` is declared; `member(F_D, frontier_part(P))` iff `member(T_D, P)` and the heads scope admits `P`, live iff `F_D` has a payload; no access row exists anywhere (the table is gone). The generators cover **delegation chains** (depth 1 to 5, through groups, with attenuation), **revocations** (of the leaf, of a mid-chain delegation, of an issuer), **disputes** (concurrent revocations, so `keyline_live` is exercised), **payload arrivals in both orders** (before and after the standing exists, and after a revocation), **frontier pre-creation** (frontier before the worker, after it, and never), declare and undeclare mid-run, and a row budget, page limit and cohort size shrunk to 1 so every boundary falls inside a fan-out. Faults fail a batch at every statement and assert no position ran ahead of its rows.

**Policy and serving.** The verdict is a function of `(declared, ready, effective power)`; `Denied` and `UnknownPart` keep the cursor and a later grant returns the backlog; **every** authorized path consults the policy (planted bug: one path that reads members only); `policy_changed` wakes exactly the parked polls whose verdict could change, and a spurious wake changes nothing; after a revocation commits, the first round answers `Denied` while the stale membership is still present (the lag the ADR accepts, pinned so it cannot silently widen).

**Keyline.** `seq` strictly increases for new rows, a duplicate keeps its `seq`, a rolled-back batch leaves `next_seq`, a concurrent reader sees a prefix, and `last_revocation` is the maximum revocation `seq`.

**Planted bugs** (each must be caught by a named test): a watermark that passes an unsettled slot; a position written outside the batch's transaction; a key joining a walk at its durable instead of its issue position; a pending hint dropped on merge; a batch settled before its commit; an authorized path that skips the policy.

**Gates.** Deterministic counts (rows per batch at most the budget; policy lookups per round at most one per `(principal, part)`) in CI; timings by hand in the bench.

## Decided and open

**Decided by the lead (2026-11-29), recorded:** amend ADR 008; a `seq` per certificate, with gaps; one marker object per tree; cohort chunks; backfill both sources from zero; two convergent writers of frontier membership, pinned by a law; pre-creating frontier membership follows the heads scope, not a new flag. **Decided by the operator:** no access rows for the automerge-heads part; **the walker is concurrent** (`max_in_flight = 1` withdrawn, `WatermarkMachine` folded in); **access is an `AccessPolicy` and access rows are dropped**, with eventual revocation accepted.

**Open, for the operator:**
1. **The policy wake split.** Recommended: the three-way split of decision 6 (committer, declarer, worker on ready). Open sub-question: for a grant to a group audience, accept the bounded delay to the poll's hold deadline, or have the committer send `Any` when it cannot show an audience is an individual?
2. **Is `Drive` (4c) wanted now,** or should the group-part worker hand-roll its loop first and extract it when a second consumer repeats it (ADR 062's rule)? `Walk` and `Cohorts` are needed either way. Recommended: `Walk` and `Cohorts` first, hand-rolled worker loop on `kit::calls`.
3. **Where `ready` is judged:** a durable one-way flag (as written) or recomputed from positions against the declaration-time heads at each verdict. The flag is cheaper; the recompute cannot disagree with the positions. Recommended: the flag, with a law that it implies the positions.

## Implementation plan

Order is by dependency, and by what can be proven alone.

1. **The access policy in big_automata** (`big_automata`, `big_automata_sqlite`): the trait, `Verdict`, `PolicyChange`, the new interests, every authorized path on the policy, removal of access rows, `access_changes` and the table, the oracle and law rewrite, the API bless. About 1,500 to 2,000 lines touched, mostly deletion. Independent of everything below; lands first because it removes surface the rest would otherwise carry.
2. **Keyline `seq`** (`src/keyline_sqlite`): migration 003, `write.rs` binds it, a `certificates_after(seq, limit)` page query and `last_revocation()` (`sqlite/queries/*.sql`, `cargo x sql gen`), the suite laws. About 150 lines plus SQL; API bless.
3. **`Walk` and `Cohorts`** (`src/big_automata/kit/walk.rs`, `walk/{tests,oracle,sim}.rs`, `walk/spec/walk.qnt` with `walk.py` and a conformance test): about 450 and 120 lines of machine over `WatermarkMachine` and `KeyedScheduler`; about 900 lines of generators, oracle, simulation and model. No big_hive yet; builds for `wasm32-unknown-unknown`.
4. **The local arrivals part** (`executor.rs`, `sedimentree/write.rs`, `facade.rs`): marker at both write sites, a `RevStream` accessor, laws. About 150 lines.
5. **The group-part backend** (a `group_parts` module in `src/big_hive`, a migration for the `declared` columns): the two job implementations over effective standing, `declare`/`undeclare`/`declared()`, the batch write, the big_hive `AccessPolicy`, the wake producer at its three sites, wired into the Hub's loop on `Walk` and `Cohorts`. About 800 to 1,100 lines plus the oracle and generators of decision 8.
6. **Frontier pre-creation and the structural laws** (heads-scope filter, pending writes, the interleaving tests). About 150 lines.
7. **The bench** (`keyhive_driver/tests/costs.rs` as in the design note, plus page limit, window, `max_jobs`, batch rows, `max_declared`): sets the `Config` defaults. Count gates in CI, timings by hand.
8. Delete the old group-part worker, then the walker files with their last user.

## Consequences

- One mechanism for incremental work and backfill; the initial-scan path and the large-delta threshold disappear.
- Compute is concurrent and writes are batched behind the one writer; the durable position never passes an unwritten effect, because a job settles only after its batch commits.
- No cursor state outside the consumer's rows, so the duplicate-watermark class cannot occur; per-key progress is the consumer's table and the kit imposes no schema.
- Access is judged live in the page's snapshot and no longer stored: the worker's job is membership alone, a revoked principal is denied from the first round after the commit, and the cost is a policy lookup per `(principal, part)` per round and a wire change to `PartSummary`.
- Revocation exposure during the worker's lag is bounded to ids and sedimentree heads (membership).
- Frontier membership has two writers, held together by one structural law.
- Keyline gains a column and a migration; certificates are never pruned, which is now load-bearing for cursors.

## Deferred

- A pause between batches and a cap on the worker's share of the writer, until the bench shows foreground p99 inflation.
- A cheaper backfill start (Keyline cursor at the head after a one-query seed).
- Porting datum-set's tag backfill (needs a stamped source), and its frontier loop onto `Walk`.
- Bounding the peers feed's channel.
- Whether the access feed (lane 103) should be chunked the same way.
- **The datum store's lost history.** Version history with authors, the local-write filter and a typed event diff existed in the facet store and not in `DatumStoreHandle`. Whether the cabinet should offer them is a cabinet decision; this ADR only records the loss.

## Review notes

These are critique, not decisions.

- **Concurrent jobs against one writer need the backpressure rule to be real.** Compute that outruns the writer holds intents in memory; the `2 x batch.max_rows` stop is what bounds it, and it is the first thing the simulation should try to break.
- **The merge of pending hints is only sound under the hint rule.** A consumer whose job depends on the *individual* hint (not on current state) must not use the merging scheduler; the machine cannot check this, so the law in decision 8 is the guard.
- **Joining a walk at its issue position can starve a backfill under sustained appends.** It converges only if the live walk goes idle or the backfill is faster; a burst workload needs the bench, and a fallback is to pause the live walk's read-ahead while a backfill is within `window` pages.
- **`ready` as a one-way flag** means a part declared, ready, and then far behind (after a restore) still serves. That is the accepted eventual model; the lag gauge is how it is seen.
- **Policy lookups on the serving hot path** add a Keyline lookup per `(principal, part)` per round. One statement, but it needs the count gate.
- **The marker object is a third derived object per document** (`T`, `M`, `F`); the doc comment at the write site has to state the re-stamp rule.
- **Pending frontier rows on a relay** are real rows for objects that never exist, for as long as the part stays declared under a heads scope that admits it.
- **Wire change.** Dropping `access_changes` changes `PartSummary` on the wire; peers on the old version must be refused cleanly, which the generation/version handshake of ADR 061 should cover but has not been checked here.
