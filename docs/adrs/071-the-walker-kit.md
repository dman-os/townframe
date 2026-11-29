# ADR 071: The walker kit: a walk over a source, per-key progress as consumer state, certificates as hints

**Status:** Proposed. For operator review: the two open decisions are at the end of "Decided and open". It **amends** [ADR 008](008-delta-walker.md): decisions 3, 4 and 7 (the `DeltaWalker`, delivery and progress state) are superseded, the rest is left to ADRs 061 to 065, which already replaced it. Revised 2026-11-29 after operator review (state split, multi-source research, optional loop, revocations as hints).

**Related:** [ADR 061](061-big-automata-one-stamped-log.md) (the stamped log is the cursor),
[ADR 062](062-big-automata-machines-and-drivers.md) (sans-IO machines and drivers, law 9),
[ADR 063](063-the-frontier-part-store.md) (the frontier scope; decision 5 deferred a "small `Follower`"),
[ADR 060](060-big-automata-membership-is-not-authorship.md) (pending membership, replay),
[ADR 065](065-big-hive-storage-and-the-write-model.md) (what a revoked reader keeps),
[ADR 069](069-verification-strategy-for-big-automata-and-big-hive.md) (laws, oracle, simulation),
[ADR 013](013-keyhive-access-delta-stream.md) (the access stream the group-part path no longer uses).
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
- Keys that sit at the same position share one walk: the page is read once and one transaction applies the effect to all of them (a cohort). A newly declared key starts at 0, forms its own cohort, and **merges into the live cohort when its position equals the live one**. At steady state there is one cohort per source however many keys exist.
- A chunk is one transaction: read the page, recompute the effect from current state for each key, write the keys' positions. A crash loses at most that chunk and a re-run is idempotent.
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

So a cursor is **always the consumer's to persist and never the walk's**, a walk may start at the head, and acknowledging up to the head is legal without reading a page. The level-triggered consumer then costs one comparison and no I/O (4a).

## Decision

### 1. This amends ADR 008; it does not supersede it (decided)

Superseded: decision 3 (`DeltaWalker`), decision 4 (at-least-once, with the optional shared transaction), decision 7 (`ConsumerProgress`, `WatermarkBook`, `DeltaWalkerStateRepo`), migration step 6. Replaced by: cursors live **with the effect rows, in the effect's transaction** (exactly-once is the only mode), and the kit below. Decisions 1, 2, 5, 6, 8 to 11 of 008 stand as reshaped by ADRs 061 and 063 to 065; marking all of 008 superseded would be false about them. The old walker files stay until the last user is ported (the group-part worker first), then are deleted with their state tables.

### 2. Keyline's certificates get a sequence (decided: per certificate, with gaps)

A `seq INTEGER NOT NULL` on `keyline_certificates` (migration 003), a unique index, and `next_seq` and `last_revocation` columns on `keyline_meta`. The column is sufficient; no log table.

- **Per certificate, not per transaction.** `keyline_meta.version` moves once per transaction however many certificates it adds, so using it as the cursor would let a page never split a transaction, and a founding batch can add every certificate of an organisation.
- **Assigned in the insert.** `insert_in` (`keyline_sqlite/write.rs`) already writes the batch as multi-row `INSERT ... ON CONFLICT DO NOTHING`. It reads `next_seq` once, binds `base + ordinal` as one more column per row, and sets `next_seq = base + batch.len()`. A duplicate keeps its original `seq` and wastes its ordinal. **A cursor compares, it never counts**: gaps are legal.
- **Visible seqs are a prefix.** SQLite has one writer, so commit order is `seq` order and a reader sees every `seq` up to some value and none above. This is what makes `seq > cursor` a correct resume; it is a law of the column. A backend with concurrent writers would need a visibility bound.
- **Revocations share the sequence**, and `keyline_meta.last_revocation` is maintained in the same insert (for diagnostics and the lag gauge; decision 7 does not need it).
- **A page** is `WHERE seq > :after ORDER BY seq LIMIT :n`. A covering index (`seq, kind, subject, audience, revoke`) avoids a primary-key lookup per row; the bench decides. The migration backfills existing rows in `(kind, digest)` order, which is not history and is harmless since nothing holds a cursor yet.
- **No retention.** Certificates are the source of truth and are never pruned, so no reader registry pins anything and no cursor can fall behind a floor (critique 6). That is now load-bearing.

### 3. Local arrivals: a stamped local part, one marker object per tree (decided)

The equivalent of `/seds`: a **local part** of the part store in a scope nobody is granted (the `frontier_part` precedent, ADR 063 decision 2), joined in the transaction that writes the tree, tailed with a `RevStream`.

Joining the tree object itself would not do: the part store re-stamps an object's member rows on every payload change (ADR 061), so every write to a hot document would be an arrival and a worker transaction. The worker needs *first arrival* and *removal*. So the part's member is a **marker object** per tree (`arrival_obj(tree)`, constant payload), and the part store's own rules do the rest: re-writing a held payload and re-adding a live member stamp nothing, so the marker stamps once, in the transaction that first writes the tree, and again only on a tombstone.

- Written at both sites that write a tree's payload: the executor's `write_parts` (local plan) and `SedimentreeStore::apply_batch` (remote ingest), so no tree exists without its marker.
- The source's head is the **part's own latest member-row rev**, not the store's latest rev (which moves on every write and would keep every key lagging).
- Rejected: the tree object as member (above); a `big_hive_arrivals(seq, obj)` table (a second mechanism where the part store's log already is); scanning payloads by key (no position survives a drop).

### 4. The kit: three pieces, each usable without the others

All in `big_automata::kit::walk`, on `Pos = u64` (a Keyline `seq`, a part-store `Rev`). Nothing here owns a table, reads a source, or knows an item.

**4a. `Walk`: the walker. One source, one cursor, no keys.** It owns the walk: pages, its source cursor, acknowledgement.

```rust
pub type Pos = u64;

pub struct Config { pub limit: NonZeroUsize, pub min_backoff: Duration, pub max_backoff: Duration }

pub struct Walk { /* sans-IO */ }

impl Walk {
    /// Fresh (`Start::At(0)`), resumed from the consumer's durable cursor (`Start::At(c)`), or
    /// from the head (`Start::Head`: the first `head` call sets the cursor, so nothing replays).
    pub fn new(start: Start, config: Config) -> Self;
    /// The source's head moved. Monotone; a lower head is a bug.
    pub fn head(&mut self, head: Pos);
    /// At most one read is outstanding, and none while a page awaits its ack.
    pub fn flush(&mut self, now: Instant, out: &mut Vec<Read>);
    /// The read answered: it covered `(after, through]`. A short page reports the head it saw.
    pub fn page(&mut self, call: CallId, page: Page);
    pub fn failed(&mut self, call: CallId, now: Instant);   // backoff, retry; anything else panics
    /// The consumer's effect through `through` is committed (in the consumer's transaction, with
    /// its own cursor columns). May be partial: `after < through <= page.through`. With no read
    /// outstanding it may go straight to the head, skipping the items: that is the whole cost of
    /// a consumer that only wants to know "something moved".
    pub fn ack(&mut self, through: Pos);
    pub fn cursor(&self) -> Pos;
    pub fn caught_up(&self) -> bool;                        // cursor >= head
    pub fn next_due(&self) -> Option<Instant>;
}

pub struct Read { pub call: CallId, pub after: Pos, pub limit: NonZeroUsize }
pub struct Page { pub through: Pos }
pub enum Start { At(Pos), Head }
```

**A cursorless walk is the same type, used less.** The walk never persists anything: the consumer decides whether `cursor()` is written down. A level-triggered consumer (the old `FacetStoreHandle`, `DatumStoreHandle`) does `Walk::new(Start::Head, ..)`, then reads its state (head first, then state, so a write in between is redelivered and harmless), and on each `head` move calls `ack(head)` and reloads. No page is read, no row is written, and there is no mode. The cursor, the page and the persisted position are three separable things; a consumer takes the ones it needs.

The page's items never enter the machine: the driver hands them to the consumer. A page stays outstanding until `ack`, so the walk holds one page's worth of position and nothing else. The partial `ack` is how fan-out works: the consumer acks through the last certificate it fully considered and resumes inside the next one from its own columns.

**4b. `Cohorts<K>`: optional per-key state.** The index of "which keys sit where" for a consumer with many keys. It has no storage and no I/O; the consumer's rows are the truth and this is rebuilt from them at boot. It is state, not a walker, and nothing in `Walk` refers to it.

```rust
pub struct Cohorts<K: Ord + Clone> { /* positions grouped by position */ }

impl<K: Ord + Clone> Cohorts<K> {
    pub fn track(&mut self, key: K, at: Pos);          // declare (0) or resume (durable value)
    pub fn untrack(&mut self, key: &K);
    pub fn advance(&mut self, keys: &[K], to: Pos);    // after the consumer's transaction committed
    pub fn position(&self, key: &K) -> Option<Pos>;
    pub fn caught_up(&self, key: &K, head: Pos) -> bool;
    /// The lagging cohorts, lowest position first, each capped at `max_keys`.
    pub fn lagging(&self, head: Pos, max_keys: usize) -> impl Iterator<Item = (Pos, &[K])>;
}
```

Keys that reach equal positions are one cohort by construction: that is the merge. A consumer with one cursor (peers, blob permissions) never touches it.

**4c. `drive`: an optional loop.** A helper for the shape "several sources, many keys, effects in the single SQLite writer", over `kit::calls` and `KeyedScheduler`.

```rust
pub trait Backend<K, S> {
    /// One transaction: read the page of `source` after `after`, apply the effect for every key
    /// of the cohort from current state, write each key's position. Returns what was committed.
    fn chunk(&self, source: S, after: Pos, keys: &[K], limit: NonZeroUsize)
        -> impl Future<Output = Result<Committed, Failed>>;
    fn head(&self, source: S) -> impl Future<Output = Pos>;
}
pub struct Committed { pub through: Pos }

pub struct Drive<K, S> { /* one Cohorts and walks per source, a KeyedScheduler, a Pool */ }
```

`Drive` owns one `Walk` per live cohort of each source, merges them when positions meet (4b), runs at most `max_in_flight` chunks (default **1**: the work is behind the one writer, and a second chunk only queues and raises foreground latency; decided), serves lagging cohorts round robin so a large backfill advances one chunk per round and never starves the live cohort, retries a `Failed` chunk with backoff through `KeyedScheduler`, and waits on heads only through `Pool::drive` (law 9). Its one public type besides the trait is the machine's input/output surface (`track`, `untrack`, `head`, `flush`).

**It is optional, and a hand-rolled loop is first-class.** `Walk` and `Cohorts` are plain values; a consumer drives them from its own `select!`, with `Pool` and `Aborts` from `kit::calls`, exactly as the Hub and the outbox drive their machines. Nothing in `Walk` or `Cohorts` imports `Drive`.

How each old site maps:

| Site | Pieces | Honest fit |
|---|---|---|
| Group-part worker (new) | `Cohorts` + `Walk` per cohort + `Drive` | The shape `Drive` is for. |
| Peers access feed | one `Walk`, hand-rolled loop | Fits. Its delta is a hint, so `ack` on hand-off to the actor is correct and now stated; its channel should be bounded, which is its own change. The actor's multi-input `select!` stays hand-rolled and is not `Drive`. |
| Blob permissions | one `Walk`, hand-rolled loop | Fits the walk. Its per-inventory recompute on a group delta wants a per-inventory position and a bounded chunk, which is `Cohorts` with the inventory as key; it would not use `Drive` (serial, small). |
| Datum-set frontier | `Walk` for the source cursor, then its own loop | The per-document supersession, parking and wake races are per-item work. That stays on `RevStream` + `WatermarkMachine` + `KeyedScheduler` as the Hub does. `Drive` does not fit and is not offered. |
| Datum-set tag backfill | does **not** fit | Positions are `u64` stamps. Its source is a scan in document-id order with no stamp, so it would need an entries `seq` first. Said plainly rather than forced. |
| `FacetStoreHandle` projection (legacy) | `Walk` at `Start::Head`, hand-rolled | Cursorless and level-triggered: wake, `reload`. The walk is nearly free. |
| Plugs config events (legacy) | per-key state, not a walk cursor | It refolds history from the seed on every open; what it wants is one row, the last applied heads, which is consumer state (4b's argument, with one key). |
| `DatumStoreHandle` (big_cabinet) | none | Its walk is a long-poll cursor inside the Docs protocol, in memory, behind a service boundary. The kit does not apply and is not needed; it is the same pattern as `Start::Head`. |
| Hub | none | Already on `WatermarkMachine`; untouched. |

### 5. Certificates are hints; jobs read the current Keyline, effective not positive (decided)

A certificate in the walk says "something about subject S and audience A changed". It is **not** the thing applied. When a chunk runs it recomputes each affected row from the Keyline as it stands in that transaction, so the result is current whatever order or lateness the hints arrived in, and running a chunk twice, or after later certificates committed, ends in the same rows.

**Correction to the design note.** `keyline_reach` is stratum 1, *positive* reach with every revocation ignored and append-only ("nothing is ever deleted"). Membership and access must use **effective** standing: `is_disputed(subject)` picks `keyline_reach` for an undisputed subject and `keyline_live` for a disputed one (`keyline_sqlite/read.rs`, `Question::EffectivePower`; the hive's own `KeylinePolicy` uses it for the same reason: "Revocations count"). So: `member(T_D, P)` iff held and `effective_power(D, P) >= Relay`; `access(P, X)` iff `effective_power(P, X) >= Relay`. In a set-based chunk the candidate rows come from positive reach (a superset, and never missing a revoked row, since reach is append-only) and each is filtered by the one-statement effective test. This also settles which documents a revocation affects: those with a positive-reach row to the revoked delegation's subject, whose recompute may now drop them. The cut path is *not* gone from reach.

**The remaining lag** is only between a revocation committing and its chunk running, during which the part's rows still show the past. Two things are exposed, and they differ.

**Membership during the lag.** A stale member lists a document whose fetch is refused anyway: `KeylinePolicy::authorize_fetch` (the subduction `StoragePolicy`) checks the requestor's *effective* standing over the document **live, per fetch**. What the stale listing leaks is the document's object id and its **sedimentree heads** payload, and only to a peer that could already read the part. Never content: ciphertext does not travel without the fetch, and the fetch is refused. Frontier objects are in a scope nobody is served. So stale membership needs no gate; it is bounded exposure of ids and heads for the lag.

**Access during the lag.** Access rows are what authorize a part read, so a revoked peer keeps its row until the chunk runs, and during the lag it still receives the part's listing and any *new* rows (new ids and heads). Two ways to close it:

- **A. Live standing check at serve time (recommended).** The responder authorizes a part read by the peer's access row **and** a live check of `effective_power(P, peer) >= Relay` in the same read snapshot: one statement (`is_disputed` folded into `CASE` over `keyline_reach`/`keyline_live`, both point lookups on the primary key), once per part route per round, not per row. It can only deny, never grant, so a not-yet-granted peer is still waiting on the worker (liveness only). It does not depend on the worker being healthy: a stalled worker leaves no revoked peer served. Parts that are not group parts have no opinion (rows decide).
- **B. A serving gate** (`keyline_through(P) >= last_revocation`, refuse until the worker has considered every revocation). It needs the same hook, answers per part instead of per peer, and makes every revocation an outage for **every** declared part, including ones it cannot touch, and its safety is only as good as the worker's liveness.

**Recommendation: A, and drop the gate.** The hook A needs: big_automata's authorized reads decide access in four SQL sites in `big_automata_sqlite` (`serve.rs`: `permits`, `part_verdicts`, `object_verdicts`; `read.rs`: the readable-rows join) over the `big_automata_access` table, and `big_automata` has the `PartStoreServe` trait with a memory implementation. The change: a small trait in `big_automata` (`Standing`: `fn denies(&self, x, principal, parts) -> Vec<bool>`, default none), a `SqlitePartStore::with_standing`, a post-filter in those sites (object routes need `(object, part)` pairs instead of `DISTINCT object`), a memory-store implementation, and a conformance law "a principal with a stale access row and no live standing is denied on **every** authorized read path". About **250 to 350 lines** across `big_automata` and `big_automata_sqlite`, a public-API bless, and about 60 lines in big_hive (the implementation, over `SqliteKeyline`; `effective_power_in` takes an `Executor`, so a `QueryExecutor` variant, a few lines, in `keyline_sqlite`). The responder's other readers (`part_summaries`, bucket reads) share `permits` and so inherit it; the law is what proves that they all do.

Revocation of a *document* (as opposed to of access to the part) needs no hook at all: it is the membership case.

### 6. How the group-part worker uses it

**Keys and sources.** Key = declared part. Sources: `Keyline` (certificates by `seq`), `Trees` (the local arrivals part by rev). The `declared` row (design note section 1) holds `keyline_through`, `trees_through`, and the columns for fan-out resume `(resume_seq, resume_after)`. `PartitionState::{Backfilling, Rescanning, Ready}` becomes `caught_up(part)`; there is no threshold `T` and no `Rescanning`. Declaring a part inserts its row at `(0, 0)`; restart `track`s every row at its stored values; **backfill is the same code as incremental, from 0** (decided).

**A chunk** is one write transaction, bounded in rows by the page and a document-key range:

- *Keyline chunk, for a cohort of parts.* Read certificates `(after, after+limit]`; for each part find the candidate documents (from positive reach, decision 5), recompute `member`/frontier-member/`access` from effective standing; write the parts' positions. Where the candidates exceed the row budget, write up to it, store `(resume_seq, resume_after)`, and ack only through the previous certificate; the next chunk re-reads that certificate and continues after `resume_after`. The doc-key resume is the consumer's, outside the kit, because it is not a stamped position.
- *Trees chunk.* Read arrivals `(after, after+limit]`; for each arrived tree and each part of the cohort, one effective-standing probe decides the membership. A tombstone removes the document's rows in every part (idempotent).
- The position `UPDATE ... WHERE part = P` that affects no row (the part was undeclared) **rolls the chunk back**.

**Two payload families, and the pre-creation race.** For a held document `D` there are three objects: the tree object `T_D` (sedimentree heads payload, written with the tree: `SedimentreeStore::apply_batch` for remote content, the executor plan for a local write), the arrival marker `M_D` (written with `T_D`, decision 3), and the frontier `F_D` (automerge heads). **`F_D`'s payload is written in a different, later transaction** for remote content: the Document machine hydrates after the tree lands and commits a frontier-only plan (`Command::PublishFrontier`, executor module docs). For a local write it is the same transaction as the tree. It may also *never* be written: a relay does not materialize, an unreadable document is never hydrated, a blocked one is not published, an out-of-scope one is refused.

| Object | Part | Rows | Payload exists when the worker writes |
|---|---|---|---|
| `T_D` | `P` | membership; the **access rows of `P`** (per part, not per object) | always: the worker acts on arrival |
| `F_D` | `frontier_part(P)` | **membership only** (decided: no access rows, executor law 6, nobody is granted a frontier-scope part) | not necessarily: the membership is created **pending** (ADR 060: no log row, no bucket entry) and goes live in the transaction that writes `F_D`'s payload |

**Pre-creation follows the heads scope** (decided): the worker creates `F_D`'s pending membership in exactly the parts the hive's heads scope admits (`GroupScope`; after the design note, `Declared`), the same filter the executor applies when it writes a frontier. There is no new configuration flag. A node that declares parts but publishes no frontiers (a relay on the default scope) pre-creates rows that never go live: a row each, no log entry. Narrowing the heads scope is how such a node opts out, and the lag gauge should count pending frontier rows so the cost is visible.

Interleavings, every one of which must end in `member(F_D, frontier_part(P)) <=> member(T_D, P) && admitted(P)`:

1. **Worker before frontier.** The worker adds `T_D` in `P` and pending `F_D` in `frontier_part(P)`. The frontier plan commits later; the part store makes the pending membership live in *that* transaction, stamped once, so a follower of `P` sees the frontier atomically with its payload. The executor's own copy of `like`'s parts is an idempotent re-add.
2. **Frontier before worker.** The frontier commits with the document's then-current parts, which do not yet include `P`. The worker later adds `T_D` and `F_D`; `F_D` has a payload, so it is live and stamped at that chunk.
3. **Local write of a new document.** The executor writes tree, marker, frontier and the plan's group-part rows in one transaction, so the frontier joins `like`'s parts there (law 6). The worker later finds them present.
4. **Revocation.** The worker removes `T_D` from `P` and `F_D` from `frontier_part(P)` in one chunk. A pending removal writes no tombstone; a live one does. A frontier plan racing it reads `like`'s parts inside its own transaction, so it sees the removal or is removed by it. The worker never drops a payload, so executor law 2 (dropping a payload that is a live member of a part is a bug) is unreachable from it.
5. **The frontier never lands.** The pending row stays and is removed by the same revocation path.
6. **A stale chunk after `undeclare`** rolls back (above); `align_heads` retracts frontiers through ordinary removals, idempotent against the worker's.

**Two writers of frontier membership** (decided): the executor at payload time and the worker from effective standing. They are kept convergent by one function (`T_D`'s parts intersected with the admitted set) and pinned by a structural law. The executor's write stays because it keeps ADR 063 decision 1's atomicity for new documents (interleaving 3).

**Per-part cursors and readiness.** `considered_through` per (part, source) is `Cohorts`' position. A new part walks both sources from 0: the Trees walk enumerates every held document once (this alone derives every membership); the Keyline walk derives access and anything an arrival missed. Doing both is redundant, the price of one mechanism (decided); a cheaper start (Keyline at the head after a one-query access seed) is deferred until the bench shows cost proportional to history. `ready(P)` is `caught_up(P)`: both sources at their heads. It governs `declared()` and `Subject::Group` readiness, and nothing about serving, which decision 5 settled.

**Memory.** One page, one document-key range and one set of rows per chunk; the index holds `O(declared)` positions and one `CallId` per in-flight chunk.

**Cross-lane note.** The access feed (`stack/automata-103-access-feed`) writes each subject's whole access set inline in the admission transaction, with the same unbounded fan-out as the inline small delta, in a different place. It does not use certificate `seq` and is untouched here; a candidate for the same chunked treatment later.

### 7. Laws and tests (ADR 069 style: laws, naive oracle, simulation with crash points, planted bugs)

**`Walk`:** (1) the cursor only moves forward, only through an `ack` of a page it issued; (2) at most one read outstanding and none while a page awaits its ack; (3) no read is issued at or past the head; (4) a failed read changes no cursor and retries with backoff; (5) a partial ack inside a page is legal, one past it panics; (5a) `Start::Head` replays nothing: the first head sets the cursor, and an ack to the head with no read outstanding is legal and reads no page; (6) a machine rebuilt at the durable cursor at any step converges to the same final cursor, losing at most one page.

**`Cohorts`:** equal positions are one cohort; `advance` onto another cohort's position merges them; `lagging` is lowest-first and capped; `caught_up` is exactly `position >= head`; an untracked key's late advance is ignored.

**`Drive`:** at most `max_in_flight` chunks; one chunk per key; round robin (a lagging cohort is issued within one round of the lagging cohorts); a cancelled chunk's keys are busy until the driver confirms; every inline read goes through `Pool::drive` (the `OneTurn` fixture).

**Keyline:** `seq` strictly increases for new rows; a duplicate keeps its `seq`; a rolled-back batch leaves `next_seq`; a concurrent reader sees a prefix; `last_revocation` is the maximum revocation `seq`.

**Group-part backend (structural laws, since tests share their author's blind spots):** after the worker is idle, for every declared `P`: `member(T_D, P) <=> held(D) && effective(D, P) >= Relay`; `member(F_D, frontier_part(P)) <=> member(T_D, P) && admitted(P)`; `access(P, X) <=> effective(P, X) >= Relay`; no access row in a frontier part. Generated sequences of certificates (including revocations of a delegation two links above a held document and disputes), arrivals, removals, declares and undeclares, with limit, cohort cap and row budget shrunk to 1 so boundaries land mid-fan-out, are compared with a full-recompute oracle. Fault injection fails a chunk's transaction at every statement and asserts no position moved ahead of its rows. Each numbered interleaving is a deterministic test. **Serving:** a principal with a stale access row and no live standing is denied on every authorized path (planted bug: one path that reads rows only). Deterministic count gates (rows per chunk at most the budget), not timings.

## Decided and open

**Decided by the lead (2026-11-29), recorded:** amend ADR 008; a `seq` per certificate, with gaps; one marker object per tree; cohort chunks; `max_in_flight = 1`; backfill both sources from zero; two convergent writers of frontier membership, pinned by a law; pre-creating frontier membership follows the heads scope, not a new flag. **Decided by the operator:** no access rows for the automerge-heads part (local-only, executor law 6, membership only).

**Open, for the operator:**
1. **Access during the revocation lag: live standing check (A, recommended) or the serving gate (B)?** A needs the `Standing` hook in big_automata (about 250 to 350 lines, an API bless); B needs a hook too, outages every part per revocation, and relies on worker liveness.
2. **Is `drive` (4c) wanted now,** or should the group-part worker hand-roll its loop first and extract it when datum-set's backfill or a second consumer repeats it (the ADR 062 rule, "moves there once three drivers repeat it")? `Walk` and `Cohorts` are needed either way. Recommended: build `Walk` and `Cohorts` first and hand-roll the worker's loop on `kit::calls`; extract `Drive` only if a second user appears.

## Implementation plan

Order is by dependency and by what can be proven alone.

1. **Keyline `seq`** (`src/keyline_sqlite`): migration 003, `write.rs` binds it, a `certificates_after(seq, limit)` page query and a `last_revocation()` read (`sqlite/queries/*.sql`, `cargo x sql gen`), a `QueryExecutor` form of the effective-power read, the suite laws. About 150 lines plus SQL; API bless.
2. **`Walk` and `Cohorts`** (`src/big_automata/kit/walk.rs`, `walk/{tests,oracle,sim}.rs`): about 150 and 120 lines of machine, 500 of laws, oracle and simulation. No big_hive yet; builds for `wasm32-unknown-unknown`.
3. **The `Standing` hook** (`big_automata`, `big_automata_sqlite`), with its conformance law across all authorized read paths. About 300 lines. Independent of 1 and 2; can land first because it closes the revocation lag with or without the worker.
4. **The local arrivals part** (`executor.rs`, `sedimentree/write.rs`, `facade.rs`): marker at both write sites, a `RevStream` accessor, laws. About 150 lines.
5. **The group-part backend** (a `group_parts` module in `src/big_hive`, a migration for the `declared` columns): the two chunk implementations over effective standing, `declare`/`undeclare`/`declared()`, wired into the Hub's loop on `Walk` and `Cohorts`, and the big_hive `Standing` implementation. About 700 to 1,000 lines plus the generated-sequence tests and oracle.
6. **Frontier pre-creation and the structural laws** (heads-scope filter, the pending writes, the interleaving tests). About 150 lines.
7. **The bench** (`keyhive_driver/tests/costs.rs` as in the design note, plus chunk limit and cohort cap): sets `limit`, the row budget, `max_keys`, `max_declared`. Count gates in CI, timings by hand.
8. Delete the old group-part worker, then the walker files with their last user.

## Consequences

- One mechanism for incremental work and backfill; the initial-scan path and the large-delta threshold disappear.
- Exactly-once effects and cursors, because they share a transaction; no cursor state outside the consumer's rows, so the duplicate-watermark class cannot occur.
- Per-key progress is the consumer's table, so a consumer chooses its own schema and migrates it itself; the kit imposes none.
- Revocation exposure during the worker's lag is bounded to ids and sedimentree heads (membership) and, with decision 5A, nil for access.
- Frontier membership has two writers, held together by one structural law.
- Keyline gains a column and a migration; certificates are never pruned, which is now load-bearing for cursors.

## Deferred

- A pause between chunks and a cap on the worker's share of the writer, until the bench shows foreground p99 inflation.
- A cheaper backfill start (Keyline cursor at the head after an access seed).
- Porting datum-set's tag backfill (needs a stamped source), and per-item consumers onto `RevStream` + `WatermarkMachine` (ADR 063 decision 5).
- Bounding the peers feed's channel.
- **The datum store's lost history.** Version history with authors, the local-write filter and a typed event diff existed in the facet store and not in `DatumStoreHandle`. Whether the cabinet should offer them (a polled `versions(from, to)`) is a cabinet decision; this ADR only records the loss.
- Whether the access feed (lane 103) should be chunked the same way.

## Review notes

These are critique, not decisions.

- **The set-based effective filter is the part to bench first.** Candidates come from positive reach, which over-approximates for a disputed subject, and each candidate pays the `is_disputed` lookup. If disputed subjects are common the filter should batch them.
- **Live standing (5A) adds one lookup per part route per read round to every replay round.** It should be cheap, but it is on the serving hot path and needs a count gate.
- **The marker object is a third derived object per document** (`T`, `M`, `F`). It is the smallest thing that gives "first arrival" from the part store's idempotence, but a reader will ask why; the doc comment at the write site has to state the re-stamp rule.
- **Cohorts assume parts mostly share a position.** If declarations are staggered, backfill runs as many cohorts, one chunk each, and returns to one cohort when they reach the head together.
- **Pending frontier rows on a relay** are real rows for objects that never exist, for as long as the part stays declared under a heads scope that admits it.
