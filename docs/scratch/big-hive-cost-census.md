# big_hive cost census (item C12)

Status: measurement report (lane 124), not a decision; the design questions at the end are open.
Section 6 was reworked by lane 129, which fixed what it found there.
Owner: the automata lane (prod-readiness).
Updated: 2026-11-30 (section 6 re-measured by lane 129)
Scope: big_hive cost census: per individual, writes, group parts, re-grant, two-hive sync.

Taken in release on the stack at `aa20ea35` plus the census commits, on a shared host (other lanes
were building and running tests, so wall numbers are noisy upward; counts are exact). One test
process at a time (`-j 1`). CPU is `/proc/self/stat`, 10 ms resolution, so read it over bursts.
"Hold" is the time one SQLite write lease is held, permit acquired to lease dropped, and **includes
the wait of its statements in the worker queue** (see the sync section).

Classes: **G** genuine work, **D** a dumb thing (timer, sleep, fsync in a loop, lock across awaits),
**W** a design wrong turn, reported and not decided.

## Reproduce

```bash
S=<scratchpad dir>
# 1, 2, 3, 5, 6 (e2e/costs.rs); sizes are the BIG_HIVE_COSTS_* variables documented there
BIG_HIVE_COSTS_INDIVIDUALS=1,10,50 BIG_HIVE_COSTS_REVOCATIONS=1,10,50 \
BIG_HIVE_COSTS_CHANGES=1000 BIG_HIVE_COSTS_PART_DOCS=500 \
RUST_LOG_TEST="warn,big_hive=info" \
nix develop --command cargo nextest run --release -p big_hive -j 1 --no-capture \
  -E 'test(/e2e::costs::census/)' > $S/run.log 2>&1
deno run --allow-read x/instr-summary.ts $S/run.log     # phase timings and per-sample metrics
# 4 (group_parts/tests/costs.rs)
BIG_HIVE_COSTS_PART_DOCS=200,2000 BIG_HIVE_COSTS_PART_COUNT=1,10 BIG_HIVE_COSTS_CHUNKS=250,1000,4000 \
nix develop --command cargo nextest run --release -p big_hive -j 1 --no-capture \
  -E 'test(/group_parts::tests::costs::/)'
BIG_HIVE_COSTS_PART_DOCS=200 BIG_HIVE_COSTS_PART_COUNT=100 (same command)    # max_declared
# who takes the SQLite leases of the part sync (slow: a backtrace per 16th lease)
BIG_HIVE_COSTS_CALLERS=1 BIG_HIVE_COSTS_CHANGES=10 BIG_HIVE_COSTS_PART_DOCS=500 (the e2e command)
# section 6 knobs (instrumentation): BIG_HIVE_COSTS_POLL_MS (readiness poll, default 1),
# BIG_HIVE_COSTS_BACKOFF_MS=min,max (the content path's retry backoff, test default 20,200),
# BIG_HIVE_COSTS_WORKERS (the test SQLite runtime's workers, default 2); INSTR lines: part sync
# begin / member added / arrived, keyhive serve timing and keyhive ingest timing
# fsync / pwrite / futex counts of the write test (counts, not times)
strace -f -c -e trace=fsync,fdatasync,pwrite64,pread64,write,futex <test binary> \
  --exact e2e::costs::census_a_write_and_a_burst_on_one_document --nocapture
```

The `COST` and `INSTR` lines name every figure below. Instrumentation (own commit): the
`PREPARE_RESTARTS` counter in `keyhive_driver/hive.rs`, `INSTR keyhive encrypt|apply timing`,
`INSTR executor execute timing`, and `INSTR_WRITE_HOLD` in `sqlite_rs`.

## 1. Per individual (before any document)

Lane 130 split the heap by owner and removed the waste. Heap is the Rust heap of a *served*
individual (`census_an_individual_costs_this_much_before_it_holds_a_document`); the split is
`census_heap_of_an_individual_by_owner` (a live-allocation profile: every allocation's stack is
recorded against its address while 10 individuals are added to a hive serving one, and the bytes
still live afterwards are grouped by the allocating stack; slow, release, counts are exact).

| owner (per individual, release) | before | after |
|---|---|---|
| subduction node's inbound message queue (`async_channel::bounded(4096)` of ~336 B slots, allocated whole in `Subduction::with_effects`) | 1344 KB | 84 KB (256 slots) |
| subduction node's batch-sync response queue (`bounded(8192)` of 88 B slots) | 704 KB | 22 KB (256 slots) |
| ephemeral handler's event channel (`bounded(1024)` of 104 B slots) | 104 KB | 14 KB (128 slots) |
| everything else in the subduction node (Arc'd maps, powerbox, counters) | ~52 KB | ~31 KB |
| keyhive instance, big_automata facts/driver, hub, tasks, Keyline state, all other | ~26 KB | ~26 KB |
| **total** | **2228 KB** | **176 KB** |

The 2.2 MB was not the keyhive instance (an open instance is 9.9 KB with the pinned keyhive; the
"250 to 650 KB" figure is from older keyhive revisions) and not big_hive's actors or tasks: 96% was
three channel rings that `async_channel::bounded` allocates up front, sized for a process that
holds one node. A device in 100 contexts held 220 MB of them. big_hive now sizes them for a node
with a handful of peers (`facade/net.rs` `QUEUES`, `EPHEMERAL_EVENTS`; the subduction fork got
`QueueCapacities` and `.queue_capacities()`, defaults unchanged, branch
`keyline/queue-capacities`). A full queue backpressures the connection readers and never drops a
message; ephemeral events were already droppable when full.

| individuals | heap (served) before | heap after | per individual before / after | RSS before / after |
|---|---|---|---|---|
| 1 | 2330 KB | 277 KB | 2330 / 277 KB | 3.0 / 0.96 MB |
| 10 | 22.4 MB | 1854 KB | 2238 / 185 KB | 20.6 / 2.0 MB |
| 50 | 111.6 MB | 8901 KB | 2231 / 178 KB | 89.4 / 7.1 MB |

- Marginal heap 2.23 MB -> 176 KB per individual (12.7x). 100 individuals: about 17 MB.
- About 8 ms of CPU per individual (boot 414 ms at 50) is unchanged by this and not split here.
- SQLite connections are per hive (one writer and its readers, +3 in total), not per individual,
  and no threads are added per individual. Good, nothing to fix.
- What is left (176 KB) is 122 KB of queue rings (message 84 KB at 256 slots) and about 54 KB of
  everything else; the queues are the only part that scales with a tunable.

## 2. Writes (one individual, one document)

| case | wall | CPU | allocations | write / read leases | restarts |
|---|---|---|---|---|---|
| single write (p50 of 20, doc of about 30 changes) | 3.5 to 4.8 ms | n/a (below tick) | 1.7 k | 2 / 6 | 0 |
| burst of 100, one after another | 6.2 ms per write (0.61 s) | 6.6 ms per write | 2.8 k per write | 200 / 798 | 0 |
| burst of 100, all at once | 5.1 to 6.3 ms per write | 5.7 to 6.9 ms | 2.5 to 4.4 k | 200 / 701 | 0 |

Phases of one write (p50, `x/instr-summary.ts`): keyhive encrypt 0.94 ms (prepare 0.71), executor
transaction 3.46 ms (rows 3.11, begin 0.12, commit 0.21), apply 0.01 ms. About 52 SQLite jobs per
write, 2 write leases (the tree commit and the frontier payload, which lands in a second
transaction by design), part store rev +1 and **2 member rows restamped per write** (the tree's
re-stamp across the object lane and the frontier-all part; I did not separate which two rows).

- fsync: the whole write test (about 230 writes plus setup) made **20 fdatasync**, 8.5 k pwrite64
  and 51 k futex calls. fsync is checkpoint-only, not per write. **No dumb fsync.**
- The write is **G** at about 3 ms of row writes; nothing waits on a timer (wall is within 1.4x of
  the phase sum).
- **Burst scaling (report):** a write at 25 changes costs 1.7 k allocations and 4 ms; the average
  over the next 100 is 2.8 k allocations and 6.2 ms, so a write's cost grows with the document's
  history. I did not locate which phase grows; the growth is the first thing to look at in a burst
  profile. A burst of 100 at once is not batched: 200 write leases, same total as one after another,
  and 311 to 434 ms of summed write-gate wait.

## 3. StaleWrite re-prepares

`prepare_contents` restarted **0 times** in every burst case (sequential and 100 at once, one
individual). The rationale comment's concern (applies landing during a batch) does not arise with a
single writer on a document; the case that could provoke it (a relay rotating keys under a writer
storm) is not measured here.

## 4. Group parts (D documents, k declared parts over one group, b = chunk, `rescan_over` = T = 2000)

Rows are `D * k` group-part rows (each also has a frontier family counted in the rows column of
`COST declare`). All figures b = 1000 unless stated.

| D | k | declare to ready | rows/s | write leases | longest hold | revoke one part's group (to ready / longest hold) | undeclare (wall / hold, rows dropped) |
|---|---|---|---|---|---|---|---|
| 200 | 1 | 70 ms | 2.9 k | 3 | 21 ms | 55 ms / 16 ms | 4.5 ms / 2.5 ms, 200 |
| 200 | 10 | 0.51 s | 3.9 k | 21 | 37 ms | 0.26 s / 58 ms | 42 ms / 13 ms, 2000 |
| 200 | 100 | 5.4 s | 3.7 k | 279 | 76 ms | 2.5 s / 458 ms | 0.94 s / 28 ms, 20000 |
| 500 | 1 | 0.21 s | 2.4 k | 5 | 35 ms | 94 ms / 48 ms | 7.5 ms / 5.7 ms, 500 |
| 500 | 4 | 0.49 s | 4.1 k | 15 | 62 ms | 0.29 s / 61 ms | 20 ms / 5.5 ms, 2000 |
| 2000 | 1 | 0.92 s | 2.2 k | 10 | 109 ms | 0.67 s / 124 ms | 12 ms / 9.7 ms, 2000 |
| 2000 | 10 | 6.6 s | 3.0 k | 86 | 301 ms | 2.7 s / 463 ms | 434 ms / 53 ms, 20000 |

Chunk sweep, D=2000: b=250, k=1: declare 1.48 s, longest hold 43 ms, 16 write leases; b=1000: 0.92 s,
109 ms, 10; b=4000: 0.98 s, 96 ms, 9. k=10: b=250 10.1 s / hold 104 ms; b=1000 6.6 s / 301 ms; b=4000
6.2 s / 405 ms. The revocation at b=4000, k=1 held the writer 365 ms (one batch).

Design doc section 3 outputs, for the mechanism that was built (walk jobs, not the SQL
`INSERT ... SELECT` of the doc):
- **b (`Tuning::chunk`)**: the longest hold grows with b (43 ms at 250, 109 ms at 1000, 96 ms at 4000
  for k=1; 104, 301, 405 ms for k=10) while total time falls about 1.6x from 250 to 1000 and not
  after. 1000 is a sound default if a 300 ms hold at k=10 is acceptable; 250 keeps holds near 100 ms
  at 1.6x the time. I have not decided it.
- **T (`rescan_over`)**: not swept (the cases above all rescan; a revocation of 2000 docs is one
  rescan with a 124 to 365 ms hold). Table figures say a rescan of 2000 documents is affordable
  inline, so T = 2000 is not binding at k=1.
- **max_declared (k)**: declaring costs about 54 ms per part at D=200 (k=100: 5.4 s) and 0.65 s per
  part at D=2000; holds per write stay below 0.5 s at k=100, D=200. Time, not holds, is what k
  bounds: ready takes `k * D / 3000` seconds, rows/s flat at 2 to 4 k.
- **Undeclare** (`drop_part`, one transaction): hold 2.5 ms (200 rows), 5.7 ms (500), 9.7 ms (2000),
  53 ms (20000), 28 ms (20000, D=200 k=100): about 2.5 ms per 1000 rows, linear. **G**; no
  chunking needed at these sizes (143 ms at 20000 rows with b=4000, which is noise on a contended
  host).
- **Revoke cost scales with k although one part changes (report, W?):** revoking the group from
  the first principal only moves that part, yet D=2000 takes 0.67 s at k=1 and 2.7 s at k=10, and
  D=200 takes 55 ms, 0.26 s, 2.5 s at k=1, 10, 100. Every declared part re-judges every document the
  revocation may have moved. A per-part filter (the revoked audience) would make it O(D).

## 5. Re-grant after N revocations

| N revocations | re-grant wall | certificates issued by it | certificates stored | verdict (effective power) |
|---|---|---|---|---|
| 1 | 12.4 ms | 1 | 4 | 0.66 ms |
| 10 | 14.3 ms | 1 | 22 | 0.64 ms |
| 50 | 15.9 ms | 1 | 102 | 0.67 ms |

One delegation per re-grant, independent of N; stored certificates are 2N+2 (a grant and a
revocation per round). Wall grows 12 to 16 ms (the keyhive membership op, one write lease each),
the verdict is flat at 0.65 ms (4 read leases). **G.**

## 6. Two-hive sync (time from the grant to readable on the other hive; the link is before it)

Lane 129 re-measured this section in release, before and after its fixes, one process at a time
on the same host (the before runs are the stack top `adcc7de6` plus the census commits, so the
two columns differ by the fixes only). The host was shared, so wall numbers move run to run
(a 500-document part took 23 to 31 s before and 13.6 to 15.6 s after); counts do not.

| case | | time to ready | CPU | allocations | write / read leases | worker jobs | longest hold |
|---|---|---|---|---|---|---|---|
| one document, 10 changes | before | 111 ms | 160 ms | 32 k | 15 / 279 | 1.5 k | 17 ms |
| | after | 112 ms | 120 ms | 28 k | 13 / 192 | 1.2 k | 19 ms |
| one document, 1000 changes (3 runs) | before | 192 to 308 ms | 180 to 360 ms | 187 to 274 k | 14 to 15 / 287 to 348 | 1.9 to 4.5 k | 16 to 40 ms |
| | after | 121 to 371 ms | 120 to 330 ms | 163 to 265 k | 14 to 16 / 156 to 268 | 1.3 to 3.7 k | 15 to 48 ms |
| 5 documents in a part | before | 264 ms | 370 ms | 98 k | 42 / 909 (8.4 / 182 per doc) | 4.9 k | 63 ms |
| | after | 252 ms | 310 ms | 90 k | 44 / 530 (8.8 / 106 per doc) | 3.8 k | 51 ms |
| 500 documents in a part (one group grant) | before | **25.7 s** (23.3 to 31.4 s) | 42.8 s (44.8 s) | 14.5 to 16.6 M | 3.6 k / 141 to 148 k (7.2 / 282 to 296 per doc) | 671 to 698 k | **5.8 to 6.0 s** |
| | after | **13.6 s** (13.6 to 15.6 s) | 18.4 s (18.6 to 23.6 s) | 6.1 to 9.0 M | 3.5 k / 32 k (7.0 / 64 per doc) | 271 k | 4.9 to 5.3 s |
| founding those 500 on the source | | 8.0 s (16 ms each) | 7.9 s | 2.2 M | 756 / 5.3 k | | 33 to 118 ms |

(The one-document rows are a handful of keyhive rounds whose number depends on timing, which is
the spread; the fixes do not touch them beyond the reads each round makes. The founding row was
not re-measured: nothing here changes it.)

### What the 500-document row is

- **It is linear, with a high constant, not superlinear.** Lane 124 compared 48 ms per document
  at 500 with 3.6 ms at 5; that 3.6 ms is a different row (a document of its own, not a part of
  documents). Measured the same way, before the fixes, per document (wall, read leases): 51 ms and
  182 at D=5, 45 ms and 164 at 20, 91 ms and 264 at 50, 100 ms and 241 at 150, 94 ms and 313 at 300,
  51 to 63 ms and 282 at 500. Flat from 20 up. The cost is the same at every size, and large.
- **Not a probe artifact.** The census polls readiness with a read per document per millisecond; at
  a 200 ms poll the leases were the same (142.8 k against 141.2 k). The test's backoff
  (20 to 200 ms, `Config::backoff`) is far shorter than the default (1 s to 60 s): with the default
  it retried 4.0 k times instead of 8.4 k and the part took 22.4 s instead of 25.7 s. Two hives
  share the test's 2-worker SQLite runtime where a deployment runs one hive per process on 4:
  running the test with 4 and 8 workers (`BIG_HIVE_COSTS_WORKERS`) did not move it (17.6 s and
  15.6 s against 14.0 s after the fixes). It is the real join path.
- **Where it went (before), in phases of one 500-document join:** the grant's own write 1.3 to 2.3 s;
  then B asks A's keyhive for what it may see, in 3 to 5 rounds, each of which made A compute
  the whole event set of the asking agent three or four times, at about 3 k leases each (one
  Keyline read per subject for its power and one for its closure, one store read per document
  for its CGKA operations, one per referenced individual for its prekey operations), 1.3 to
  4.7 s a call under load: about 12 s; B applies the 2511 events it got in one transaction: 4 s;
  then 500 pulls and materializations: 7 s. Under all of it, the fetches that were scheduled
  before B's Keyline had the grant were denied by B's own policy and retried: 8.4 k attempts
  (17 per document). Each attempt cost about 10 read leases (sampled): a tree load subduction made
  for an inventory it then never sent (4), the policy's read (1 to 2), the 4 of the log line's
  description of what our Keyline holds, and the registration. That is 57 % of the 141 k leases,
  and it queued ahead of the keyhive reads that were the critical path.
  Those retries are the intended big_sync / keyhive race, not a bug; their price was the bug.
- **Fixed (lane 129):**
  1. `Keyline::standing_over` and `closures`, `KeyhiveStore::load_prekey_ops_of` and
     `load_cgka_ops_of`: serving an agent is a snapshot and a statement per chunk (keyhive fork
     `keyline/sync-chatter-heal`, `keyline_sqlite` and `keyhive_sqlite`). Read leases 141 k to 46 k,
     serve of one agent 1.3 s to 0.3 s unloaded.
  2. Subduction asks the policy before it reads a tree (fork `keyline/sync-chatter`), and the
     local-state description and the entitlement check are one snapshot each: a denied attempt
     is about 2 leases where it was about 10 (pinned by `a_fetch_our_own_keyline_withholds_...` and by
     subduction's `a_denied_explicit_sync_does_not_hydrate_the_tree`).
  3. A serve of an individual's own events no longer computes them twice.
- **What is left (after), in phases:** the grant's write 1.3 s; keyhive rounds 3.5 s (each still
  computes the event set 300 to 700 ms: it decodes, verifies and encodes 2.5 k events, and every
  round recomputes it from scratch); B's ingest 4.0 s (2511 events in one transaction, mostly
  CGKA operations and certificates: **G**, and it holds the single writer for 4 s, the 4.9 s
  longest hold); 500 pulls 6.6 s (**W?**: 7 write transactions per document, 3.5 k in all, 14 s of
  write-lease hold in a 14 s run, so the writer is the bottleneck: `Executor::execute` commits 2.75
  per document, `Hive::decrypt` 1.15 for the content key it keeps, the pull's `save_batch` 1, the
  fetch's registration 1, the group-part worker 0.6).
- Writer with a worker of its own: not landed, and the measurement says it would not help. 2, 4 and 8
  workers gave 14.0, 17.6 and 15.6 s after the fixes, and the write-gate wait is 55 s over 14 s
  of wall (about 4 waiters at a time) behind a writer that is busy for the whole pull phase: the
  statements of a write transaction are not queuing behind reads any more (reads are 32 k leases
  instead of 141 k); the writer's own transactions are what take the time.
- Not measured, and the next place to look if the floor matters: a content-addressed verification
  memo in `keyhive_sqlite` (every load of a CGKA or prekey operation re-verifies its signature, once
  per op per round), and a keyhive round's event set cached by (Keyline version, operation
  count). Both are caches of a pure function of monotone state and neither was needed to take the
  census row from 25.7 s to 13.6 s.

## 7. Multi-document plans and roster changes (2026-12-02, release, alpha under load)

Reproduce:

```text
cargo nextest run --release -p big_hive --no-capture -E 'test(/plan_census::|the_lock_a_new_drawer_holds|census_a_write_and_a_burst/)'
BIG_HIVE_COSTS_ROSTER_MEMBERS=100 BIG_HIVE_COSTS_ROSTER_DOCS=1000 cargo nextest run --release --profile census -p big_hive --no-capture -E 'test(/roster_census/)'
```

**Baseline, one document:** a single write is p50 6.0 ms wall, 2 write leases, writer hold max 3.8 ms. A burst of 100 writes takes 0.80 s one after another (8.0 ms each) and 0.74 s all at once.

**Batch plan against single operations** (`plan_census`, 5 documents):

| Change | Batch plan | The same changes run singly |
|---|---|---|
| 10 members (20 changes) | 1 reconcile, 10 readers reads, 1 write lease, 129 ms | 20 reconciles, 200 reads, 21 leases, 359 ms |
| 100 members (110 changes) | 1 reconcile, 10 reads, 1 lease, 694 ms | 110 reconciles, 1100 reads, 111 leases, 3.87 s |

**Exclusive keyhive lock held by a batch plan, by document count:** 1 document 17 ms, 10 documents 26 ms, 50 documents 84 ms (about 1.4 ms per document past the first). **A new ADR 073 drawer** (6 groups, 3 documents, their grants, one plan) holds it for 77 to 83 ms.

**Roster changes at drawer scale** (`roster_census`: one `Members` role, D documents rooted in it, each change one batch plan):

| M × D | Op | Wall | Lock held | CGKA ops | Keyline rows |
|---|---|---|---|---|---|
| 8 × 50 | add | 0.45 s | 0.40 s | 50 | +103 reach |
| 8 × 50 | remove | 0.48 s | 0.42 s | 50 | +1,078 live |
| 8 × 50 | rotate | 0.70 s | 0.65 s | 100 | +103 reach |
| 100 × 1000 | add | 14.2 s | 14.2 s | 1,000 | +2,003 reach |
| 100 × 1000 | remove | 19.1 s | 18.9 s | 1,000 | +205,304 live |
| 100 × 1000 | rotate | 25.1 s | 24.8 s | 2,000 | +2,003 reach |
| 100 × 10000 | setup (found the documents) | 2,379 s | max 43.7 s per plan | 1,020,000 | +2,050,304 reach |

Setup at 100 × 1000 took 92 s. Add, remove and rotate at 100 × 10000 were not measured: the run hit its 1 h kill during setup.

What the rows say:

- **A roster change costs about 14 ms per document, nearly all of it under the exclusive lock, which is also the single writer.** Every other write on the node waits for the whole change. The cost is one CGKA operation per document per member changed, independent of M.
- **The first removal materialises the whole live set**: +205,304 `keyline_live` rows, the same count as the setup's reach rows. This is the disputed-closure cost the ADR 073 critique predicted. Adds after a removal, which the critique predicts recompute live sets, are not measured yet.
- **Founding documents slows down as the hive holds more of them**: 10× the documents took 26× the time, and the longest single hold grew from 10.6 s to 43.7 s. Something proportional to the documents already held is paid on every founding. Not traced yet; ledger C90 suspects reconcile reading the members of every held document.
- A batch plan does what it promises: one reconcile and one write lease, however many changes it carries.

## Dumb things found

None that are local and obvious: no sleeps or timers on a critical path in any case above (the
test's own 1 ms poll is the readiness resolution), fsync is checkpoint-only, and `restarts` is 0.
Nothing in sections 1 to 5 was fixed. Section 6 was: see its "Fixed" list.

## Open design questions (reported, not decided)

1. Revocation re-judges every declared part's documents, not only the revoked principal's part
   (section 4). The cost is k-fold.
2. Part sync of many documents: the reads were batched per keyhive serve and the denied retries
   made cheap (section 6). What remains is the writer: 7 write transactions per synced document,
   14 s of write-lease hold in a 14 s run. Whether they can be fewer (the decrypt's content-key
   write, the executor's second commit for the frontier payload, the registration) is a design
   call, and so is a keyhive round's event set cached by Keyline version and operation count.
   A writer with a worker of its own was measured to change nothing (2, 4, 8 workers: 14.0,
   17.6, 15.6 s).
3. A write's cost rises with the document's history (section 2): where, was not isolated.
4. Concurrent writes to one document are not batched (200 commits for 100 writes).
5. Settled by lane 130 (section 1): the 2.2 MB was subduction's preallocated queues, now 176 KB. Open: is 256 slots the right bound for a node with many peers, and should subduction allocate its rings lazily instead?
6. The remaining longest write hold (4.9 to 5.3 s in the 500-document join) is the keyhive
   driver's ingest of the 2511 events one round brought, in one locked transaction. By phase:
   hydrating what the events concern about 0.4 s (`INSTR keyhive ingest timing instr_hydrated`),
   `ingest_unsorted_static_events` (signature checks, CGKA operations applied to 500 documents,
   certificates inserted into Keyline) about 3.6 s, and begin, writing the events and commit about
   0.9 s by subtraction (not timed separately). Every other write of the hive waits that long.
   Proposal, not landed: hand the ingest in slices of a few hundred events, each its own
   transaction, so the writer is released between slices and pulls and commits interleave. Events
   whose predecessors are in a later slice wait in keyhive's pending set already, and the
   Keyline grants become visible slice by slice. The price is more commits and a `Notice::EpochMoved`
   per slice; the machine's locked-operation rules (no keyhive call during one) hold per slice.
