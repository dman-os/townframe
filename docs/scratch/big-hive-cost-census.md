# big_hive cost census (item C12)

Status: measurement report (lane 124), not a decision; the design questions at the end are open.
Owner: the automata lane (prod-readiness).
Updated: 2026-11-29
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

| case | time to ready | CPU | allocations | write leases / read leases | longest hold |
|---|---|---|---|---|---|
| one document, 1000 changes | 375 ms | 450 ms | 359 k | 14 / 341 | 69 ms |
| one document, 10 changes | 122 ms | 180 ms | 33 k | 14 / 295 | 19 ms |
| 500 documents in a part (one group grant) | **24 s** (half at 22 to 24 s) | 42 to 43 s | 14.6 to 15 M | 3.5 k / 142 k | **5.9 to 6.1 s** |
| founding those 500 on the source | 8.0 s (16 ms each) | 7.9 s | 2.2 M | 756 / 5.3 k | 33 to 118 ms |

- The 1000-change document is **G**: sync cost is flat in changes (375 ms against a 120 ms floor
  of the link, grant and keyhive membership).
- **The 500-document part is the bad one (W, report):** 24 s is 48 ms per document against 3.6 ms
  per document at 5 documents, so it is superlinear, and costs 283 read leases, 1.35 k worker jobs and
  7 write leases per document. Lease callers (`BIG_HIVE_COSTS_CALLERS=1`, share of the sampled
  sampled leases, x16): the subduction pull's `PeerBackend` (2.0 k sampled leases at x16, the largest caller), keyhive reading prekey
  ops and heads on each call (the `Keyhive` methods, 0.9 k + 0.6 k + 0.3 k + 0.6 k via `load_prekey_ops`),
  `KeylinePolicy::power`/`require` per operation (0.7 k), and the sedimentree store's
  `contains_sedimentree_id`, `MinimizedTreeStore::get`, `load_loose_commit_metas` and
  `load_fragment_metas` (0.5 k to 0.6 k each, once per document). Each is a lease (a connection
  checkout and a worker round trip) for one small statement. With 2 workers and 673 k jobs the
  statements of one write transaction queue behind reads, which is why the **longest hold is 6 s with no
  single long statement**: the writer is held while its next statement waits in the worker queue.
  That is the "lock across awaits" class applied to the writer gate, produced by the number of
  small leases and not by one of them. Whether to batch reads per document, cache the policy
  verdict for the duration of a pull, or give writers a worker of their own is a design call.
- Summed write-gate wait is 31 s over 24 s wall (many waiters), so the single writer is a queue,
  not idle.

## Dumb things found

None that are local and obvious: no sleeps or timers on a critical path in any case above (the
test's own 1 ms poll is the readiness resolution), fsync is checkpoint-only, and `restarts` is 0.
Nothing was fixed.

## Open design questions (reported, not decided)

1. Revocation re-judges every declared part's documents, not only the revoked principal's part
   (section 4). The cost is k-fold.
2. Part sync of many documents does one lease per small read, and the writer hold absorbs worker
   queueing (section 6). Per-document read batching or a verdict cache would change the lease count.
3. A write's cost rises with the document's history (section 2): where, was not isolated.
4. Concurrent writes to one document are not batched (200 commits for 100 writes).
5. Settled by lane 130 (section 1): the 2.2 MB was subduction's preallocated queues, now 176 KB. Open: is 256 slots the right bound for a node with many peers, and should subduction allocate its rings lazily instead?
