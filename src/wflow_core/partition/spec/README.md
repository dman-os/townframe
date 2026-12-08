# PartitionMachine: Quint/TLC Model

`partition.qnt` models one job key in [`PartitionMachine`](../machine.rs): key-only idempotency
& monotonic incarnations, authority epoch & lease generation fencing, sequential steps, durable
waits (timer, signal, promise) with immediate resolution, bounded retry + pause/resume,
handler-unavailable pausing without burning retries, cooperative cancellation, and receipt
retention + pruning.

A lease revocation must preserve the retry count if the job stays live. If it
finishes cancellation, the receipt has no retry counter. The regression TLC
found starts with an attempt failure, then fires the retry, grants another
lease, cancels the job, and revokes that lease. The resulting receipt must
not be compared with the cancelling job's retry count.

## Running

Inside `nix develop` (one `quint` process at a time):

```sh
quint typecheck partition.qnt
quint verify --backend=tlc --main=graphPartition --step=anyStep --invariant=safety partition.qnt
quint verify --backend=tlc --main=mutantIgnoreEpochFence --step=anyStep --invariant=safety partition.qnt
quint verify --backend=tlc --main=mutantBurnRetryOnRevoke --step=anyStep --invariant=safety partition.qnt
python3 partition.py regen
python3 partition.py regen --check
```

The base `safety` check must pass. Each mutant must produce a counterexample,
not just exit nonzero: `mutantIgnoreEpochFence` commits a step using an old
epoch (`sEpochAndLeaseFencing`), and `mutantBurnRetryOnRevoke` increments a
live job's retry count (`sCrashIsNotFailure`). To isolate a violation, rerun the
mutant with the named invariant instead of `safety`.

The safety run checks 30,225 distinct states including transition history.
The exported graph projects away that history: Rust replays all 30,224 edges
across its 1,230 nodes. `regen --check` confirms the fixture still matches the
model's transitions; it does not check `safety`.
