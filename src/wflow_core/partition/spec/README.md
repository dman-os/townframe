# PartitionMachine: Quint/TLC Model

`partition.qnt` models one job key in [`PartitionMachine`](../machine.rs): key-only idempotency
& monotonic incarnations, authority epoch & lease generation fencing, sequential steps, durable
waits (timer, signal, promise) with immediate resolution, bounded retry + pause/resume,
handler-unavailable pausing without burning retries, cooperative cancellation, and receipt
retention + pruning.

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
