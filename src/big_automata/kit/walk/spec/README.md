# Walker: Quint model

`walk.qnt` models the machine of [`walk.rs`](../../walk.rs) (ADR 071) over one source, together
with the environment that drives it: the source that appends items and answers a read with a page
that ends anywhere the contract allows, the driver that completes jobs in any order, fails a read
or a job, commits or fails the one write and persists the position, and a crash that rebuilds the
machine from the stored position. Every input of the Rust machine is a free event of the model, and
the model folds the flush that follows an input into the same step, so an edge of the model is
`(node, event) -> (commands, node')`. TLC explores each configuration's whole state graph, and
`../tests/conformance.rs` replays every edge of the exported graph against the real machine (the
arrangement of [`document/spec`](../../../../big_hive/document/spec/README.md)).

Files:

* `walk.qnt`: the model, its laws as invariants, and the configurations.
* `walk.py`: exports the graph configuration's reachable graph (`regen`, `regen --check`).
* `walk.graph.json`: the exported graph (checked in).
* `../tests/conformance.rs`: the Rust test.

## Running

From this directory, inside `nix develop`, **one `quint` at a time** (Apalache's server uses a fixed
port).

```sh
quint typecheck walk.qnt
# a quick random search
quint run --main=check --step=anyStep --invariant=safety walk.qnt
# TLC, the whole state graph
quint verify --backend=tlc --main=check --step=anyStep --invariant=safety walk.qnt
# the conformance graph and its freshness check
python3 walk.py regen
python3 walk.py regen --check
```

## Configurations

| module                 | keys | items | window | jobs | batch | fails | crashes | for                          |
|------------------------|------|-------|--------|------|-------|-------|---------|------------------------------|
| `graphWalk`            | 2    | 4     | 3      | 1    | 2     | 1     | 1       | `walk.graph.json`            |
| `check`                | 2    | 4     | 2      | 2    | 2     | 2     | 1       | the safety run               |
| `mutantSkipUnsettled`  | 2    | 3     | 2      | 1    | 2     | 1     | 1       | the position passes a slot nobody settled |
| `mutantDropMerged`     | 2    | 4     | 3      | 1    | 2     | 1     | 1       | a hint that finds a pending one replaces it |

Item 2 touches key 1 and every other item key 0, so one key is hit often enough for its hints to
merge while the other's job runs beside it.

## What the model states

`safety` is the conjunction of: `sPosition` (nothing awaited is at or below the position),
`sOwedExact` (a slot is owed exactly the keys whose running, held or pending hint holds it, so no
hint is ever dropped and none lingers), `sMarksOwed` (every slot a key holds a hint for is still
awaited and owes that key), `sOrder` (one job per key, a waiting hint is behind its stage or the
key is first in line to start it), `sBounds` (the window, `MAXJOBS`, the one batch),
`sOrderOfPositions` (stored <= position <= issued <= source), `sCaught` (`caught_up` is exactly
having reached the head with nothing owed) and `sNotStuck` (a machine that is not caught up always
has a way to go on).

## What the model abstracts

* **Rows and backpressure.** A job holds one row, and the rule that stops new jobs while held rows
  exceed twice a batch's is not modelled (the simulation's `held_intents_beyond_twice_a_batch_stop_new_jobs`
  covers it). A job that owes more (`Done::more`) is likewise left to the oracle in `tests.rs`.
* **Time.** A failed read or job waits in a backoff that the event `due` ends for everything that
  waited; with one failure in all the order in which backoffs end does not exist. The doubling is
  `a_failed_read_retries_the_same_range_after_a_doubling_backoff`.
* **Spawn order.** Two keys and one job at a time leave at most one run task queued, so the
  scheduler's queue order is not part of a node.
* **A page is `(issued, t]`** for any `t` the source has reached; the items of the range are the
  jobs. Positions have no gaps in the model (a machine only compares them); the gaps are the
  oracle's and the source contract's.

## Results

* `quint typecheck walk.qnt`: ok.
* `quint run --main=check --invariant=safety` (20000 samples, 40 steps): no violation.
  `mutantSkipUnsettled` and `mutantDropMerged` are caught within a few hundred traces.
* `quint verify --backend=tlc --invariant=safety`: `graphWalk` 1612 distinct states at items 3 (the
  conformance graph below is items 4), `check` 10312 distinct states (35395 generated), both with no
  violation, in about 2 s each; `mutantSkipUnsettled` and `mutantDropMerged` violate `safety`
  (shortest traces by breadth first search).
* `python3 walk.py regen`: `graphWalk`, 2544 nodes, 8122 edges, 0.27 MB; TLC runs with `-deadlock`
  because a machine caught up with every failure and crash spent has no event left.
* `../tests/conformance.rs`: every edge of the graph replayed against the machine.

Liveness (a machine under fair events reaches caught up) is not model checked; `sNotStuck` is the
safety half of it, and the oracle's `finish` drives every generated history to quiescence.
