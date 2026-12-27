# Keyhive boundary machine: Quint model

`boundary.qnt` models the Keyhive boundary machine of
[`keyhive_boundary.rs`](../../keyhive_boundary.rs) (its laws, its shared and exclusive lock, the
prepare/settle protocol with optimistic epochs, reopen after a failure, the trap) together with the
environment that drives it: the keyhive call driver, the commit executor and the store, and the hub.
Every input of the Rust machine is a free event of the model, and the model folds the flush that
follows an input into the same step, so an edge of the model is `(node, event) -> (commands,
node')`. TLC explores each configuration's whole state graph. Two of the configurations are small
enough to export, and `conformance.rs` replays every edge of the exported graphs against the real
machine (the arrangement of
[`big_automata/replay/spec`](../../../big_automata/replay/spec/README.md)).

Files:

* `boundary.qnt`: the model, its laws as invariants and temporal properties, and the configurations.
* `boundary.py`: exports a configuration's reachable graph (`regen`, `regen --check`).
* `boundary.graph.json`, `decrypt.graph.json`, `serve.graph.json`, `locked.graph.json`: the exported graphs (checked in).
* `../conformance.rs`: the Rust test.

## Running

The dev shell (`nix develop`) provides `quint` (`src/nix/formal-tools.nix`). TLC comes with it:
Apalache's jar bundles TLC and `quint verify --backend=tlc` runs it from there. The model's step
action is `anyStep` (a pure helper is called `step`, which is `quint`'s default name), so every
command takes `--step=anyStep`. Run from this directory:

```sh
# Safety: invariants are state predicates of the module, comma separated.
quint verify --backend=tlc --main=check --step=anyStep --invariant=safety boundary.qnt

# Liveness: one temporal property per run gives one counterexample per property.
quint verify --backend=tlc --main=live --step=anyStep --temporal=liveLockedStarts boundary.qnt

# A quick random search before a TLC run.
quint run --main=check --step=anyStep --invariant=safety boundary.qnt

# The conformance graphs (about 2 minutes) and the freshness check CI could run.
python3 boundary.py regen
python3 boundary.py regen --check
```

Every TLC run in the results below was `timeout 1800`. A violation prints the trace (breadth first,
so it is a shortest one). `--invariant` takes a comma separated list, and `safety` is all of S1 to S6
(`s1`, `s2`, `s3`, `s4`, `s5`, `s6` run one law at a time).

## Configurations

| module                    | docs | encryption slots | decryption | locked ops | for                                     |
|---------------------------|------|------------------|------------|------------|-----------------------------------------|
| `check`                   | 2    | 2                | yes        | 2          | the safety run (with ghosts)            |
| `live`                    | 2    | 2                | yes        | 1          | the liveness runs                       |
| `graph`                   | 2    | 2                | no         | 1          | the conformance graph `boundary.graph.json` |
| `graphDecrypt`            | 2    | 1                | yes        | 1          | the conformance graph `decrypt.graph.json` |
| `mutantNoEpochCheck`      | 2    | 2                | no         | 1          | the commit executor does not check epochs |
| `mutantApplyAfterRevoke`  | 2    | 2                | no         | 1          | keyhive applies a stale preparation     |
| `mutantQueuedDoesNotBlock`| 2    | 2                | no         | 1          | a queued locked op does not stop shared work |
| `liveStale`               | 2    | 2                | no         | 1          | the rotation retry liveness run (with ghosts) |
| `mutantRotationNeverClears`| 2   | 2                | no         | 1          | a landed rotation leaves the key underivable (epochs wrap mod 4) |
| `mutantEncryptBeforeApply` | 2    | 2                | no         | 1          | an encryption is issued while an apply of its document is pending or out (law 10) |
| `checkServe`              | 2    | 2                | no         | 2          | the safety run with a serve slot (with ghosts) |
| `graphServe`              | 2    | 1                | no         | 1          | the conformance graph `serve.graph.json` (a serve slot) |
| `liveServe`               | 2    | 2                | no         | 1          | the serve liveness run |
| `mutantServeDuringLocked` | 2    | 1                | no         | 1          | a serve is issued while a locked operation is queued or running (law 3) |
| `checkCard`               | 2    | 2                | no         | 2          | the safety run with contact-card operations (with ghosts) |
| `graphLocked`             | 2    | 1                | no         | 1          | the conformance graph `locked.graph.json` (the locked operations' kinds) |
| `mutantCardBeforeCommit`  | 2    | 1                | no         | 1          | the card is recorded when the run ends, not at the commit (law 12) |
| `checkFound`              | 2    | 2                | no         | 2          | the safety run with founding operations (with ghosts) |
| `mutantFoundNotLoaded`    | 2    | 1                | no         | 1          | the founded document is not held loaded after the commit (law 13) |

"Locked ops" is the number the environment may ask for in all, which bounds a document's epoch (only
a committed locked operation moves it). The graphs have no ghost variables; `check` has them.

## What the model abstracts

* **A request slot** stands for one concurrent encryption (two in `check`). It is reused once its
  token ends (applied, dropped, refused, or lost to a reopen), so streams of encryptions are
  possible and the graph is finite. There is one decryption slot, and at most one locked operation
  waiting plus one in flight. The machine holds a queue and a map of decryptions, so these are
  bounds, not the machine's.
* **A serve slot** (`SERVE`) is one peer-round read at a time: free, held, out. The reads (`TotalOps`,
  `EventsForAgent`, ...) are the driver's concern, so the model has one kind of serve. It names no
  document, so it is never hydrated for and `shared` counts it while out. `SERVE_WAITS_LOCK` is its
  mutant knob.
* **Contact cards** (`CARD`): a locked operation may be a peer's contact card. The model has one
  session, open from the start, so `card` is whether the machine holds its card (`has_card`);
  `qcard` and `acard` say that the queued and the running operation is a card. Closing a session
  forgets its card, which the model leaves out with the other session events (the sim covers it).
  The ghost `cardLanded` is the store's fact that a card commit landed; `CARD_ON_COMMIT` is the
  mutant knob.
* **Founding** (`FOUND`): a locked operation may found a document, which it names (`qf`, `af`: the
  document the queued and the running operation found, -1 for none). Once it commits the document
  is loaded in keyhive, so the machine holds it loaded: the run's `done` loads `af` whatever `hyd`
  says (`FOUND_LOADS` is the mutant knob). Groups have no machine-visible document and are an
  ordinary locked operation here.
* **Held requests are a set.** The machine's `issue_shared` walks its queue in order, but a document
  is hydrated once, and which request issues first changes no observable (the conformance test
  names a request by the payload it carries, not by order).
* **Call ids are abstract.** An answer names a slot, or a document for a hydration, and the Rust rig
  looks up the machine's concrete call id from the command that opened it.
* **The environment answers every call that is out** with `done`, `refused` (where the machine
  accepts it) or `fail` (a store failure, which traps). Contention never reaches the machine.
* **The store's epoch** moves only when a locked operation commits, for the documents the run
  reported (`bump`, any subset, independent of the documents it hydrated). An encryption reads the
  epoch when it is answered; no locked operation can run while the call is out, so this is the epoch
  at issue.
* **Rotation.** A document is `underivable` after a membership operation moved its epoch (the
  committed run's `bump`): BeeKEM rotates on write only when the member cannot derive the root
  secret, typically the first write after a membership change. An encryption answered while its
  document is underivable carries a rotation (a CGKA op in `Prepared.events`); a landed plan with a
  rotation moves its document's epoch (keyhive_sqlite bumps the epoch on every CGKA op insert) and
  makes the key derivable again. So two encryptions prepared together after a membership change
  both rotate, the first to land makes the second stale, and the second is prepared again, now
  without a rotation. The retries are bounded by the membership operations, which are finite.
* **The commit executor** (`land`): a plan lands when its epoch equals the store's and no locked
  operation holds the write transaction (SQLite's one writer: a plan commit waits for it). A plan
  that cannot land is reported not applied (`settle(false)`), which is also how a cancelled or
  failed commit looks to the machine. Landing and the report are two steps, so a locked operation
  can commit between them.
* **Keyhive's apply**: once a locked operation has committed since a preparation, keyhive refuses
  to apply it (`refused`) and the machine evicts the document. The environment may also refuse an
  apply that is not stale. This is the contract of `ApplyEncrypt`; the mutant
  `mutantApplyAfterRevoke` drops it to show `s2NoStaleApply` depends on it.
* **The hub** tells the machine a document moved (`evict`) at any time while the document is in the
  instance.
* **A document that is `none` is not in the keyhive instance.** The model has no second fact for what
  the instance holds, so an `evict` of such a document is not an event and a `hydrate` of it reads
  the rows. The driver has to make that true: a run reports what it loaded (`hyd`), and a document
  that a run loaded before it had a name, which no report can list, is evicted from the instance when
  it is named.
* **A trap is one node.** After `Trap` the model resets to `trapped` and the machine is not looked
  into: the model emits nothing and ignores every input; `a_trapped_machine_ignores_every_input`
  checks that of the Rust machine on every method.
* **No peers.** Laws 4 (`Eligible`, `Notify`, the debounce, `session_opened`/`closed`) and the
  reports' events are left out, so `Report.events` is empty. They only add commands that are
  not the lock protocol's.
* **No prekey refill** (laws 6 and 8): the rig reports the prekeys at the floor, so no refill is
  queued and `Run` never carries `refill`. The refill queues a locked operation of its own with the
  same lifecycle, so the lock protocol is covered by the membership one.
* **`Ended::Cancelled` is not an event.** The machine panics on it for every call but an
  eligibility query (which has no peers here), and no input cancels a held request, so the
  cancellations that remain are a plan's commit being abandoned (`settle(false)`) and a session
  closing, which has no peers here.
* **Time.** The only clock use is the debounce and the refill backoff, both left out.

## Properties

Safety, state predicates (the ones about commands read `lastCmds`, the commands of the edge just
taken):

* **S1** `s1`: nothing is applied unless its commit landed. A slot waits to apply or applies only
  if its plan landed and it is not lost to a reopen (`s1AppliedOnlyLanded`); every `ApplyEncrypt`
  names such a slot (`s1ApplyCommands`); a `DropEncrypt` names one that did not land
  (`s1DropOnlyUnlanded`).
* **S2** `s2`: a key prepared before a revocation (a locked operation that moves the epoch) never
  lands after it. `s2NoStaleLand` (ghost): no plan lands under an epoch that has moved, which the
  commit executor guarantees and the epoch the machine echoes makes possible (law 9);
  `s2NoStaleApply` (ghost): no apply succeeds after a locked operation committed since the
  preparation; `s2RefusedApplyEvicts` (ghost `dirty`): after a refused apply the document is
  evicted or about to be (it is in `evictWanted`) until it leaves the instance; `s2EpochNotAhead`:
  a prepared token's epoch is at most the store's. The two ghosts a mutant breaks are
  `s2Land` and `s2Apply`.
* **S3** `s3`: no keyhive call runs while the exclusive lock is held, and a locked operation starts
  only with no call in flight. `s3NoCallDuringLocked`: with a locked operation in flight no
  hydration, encryption, decryption, serve or apply is out; `s3LockStartsIdle`: `AcquireLock` is emitted
  only with none out; `s3NoCallWhileQueued`: no call command is emitted while a locked operation is
  in flight or queued.
* **S4** `s4`, state part: a token is in exactly one phase, only a prepared token is lost, a free
  slot carries nothing, a token still being encrypted has not landed. The settle-once rule is
  structural: `settle` is enabled only on a prepared token and moves it out of `prepared`, and the
  Rust machine panics on a second settle, so a model that allowed one would be a different machine.
  The liveness part is `liveTokensEnd`.
* **S5** `s5`: after a trap the machine emits only the trap and holds nothing; `s5Forever` (temporal):
  trapped stays trapped.
* **S7** `s7` (law 12): the session's card is held only if a card operation committed
  (`s7CardOnlyCommitted`, ghost `cardLanded`). `mutantCardBeforeCommit` records it at the run and
  TLC finds a refused commit that leaves it.
* **S8** `s8` (law 13): when a founding is answered (`Reply` with `arg` found, carrying the
  document), the document is loaded, or the same flush evicts it for a hub move that was already
  wanted (`s8FoundedLoaded`). `mutantFoundNotLoaded` fails it in 2 steps: `req_found`, then the
  `Reply` finds the document not loaded.
* **S6** `s6` (law 10): `Encrypt` is not issued for a document while a preparation of it
  waits to be applied (`applyWanted`) or its `ApplyEncrypt` is out (`awaitingApply`). The check
  reads the state after the edge, so an apply issued by the same flush counts. It is a command
  property: two encryptions of one document that were issued together legitimately coexist with
  a later apply, so no state predicate says it. `issueShared` holds a request back while
  `awaitingApply` holds for its document, and issues it in the flush that answers the apply.

Liveness, each `fairness implies ...` (`fairness`: every answer, commit decision and settle of the
environment is weakly fair, family by family, and the hub eventually stops evicting; requests and
locked-operation requests are the environment's free choice and carry no fairness):

* **L1** `liveEncrypt`, `liveDecrypt`, `liveLockedReplied`: every request is eventually answered
  (`Encrypted`, `Decrypted`, `Reply`) or the boundary is trapped.
* **L2** `liveLockedStarts`: a locked operation requested eventually starts (leaves the queue),
  with no starvation by a stream of encryptions: the model lets encryptions be requested for ever.
* `liveTokensEnd` (S4): every token ends, applied, dropped or lost, its slot free again.
* `liveEvictsHonoured`: a document the hub moved is eventually evicted.
* `liveStalesStop` (ghost `lastStale`): the plans reported not applied because their epoch moved
  (a membership change or another plan's rotation) eventually stop. No assumption beyond the
  membership operations being finitely many. A `clearStale` step, weakly fair, resets the ghost so a
  run that ends quiet does not end with it set.

## Results

TLC on mothership-alpha, 2026-11-27 (8 workers).

**Safety (`check`).** `safety` holds, exhaustive: 36,692,043 states generated, 5,515,752 distinct,
15m21s (S1 to S6). This is the whole graph of the configuration, so every law above holds in every
reachable state, with the ghosts.

**Serve safety (`checkServe`).** `safety` holds, exhaustive: 20,072,582 states generated, 3,081,948
distinct, 6m47s (a serve slot beside two encryption slots and two locked operations, with the ghosts).

**Card safety (`checkCard`).** `safety` holds, exhaustive: 20,736,273 states generated, 3,701,885
distinct, 10m14s (card operations beside two encryption slots and two locked operations, with the
ghosts).

**Founding safety (`checkFound`).** `safety` holds, exhaustive: 16,390,078 states generated, 2,859,013
distinct, 3m17s (founding operations beside two encryption slots and two locked operations, with
the ghosts).

**Liveness (`live`, 1,976,203 generated, 280,144 distinct states each).**

| property              | result | time  |
|-----------------------|--------|-------|
| `liveEncrypt`         | holds  | 4m34s |
| `liveDecrypt`         | holds  | 4m03s |
| `liveLockedReplied`   | holds  | 2m41s |
| `liveLockedStarts`    | holds  | 2m38s |
| `liveTokensEnd`       | holds  | 4m28s |
| `liveEvictsHonoured`  | holds  | 5m14s |
| `s5Forever`           | holds  | 1m02s |
| `liveServe` (`liveServe`, 2 slots, a serve slot) | holds | 2m37s |
| `liveStalesStop` (`liveStale`, 420,554 generated, 78,517 distinct) | holds | 46s |

**L2: the machine guarantees it.** `advance` starts no shared work while a locked operation is queued
or in flight (`exclusive_pending`), so the shared calls out drain and the operation starts. The
mutant `mutantQueuedDoesNotBlock` (shared work is issued with an operation queued) fails
`liveLockedStarts` in 4s with a lasso: the operation is requested, then encryptions on the two slots keep
cycling (request, hydrate or encrypt, land, settle, apply refused) so a call is always out and
`shared` never reaches zero.
The reverse starvation is by design and is not a model failure: a stream of locked operations
starves encryptions (the budget in the model is what makes `liveEncrypt` hold). A locked
operation's turn also delays the applies of settled tokens, which the reopen or refusal then covers.

**A counterexample that is the environment's, and what bounds it.** Without the `hubSettles`
assumption `liveEncrypt` fails (6 steps and a loop, 3s):

```
req_dec(0); req_enc(slot 0, doc 0); req_enc(slot 1, doc 0)   -- doc 0 is loading
evict(0)                                                     -- the hub: another process moved it
hydrate(0) done   -> Evict(0) then Hydrate(0)                -- it read stale rows: start over
-- back to evict(0): the loop evict, hydrate done, Evict, Hydrate never ends
```

The machine is right to start over: a hydration that raced a move of the document read rows that
are stale (see `hydrated`). The consequence is that a hub that moves a
document after every hydration starves every request for it. A hub evicts when another process
commits to the document, which is finitely many times in any one scenario, so the lasso is not a
machine bug; and `hubSettles` states the assumption (see "Decisions").

**Mutants.** Each turns off one assumption the model makes of its environment, and the property that
needs it fails with a shortest trace:

* `mutantNoEpochCheck` (the commit executor lands a plan whose epoch moved): `s2NoStaleLand` fails in
  9 steps: `req_enc(0,0)`, `hydrate`, `req_locked`, `encrypt` done (epoch 0), `lock`, `begin`,
  `run` (bumps doc 0), `commit` done (epoch 1), `land`. The machine lets the locked operation start
  because a prepared encryption is not a call; only the executor's epoch check keeps the plan from
  landing.
* `mutantApplyAfterRevoke` (keyhive applies after a locked operation committed since):
  `s2NoStaleApply` fails in 11 steps: the same prefix with a bump-free run, then `land`, `settle`,
  `apply` done.
* `mutantQueuedDoesNotBlock`: `liveLockedStarts` fails, above.
* `mutantEncryptBeforeApply` (an encryption does not wait for the applies of its document):
  `s6EncryptAfterApply` fails in 7 steps: `req_enc(0,0)`, `hydrate`, `encrypt` done, `land`,
  `settle` (applied; the apply is issued), `req_enc(1,0)`: `Encrypt` is emitted beside the
  `ApplyEncrypt` that is out. (TLC, `quint verify --backend=tlc --main=mutantEncryptBeforeApply
  --step=anyStep --invariant=s6EncryptAfterApply`; no fairness is involved, it is a safety
  property.)
* `mutantServeDuringLocked` (a serve is issued while a locked operation is queued or running):
  `s3NoCallWhileQueued` fails in 2 steps: `req_locked`, `req_srv` (`Serve` is emitted beside the
  queued operation, which then cannot start). (`quint verify --backend=tlc --main=mutantServeDuringLocked
  --step=anyStep --invariant=s3`; a safety property, no fairness.)
* `mutantCardBeforeCommit` (the card is recorded when the run ends): `s7CardOnlyCommitted` fails: a
  card operation runs, then its commit is refused, and the machine holds a card the store does not.
  (`quint verify --backend=tlc --main=mutantCardBeforeCommit --step=anyStep --invariant=s7`.)
* `mutantFoundNotLoaded` (the machine does not hold the founded document loaded): `s8FoundedLoaded`
  fails in 2 steps: `req_found`, then the founding's `Reply` finds the document not loaded.
  (`quint verify --backend=tlc --main=mutantFoundNotLoaded --step=anyStep --invariant=s8`.)
* `mutantRotationNeverClears` (a landed rotation leaves the key underivable, so every encryption
  rotates): `liveStalesStop` fails in 65s with a lasso in which two encryptions of one document
  keep making each other stale. Epochs wrap mod 4 in this mutant so the endless rotations stay a
  finite graph.

## Conformance

`boundary.py regen` runs TLC with `VIEW <<mach, envr>>`, prints every `(state, event, commands,
next state)` it evaluates, and writes the graph: `nodes` (text, see `node` in `boundary.py`),
`events`, `cmdsets` and a sparse `edges` row per node. It checks the graph is a function.

| fixture                | module         | nodes  | edges   | size    |
|------------------------|----------------|--------|---------|---------|
| `boundary.graph.json`  | `graph`        | 15,622 | 81,742  | 2.67 MB |
| `decrypt.graph.json`   | `graphDecrypt` | 4,462  | 25,050  | 0.71 MB |
| `serve.graph.json`     | `graphServe`   | 2,323  | 13,001  | 0.39 MB |
| `locked.graph.json`    | `graphLocked`  | 3,277  | 15,900  | 0.58 MB |

(That is more than the replay server's 1 MB: the state space of two concurrent encryptions beside
a locked operation is larger than a server's sessions. Adding a decryption to `graph` made it several times larger (15 MB before rotations were modelled),
which is why the decryption has its own configuration with one encryption slot.) Regenerate with
`python3 boundary.py regen`.

`conformance.rs` has two tests that load a fixture each and, for every node: reach it by replaying a
shortest path of the model's own edges against a fresh `KeyhiveBoundary` through a driver rig,
check the machine's state projects to the node (the machine and the driver's facts: the epochs, which
plans landed); check that the events the rig can apply (derived from the real machine's outstanding
calls and the rig's environment) are exactly the model's edges' events; and apply each event and
check the commands the machine emits and the node it lands in. A third test checks every method of a
trapped machine. A node reached in Rust that the model does not have, or an edge the model has
that the rig cannot take, fails.

What it does not cover: the trapped state is one node, so what a machine holds after a trap is not
compared (only that it emits nothing), peers and the prekey refill (above), and configurations
beyond the two exported (more documents, or three slots, are not in the graph; TLC checked the
larger `check` for the laws).

## Decisions

* **The hub restart stays.** the machine restarts a hydration that raced a hub move
  (it read stale rows), and `hubSettles` (the hub eventually stops moving a document) is the
  assumption liveness needs. In one hive only another process writing the same database moves the
  hub.

## Batches of changes

A burst of an author's changes for one document is prepared as one batch (see the Document
machine's notes on batches): one `prepare_encrypt`, one token, one `Command::Encrypt`, one apply.
The model abstracts what an encryption carries, so a batch of N changes is the same step as a
batch of one, and nothing here changed for it: law 10 (no `Encrypt` while an apply of the same
document is pending, `s6`) orders batches, and the changes of one batch chain *inside* the one call,
through keyhive's `prepare_encrypt_content(.., earlier)`. That chain is covered where it happens:
the fork's `prepared_encryption` tests and BeeKEM's `prepared_write` law 5, and in big_hive the
cipher conformance tests `a_batch_chains_in_the_fake` and `a_batch_chains_in_the_real_cipher`.
The TLC runs and the exported graphs are therefore unchanged; `regen --check` confirms the graphs
are still the model's.
