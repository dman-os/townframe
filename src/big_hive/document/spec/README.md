# Document machine: Quint model

`document.qnt` models the Document machine of [`document.rs`](../../document.rs) for one document
(its four state machines, its laws, the queue and bursts, parking and waking) together with the
environment that drives it: the driver that answers its calls, the Hub that forwards the change feed
and the epoch moves and asks it to stop, the handles that read and write, and the world (the tree,
the keys, the epoch). Every input of the Rust machine is a free event of the model, and the model
folds the flush that follows an input into the same step, so an edge of the model is `(node, event)
-> (commands, node')`. TLC explores each configuration's whole state graph. Four of the
configurations are small enough to export, and `conformance.rs` replays every edge of the exported
graphs against the real machine (the arrangement of
[`keyhive_boundary/spec`](../../keyhive_boundary/spec/README.md) and of
[`big_automata/replay/spec`](../../../big_automata/replay/spec/README.md)).

Files:

* `document.qnt`: the model, its laws as invariants and temporal properties, and the configurations.
* `document.py`: exports the configurations' reachable graphs (`regen`, `regen --check`).
* `park.graph.json`, `write.graph.json`, `writers.graph.json`, `mixed.graph.json`,
  `cancel.graph.json`: the exported graphs (checked in).
* `../tests/conformance.rs`: the Rust test.

## Running

The dev shell (`nix develop`) provides `quint` (`src/nix/formal-tools.nix`). TLC comes with it:
Apalache's jar bundles TLC and `quint verify --backend=tlc` runs it from there. The model's step
action is `anyStep`, so every command takes `--step=anyStep`. Run from this directory, **one at a
time**: `quint verify` starts an Apalache server on a fixed port (8822), so two runs at once make
the second fail with "Address already in use".

```sh
# Safety: invariants are state predicates of the module, comma separated.
quint verify --backend=tlc --main=check --step=anyStep --invariant=safety document.qnt

# Liveness: one temporal property per run gives one counterexample per property.
quint verify --backend=tlc --main=livePark --step=anyStep --temporal=liveParkWakes document.qnt

# A quick random search before a TLC run.
quint run --main=check --step=anyStep --invariant=safety document.qnt

# The conformance graphs and the freshness check CI could run.
python3 document.py regen
python3 document.py regen --check
```

Every TLC run in the results below was `timeout 1800`. A violation prints the trace (breadth first,
so it is a shortest one for an invariant). `safety` is all of the laws below; `s1Uncommitted`,
`s5Order`, `s6`, `s7`, `s9`, `sKeyOrder`, `noViolation` and the rest run one at a time.

## Configurations

`R` remote changes (committed by other nodes, their keys arrive on their own), `L` local changes
(writes and the changes of ingested bursts) that may be asked for in all, `W` the individuals that
write the document (one machine serves all of them), `Q` the queue's capacity.
"Atomic" is two abstractions of the driver that shrink the graphs (below).

| module                  | R | L | burst | W | Q | member | readable toggles | interest | atomic | for                                          |
|-------------------------|---|---|-------|---|---|--------|------------------|----------|--------|----------------------------------------------|
| `check`                 | 1 | 2 | 2     | 1 | 2 | 1      | yes              | yes      | no     | the safety run (with ghosts, undecided commits) |
| `checkWriters`          | 1 | 2 | 1     | 2 | 2 | 1      | yes              | no       | no     | the safety run with two writers              |
| `liveWrite`             | 0 | 2 | 2     | 1 | 2 | 1      | no               | no       | no     | the liveness runs of the write flow          |
| `livePark`              | 1 | 1 | 1     | 1 | 1 | 1      | yes              | yes      | no     | the liveness runs of parking and waking      |
| `graphPark`             | 1 | 0 | 1     | 1 | 1 | 1      | yes              | yes      | yes    | `park.graph.json`                            |
| `graphWrite`            | 0 | 2 | 2     | 1 | 2 | 1      | no               | no       | yes    | `write.graph.json`                           |
| `graphWriters`          | 0 | 2 | 1     | 2 | 2 | 0      | no               | no       | yes    | `writers.graph.json`                         |
| `graphMixed`            | 1 | 1 | 1     | 1 | 1 | 0      | no               | no       | yes    | `mixed.graph.json`                           |
| `graphCancel`           | 1 | 0 | 1     | 1 | 1 | 1      | no               | yes      | no     | `cancel.graph.json`                          |
| `mutant*`               |   |   |       |   |        |                  |          |        | see "Mutants"                                |

The graphs have no ghost variables; `check`, `live*` and the safety mutants have them.

## What the model abstracts

* **One document, one machine.** The Hub, the Write coordinator and the other documents are the
  environment.
* **Plans (law 4) are not modelled.** `prepare`, `apply`, `abort`, `HeldForPlan` and `Prepared` are
  left out, and with them law 4 and the refusal of plans while parked. The simulation
  (`sim/`, `tests/laws.rs`) covers them. A write is exactly the machine's own prepare, encrypt,
  commit and apply, one batch at a time.
* **A burst is one batch** (law 14). An ingested burst is one queue item, made on the live
  document all at once and sent as ONE `Prepare`, ONE `Commit` and ONE `Settle`, answered once. The
  batch is one revision of the tree (the tree is a list of sets of changes), landing whole or not at
  all, and a failure anywhere forgets the live document with every change of it. The `Prepare` and
  `Commit` commands carry the batch's set of changes; the rig also asserts the changes arrive in
  causal (ascending) order, which a set cannot say.
* **Fragments (law 13) are not modelled.** A boundary change's fragment rides the same `Draft`,
  encryption and commit as the change, and adds nothing the model has: no state, command, revision or
  answer differs. The rig's depth metric calls no hash a boundary and asserts no draft carries a
  fragment; law 13 (and its planted bugs) is the simulation's.
* **Write-at-heads, commit options and failing closures are not modelled.** `Edit::at`
  (`Rejected::UnknownHeads`, law 10), `CommitOptions` (law 11) and a closure that fails
  (`Rejected::Op`, `Rejected::Aborted`, law 12) change only what a write does inside its closure,
  which the model abstracts to "makes one change" (see below), and a refusal before any change ends
  the write in the flush that starts it, which the model's pump never has. The simulation covers
  them.
* **A denied encryption** (`Outcome::Denied`, `Rejected::Denied`) is the event `enc(denied)`: the
  write ends like a failed encryption (nothing was applied; the live document is thrown away; no
  fresh actor) but is answered `denied`. Part of the `FAILS` branch of every configuration.
* **Deterministic actors (Hub law 12)** are the Hub's: the machine only asks for a fresh actor after a
  commit that failed or was undecided (`NewActor`, modelled); which actor it is is not.
* **A change is an id.** Remote changes are `0..R-1`, local ones follow in the order they are asked
  for (a write is one, an ingested burst is `k` in a row, one batch). A document's content, and its heads, is the
  set of changes it holds: an automerge heads vector and the set of changes under it determine each
  other, so "the heads moved" is "the set changed". Changes never depend on each other beyond that.
* **Revisions.** A revision is an index in the tree plus one, so the tree's revision is its
  length; a remote change or a whole batch is one revision. `known`, `appliedRev` and the frontier's `frev` are the machine's, `wfrev` the stored row's.
  The model has no author filtering, so a published row names exactly the tree prefix at `wfrev`.
  Hydration compares this set with the rebuilt document. The same-revision cases where a change
  is withheld or restored are exercised with real Automerge heads in `tests/laws.rs`.
* **A read is a snapshot of the keys at issue.** A hydration or decryption answers with the tree as
  it is at the answer and the keys as they were when the call was issued (`hsnap`, `dsnap`). That is
  the race of a key that arrives mid-read: the answer says `blocked` for a change whose key has
  since arrived. The driver's own `seen` set is replaced by "the changes the live document does not
  hold yet".
* **The Hub's epoch move** is an event enabled when the world moved since the Hub last told the
  machine: a key arrived for content, or a membership change moved the epoch (and may revoke or grant
  readability). It carries the readability. The Hub's feed (`tree_changed`) is an event enabled when
  the machine does not know the tree's newest revision; an older or repeated one changes nothing and
  is not an event.
* **Calls are anonymous.** The machine's call id is the call out of its kind (one hydration or
  decryption, one encryption, one commit, one publication, one fresh-actor request); cancelled reads
  the driver has yet to report are a count (`stopping`).
* **Atomic cancel and atomic stop (graphs, not `check` or `live*`).** In `graphPark`, `graphWrite`
  and `graphMixed` the driver reports a cancelled read in the same step as its `Cancel` (so
  `stopping` stays 0), and a stop request and the driver's answer to it are one step. `graphCancel`
  (reports and requests as steps of their own, which cost four times the nodes) covers the machine
  with both. The model checks run without the abstraction.
* **The backoff** is a flag, not a ladder: a failed hydration, decryption or publication sets it,
  `tick` (the clock reaching the deadline) or an epoch move to a readable document clears it. The
  wait's length is not modelled.
* **Closures always make one change.** A write's closure neither fails nor changes nothing
  (`Rejected::Op`, a write that made no change), and an ingested change is never already held (the machine skips held ones, and answers at once if all are). The
  pump therefore never loops: no write finishes in the flush that starts it.
* **Failures.** A call may be answered `fail`, which the machine treats as `Failed`; a commit may
  report failure though it landed (`failLanded`, in `check`), which asks for a fresh actor. A commit
  reported failed that lands later (a zombie) is not modelled.
* **The idle clock** (`Command::Evictable`, `idle_ttl`) is left out; the rig sets `idle_ttl` so far
  away it never fires, and checks the machine's `evictable()` against the model's wherever a stop is
  asked. The Hub's `Stop` request is an event, and the driver's decision (`evictable() && the
  mailbox is empty`) is the rig's: the model's `stop_ans(ask)` is a request reaching an empty
  mailbox, `stop_ans(refuse)` one reaching a busy mailbox (only when the machine could have granted
  it).
* **A stopped machine is one node.** After `Stopped` the driver loop ends, so the model has only the
  stutter `none`.
* **Checkpoints (law 15).** The causal checkpoint's *trigger* is the machine's (`Command::Cover`,
  `cov`, `coverDue`, `coverStep`); its *rule* (`uncovered_heads` over keyhive's operation graph) and
  the write are the cipher's and the driver's, and the model has no operation graph, so no
  checkpoint is ever due here. The driver answers the question in the step that asks it (the rig
  calls `covered(Done)` as it records the command), so the model has no call in flight for it (the
  Rust machine's `covering` is always `None` between steps) and no answer event. `cov` is the
  applied revision last asked at (`-1` for none), cleared by every epoch move. The heads scope is not
  modelled: every document is in it (the scope is `heads_moved`, which no configuration toggles), and
  the Rust tests (`tests/laws.rs`, `checkpoint_trigger`) cover the out-of-scope document and the
  question in flight (evictability, a cancelled one asked again).
* **Audits and retraction (law 16).** The Keyline's watermark can rule out a change the live
  document applied, and only a revocation arriving after it was applied does so. The machine owns
  *when the backend is asked* (`Command::Audit`, state `aud` for the move owed and `audIn` for the
  call in flight, `auditStep`) and what the answer does (`rebuild`: the live document is thrown away
  and hydrated again once no write holds it, in `pump`); whether a change stands is the backend's,
  and the model has no Keyline. So the answer is the environment's free choice, the event
  `aud_ans` with the result `clean` or `retracted`. A retraction marks the frontier stale when
  the document goes cold (or if it already did), so a rebuild is owed even without readers.
  A publication in flight settles before hydration can take its snapshot. Unlike the checkpoint question the
  audit is a call in flight (the driver reads the Keyline, and `Document::audited` answers
  later), so its answer is an event of its own. The model lets a retraction be answered every
  time the machine asks, however little the world moved, which over-approximates the Keyline: a
  rebuild is always safe. The rebuild reads the tree like any hydration, so the model's content
  is unchanged by it; what it checks is the machine's behaviour around the rebuild (a write in
  flight finishes first, a decryption in flight is cancelled, the frontier is brought up to date,
  the handles are told, nothing is lost or answered twice). `epoch` sets `aud` for a readable
  document and leaves it alone for an unreadable one.
* **Handles.** One handle and one interest lease at most (a second changes no machine state but a
  count). Stale handles (`Rejected::StaleHandle`) are not modelled.
* **Writers.** A write, an ingested burst and the commands that leave for the cipher
  (`PrepareEncrypt`, the model's `Prepare`) and the Hub (`NewActor`) name the individual that wrote
  them: `Item.by`, `Built.by`, the events `req_write` and `req_ingest` (field `w`) and the commands'
  field `w`. The tree, the keys, the epoch and every law are the document's, so a writer is only a
  label the machine carries from the request to the commands of that write, and `NewActor` names the
  writer whose commit failed (law 12 is per document and individual). Every configuration but
  `graphWriters` and `checkWriters` has one writer, which keeps their graphs the size they were;
  `graphWriters` has two and only the write flow (no remote content, membership change, readability
  toggle or interest), so what it adds is the order of writers in the queue and the actor request
  of one writer's failed commit. A second `NewActor` cannot be out while one is (the call blocks
  the hydration, so no write can be in flight to fail), which is why the model keeps `aw` a flag
  and not a set; the Rust machine keeps a set of writers owed a replacement (`retire_actor`) for the
  reads that find a writer's own change held back, which the model does not have (below).
* **Actor ids** and the automerge bundles (`apply_found`'s stuck handling for an empty document) are
  not modelled; the rig's changes are independent and always apply. The machine's second reason to
  replace a writer's actor (a read gives the live document a change of that actor which it does not
  apply, `retire_actor` and `Live::held_back`) has no edge here, as before it had for the single
  actor.

## Properties

Safety, state predicates and ghost flags (the ghost `bad` collects a violation a step shows, so a
mutant is reported by `noViolation`; `GHOSTS` turns them on):

* **Law 1** (`s1Uncommitted`, flags `law1_read`, `law1_notify`): the live document holds a change
  that is not in the tree only while a write is in flight; no read is served and no notification is
  sent with heads that hold one.
* **Law 2** (flags `law2_fifo`, `law2_order`, `law2_base`, structural `sQueueOrdered`): the queue is
  served first in, first out, each write lands in submission order, and is made on a document that
  holds every change that landed before it.
* **Law 3** (flags `law3_ack`, `law3_read`): a write is answered only once its change is in the tree,
  and a read sees every write answered before it.
* **Law 5** (`s5Order`, `s5Current`, `s5NotAhead`, `s5Quiet`, flag `law5_pub`):
  `frontier_rev <= applied_rev <= known_rev`; a current frontier is at the applied revision; the
  stored row is never ahead of the tree, nor the machine's ahead of it; a published frontier holds
  the heads of the tree at its revision; and a readable live document that is up to date with
  nothing in flight or queued, and not backing off, has a current frontier.
* **Law 6** (`s6`): a parked or blocked document waits only on content whose key the Hub has not yet
  announced, and a read in flight began after the last announcement. This is the no-lost-wake law as
  a safety property: an epoch move that finds a read in flight cancels it, so no call outlives the
  announcement of a key it did not see. An unreadable document is excluded (it stays parked through
  an epoch move, and the grant that makes it readable is the next one).
* **Law 7** (`s7`, flag `law7_stop`): an evictable machine holds nothing uncommitted, and a stop is
  granted only to one.
* **Law 8** (flag `law8`): no `Hydrate` or `Decrypt` is issued while the machine is unreadable.
* **Law 9** (`s9`): whenever a handle is open and the subscriber has heard of the document, the
  document is live and no write is in flight, what the subscriber heard last is the document's heads
  (ghost `heard`: set when the handle opens on a quiet live document and by every `Notify`). The
  hydration clause (a hydration that ends on other heads than the ones last announced notifies) is
  what keeps it true after a failed write whose remote content was applied quietly.
* **Law 14** (flag `law14_atomic`, and `law3_ack`): a batch lands whole: after its commit the tree
  holds every change of it, and the ticket is answered only then. `mutantPartialBatch` lands the first
  change only.
* **Law 15** (`s15`): a live, readable, up-to-date document with no write in flight has asked the
  checkpoint question about the revision it applied (so the trigger is never missed), and `cov` is
  never ahead of the tree. An evictable machine owes no question (`evictable` includes `not(coverDue)`,
  which `s7` and the stop's guard use).
* **Law 16** (`s16`): a live document with no audit in flight owes none (`aud` is clear, so a move is
  never missed; the ghosts `moves` and `asked` (kept only with GHOSTS, so the graphs are unchanged) also make a forgotten trigger a violation: a live document with no audit out has asked since the last readable epoch move; planting the omission fails `livePark` at once), and `rebuild` is set only on a live document (`goCold` clears it). An evictable
  machine owes no audit (`evictable` includes `not(audIn)` and `not(audPending)`). A hydration
  never overlaps publication. A readable cold document with a stale frontier can wait only for
  backoff or a replacement actor; dropping the last interest cannot strand it.
* **The key's order** (`sKeyOrder`): at most one preparation (a batch) is unsettled, and it is exactly the
  write in flight, so a batch's encryption is prepared only after the previous one was settled. (The Rust
  rig also checks the order of the machine's own commands: `PrepareEncrypt` never follows a
  `Commit` that was not settled by a `SettleEncrypt` before it in the flush.)

Law 4 is not modelled (above).

Liveness, `fairness implies ...`:

* `liveParkWakes`: a readable parked or blocked document whose keys have all arrived (and that the
  Hub has not stopped) does not stay so.
* `liveRead`: every read is eventually answered (served, or refused as unreadable).
* `liveWrite`: every write and every ingested burst is eventually answered (`owed` ghost: a ticket
  leaves it only when `Reply` or `Ingested` is emitted for it; answered includes a refusal).
* `liveStop`: a stop request is eventually answered, granted or refused.

### Fairness assumptions

Weak fairness only (an action that stays enabled is eventually taken), family by family, and each
property gets only the ones it needs:

| property        | assumed                                                                        |
|-----------------|--------------------------------------------------------------------------------|
| `liveParkWakes` | the Hub's epoch moves are delivered (weak fairness of `epoch`, enabled while the world moved since the last one) |
| `liveStop`      | the driver answers a stop request that reached it (`stop_ans`)                  |
| `liveRead`, `liveWrite` | every call the machine has out is eventually answered or cancelled: hydrations, decryptions, encryptions, commits, publications; cancelled reads are reported; the fresh actor arrives; the clock reaches a backoff's deadline (`tick`); the feed and the epoch moves are delivered; **and** failed answers stop (`eventually(always(not a failed answer))`: a retried read does not fail for ever, or its backoff never ends); **and** the keys of the tree's content eventually arrive (weak fairness of `key`: a read of content with no key cannot be answered before) |

Not assumed, and left to the environment: opening and dropping a handle, interest leases, requests
(reads, writes, ingests, stops), remote commits, membership changes. The remote commits, the
membership changes and the local changes are finitely many in every configuration (budgets), so
the epoch moves and the feed are too; a hub that moved the epoch for ever would starve every read
(each move cancels the read in flight), which is the boundary spec's `hubSettles` and holds here by
construction.

## Results

TLC on mothership-alpha, 2026-11-27 (a machine shared with other lanes, so wall times are
indicative; "wall" below includes about 45s of compilation per run). The model was brought up to the
machine of laws 10 to 14 (a burst is one batch, `enc(denied)`) and every number below was rerun on it.

**Safety.** `check` (`safety`, ghosts on): holds, exhaustive (rerun with law 15 and the `cov` variable, lane 95, 2026-11-28): 209,468,570
states generated, 30,340,417 distinct, TLC 34m35s (wall 35m34s, on a loaded machine; includes `s15`).
`livePark` (`safety`) and the liveness runs and mutants below were NOT rerun for the `cov` variable
(they are the numbers of the model before it); the four conformance graphs were regenerated.
No law is violated by the machine as modelled.

`checkWriters` (`safety`, two writers, ghosts on): NOT run to exhaustion. TLC was stopped by
`timeout 1700` (on a machine loaded by other lanes) after 70,408,624 states generated, 11,987,086
distinct, 3,479,247 on the queue, with no violation; `quint run --main=checkWriters
--invariant=safety` (2,000 random traces of 40 steps) finds none either. The writer adds no
state beyond a label on the queue and the write in flight, so the laws are the one-writer
laws; what the run covers that `check` does not is a queue and a failed commit with two writers.

**Liveness** (all hold):

| property        | module      | states generated / distinct | wall    |
|-----------------|-------------|-----------------------------|---------|
| `liveParkWakes` | `livePark`  | 4,606,212 / 613,341         | 4m12s   |
| `liveRead`      | `livePark`  | 4,606,212 / 613,341         | 9m54s   |
| `liveWrite`     | `livePark`  | 4,606,212 / 613,341         | 6m45s   |
| `liveStop`      | `livePark`  | 4,606,212 / 613,341         | 4m35s   |
| `liveWrite`     | `liveWrite` | 96,369 / 18,401             | 1m20s   |
| `liveRead`      | `liveWrite` | 96,369 / 18,401             | 1m02s   |
| `liveStop`      | `liveWrite` | 96,369 / 18,401             | 49s     |

**Mutants.** Each turns off one behaviour of the machine, and the property that needs it fails.
States are those TLC had generated at the counterexample; time is TLC's to the counterexample:

| mutant                  | what is off                                                                 | fails              | states generated / distinct | TLC time |
|-------------------------|-----------------------------------------------------------------------------|--------------------|-----------------------------|----------|
| `mutantNoCancel`        | an epoch move leaves the read in flight alone                               | `liveParkWakes`    | 55,728 / 16,021             | 4.4s     |
|                         |                                                                             | `liveWrite`        | 702,546 / 138,813           | 1m05s    |
|                         |                                                                             | `s6` (`safety`)    | 272 / 234                   | 1.2s     |
| `mutantParkedStays`     | an epoch move does not send a parked document back to cold                  | `liveParkWakes`    | 97,635 / 26,075             | 4.2s     |
|                         |                                                                             | `liveRead`         | 1,090,305 / 216,506         | 1m05s    |
| `mutantPartialBatch`    | a burst's commit lands only its first change (law 14)                       | `safety` (`law14_atomic`, `law3_ack`) | 3,840 / 1,452 | 1.8s |
| `mutantStopWaits`       | a stop the machine cannot grant waits instead of being refused              | `liveStop`         | 67,304 / 15,545             | 4.3s     |
| `mutantNoHydrateNotify` | a hydration does not tell the handles (law 9)                               | `s9` (`safety`)    | 225,752 / 52,968            | 4.1s     |
| `mutantNotifyDuringWrite` | remote content applied during a write notifies at once (law 1)            | `safety`           | 45,750 / 14,691             | 2.0s     |
| `mutantLifo`            | the queue is served last in, first out (law 2)                              | `safety`           | 865 / 500                   | 1.4s     |
| `mutantReadsDuringWrite`| reads are served while a write is in flight (laws 1 and 3)                  | `safety`           | 710 / 432                   | 1.4s     |

`mutantBurstDrops` of the earlier model (the rest of a burst not put back in the queue after a change
landed) is gone with the design it mutated: a burst is one batch now, so there is no rest to drop.
`mutantPartialBatch` is its successor, the failure the batch design exists to prevent.

`mutantNoCancel` is the lost wake of 56430211: a read that began under the keys from before an epoch
move answers `blocked` for what the move unlocked, and nothing wakes the document from that. The
shortest trace of `s6` (3 steps): `open` (a handle makes the document hydrate), `key` (the key
arrives), `epoch` (the Hub announces it). With no cancel the hydration in flight began before the
announcement, so it answers `blocked` for the key just announced and the document parks with every
key present and nothing left to wake it (`liveParkWakes` shows the lasso). `mutantStopWaits` fails because a stop refused is what answers it when a handle
holds the machine: the fairness on the driver's answer is not enough if the answer is withheld until
`evictable`.

## Conformance

`document.py regen` runs TLC with `VIEW <<st>>`, prints every `(state, event, commands, next
state)` it evaluates, and writes the graph: `nodes` (text, see `node` in `document.py`), `events`,
`cmdsets` and a sparse `edges` row per node. It checks the graph is a function.

| fixture              | module         | nodes | edges  | size    |
|----------------------|----------------|-------|--------|---------|
| `park.graph.json`    | `graphPark`    | 2,509 | 15,923 | 0.41 MB |
| `write.graph.json`   | `graphWrite`   | 2,749 | 14,446 | 0.45 MB |
| `writers.graph.json` | `graphWriters` | 644   | 3,137  | 0.11 MB |
| `mixed.graph.json`   | `graphMixed`   | 3,098 | 17,624 | 0.53 MB |
| `cancel.graph.json`  | `graphCancel`  | 8,073 | 52,849 | 1.34 MB |
| total                |                | 17,073 | 103,979 | 2.85 MB |

Counts after ordering hydration behind publication and keeping a retracted frontier stale across
`goCold`. Nodes are the machine's whole projection, including each queued write's and the write in
flight's writer. `graphWriters` has no membership changes and is unchanged (3,183 states generated,
666 distinct).

Regenerate with `python3 document.py regen` (about 10 minutes; `regen graphWriters` alone, or any
other module by name, takes under two). `quint compile` starts an Apalache
server on a fixed port, so the exporter retries while another `quint` holds it.

`tests/conformance.rs` has one test per fixture that, for every node: reaches it by replaying a shortest
path of the model's own edges against a fresh `Document` through a driver rig, checks the machine's
state projects to the node (the machine, the rig's driver and the world: the tree, keys, epochs and
the Hub's view); checks that the events the rig can apply (derived from the real machine's
outstanding calls and the rig's world) are exactly the model's edges' events; and applies each event
and checks the commands the machine emits and the node it lands in. A node reached in Rust that the
model does not have, or an edge the model has that the rig cannot take, fails. Sanity of the test
itself: with `epoch_moved`'s cancel of the read in flight removed from the machine, the parking and
writing tests fail at the first epoch move.

What it does not cover: configurations beyond the exported (two remote changes, three local ones,
longer bursts), plans, the idle clock, and the abstractions above. TLC checked the larger `check`
for the laws.

## Decisions

* **The wake is the Hub's.** A parked document is woken by `epoch_moved`, never by the arrival of a
  key itself: `liveParkWakes` assumes the epoch move is delivered, and law 6 (`s6`) is the part that
  needs no assumption.
* **A tree change wakes a parked document too.** A key can also arrive inside content: a write's
  envelope lists the key of each predecessor it names, and keyhive's causal decrypt follows it, so
  no epoch moves. The `feed` step sends a parked document back to `cold` (as it sends a blocked live
  one to `behind`), as old big_repo re-walked a pending document on every received session. The model
  reads the tree when a hydration answers, so it has no hydration that answers for a revision older
  than the feed's; the machine does not park on one (`Document::hydrated`), which the model cannot
  say and law 6's second test in `tests/laws.rs` pins.
