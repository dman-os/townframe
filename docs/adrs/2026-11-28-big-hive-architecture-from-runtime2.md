---
status: accepted
date: 2026-11-28
alias: ADR 064
related: [big-automata-machines-and-drivers, the-frontier-part-store, big-hive-storage-and-the-write-model, browser-runtime]
---

# big_hive's architecture: what carried over from big_repo's runtime2, what was changed on purpose, and why

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-26 to 2026-11-27.
The execution-model draft (`docs/scratch/big-hive-runtime.md`) is "aspirational": module docs in `src/big_hive`
become the authority as each part lands.

**Evidence:** [`docs/scratch/adr-evidence/064.md`](../scratch/adr-evidence/064.md).

**Related:** [ADR 062](2026-11-28-big-automata-machines-and-drivers.md) (the machine and driver convention),
[ADR 063](2026-11-28-the-frontier-part-store.md), [ADR 065](2026-11-28-big-hive-storage-and-the-write-model.md),
[ADR 039](2026-11-19-browser-runtime.md).

## Context

`big_repo` took about six months, with a first runtime before it. Its `runtime2` (a hub, per-document workers and
a handful of singleton workers) worked, and is the thing big_hive replaces. A port that copies runtime2's *shape*
inherits its defects; a port that ignores its *behaviour* loses what six months found. This ADR records which was
done where.

What was wrong with runtime2, found by reading it (hub 4.3k lines, native 2.8k, doc worker 2.3k):

- **Not sans-IO.** Workers called injected async IO traits (`DocIo`, `RuntimeIo`) inline, interleaving decisions and IO.
  A simulation cannot choose where a crash happens, cannot reorder outcomes deterministically, and cannot see the
  durability points. That is why its worst bugs (memory before disk, an event firing before the data was durable) were
  invisible to its tests.
- **The hub decided and spawned.** Spawned futures also decided (retry, reply to the caller). Counters tracked in-flight
  work.
- **Mutation before durability.** The caller mutated the live automerge document on its own thread before persisting.
  Commits, key rotations and fragments each persisted in separate transactions.
- **Four walkers** (group-part, causal-checkpoint, frontier, prekey janitor) read one admission log with four progress
  rows; unbounded channels and mailboxes gave no backpressure; many tasks existed only to keep memory and disk in line.

## Decision

### 1. The topology stays; an actor becomes a machine plus a driver

- Kept: a hub that routes and starts things, one actor per open document (so documents still spread across
  tokio tasks on a multi-threaded runtime, and the same shape works single-threaded), a few singletons, short-lived work.
- Changed: each actor is a **machine** (pure state: input in, commands out) plus a **driver** (the loop that does the
  IO), following ADR 062. A request is a command with a `CallId`; its outcome returns as an input. Spawned futures do
  IO only; every decision is in a machine. `now` is passed in; machines expose `next_due`. Mailboxes are bounded and
  sized from the machines' own windows.
- **This, over** keeping runtime2's actors and faking its IO traits: the bugs listed above live exactly where a fake
  cannot reach.

### 2. The hub owns policy only; reads leave it

- The hub machine decides which documents are alive, who hears what changed, which documents catch up and when, and
  (ADR 066) which sessions exist. It composes the other machines and routes; it does not re-implement them, and it
  holds none of the Document machines (it says that one starts or stops).
- Read-only questions (does this tree exist, do we hold doc state, what is stored) **leave the hub**: storage is the
  coordination point, so a handle answers them from a read snapshot. Lease, fence and release tasks, the
  `release_lease` task per routed message, and the ordering hacks (`DocSyncRoundDone` to order a round after
  session events) are dropped.
- **This, over** a hub that is the single path for everything: most of runtime2's hub was plumbing for those queries.

### 3. One hub per hive; one driver loop per document

- Not one loop per hive and not one per hive-and-document set. The hub is the multiplexer; each document machine
  keeps its own driver task so documents scale across tokio tasks. The initial proposal, one loop per hive holding every
  document, was refined by the operator: the point is that every message is routed through the hub, which does not
  itself do the work.
- A hive is one node's view of one graph. Whether one process holds several is ADR 066's question, not this one's.
- Revised 2026-11-28: the hive acts as several **individuals** over one database (ADR 066), and the machines widened by a key, not by new states. The Hub stays one per hive and keys its connections by (individual, peer, connection), so a peer may reach several of our individuals at once and a reconnect replaces only that connection (`0b7410e5`, `99611241`; `close_connection` ends exactly one). A Document machine is per **view**, a (document, individual) pair (`833fe198`): what an individual can decrypt differs, so the materialized document does too. The translator, the executor, the actor base and the sync policy are per individual.

### 4. The four walkers and the janitors do not survive as workers

- **Group-part worker:** membership and access rows are written **in the transaction** that changes membership
  (the keyhive boundary's locked path). The "affected documents of an event" decode survives as a pure function inside
  the boundary.
- **Prekey janitor:** refill is a boundary reaction inside the write plan.
- **Frontier worker:** replaced by the Document machine publishing (ADR 063).
- **Causal-checkpoint worker:** only the concurrent-epoch gap remains, as a check on the write path (ADR 065 §10). Revised 2026-11-28: built (`dab760f8`, `214c289c`). The Cipher decides whether a checkpoint is due (`uncovered_heads` over keyhive's operation graph, reading each head's epoch from its ciphertext, because a commit that arrived by sync has no epoch column), and the Document's **driver** asks after a read applied what it found and after a local write's commit, then writes the commit itself. The Document machine never sees it: a checkpoint is no change of the document, and only the drivers hold the operation graph. This puts the *deciding* in the cipher and driver, against the rule that machines decide; the alternative, a cover request in the machine, is recorded in the known-problems ledger (P4) and was not taken.
- **Keyhive dispatcher:** target selection moves into the boundary, the debounce becomes `next_due`, the send is the driver's.
- **This, over** porting each worker as a state machine: "most of these aren't state machines; they're incremental
  maintainers of derived state that follow a stream and do idempotent per-key work". The real machines are few: the Hub,
  the Document (with materialize and checkpoint logic as sub-modules), the Write coordinator, the Keyhive boundary, and
  big_automata's sync machine, plus the Interest and Session machines of ADR 066.

### 5. The Keyhive boundary is the one owner of the in-memory keyhive

- Revised 2026-11-28: one actor *per individual*, under one loop: each individual has its own boundary machine and a lazily opened keyhive instance, and the loop holds what spans them (one exclusive lock over all machines, every instance reopened when a locked operation fails, other individuals' views of a document a locked operation moved evicted). The reason is that every law of the boundary machine and its Quint model is about one keyhive instance, and each stays exactly true for an individual's own machine (`3d0cb637`; see ADR 066 decision 3).
- Every call into keyhive goes through one actor: hydrating a document, preparing and applying encryption, membership
  changes and incoming keyhive events (under the lock and our transaction), choosing which peers to notify, the prekey
  refill policy. Keyhive is touched from one place, and that is where its lock lives. Independent encryptions may run
  concurrently (keyhive locks per document); only membership changes and ingest take it exclusively.

### 6. There are four write paths, each with its own committer

| Write | Path | Who commits |
|---|---|---|
| a local write to one document | the Document machine | the Document machine, own transaction |
| a local write to several documents | the Write coordinator | the coordinator, one transaction for all |
| remote content by sync | subduction into our sedimentree `Storage` | storage, own transaction; the change feed then wakes the Document |
| keyhive changes (membership, remote keyhive events) | the Keyhive boundary under the keyhive lock | the boundary, own transaction |

- Remote commits do not go through the coordinator and need not: automerge merges in any order, so a remote change that
  lands during a local plan is harmless; the plan's commit simply carries the heads current then.
- **The coordinator is narrow on purpose.** It exists only to make "N documents, one transaction" work without deadlock.

### 7. One API, two paths behind it

- Every local write, single or multi-document, enters through `submit(Vec<(DocId, Work)>)`. Revised 2026-11-28: `submit` first asks whether the acting individual may write every document of the plan (current effective power Edit or more) and answers `PlanError::Denied` before either route prepares anything; old `big_repo` refused a local write the same way (`has_doc_write_access`) (`57666586`). A plan of one document is
  delegated to the Document machine, which runs the same protocol with n = 1 itself; two or more documents use the
  coordinator.
- **This, over** routing every write through the coordinator (the operator's phrase was "the multi doc and single doc
  stuff should be backed by the same backend API"): a single-document write is a one-lock transaction that waits on nothing
  but its own commit, so it cannot join a deadlock cycle; commits serialize in SQLite regardless, so the coordinator has no
  ordering job; it saves four round trips (prepare, prepared, apply, reply); and the Document machine's own path batches a
  burst of writes to one document. The operator confirmed a reason existed once asked.
- The laws hold for n = 1 as well, which is how the coordinator is simulated.

### 8. Per-document admission order

- A plan starts only when its documents are disjoint from every plan in flight, and waits behind every earlier plan that
  shares a document (a FIFO lock queue per document); a plan sharing nothing with those ahead starts at once, even past a
  blocked plan. Because this is the only place plans start, two overlapping plans cannot wait on each other in a cycle.
- **This, over** a plan waiting behind *any* earlier queued plan (global FIFO): unrelated writes should run in parallel.
- Where both paths meet, the Document machine serializes all local writes to its document in arrival order: a single write
  waits for a plan holding its document, and a plan waits for a single write in flight. Whichever is second is built on
  committed state; if a plan aborts, the document re-hydrates before the next write runs.
- The machines map to database concurrency control (strict two-phase locking per document, conservative 2PL for plans,
  commutative CRDT merges needing no lock, SQLite as a global commit lock, `rev`/`frontier_rev` as log sequence numbers),
  which tells us what to measure (hold time split into prepare, encrypt and commit; queue wait; commit latency;
  membership-change wait for the exclusive lock) and what levers exist if it matters (encrypt before taking a slot, group
  commit across unrelated writes). They are measured later, not designed in now.

### 9. What was deliberately not carried over

- Per-event transactions; in-memory mutation before durability; the `CgkaOp` listener firing before the op is durable;
  the sequential persist loop; re-reading the whole tree on every sync session (the hub's change feed delivers only what is
  new); a causal checkpoint minted after every membership change (ADR 065 §10); leases whose drop `try_send`s to the hub
  and `unreachable!`s on a full channel; a log-and-continue maintenance loop; unbounded channels.
- Not ported: test seams such as `wait_for_quiescence`; public conditions replace them. Daybook is legacy and ignored.
- Revised 2026-11-28: the public conditions exist, as caller-driven sync (`src/big_hive/facade/sync.rs`). `sync_doc_with_peer(by, doc, peer)` pulls the document's tree over the acting individual's session (the same pull a fetch makes, no second pipeline) and then waits on `HubHandle::settled`, answering a `SyncDocReceipt`: `Applied` (applied and the frontier published), `Stored` (stored; this replica cannot read it), or `Pending { blocked }` (keys missing). `sync_keyhive_with_peer(by, peer)` runs a keyhive round that began after the call and waits for its events to be durable and for the Hub to have been told which documents they moved. A caller that gives up drops the future, which changes nothing in the hive. Their errors are typed (`NotFound`, `Unauthorized`, `Policy`, `TransportError`, `Disconnected`, `Draining`), and a refused ask registers no document (`5737fd88`, `7b158a33`, `bbcb1d74`, `57666586`). The hive keeps itself in sync through the connection's part driver and the Hub's rounds; these are for a caller that must *know*.

### 10. What was carried over on purpose

- The spirit of `BigRepo` and `BigDocHandle`, as `BigHive`/`BigDocHandle`, keeping old names where the semantics carry.
- Subduction as the **serving** layer; keyhive rounds over `subduction_keyhive`; the part store (ADR 061); ephemeral wrapped
  from upstream `subduction_ephemeral`; the interest and lease idea with a 30 s grace; the old behaviours, as coverage rather
  than a mechanical port (ADR 069).
- The handle's locking semantics **change**: no exclusive closure lock; the transaction commits on the live document and
  reads wait until it is durable; remote changes may apply in between; several documents are held through a handle that
  locks them in a fixed order.

## Consequences

- Deterministic simulation can crash at every durability point. Policy lives in machines and IO in drivers, so the same
  code runs on native, `wasm32-wasip3` and the browser.
- Two write paths implement one protocol; both must be kept equivalent. Single-document writes skip the coordinator's
  deadlock protection by being one-lock, which is an invariant of the Document machine.
- The hub is much smaller and holds no IO. Everything runtime2 did through hub round trips (queries, leases) is now a handle
  reading storage or a Document input.
- Anything above big_hive that relied on the old exclusive closure lock must be audited (lane 52's write-at-heads exists
  for this).

## Deferred

- The two-path equivalence suite described in the Review notes (one law suite, both routes for n = 1, planted bug).
- Measuring the database-theory levers (group commit, encrypt-before-slot, optimistic validation for plans).
- The keyhive access-delta feed and the cabinet-side walkers (ADR 063).
- Cheaper aborts, backoff tuning and the O(objects) scan on session loss (delegated, left to measurement).
- ~~Extracting the shared driver loop into `kit` once three drivers repeat it (ADR 062).~~ Done (`ee14b40d`, `src/big_automata/kit/calls.rs`); the Hub and keyhive drivers use it, and its law 9 (a loop never awaits inline without polling its pool) came out of deadlocks in the Hub (`43ad6f61`). Revised 2026-11-28.

## Review notes

These are critique, not decisions.

- **Two paths, one law: my judgement of the reasoning.** The operator was persuaded by the lead's account (single-document writes are one-lock transactions that cannot join a deadlock cycle; commits serialize in SQLite so the coordinator has no ordering job; four fewer channel hops; the Document machine batches a burst). I agree with the first, second and fourth, and I think they are the real reasons: the first two show the *coordinator's admission* is unnecessary for n = 1, and the fourth is a capability the coordinator lacks (a plan cannot hold two batches of one document, because every encryption of a plan is prepared before any of its commits lands, so the second batch could not find the first's keys; the Document path can queue and batch successive writes). I **disagree** with weighting the third: "four round trips" is an unmeasured claim (the lane was told to measure it and I found no measurement), and a hop inside one process is microseconds next to an encryption and a SQLite commit. And the first two arguments justify skipping *admission*, not re-implementing *prepare, commit, apply*. The honest cost is not speed but that one protocol now has two implementations, in a machine whose whole value is that its laws can be checked. The Document queue does share a single `build` step for `Queued::Write` and `Queued::Plan`, which limits the duplication to the commit step; but nothing checks that the two commit steps stay equal when one is edited.
- **How to check that the two paths stay equal: one law suite, run against both.** Express the laws over the public `submit` and an oracle (per document, the committed changes in order; for the frontier, the heads of the last applied change). Generate the same scenarios (writes, ingests of 0, 1 and many changes, bursts, a remote merge landing mid-write, a failed commit, a stale epoch, a denied write, a restart) and run each twice: once as it routes today (n = 1 to the Document machine) and once with n = 1 forced through the coordinator (a test-only setting). Assert identical **observable** results: the rows committed (modulo plan ids), the outcome mapping (`Stale`/`Failed`/`Denied`), per-document landing order, the frontier row and revision, and what a held read sees. Add a planted bug to one path (skip the epoch check, or apply before commit) to show the suite fails when the paths differ. The coordinator's own simulation already runs the laws at n = 1; this reuses them rather than adding new ones.
- **"Handles read a storage snapshot" and "reads are held until durable" are in tension.** Reads that need the live
  document (the closure on a handle) wait on the Document machine; storage questions read a snapshot. The ADR states both;
  the boundary between them (which reads may see a not-yet-applied remote change) is not written down anywhere I found.
- **Global per-document FIFO can convoy.** A long plan holding document A blocks single writes to A and plans touching A, with
  a window (`max_plans`) bounding in-flight plans. Nothing observes convoys; the "levers" list assumes measurement that
  has not happened.
- **The hub's shutdown and draining** are described as an explicit state in one design table but this ADR does not say who owns
  ordering of machine shutdown against driver loops; the repo's rule (reverse construction order) is not tied to it.
- **The hive is "one graph, one view" here and N identities in ADR 066.** The operator himself noted the apparent tension
  ("I'm not even sure we can have multiple hives"); 066 resolves it by sharing the graph and multiplying identities. At first this
  ADR's machines (one Keyhive boundary, one `us`) did not support it; since 2026-11-28 they do (see decisions 3 and 5, revised above).
