---
status: accepted
date: 2026-11-28
alias: ADR 063
related: [big-automata-membership-is-not-authorship, big-automata-one-stamped-log, big-hive-architecture-from-runtime2, delta-walker]
---

# The frontier part store: how big_hive publishes automerge heads, and why it is not a worker

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-26 to 2026-11-28. Decision 6 (the frontier is local, only sedimentree heads sync) landed as `d1848272`, which also dropped the frontier's group-part membership; lane 73 restored that membership in a local-only scope (decision 2, `bb0d83ac`). Revised 2026-11-28 for the heads scope (decision 7), the Hub's wake on a tree change (decision 3) and the landed state of lane 73.

**Evidence:** [`docs/scratch/adr-evidence/063.md`](../scratch/adr-evidence/063.md).

**Related:** [ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (parts, membership),
[ADR 061](2026-11-28-big-automata-one-stamped-log.md) (the part store it is a scope of),
[ADR 064](2026-11-28-big-hive-architecture-from-runtime2.md) (the Document machine that publishes it),
[ADR 008](2026-09-15-delta-walker.md) (the consumers' walkers).

## Context

Everything downstream of a document, that is the cabinet's datum-set index, blob projection and permissions,
and `big_node`'s access-driven peer wants, runs on one signal: **a document's automerge heads changed**.
That signal is the **frontier**: a published `(document, heads)` that consumers follow (in `big_repo` per group part).

In `big_repo` it was produced by a singleton, the automerge frontier worker (AFW). It followed two walkers
(sedimentree changes, keyhive key arrivals), acquired the document *through the hub*, waited up to 30 s on
`await_cgka_ops_count` for the document worker to catch up on CGKA ops, wrote three or more transactions
into a **frontier part store** (a part-store scope whose objects are `(doc -> heads)` and which are made
members of the **same group parts as the document**), and retried every second. A lost wakeup cost the full 30 s.
This is also why remote content *hydrated* on arrival at all: the frontier needs the materialized heads.

big_hive's frontier replaces that worker. This ADR records what it publishes, where it lives, who writes it, and
one thing it must not do.

## Decision

### 1. The frontier is a derived row per document, published by the Document machine

- A frontier row is `(document, automerge heads, the tree revision it reflects)`; the tree revision is the
  document's `frontier_rev`. It is written **by the Document machine**, not by a separate worker.
- **Local writes:** the heads after the change are known before commit, so the frontier row goes into the
  **same write plan** and commits atomically with the change. A consumer can never see a committed change whose
  frontier is behind by design.
- **Remote content:** the Document machine already hydrates to materialize it; after applying, it publishes the
  new heads in a transaction. `frontier_rev <= applied_rev <= known_rev`; a frontier is never ahead of what was applied.
- **This, over** a worker: the worker's two inputs (tree changes, key arrivals) are both inputs the Document machine
  already has; its 30 s wait existed because it was a *separate* actor racing the doc worker; and publishing in the
  change's own transaction is strictly better than polling for it.

### 2. It is a part-store object in a local-only scope, with group-part membership, not an okv row

- The frontier is an object in a **frontier scope of the part store** (ADR 061): its payload is the heads and the revision the row reflects, and it is rev-stamped, so local consumers follow it through `RevStream` and get
  replay-then-live for free. It is written in the same transaction as the change.
- It is a **member of every group part the document's own object is a member of**, within that scope. Membership is written in the same transaction as the document's group-part membership: the parts are resolved **inside** the
  commit transaction, **after** the plan's own membership rows, so a membership change that lands between building a plan and running it is followed, not raced. This is how old `big_repo`'s `automerge_frontier_group_scope` worked.
- **The scope is local-only: it is never served to a peer** (decision 6). Group-part membership is what lets a consumer follow the frontier per group part (the datum-set index, blob projection, `big_node`'s access walker); the scope boundary is
  what keeps it off the wire. Membership and being replayable are separate: replay serves the parts of the synced scope, never this one.
- **This, over** a plain `doc -> (heads, rev)` okv row, which was the first proposal. The operator's requirement (2026-11-26, and still standing): "it's not just about a row, a simple doc ID heads row. We also want to know which group parts
  the document comes from, which is similar to what the work group part does."
- **A history to remember:** the first correction (`d1848272`, lane 69) made the frontier local by joining it to *no part at all*, which dropped this requirement. The operator says that was wrong. Lane 73 restored the membership inside a
  local-only scope that is never served (`bb0d83ac`: a frontier is a member of `executor::frontier_part` of each group part its document's object is in; nobody is granted those parts; `BigHive::frontier_part_store` lists them for a local consumer).
- A revoked principal's frontier must not remain in a part it no longer belongs to (a bug found and fixed in the content path); the membership is therefore removed with the document's own.

### 3. Staleness is a number, and unreadable documents are never hydrated

- A readable document whose tree revision is ahead of its `frontier_rev` is **stale**. The hub finds stale
  documents from the sedimentree change feed (and by one query at startup) and wakes their Document machines
  through a keyed scheduler with a concurrency limit. A document whose keys have not arrived **parks**, keyed by
  document, and wakes when its keyhive **epoch moves**. Revised 2026-11-28: it also wakes on a **tree change**
  (was: only an epoch move), because content that arrives can carry the key of what is blocked, through a
  descendant's envelope, and that makes no epoch move; a hydration that read an older tree than the one now known
  reads again instead of parking on its stale answer (`aa9ef9ac`; old `big_repo` re-walked a pending document on every
  received session).
- **Unreadable documents are never hydrated.** (Operator: "we only need to hydrate ... if we have read access to the
  document, so that is an optimization".)
- **This, over** the worker's 30 s wait and 1 s retry: the stall chain (AFW to hub to doc worker, then AFW parks up
  to 30 s on a barrier waiting for a retry the hub triggers on `CgkaOp`) is replaced by parking on a value that
  actually changes.

### 4. The frontier row will carry the keyhive epoch

- The old frontier event carried a `causal_epoch` beside the heads. big_cabinet's datum-set index re-indexes when
  either changes, because content that was blocked may now decrypt. The new row had no epoch, so downstream
  consumers lost the signal ("gap 6"). **Built** (lane 119): the payload carries `epoch`, keyhive's per-document
  key epoch (`kh_doc_epoch`, bumped by every CGKA operation), as the Document machine last knew it when it built the
  row. An epoch move with unchanged heads marks the frontier stale and publishes a frontier-only row whose payload
  differs, so the part store stamps it a new revision and a walker over the frontier scope sees it; the Hub starts a
  machine for a move past the row's epoch and, at startup, for a row the feed finds behind. The mechanism and its
  limits are in the `big_hive::document` module docs ("The frontier's epoch"); the law is
  `a_grant_with_unchanged_heads_gives_a_walker_a_frontier_of_the_new_epoch` (a `Walk` over a real hive).

### 5. Consumers follow the frontier with a small walker, ported when one is needed

- The datum-set index, the blob projection, blob permissions and `big_node`'s access walker cannot run *inside*
  big_hive's transaction: they decode content or access per document, and pulling them in would couple cabinet and
  blobs into the hive's write path. They follow the frontier scope through `RevStream` (ADR 061).
- The old delta-walker family is **not** ported wholesale. A review found about 45 public symbols serving four
  calls, a conflict-retry loop on a row that should have one writer, unbounded parking, id-ordered work, a cursor save
  per empty page, and no property tests. A far smaller `Follower` machine is proposed and **awaits operator review**.
  Porting is deferred until a consumer needs it: without a user there is no criticism pass to apply.

### 6. The frontier never leaves the node: only sedimentree heads sync (landed as `d1848272`)

- **Automerge heads must never cross nodes.** `big_sync`'s payload is the **sedimentree** heads, minted by storage in the commit transaction (`SedimentreeStore::head_payloads`, written with the tree); they are ciphertext-safe,
  so they work on a relay that holds no keys. A relay never materializes, so it can never produce automerge heads at all.
- **Structurally, not by a filter.** At `d1848272` the executor joins a frontier object to no part (executor law 6, "A frontier is local"), so no peer can replay it. What peers replay is each changed tree's object, whose payload is the tree's sedimentree heads. The tests "a frontier row is in no part" and "a publishing store writes the tree's heads with the commit" pin that. Lane 73 changed *how* it is local, from "in no part" to "in parts of a scope the responder never serves" (`bb0d83ac`, executor law 6 now reads "a frontier is local, and follows its document's parts there"), so the structural property is kept by that scope boundary. The executor test `a_frontier_row_is_in_the_frontier_scope_of_the_documents_group_parts_and_not_in_them` pins the membership; I found no test at the responder or replay level that a peer cannot name a frontier object (see the review notes). As a consequence a relay is an ordinary node serving an individual (`BigHive::serve`; the relay-only `serve_relay` is gone); with several individuals per hive (ADR 066) a node serves one individual and is gated by it.
- **The correction.** The first big_hive implementation put the materialized `live.doc.get_heads()` into the frontier object and let it join the document's synced parts, so automerge heads replicated to peers. That was
  accepted without noticing, and it was also the cause of the "relay can't serve readers" gap (a relay-only node never held a frontier object).
- **This, over** syncing automerge heads: it would require every syncing node to materialize, and relays cannot.

### 7. A node publishes automerge heads only for the group parts in its scope (added 2026-11-28, `8bd5e632`)

- Old `big_repo` had `automerge_frontier_group_scope`, a runtime-settable scope of group parts. big_hive has it as `GroupScope` (`All`, the default, or `Parts`), held by the hive as `Config::heads_scope` and changed by `BigHive::set_heads_scope` (`src/big_hive/scope.rs`).
- A document out of the scope hydrates for its own handles alone and **publishes no frontier**; the Hub's catch-up covers only documents in it; the executor refuses a frontier row for an out-of-scope document and narrows a frontier's memberships to the scope's parts. A change of scope is every document's epoch move plus a retraction of what is no longer in scope.
- **Why (inferred; the commit states none):** the old knob existed so a node need not materialize every document it can read, and a ported knob keeps that.

## Consequences

- No frontier worker, no frontier polling, no 30 s wait. The Document machine owns the heads it publishes.
- The frontier's transaction coupling means it commits whenever the change does. A failed commit publishes nothing.
- The frontier's group-part membership is a write-path invariant: if the parts are not resolved inside the commit transaction, a membership change can misfile it.
- A downstream consumer that wants "heads changed or access changed" needs the epoch on the row (decision 4).
- A relay holds and forwards trees and their sedimentree heads and never materializes, so it has no frontier and needs none.

## Deferred

- The epoch on the frontier row (decision 4) and the `Follower` walker (decision 5).
- The keyhive access-delta feed that `big_node` and blob permissions walk: unbuilt in big_hive.
- Batching several documents' heads into one transaction (a shared publisher), which the hub could also do.
- Whether `frontier_rev`-driven catch-up needs a bound on parked documents (the old datum-set index parked with no
  deadline and stalled everything behind a parked key).

## Review notes

These are critique, not decisions.

- **Local-only must be enforced by the scope, and lane 73 restored the membership** (`bb0d83ac`). Lane 69 made the frontier local by dropping its membership altogether, against the operator's standing requirement. With the membership back in a local-only scope, "never served" depends on one boundary (the responder never serves that scope). That boundary still needs a law and a test of its own at the responder, since a peer replaying any part of the synced scope must not be able to name a frontier object; the executor suite pins the membership only.
- **Membership of a never-replicated object costs write amplification** (ADR 061 review notes): one row per part per frontier write. It is the price of letting consumers follow per group part; it is paid on every payload change.
- **Frontier and epoch are two signals fused.** "Heads changed" and "keys became available" are different events; one
  row carrying both makes every consumer re-index on either. Probably right for the datum-set index, but blob
  permissions need only access.
- **The 30 s stall may reappear as parked documents.** Parking removes the timeout but not the stall: a document
  missing a key parks until the epoch moves, forever if the key never arrives. That is correct, but consumers see no
  frontier for it and nothing reports how many documents are parked.
- **A relay cannot produce the frontier at all.** Decision 6 is right for syncing, but any cabinet feature that reads
  the frontier on a relay (the discussed "relay does optimizations for a public feed") has no frontier to read.
