---
status: proposed
date: 2026-12-21
alias: ADR 084
amends: [relay-sponsorship-retention-admission]
related: [realm-scoped-dialing-and-delivery-progress, dialer-demand-contacts-and-scheduling-policy, anchor-enrollment-and-sponsorship]
---

# Replication progress and remote holdings

**Status:** Proposed (2026-12-21). A reporting contract, not a wire schema or evidence of delivery.

**Builds on:** [ADR 081 §4: directional progress](2026-12-15-realm-scoped-dialing-and-delivery-progress.md#4-progress-is-directional-and-scoped),
[ADR 083: the Dialer](2026-12-20-dialer-demand-contacts-and-scheduling-policy.md) and
[ADR 087: anchor enrollment](2026-12-21-anchor-enrollment-and-sponsorship.md).
**Refines:** [ADR 005 §4: cursor acknowledgements](2026-08-23-relay-sponsorship-retention-admission.md#4-cursor-acks-the-relays-fetch-confirmation).

## Context

Alice wants to close her laptop. R has acknowledged `completeAnchoring`. It has the review's encrypted
history and has processed all four attachment adverts. It has downloaded B, C and D but not A. Can Alice
leave? Not if her edit needs A. If another edit needs only B and D, waiting for A is unnecessary.

Alice must be able to ask **now**: before R starts pulling, while a download is in flight, or after a
lost reply and a restart. R may have obtained the data elsewhere. No further edit, replay page or quiet
period should be needed to learn the answer. The same question applies to a directly introduced peer
without a hosting account.

## Decision

Add **one typed BigSync status read** alongside the [sync methods](../../src/big_automata_rpc_core/sync_rpc.rs)
on the existing [XRPC service](2026-11-28-cross-node-rpc-is-the-service-protocol.md). Ask for cumulative
processed positions and, where needed, coverage of explicit requirements. Return an immediate snapshot
by default. Optionally wait for a change to that snapshot. No new transport, per-object receipt stream
or persistent subscription at R.

### 1. Ask the recipient, not the source's replay server

For the blob namespace, P is Alice's inventory part and V names the ciphertext blobs required by the
edit. Check document history separately under the same contract.

```text
Alice (source)                                            R (recipient)
  establish authenticated drawer relationship ──────────►
  status: my part P and version V ───────────────────────►
  ◄────────────────────────────────── no position yet; V unconfirmed
  ◄────────────────────────────────── R requests a replay page from Alice
  serve changes and authorized bytes ────────────────────►
  status: same requirements, wait after last token ──────►
  ◄────────────────────────────────── P processed through 42; V incomplete
  status: wait after new token ──────────────────────────► A's bytes become durable
  ◄────────────────────────────────── P still at 42; V covered
```

The two directions are independent. Alice asks R what **R** has processed of **Alice's** view and what
R holds. Alice's own `Synced` fact describes the reverse pull. `partSummaries` describes parts R serves,
not how far R has consumed Alice's parts. Status needs the authenticated relationship but no live replay
session, active pull, enrollment or reciprocal subscription. A read does not start replication, reserve
storage or create a dialing obligation.

### 2. Name the view and the question

Use the [authenticated individual pair](2026-12-02-one-iroh-endpoint-per-node.md) in the drawer relationship,
not the sponsor's administrative session, a claimed caller ID or the shared endpoint. Scope one request
to one [served namespace](2026-12-03-part-store-namespaces.md), backend and authorized view. Batch compatible
questions. The following are semantics, not a required encoding:

| Question | Request | Reply |
|---|---|---|
| How far have you processed my view? | Named source parts and expected generations | For each reportable part, latest committed position in that generation or no comparable position. |
| Do you hold this selection? | A versioned requirement whose full contents both sides can identify | Coverage of that exact requirement, not R's local notion of what is current. |
| What about these particular items? | One or a bounded set of scoped objects and required versions | Coverage per requested item, independent of holes elsewhere. |

A coverage answer is **covered** (the backend can establish the whole requirement), **incomplete**
(a known gap in an authorized requirement), or **unconfirmed** (insufficient evidence). Absence of a
position is not revision zero. Missing replies, unsupported checks, stale scope and unreturned items
never count as covered. A position and a coverage answer can each exist without the other.

Authorize disclosure at R for the current pair, view and named resources, including the relationship
between an object and the specified part or inventory. A digest alone is not authority to probe R's
store. Do not disclose whether an unknown or inaccessible target exists; give the same non-revealing
answer, including for local-only namespaces. Do not reveal a partial count or a change token that lets
the caller distinguish them. No listing of R's other sources, holdings, interests or enrollments.

**Isolation prerequisite.** [SQLite peer cursors](../../src/big_automata_sqlite/cursors.rs) are keyed by
namespace, remote peer, backend and part, with generation in the value. The local acting individual is
not explicit. [Blob routing](../../src/big_node_core/blob_boot.rs) can replace the caller for a peer.
Prove the views equivalent or isolate their progress before reporting it. An authenticated request alone
doesn't establish which view produced a stored row. Withhold ambiguous evidence.

### 3. Report cumulative processed positions cheaply

A watermark says that R has durably processed a prefix of Alice's part under that backend's settlement
rules. Return the latest committed value per named part, not a history of advances. One report can cover
many changes; no receipt per object and no acknowledgement of acknowledgements.

- Respect [whole revisions, unsettled work and removals](../../src/big_automata/sync/cursor.rs) and
  [walk barriers](../../src/big_automata/sync/lifecycle.rs). A replay resume cursor can split a revision
  or run ahead of pending work. Object-only resume positions are not durable part positions.
- Read committed state. Notify only after the [driver's cursor write](../../src/big_automata/driver/run.rs)
  succeeds and is visible, not on `PersistCursor` emission. Never delay replay paging for feedback.
- Compare positions only for the same source, recipient, direction, view, namespace, backend, part and
  [generation](../../src/big_automata/sync.rs). No global maximum. Discard stale replies; on recreation,
  restore, view change or loss of continuity, establish a new baseline. Never transplant a session-local
  target ID into a new session.

Use a watermark for holdings only if that backend establishes that settlement through the position
implies **current** coverage of the named version and dependencies. Neither backend below gives that
blanket guarantee. Do not infer missing bytes from a low watermark either.

### 4. Check the writer's requirement, not the recipient's selection

The owner of the placement goal records or can reconstruct a fixed requirement for the edit. For the
first hosted review, name the required ciphertext tree heads, history and supporting documents, and the
pinned ciphertext blobs for that version. Include what a reader needs to discover and retrieve them.
If the writer cannot yet resolve the dependency set, the goal is unconfirmed, not an empty success.
BigSync carries the questions; the backends interpret the requirements. BigSync need not know what a
review, drawer or sponsorship means.

| Backend | What progress can miss | What a positive answer requires |
|---|---|---|
| [Hive](../../src/big_hive/sync.rs) | A rejected advert or processed revocation can settle without bytes. A head reference can sit above a hole. | Stored ciphertext commits or fragments covering every requested head **and its history**. Extra concurrent heads are fine. No plaintext or local Automerge frontier required. |
| [Blobs](../../src/big_blobs/sync.rs) | `PeerBlobs::record` settles inventory observation immediately. The download can still be queued. | Verified, durably retained bytes for the requested ciphertext digests in scope. Check required pins and inventory publication separately when the goal includes serving them. |

[Inventory coverage](../../src/big_blobs/admission/runtime.rs) and its [gaps](../../src/big_blobs/admission/discovery.rs)
are useful local inputs. No gaps in the subset R discovered does not establish that R discovered all of
Alice's pins. Prefer an aggregate check against a shared, immutable selection version. If R cannot resolve
that version, ask bounded exact questions or leave it unconfirmed. Never enumerate the entire inventory
on every wake. A slow A must not block checking B, C and D or stall inventory replay.

Combine answers only for the same destination and requirement. Across namespaces or batches, establish
that the evidence remains valid together (for example, under continuous retention with invalidation on
loss). Otherwise revalidate or remain unconfirmed. Don't combine a document at R with bytes at S into a
claim that R has a complete copy. A token for one read is not a transaction across stores.

### 5. Wait without losing the last change

An immediate read returns the best committed evidence now, without waiting for a driver to run. A caller
can repeat the **same** read with its opaque change token and a bounded wait. The token is for detecting
change only, not a cursor, proof, credential or durable receipt.

1. Authenticate and authorize. On a changed question, invalid token, reconnect or restart, take a fresh
   snapshot instead of waiting. Never rely on a previous session's authorization.
2. If unchanged, register interest and recheck before sleeping, or use an equivalent race-free read and
   park. Cover cursor commits, document storage, blob verification and loss, selection changes and access
   changes. A byte can land without another part revision. [LongPollHub](../../src/big_automata/long_poll/driver.rs)
   is a candidate, not evidence that all these wake sources are wired.
3. Coalesce relevant changes within the deadline. Re-read and reauthorize before replying, including on
   timeout. Return current state, not the event that woke the waiter. Cancellation releases the waiter,
   not the replication work. A lost answer is recovered by reading again, even if nothing else changes.

Bound request and response bytes, parts, items, heads, backend work, concurrent waits and wait duration.
Reject oversized requests explicitly; never truncate a set and attest to the whole. Split large questions
at the caller. Do not expose unrelated activity via a store-wide revision or wake every remote waiter for
every write. The Dialer owns connection policy; status adds no retry loop.

### 6. Retire only the goal that was met

The placement owner, not the RPC responder, decides which evidence is fresh enough and which destination
qualifies. Preserve unmet goals through restart. A late answer for edit 42 cannot clear 43. Later edits
can subsume earlier ones only when their coverage includes the earlier requirements. Discard superseded
responses; holdings can decrease, even when processed positions advance.

- **Offloaded to R:** R reports holding the required version and dependencies under the requested
  retention policy. This is an authenticated peer's statement, not independent proof of future storage.
- **Available to the intended audience:** additionally require a suitable serving commitment, published
  dependencies, current authority and a usable introduction. A private backup alone is insufficient.
- **Read by Bob:** neither offload nor availability establishes this. Test retrieval separately.

A stale report cannot justify a current availability claim. Reassess ongoing placement on known loss,
expiry or revocation.

## Alternatives and costs

- **Piggyback on replay only.** R's next page request could carry progress cheaply, but it may already be
  parked or never happen. Keep this as an optimization of the same evidence, not the sole path.
- **Stream every advance plus a latest-value RPC** as in ADR 005. Two delivery paths still miss byte-only
  changes if driven by cursors. One snapshot operation with optional waiting trades bounded re-reads for
  simpler recovery and no durable receipt log.
- **One scalar per drawer.** Cheap to display, but independent histories and holes don't share an order.
  Keep drawer-level [observation](2026-12-15-private-change-observation-and-independent-distribution.md) separate
  from exact evidence for a particular edit.

## Evidence required before relying on it

1. Query before any pull. Split a revision across pages, interrupt a document fetch, delay cursor commit
   and crash before and after it. Exercise a removal, malformed advert, revoked fetch and a missing middle.
   Compare reports with committed rows and actual stored history, not the driver's own flags.
2. Delay blob A after inventory commit. Confirm B, C and D independently; withhold aggregate success.
   Omit a pin entirely from R's selection. Restore it and finish A between read and park, with no new part
   revision. Lose the final reply; reconnect and recover the answer without another write.
3. Race edits 42 and 43, reorder replies, evict bytes between batches, recreate a part and restore a store.
   Switch local callers on one endpoint, reuse keys across namespaces, revoke while waiting and compare
   unknown and unauthorized probes. None may leak another view or produce false coverage.
4. Run [the disjoint-time retrieval test](2026-12-21-anchor-enrollment-and-sponsorship.md#evidence-required-before-relying-on-it)
   with an already-admitted reader. Restart the ciphertext-only anchor after the writer stops. Fetch the
   unseen edit and blob. Measure idle requests, wakeups, bytes, backend reads and latency per active goal
   under both quiet and continuously changing workloads.

Open for implementation review: concrete selection/version representation, how each backend invalidates
coverage across batches, view isolation, wake sources and measured limits. Start with bounded exact checks
where aggregate coverage cannot yet be established. Do not claim safe offload until the evidence holds.
