---
status: accepted
date: 2026-11-28
alias: ADR 060
supersedes: [bigsync-reconciliation-strategy]
related: [big-automata-one-stamped-log, big-automata-machines-and-drivers, cursor-consumption-is-long-poll, cross-node-rpc-is-the-service-protocol]
---

# big_automata: partition membership is not payload authorship, and sync is replay of the part log

**Status:** Accepted (operator, 2026-11-28), recording decisions taken between 2026-11-17 and 2026-11-26.
**Supersedes** [ADR 012](2026-10-02-bigsync-reconciliation-strategy.md).

**Evidence:** [`docs/scratch/adr-evidence/060.md`](../scratch/adr-evidence/060.md).

**Related:** [ADR 061](2026-11-28-big-automata-one-stamped-log.md) (the store the replay reads),
[ADR 062](2026-11-28-big-automata-machines-and-drivers.md) (the machines and drivers that run it),
[ADR 023](2026-10-31-cursor-consumption-is-long-poll.md) (long-poll delivery),
[ADR 068](2026-11-28-cross-node-rpc-is-the-service-protocol.md) (how its calls travel).

## Context

`big_repo` and its `runtime2` took about six months to reach; a first runtime came before them.
`big_sync` was invented along the way, because replicating many automerge documents between
nodes, each peer allowed to see a different subset, was not something automerge-repo or
subduction answered. The thing that made it tractable was a separation:

> **Which objects are members of which partitions ("parts", and who may read each) is decided by
> one source. What an object's payload is, is decided by another. The two are independent facts,
> and sync carries both without ever letting one author the other.**

In `big_repo` the membership source is Keyhive group admissions (a worker derives part membership
from them) and the payloads are sedimentree heads written by the storage path. Neither orders
against the other; either may arrive first. ADR 012 recorded this as a causal fact to live with
and spent most of its length on its consequences. This ADR records the unlock as a decision,
restates the parts of 012 that still hold, and records the decisions made while rebuilding
`big_sync` as `big_automata` (2026-11-17 to 11-26), which 012 predates.

ADR 012 is superseded rather than amended because its decisions 1 to 12 describe the old
machine; the ones that survive are restated below with their reasons, and the rest are
history. The file stays in the tree as the record of how the design was reached.

## Decision

### 1. Membership and payload are separate facts with separate sources

- An object is a member of zero or more parts. Membership is assigned by the embedder's
  membership source (in `big_repo` and `big_hive`: the local Keyhive/Keyline), in the embedder's
  transaction. A payload is set by whoever authors it.
- Both travel in one ordered event stream so a receiver gets an object with its payload in one
  pass. Membership may exist before a payload (it is **pending**: no log row, no bucket entry,
  nothing replicated) and a payload may exist with no membership (a **part-less object**, droppable
  only by an explicit step). A live membership always has a payload.
- **This, over** a per-object ACL carried with the object, or a single record per object that
  holds both: the authorization boundary has to be a thing a relay can enforce without reading
  the payload and without trusting the payload's author, and membership has to be revocable
  without rewriting payloads. Splitting the sources is what lets a relay hold ciphertext for a
  part it cannot read, and lets access change without touching content.

### 2. A peer never changes our membership; its replay is a notification

- What a peer's replay says about an object's parts is a notification. Whatever the job's
  `add`/`remove` name, however stale, an object's parts are exactly what the node's *own*
  membership source set. A stale echo of an old add cannot resurrect a removed member.
- **This, over** letting replay create membership: replay would make any peer with standing
  an author of our access control, and would make revocation a race against old echoes.
- Consequence: a notification can arrive before our source has made the object a member.

### 3. A notification that outruns membership is a want at once

**Revised 2026-11-28: was "held wants" (a notification for a non-member object parked in a table
of its own, capped per peer, expiring after a TTL, released by part in the membership's
transaction); now every notification is a want and nothing is held.** A peer replays a part to us
only when its own Keyline says we may read it, and the pull is authorized by that same Keyline, so
waiting for our own membership source bought no safety and cost a table, a cap, a TTL and a release
hook (`a06638b5`, `e229d2c0`; `HeldTable` and `durable_outbox/held.rs` are gone).

- A notification for an object we are not yet a member of is recorded and fetched like any
  other. Membership is not asked. The source's later addition changes the membership and nothing
  else (backend law 9, `src/big_automata/driver/backend_laws.rs`). What lands for an object we
  turn out never to read is a disk cost; no Document starts on an unreadable one.
- **Why not hold it** (the original design): a want dropped by the cap or TTL stranded the object
  until the peer changed it, because cursor replay does not re-send a row it already sent (the
  first review note below, kept as history). Removing the state removes the loss.
- **A refusal is final for its provider, where the backend says so.** In the durable outbox a
  provider that does not serve a pull is dropped from the want at the version fetched, with no
  retry and no backoff (`Fetched::Refused`, outbox law 16). The hive does not use that path (see
  decision 8): its refusals fail the fetch and are retried.
- **Why not a durable interest table** (proposed 2026-11-26, retracted the same hour): "held" was
  being asked to serve two things, a peer's advert we cannot act on yet and *our own* interest in an
  object nobody has advertised. The first is bounded, droppable and re-derivable from the peer's next
  replay; the second is not a want at all, and is served by an object route that stays open and
  retries on the server's `Refused` (see ADR 066).

### 4. Authorization is per part, judged at page time against current access

- Access is granted at part granularity, `(part, principal) -> level`, stamped by the same log as
  membership (ADR 061). The server decides each target's verdict at page time, in the same snapshot
  as the rows it reads. A part the client may not read now is `Refused` and carries no rows, whatever
  the rows' revisions: access granted in the past is never a grant for rows not yet taken.
- **`Refused` never says whether the route is unknown or unreadable.** A refusal that looked
  different would confirm a part exists. The client keeps a refused route wanted and re-adds it
  later.
- **This, over** per-object ACL rows: part-granular access makes a peer's distance from a part a
  count of log rows in a rev window, and keeps revocation a single stamped row.

### 5. Replay is a client-driven long-poll over a session; the server keeps no cursor

- A session is one target set held by the server for one client, opened at generation 0 and
  changed by idempotent delta updates. A round pages some targets from cursors the **client**
  supplies; the server keeps none, so a lost or cancelled round changes nothing and is repeated
  (at-least-once, in order within a target).
- A round may *hold* (long-poll) for rows and *linger* briefly to answer a burst as one page. Both
  are timing only: they never change what a round may carry.
- **This, over** a push stream: a stateless server with client cursors survives restarts and
  forgotten sessions with one rule ("open a new session"), and cancellation is the transport's
  request cancellation, which is safe exactly because the server holds nothing (ADR 023).
- **This, over** a session-less page: a request naming n long keys every poll was too costly.

### 6. The server always sends removals after the cursor ("ghost members")

- A client's applied state can run ahead of its persisted cursor (a long fetch holds the cursor
  while later adds apply). A removal skipped "because the client never saw the member" then left
  the member in the local store for good after a crash or re-want.
- **This, over** a persisted "seen up to" cursor, which costs a write before every record.
- The cost, removal rows for members a client may never have held, is accepted.

### 7. Sync is cursor replay first, a bucket walk when a peer has diverged

- Cursor replay is the headline strategy: everything in the data model was built around it, and for
  a peer with no prior state it is exactly enumeration. The bucket tree (a per-part
  incrementally-maintained hash tree) serves a peer that holds a different history and is kept
  because it is the only structure that maintains an aggregate incrementally, O(1) per transition.
- The choice of strategy is a pure function of descriptors both sides exchange, so it costs no
  negotiation round trip. A bucket page must move `next_after` strictly forward; a hostile peer
  could otherwise page a bucket without end.
- Overlap between parts is handled per view: an object in five parts costs one payload on the wire.

### 8. A backend fetches on its own time: `record` then `fetch`

- The embedder's `SyncBackend` answers a job in two steps. `record(job)` is short and
  cancel-safe and returns `Done` or `Fetch`; `fetch(job)` may be long, is cancel-safe and
  idempotent. A job combines adds, removes and a payload hint, with no partial outcomes.
- **Why:** backends had chosen inconsistently between downloading inline (daybook blobs, which
  blocked removals for the whole download) and recording then fetching later (big_blobs), with
  nothing in the contract saying which. Stateless across sessions apart from the applied cursor.
- **Who fetches.** The driver calls `fetch` when `record` answers `Fetch`, up to `fetch_cap` at
  once, and **the replay cursor passes an item only after its fetch returned `Ok`**. A failure holds
  the cursor and arms the backoff; a restart resumes from the cursor.
- **The hive uses exactly that, with no durable outbox.** Revised 2026-11-28: was "the hive records
  a durable want and an outbox fetches it", now the hive's `record` answers `Settle::Fetch` and the
  driver's `fetch` is the subduction `sync_with_peer` pull, because the outbox earns its keep only
  when a system must wait on several signals before it can fetch, and the hive waits on none
  (`0d97dfb9`; old code followed: `big_repo/backend.rs` `sync_obj`, which big_sync rescheduled with
  backoff on failure). A pull the provider did not serve is classified by kind: a local-policy
  refusal (our own Keyline had not yet heard of the standing our policy asks of both ends) and a
  remote `NotFound` fail and are retried, failure first; a remote `Unauthorized` runs a keyhive
  reconcile with the provider and then asks our Keyline for our standing, and only a revoked answer
  settles (`3083ce01`, `6940cb84`). A race against keyhive membership is a retry, never a drop.
- **The durable outbox stays in `big_automata`** for backends that answer `Done` and fetch later
  because they wait on N signals (`big_blobs` is the first user). A want is a row in an okv table
  written **in the same transaction as the admission**: a crash after commit keeps the want, a
  crash before keeps neither. Keyed by object: a newer want overwrites (supersession in the
  store), withdrawal and landing are tombstones. One fetch per object at a time and the
  superseding want waits for the running fetch's terminal event ("stopped before replaced": this fixed
  a zombie race in `KeyedScheduler::replace` for all of its users). Landing deletes the want only
  if its version is the one fetched, in the transaction that makes the content durable. Priority
  then age, with aging so old low-priority wants eventually overtake. Backoff is not persisted: after
  a restart every want is due now.

### 9. Peer cursors are the driver's, not the store's

- What we consumed from a peer is kept in a small table owned by the driver, keyed
  `(peer, backend, part)`, storing `(generation, rev)`; not inside the store of what we serve.
  Their only other reader was strategy selection. Cursor writes may be batched and may lag: losing
  the latest in a crash only replays from an older cursor, and backends are idempotent.

### 10. Store generations guard against data loss

- Each part store has a generation minted when it is created (so plain data loss needs no operator
  action) and minted again by an explicit reset or after a restore from backup. A part summary carries
  the peer's generation. A summary from another generation than the stored cursor's, or whose latest is
  below the stored cursor, restarts that part from cursor 0 (walk and reconcile), logged loudly.
- Checked at summary time only: a change mid-connection means the peer restarted, which loses the replay
  session and forces fresh summaries.
- **Why:** a cursor from before a recreated or restored store means nothing on the new log, and rows
  in (new head, old cursor] would be silently missed.

### 11. Keys are byte strings and part keys are scope-local

- `ObjKey`, `PartKey`, `PeerKey` are variable-length byte strings so identity is unique by
  construction (a document key, a principal key) instead of padded or hashed into 32 bytes. Part keys
  are scope-local, so a node needs no per-node disambiguation, and the local sedimentree list is an
  ordinary part under a reserved key.

## Consequences

- An embedder supplies a membership source and a backend and gets convergent, restart-safe,
  relay-safe replication of many objects with per-peer visibility. A relay can hold and forward a
  part it cannot read.
- Membership correctness is entirely the embedder's: big_automata will fetch whatever an advert
  says, member or not, so the peer's own authorization is what gates a fetch and the embedder's
  membership source gates what is served. A buggy membership source is a data-exposure bug, not a sync bug.
- The outbox, for the backends that use it, adds one table. There is no release hook for the
  embedder to forget: held wants were removed (decision 3).
- Superseding 012 means its scenario rationale, migration notes and deferred-decisions list stay
  only in the historical file.

## Deferred

- Deduplicating one object's fetch across peers (today fetched once per peer; the backend absorbs
  the repeat).
- Sending removals for possibly-never-held members compactly (a hash or fingerprint of the object id,
  batched) instead of full rows.
- Reconciliation plug-ins behind one view/summary surface (RIBLT is the first candidate for the
  middle band).
- A byte bound beside the entry cap on leaf pages.
- Pruning part-log tombstones with a creator-anchored poll over the Keyline access set, so removals need not be kept forever for remote peers. The protocol and its open questions are in `docs/scratch/big-hive-known-problems.md` ("Pruning big_automata part-log tombstones"); its motivating consumer is ADR 011.
- Whether the driver defaults (window 64, fetch cap 4, backoff 1-60 s, Live hold 15 s
  abandoned after 100 ms for a route that joined, Bulk batch 16 with 50 ms linger) survive benchmarking the assembled stack.

## Review notes

These are critique, not decisions.

- **Held-want drops could strand an object** (history: held wants were removed, decision 3, which
  removes the failure). Decision 3 said a dropped want is "brought back by the peer's next replay".
  But cursor replay resumes from the client's cursor; a row the peer already sent is not re-sent
  unless the object changes or a bucket walk reconciles. So a want dropped by the per-peer cap or
  TTL could stay un-fetched until the next payload change on the peer.
- **"Membership source decides" has no enforcement.** Law 8 of the backend contract states it, but
  the only check is the rig's tests; an embedder that calls `add` from replay directly would pass
  most laws. A type-level split (notification type distinct from membership change) would remove
  the error path.
- **Generation restart walks the whole part.** For a very large part, restarting from cursor 0 on a
  mismatched generation is a full reconcile. Acceptable for data loss, but a peer that mints on every
  restore, without data loss, repeats it for all its clients.
- **ADR 012's unique material.** Its "Scenario rationale", "Migration" and "Deferred decisions"
  sections are not restated here. Superseding loses their findability; consider moving the
  still-useful ones into `big_automata` `//!` docs.
- **Long-key cost.** Decision 11 makes keys variable-length, but replay still names routes by id in a
  session, which was the fix for long keys; one-shot object routes still carry the key. Not measured.
