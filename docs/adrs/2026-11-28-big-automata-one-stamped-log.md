---
status: accepted
date: 2026-11-28
alias: ADR 061
related: [big-automata-membership-is-not-authorship, the-frontier-part-store]
---

# big_automata storage: one stamped log is the cursor, and one read contract serves every revisioned source

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-17 to 2026-11-25.

**Evidence:** [`docs/scratch/adr-evidence/061.md`](../scratch/adr-evidence/061.md).

**Related:** [ADR 060](2026-11-28-big-automata-membership-is-not-authorship.md) (what replays over this store),
[ADR 063](2026-11-28-the-frontier-part-store.md) (a scope of this store that big_hive publishes into).

## Context

`big_sync`'s store was the part store: objects with payloads, membership in parts, principals'
access to parts, a bucket index per part, and peers' cursors. Rebuilding it as `big_automata`
started with reading what the machine *implicitly relied on*, since the old trait's default
methods mixed storage semantics with protocol logic:

1. one node-global, monotonically increasing transaction cursor, stamping every write;
2. history collapsed to the latest event per object, plus per-part removal tombstones;
3. per-part authorization, with access changes stamped on the same cursor, so "how far behind is
   this principal" is a count;
4. incrementally maintained bucket fingerprints per part, shared across peers;
5. object routes as virtual `o:<key>` parts, readable only through a part containing the object;
6. serving-side long-poll sessions and page budgets (protocol, not storage);
7. durable per-peer cursors (a client concern, not storage of what we serve);
8. live wakeups when a cursor commits.

Items 1 to 5 are storage semantics; 6 to 8 are not. Beside the part store sat a second,
parallel family, the **keyed frontier** and `RevisionedStore`, used by the datum-set index, blob
projection and daybook facets. Its wakeups were a process-local tokio `Notify`, its writers
bypassed its own transaction trait and called `notify_changed()` by hand, and it had two reader
contracts and two SQLite implementations.

## Decision

### 1. One stamped log is the global cursor

- Membership (`Member {obj, part}`) and access (`Access {part, principal}`) are rows of **one**
  okv-shaped log, collapsed to the latest write per key, removals and revocations kept as
  tombstones. Every committed write transaction that changes a row stamps all its rows with one new
  rev, and that rev is the cursor peers resume from.
- **This, over** the old shape, where access (`big_sync_syncable`) sat beside the log with its own
  change stamp: membership and access now share the cursor *by construction*, and a principal's
  distance from a part is a count of log rows in a rev window instead of two counters reconciled.
- A payload change re-stamps the object's member rows, so a part's replay carries content changes as
  row changes and an object route is a key range of the object's rows. There is **no separate object
  lane**. The cost, one row write per part the object is in, is accepted.
- A write that changes nothing stamps nothing (re-writing the payload an object holds, adding a live
  member, removing a non-member, granting the level a principal has).

### 2. Membership before payload is pending; a live membership always has a payload

- Adding an object with no payload writes no log row and no bucket entry; when the payload arrives,
  every pending membership goes live in that transaction, stamped once. Payload removal is explicit:
  remove the object from every part, then drop the payload. Dropping a payload of a part-bearing
  object is a caller bug and **panics** (the same panic in every backend), not an `Err`, because the
  order is the embedder's sequencing and an `Err` at commit time could not be rolled back by the
  memory store.
- This is how ADR 060's separation of membership from payload is made storable.

### 3. Three traits, one per audience

- `PartStoreWrite` for the embedder that owns the data, `PartStoreRead` for the sync client,
  `PartStoreServe` for the responder (which assembles pages, sessions and budgets on top). The store
  conformance suite lives in big_automata, with the memory store as its reference implementation;
  SQLite passes the same laws.
- **This, over** the old trait with protocol logic in default methods: sessions and wakeups
  (items 6 and 8) are protocol and belong to the responder; peer cursors (item 7) belong to the driver
  (ADR 060 §9).
- Memory first, SQLite after, against the same laws.

### 4. One read contract for every revisioned source: `RevSource`, consumed by `RevStream`

- A revisioned source assigns one `Rev` per committed atomic batch, strictly increasing, keeps only
  the latest row per key, and implements three verbs: `latest_rev`, a stateless bounded `read` of one
  window into a caller-owned page, and `watch`, a handle on the latest committed rev that the source
  moves from its commit path. `RevStream` is the single consumer: replay up to the rev captured on
  first read, then follow commits. Nobody writes a reader; projections use `map` / `filter_map`.
- `ReplayComplete` leaves the contract: of about 15 sites that matched on it, most ignored it and the
  rest used `through` as progress only.
- **This, over** the keyed frontier and `RevisionedStore`, whose problems were: process-local
  `Notify` wakeups (breaks multi-process and the web; every commit woke every reader, costing two
  queries per reader and handing consumers empty pages); a manual post-commit `notify_changed()`
  (correctness by convention); two reader contracts; two SQLite implementations; GAT
  `Context`/`Transaction` machinery whose real use was an escape hatch; and `decode_row -> Option`
  silently dropping rows.

### 4a. `okv`: the ordered key-value store over that contract

- One row per key `(rev, value)`; a delete keeps a tombstone. The **only** write path is
  `OkvStore::apply`, called inside a transaction the *caller* owns: one call is one atomic batch with
  its own rev, and the rev counter lives in the same transaction, so a rollback consumes no rev.
  The store moves its watch from the transaction's **commit** hook, never by hand and never for a
  rollback.
- **This, over** a store that owns its transactions: the embedder (big_hive, big_blobs, the outbox)
  needs its own rows and the okv rows in one transaction, so "durable before visible" holds across
  tables. This replaces the keyed frontier.
- **Tombstones are pruned by registered consumer cursors.** A table whose rows are deleted as they are
  handled (a queue of wants) would otherwise grow a tombstone per key ever written. A consumer
  registers under a name, reports the rev it has gone past, and the store drops what all have passed.
  With no consumer registered it drops nothing: an unknown reader may still need them.

### 5. Backends share the embedder's database and transaction

- The SQLite okv and the SQLite part store live in `big_automata_sqlite` and share one database and one
  transaction. The memory backend adopts big_sync's last-writer-wins payload (`written_at`, then
  `writer_id`). A backend must merge (commutative, idempotent) or LWW a peer's payload, never blindly
  overwrite: a blind overwrite swaps two payloads on every exchange and the nodes never settle.
- A browser store is not a constraint on this design: the part store keeps using rich SQLite
  semantics, and a browser backend arrives later (ADR 039 section 5).

## Consequences

- An embedder that wants a revisioned table writes `okv` rows in its own transaction and gets
  replay, watch and pruning for free. The datum-set index, blob projection and cabinet facets follow
  `RevStream`; nothing hand-writes a reader.
- Every commit that changes the log has one writer-visible cost: an extra row per part an object is
  in on every payload change. Large fan-out objects are expensive to update.
- Because there is one global rev, the log is a single serialization point per database: all
  writers stamp from one counter.
- A consumer that registers an okv cursor and never reports holds back pruning for everyone, visibly
  (`OkvStore::consumers` lists every cursor).

## Deferred

- Cross-process wakeups: polling SQLite's `PRAGMA data_version`, or a daemon. Today wakeups are a
  commit hook in-process.
- One shared ordered-KV substrate across okv, `wflow_core::KvStore` and the Clay store: noted,
  explicitly not pursued.
- Whether `RevisionedStore` and `okv` converge on one read contract was open; `RevSource` is the
  answer and the old trait is being retired as consumers move.

## Review notes

These are critique, not decisions.

- **Re-stamping cost is unmeasured.** "One row write per part per payload change" is stated as
  acceptable; there is no benchmark of an object that is a member of thousands of parts (a doc in a
  large drawer closure). The sharded-channel design discussed on 2026-11-27, which this repo has not recorded in an ADR, makes this more likely than it was.
- **A single global rev and one writer.** The log makes access and membership race-free by construction,
  at the price of one counter per database. The browser (one writer) and native (SQLite one writer) hide
  this; the Postgres-swappable-later goal does not obviously survive it.
- **Panic on payload-drop misuse** is consistent with the repo's error rules, but it is a panic in a
  store a relay runs; a relay with a buggy embedder crashes rather than degrades. Probably right, worth
  saying out loud.
- **Pruning hint can lag forever.** A consumer's reported cursor is explicitly "a hint that can only
  delay a prune when lost". A consumer that reports and then dies without unregistering holds pruning
  back indefinitely; there is no lease or expiry.
- **Item 5 (object routes as virtual parts) is not decided here.** It is carried by ADR 060; whether
  `o:`-prefixed reserved keys remain necessary once object targets exist (replay law 12) is unexamined.
