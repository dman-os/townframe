# big_hive group parts: declared partitions

Status: design, not built. Written against `c85854bf`. It relies on `positive_reach_of` and the
access feed (`stack/automata-103-access-feed`) and on `facade/interest.rs`
(`stack/automata-99-facade-design`).

## The shape

- A **partition** is a principal the higher layer declares. Its part key is the principal's 32
  bytes. Its part lists every document reachable from the principal by delegations.
- Declarations are **hive-wide and durable**. Keyline is one shared graph, so there are no
  per-individual scopes.
- The keyhive transaction keeps declared parts current with set-based SQL. No worker, no
  budget, no backlog on that path.
- A new declaration is **backfilled** by a resumable chunked job.
- There are **no per-individual or per-principal parts any more.** A document outside every
  declared part is pulled through document interest.
- The part is the topic. Local consumers follow its frontier part. Peers replay its tree part.

## 1. API

```rust
impl<D: SqliteDb> BigHive<D> {
    /// Declare these principals as partitions. Idempotent, one transaction.
    pub async fn declare(&self, principals: &[Identifier]);

    /// Undeclare them. Their parts are removed (see section 4).
    pub async fn undeclare(&self, principals: &[Identifier]);

    /// Every declared principal and its state.
    pub fn declared(&self) -> watch::Receiver<Arc<BTreeMap<Identifier, PartitionState>>>;

    /// The topic of a declared part, for a local consumer.
    pub fn topic(&self, principal: Identifier) -> Option<Topic<D>>;
}

pub enum PartitionState {
    Backfilling,
    Ready,
}

pub struct Topic<D: SqliteDb> {
    pub tree: (SqlitePartStore<D>, PartKey),     // sedimentree heads, what peers replay
    pub frontier: (SqlitePartStore<D>, PartKey), // automerge heads, local only
}
```

No owner and no ref-count. If a second declarer appears, add a count then.

A consumer opens a `RevStream` over `topic.frontier` with its own persisted revision, as the
access feed is walked. `topic()` is `None` for an undeclared part. A part that is still
`Backfilling` is returned, and its state is on `declared()`.

## 2. Upkeep in the keyhive transaction

Today `write_parts` computes `standing` before and after for every affected subject, then writes
rows for every principal that changed. Replace the row writing with two statements per
transaction. Each joins `keyline_reach` against the declared-parts table.

```sql
-- membership: each declared P gains the subjects it now reaches
INSERT INTO members (obj, part)
SELECT r.s, d.part
  FROM keyline_reach r
  JOIN declared d ON d.principal = r.n
 WHERE r.s IN (:affected) AND r.lvl >= :relay
    ON CONFLICT DO NOTHING;

-- access: each remote principal with Relay or above over a declared P may read its part
INSERT INTO access (part, peer, level)
SELECT d.part, r.n, :read
  FROM keyline_reach r
  JOIN declared d ON d.principal = r.s
 WHERE r.s IN (:affected) AND r.lvl >= :relay
    ON CONFLICT DO NOTHING;
```

A matching pair of `DELETE ... WHERE NOT EXISTS (reach row)` removes what the change took away.
The real statements go through the part store's `add_members` and `grant_access`, which
stamp revisions and bucket fingerprints, so the sketch above is the shape of the set and not
literal SQL. An unchanged membership stamps nothing, so re-running is free.

- The declared filter is a join, so a transaction's cost depends on how many declared parts
  the change touches, not on N.
- Frontier rows follow in the same statement: a frontier joins `frontier_part` of each declared
  part its document is in, when the heads scope admits the part.
- Non-documents (groups, individuals) in `reach` become pending members. They have no payload,
  so nothing replicates. That also removes the "is this key a document" race.
- `positive_reach_of` drops the level today (`reach_subjects.sql`). The join needs `lvl`, as
  `reach_standing` has, so use that column.

### The cost to measure

A delegation to a group with `D` documents and `k` declared members writes up to `D*k` rows
while holding the single writer. I have not measured row cost. The plan:

- Add to `keyhive_driver/tests/costs.rs` a rows-per-second measurement of the two statements:
  `D` in {1k, 10k, 100k}, `k` in {1, 10, 100}, reporting writer hold time and rows per second.
- Run it before this is built on. If hold time is too long at the sizes cabinet will reach
  (three groups per mirrored drawer, hundreds to low thousands of partitions), the answer is a
  bigger design, not a tuned constant.

## 3. Backfill on declare

`declare` inserts the row with `state = Backfilling` and `cursor = start`, and commits. The hive's
own loop runs the job and resumes it on boot.

```sql
-- one chunk, its own short transaction
INSERT INTO members (obj, part)
SELECT r.s, :part
  FROM keyline_reach r
 WHERE r.n = :principal AND r.lvl >= :relay AND r.s > :cursor
 ORDER BY r.s
 LIMIT :b            -- start at about 1,000
    ON CONFLICT DO NOTHING;
-- then: UPDATE declared SET cursor = <last s> WHERE principal = :principal
```

- A chunk that returns fewer than `b` rows sets `state = Ready`.
- The incremental path of section 2 also covers `Backfilling` parts. Both paths are idempotent,
  so they commute. A removal is either applied by the incremental path or never added, because
  each chunk reads the reach as it stands inside its own write transaction.
- The access statement runs once at declare time and incrementally after; it is bounded by the
  principals over P, not by documents.

## 4. Undeclare

Remove the part's members and access in chunked deletes, then the row. Or drop the part outright.
This is the one open question: chunked deletes leave tombstones for a client that returns, and a
drop needs support in `big_automata` that I have not checked.

## 5. Remote pulls

- A peer that asks for a part we have not declared, or one that is `Backfilling`, gets replay's
  existing refusal, which reads the same as an unreadable part (ADR 060 decision 4).
- The client **backs off on that part** and retries. Other parts and routes carry on.
- No leases and no lazy declaration. The higher layer declares the same parts on both nodes.

## 6. Authorization, and several individuals

- A peer may pull part(P) when its **remote principal** has Relay standing or above over P in
  the shared Keyline. The access rows of section 2 are exactly that set.
- Connections are keyed `(local individual, peer)`. A declaration is hive-wide, so every
  individual's connection to a peer sees the same parts, and the judgement uses the remote
  principal only.

## 7. What a peer is listed

A peer is never listed a document it cannot fetch. At serve time, filter each page's rows by the
peer's own standing over the document (the same floor as the sedimentree policy, `Relay`). This
is a filter on the way out, not a per-object ACL in storage.

Open: where that filter sits in replay paging, and what it does to the bucket-tree strategy. The
tree compares fingerprints of the whole part, so a filtered view would diverge from the client's
fingerprint. Cursor replay is unaffected (it pages rows). The bucket walk likely has to be
refused for a filtered peer, or run over the peer's filtered set.

## 8. Frontier and heads scope

- A frontier is a member of `frontier_part(part(P))` for each declared part its document is
  in, and of no part a peer is granted (executor law 6, unchanged).
- `GroupScope::Parts` is replaced. Today it names principal parts that exist whether or not
  anyone wants them. It becomes the declared set:

```rust
pub enum GroupScope {
    /// Every readable document. The default.
    All,
    /// Only documents in a declared partition.
    Declared,
}
```

  `set_heads_scope(Parts(..))` and `Config::heads_scope` change with it. Declaring or
  undeclaring moves the scope (the Hub's `scope_moved`), and undeclaring retracts heads with
  `Backend::align_heads`.
- A hive-wide "all frontiers" reader (blobs) needs a frontier part that is not per principal. I
  have not checked how `AutomergeFrontierTarget::All` is served today.

## 9. Interest

Interest and declaration are two ends of one thing, keyed by the same principal.

- `declare(P)` means "this hive maintains P and serves it".
- `Subject::GroupPart(P)` means "an individual wants P from peers".

Neither needs the other: a pulled part is only a notification and sets no local membership, and
declaring asks nothing of peers. The higher layer declares P on both nodes, then holds
`GroupPart(P)` interest where it wants the pull. Documents in no declared part come by
`Subject::Document` interest, as object routes.

## Open questions

1. **Row cost.** The rows-per-second measurement of section 2 decides whether synchronous
   upkeep is acceptable at `D*k`.
2. **Undeclare.** Chunked deletes, or a part drop (needs `big_automata` support)?
3. **Serve-time filter.** Where it sits in replay paging, and how the bucket-tree strategy is
   handled for a filtered peer.
4. **Object routes do nothing today.** `content.rs` says the per-document routes are accepted
   and ignored, and the part pull is the only content path. Section "no per-individual parts"
   relies on document interest fetching a document with no part, which is ADR 066 section 4's
   work and is not built. Until it is, a document granted outside every declared part is not
   pulled.
5. **`Subject::Group` readiness** waits on "our own part is caught up". With no per-individual
   part it needs a new definition, for example "the declared parts that govern it are Ready".
6. **The `lvl` column.** `positive_reach_of` drops it, and the join in section 2 needs it. I
   have not checked how `reach_standing` treats revocations against `lvl >= relay`.
7. **The all-frontiers reader** (section 8).
