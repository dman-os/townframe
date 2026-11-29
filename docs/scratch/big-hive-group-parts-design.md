# big_hive group parts: declared partitions

Status: design, not built. Written against `c85854bf`. It relies on `positive_reach_of` and the
access feed (`stack/automata-103-access-feed`) and on `facade/interest.rs`
(`stack/automata-99-facade-design`).

## The shape

- A **partition** is a principal the higher layer declares. Its part key is the principal's 32
  bytes. Its part lists every document reachable from the principal by delegations, where the
  principal's power over the document is at least Relay.
- Declarations are **hive-wide and durable**. Keyline is one shared graph, so there are no
  per-individual scopes.
- Upkeep is **one chunked mechanism with two triggers**. A small change is written inline by a
  set-based join in the keyhive transaction. A large change, and a new declaration, set the part
  to `Backfilling` or `Rescanning`, and a resumable job re-derives it in short transactions.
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
    /// Just declared. The job derives membership from `cursor`.
    Backfilling { cursor: Option<DocumentId> },
    /// Hit by a large change. The job re-derives membership from `cursor`.
    Rescanning { cursor: Option<DocumentId> },
    Ready,
}

pub struct Topic<D: SqliteDb> {
    pub tree: (SqlitePartStore<D>, PartKey),     // sedimentree heads, what peers replay
    pub frontier: (SqlitePartStore<D>, PartKey), // automerge heads, local only
}
```

No owner and no ref-count. If a second declarer appears, add a count then.

A consumer opens a `RevStream` over `topic.frontier` with its own persisted revision, as the
access feed is walked. `topic()` is `None` for an undeclared part. A part that is not `Ready` is
returned, and a consumer reads its state from `declared()` and treats it as incomplete.

## 2. Small delta: inline in the keyhive transaction

Upkeep runs per delegation. For each affected subject the transaction writes two set-based
statements that join `keyline_reach` against the declared-parts table.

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

A matching pair of deletes removes what the change took away. The real writes go through the part
store's `add_members` and `grant_access`, which stamp revisions and bucket fingerprints, so this
is the shape of the set and not literal SQL. An unchanged membership stamps nothing.

- The declared filter is a join, so cost follows how many declared parts the change touches, not
  N.
- Frontier rows follow in the same write: a frontier joins `frontier_part` of each declared part
  its document is in, when the heads scope admits the part.
- Non-documents (groups, individuals) in reach become pending members. They have no payload, so
  nothing replicates, and there is no "is this key a document" race.
- The reach query must carry `lvl`. `positive_reach_of` drops it today (`reach_subjects.sql`).
  The build adds the column back.

## 3. Large delta, backfill and rescan: one chunked job

One delegation can move `D*k` rows: `D` documents the changed group governs, `k` declared parts
that reach it. Writing all of them holds the single writer. So the transaction first **counts**
the rows the join would write (the same join as `COUNT(*)`, an indexed range read) and compares
the count to a threshold `T`.

- **At or below `T`:** write the rows inline, as in section 2.
- **Above `T`:** write only the Keyline change and the **access rows**, then set each affected
  part to `Rescanning` with its cursor reset to the start. The access rows stay inline because
  they are bounded by principals over the part, not by documents, and a revocation must take
  effect at once.

`T` comes from the bench below. Start the search near 2,000 rows.

**Backfill is the same job.** `declare` inserts the row with `state = Backfilling` and
`cursor = start`, and commits. The hive's own loop runs the job, and on boot it resumes every
part that is not `Ready`.

```sql
-- one chunk, its own short transaction
INSERT INTO members (obj, part)
SELECT r.s, :part
  FROM keyline_reach r
 WHERE r.n = :principal AND r.lvl >= :relay AND r.s > :cursor
 ORDER BY r.s
 LIMIT :b            -- start at about 1,000
    ON CONFLICT DO NOTHING;
-- the same chunk deletes members of the part in (:cursor, :last] that the reach no longer has
-- then: UPDATE declared SET cursor = :last WHERE principal = :principal
```

- A chunk that returns fewer than `b` rows also deletes the part's members after the cursor, and
  sets `state = Ready`.
- Each chunk reads the reach as it stands inside its own write transaction, so it serialises with
  keyhive transactions. A removal that committed earlier is already out of reach. One that
  commits later is a small delta (applied inline) or another large one (resets the cursor).
- The incremental path also covers parts that are not `Ready`. Both paths are idempotent, so
  they commute.
- A second large delta on a part that is already `Rescanning` resets its cursor again.

### Safety

A part that is not `Ready` is answered with replay's existing refusal, and the client **backs off
on that part** and retries. The refusal reads the same as an unreadable part (ADR 060 decision
4). So stale membership after a large revocation is never served: the access rows of the
revocation were written inline, and the membership is not served until the rescan has finished.

### Worked example

A group G governs 20,000 documents. Take `T = 2,000` and chunks of `b = 1,000`.

| Case | Rows if inline | What happens |
|---|---|---|
| **A.** G is delegated to one declared principal P (`k = 1`) | 20,000 membership, plus up to 20,000 frontier | Above `T`. The transaction writes the Keyline change and P's access rows, and sets P to `Rescanning`. The job runs 20 chunks of 1,000 documents. |
| **B.** G is added under a group Q that `k = 50` declared principals reach | 50 x 20,000 = 1,000,000 membership, plus up to 1,000,000 frontier | Above `T`. The transaction writes the Keyline change and the access rows (one per new principal over each declared part), and sets 50 parts to `Rescanning`. The job runs 50 x 20 = 1,000 chunks of 1,000 documents. |
| **C.** One document is added to G (`k = 50`) | 50 | Below `T`. Inline. |

The inline writer hold in B would be a million rows. With chunks it is at most 1,000 rows at a
time, and each part is refused until its 20 chunks are done.

### The cost to measure

I have not measured row cost. Add to `keyhive_driver/tests/costs.rs` a rows-per-second
measurement of the inline join and of one chunk: `D` in {1k, 10k, 100k}, `k` in {1, 10, 100},
reporting writer hold time and rows per second. It sets `T` and `b`. If a chunk of `b` rows is
still too long a hold, the answer is a smaller `b`. If the count join is itself slow, the design
needs another way to estimate the delta.

## 4. Undeclare

Remove the part's members and access in chunked deletes, then the row. Or drop the part outright.
This is an open question: chunked deletes leave tombstones for a client that returns, and a drop
needs support in `big_automata` that I have not checked.

## 5. Remote pulls

- A peer that asks for a part we have not declared, or one that is not `Ready`, gets replay's
  existing refusal.
- The client **backs off on that part** and retries. Other parts and routes carry on.
- No leases and no lazy declaration. The higher layer declares the same parts on both nodes.

## 6. Authorization, and several individuals

- A peer may pull part(P) when its **remote principal** has Relay standing or above over P in
  the shared Keyline. The access rows of section 2 are exactly that set.
- Connections are keyed `(local individual, peer)`. A declaration is hive-wide, so every
  individual's connection to a peer sees the same parts, and the judgement uses the remote
  principal only.

## 7. What a peer is listed: no per-peer filter

Membership requires **P's power over each document to be at least Relay**. That is the
`lvl >= :relay` in the joins. Keyline attenuates: the power of a chain is the minimum of its
links. So a peer with Relay or more over P has at least `min(its power over P, P's power over D)`,
which is at least Relay, over every member D. It can fetch every document the part lists.

So the part lists nothing a peer cannot fetch, and no per-peer filter is needed. The part is the
same for every authorised peer, so the bucket walk is unaffected.

**Check for the build:** confirm the attenuation holds under revocations and disputes. A test
should assert, for every access row `(part(P), X)` and member D of part(P), that
`serves(effective_power(X -> D))`.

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

1. **Row cost, `T` and `b`.** Set by the bench in section 3.
2. **Undeclare.** Chunked deletes, or a part drop (needs `big_automata` support)?
3. **Attenuation under revocations and disputes.** A build check (section 7).
4. **Object routes do nothing today.** `content.rs` says per-document routes are accepted and
   ignored, and the part pull is the only content path. "No per-individual parts" relies on
   document interest fetching a document with no part, which is ADR 066 section 4's work and is
   not built. Until it is, a document granted outside every declared part is not pulled.
5. **`Subject::Group` readiness** waits on "our own part is caught up". With no per-individual
   part it needs a new definition, for example "the declared parts that govern it are Ready".
6. **The all-frontiers reader** (section 8): how `AutomergeFrontierTarget::All` is served.
