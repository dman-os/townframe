# big_hive group parts: declared partitions, and how they are kept

Status: design for operator review. Nothing here is built.

Written against `c85854bf` (stack top plus the pending batch). Two things I rely on live on
other branches and I read them there: `SqliteKeyline::positive_reach_of` and
`src/big_hive/access_feed.rs` (`stack/automata-103-access-feed`, `122401c8`), and
`facade/interest.rs` (`stack/automata-99-facade-design`, `10cddcc9`, `59fb6f12`).

## Recommendation

1. **Declare, do not discover.** A group part is a *partition*: a principal the higher layer
   declares, with an owner. The part key stays the principal's 32 bytes, so any peer can name
   it with no negotiation. The hive keeps no part for a principal nobody declared, except two
   implicit ones: each individual the hive acts as, and each peer that is connected and pulling.
2. **Maintain membership with a hybrid.** The keyhive transaction already computes who stood
   over every affected document before and after. It writes **access rows always** (so a
   revocation is immediate) and **membership rows up to a budget of B rows per transaction**
   (start B = 2,000, measure). Past B it writes one small durable backlog row per part, and a
   derived step finishes the rest in chunked transactions. Declare-time backfill uses the same
   derived step. This is old `group_part_worker.rs` made cheap by the reach index, and it keeps
   the access feed's rule (write in the admission's transaction) where that is safe.
3. **A remote subscription always works, by lazy declaration with limits.** An authorised peer
   that pulls an undeclared part makes us declare it on a lease. Until it has settled we answer
   `Refused`, which the client already treats as "keep the route, retry". The client's own
   per-principal part keeps flowing the whole time, because it is a superset of any part it is a
   member of. So the fallback is complete by construction.
4. **Declaration and interest are one facade, two axes.** Declaring is "I maintain and serve
   P" (hive-wide, durable, owned). Interest in `Subject::GroupPart(P)` is "I want P from my
   peers" (per individual, a lease). One `Partitions` handle covers both, and a declaration can
   carry `mirror` to take the interest with it.
5. **The topic is the part.** Local consumers follow `frontier_part(part(P))` in
   `frontier_part_store` (automerge heads) or `part(P)` in the part store (tree heads). Frontier
   rows join only *declared* parts that the heads scope admits, which is less write
   amplification than today's one-part-per-reader.

Decisions I need from the operator are in the last section.

## 0. What exists now (so the rest is grounded)

- The keyhive driver's locked operation computes `affected(subjects)`: the subjects themselves
  plus `positive_reach_of(subject)` for each, "however far up", one indexed range read per
  subject. It then reads `standing` (Keyline `members`) for each affected subject before and
  after, and `write_parts` turns the diff into rows.
- `write_parts` today writes, for **every** principal whose standing changed: a tree-object
  membership in `part(principal)`, a frontier membership in `frontier_part(part(principal))`
  (when a frontier exists and the heads scope admits the part), and the principal's access to
  its own part, granted with its first member and revoked with its last.
- So today there is a part for every reader of every document: individuals, groups, relays.
  This is old big_repo's per-group part generalised to every principal, from `c1a4c20c`.
- A part's access is part-granular: `(part, peer) -> level` rows, judged at page time (ADR 060
  decision 4). There is no per-object ACL, and I recommend keeping it that way.
- A content change re-stamps every live membership of the object (`set_payloads` in
  `big_automata_sqlite/write.rs`). So the write cost of one document change is the number of
  parts the document is in. That number is what declaring bounds.
- Part membership for a non-document subject (a group, an individual) is a *pending*
  membership: it has no payload, so it is not in the log and nothing replicates. That is
  harmless, and it removes the "is this key a document" race (see point 3 below).

## 1. What group parts are for

The driver is the topic: a collection-based notification primitive over big_automata. A part is
a set of objects with a stamped log, so a consumer gets "something in this set changed" with a
cursor, replay and live wake-up for free. It serves two readers:

- **Peers.** The part of tree objects (payload: sedimentree heads) is what a peer replays to
  learn which documents changed, then pulls each by subduction.
- **Local consumers.** The part of frontier objects (payload: automerge heads and the tree
  revision) is what the datum-set index, blob projection and `big_node` follow. It is local-only
  (executor law 6): nobody is granted it.

The higher layers' real needs, from the code:

- `big_cabinet/drawer/mirror.rs`: `Mirrored.groups` is the meta, docs and sensitive group of
  every mirrored drawer. That is the declared set: three principals per mirrored drawer,
  changing as drawers are added or removed. Sizing: hundreds to low thousands.
- `big_cabinet/index/datum_set.rs:1048` and `big_blobs/workers.rs:332`: both follow the
  frontier. Blobs follows all of it (`AutomergeFrontierTarget::All`). The datum-set index wants
  it per part. The "all" reader needs no per-part membership.
- `big_node/peers.rs:830-850`: per peer, `wanted groups`, minus the ones the peer has standing
  over, become part routes `group_part_id(group)`. Under Keyline this is "interest in
  `GroupPart(P)` for each peer whose standing over P we know".

Selective mirroring, materialization scoping and drawer listings are consumers of the same
declaration. They do not shape it.

## 2. Declaring partitions

### Shape

A declaration is `(owner, principal)`. The part stays declared while any owner holds it, so
cabinet, blobs and `big_node` can declare overlapping sets and none can undeclare another's.

```rust
/// Who holds a declaration. Cabinet, blobs and the node each pass their own.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Owner(pub Arc<str>);

/// How a partition is held.
pub struct Partition {
    pub principal: Identifier,
    /// Documents in this partition materialize and publish automerge heads (see section 7).
    pub heads: bool,
    /// Also want this part from every peer that stands over it: the interest of section 8.
    pub mirror: bool,
}

/// One atomic change by one owner. N principals are one transaction.
#[derive(Default)]
pub struct PartitionChange {
    pub declare: Vec<Partition>,
    pub undeclare: Vec<Identifier>,
}
```

### Making N cheap

- **One write transaction for the whole batch**: one `partitions` row per principal, one
  `ensure_parts`, one `grant_access` for the part's standing. No per-principal round trip.
- **Set replacement.** Higher layers compute a desired set from their own state (cabinet from
  its drawer registry). `set(owner, desired)` diffs against what the owner holds and applies
  only the difference, so a caller does not track deltas by hand and a restart re-asserts the
  same set at no cost.
- **Backfill is the derived step, not the declare call.** Declaring returns once the
  declaration row is durable. Membership fills in chunks (section 4). A watch reports
  `Materializing { done, of }` then `Settled`.
- **Reach is read once per principal**: one range scan of `keyline_reach` on `(n = P)`. For N
  principals that is N indexed range reads, `O(sum of |reach(P)|)` rows read in total.

### Storage

A hive-wide table, like the access feed's part: Keyline is one store shared by every
individual, so there is one answer per principal. Declarations are **hive-wide, not per
individual**. Interest stays per individual (section 8).

```rust
/// Durable, in the hive's database, written in the transaction of the call.
struct DeclarationRow {
    principal: Identifier,
    owners: BTreeSet<Owner>,            // empty owners and no lease => undeclared
    lease_until: Option<Timestamp>,     // lazy declarations only (section 5)
    heads: bool,
    settled_at: Option<KeylineVersion>, // None until the first backfill completes
    backlog: bool,                      // overflow marker (section 4)
}
```

The set of declared principals is held in memory too (a `BTreeSet` behind the same cell pattern
as `ScopeCell`), so the keyhive transaction filters readers with no query.

### Facade

```rust
impl<D: SqliteDb> BigHive<D> {
    /// Apply `change` as `owner`, atomically. Returns when it is durable, not when it has settled.
    pub async fn partitions(&self, owner: Owner, change: PartitionChange) -> Rev;

    /// Make `owner`'s declarations exactly `desired`: declare the missing, undeclare the extra.
    pub async fn set_partitions(&self, owner: Owner, desired: BTreeSet<Partition>) -> Rev;

    /// Every declared principal, with its state.
    pub fn declared(&self) -> watch::Receiver<Arc<BTreeMap<Identifier, PartitionState>>>;
}

pub enum PartitionState {
    /// Rows still being written. Replay answers Refused.
    Materializing { settled: u64, remaining: u64 },
    Settled { at: KeylineVersion },
}
```

## 3. Membership: "everything reachable by delegations from P"

`positive_reach_of(P)` is the right query and the one the driver already trusts. Three points.

1. **It returns subjects, not documents, and ignores power.** `reach_subjects.sql` selects
   `DISTINCT s` and drops `lvl`. The part must follow `serves` (effective power at least
   `Relay`), as every current part does. So backfill needs the level: use the sibling
   `reach_standing` row (which carries `lvl`) or add a `reach_subjects_with_level` query. A
   revoked path is not in the live set: the stored reach is "monotone", so I assume the
   existing `effective_power` check is what the driver already uses for `standing`. Backfill
   should call the same `standing`-style filter per document and not trust raw reach alone. I
   did not verify this against `keyline_sqlite`, so it is a thing to check in the first
   implementation test.
2. **Subjects that are groups or individuals become pending members.** They have no tree, so
   they never get a payload and never reach the log. This is what `affected` already does today
   ("a subject that is a group gets rows for its own object"). It means the unknown-kind race
   does not matter for membership. The cost is pending rows, `O(groups in reach(P))`. If that
   proves large, filter by key epoch at *backfill* only, and treat a wrong guess as harmless
   because the in-transaction path still adds it when its first CGKA op lands.
3. **Following Keyline incrementally needs no new code.** The incremental diff is the existing
   `write_parts` loop with the reader set filtered to declared principals. A membership
   change to G adds or removes (document, P) rows for each declared P in `members(G)`. A new
   delegation to a document adds it to every declared P that reaches it.

## 4. Where to maintain it: the evaluation

### Terms

- `A`: documents affected by one keyhive operation (the subject plus its reach).
- `M`: members per document (Keyline `members`).
- `N`: declared partitions. `k`: declared principals whose standing changes in one operation.
- `D(P)`: documents in the part of P.

### What a transaction costs today, and with N declared

| Step | Cost | Depends on N? |
|---|---|---|
| affected: reach reads | one range scan per subject, `O(\|reach(s)\|)` | no |
| standing before and after | `2 * A` Keyline `members` reads, `O(A*M)` rows | no |
| membership rows | one per (affected document, changed declared reader) | only through `k` |
| frontier rows | same, for documents with a frontier and a part the heads scope admits | only through `k` |
| `member_count` and grants | one read per changed principal | only through `k` |
| declared filter | one `BTreeSet` lookup per (document, changed reader) | `O(log N)`, in memory |

So **N alone does not raise the cost of a transaction.** What raises it is how many of the N
actually change. Today every principal counts as declared, so the table's `k` is "every
changed reader". Declaring N only removes rows. It never adds a per-N term.

### The two bad cases

- **A group with many documents.** Adding Q to group G with `D` documents: `A = D`, the
  standing reads are `2*D*M`, and if Q is declared that is `D` membership rows (and up to `D`
  frontier rows). A group with 10,000 documents is 20,000 rows in one transaction.
- **A delegation that moves many declared parts.** Adding group Q, which has `k` declared
  members, to G: rows are `D * k`, bounded above by `D * N`. This is the worst case, and
  it is the same product the current design pays with `k` = every member of Q.

The cost that matters is not CPU. It is how long the **single SQLite writer** is held, because
content commits queue behind it. I have no measurement of row cost. As an assumption to test, a
membership row with its bucket stamp and log row is in the tens of microseconds, so 20,000
rows holds the writer for a fraction of a second to a few seconds. The harness is
`keyhive_driver/tests/costs.rs` (it already counts `readers_computed`) plus the perf playbook;
**measure rows per second before fixing B**.

### The three alternatives

**A. Inert mapping at read time** (old `keyhive_access_stream.rs`). It stores nothing and reads
Keyhive state when asked.

- Good for *authorisation*: "may X read P" is one reach lookup at page time. Zero write cost,
  immediately correct.
- Wrong for the *topic*. A part's value is its stamped log: a content change re-stamps a
  membership row, and that stamp is the notification. An inert mapping has no such row, so a
  consumer would follow the global frontier and filter each entry by reach. That is
  `O(all frontier changes)` per consumer, so `N` consumers read everything `N` times. And a peer
  cannot replay a part that has no rows or bucket fingerprints.
- Verdict: use it for the authorisation check only (section 5). Not for the part.

**B. Derived, crash-recoverable step** (old `group_part_worker.rs`). The admission log feeds a
worker through a cursor, and a source row is acknowledged only after all derived work is done.

- Good: no writer-lock spike. Bounded chunks. The old worker's cost problem was its affected-set
  expansion, which scanned every group or document; the reach index removes that.
- Bad as the *only* path: membership lags the keyhive change. For adds, that is a late
  notification. For revocations it is a security gap, unless access rows stay transactional.
  It also reopens the racing the AGENTS note warns about: a document published before its
  membership lands misses the frontier part and must be repaired by the worker.

**C. Everything in the keyhive transaction** (what `write_parts` and the access feed do).

- Good: no race, no worker, no lag, exact. A consumer never sees a change that rolled back, or
  misses one that committed.
- Bad: `D * k` rows in one transaction, unbounded.

### Recommendation: a hybrid, split by what is unsafe to lag

- **Always in the transaction:**
  1. the access rows `(part(P), peer(X))` for each declared P and each X whose standing over P
     changed (this is `members(P)`'s diff, already in `standing`);
  2. the declaration's own state change;
  3. the **access feed entries**, as they are now.
  Revocation is therefore immediate, which is the rule `content.rs` states ("the part store
  lets it read what keyhive lets it read, in one transaction").
- **In the transaction up to B membership rows** (tree and frontier together, counted
  together). This is the common case and keeps the old exactness.
- **Past B:** write the access rows, write `backlog = true` on each affected declared part with
  the Keyline version it must reach, and stop. A derived step takes it from there.

```rust
/// The derived step: drain one part's backlog in chunks of at most B rows per transaction.
/// Idempotent, so a crash between chunks repeats work and never loses it.
struct Settler {
    chunk: usize, // B
}

impl Settler {
    /// Computes desired membership of `P` from current reach and standing *inside the chunk's own
    /// write transaction*, diffs it against the part's rows in a document range, writes the
    /// difference, and advances the part's `settled` cursor over that range.
    async fn settle_chunk(&self, principal: Identifier, after: Option<DocumentId>) -> Option<DocumentId>;
}
```

Why this is safe: a chunk reads Keyline inside the writer, so it serialises with every keyhive
transaction. A removal that committed earlier is already out of reach, and one that commits
later is applied by the in-transaction diff. Adding an already-live row is a no-op
(`add_members` skips live members). Removing a row that has not been added is a no-op. So
chunks and in-transaction diffs commute.

Why this over C alone: it bounds the writer hold to `B` rows plus the reads. Why this over B
alone: the common case is exact, and access never lags.

Declare-time backfill and a part's repair are the same `settle_chunk`. So there is one derived
path, used for backfill, overflow and `doctor`-style reconcile.

### Bounds, stated

- Writer hold per keyhive transaction: reads `O(A*M)` (unchanged) plus at most `B` membership
  rows plus `O(k)` access rows. `k` is bounded by the members of the group that changed, and
  access rows are one per (declared part, member), not per document.
- Content-change write amplification: the declared parts the document is in, `k_D`, instead of
  every reader. If you declare three groups per mirrored drawer and a document is in one
  drawer, `k_D` is about 3 plus implicit parts.
- A cap on declared parts, a soft limit of 10,000, and a gauge for `max k_D`. Beyond that,
  tell the higher layer to declare fewer, wider groups.

### Relation to the access feed

The feed is the model for the in-transaction half: it already writes one row per affected
subject in the admission's transaction, from the same `standing` diff, and it writes nothing
when nothing changed. The two differ in one way that matters. The feed writes **one row per
subject** (its cost is `A`). A partition writes **one row per (subject, declared member)**
(its cost is `A * k`). That product is why partitions need a budget and the feed does not.
The access feed also serves as the declaration's repair signal: a subject whose feed entry
changed and whose declared part has no matching rows is a divergence the settler should fix.

## 5. A remote subscription must be robust

Take a client X that wants part P from peer R.

### Who may pull P: the rule

**X may pull part(P) from R if and only if X has `Relay` standing over P in R's Keyline,
as of the page.** In symbols, `serves(effective_power(X -> P))`. Two corollaries:

- P = X is always allowed: an individual's own part (`principal == peer`). That is today's
  rule.
- A part the hive never declared is indistinguishable from one X may not read: both answer
  `Refused` (ADR 060 decision 4).

It is stored as the existing part access row `(part(P), peer(X), Read)`, written in the keyhive
transaction from `standing(P)`. So page-time authorisation needs no new mechanism. The
read-time check of alternative A is the cross-check I would add to the first test: for every
row, `access row == serves(effective_power(X -> P))`.

### What a peer that can read only some of P's documents is served

Normally this does not arise. Keyline powers only attenuate along a chain. If X reaches P at
power `a` and P reaches D at power `b`, X reaches D at `min(a, b)`, and P only lists D when
`b >= Relay`. So `a >= Relay` implies X may fetch every document the part lists. I have not
verified this against Keyline's dispute and multi-path semantics, so treat it as a claim to
test.

If it does not hold in some case, the failure is bounded:

- The part lists a document id and its sedimentree heads (ciphertext-safe). It does not carry
  content.
- Content is gated per document by the subduction policy (`Relay` standing over *that*
  document, the same floor). A listed document X cannot fetch is `Refused` at pull, and the
  client treats a refused pull as final for that object until the peer notifies again.

So the worst case is that X learns a document id it cannot read. I recommend **accepting that
and not building a per-peer filtered view**: part-granular access is the design (ADR 060), and a
filter would reintroduce per-object ACLs. This is a decision to confirm.

### How P gets materialized when R has not declared it

Options I considered, and what I recommend:

| Option | Verdict |
|---|---|
| R computes P on demand when asked, per request | Rejected. Replay needs stamped rows, cursors and bucket fingerprints. Computing at request time cannot give them, so it is a declaration in disguise. |
| Fall back to the per-principal part alone | Always true, but not enough: it gives X no selectivity, and the topic wants P. Kept as the floor. |
| **Lazy declaration on subscribe, with limits** | **Recommended.** |
| Refuse all undeclared parts | Simple, but a peer that cannot declare would never get a part. |

The rule on R's side, in the service wrapper that binds `ServingNode::part_store` to the
embedder's server (I have not read its code, so the exact hook is open):

1. A route or summary request for part(P) from authenticated peer X, where P is undeclared.
2. If `serves(effective_power(X -> P))` is false: `Refused`. Stop.
3. If the lease limits allow, declare P with `Owner::Lease(X)` and `lease_until = now + TTL`,
   then answer `Refused` while it is `Materializing`.
4. Every pull renews the lease. A lease with no pull for TTL is undeclared.

```rust
pub struct LeaseLimits {
    pub per_peer: usize,        // start 16
    pub total: usize,           // start 1_024 across all peers
    pub max_documents: u64,     // reach(P) larger than this: Refused for good, start 50_000
    pub ttl: Duration,          // start 24h
}
```

Checks before declaring: the part's `|reach(P)|` is one indexed count and is read first, so a
too-large P costs one query. The limits keep a malicious peer from making a relay maintain
thousands of parts: each lease costs the relay `D(P)` rows and a share of every later change.
An implicit lease for a peer's **own** part is exempt from `per_peer` and is held while it is
connected plus the TTL, since that is the relay's core job.

### The client's side

The client keeps the route wanted on `Refused` and backs off. That machinery exists
(`PeerDriver` route updates, the Hub's per-route retries). The client also keeps pulling
`ours`. Nothing is lost while P is refused: P is a subset of `ours` whenever X stands over P.
When P settles, the next retry is answered and X pulls it from its cursor.

### How the cursor behaves when R first materializes P

The server keeps no cursor. The client holds one per `(peer, part)`, and revisions come from
one global stamped log (ADR 061). So:

- **No cursor yet** (the usual case): replay from the start. Backfill stamps its rows with the
  revisions of its chunks. The client reads all of them, in order.
- **A cursor from an older incarnation of P** (P was undeclared, then redeclared): the new rows
  are stamped after the old ones, so a cursor `c` sees every new row. Rows that were removed
  at undeclare time are tombstones the client still receives ("ghost members", ADR 060
  decision 6). That is correct but wasteful: undeclaring a part with `D` documents leaves `D`
  tombstones that a returning client then reads. Preferable: **a part drop** that deletes the
  part's rows without tombstones. A peer's replay is only a notification, so it loses nothing
  by missing the removals. This needs a `drop_part` in `big_automata`, which I have not
  checked exists; ADR 060's "Deferred" list mentions tombstone pruning as open.
- **The client must not call an empty, unsettled part "synced".** The serving side answers
  `Refused` until `settled_at` is set, so there is no first answer that looks like "caught up
  with zero members". That is the one new rule; it is what makes a lazy declaration safe.
- **Settle during a pull.** Chunks stamp increasing revisions, so a client mid-replay simply
  gets more rows past its cursor. A chunk is atomic, so a client never sees half a chunk.

## 6. Fate of the per-principal parts

Today every principal in `members(doc)` gets a part, written in every transaction. Under this
design:

- **Keep the part of each individual the hive acts as**, as an implicit declaration. The
  connection pulls it (`Content::ours`), the `Subject::Group` readiness depends on it, and it
  is the complete fallback for documents granted to us outside any declared partition. That
  is the answer to the operator's "keep as fallback or drop": it is kept for our own
  individuals, and it is a superset of every partition we are a member of.
- **Do not keep an eager part for every other principal.** That is the part of a group nobody
  declared and of a remote peer that is not connected. It costs a membership row, a
  re-stamp per content change, and a frontier row per reader, for a part nobody reads.
- **A connecting peer's own part is a lazy implicit declaration.** The peer authenticates
  as X and pulls part(X). Under section 5 that is a lease declared on first pull. For a relay
  this is the same work as now, per connected client, and nothing for clients that are gone.

The consequence for a relay with many mostly-offline clients is real: it stops paying for
clients that are not connected, and pays a `Materializing` delay on a client's first
reconnect after its lease has expired. With a 24h TTL that delay is rare. The TTL is a knob
and a decision below.

## 7. Frontier and automerge-heads scope per declared part

- **Membership.** In `write_parts` the frontier row joins `frontier_part(part(P))` only when
  P is declared and `heads_scope.admits_part(part(P))`. Nothing else changes in
  `executor::frontier_part`, so executor law 6 (a frontier is local, in a scope nobody is
  granted) holds as written. The executor resolves a frontier's parts inside the commit
  transaction, so a declaration that lands between a plan and its commit is followed.
- **All-frontiers reader.** Blobs wants every frontier. It reads the frontier scope's log
  without a part filter. That needs a hive-wide frontier part (one more `frontier_part`-style
  key, `ALL`), because a document in no declared part would otherwise have no frontier
  membership at all. I have not verified how `AutomergeFrontierTarget::All` is served today;
  if it already reads the log with no part, this is a no-op.
- **The heads scope keys on declarations.** Today `GroupScope::Parts(BTreeSet<PartKey>)` names
  principal parts that exist whether or not anyone wanted them. It must not name an
  undeclared part, because that part will not have rows. I recommend replacing it:

```rust
/// Which documents the node materializes and publishes heads for.
pub enum GroupScope {
    /// Every document the node can read. The default.
    All,
    /// Only the documents in a declared partition whose `heads` flag is set.
    Declared,
}
```

  `Partition::heads` is then the per-part switch, and `set_heads_scope` goes away: scope
  changes arrive as `partitions(...)` calls, which already trigger the Hub's `scope_moved`.
  This breaks `set_heads_scope`, `Config::heads_scope` and `GroupScope::groups`. Per the
  repo's rules I break them, and I list every site I know: `scope.rs`, `facade.rs:271,815,822`,
  and the executor/driver/catalog readers of `ScopeWatch`. A caller that wants the old
  per-principal scope declares the same principals with `heads: true`.
- **What `Declared` admits.** A document is in scope when any declared partition with
  `heads: true` contains its tree object. That is exactly what `admits(parts)` computes now over
  the object's parts, so the Hub's catch-up and the executor's `OutOfScope` laws are unchanged.
- **Retraction** on undeclare, or on `heads` turning off, is the existing
  `Backend::align_heads`: a frontier leaves the frontier parts that left the scope.

## 8. Relation to interest

`Subject::GroupPart(Identifier)` on `stack/automata-99-facade-design` is "the part of a
principal, as a part route besides our own to each session that may serve it". Declaring is
different, so I would not merge the two types, but they must be one facade because they name the
same thing.

| | Declare | Interest `GroupPart(P)` |
|---|---|---|
| Direction | We maintain and serve P | We want P from peers |
| Scope | Hive-wide, durable, owned | One individual, in memory, a lease |
| Effect | Part rows, access rows, frontier rows | A part route on sessions that stand over P |
| Needs the other? | No | No |

They are independent. A pulled part is only a notification (ADR 060 decision 2): replay never
sets our membership, so wanting P from a peer needs no local part(P). And declaring P serves
peers and local consumers without wanting anything from peers.

The coherent facade:

- `Partition::mirror = true` takes `Interest::GroupPart(P)` for **each individual the hive acts
  as that stands over P**, held for as long as the declaration. This is the cabinet's case: it
  declares a drawer's three groups, mirrored, and gets both the local topic and the peer pull.
- Bare `BigHive::interest(by, Subject::GroupPart(P))` stays for "pull without maintaining":
  a one-off, per individual, with no local part.
- `Interest::availability` for `GroupPart(P)` reads: `Missing` (no standing over P),
  `Pending` (route wanted, peer `Refused` or unsettled), `Ready` (settled at the peer by a sync
  fact made after our standing, the rule `59fb6f12` already uses for `Group`).
- A new `PartitionState` and the interest `Availability` are two views of one thing, one
  local (is the part built here) and one remote (is it caught up there). A caller that wants
  "fully ready" waits on both: `partition_ready(P)` is that conjunction.

```rust
impl<D: SqliteDb> BigHive<D> {
    /// Local part settled, and (if `mirror`) every serving session caught up.
    pub async fn partition_ready(&self, principal: Identifier) -> Result<(), Draining>;
}
```

`Subject::Group(GroupId)` and `Subject::GroupPart(Identifier)` overlap for a group id. I would
keep `Group` for "I want what this group governs, and wait for my standing" (it uses our own
part), and `GroupPart` for "I want that group's own part".

## 9. The facade API in one place

```rust
impl<D: SqliteDb> BigHive<D> {
    // --- declare ---
    pub async fn partitions(&self, owner: Owner, change: PartitionChange) -> Rev;
    pub async fn set_partitions(&self, owner: Owner, desired: BTreeSet<Partition>) -> Rev;

    // --- list ---
    pub fn declared(&self) -> watch::Receiver<Arc<BTreeMap<Identifier, PartitionState>>>;
    pub fn partition(&self, principal: Identifier) -> Option<PartitionState>;

    // --- the topic, for local consumers ---
    pub fn topic(&self, principal: Identifier) -> Topic<D>;

    // --- readiness ---
    pub async fn partition_ready(&self, principal: Identifier) -> Result<(), Draining>;
}

/// A declared part as a notification source. It is a read handle; it writes nothing.
pub struct Topic<D: SqliteDb> {
    /// Tree objects (sedimentree heads): what peers replay. In `part_store`.
    pub tree: (SqlitePartStore<D>, PartKey),
    /// Frontier objects (automerge heads): local only. In `frontier_part_store`.
    pub frontier: (SqlitePartStore<D>, PartKey),
}

impl<D: SqliteDb> Topic<D> {
    /// The selector a consumer opens a `RevStream` with, over the frontier part.
    pub fn frontier_selector(&self) -> LogSelector;
    pub fn tree_selector(&self) -> LogSelector;
    /// Whether a document is in the topic now. A point read of the part's membership.
    pub async fn contains(&self, doc: DocumentId) -> bool;
}
```

A consumer opens a `RevStream` over `topic.frontier` with its own persisted revision,
exactly as the access feed is walked: the consumer owns its cursor and the topic owns neither
cursor nor ack. A topic of an undeclared or unsettled principal is an error at the call
(`topic()` returns `None`), not an empty stream, so a caller cannot mistake "not built" for
"nothing changed".

## What this does not settle, and I did not check

- Row costs are assumed. B = 2,000 is a placeholder until `rows per second` is measured.
- `reach_subjects` drops the level. Backfill and the reach-versus-effective-power relation
  need a test (section 3, point 1).
- The attenuation claim in section 5 is unverified against Keyline's dispute handling.
- Where the lazy-declare hook sits in the serving path, and whether `big_automata` can drop a
  part without tombstones.
- How `AutomergeFrontierTarget::All` is served today.
- I did not read the rest of `interest.rs` past its module docs and the `Subject` type, so the
  `partition_ready` wiring against the Hub's `Availability` is a sketch.

## Decisions needed from the operator

1. **Hybrid or pure transactional?** I recommend budgeted transactional plus a derived settle
   step (access rows always in the transaction). Pure transactional is simpler and unbounded
   for a large group. Which do you want, and is `B = 2,000` a fair starting budget?
2. **Eager or lazy per-principal parts?** Keep only our individuals' parts and lazily declare
   every other principal's, a connecting peer's own part included (recommended), or keep
   eager parts for every reader as now?
3. **Lazy declaration on subscribe at all, and its limits.** Per peer 16, total 1,024, 50,000
   documents per part, a 24h TTL. Are these the right order of magnitude for a relay?
4. **Undeclare: tombstones or a part drop?** A drop needs a `big_automata` change and avoids
   `D` tombstones a returning client must read.
5. **Declarations hive-wide or per individual?** I recommend hive-wide (Keyline is shared),
   with per-individual interest.
6. **Owners.** Is a ref-counted owner set the model, or should one layer own the whole set?
7. **Replace `GroupScope::Parts` with the per-declaration `heads` flag.** This breaks
   `set_heads_scope` and `Config::heads_scope`. Confirm.
8. **Accept that a member of P may learn the id and sedimentree heads of a listed document it
   cannot itself fetch**, in the case where attenuation does not hold (section 5). The
   alternative is a filtered part, which means per-object access.
9. **Pending membership for non-documents.** Accept pending rows for groups in `reach(P)`
   (recommended, no kind race), or filter by key epoch at backfill?
10. **Does `mirror: true` on a declaration take interest on every individual that stands over
    it, or on a named one?** I assumed every individual of the hive.
11. **Cap on declared partitions.** A soft limit of 10,000 with a gauge on `max k_D`, or none
    for now?
