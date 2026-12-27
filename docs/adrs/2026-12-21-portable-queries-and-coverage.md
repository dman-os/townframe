---
status: accepted
date: 2026-12-21
alias: ADR 090
related: [browsing-and-composing-in-daytxt, content-driven-composition, cabinet-datum-predicates-and-polling, references-and-urls, one-permission-model-for-nodules-and-micros, clay-docs-on-the-collection-waist]
---

# Portable queries over partially available drawers

**Status:** Accepted, 2026-12-21. Decision: typed, index-backed queries under existing caller authority;
only the local profile in §8 is for Thursday. The example names are experimental. Later path, index
publication and retention designs are directions, not available operators or agreed node protocols.

Supports [FDR 010](../fdrs/2026-12-21-browsing-and-composing-in-daytxt.md) and [ADR 091](2026-12-21-content-driven-composition.md).
Builds on [predicates and polling](2026-10-31-cabinet-datum-predicates-and-polling.md),
[references](2026-11-10-references-and-urls.md), [permissions](2026-11-17-one-permission-model-for-nodules-and-micros.md)
and [Clay document collections](2026-11-24-clay-docs-on-the-collection-waist.md).

## 1. Context and decision

Assume 99% of drawers a person visits will never be mirrored. Opening a link to one Intxt layer
should cost roughly the path to that layer, not the size of the forge. Evaluating an indexed predicate
in milliseconds **after** transferring and decrypting a gigabyte is a failure. And a visitor with three
photos locally cannot tell from opaque document IDs which twenty are the drawer's newest.

**Store a typed path to a set of subjects. Run it locally. Turn missing facts along that path into
bounded, revocable demand only while a caller asks for them.** The node chooses how to satisfy the
demand. Neither the author nor the presentation can order a replica into existence.

There are two different reasons to go through an intermediate document:

- **“The documents mentioned by this Body.”** The Body defines membership. Name it in the query.
  Removing a reference changes the answer even if the target didn't change. No substitute index of
  “all notes in the drawer” answers this question.
- **“All notes in A.”** A published tag index can help find the notes. Do **not** name that index in
  the query. Losing it changes what we can discover or prove cheaply, not which notes qualify.

The first works with ordinary authored data, without a general index service. The second needs a way
for the node to discover suitable evidence without opening every member. Use the same planner for both.

## 2. Stored vocabulary

One new independently stored kind here: `org.example.daytxt.query`. A document can hold many slots.
No datum per step, result, cursor, interest or plan. With [ADR 091](2026-12-21-content-driven-composition.md)
the demo has **two kinds, three instances**: one query and two presentations. A composition is an
optional third kind later. An Intxt Body already exists; a published accelerator is separate data (§5).

Proposed value at `org.example.daytxt.query/notes`:

```json
{
  "$type": "org.example.daytxt.query",
  "version": 1,
  "from": {"$type": "org.example.daytxt.here", "empty": true},
  "steps": [
    {"$type": "org.example.daytxt.listed", "empty": true},
    {"$type": "org.example.daytxt.filter",
     "test": {"$type": "org.example.daytxt.hasTag", "tag": "org.example.note"}},
    {"$type": "org.example.daytxt.datums", "tags": ["org.example.note"], "keys": []}
  ]
}
```

`version`, `from` and ordered `steps` are required. The last output **is** the result; no implicit
read of its values. `in:here has:org.example.note` with “Return: notes” and the equivalent source,
condition and output controls both construct this tree. As with [GitHub qualifiers](https://docs.github.com/en/issues/tracking-your-work-with-issues/using-issues/filtering-and-searching-issues-and-pull-requests),
show valid operands and grouping. Resolve names to typed identities with the author, never re-parse a
label on another device. Neither text nor a visual editor is required to execute a definition.

### Signatures

Below, member names abbreviate `$type` under `org.example.daytxt`. A no-argument member carries
`empty: true`. `R`, `D` and `K` are sets of drawer, document and datum references respectively.
`Pin` is a [DatumPin](../../src/big_cabinet_core/reference.rs) with a whole-datum `ref` and optional
nonempty `heads`, not a fragment or a URL with credentials. `self` means the containing document;
`here` means the drawer bound at opening. A pin on the definition does not pin its inputs.

| Member and operands | Type | Evidence needed | Thursday |
|---|---|---|---|
| `here()` | → R | One invocation binding | Yes |
| `drawers(refs: DrawerRef[])` | → R | Explicit nonempty list; verify each drawer/descriptor pair | Single source for a saved fixed scope |
| `bound()` | → R | The caller's explicitly selected set, not all known drawers | Later |
| `roots(pins: Pin[])` | → K | Nonempty list of named authorized datum addresses | Later |
| `listed()` | R → D | Direct listing relation, not child traversal or all grants | Yes, fused with note selection |
| `filter(test: Test)` | D → D | Facts for the predicate at each candidate | Note tag or exact note key |
| `datums(tags: Tag[], keys: Key[])` | D → K | Live keys matching any tag **or** exact key; at least one selector | Notes |
| `follow(edge: ID)` | K → K or K → R | One declared forward relation; its ID fixes the input tag and output kind | Later |
| `documents()` | K → D | Owning document of each address, retaining any pin; no value read | Later |

`Test` is an open union. Start with `hasTag(tag: DatumTag)` and `hasKey(key: DatumKey)`;
`hasKey("org.example.note/main")` tests exactly one slot. Future `and(terms: Test[])` and
`or(terms: Test[])` require nonempty arrays; `not(term: Test)` needs bounded input and negative
evidence (§6). Keep resource binding out of Boolean clauses. Don't persist the closed RPC
[Predicate and DatumSelection](../../src/big_cabinet_core/query.rs) as the extension language.
`IsDoc` and `InDrawer` are useful lowerings; `HasReferenceTo` selects **origins** by a target tag
and optional target doc. It does not enumerate targets from a particular source key or field.

A result key is the drawer ID, document ID or `(DocId, DatumKey)` respectively, additionally qualified
by requested heads for pinned inputs. Versions observed on live rows are data, not new identities.
Keep supporting paths internally. Repeating a reference doesn't duplicate a row. Reading the Body in
order, including repeated occurrences, is a different operation. `datums` selecting titles produces
**no row** for an untitled note; selecting notes and optionally displaying titles preserves those notes.
A bare listing can name a document whose data has never arrived; a datum poll cannot stand in for it.

### How this grows

Use open Lexicon objects recursively, open unions with `$type` and a lossless unknown member, and
open identifiers for relations. Publish member declarations with the enclosing types. Check declaration,
publication, bundle admission and unknown-member round trip before shipping a vocabulary. A node can
carry and copy expressions it cannot run. Unknown extra properties are annotations only; new semantics
require a new member ID or an incompatible version, never a field old readers silently ignore.

Every operator or edge needs a signature, operand validator, interpretation including pins and missing
facts, required read kinds on **both** sides, a bounded way to request evidence, invalidation inputs and
conditions for claiming coverage. The host must know the implementation, not just the schema. No downloaded
code, arbitrary JSON paths, scans for strings resembling IDs or implicit recursive descent. For example,
“recent” needs a named timestamp, clock, bounds, missing-time rule and expiry wakeup; “newest 20” also
needs a total order. Neither is a poll page size. Unsupported semantics stop execution before any data
request driven by the expression; an editor must preserve them or decline the edit.

### Admission depends on a usable plan

Think of a [MongoDB aggregation pipeline](https://www.mongodb.com/docs/manual/core/aggregation-pipeline-optimization/):
stages describe the logical answer, not a direction to load one collection per stage. Push a filter
before a projection only if it doesn't depend on the projected fields. Here, fuse `listed → filter →
datums` into one anchored Cabinet poll. **Never** implement it by listing IDs and opening each document.

The portable language is deliberately smaller than what an application can compute on data it holds.
Admit **combinations**, not just individual operators. For Thursday the whole accepted path is one
verified drawer (`here` or one fixed ref), `listed`, one positive note tag/key test, and a note tag/key
selection. `All`, unanchored scans and value predicates are outside that profile. Even on a mirror,
knowing which documents carry a datum doesn't index the contents of that datum. No JSONPath, regex
on bodies, sort on unindexed values or client-side download-and-filter fallback. An application may
filter its existing rows locally; it must not call that a covered drawer query.

For each new shape require a plan over a named projection or bounded point reads, the invalidation
source for every input, and cost evidence on a large sparse fixture. Measure entries examined, selected
rows expanded per move-in, hydrated values, peak retained rows and transfer separately. A tag frontier
can cross drawers and a single listing move can fan out. Neither `limit` nor a SQL index guarantees a
bounded bootstrap. If there is no supported plan, refuse it; if the evidence or budget runs out, report
partial/unavailable. Do not advertise predictable large-drawer latency on the strength of Thursday's
small local replay.

## 3. Who can ask, evaluate and receive?

**A query is data, not an actor.** Reuse [ADR 049](2026-11-17-one-permission-model-for-nodules-and-micros.md)
and [the micro's live handles](../../src/clay_node/egress.rs). No new query credentials, prompts per
predicate or powers obtained from the author. The shell's invocation policy only narrows those rights:

| Where invoked | Default source ceiling |
|---|---|
| Trusted shell browsing A, including an incoming definition | A only. Show “In this drawer” and its identity. A named B cannot opt itself in. |
| Personal board or explicitly configured use | The fixed sources the user chose for that use. An embedded incoming use retains its narrower context unless deliberately rebound. |
| Another micro | Its own live micro authority, narrowed by the context it supplies. It can choose a broader scope than the shell's single-drawer default, not exceed its grants. |

Do not turn an out-of-scope reference into a permission prompt or a peer request. Future trusted scope
controls can start a **new** evaluation. No implicit access to future drawers. Permission to read local
evidence is not permission to reveal interest to a peer.

**Where it runs.** The host interprets the definition, supplies the context and leases a projection.
The node's Cabinet service owns authoritative checks, indexed matching and incremental membership.
For Thursday the shared typed lowering targets existing `PollDatums`; no second query VM, new query
RPC or parallel store. Extend the node side toward shared incremental dependency tracking and interest
planning as bounded paths become available. The UI supplies demand, not a list of documents to sync.

1. **Invoker** supplies the principal, consumer, approved source bindings, use context, grant generation,
   mode (`local`, `preload`, `live`), desired window, acceptable freshness/coverage and resource limits.
   These are not fields the stored query may set. An incoming definition opened through A starts with A
   alone. Direct opening gives no `here`; ask, don't infer from storage or backlinks. A personal board
   can explicitly bind A and B. A CLI supplies its own scope under its own credentials.
2. **Cabinet** checks the definition read. Use [ReadDatums](../../src/big_cabinet/doc/read.rs) for its
   key at current or pinned heads, `optimistic: false`. Only `Accepted` can drive execution. `Absent`,
   `Pending`, `Rejected`, unknown heads and denial are distinct from a valid query returning zero rows.
   An accepted value is not an endorsement of the author as an operator.
3. **Shared query evaluator** decodes the version, type-checks the entire path including every branch,
   checks tags, keys, pins, operand shapes and structural limits, then resolves bindings. Invalid,
   unsupported and unbound are different outcomes. The host checks explicit sources against the approved
   set **before probing them**. One outside it refuses the request, even in a negative or unused branch.
   A received definition cannot enumerate a personal source set by asking for `bound()`.
4. **Host binder and node** restrict evaluation to the intersection of the invoking authority, the
   approved context and the actual consumer's live grants. Check operations, drawer, document and kinds
   used for predicates, traversal, sorting, counts and output. Bind each source independently. A grant
   through B must not enrich a row evaluated through A. Check dynamically discovered edges before taking
   target interest: omit inaccessible targets without reporting their number or testing their existence.
   A readable origin may itself contain an address; that grants no read of the referent. Refuse a plan
   if the provider cannot enforce these restrictions before observable computation.
5. **Cabinet** authorizes each actual poll, read and write under live handles. **Host** checks the binding
   is still current before publishing rows, errors, clicks or derived data. A host-only result can stay
   private to the operator. An executable renderer is another consumer: evaluate in its narrower scope
   or refuse delivery, never filter an operator's top ten afterwards. See [ADR 091](2026-12-21-content-driven-composition.md).

Why both checks? [Polling](../../src/big_cabinet/doc/observe.rs) authorizes top-level anchors. `Or` and
`Not` don't anchor. It computes matching documents before filtering returned kinds for a scoped caller;
`hasTag(private)` returning public note keys would itself be an observation. Reject that request at
binding. The node must also enforce predicate reach for any directly exposed general guest query API;
a shell check alone cannot secure a raw call. Do not expose the general language on that assumption.

### Worked lowering: local notes and a personal union

```text
A = verified DrawerRef bound as here
selector.predicate = And(InDrawer(DocId::new(A.drawer.node().0), transitive=false, at_least=Read),
                         HasTag(org.example.note))
selector.datums    = Of(tags={org.example.note}, keys={})
PollDatums(capability from binding, selector fields, after=0, hold_ms=0, limit=page budget)
```

Use the drawer's node key in this API, **not** its descriptor ID (compare [Lab](../../src/micro_lab/drawers.rs)).
[Today's SQL](../../src/big_cabinet/index/datum_set.rs) includes listed and lapsed entries, excludes
delisted ones and does not walk children. Preserve a lapsed listing's status; it isn't current curator
endorsement or proof of read authority. Gate reads separately. `listed()` here means this listing, not
Intxt's stricter currently listed, owned index rule.

For `bound → listed → filter(hasTag(note)) → datums(note)` over A and B, issue two independently
anchored selectors, **not** `Or(InDrawer(A), InDrawer(B))`. If X/main occurs in both, expose one row;
removing A's support leaves B's if still authorized. A shared query bound only to A cannot use B's copy
to prove A's membership. Track coverage per source; no global ordering of two independent cursors.

## 4. Worked paths: what actually needs fetching?

Proposed second profile, **not** today's `PollDatums`. In the Intxt index document itself, ask for the
documents mentioned by its Body:

```json
{
  "$type": "org.example.daytxt.query",
  "version": 1,
  "from": {"$type": "org.example.daytxt.roots",
           "pins": [{"ref": "dtxt:datum:self/org.example.intxt.body/main"}]},
  "steps": [
    {"$type": "org.example.daytxt.follow", "edge": "org.example.intxt.bodyOrder"},
    {"$type": "org.example.daytxt.documents", "empty": true}
  ]
}
```

`bodyOrder` consumes [Body.order](../../src/intxt_core/generic.rs), an array of `DatumReference`s.
Fetch the authorized origin if needed, not its targets. Resolve each `self` there, validate targets and
apply §3. If the order mentions X/a, X/b and Y/c, return X and Y as referenced documents, not claims
that either is local or that a particular target key still exists. Appending `datums(note)` would need
additional key evidence for X and Y, never a tag scan of their whole drawer.

[QueryDatumRefs](../../src/big_cabinet/doc/query.rs) with `Origin(doc, Some(key))` can supply indexed
edges for **both-end authorized** datum references; `Target` goes backwards. A drawer restriction on
that call currently requires scoped authority. A point result has paths and target heads, not a paged,
versioned proof of an origin's complete `order`. Use it only where field and revision semantics match;
otherwise read the bounded accepted origin at the required heads. Never replace a pinned read with a
current index lookup. Budget the whole origin document, not just the returned JSON field.

Two extensions in the same notation:

```text
roots([Body1, Body2]) → follow(bodyOrder) → documents()
  → datums(keys=[org.example.project.links/main]) → follow(org.example.project.drawers)

roots([I/layers]) → follow(org.example.intxt.reviewPages)
  → follow(org.example.intxt.pageItems) → documents()
```

- The first returns **drawers**, not their contents. The proposed `project.drawers` edge knows that
  `project.links/main` holds `drawers: DrawerRef[]`. Request those keys only on distinct referenced
  documents, preferably in a batch. This needs a typed reader, not a cast from a document ID. Adding
  `listed()` is another deliberate step, still within the original ceiling.
- The second illustrates an Intxt-specific intermediate directory, not a universal Layer datum.
  [Today's reader](../../src/intxt_core/client.rs) polls for a marker, selects one listed owned index,
  then reads the marker, title and Body. For a cold visit propose an endorsed pointer to I. A small
  `layers` record maps stable layer IDs to first-page pins. `reviewPages` selects only the `review`
  entry. A page contains `items: Pin[]` and optional `next: Pin`; `pageItems` advances only on demand.
  If the first page names 20 subjects and the user opens one, request I, that page and the selected
  subject, **zero** sibling pages and **zero** other subject documents for the reference list. Count
  introduction and authorization traffic too. A single huge Body cannot give this bound.

## 5. From a local question to node interests

The evaluator produces **needs**, not network calls. A need names `(bound source, relation or key,
input IDs/range, required heads or freshness, desired window)`. The host holds a lease on the requested
window; the node plans, shares and releases its underlying interests. Discovery, transfer limits and
storage stay on the node. No peer receives the expression by default.

1. Run against authorized local facts. Return supported rows immediately where the adapter permits;
   record missing facts per step. Push filters and windows back as far as semantics allow. A request for
   twenty matching items is not “take twenty arbitrary IDs, then filter”. In `local` stop here. Never
   use an operation with implicit sync interest as a supposedly pure cache probe.
2. In `live` or `preload`, first satisfy known point needs directly: a root, directory page or explicit
   open. For set discovery consult the local index registry, then at most the drawer's bounded reader-only
   introduction. No registry scan across drawer documents. A missing introduction is a supported outcome.
3. A proposed offer in that introduction is a **hint**, not an RPC target. For example (symbolic IDs):

   ```text
   offer: drawer=A, relation=listed+photo, facts=[doc,key,version,capturedAt,previewRef],
          order=[capturedAt desc,doc asc,key asc], range=first..end, frontier=R,
          root=Pin(P), pageBound=64 KiB, audience=readers, publisher=C
   P@R:   rows=[...], lower/upper sort keys, next=Pin(P2) or end
   ```

   Require separately addressable bounded pages, including history. Check the authorized publisher and
   audience against local policy, not claims in the offer. Check scope, relation, required columns,
   order, range, freshness, page continuity and revision. Reject mismatched pages. A permitted hint can
   supply candidates to verify against independent facts; it cannot prove an omission. Only a locally
   trusted source for **that relation** can attest a complete range at R. Curating a home alone does
   not confer that trust. Index data itself discloses facts; never put private hints on relay-readable
   descriptors or fetch a page containing facts outside the permitted audience.
4. Prefer sufficient local evidence, then eligible bounded pages covering the requested window, then
   partial evidence. Within a class use the lowest bounded transfer cost, breaking ties by stable offer
   identity. Do not send search terms to peers or fall back to enumeration. If no plan fits, return
   the local subset and unmet need. A peer query service would require its own disclosure policy.
5. Reserve **aggregate** byte, page, document, edge, depth, concurrent-interest and time budgets before
   dispatch. Deduplicate within the same authority and requested version. Prioritize explicit open,
   visible membership, visible enrichment, then speculation. Enforce limits on actual transfer, history,
   decode and local work, not just advertised sizes. If an operation cannot be bounded, decline it for
   automatic acquisition. Stop on exhaustion, repeated continuation or no progress. Re-evaluate affected
   steps on arrival and issue the next batch only if still needed. Scrolling can request another window.

For the newest 20 photos, a local tag index yields candidate references but no global rank. An eligible
ordered page with 20 qualifying rows and proven prefix at R suffices for **that window at R**, not a
total or a claim about now. If additional filters remove five, continue from the same snapshot under
budget. Request thumbnails only for visible rows; no originals until opened. If order evidence is missing,
show an explicitly unranked sample or report unsupported, never call it “newest”.

### Where a need becomes a transfer

Use the [existing Hive interest API](../../src/big_hive/facade/interest.rs) **inside the node**. For
an authorized document/page need resolve the acting individual for this drawer and `Subject::Document`.
`BigHive::availability(by, subject)` observes without subscribing. When acquisition is approved,
`interest(by, subject)` opens an object route, not a datum read. It requests the document tree; choosing
one key or pin doesn't bound the tree or its history. The peer sees the acting identity. Never substitute
a different drawer's device or collapse two individuals' interests.

```text
live review window       acquire I → accepted directory@H1 → acquire page P
P@H2 accepted            publish authorized references; no interests in the 20 targets
explicitly open X        acquire X separately; recheck access and read only the selected key
I now points to P′       invalidate P's contribution; release P; acquire P′ if still needed
close review             release I and P′; keep X only if its independent open is still authorized
```

Recheck availability on `Interest::changed`, bounded by cancellation and deadline; don't block a view on
`ready()` for a missing subject. On local arrival, wait for the relevant projection or gated read at the
requested heads. Availability alone proves neither acceptance nor coverage. A one-shot releases after
consumption; live dependencies retain their leases while observed. Hive's existing lease is **not** a
byte-limit API. A node-side transfer budget or independently enforced object bounds are prerequisites
for automatic remote acquisition.

**Node prerequisite.** [The current follower](../../src/big_cabinet/keyline_drawers/follow.rs) takes
interests in listed documents independently of Clay. An indexed part can also fetch a document
independently of an object route: measure and constrain **both** paths. A named-document poll can hold
interest too.
A drawer poll catches up the listing; a page limit bounds frontier entries, not all work or bytes.
Propose a per-node distinction between visiting (bounded discovery plus leased subjects), keeping selected
data, and mirroring (deliberate full following). Gate automatic listing-driven member interests by that
policy, including admission, restart and lag recovery. Preserve required control traffic and existing
explicit retention obligations. Even removing member interests isn't enough if the descriptor, listing
or admission proof itself scales with the entire drawer. Nodules must provide a bounded way in, or report
that a cheap visit is unavailable. See [ADR 019's deferred policies](2026-10-27-cabinet-drawers-and-selective-mirroring.md);
a temporary query does not create a subset drawer.

## 6. Changes, completeness and retention

Proposed evaluator output, separate from Cabinet's wire pages:

```text
Batch(generation, upserts[key → {observedVersion?, availability}], removals,
      coverage[source, relation, range → unknown | partial | complete(frontier)],
      progress = replay | live | idle, freshness, unmetNeeds, outcome)
```

- Apply `Present` as an upsert with document heads and datum version, `Removed` to that key, `Leave`
  idempotently to that document's held rows for this source. Apply the page before advancing to `through`,
  even when it yields no rows. `caught_up` ends **local replay**, not missing remote coverage.
  [DatumFeeds](../../src/clay_cabinet/datums.rs) waits for bootstrap, then publishes deltas. Don't fake
  bootstrap for speed; an earlier preview needs a separate provisional read and replacement boundary.
- Track dependencies by input and version. If Body changes `[X,Y] → [Y,Z]`, withdraw X's support and
  release its child demand, keep Y, schedule Z if needed. A second path to X keeps it alive. Invalidate
  affected ranges on index revision, listing change or eviction. Don't mix pages across snapshots. On a
  gap/reset discard the affected coverage and cursor, then bootstrap within budget. Follow a live root
  by observing its version; without a reliable change source label the answer a snapshot, not live.
- A known match may lack bytes. Unknown is not false: `not(hasTag(photo))` needs complete relevant facts
  for that candidate; `and` needs all true, `or` one true, otherwise propagate unknown unless decisively
  false. Coverage of a path needs coverage of every required input. Only a covered empty answer merits
  “No matches”. A stale snapshot, offline, no plan, exhausted budget, unsupported, denied and failure are
  distinct. Withhold exact exports while incomplete. Optimism concerns **coverage**, not unaccepted data.
- Share only for equivalent authority, bindings, plan and grant generation. Today's feed key is authority
  ID plus selector; isolate registries or change the key if that ID can outlive a grant. On rebind or
  observed loss of authority, invalidate the generation **before** further delivery, clear affected rows,
  previews and derived counts, cancel work and reject late pages. Do not rely on receiving `Leave` for
  revocation. Recheck authorization even on a cache hit.

**Preload is a short lease.** Hover, focus or anticipated touch navigation may warm authorized local
facts only. Whether speculation may contact a peer is open with contextual application security. If
allowed later, bound it separately (e.g. one introduction or first page, no originals or code).
Cancel on departure or deadline, promote compatible work on open. Apply a shared speculation budget across
links. On last release cancel queued work, drop live interests (allowing node grace) and stop extending
the window. Cached bytes do not keep syncing.

**Retention is not liveness.** Keep locally anchored data until explicitly unanchored; protect unsent
edits, sole durable copies and required node state. A navigation pin is not “keep offline”. Account
refetchable documents, pages, histories, derived indexes and blobs against a node-wide byte cap. Reserve
space before fetch; evict least recently used unleased, unanchored data first, respecting shared references.
Withdraw dependent availability and coverage with eviction. Never issue a distributed delete or delist.
If nothing is safe to reclaim, stop fetching and surface pressure. Do not treat dropping a lease as GC.

[WebNode](../../src/big_node_web/node.rs) has OPFS-backed SQLite and blobs or an explicitly ephemeral
memory node. Use the node worker as the single accounting owner across tabs. Limit temporary storage to
the smaller of the user's cap and available origin space after a safety reserve; handle quota errors even
if estimates looked good. Browser eviction is possible: anchoring protects against **our** GC, not origin
loss. An ephemeral node cannot promise durability. Until the repository can safely reclaim replicated
state and recover accounting on restart, don't enable speculative document replication as a “cache”.

## 7. Alternatives and precedents

| System | What causes transfer | What to borrow or reject |
|---|---|---|
| [TanStack DB](https://tanstack.com/blog/tanstack-db-0.5-query-driven-sync) | On-demand collections pass filters, order and limit to the adapter. A join can load active tasks, then just their distinct project IDs. | Closest to §4. Derive the next request from actual intermediate rows. Avoid progressive mode's eventual full load for visits. |
| [Zero](https://zero.rocicorp.dev/docs/reading-data) | Named query and arguments go to zero-cache; the server supplies authorized ZQL. Local results update as the union of active results syncs. Raw local ZQL need not sync. | Separate local evaluation, preload and confirmation. A cached Zero query can keep syncing for its TTL; retained bytes here do not. No single confirming server. |
| [Electric Shapes](https://electric-sql.com/docs/guides/shapes) | A shape defines a filtered stream. `changes_only` plus ordered subset snapshots skips the full initial load; dependency edits can move unchanged rows. | Bind the allowed envelope separately from the requested window. Require snapshot/change continuity; even all future changes may be too broad. |
| [RxDB](https://rxdb.info/replication.html) | The replication handler pulls batches after a checkpoint and observes writes. A local filter alone doesn't narrow that stream. | Useful for catch-up, not a solution to discovering the right subset. |

Mirroring simplifies coverage but makes the first visit unaffordable. Mandatory peer execution leaks
queries and fails offline. The proposed middle ground costs dependency tracking and sometimes cannot
answer a perfectly valid question cheaply. That is preferable to silently changing the question.

## 8. Thursday proof and deferred work

Use one real stored note query with the same evaluator in a nonvisual check and trusted shell. Exercise
these fixtures through the single-drawer profile (`main` and `draft` are slots of `org.example.note`):

| Facts | Query in §2, here=A | Change only filter to `hasKey(org.example.note/main)` | Also select only the exact main key |
|---|---|---|---|
| X listed in A and B, main and draft | X/main, X/draft | X/main, X/draft | X/main |
| Y listed in A, draft only | Y/draft | No rows for Y | No rows for Y |
| Z listed only in B, main | No rows for Z | No rows for Z | No rows for Z |
| Delist X from A, still readable via B | Retract both X rows | Retract both X rows | Retract X/main |

Verify edit, remove, empty local replay, unavailable value, unsupported member, missing `here`, forbidden
source and a late poll after scope loss. Assert no predicate-driven value reads. Do not require paths,
published indexes, peer evaluation, preloading, GC or a parser.

**Separate cold-peer gate:** hold the layer and first page fixed while increasing unrelated membership
and history. Measure total wire and decrypted bytes, descriptor/listing work, documents and interests
(including background followers), first useful page and retained bytes after close. Repeat with no index,
a stale page, a loop, revoke mid-fetch, quota pressure and restart. Fail if a sibling is acquired, work
scales with unrelated content or a temporary visit creates a mirror. A local demo cannot pass this gate.

**Review outcome.** Selective visiting is the target for new encounters; don't silently convert existing
mirrors. Use distinct sets for traversal. The shell confines incoming uses to the opened drawer. Personal
bindings name a fixed set; broader contexts need deliberate configuration, never an implicit grant from a
link. Curator endorsement can aid discovery, not certify coverage. Thursday proves local semantics only.

**Separate owners.** Nodules owns anchoring, migration, reclamation and the node controls needed for a
bounded visit. Confirm the reader-only discovery and coverage trust protocols there. Network speculation
and any future expansion UI remain open with contextual application security. No automatic remote
preload, new query identity or query permission dialog in this cut.
