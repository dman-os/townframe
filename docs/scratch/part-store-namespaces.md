# Part-store namespaces

Owner: the automata lane (lead).
Scope: namespaces in the big_automata part store, its SQLite backend, its XRPC wire and the replay driver; the move of
blobs and the hive's local-only parts onto them.
Updated: 2026-12-03

Status: accepted (operator, 2026-12-03, decisions in §4); nodules agreed §2.4. Nothing is implemented. Facts are at the stack tip `188173079` and
nodules' `node-142-opfs-blob-store`.

## 1. The problem

A part store is one namespace today, and the boundary leaks in three places:

- **Blobs need a second store and a second ALPN.** nodules' blob part store (`big_blobs/parts.rs`) opens its own
  database (`blob-parts.sqlite`) and is served on `townframe/blob-parts/1` (`big_node/blob_boot.rs:43`). The store had
  to be separate: the table names are fixed by the migrations, the hive's policy answers `UnknownPart` for any part it
  did not declare, and the hive's group-part worker would delete blob objects as non-members. The ALPN is acting as
  the namespace, at the wrong layer: the part store is XRPC over HTTP, and HTTP already routes methods.
- **The hive's local-only parts are key prefixes.** Heads (`frontier/` + doc, `heads.rs:11`), frontier scopes
  (`frontier-scope/` + group, `executor.rs:187`), `frontier-all`, and the access feed (`access_feed.rs:139`) share the one
  hive store with the served parts. Nothing keeps a remote from reading them except that no one is granted them
  (executor law 6). An object key collision between a prefix family and a document id is prevented by convention only.
- **Store-wide operations cross families.** `remint_generations`, `partless_objects` (GC), stats and the long-poll hub
  are store-wide, so a blob GC pass and a hive GC pass see each other's objects.

The old stack had this feature as `scope_key` (`big_sync/sqlite/migrations/001_init.sql`, `big_sync/rpc.rs:97`). It was
dropped from big_hive with the reasoning "one hive per database; several tenants are individuals"
(`big-hive-facade-design.md` D7). That reasoning was about hive tenancy, and it still holds: a namespace is not a
tenant. It never addressed blobs or local-only parts, which is what this brings back.

## 2. Decision (proposed)

**A namespace is a hard partition of the part store.** Every part, object, membership, bucket, pending row, grant and
peer cursor belongs to exactly one namespace. An object may straddle parts **within** a namespace (that is what makes
parts related: membership, buckets and the walk are per part, but an object's payload and its routes are shared by its
parts). An object never straddles namespaces: the same key in two namespaces is two objects.

It is called a namespace, not a scope: it partitions storage, wire and policy, and it carries no access meaning of its
own. Access stays the namespace's policy's business.

### 2.1 Identity

- On the wire and in code: a stable NSID-shaped string (the lexicon naming rule: reverse domain, then name),
  `Namespace(Arc<str>)`, e.g. `org.townframe.hive.docs`, `org.townframe.hive.heads`, `org.townframe.blobs`. Owners
  declare them as constants; there is no registry service.
- In SQLite: a small local integer `namespace_id` (every row carries it, never the string) from `big_automata_namespaces(namespace_id, name UNIQUE, served)`. The
  integer never goes on the wire (the old stack's lesson, `big_sync/rpc.rs:92`).
- `served` is fixed when the namespace is opened: a local-only namespace (heads, frontier scopes, the access feed) is
  refused to every remote by the store itself, before any policy runs.

### 2.2 Storage: one database, namespace as the leading key

Every `big_automata_*` table gains `namespace_id` as the first column of its primary key and of each index that starts
with `part_key` or `obj_key` (`members`, `objs`, `parts`, `pending`, `access`, `buckets`, `peer_cursors`). The okv
tables already have their own `namespace_id` and are untouched. Nothing below the cabinet is on main, so the schema
changes in place (the operator's rule for unlanded work).

- **One rev per database, shared by all namespaces.** A transaction that writes two namespaces commits at one rev,
  which keeps "one commit, one rev" true (a hive plan that writes a document and its heads row). Readers never page
  through another namespace's rows: every read goes through `by_part_rev` / `by_obj_rev`, which are now
  `(namespace_id, part_key, rev, ...)`, so a cursor only advances over its own rows. A gap in the rev sequence is
  already normal (several parts share it).
- **Generations, GC, stats and wake-ups are per namespace.** `remint_generations(ns)`, `partless_objects(ns, ..)`,
  `PartStoreStats` by namespace, and `LogInterest` carries the namespace so a blob write never wakes a hive long poll.

### 2.3 Rust surface

`SqlitePartStore` opens with the namespaces it holds, each with its policy:

```rust
let store = SqlitePartStore::open(db, clock, rng)
    .namespace(HIVE_DOCS, Served, GroupPartPolicy::default())
    .namespace(HIVE_HEADS, LocalOnly, NoRemote)
    .namespace(BLOBS, Served, BlobPolicy { .. })
    .await;
let docs: NamespacedStore<'_, _> = store.ns(&HIVE_DOCS);   // the PartStoreWrite/Read/Serve traits, one namespace
```

- The traits (`PartStoreWrite`, `PartStoreRead`, `PartStoreServe`) keep their methods and gain no namespace argument:
  a `NamespacedStore` is the handle that carries it, so a component (the hive, the blob store, the group-part worker)
  is handed its namespace and cannot touch another. That is what makes the group-part worker's "delete non-members"
  safe again.
- Transactions stay shared: one `Tx` can be passed to several `NamespacedStore` handles, so atomic cross-namespace
  writes stay possible.
- The policy is per namespace, held as `Arc<dyn AccessPolicy<Tx>>` in the registry (one policy per store today,
  `store.rs:51`).

### 2.4 The wire: one service, one ALPN

All six part-store methods (`replay.updateSession`, `pageSession`, `closeSession`, `rpc.partSummaries`,
`changedBuckets`, `leafBuckets`) gain a required `namespace` field in the request body.

- **Body, not header.** `x-hive-as`/`x-hive-to` are the transport's binding of a request to a session pair
  (`big_hive_iroh/route.rs`); the namespace is about the data asked for, and belongs with the part keys it qualifies. It
  also keeps the method self-describing in logs and in the in-process transport, which has no headers.
- **Replay: one session per (peer, namespace).** `updateSession` opens a session in a namespace and every route added
  to it is in that namespace; `pageSession` and `closeSession` name it too and the server checks it matches. This is the
  driver-per-backend model the replay already has (`big_automata/driver.rs:5-9`, a blob `DriverConfig` at
  `blob_boot.rs:145`), so the Lanes machine is untouched. Law 14's cap per principal counts sessions across namespaces.
  "Peer" here and in law 14 is the remote **individual** (the principal `x-hive-as` names), not the node or its
  endpoint: nodes are becoming one serving node per realm device, so one endpoint carries several principals, each
  with its own sessions. Because sessions are per namespace, a Live round preempted in one namespace (a blob locate)
  never disturbs another's (the hive's docs).
- **Refusals.** An unknown or local-only namespace is refused exactly like an unknown part (`None`/`Refused`): a
  refusal never confirms what a node holds.
- **Advertising.** No new method. A peer learns what another serves by asking; namespace names are protocol constants
  that both sides know. (If capability discovery is wanted later, it is one read-only method.)
- `ReplayService`/`boot` serve one store with many namespaces, so `IrohHive::add` mounts one router per individual
  as today, and node-142's `serve_part_store`, `PartStoreHost`, `part_store_rpc` and `BLOB_PARTS_ALPN` go away.

### 2.5 Authorization

Unchanged in shape, per namespace in placement: the namespace's policy answers `verdict(tx, part, principal)` and
`object_verdict` inside the read snapshot, as today. `GroupPartPolicy` stays the hive docs' policy, `BlobPolicy` the
blobs' (and since blobs move into the hive's database, its `inventory_for_part` lookup stops joining across
databases). A local-only namespace has no policy call at all: the store refuses first.

## 3. Migration

1. big_automata_sqlite: the namespace table and columns, `NamespacedStore`, per-namespace policy, generations, GC and
   wake-ups. The memory store (`big_automata/part_store/memory*`) gets the same partition. Contract tests run per
   namespace and add the isolation laws: a write in A is invisible to every read of B; GC of A never drops B's objects;
   a local-only namespace refuses every remote.
2. big_automata_rpc(_core): the `namespace` field and the session check.
3. big_hive: the store opens `hive.docs` (served) and moves heads, frontier scopes, `frontier-all` and the access feed
   into local-only namespaces, dropping their key prefixes (the keys become the bare doc id / group id).
4. nodules: blobs open the `blobs` namespace in the hive's store; `blob-parts.sqlite`, `BLOB_PARTS_ALPN` and the second
   host go. big_blobs' own tables (byte ownership, byte dependencies, admission pairs) move into the same database, so
   a pin write and its part write commit in one transaction at one rev. It also leaves the browser worker one SQLite
   connection instead of two (C87). Their blob work keeps its ALPN until steps 1-2 land.

The old stack (`big_sync`, `big_repo`) keeps its `scope_key` and is not touched.

## 4. Decisions (operator, 2026-12-03)

a. **Shared rev.** Density per namespace buys nothing: reads go through per-part indexes, so a sparse sequence costs
   no reader anything. Cross-namespace transactions have no known use case beyond the hive writing a document and its
   heads row together (which becomes one once heads is a namespace); a shared rev keeps that one commit either way.
b. **The hive's local-only families become namespaces in this change** (heads, frontier scopes, `frontier-all`, the
   access feed), dropping their key prefixes.
c. **Names are NSIDs**, as lexicon names are. Related, filed as ledger C97: the part-store payloads themselves (object
   payloads, and the replay and sync bodies, C44) should be lexicon-shaped so they evolve the way XRPC methods do.
