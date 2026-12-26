---
status: accepted
date: 2026-12-03
alias: ADR 076
related: [big-automata-one-stamped-log, the-frontier-part-store]
---

# Part-store namespaces

**Status:** Accepted (operator, 2026-12-03; nodules agreed the wire contract).

**Evidence:** [C96 in the port ledger](../scratch/big-hive-remaining-work.md), [namespace design and decisions](../scratch/part-store-namespaces.md), and the [store isolation laws](../../src/big_automata/part_store/laws/namespaces.rs). The automata implementation described here is at `f7933b85f`; the downstream blob integration is distinguished below.

**Related:** [ADR 061](2026-11-28-big-automata-one-stamped-log.md) (one revision per commit), [ADR 063](2026-11-28-the-frontier-part-store.md) (local heads and their scopes).

## Context

Blob inventories and hive documents both use part-store replay, but their membership rules differ. The hive worker reconciles a group part to the documents the hive holds; blob inventory members are digests. Its group policy does not recognize inventory parts. Meanwhile Automerge heads and the access feed are for local consumers, not peers. A grant convention alone does not separate their objects, garbage collection or watches from served data.

## Considered options

- **Separate databases and ALPNs.** This isolates blob objects, but needs a second service and prevents a single transaction from updating both stores. The transport would select a data family rather than just carry the request.
- **Key prefixes or a transport header.** Prefixes distinguish names by convention, not which rows a worker may sweep or a remote may read. A header could route a network call, but would hide part of the request's meaning and would not work for an in-process caller without headers.
- **Namespace in the request and the storage key (chosen).** One service can serve distinct policies. This changes all six request bodies and requires namespace-qualified indexes, but preserves atomic writes across families. Separate revision counters would give denser cursors at the cost of losing one commit revision; an indexed reader does not scan the gaps.

## Decision

1. **A namespace partitions data; it is not a tenant or a grant.** Its owner declares a validated [NSID](../../src/big_automata_rpc_core/namespace.rs). Only the name travels on the wire. [SQLite](../../src/big_automata_sqlite/sqlite/migrations/001_init.sql) assigns it a database-local integer that leads part and object keys and their indexes. A component reads and writes through a handle on one namespace. An object can belong to several parts *within* that namespace. The same key in two namespaces denotes two independent objects, including their payloads, memberships and routes.
2. **Share the transaction, isolate the effects.** A transaction can write through several namespace handles; all stamped rows commit at one database revision. Reads, grants, peer cursors, generation reminting, partless-object GC and stats are scoped to the namespace. A write in A neither advances B's log watch nor wakes B's parked polls. The [SQLite suite](../../src/big_automata_sqlite/suite/namespaces.rs) exercises these rules with identical keys on both sides.
3. **One part-store service on the HTTP ALPN.** The required `namespace` is in the body of the three [replay methods](../../src/big_automata_rpc_core/replay.rs) (`updateSession`, `pageSession`, `closeSession`) and the three [sync methods](../../src/big_automata_rpc_core/sync_rpc.rs) (`partSummaries`, `changedBuckets`, `leafBuckets`). The transport still binds the caller and serving individual; it does not select the namespace. A replay session belongs to one remote individual and one namespace. A wrong-namespace update or page returns `UnknownSession`; a wrong-namespace close does nothing. The session cap counts across namespaces for that individual ([server law 16 test](../../src/big_automata/replay/server/tests.rs)). No discovery method advertises holdings.
4. **Local-only is a refusal by the store, not a denying policy.** For an unknown or local-only namespace every remote data request gets the ordinary unknown-part refusal (`None` or `Refused`), even if grant rows exist. No policy runs. A served namespace instead supplies its own policy, which judges parts and object routes for the requesting principal in the read snapshot. `with_policy_for` changes one served namespace in one view, not the registered policy. The [hive's serving view](../../src/big_hive/facade/net.rs) overrides only `org.townframe.hive.docs` with the serving individual's `GroupPartPolicy`; other served namespaces keep their own policy at every endpoint.
5. **SQLite registration can follow hive open.** `BigHive::add_namespace` delegates to the [store registry](../../src/big_automata_sqlite/store.rs) and returns the namespace handle. Existing hosts and views resolve names on each request: the [service test](../../src/big_hive_iroh/e2e/part_store.rs) goes from refusal to replay without a restart. On an open store, adding the same name with the same holding kind returns its existing namespace and **keeps the first policy**; it is not a policy update. Switching between served and local-only this way panics. A fresh open can choose a different holding kind for the persisted name.

## Consequences

The [hive](../../src/big_hive/declared.rs) keeps Automerge heads, frontier scopes and the all-heads part together in local-only `org.townframe.hive.heads`; the access feed is in local-only `org.townframe.hive.access`. The [tree-arrival marker](../../src/big_hive/sedimentree/write.rs) lives in local-only `org.townframe.hive.arrivals`: the group worker reads and watches this namespace, where a bare tree ID names a constant marker rather than the changing tree heads. The **object lane** is different: its member is the document object itself. Although the lane is not granted as a part, a peer with standing can replay the object's row even when no declared part contains it ([object-route test](../../src/big_hive/declared/tests.rs)).

The marker cutover is an incompatible pre-main hive format. Migration history is checked before a hive opens: an old file is rejected rather than leaving a `Ready` worker with a cursor from the old log and no markers in the new one. There is no in-place data conversion or automatic deletion. Use a fresh store for this stack; preserve any older database that contains needed data. The driver-only hydrate fix does not change storage.

At nodules `688a5fd56`, [blob boot](https://github.com/dman-os/townframe/blob/688a5fd568b5f3199ce207f74c3c3740a31a8c68/src/big_node_core/blob_boot.rs) still mounts a separate host over `blob-parts.sqlite` on `townframe/blob-parts/1`. [BlobPolicy](https://github.com/dman-os/townframe/blob/688a5fd568b5f3199ce207f74c3c3740a31a8c68/src/big_blobs/parts.rs) is built from an already-open hive: it maps an inventory part to its document and checks the peer's standing. Late registration lets nodules attach `org.townframe.blobs` under that policy without teaching the hive what an inventory is. Moving the blob tables and replacing the extra host, database and ALPN remain downstream work. The [blob test fixture](https://github.com/dman-os/townframe/blob/688a5fd568b5f3199ce207f74c3c3740a31a8c68/src/big_blobs/test_hive.rs) uses ephemeral SQLite, not `MemoryPartStore`; it does not require late registration in the in-memory backend.
