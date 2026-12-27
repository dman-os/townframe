---
status: accepted
date: 2026-12-02
alias: ADR 074
amends: [open-versus-serve-and-identity-above-nodes]
related: [default-privacy-identity-per-drawer]
---

# One Document machine per document

**Status:** Accepted (operator, 2026-12-02/03).

**Evidence:** [Settled design and cabinet agreement](../scratch/big-hive-one-machine-per-document.md),
[implementation plan and answers](../scratch/big-hive-omd-implementation-plan.md), and
[multi-individual facade tests](../../src/big_hive/e2e/multi_individual.rs). The hive change landed in `e647d8e65`;
implementation references below are to the contract at `f7933b85f`.

**Amends:** [ADR 066 §3](2026-11-28-open-versus-serve-and-identity-above-nodes.md): the document handle no longer selects an
individual. Opening a hive is still separate from serving it.

**Related:** [ADR 067](2026-11-28-default-privacy-identity-per-drawer.md): drawer identities separate what remote peers see.

## Context

A hive already stored one ciphertext tree per document and one Keyline graph. It used to materialize the same tree
into a separate live Automerge document for each local individual that opened it. When a drawer steward rewrote a
descriptor, a read through the device could return the old descriptor *after the write had succeeded*. Both held
standing; the device's machine simply had not applied the change yet. The cabinet needed read-after-write, not a
second grant or a network round. The [original per-view design](../scratch/big-hive-multi-identity.md) explains why
the copies had been kept apart.

## Considered options

- **Keep one view per individual.** This gave each view a fixed actor, signer and source of keys. It also repeated
  decryption and materialization. Reading as the steward or waiting for the device to reach particular heads would
  make cabinet callers coordinate two views of one local commit. Per-drawer privacy concerns what remotes can link,
  not whether the same node can read its own committed change.
- **Share one Document; keep keyhive instances per individual (chosen).** Local reads agree without coordinating
  views. In exchange, every write must name its writer, and the hive must check standing before it lets one local
  individual use a content key held by another. A CGKA add can already convey history reachable by its inviter;
  joining later was not a guarantee of isolation from that history.
- **Use one keyhive instance with a switchable individual.** This would put all leaves behind one instance, but
  keyhive binds its signer, leaf secrets and pending events to the individual at open. Sharing the use of derived
  content keys does not require changing that identity model.

## Decision

1. **One document, at most one live Document machine per hive.** The [directory row](../../src/big_hive/sqlite/migrations/003_hive_document.sql)
   names the keyhive document, not a `(document, individual)` pair. All handles read the same committed materialization
   and subscribe to the same heads. After a successful local edit, the next local read sees it without waiting for
   sibling catch-up. This is not a promise about a read on another hive.
2. **Reads name no individual; writes do.** The [catalog](../../src/big_hive/hub/catalog.rs) asks committed Keyline
   whether **any registered local individual** has effective `Read` or higher. It recomputes that answer on access
   changes and registration: a grant can precede registration. Revoking one reader does not close the document to the
   others; losing the last reader makes it `Unreadable`, even if the tree is on disk. `edit(by, …)` and `ingest(by, …)`
   require that writer's own effective `Edit` or higher. They never borrow a sibling's authority. The writer signs the
   commit; locally authored Automerge changes use an actor per `(document, writer)`. After a commit of uncertain
   outcome, only that writer needs a new actor, so it cannot reuse an `(actor, sequence)` for a different change
   ([Hub law 12](../../src/big_hive/hub.rs), [actor tests](../../src/big_hive/document/tests/laws.rs)).
3. **Local individuals are perfectly connected for content and CGKA, not interchangeable signers.** The graph, CGKA
   operations and document epoch are shared. Each individual retains its keyhive instance, signing identity, leaf
   secrets and pending events. [Sibling key lookup](../../src/big_hive/keyhive_driver/hive/shared_keys.rs) is internal:
   a reader with current standing may use a sibling's learned key to decrypt, or its cached predecessor key to seal a
   write. Keys remain sealed under individual key-encryption keys; an unavailable sibling keyring is skipped. A revoked
   requester cannot borrow keys ([tests](../../src/big_hive/keyhive_driver/tests/sibling_keys.rs)). A checkpoint is
   made for the document, not for each view. Its [author](../../src/big_hive/keyhive_driver/hive/author.rs) is the
   registered reader with a CGKA leaf and the highest standing, ties going to the lowest individual ID.
4. **Interest and serving still name individuals.** An [interest lease](../../src/big_hive/facade/interest.rs) names
   who asks peers. Two individuals interested in the same document keep independent routes; dropping one lease does
   not cancel the other. A serving session uses its own individual's standing and the peer's, not the union of local
   standing. Sharing a local materialization does not authorize advertising a sibling's documents.
5. **Atomic writes preserve attribution.** An [ordinary plan](../../src/big_hive/e2e/test2/multi_write.rs) can write
   different documents as different individuals. A denied entry commits none of them. A membership batch has one
   signer. At `f7933b85f`, its locked run seals entries after the membership change, in the runner's instance; the
   [builder](../../src/big_hive/facade/plan.rs) rejects another writer's entry rather than sealing it as the runner.
   The [batch test](../../src/big_hive/e2e/test2/plan_memberships.rs) checks both orders of adding the entry and batch.

## Consequences

For nodules, the [cabinet agreement](../scratch/big-hive-one-machine-per-document.md#6-cabinet-side-adr-073-settled-by-nodules-b54078bc9)
(`b54078bc9`) makes the drawer mandatory on writes, not on reads, polls or indexes. A write needs a handle with write
access to that drawer and a document in it (or being created into it). The drawer selects the realm device, or the
steward for an admin act; the cabinet passes that individual to the hive. A nodule with one handle over several drawers
still names the drawer on each write. The datum-set index stays realm-free. The cabinet opens interest per anchor as
its most senior local individual. Adding or cutting a parent inclusion is a membership act on the **child**; it does
not require two stewards to sign one batch.

The hive no longer maintains parallel materializations, but still has to invalidate stale state in sibling keyhive
instances. Remotes can infer from timing that individuals are perfectly connected. The operator accepted that
fingerprinting risk; this decision establishes local visibility, not an end-to-end latency or memory result.

## Deferred

- The implementation plan's answer to Q3 describes entries by other writers beside a membership batch. The landed
  builder and test reject that combination. Whether to extend the locked run to meet Q3 or retain the restriction
  needs confirmation; ordinary multi-writer plans and child-only drawer inclusions do not depend on it.
- Timing protection on the wire and whether the cabinet should mint a capability per realm or add further metadata
  privacy remain open in the [settled design, §§6–7](../scratch/big-hive-one-machine-per-document.md).

## Review notes

2026-12-04 — The change moved reader selection into the [keyhive driver](../../src/big_hive/keyhive_driver.rs),
*before* a decrypt is handed to an individual's boundary machine. At `f7933b85f` the loop checked for a reader before
flushing commands. It could find the lock held, release it synchronously in the flush, then sleep with a decrypt still
queued. Release was not a wake event; an unrelated input or timer could mask the missed turn. The
[boundary conformance tests](../../src/big_hive/keyhive_boundary/spec/README.md) start at machine inputs, after this
routing decision. The [locked-path tests](../../src/big_hive/keyhive_driver/tests/locked.rs) at that revision checked
commit, rollback and failure, not a decrypt already queued at release with no further input. Progress in that case is
an obligation of the driver, not a reason for cabinet readers to poll.
