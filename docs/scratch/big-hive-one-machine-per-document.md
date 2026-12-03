# big_hive: one Document machine per document

Status: decided (operator, 2026-12-02/03), design for review by the operator and nodules before code.
Supersedes the "per view" recommendation of `big-hive-multi-identity.md` §3 ("One Document machine
per (identity, document)") and amends ADR 066 §3. Cabinet-side settlement: nodules' drawer ledger
(`b54078bc9`, writes take a mandatory drawer).

## 1. Decision

A hive runs **one Document machine per document**, not one per (individual, document). The individual
is a parameter of what reaches outside the node: a **write** names it (signature, automerge actor, the
access check), **interest** names it (which identity asks a peer), and **serving** stays per individual.
A **read** names no individual: it is authorized when any local individual stands over the document.

The principle behind it (operator): **our local individuals are perfectly connected**, for content and
for CGKA. They share one tree, and an individual that is not revoked can read every later epoch
any of its siblings can. Remotes see a perfectly connected peer; that is a fingerprinting vector the
operator accepts for the simplicity, to be blurred by timing in the remote protocol later.

## 2. Why the per-view design is superseded

The multi-identity design (§3) rejected a per-document machine for four reasons. Under perfect
connection each one changes:

1. **"Reads would leak across individuals" (isolation law 3).** Isolation between *local*
   individuals is not a requirement (nodules, for ADR 067/073: per-drawer identities exist for
   unlinkability toward remotes, and one node holds every individual's keys in one keyring).
   Access between local individuals is a standing check, fail-closed, not a cryptographic wall.
   Pre-admission history is not a leak either: a CGKA add already hands the new member "the root
   secrets the inviter could reach at the point it was added" (`beekem/src/operation.rs:134`).
2. **"B could not write" (`NoKeyForPredecessor`).** Content keys become usable by any authorized local
   sibling (section 4), so B seals a change on heads only A had read before. To a remote this is B
   having synced with a perfectly connected peer.
3. **"Two actors in one machine" (law 12).** The actor is chosen per write, and law 12 (safe actor:
   derived actor after an undecided commit, nonce counter, restart) is restated per
   (document, individual) inside the one machine.
4. **"One locked individual stalls the document."** Decryption falls through to any authorized
   sibling holding the key.

What the per-view design cost, and what forced the change: k materialized copies of a document
held by k local individuals, k decrypts of every change, and **lag between views**. A write through
S reached D's view only after D's machine applied the shared tree (`e2e/multi_individual.rs` waits
on exactly that), which broke nodules' drawer tests (the descriptor read as the device right after
the steward rewrote it). Under perfect connection that lag is a defect, not a property.

## 3. Semantics

| Operation | Individual | Rule |
|---|---|---|
| Read (`read`, `read_at`, `try_read`, `export`, subscribe) | none | authorized iff some registered local individual stands at `Read` or above over the document; refused `Unreadable` otherwise (fail-closed); one result for every caller |
| Write (`edit`, `ingest`, plan entries, foundings) | named, per write | signs, attributes (actor) and passes the access check as that individual; sealed under the document's CGKA with node-scoped keys |
| Interest (opening routes to peers) | named | the identity that asks peers is visible; the cabinet opens per anchor as the most senior local individual |
| Serving (`ServingNode`) | per individual, unchanged | sessions and served parts scoped by that individual's own Keyline standing |
| Keyhive acts (memberships, foundings) | named, as today | the signer of a membership batch is `by` |

**Revocation fails closed.** The access feed is written in the transaction that commits a
revocation. A write by an individual without standing is refused. A read is refused once *no* local
individual stands over the document. A revoked individual keeps nothing: it can neither write nor
make a read pass, even while its siblings keep reading the same copy.

**What stays per individual, toward remotes:** the signature and actor of every write, the identity
of every session, every interest, every served part. Nothing a remote observes names a sibling.

## 4. Keyhive layer: CGKA perfectly connected

Already shared on disk (one per hive, keyed by document): the CGKA operation log (`kh_cgka_op`,
`kh_cgka_op_pred`), document epochs (`kh_doc_epoch`), content heads (`kh_content_heads`), and the
Keyline graph.

Per individual today, and what changes:

| Store | Today | Under perfect connection |
|---|---|---|
| key pairs, prekey ops (`kh_key_pair`, `kh_prekey_op`) | per individual | **stay** per individual: they are the individual's identity and CGKA leaf |
| content keys (`kh_content_key`, keyed (individual, doc, content ref)) | per individual | **node-scoped for use**: a key any authorized sibling holds decrypts and seals predecessors for every authorized sibling. Storage may stay per individual (each sealed under its own KEK); lookup searches the authorized siblings |
| learned keys (`kh_learned_key`), pending events | per individual | as content keys for learned keys; pending events stay per individual (they are an instance's unapplied input) |
| keyhive instance (in memory) | one per individual, each replaying the shared CGKA log | open: keep one instance per individual with a shared derived-key lookup, or one node instance holding N individuals' leaves (section 7) |

The checkpoint rule (`implied_cgka_adds`) is unchanged in meaning: a local individual with standing
and no CGKA leaf still gets its add issued by the next checkpoint write, so its own leaf exists for
when it acts toward remotes.

## 5. big_hive changes

- **Directory.** A `DocId` names a document, not a view. `hive_document` rows become one per document.
  The per-individual "which of my individuals hold it" becomes a Keyline query at use time, which
  ADR 066 §3 already said ("No document-to-identity tag").
- **Document machine.** One per document. `readable` becomes "some local individual reads", fed by
  the access feed for every registered individual. The machine's single actor becomes an actor per
  writing individual, chosen per write (`ActorBase(individual, doc)`, unchanged), and law 12 is
  restated per (document, individual). Parking ("no key for this content") becomes "no authorized
  sibling holds it".
- **Cipher.** `decrypt` asks the node-scoped key lookup. `encrypt` and seal-predecessors run for the
  writing individual, with predecessor keys from any authorized sibling.
- **Facade.** `get_doc(&doc)` returns a document handle with no individual. Reads take none.
  `edit`, `ingest` and `DocEdit` take `by`. `Interest` is opened `as_` an individual.
  `individuals_with_access` stays, and is what the cabinet uses to pick its senior individual.
- **Plans.** A plan entry names its writer, so one plan may carry writes by several local
  individuals in one transaction (several realms written atomically). The asserts "a plan's
  foundings run as one individual" and "entries of a plan whose run encrypts them are views of the
  individual that runs it" become "each entry names its writer". The keyhive part of a plan (the
  membership batch) keeps one signer `by` (section 7(b)).
- **Checkpoint and cover.** These run once per document, as some authorized individual with a leaf
  (the most senior), not once per view.
- **Notifications, heads part, frontier.** One per document instead of one per view. Every
  subscriber of a document sees one heads stream.
- **Quint model and conformance.** The document model's state is per document, with actor state per
  (document, individual). The keyhive boundary model is untouched if instances stay per individual.

## 6. Cabinet side (ADR 073, settled by nodules, `b54078bc9`)

- Every write in the docs and drawer services (writing datums, creating, putting, supplying,
  attesting) takes a **mandatory drawer**. It signs, attributes and seals as that drawer's realm
  device, or its steward for admin acts, and is refused unless the handle reaches that drawer at
  write level and the document is in it (or is being created into it). The hive call receives the
  resulting individual explicitly.
- Reads, polls and indexes take no realm. The datum-set index stays realm-free.
- Interest opens per anchor as the most senior local individual.
- Multi-realm handles stay valid (a cartridge granted several drawers writes each through the one
  handle, naming the drawer per write).
- Recorded as open there: minting one capability per realm and making realms a wider concept with
  more layers of metadata privacy.

## 7. Open questions

a. **Keyhive instance shape.** Keep one instance per individual with a node-scoped derived-key
   lookup (smallest change; each boundary-machine law stays per instance), or one node instance
   holding every local individual's leaf (one replay of the CGKA log instead of N, but every
   boundary-machine law and its Quint model changes). Recommendation: the first, until a census
   shows the N replays matter.
b. **Two-steward admin acts: resolved (nodules, 2026-12-03), none needed.** Including a parent in a child is a membership
   written entirely in the CHILD (ADR 073 §6): the child's Drawer node (or its Links role) delegates to the parent's
   Drawer node, and the parent side admits nothing. The signer is the child's realm: its device for a direct inclusion,
   its steward when the child routes inclusions through Links. Cutting it has the same signer. A single-signer membership
   batch is enough, with no fork change.
c. **Migration.** Existing `hive_document` rows are per view. Since nothing below the cabinet has
   landed on main, the schema changes in place (no migration debt, per the operator's rule for
   unlanded work).
d. **Timing hygiene** for the remote protocol (hiding perfect connection): later, not in this change.

## 8. Implementation stages

1. Node-scoped derived-key lookup in the keyhive driver, pinned by a test: a sibling decrypts and
   seals on a content key only another sibling holds.
2. Directory and Document machine per document, with law 12 per (document, individual), and the
   Quint document model updated with it.
3. Facade: read handles without an individual, writes and interest with `by`, plans with an
   entry-level writer. The cabinet lane adapts its calls (mandatory drawer → individual).
4. Remove the cross-view machinery: per-view fan-out, view eviction on another individual's move,
   and the `e2e/multi_individual.rs` waits, which become immediate reads.
5. Census: heap and decrypt work per document with k local individuals, against the per-view numbers.
