---
status: accepted
date: 2026-11-28
alias: ADR 065
related: [big-hive-architecture-from-runtime2, big-automata-one-stamped-log, the-frontier-part-store, author-filtering-at-materialization]
---

# big_hive owns keyhive's storage semantics, and a write is durable before it is visible

**Status:** Accepted (operator, 2026-11-28), recording decisions of 2026-11-17 to 2026-11-28.

**Evidence:** [`docs/scratch/adr-evidence/065.md`](../scratch/adr-evidence/065.md).

**Related:** [ADR 064](2026-11-28-big-hive-architecture-from-runtime2.md) (the machines that run these write paths),
[ADR 061](2026-11-28-big-automata-one-stamped-log.md), [ADR 063](2026-11-28-the-frontier-part-store.md),
[ADR 070](2026-11-28-author-filtering-at-materialization.md) (what a materializer does with authors).

## Context

When big_hive started, upstream keyhive was alpha and **not transactional**. Only its authority graph (Keyline) had
moved behind a storage trait. Everything else, CGKA trees, prekeys, content keys and pending events, was an in-memory
object model persisted by event sourcing: keyhive mutates memory, announces the change through listeners, and the
application saves the events plus a whole-state archive. Upstream's `subduction_keyhive` applies changes in memory
*before* saving, deliberately, and ships only a `MemoryKeyline`. They never promise "durable before visible", nor one
transaction across documents, so they do not hit the problems we do.

We need (operator, 2026-11-17): a SQL-backed Keyline that scales to large relays, one transaction across sedimentree,
Keyline, CGKA and the part store ("a keyhive grant inside a transaction joins the same SQL transaction"), serving
separate from local use, no files (the target runs in wasmCloud over WASI interfaces and in the browser), and
single-threaded operation. runtime2 violated durability in several ways: it mutated the live document before persisting,
persisted each CGKA event in its own transaction, let the `CgkaOp` event fire before the op was durable, and never
fragmented a local write's history in the same transaction as the write.

## Decision

### 1. We own keyhive's storage semantics, in our fork

- We do **not** wait for upstream. Their stance is memory first, and their storage branches were stale (April 2025);
  waiting blocks big_hive with no end date. The patch lives *inside* `keyhive_core` (keyhive's in-memory state is private;
  everyone else uses `Keyhive`'s public API), kept minimal and upstream-quality, opened as drafts in our fork and
  proposed upstream as keyhive's storage contract beside Keyline's.
- **This, over** a wrapper outside keyhive: a wrapper cannot make an in-memory mutation transactional.
- **Why big_hive survives whatever upstream does:** it programs against the storage-correct version of the API (a store
  trait, lazy per-document loading, prepare/apply for encryption), and every keyhive call goes through one boundary
  module (ADR 064 §5), so if upstream lands a different shape only that module changes. The part that needs a Keyline
  *contract* change (full prepare/apply for membership) is not built by us; it stays a conversation with upstream.

### 2. The fork patch sets, and what each guarantees

| Patch (keyhive fork) | What it guarantees, and why it exists |
|---|---|
| `KeyhiveStore` seam, documents load lazily | A keyhive opens from a store (identity, waiting events); a document's CGKA group is built on first use; prekey operations and content keys are read on demand. Memory is a cache of committed rows. |
| `hydrate(doc)` / `evict(doc)` explicit | `hydrate` is fallible and run by the caller, so a read failure returns an error instead of panicking mid-operation. A `Result` method on an unloaded document returns `NotLoaded`. A membership change hydrates the documents whose readers it can change, so the implied CGKA operations are issued at once rather than at each document's next write. |
| `prepare` a write without changing state, `apply` after persisting | The encryption of a write is planned on a copy and returns a plan (secret, origin, rotation, derived root secrets); applying it is refused as stale if the graph grew meanwhile. This is what makes persist-then-apply possible. |
| Prepare a write after the earlier preparations of its **batch** | A burst of changes to one document is one preparation chain: a later change may name an earlier one as predecessor although no key of it is stored yet. A dropped batch changes nothing. |
| Serve from the store without hydrating | Serving a peer (events for an agent, digests, reachable prekey and CGKA ops) reads a document not loaded from the store's rows, so a serving node or frontend loads no keyhive state. |
| One store-wide operation counter | `total_op_count` is bumped by every append in the same write, so reading it scans nothing. |
| Hydrating an evicted document reads the leaf secrets the store holds | A write that landed but whose preparation was refused or dropped never recorded its rotation's leaf secret in memory, so a reload could not derive the key and the write became permanently unreadable even to its author. |
| `receive_prekey_op` hydrates first | Ingest of a prekey operation needs the individual's state. |
| `Keyhive::open_sibling` over one Keyline store (added 2026-11-28, `45b15477`) | Several keyhive instances, one per individual, open over the one store of certificates; each has its own secrets. This is what lets a hive act as N individuals without N copies of the graph (ADR 066 decision 3). |

The subduction fork carries its own set (ADR 066 and ADR 068): keying connections by (remote, local principal), the sending
peer on ingest, ownership of saving by our transaction (a save failure is an error), a round that reports completion, and, added
2026-11-28 (`409235b2`, `keyline/refusal-kinds`), `SyncStats::refusal`, which says whether a not-served pull was our own policy's denial, a remote `NotFound` or a remote `Unauthorized`. Without it the three are one answer, and big_hive cannot retry the first two and reconcile on the third (ADR 060 decision 8).
Several were first lost on a pin bump and rediscovered missing.

### 3. Persist-then-apply

- A local write builds its change in a transaction on the live document, takes the bytes, rolls back, **persists** (encrypt,
  CGKA, store, frontier), and only then applies the change to the live document. A reader never sees a change that is not
  durable; if the persist fails the document is re-hydrated and nothing leaked.
- Reads are held while a local change is not yet durable. Remote changes may be applied during an in-flight local write:
  automerge merges in any order.
- **This, over** keeping runtime2's mutate-then-persist (the samod design, where the automerge document is the write object):
  its handles could show a change that never became durable, and a plain persistence failure left it in memory without breaking
  the handle ("a big flaw"). Also **no per-write clone**: the first big_hive draft cloned the document per write to get change
  bytes; committing on the live document and taking the bytes avoids it.
- Everything is one SQL transaction per write path: both write paths (a plan over N documents; a membership or ingest change)
  commit once, or roll back and discard in-memory state.
- Revised 2026-11-28: a local write needs **Edit standing** at the time it is submitted. `submit` asks for the current effective power (Edit or more) of every document of a plan before either route prepares anything, and refuses with `PlanError::Denied`. Old `big_repo` refused the same way (`has_doc_write_access`); a write by an author who never held Edit is masked by every reader anyway (ADR 070), so the refusal is at the source (`57666586`).

### 4. The keyhive lock exists because keyhive's in-memory copy changes *during* a call

- Membership and ingest operations mutate keyhive's memory before our transaction commits. The lock stops other operations
  seeing that uncommitted state and lets a failed commit throw it away cleanly. SQLite itself needs no lock: a write
  transaction already serializes writers. Order: take the lock, **then** begin the transaction (the reverse can deadlock).
  Encryption takes the lock shared; membership and ingest take it exclusive. Revised 2026-11-28: with several individuals there is still **one** exclusive lock, over every individual's machine (a locked operation of any starts only with no keyhive call of any out), because they share one database writer and one Keyline store (`3d0cb637`).

### 5. Optimistic epoch validation replaces holding the lock until apply

- Each document has a **key epoch**, a monotone CGKA version bumped by trigger whenever a CGKA operation for it is appended.
  Encryption holds the shared lock only for the keyhive call, and its answer carries the epoch the content was encrypted under.
  A plan records it per document (`if_epoch`). The commit transaction checks the epoch of **only the plan's own documents**; a
  moved epoch rolls the plan back as `Stale { doc }` and the machines re-encrypt and retry, bounded.
- **This, over** holding the exclusive lock until apply (membership changes would wait for in-flight writes, which are awaiting
  commits) and over a shared lock until the write settles: a change to any other document never rolls a plan back, and
  membership changes no longer wait for in-flight writes.
- The per-document epoch is also what a read-only process would use to validate its cached keyhive state per document.

### 6. A landed commit must always be decryptable: a durability invariant, not a lock

- Everything needed to decrypt a landed commit is durable in **the same transaction as the commit**: the CGKA operation of the
  rotation and its leaf secret. Two holes produced permanently unreadable writes ("no key" even for the author): a membership
  change between commit and apply (the apply is refused as concurrent and the reload cannot derive the root secret), and a commit that landed but was
  reported failed (the preparation is dropped).
- **This, over** a lock held across the commit: it would make membership changes wait on commits, which conflicts with "no lock
  while a commit is awaited" (decision 5). The fix is the fork's "hydrate reads the stored leaf secrets", plus evicting the
  document when a rotating preparation is dropped so it reloads from stored rows.
- A rotation's CGKA operation must also reach *peers* as surely as the commit does, or no one else can read the write.

### 7. Keyline is evaluated in SQL, in upstream's shape, eagerly in the writer

- Keyline stores only certificates (signed delegations and revocations). "Who has what power" is derived. **Stratum 1** (standing
  ignoring revocations) is monotone, so it is a table (`keyline_reach`) extended in the insert transaction and never deleted from.
  **Stratum 2** (honouring revocations) runs in SQL per *disputed* subject only, one statement per fixpoint round; for everything
  else the answer comes from stratum 1. A point query costs O(route), not O(closure).
- Stratum 2 is recomputed **eagerly, in the writer**, in the insert transaction that affects a disputed subject, so reads never
  write: a read-only process must not need a write transaction to answer a question ("one writer, read-only others").
- A certificate whose target has not arrived is stored like any other and counts for nothing until it does, so insertion order
  never matters. Upstream's SQL sketch is untested upstream, so where it and the reference evaluator disagree the **reference wins**,
  with a differential test against `MemoryKeyline` as the gate. (The first implementation loaded the closure into Rust and ran the
  in-memory evaluator: correct but the slow shape upstream's cost table calls avoidable; it was rejected.)

### 8. One database per hive; reads across processes, one writer

- All replicated state is in one SQLite database per hive (a node may hold N), in one transaction across sedimentree, Keyline,
  CGKA and part store (the durable outbox of big_automata is not among them: the hive has none, ADR 060 decision 8, revised 2026-11-28). A hive acts as several individuals over this one database, each with its own scope of the secret tables and one shared copy of the public Keyline tables (ADR 066). No files: keys come from `secret_utils_rs`, which owns the `0600` question, not big_hive. The stores sit
  behind traits so a Postgres store can replace SQLite later; it is not built now.
- Several processes may read the same store; only one serves. Every cache is checked against a revision row (the tree store, Keyline,
  the per-document epoch), so a second reader stays correct whenever it is turned on. A read-only open is deliverable but deferred.
  `BEGIN IMMEDIATE` is used because SQLite does not honour the busy timeout when a read transaction upgrades to a write.

### 9. Pre-grant history needs no checkpoint per grant

- A newly granted member reads history from before the grant immediately: the invitation wraps the current epoch's root secret,
  and every key update carries `predecessor_secrets` wrapping earlier epochs, which keyhive tries first when deriving a key. The old
  checkpoint written on every grant dates from before that chain existed and is **not** carried over.
- What remains is the **concurrent-epoch-with-invite** gap: an epoch created concurrently with an invite is unreadable by the invitee
  until a member holding both writes again. It is closed by a write-path checkpoint, checked before encrypting and put in the same
  plan; there is no public `ensure_causal_coverage` and no checkpoint machine. Not yet built.
- **Revised 2026-11-28: built** (`dab760f8`, `214c289c`). It is *not* checked before encrypting and put in the plan, as written above; it is a commit of its own. The Cipher answers whether a checkpoint is due (the tree's heads with the epoch each was made under, judged by `uncovered_heads` over keyhive's operation graph), and the Document's driver asks after a read applied what it found and after a local write's commit, and writes it as a commit under the current epoch whose parents are the covered heads, once per change of the tree's heads. Its id is a hash of the group's operation heads and what it covers, so every member that writes one writes the same commit; it is no change of the document, and materialization counts it delivered and never hands it to Automerge. A head's epoch is read from its ciphertext, not from a stored column, because a commit that arrived by sync has none (`214c289c`). **Why a commit of its own, not part of the plan:** the decision needs the operation graph and the stored epochs, which only the drivers hold, and it moves neither the heads nor the frontier, so no state of the Document machine depends on it. Cost: the *deciding* sits in the cipher and the driver, not in a machine; the alternative (a cover request in the machine) is in the known-problems ledger, P4, and was not taken.

### 10. A burst is one transaction; a local write is fragmented; a created document is stored fragmented

- A burst of changes to one document (a peer's batch during sync, an author's burst) is **one plan with chained keys**, not N
  transactions: that is why the fork's batch seam exists. A local write builds a fragment at a boundary change from the live
  document and stores it in the same transaction; `create_doc` of an existing document imports its history already split into
  fragments. The old code built fragments per write; the first big_hive draft never did, and a document written locally would have
  stayed loose commits forever.

### 11. Sedimentree storage is the minimized tree, with guards (subduction discussion 284)

- The rows of a tree are exactly its minimal form under the depth metric: no loose commit that a stored fragment covers, no fragment a
  deeper one dominates, one payload per head. Every mutation minimizes and deletes in its own transaction, so no reader sees a tree that
  is not minimal. A commit already covered when it arrives is never stored.
- **This, over** memory-only minimization (the library's behaviour, and the old store's: it kept every row and minimized a cached copy):
  heads that never converge and covered commits re-sent on every sync until something prunes them, which was the issue the discussion
  raised. Upstream called eager pruning "the current plan for later this year"; big_hive's storage already does it, ahead of upstream.
- The thread's other issues are answered: decryptability after minimization hides a commit is covered by predecessor secrets and by
  encrypting each fragment under its head change's key (a fragment opens whenever its head would, and is **verified at build**); the
  race between tree sync and keyhive sync is the hub parking a document on a missing key and waking it on an epoch move (ADR 063).
- **Four guards:**
  1. **Only a writer's fragment may cover or prune.** **All bytes from everyone are accepted and stored**; nothing is rejected on this account. What is judged, once, at store time, is only whether a stored fragment *covers*. Subduction admits a put from a
     requestor with Relay standing and ignores the author, and author filtering is read-time masking that *deletes nothing*, so a relay could sign a fragment with its own key and erase history it cannot read. A fragment therefore covers (deletes the
     commits it spans) only if its author held Edit or more over the tree's keyhive document in Keyline *at the moment it was stored*, asked inside the saving transaction. The verdict is **persisted** (`covers`) because every save minimizes again over all
     rows. A writer revoked later does not undo past pruning, which was valid when it happened. A non-writer's fragment is stored in full and covers nothing.
     - **If the writer's grant arrives later, that fragment stays non-covering, and storage is not re-minimized.** The verdict is not re-asked today. The consequence is **a correctness no-op, but storage that is not minimal**: the commits the fragment
       spans stay as loose rows, are listed in the tree and are re-sent to peers, and the fragment itself is kept beside them.
     - **The fix, built since (2026-11-28, `6fc311fe`; see the first review note):** re-evaluate covering when Keyline changes (a grant or revocation reaching this node), the way the author filter of ADR 070 re-checks held-back changes on a local Keyline change, and re-minimize the trees whose fragments'
       verdicts changed. The verdict is monotone in the right direction ("ever held Edit" only grows), so a later grant can only turn "does not cover" into "covers".
  2. Fragments are encrypted under their head change's key and checked at build.
  3. The frontier row carries the keyhive epoch (ADR 063 §4).
  4. Nothing of ours depends on checkpoint ids, which upstream may drop.
- **What the node is handed (added 2026-11-28).** The tree handed to subduction, for a summary, a diff or the heads of a payload, lists only the fragments that **cover**; the rows keep the others for the rejudge (`1e980471`). Subduction takes a fragment in a peer's summary to cover the range under its head and skips every commit it has under that range, so a non-covering fragment in the summary made a reader that held the fragment but not the commits never be sent them. What the reader holds is a lookup of stored rows: a loose commit, a fragment head, or the head or checkpoint of a covering fragment that absorbed it; a parent or a boundary is a reference and not a hold (`2965dc62`, `cc16edf8`).
- **Accepted for now:** the oversend upstream's #326 introduced (some commits inside fragments the remote already holds are re-sent;
  fixing it needs a wire-format change). It costs bandwidth, not correctness.
- Two payloads for one head keep the lowest digest, so the result can depend on arrival order; pinned by a test and raised upstream
  as a note, not fixed locally. A stronger local rule would make our fingerprints differ from a peer's.
- Pruning a commit we could decrypt is accepted: it follows upstream's "only the latest heads".

### 12. A revoked reader loses reads of content it already held

- big_hive's Document refuses reads of a document the node can no longer read (a Document law), unlike the old test suite, where the
  revoked reader kept the plaintext it had already decrypted. This matches upstream's "only care about the latest heads". Keeping held
  content readable would be a Document design change; the parity tests pin today's behaviour.

### 13. Content is decrypted causally, and a key learned through a descendant is kept (added 2026-11-28)

- A batch is decrypted as one call: every item opens under the CGKA key, then keyhive's `try_causal_decrypt_from_keys` walks from the ancestors the opened items list that are still closed, over the batch, in any order (`f991efa9`). Content written in an epoch the reader could not derive (concurrently with its grant) opens through a later write whose envelope names its key. Old `big_repo` decrypted this way (`try_causal_decrypt_content`) and the first big_hive opened each item alone, leaving such content `NoKey` with every keyhive event delivered.
- **Learned keys are stored.** A key that opened content through a descendant is kept in a table of its own, `kh_learned_key` (`21198fae`), and a closed item is opened from it first, so the ancestor opens on its own when its ciphertext arrives later, after a reload included (`70093d0f` first kept them in the instance's memory only). **This, over** reusing the store's cached content keys: those also hold the key of content *we* wrote, which must stay unopenable until its rotation is applied (Cipher law 9, the durability law of decision 6). Nothing we wrote is ever in the learned table.
- Cost: one key-table read per closed item; the table grows with content opened through descendants.

## Consequences

- The fork is a permanent maintenance cost: about eight patch sets on a 7,650-line `keyhive.rs` that upstream is actively changing.
  Their rebase churn is the main price, contained by the "minimal and upstream-quality" rule and by the single boundary module.
- Every write path is atomic and every landed write is readable after any crash or interleaving; a failed persist leaves no residue.
- A fragment from a non-writer covers nothing, so a relay's fragment never deletes a writer's commits. Until covering is re-evaluated on Keyline change, a writer whose grant arrived late has a non-covering fragment for good: bytes are kept, storage is not minimal and the spanned commits are re-sent.
- Postgres, multi-process readers and a read-only open are possible without redesign but not built.

## Deferred

- The epoch on the frontier row (the concurrent-epoch checkpoint of decision 9 is built).
- Lazy loading's eviction policy (memory grows with the documents a process touches); a per-document version check for a read-only
  process's hydrated CGKA.
- Upstreaming the storage contract, the prepare/apply split and the batch seam.
- Whether the ~428-byte floor per stored change (keyhive pads encrypted content) is acceptable: asked of the operator, unanswered.
- The Keyline contract change for full membership prepare/apply (with upstream).

## Review notes

These are critique, not decisions.

- **The covering verdict is made once, so a late grant leaves storage non-minimal.** This is not about rejecting bytes: every byte from everyone is stored. It is only that a fragment whose author's Edit grant arrives *after* the fragment (the usual keyhive race, the same
  one the big_sync retry loop exists for) is stored non-covering and is never re-asked, so on a node that heard of the grant late its spanned commits stay as loose rows forever. Correctness is unaffected; storage is not minimal and the extra commits are re-sent. The fix is the one
  above: re-evaluate covering on a Keyline change, as the author filter does, which is safe because the verdict is monotone.
  **Resolved:** the Hub driver rejudges a document's non-covering fragments when the keyhive reports its epoch or standing moved (`Mutation::Rejudge`, see the sedimentree module docs, law 1). The check uses the standing *now*, not `positive_power`, so it is monotone only in that a promotion is never undone; a grant revoked before the rejudge promotes nothing.
- **The durability invariant's second half (CGKA op reaches peers) has no stated mechanism.** Decision 6 says it must; the
  evidence shows the lane meant to verify it, not that it was verified.
- **The `covers` default is 1 for old rows.** Rows from before migration 004 were stored under no such rule and keep covering, which
  is the exposure the guard closes for new rows only. There are no installs, so it is harmless today.
- **Eager stratum 2 moves cost to inserts.** The claim that this is mostly revocations (rare) is untested for a large relay where
  revocations cascade ("rebuild everything" on admin removal); an insert transaction could grow without bound.
- **Revocation dropping held content (decision 12) is a product decision recorded as a Document law.** It was accepted by the operator
  in one sentence while discussing something else; the security argument (a revoked member can copy what they read) is not
  addressed.
