---
status: accepted
date: 2026-11-28
alias: ADR 070
related: [big-hive-storage-and-the-write-model, the-frontier-part-store, open-versus-serve-and-identity-above-nodes]
---

# Author filtering: apply a change only if its author ever held Edit, and a revoked author's only if it precedes the revocation's retain watermark

**Status:** **Decided, and the watermark is enforced** (operator, 2026-11-28). The rule for readers and relays (decisions 2 and 3) is decided. Keyline's `retain` watermark is
adopted for revoked writers (decision 4), the operator accepts its trade-off, and it is enforced when materializing (decision 5, `big_hive::backend`); the holes that remain are listed there
and in `big-hive-known-problems.md` P2. Checked against `7dcce3ed` on 2026-11-28: decisions 2, 4 and 5 match the code (`src/big_hive/backend.rs`: the combination by intersection, the fail-closed rules, `Backend::retracted`; a held-back commit stalls its descendants). **One part is open, not decided: decision 6** (the operator calls fail-closed on unnamed documents the worst case; a revision is proposed and is going to the keyhive authors).

**Evidence:** [`docs/scratch/adr-evidence/070.md`](../scratch/adr-evidence/070.md).

**Related:** [ADR 065](2026-11-28-big-hive-storage-and-the-write-model.md) (§11: a writer's fragment is the only one that covers; §12: a revoked reader loses held content),
[ADR 063](2026-11-28-the-frontier-part-store.md) (the local frontier that keeps consumers live across the churn this rule causes),
[ADR 066](2026-11-28-open-versus-serve-and-identity-above-nodes.md). The living list of the unsolved parts is `docs/scratch/big-hive-known-problems.md` (P1, P2).

## Context

Who may *write* a document is a Keyline fact (Edit power or more). But a write is not rejected at the door:

- Subduction authorizes a **put** by the *requestor's* standing (Relay or more), and deliberately ignores the **author**. Checking the author against the *current* membership "makes acceptance
  depend on arrival order. A replica that hears of a revocation first would reject a commit that another replica already accepted, and sedimentree only grows, so they would never converge.
  Checking the connected peer instead only ever *delays* a commit: any other authorized holder can push it later." Whether an author's write counts "(including revocation retention watermarks)
  is the materializer's decision, made at read time from the commits and certificates. Both only grow, so every replica renders the same result from the same sets." (`subduction_keyhive`'s policy.)
- So a **reader's commit lands** in a node's tree and is materialized, a **relay can put** commits (it can sign with its own key and has no write power), and a **revoked writer's later
  commits** are accepted. Nothing checks an author's write power on ingest or at materialization. The only author check is ADR 065 §11, which stops a non-writer's *fragment* from deleting history.
- The old `big_repo` only gated *our own* writes; remote commits had no author check either. The TypeScript `automerge-repo-keyhive` checks the **author's current Edit** in `authorizePut`
  (and throws), ignoring the requestor.
- Upstream Automerge [write frontiers](https://github.com/automerge/automerge/pull/1581) and [partial frontiers](https://github.com/automerge/automerge/pull/1595) hide changes without removing them from the change graph. Our pinned 0.12.0 lacks this API. [Attestation](https://github.com/automerge/automerge/pull/1742) addresses a separate question: how to verify the writers of changes inside a fragment.

The **race** is what makes this hard: whatever rule is used at one point, an event can arrive in the other order (a write before the grant that authorizes it, a write concurrent with the revocation
that voids it, a revocation after the write was already accepted elsewhere).

## Decision

### 1. Automerge stays in unsigned mode; trust lives on the sedimentree commit

- The automerge author footer is a *claim*. Trust lives on the **sedimentree commit's signature**, made by the node that committed it, checked at read time against the footer author and Keyline.
  Automerge's *required* mode (signatures mandatory, fixed at creation, no mixing) is **not adopted**: it disables `fork_at` and `bundle`, makes `set_actor` fallible, breaks the unsigned live-edit
  stream over ephemeral messages, is unreleased, and removes `set_author`.
- The ingest path accepts change bytes plus an **optional signature chunk**, so attestation can be adopted later without an API change. Upstream ask: require signatures only on **published, served**
  history, not on local copies.

### 2. The rule: filter when materializing, never when receiving

- **Bytes are always stored and relayed.** What a replica *applies* is decided at materialization from what it can verify about each change's author with the Keyline state it holds. A change is
  applied only if its author **ever held Edit** over the document (Keyline's monotone positive power: it only grows). A change that fails waits, **and so do its descendants** (automerge already queues
  changes whose dependencies are missing).
- It is **re-checked on a local Keyline change** (a grant or revocation reaching this replica), with **no sync round**. A grant that arrives late only delays; a held-back commit applies when it does.
- This is **eventual consistency**: where the replica cannot verify a change it "stops traversing that part of the graph", so nothing inadmissible is read and nothing is corrupted. The cost is that
  admission can lag and that a revocation can retract writes later; that is part of the domain. The local frontier (ADR 063) keeps downstream consumers live across this churn, because they follow what this
  replica has materialized.
- Cost: one cached lookup per (author, document); the replica does not need to check anything on receipt. Read and Relay authors never held Edit, so their commits are stored and relayed but never applied,
  on every replica, deterministically.

### 3. What was rejected, and why

- **Rejecting on receipt.** Sync rounds are driven by notifications; a rejected commit is **never re-offered** unless something else changes, so a commit that arrives before its grant is lost to that replica.
  Receive-time checks also race (the receiver may not yet know the grant).
- **Holding a commit until its author's grant arrives, as stored state.** Unbounded state that any peer with Relay standing can fill; it was the expensive part of the first proposal. Materialization-time
  waiting needs no extra held table: the bytes are already stored.
- **The author's *current* Edit (the TypeScript rule).** Replicas diverge: a node that saw the write before the revocation keeps it, one that sees it after rejects it forever, and later changes that
  depend on it can then never apply there.
- **Epoch markers** (stop decrypting past an epoch we have not seen). Keyhive checks CGKA operations against their cited certificate sets. That authorizes a key operation, not a content edit: Read to Edit need not change the reader set, and a key update carries no new citations. An unavailable key parks decryption. It does not decide whether the writer had Edit.

### 4. Backdating and revoked writers: Keyline's `retain` watermark, adopted in principle

- A revocation carries, signed by the same act that revokes the edge, a `retain` map from each document the revoker holds and the revocation can affect to the content heads the revoker had seen. A commit by
  the revoked key is valid only if it is an **ancestor of the watermark heads**; a fabricated commit with old dependencies is not an ancestor of the revoker's real heads, so backdating is rejected too.
  Evaluation never reads it; the layer that materializes content does, and the application keeps the heads current with `set_content_heads`. The combined rule is: apply a change only if its author ever held Edit
  **and**, if a revocation of that author carries a watermark for this document, the change is an ancestor of the heads.
- **Visibility is a content-layer choice.** We withhold a revoked writer's changes outside the signed history. Naming early heads can therefore hide legitimate offline work. This does not delete the stored ciphertext.
- **Rotation does not replace this.** The Ex-Admin sharp edge (rotate the role node after removing an admin) solves dueling admins, not backdating: "it solves dueling admins, it doesn't solve backdating". The earlier
  statement that rotation defends against backdating was wrong.

### 5. The watermark is enforced when materializing

`big_hive::backend` judges each author of a document from the Keyline it holds. The inputs are the verified certificates, the stored tree, and, for the mixed case below, the signed encryption history. Replicas with the same inputs should agree regardless of arrival order.

**Implementation note (2026-12-12).** Two parts of the original rule below need qualification:

- A cascade has a cutting revocation even if it targets an administrator rather than the writer. Follow both the group and the issuer behind each positive Edit route. Count a resignation or a revocation covering such a route, not an unrelated signature. A citation separates episodes only on a positive Edit re-grant for the same subject and audience citing a covering revocation. It never grants authority.
- A silent group removal and an explicit direct document watermark can concern different episodes. For a loose commit, evaluate the **commit signer** against the Keyline certificates witnessed in the encryption update's ancestry. The update signer need not be the writer. The [implementation notes](../scratch/big-hive-known-problems.md#p2-the-retain-watermark-enforced-with-residual-holes) spell out the pre-sharing and Read-to-Edit cases and their limits. The history cannot prove exact grant timing. No exception for missing origins or fragments, and no exception overrides a named watermark, including an empty one.

Neither qualification supplies a missing watermark for an applicable cut. The alternative in §6 and late stamping by a member removing a reader from the encryption group are proposals, not implemented rules.

**Original decision:**

- **Revoked** means positive power of at least `Edit` and effective power below it. An author that holds `Edit` now (a re-grant, a re-issued delegation, another route) is an editor again and everything it wrote applies: a re-grant re-admits.
- **A revoked author's change applies only if it is an ancestor of, or equal to, the heads** of each revocation that reaches it: the revocations of delegations that conveyed `Edit` or more to the author or to a node it is a
  member of, that no re-issued delegation cites (citing it is how a re-grant supersedes it). The rest is withheld like a never-editor's change: stored, relayed, never marked seen, with its descendants waiting.
- **Concurrent revocations combine by intersection:** the change must precede the heads of every one of them. Keyline leaves the combination to the content layer, and the intersection is the fail-closed choice.
- **Fail closed where the watermark is silent.** A document the revocation does not name (a role's later documents, documents the revoker never held), an empty watermark (it retains nothing, which differs from no entry),
  and an author cut off with no revocation of its own (a cascade: its issuer was revoked) all withhold **every** change that author made on the document, those from before the revocation included. The reasoning is the stale-write case
  applied across documents: whoever may revoke an admin stands at or above them, so a revocation that names no heads for a document gives us nothing that says the author's changes there precede it, exactly as for an unseen write on a document
  it does name. The cost is whiteout of a revoked author's history on every document the revoker did not name.
- **The cutoff comes from the revoker; the visibility policy is ours.** Keyline [leaves whiteout open](../scratch/big-hive-known-problems.md#p3-keyhive-fork-gaps). A write the revoker had not seen is outside the watermark whether it was made offline before the downgrade, after it, or backdated, and keyhive cannot tell them apart (`threat_model.md`
  T5). So `an_offline_write_made_under_edit_is_withheld_by_a_downgrade_that_arrives_after_it` asserts that the owner (and, after its keyhive learns of the downgrade, the editor's own replica) does not apply the offline write. This reverses the
  earlier pin that admitted it, which held only while the watermark was unenforced.
- **A revocation that arrives after changes were applied** rebuilds the Document: on every keyhive move the Document's driver asks `Backend::retracted` whether anything the Document applied is now outside a watermark; if so the machine
  throws the live document away and hydrates from storage, which leaves those changes out. The cost is one closure read of the document's Keyline per live document per keyhive move, and, only when someone is revoked, one scan of the tree's item
  rows (signed metadata and a bounded loose-commit ciphertext header), followed by re-hydration if anything was retracted. Revocations are rare; grants are not, and pay the closure read.
- **Old `big_repo` had none of this.** It checked only our own writes (`has_doc_write_access`, `runtime2/doc_worker.rs`), and nothing on remote commits; the old `tier6_downgrade_edit_to_read` passed because the editor's local write was refused. The local
  refusal is built (`57666586`, `PlanError::Denied`, ADR 065 decision 3); this enforces the other half, what a peer may make us apply.

What stays open (`big-hive-known-problems.md` P2):

- **A role revocation only names affected documents with known heads.** The certificate can be large (1,000 such documents, 1,000 entries) and still miss documents.
- **Backdating versus a late honest operation** cannot be told apart by keyhive; the watermark rejects both.
- **A watermark head a fragment has absorbed** resolves to the fragment's boundary, and a revoked author's *fragment* applies only if its head precedes the watermark, so the verdict depends on how a replica fragmented the tree in those cases.
- **A re-granted author that is revoked again** is judged by the intersection of the revocations that reach it, except cuts healed by a positive Edit re-grant for the same subject and audience citing a covering revocation. See Keyline README, "The `citation` Field", rule 3, "When several revocations name the same delegation, any of them serves", so a heal (`Keyhive::unrevoked`, the identical delegation re-issued past a revocation) answers every revocation of that delegation, including the re-revocations an Admin `revoke_member` makes of every delegation to the member (`implementation.md:581`, `:253`/`:570`). Heals by our grant path are therefore ordered by the hash links. For that, the grant path cites a revocation of the newest delegation in the chain of heals (`Keyhive::unrevoked` follows a revocation whose re-issue it already holds), so the choice among a delegation's several revocations does not depend on digest order. A re-grant that is not a heal (another granter or another power) and an Admin cut through several delegations stay fail-closed: the later episode is withheld, not lost, and a later heal at each power that cut the member re-admits it. Both go to the keyhive authors with the watermark question.
- Questions for the maintainers: who owns filtering by author (automerge masking or us); whether a revoked member re-seating its own key in the CGKA (a fork gap in keyhive's threat model) is being fixed.

### 6. Open, not decided: fail-closed on an unnamed document (added 2026-11-28)

**Nothing in this decision changes the code.** Decision 5 stays as built until the operator decides.

- **The operator's objection.** Failing closed where the watermark is silent (decision 5) is "the worst" case in his words: a revocation that names no heads for a document withholds *every* change the revoked author made there, including everything from before the revocation. The visibility rule is ours. We are taking the missing evidence and possible protocol support to the Keyhive authors.
- **The proposed revision.** Where a revocation is silent on a document, members attest the document's history instead of the revoker naming heads. An attestation is a member's signed statement of the heads it has seen; the records are **grow-only** and can **only re-admit** (an attestation can bring back a change that decision 5 would withhold; it can never withhold one). The set is **final** when every member of the document has signed or a document admin closes it. **Until it is final, keep what was already applied and refuse new changes** by the revoked author, instead of whiting out what they wrote before.
- **What it would trade (this lane's reading, not the operator's).** It replaces whiteout with a window: until the set is final, a revoked author's already-applied changes stay, and the cost moves to the members' attestation round and to documents whose members never all sign (an admin must close them). It keeps the property that replicas holding the same records agree, because the records only grow and only re-admit.
- **Open:** whether the attestation records live in Keyline or beside it, how they bind to the revocation they answer, and whether "refuse new changes" means refuse on receipt (rejected by ADR 070 decision 3 for good reason) or withhold at materialization like the rest. Not answered here.

## Consequences

- Readers' and relays' commits can no longer enter a document's materialized history on any replica; a late grant only delays admission.
- A **revoked editor's later writes are withheld** (they do not precede the revocation's watermark), on every replica, and a revocation that arrives late rebuilds a Document that applied them.
- Timing sensitivity is borne by everyone, not only by malicious users: content that arrives before its grant appears late; a revocation that races honest writes drops what the revoker had not seen.
- A held-back commit stalls its descendants, including honest ones that built on it.

## Deferred

- Automerge 0.13 masking (cheap rematerialization) and attestation.
- Whether drawers need roles that cooperate with admin rotation (cabinet level, above big_hive).
- Decision 6: the fail-closed revision, with the keyhive authors.

## Review notes

These are critique, not decisions.

- **"Ever held Edit" is monotone but not scoped.** It says the author held Edit at *some* time over the document, not when they wrote; a reader who was briefly an editor stays accepted forever. The watermark is
  the only thing that narrows it, and it is enforced now (decision 5).
- **The local re-check trigger is a new coupling.** The Document machine must learn of Keyline changes that affect an author it holds commits for; the epoch-moved wake exists for keys, not for standing. Without a
  dedicated trigger, "re-checked on a local Keyline change" is a promise, not a mechanism.
- **Whiteout is a security trade presented as a design choice.** The operator accepted it in one reply; the exposure (an admin can erase a revoked member's history for every replica by naming early heads) is
  the same power that makes the watermark work, and no one has said which documents we would not accept it for.
- **Descendants waiting means an honest write can be lost to a dishonest ancestor's absence.** If a held-back commit never qualifies, every change built on it waits forever and there is no surfaced state telling
  the user why.
- **The cost claim ("rare") for rebuilds is untested.** A revocation that cascades through a large role arriving after the writes were applied rebuilds each affected document from storage.
