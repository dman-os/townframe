# ADR 070: Author filtering: apply a change only if its author ever held Edit; the retain watermark is adopted in principle and its enforcement is open

**Status:** **Decided, with the watermark open** (operator, 2026-11-28). The rule for readers and relays (decisions 2 and 3) is decided. Keyline's `retain` watermark is
adopted in principle for revoked writers (decision 4) and the operator accepts its trade-off; enforcing it at read time is **open**, with the holes listed under decision 5.

**Evidence:** [`docs/scratch/adr-evidence/070.md`](../scratch/adr-evidence/070.md).

**Related:** [ADR 065](065-big-hive-storage-and-the-write-model.md) (§11: a writer's fragment is the only one that covers; §12: a revoked reader loses held content),
[ADR 063](063-the-frontier-part-store.md) (the local frontier that keeps consumers live across the churn this rule causes),
[ADR 066](066-open-versus-serve-and-identity-above-nodes.md). The living list of the unsolved parts is `docs/scratch/big-hive-known-problems.md` (P1, P2).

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
- Automerge 0.12 has **author masking** (#1581, #1595): it "doesn't delete anything or move the document's heads; it only changes what *your* replica shows", i.e. filtering at read time. It is not
  in 0.12; the operator expects 0.13 to carry it. Attestation (#1742, unreleased) signs the change hash externally.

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
- **Epoch markers** (stop decrypting past an epoch we have not seen). A check against the keyhive fork found that CGKA citations name only what the issuer chose to cite and carry no authority, and that a
  Read to Edit upgrade changes no member set and so no epoch. What stands is that an unseen epoch cannot be decrypted and stays parked; it is not an authority check.

### 4. Backdating and revoked writers: Keyline's `retain` watermark, adopted in principle

- A revocation carries, signed by the same act that revokes the edge, a `retain` map from each document the revoker holds and the revocation can affect to the content heads the revoker had seen. A commit by
  the revoked key is valid only if it is an **ancestor of the watermark heads**; a fabricated commit with old dependencies is not an ancestor of the revoker's real heads, so backdating is rejected too.
  Evaluation never reads it; the layer that materializes content does, and the application keeps the heads current with `set_content_heads`. The combined rule is: apply a change only if its author ever held Edit
  **and**, if a revocation of that author carries a watermark for this document, the change is an ancestor of the heads.
- **The operator accepts the whiteout trade:** the revoker is powerful (naming early heads erases a revoked writer's legitimate history, including writes made just before the revocation that the revoker had not
  seen), because the revoker is an admin and already decides who is in. Keyline picked being conservative over leaving room for backdating, and the price is that the admin decides.
- **Rotation does not replace this.** The Ex-Admin sharp edge (rotate the role node after removing an admin) solves dueling admins, not backdating: "it solves dueling admins, it doesn't solve backdating". The earlier
  statement that rotation defends against backdating was wrong.

### 5. Open: enforcing the watermark at read time

The holes, each of which needs a design decision, an upstream change or an accepted trade-off (`big-hive-known-problems.md` P2):

- **Documents the revoker never held, or that join a role after the revocation,** have no entry; a role revocation cannot name what its issuer cannot see, so for those documents the revoked key's later writes are
  not caught.
- **A role revocation names every document it can affect.** The certificate grows with the role's documents (1,000 documents, 1,000 entries) and the revoker must hold current heads for each.
- **Backdating versus a late honest operation** cannot be told apart by keyhive; the watermark rejects both if the revoker had not seen them.
- **Concurrent revocations** carrying different watermarks: how they combine is open upstream.
- **A revocation arriving after we have applied** the revoked key's writes outside the watermark forces rebuilding the document without them, until automerge masking exists.
- **No watermark for a document** (the cases above): fail closed ("nothing after the revocation is valid", only what was already applied) is not deterministic across replicas.
- **Bug, being fixed by lane 68:** big_hive never calls `set_content_heads`, so every revocation we sign carries an empty watermark, and no test checked what a watermark contains.
- Questions for the maintainers: who owns filtering by author (automerge masking or us); what a watermark means; whether a revoked member re-seating its own key in the CGKA (a fork gap in keyhive's threat model) is being fixed.

## Consequences

- Readers' and relays' commits can no longer enter a document's materialized history on any replica; a late grant only delays admission.
- Until the watermark is enforced, a **revoked editor's later writes still pass** the ever-held-Edit check.
- Timing sensitivity is borne by everyone, not only by malicious users: content that arrives before its grant appears late; a revocation that races honest writes drops what the revoker had not seen.
- A held-back commit stalls its descendants, including honest ones that built on it.

## Deferred

- Enforcing the watermark (decision 5) and the bug fix for `set_content_heads`.
- Automerge 0.13 masking (cheap rematerialization) and attestation.
- Whether drawers need roles that cooperate with admin rotation (cabinet level, above big_hive).

## Review notes

These are critique, not decisions.

- **"Ever held Edit" is monotone but not scoped.** It says the author held Edit at *some* time over the document, not when they wrote; a reader who was briefly an editor stays accepted forever. The watermark is
  the only thing that narrows it, and it is not enforced.
- **The local re-check trigger is a new coupling.** The Document machine must learn of Keyline changes that affect an author it holds commits for; the epoch-moved wake exists for keys, not for standing. Without a
  dedicated trigger, "re-checked on a local Keyline change" is a promise, not a mechanism.
- **Whiteout is a security trade presented as a design choice.** The operator accepted it in one reply; the exposure (an admin can erase a revoked member's history for every replica by naming early heads) is
  the same power that makes the watermark work, and no one has said which documents we would not accept it for.
- **Descendants waiting means an honest write can be lost to a dishonest ancestor's absence.** If a held-back commit never qualifies, every change built on it waits forever and there is no surfaced state telling
  the user why.
- **The cost claim ("rare") for rebuilds is untested.** A revocation that cascades through a large role arriving after the writes were applied rebuilds each affected document from storage.
