---
status: proposed
date: 2026-12-08
alias: ADR 079
amends: [drawers-on-keyline]
related: [cabinet-drawers-and-selective-mirroring, authority-actors-capabilities-and-grants, default-privacy-identity-per-drawer, author-filtering-at-materialization, keyhive-native-invites]
---

# Keyline drawer listings, moderation cutoffs, and role succession

**Status:** Proposed follow-up (2026-12-08). This records the agreed direction and explicitly deferred work; it is not a claim that the current implementation already satisfies these rules.

**Amends:** [ADR 073, Drawers on Keyline](2026-12-01-drawers-on-keyline.md), especially §§3–5 and 7–10.

**Related:** [ADR 019](2026-10-27-cabinet-drawers-and-selective-mirroring.md) (previous roster), [ADR 022](2026-10-27-authority-actors-capabilities-and-grants.md) (scope and authority), [ADR 067](2026-11-28-default-privacy-identity-per-drawer.md) (realm identities), [ADR 070](2026-11-28-author-filtering-at-materialization.md) (content watermarks), [ADR 077](2026-12-05-keyhive-native-invites.md) (invite custody and admission), and [Keyline's design][keyline].

## Decision in brief

Keep **authority and the relay-derivable listing on Keyline**. Supplementary moderation metadata may live in Automerge documents rooted in `Sensitive`; relays do not need that metadata. It must not become a second, independently authoritative roster.

**Access, listing, and retention are three different answers.** A supply can give the drawer access. A listing decision determines drawer membership/visibility. Retention determines which ciphertext a node or relay keeps. None of the three implies either of the others.

Adding a document is one curator action, even when it requires several signatures. **Add also covers adding a previously delisted document**: there is no public “relist” verb. Delisting does not revoke access. An ordinary write asks whether the acting identity has Edit standing over the document, not whether the document is listed.

When a curator leaves, carry forward the observed, still-relevant listing decisions **once, in the same local transaction as the removal**. Do not automatically adopt decisions that arrive later. This is a remover-observed cutoff, not a guarantee to preserve everything signed before removal.

Automatically listing every drawer-owned root is **deferred**. Owned documents continue to need positive attestations for now. Generic concurrent manager-rotation reconciliation is also deferred; native Keyline does not provide it, and this ADR does not pretend that sibling role nodes alone solve it.

## 1. Vocabulary

Use Keyline's terms with Keyline's meanings. “Shelf” may be useful in an informal explanation, but the normative term is **listing**.

| Term | Meaning here |
|---|---|
| **Delegation** | A signed `{issuer, audience, subject, power}` certificate. Avoid the ambiguous generic “grant” when discussing the graph object. |
| **Supply** | A delegation to a role about another subject. Supplying a document to `Shared` can give the drawer access. A stored supply is not necessarily live. |
| **Membership** | A delegation whose subject is the role itself. Adding a person to `Members`, `Curators`, or `MemberManagers` creates a membership. |
| **Standing** | The power an identity currently derives over a subject. It is not historical membership. |
| **Live / liveness** | Whether a delegation currently participates in Keyline's authority derivation. **Live does not mean listed.** |
| **Revocation** | A signed Keyline certificate targeting a delegation hash. Its native authority effects are permanent within its coverage. A drawer delisting reversal is a separate, drawer-defined interpretation. |
| **Citation** | Keyline's field for deliberately reissuing past a known revocation. It is not a timestamp or general-purpose metadata field. |
| **Admin reach** | The nodes a key ever held `Admin` over, plus its own key. `Admin` is used only as Keyline's power level, not as a generic drawer job title. |
| **Rotation** | Minting successor role node(s), moving their fixed supplies, re-rostering survivors, and retiring the old generation. Delisting and adding are not rotations. |
| **Successor / generation** | A successor is a new role node. A generation is the coherent bundle of successor nodes and descriptor state produced by one drawer rotation. |
| **Late binding** | Existing delegations becoming effective or ineffective as their issuer's standing changes. It explains both recovery and unintended revival. |
| **Drawer node** | The drawer's principal/key. |
| **Drawer-owned document** | A document rooted in the Drawer node. It does not mean merely “created by me” or “owned by its author.” |
| **Shared document** | A document supplied into the drawer from outside its root hierarchy. |
| **Owner** | A member of the drawer’s `Owners` root role, not necessarily the creator of a particular document. |
| **Listing** | The drawer's enumeration of documents, derived from stored facts. It is not Keyline authority itself. |
| **Attestation** | The internal positive listing signal, if that encoding is retained. It is not a public action users need to learn. |
| **Delisting** | A moderation decision excluding a drawer/document pair from the listing. It does not revoke document access. |
| **Delisting reversal** | The internal operation that cancels observed delistings when a curator adds the document again. It does not recreate a dead supply. |
| **Carry-forward** | Reissuing the observed, still-relevant listing effects under a surviving identity during the same atomic removal operation. It is drawer semantics, not native Keyline revocation or citation healing. |
| **Removal cutoff** | The exact local snapshot used for a removal and its carry-forward. It is not a global timestamp. |
| **Late-arriving decision** | A signed decision absent from that cutoff. It is not automatically adopted later. |
| **Retention** | Which ciphertext/bytes a node or relay keeps. It is separate from listing and readability. |

Use **curator removal** and **member-manager removal**, not “admin removal.” A curator is an Edit-level transit member. A member manager holds `Admin` power and therefore has persistent revocation reach that requires rotation to escape.

## 2. Actions people take

| Public action | Listing effect | Access effect |
|---|---|---|
| **Create a document in this drawer** | A curator creates and attests an accepted drawer-owned document in one action. Automatic inclusion without an attestation is deferred. | Found the document with the Drawer node as an Edit root. Rooting alone is not proof that the drawer accepted it. |
| **Add an existing document** | A current curator or higher authority in the target drawer authorizes the add. The action supplies the document and creates the positive listing signal. If it was delisted, the add reverses every observed applicable delisting. | Ensure a qualifying live supply exists. Reuse one that remains live; otherwise create a new supply with an explicit Read or Edit ceiling. A supply cannot convey more than its signer holds. |
| **Delist a document** | Exclude the drawer/document pair, regardless of who originally added it. A curator need not be on the document's supply route. | None. Withdrawing a supply is a separate action, not a fallback for delisting. |
| **Stop sharing my copy** | The entry disappears if no qualifying supply or attestation remains. | Revoke the particular supplies the signer can cut. Other routes survive. This does not erase plaintext or bytes already received. |
| **Remove a curator** | Carry forward applicable observed attestations, delistings, and delisting reversals once. A shared addition riding the departing curator's authority is not rescued by default. | Revoke the relevant membership. A supply can stop working if its signer loses its backing route, or remain live through independent document standing. |
| **Remove a member manager** | The same moderation carry-forward applies, in addition to role rotation. | Rotate the affected role generation to escape the departed manager's persistent revocation reach. Concurrent rotations are deferred below. |

There is no ordinary product workflow in which a non-curator supplies a document and a curator later approves that supply. Low-level certificates can exist in many shapes; the product's add operation requires curator standing in the target drawer.

A document can be reachable without being listed, including after delisting or through an independent delegation. A listing signal alone never makes a document readable or writable. Unlisted branches remain writable by an identity with Edit standing. Drawer-scoped enumeration and capability-scope checks may still use listing membership.

### Adding across drawers needs two identities

The origin realm may have document standing but no curator standing in the target drawer. The target realm device may have curator standing but no route to the document. A's signature cannot substitute for B's.

One workable shape is:

1. A delegates the document to the person's proxy in B.
2. B's device, after that delegation is visible, supplies the document to B and performs B's listing action.

This remains **one product action**, but it is not one Keyline signature. Prove support for multi-key commit and for checking a delegation against earlier changes in the same plan before claiming atomicity. A sequential implementation must not publish after only the first signature or report success before both requirements hold. The linking certificates can also correlate realm identities; their visibility must be checked against ADR 067 rather than assumed privacy-neutral.

### Listing signals are not authority supplies

`Shared` is an access role, not a general listing role. Today [`OpenDrawer::attest`](../../src/big_cabinet/keyline_drawers/members.rs) issues a **Read** delegation about the document to the Drawer node, and `Listing::judge` (deleted when listing moved to the roster documents) interprets certain live delegations by current curators as positive listings. That Read edge can preserve a plaintext reading route after another supply is withdrawn; it is not a pure annotation.

If attestation remains delegation-based, use `Relay` power so it conveys no plaintext, and require independent evidence of an accepted live supply or drawer-owned root. `Relay` still conveys ciphertext access, so even that is not a no-authority annotation. Signing a certificate that names a document does not prove standing over it: Keyline can store a delegation that conveys nothing. A curator may be allowed to make a listing-only decision without opening the document, but the listing still needs independent evidence that the drawer has a qualifying access route.

## 3. Delisting, adding again, and the removal cutoff

A new listing or moderation decision requires **current** curator-or-higher standing. Do not count everyone who ever held the role: that would let a removed curator keep publishing or hiding new items. Evaluate effective standing, not only direct membership; an Owner does not cease to qualify merely because a redundant direct Curators membership was removed.

### Observed delisting reversal

Adding a delisted document reverses the delistings the adder has observed and is allowed to reverse. Different curators can reverse one another's listing decisions. A delisting concurrent with the add and unknown to the adder still applies. Do not use receipt order, local certificate sequence numbers, or wall-clock time to choose a winner.

A second delisting after an add needs a fresh certificate ID. Repeating the identical delegation produces the same hash and remains covered by its reversal. Keyline `citation` can provide the fresh hash for an intentional reissue; it does not order the decisions.

A native Keyline revocation names `{issuer, revoked delegation hash, retain watermarks, signature}`. Its issuer/audience and Admin-reach coverage rules concern authority routes. Administering the audience of a supply does not confer power to revoke the supplier's certificate. Drawer delisting reversal is **not** native authority revocation: it is a current-standing drawer rule. If the encoding reuses revocation certificates and target hashes, transport must carry them even when native Keyline considers them inert, and the encoding must not accidentally revoke a content supply. `retain` belongs to content watermarks and must not carry roster lineage or moderation metadata.

### What carry-forward means

Take one consistent local snapshot—the removal cutoff—and compute the listing effects that would lapse with the departing curator. Carry forward only effects that are still relevant to entries that can qualify independently of that curator:

- owned documents still require attestation because automatic owned-root inclusion is deferred;
- surviving shared entries can include documents supplied by someone else;
- do not re-emit a decision already supported by a surviving signer;
- do not copy history with no remaining effect;
- preserve **delisting reversals as well as delistings**. If the departing curator reversed another curator's still-valid delisting, preserving only delistings can make the document disappear;
- by default, do not rescue a shared addition whose supply rode the departing curator's authority.

Carry-forward signs a **new decision occurrence** under the surviving curator. It does not resurrect the old certificate or preserve its hash. Consequently, a reversal the remover did not observe need not cancel the carried-forward delisting. That is the same cutoff information loss as an unseen delisting not being carried forward, not a second healing mechanism.

Commit the membership removal, applicable carry-forward, and any role/descriptor updates together locally. Guard the inputs against concurrent local changes so the recorded cutoff and committed batch agree. A failed transaction leaves neither removal nor carried-forward decisions. No separate crash-recovery ledger is needed to finish a correctly atomic local commit.

A future removal preview may offer to re-add selected shared documents under the surviving curator's own standing, including a fresh supply where necessary. It may not reuse the departing curator's authority. The preview is local and may be incomplete.

### Late-arriving decisions

| What the remover observed at the cutoff | Result after late facts arrive |
|---|---|
| A delisting of a surviving entry, carried forward | The document stays hidden once the complete batch is known. |
| No such delisting | The departed curator's late delisting does not count; an otherwise listed document can remain visible. |
| A delisting reversal that would lapse | Carry it forward if the underlying delisting would otherwise take effect. |
| The delisting, but not the departing curator's reversal | The carried-forward delisting still applies; the document can remain hidden despite the departed curator's last action. |
| A shared add or supply backed by the departing seat | No automatic adoption or listing. Independently backed access is judged separately. |

“Unseen” means absent from the remover's local snapshot, not necessarily signed after removal. The departed node may be offline indefinitely. Do not silently fill the gap later. A current curator can deliberately add or delist again after syncing. Optional sensitive moderation history can help a person review what happened, but does not itself alter the listing or relay retention.

Removing a role seat is reversible under late binding: re-admitting the same identity can revive its old delegations. A removal intended to survive re-admission needs explicit revocations of the relevant outgoing certificates or a fresh proxy identity. Carry-forward does not change that rule.

## 4. Local commit, peer visibility, and convergence

Keyline converges for a common certificate set. It does not let a partitioned replica know an unseen revocation. Unordered reconciliation means a peer can see a delegation before its revocation for an unbounded interval. Ordered sends or acknowledgments can establish that one peer saw one set; they cannot reveal facts during a partition or order facts arriving from other peers.

A local plan does not give peers atomic visibility. A peer might see a removal before its carried-forward delisting, or a descriptor generation before all grants for it. Do not claim those prefixes are always fail-closed. Final listing state must converge from the graph, descriptor generations, and moderation records regardless of delivery order and duplication. Local lapsed-row history is diagnostic, not a shared input to the verdict.

If the product needs to suppress a transient republication for a **known transition**, specify a dependency/transaction envelope and stage the projection until its named inputs arrive. An indefinitely incomplete transition may remain pending. That is separate from convergence and cannot protect data from someone who has not learned of a removal.

## 5. Manager rotation and concurrent successors

Keyline implements the graph semantics, not a high-level role-rotation protocol. Keyhive Core exposes group creation, membership addition, and membership revocation. `big_hive`'s [`MembershipBatch`](../../src/big_hive/facade/plan.rs) and `Plan::memberships` provide one atomic local batch. The drawer-specific procedure is [`OpenDrawer::rotate`](../../src/big_cabinet/keyline_drawers/members.rs).

A member manager holds `Admin` power. Removing the membership alone does not remove their historical revocation reach. Durable removal therefore rotates the affected roles. Current code rotates `MemberManagers`, `Members`, and `Curators` together, re-rosters observed survivors, rewires known grants, and rewrites the descriptor in one local plan. No content document IDs, roots, or supplies should move.

### Fixed role portfolios

| Role | Fixed access portfolio today |
|---|---|
| `MemberManagers` | `Admin` over `Members` and `Curators`; Edit over `ManagerMeta` |
| `Members` | Edit over `Drawer`; Read over `Meta` |
| `Curators` | Edit over `Drawer`; Read over `Meta` |
| `Relays` | Relay over `Drawer`; Read over `Meta` |

Dynamic document supplies go to `Shared`, not to rotatable membership roles. Preserve that invariant. Otherwise every unseen document supply becomes another old-generation route that rotation must discover and revoke. Current rotation rewires the hardcoded portfolio; it does not discover arbitrary graph supplies into a known role. Unknown descriptor roles are refused, but that is not proof that no unseen grant exists. Finding 3 in Keyline's edge-case analysis rules out treating certificate-hash visibility as a security boundary.

Only Owners may rotate today. Current code also allows an existing member manager to add another manager because `add_member_manager` checks `Admin` over `MemberManagers`, not specifically Owner standing. Whether manager creation should be Owner-only is an explicit policy decision; the safety argument for late adoption of old-generation manager additions depends on it.

### Concurrent rotations are not solved by N role nodes

Suppose two Owners rotate concurrently to remove different managers. Each successor can copy the manager whose removal the other Owner had not seen. Both successor generations have valid Owner-signed grants. After merging, each removed manager can regain authority through the other successor. Selecting one generation in the descriptor does not deactivate the other generation's Keyline grants.

Allowing N nodes per role is useful for representing concurrent generations, including future rotations of additional role kinds. It is **not** a merge rule. A sound rule needs at least:

- parent generation identity and lineage;
- a coherent successor bundle, not an independently chosen winner for each role;
- the explicitly removed identity and membership cutoff;
- persistent removal semantics across successors;
- a distinction between accidental copying and intentional cited re-admission;
- authority, sync, and encryption membership all honoring the same result.

A later Owner-signed reconciliation can produce a successor excluding both removed managers, but until then the concurrent successors remain live. Staging successors until reconciliation avoids that re-empowerment at the cost of availability and coordination. Automatic union is not safe.

**Deferred:** generic concurrent-rotation reconciliation and any associated healing process. Keyline may eventually add suitable metadata, or a separate drawer layer may provide it. Until then, support only coordinated manager rotation and document that durable removal is not claimed under concurrent Owner rotations. Detection alone is not a security fix. Do not silently union concurrent successors and do not use rotation as the delisting mechanism.

The moderation carry-forward and future rotation reconciliation share snapshot, cutoff, lineage, and atomic-batch machinery. They are not the same operation: moderation carry-forward changes only listing state, while manager rotation changes actual authority and requires Owner signatures. Because the rotation machinery is needed regardless of the listing encoding, moderation carry-forward is not by itself a reason to abandon Keyline listings.

## 6. Relays, sensitive moderation metadata, invites, and devices

### Relays and the hybrid boundary

The role map is in the descriptor rooted in `Meta`, which relays can read. “Relay-readable” does not mean public to the internet. A relay should derive the same legitimate additions and current listing as a member from the relevant certificate closure and descriptor generation(s), without reading a plaintext moderation roster. Test the certificate closure actually available to a relay rather than assuming sync supplies every fact.

`Sensitive` holds metadata relays do not need: moderation reasons, notes, local review state, private audit context, and similar product metadata. It may be Automerge-backed. It is not an independently authoritative roster and does not decide relay retention. If listing decisions themselves move to an Automerge roster later, the relay-readable result must still be available through the graph or `Meta`; otherwise relays cannot reproduce the listing and the design has reintroduced the two-roster problem.

Retention is separate. Delisting does not erase data or recall keys. A relay may retain ciphertext for a legitimate but unlisted document, subject to its retention commitments. Holding bytes must not cause the relay to present the document as listed. Eviction policy for previously retained documents is a separate product choice.

### Invites

Keep ADR 077's bearer front door, isolated invite identities, `ManagerMeta` custody, and privacy rules. Already-replicated custody and invite records do not need reissue merely because the issuing manager leaves; rotation cannot erase secrets already copied. Admission is still a membership delegation. A manager accepting a bid under partition can leave the invitee on a retired generation, and an accepted-bid record must not be presented as proof that the invitee survived rotation. Invite expiry/closure and the ability to fetch bids while the issuer is offline remain separate concerns.

### Device replacement

A new device under the same proxy can issue equivalent delegations it can back, but cannot move old signatures. Revoking the old device does not revoke delegations made **to** the proxy. Old outgoing delegations can stop conveying authority when that device loses its route.

For explicit retirement, inventory the relevant delegations the replacement can reissue, then reissue them and cut the old device's membership atomically with the required keys. Apply the same no-automatic-late-adoption rule to unseen device delegations. Do not blindly adopt every delegation from a suspected compromised device. Keyring compromise is a different event: re-admit a fresh proxy where possible; an append-only Owner seat has no ordinary safe replacement through member-role rotation. Routine adding and delisting should not require a keyring unlock solely to make signatures long-lived.

## 7. Keyline listing versus Automerge roster

These criteria do not have equal weight, but this is the comparison that led to the hybrid choice.

| Concern | Keyline-derived listing | Automerge roster | Edge |
|---|---|---|---|
| Authority | Native standing and attenuation | Still needs Keyline for actual access | **Keyline** |
| One source of truth | Certificates drive access and listing | Access graph plus roster document; ordering between them returns | **Keyline** |
| Relay legitimacy | Derived from certificates + descriptor | Relay must read/materialize the roster if retention follows the listing | **Keyline** |
| Memory/incremental reads | Incremental graph queries; no whole roster document to materialize | Current Automerge implementation materializes the document; large rosters need sharding/compaction | **Keyline, pending measurement** |
| Current implementation | Supply/attest/delist/listing walker exist; add-after-delist and carry-forward do not | Would reintroduce and adapt a second roster | **Keyline** |
| Seen moderation survives curator removal | Atomic carry-forward of affected attestations, delistings, and reversals | ADR 070-style author filtering can retain observed edits without re-signing each decision | **Automerge** |
| Moderation history/audit | Reconstruct from certificates or store separately | Native document history | **Automerge** |
| Concurrent delist/add | Needs explicit observed-reversal rules and fresh IDs | CRDT siblings help, but the moderation merge rule still must be chosen | **Slight Automerge** |
| Unseen decisions at removal | Late decisions are not carried forward | Unseen concurrent edits fall outside the remover's watermark | **Tie: both lose information** |
| Before/after removal classification | No causal metadata | The watermark is also remover-observed; unseen concurrent edits are not magically ordered | **Tie** |
| Cross-drawer, two-key add | Required | Unchanged | **Tie** |
| Device-signed outgoing delegations | Explicit replacement/reissue policy | Unchanged for access delegations | **Tie** |
| Concurrent manager rotation | Unresolved; sibling successors can re-admit each other's removed manager | A roster datum does not itself retire/filter competing Keyline generations | **Tie: deferred either way** |
| Storage growth | Certificates, reach rows, carried-forward decisions, successor generations | Document history plus eventual compaction/sharding | **Unmeasured** |

An Automerge roster written by authorized curators gives explicit moderation history and can preserve the observed portion of a departed curator's edits without re-signing each entry, **if** its author policy enforces the cutoff at that scope. ADR 070's `retain` watermark carries heads the remover saw, not every operation the author actually made before removal. It does not eliminate unseen-concurrent-edit loss.

The graph-backed baseline avoids materializing a roster document and lets relays derive legitimacy from the graph. Its price is explicit carry-forward and append-only certificate/reach growth. Since related cutoff and reconciliation machinery is needed for manager rotation anyway, that price does not justify a second authoritative roster. **The chosen direction is therefore a Keyline-derived public listing plus optional sensitive Automerge moderation metadata.** A full Automerge roster remains the fallback if atomic carry-forward is rejected, not a way to eliminate partition information loss.

## 8. Before implementation

1. Specify the authority-neutral listing encoding, live-supply/target-curator binding, and add-after-delist behavior. Keep automatic owned-root inclusion deferred until accepted-root proof is designed separately.
2. Implement and test one atomic local cutoff/carry-forward transaction. Test seen/unseen delisting and reversal, reversal concurrent with carry-forward, delist → add → delist, surviving supplies, withdrawn supplies, same-identity re-admission, and multiple removals with different observed sets.
3. Verify multi-key add support or explicitly reject the operation until it exists. Exercise partial peer delivery without claiming remote atomicity.
4. Keep concurrent manager rotation outside the supported contract until lineage, removal, activation, and reconciliation semantics are chosen. Test that the system reports rather than silently unions it.
5. Verify explicit device retirement and invite admission against actual post-rotation membership.
6. Compare a relay's graph/descriptor-derived listing with a member's, separately from byte retention.
7. Measure certificate/reach growth, carry-forward size, projection cost, and relay memory/storage over realistic document, member, device, and rotation counts before choosing compaction.

The CI write-authority fix is independent of this redesign and must stay a separate change.

[keyline]: https://github.com/dman-os/keyhive/blob/df4f2d8bb41fe0e9284d5757249f0e58c6ea3f8a/design/keyline/README.md
