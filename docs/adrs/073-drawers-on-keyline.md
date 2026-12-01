# ADR 073: Drawers on Keyline: roles, a listing by current standing, and realm proxies

**Status:** Proposed (nodules lane, from the operator sessions of 2026-12-01). Draft for review; nothing here is built.
**Amends:** [ADR 019](019-cabinet-drawers-and-selective-mirroring.md) (the Automerge roster, groups, child entries),
[ADR 022](022-authority-actors-capabilities-and-grants.md), [ADR 005](005-relay-sponsorship-retention-admission.md)
(sponsorship), [ADR 026](026-drawer-native-blobs.md) (where drawer meta docs live).
**Builds on:** ADR 066 (identity above nodes) and ADR 067 (an identity per drawer, invites by capability).
**Working material:** `docs/scratch/drawers-on-keyline-ledger.md` (every decision and dropped alternative, with
reasons), `docs/scratch/drawers-on-keyline-explainer.md`, and the scenario suite (`drawer_scenarios`, in progress), which
pins every claim below on Keyline's own evaluator. Diagrams: rain/certflow sources in the suite's snapshots.

## Context

big_hive replaces big_repo and keyhive's group model with **Keyline**, an authority graph of undifferentiated keys and
signed delegations (`design/keyline/README.md`, `patterns.md` in our keyhive fork). ADR 019 designed drawers for the old
model: a drawer was a metadata document, a docs group and a meta group, with an **Automerge roster** as the source of
truth for which docs belong, because "a grant is not an entry": anyone with authority over a doc can grant it to the
drawer's group without being a drawer writer.

Keyline changes what is cheap, what is possible and what is dangerous. The facts that decide this design (each pinned by
a probe; numbers refer to the ledger's section 2):

1. **Every node is a key.** Docs, people, devices and roles look alike; a role is a key minted, used to sign its
   creation edges, then discarded.
2. **Late binding.** A delegation is live only while its issuer has standing over its *subject*. A supply of a doc into a
   drawer rides the supplier's standing over the doc, not their standing in the drawer (Q1, Q2).
3. **Only the issuer (or the audience) can kill a supply.** A role's admins are downstream of supplies into it and cannot
   revoke them.
4. **Anyone can sign anything.** A stranger can root a brand-new doc into a drawer's node and the drawer's members reach
   it (Q7). "Who may add" is never graph liveness.
5. **Admin reach only grows.** Whoever ever held Admin over a node keeps deny-only revocation power over it forever. The
   fix is rotation, which escapes them only if the rotated role held at most Edit over everything (so docs are rooted and
   supplied at Edit).
6. **Rotation works at every layer except the top.** The root role is append-only unless a subject key is kept
   (README, "The Root Role is Append-Only"). Keyline's advice: keep the root role minimal and churn below it.
7. **Closures only grow.** A replica of S holds every key that ever had standing over S; that is what a relay of S
   learns.

## Decision

### 1. Vocabulary

Keyline's terms are used as Keyline defines them: node, delegation (issuer → audience, about a subject, at a power
`relay < read < edit < admin`), standing, root edge, root role, role, creation edge, **supply** (a delegation to a role
about another subject: how a doc gets into a role), **membership** (a delegation whose subject is the role: how a
person joins; it carries a level), transit member (Read/Edit) vs Admin member, admin reach, rotation, flat vs nested,
closure, and Keyline's **Steward** pattern (a permanent key many docs root in, with an Officers role it can replace).

Ours:

| Term | Meaning |
|---|---|
| **Drawer node** | The drawer's identity is this node's key. Docs the drawer owns are rooted in it. |
| **Owned doc** | Rooted in the Drawer node at Edit at creation. Never moves. An existing doc joins an owned-only drawer by **branching into the drawer**. |
| **Shared doc** | Supplied into the drawer's **Shared** node from outside: *shared by its owner*, or *re-shared* from another drawer ("From Family, shared by Bob"). |
| **Included drawer** | A child reached through the child's **Links** role. |
| **Owners** | The drawer's root role. Append-only. |
| **Member managers, Curators, Members** | The admin classes and the participant role (section 4). |
| **Relays** | The relay role: Relay over content, Read over metadata. |
| **Meta, Sensitive** | Nodes metadata docs are rooted in: relay-readable, and not. |
| **Delisted** | A node a current curator delegates a doc to, to hide it from the listing. |
| **Listing** | The drawer's entries, derived from the graph (section 3). Replaces the roster. |
| **Realm proxy group** | A person's identity in one realm (ADR 067's per-drawer identity); granted, never their devices. |
| **Realm proxy device** | A device key in one realm (devices are per realm too). |
| **Keyring** | Where a realm proxy group's private key lives (section 7). |

### 2. The nodes of a drawer

```
OwnedDoc ──edit──▶ Drawer ──edit──▶ Owners (root role, append-only) ──admin──▶ creator's realm proxy group
                     ▲ member (edit)        │ admin
DanaDoc ─supply─▶ Shared                     ▼
                              MemberManagers ──admin──▶ Members (levels per membership: Read, Edit)
                                            └──admin──▶ Curators (transit members; the listing's curators)
Descriptor ──edit──▶ Meta ◀── Members (read), Relays (read)
Drawer ──relay──▶ Descriptor   (reverse edge: discovery, section 5)
```

- **Drawer node.** Creation edges: `Drawer → Owners` at Edit (the root role) and the descriptor discovery edge.
- **Owners.** The creator's realm proxy group is the Admin member. Owners add and rotate every role below; because
  Owners never rotates, their grants stay grounded (Q12). Keep it to one group, or a few who trust each other.
- **Members.** One participant role. Each membership carries its level: Read or Edit. There is no Readers/Writers split
  (Q14). Members holds Edit over the Drawer node and Read over Meta.
- **Relays.** Its own role because its portfolio differs: Relay over the Drawer node, Read over Meta. A relay joins at
  Read; the role's own supply caps content at Relay (Q14).
- **Shared.** Made when the drawer first accepts a doc it does not own. Its creation edge makes the Drawer node a
  member, so everyone in the drawer reaches shared docs. Nobody holds Admin over it; it never rotates.
- **Meta and Sensitive.** Metadata docs are rooted in Meta (relay-readable) or Sensitive (Members read, Relays do
  not). Owners write metadata for now. Sharing metadata docs across drawers is not supported until a use case appears.
- **Links** (section 6) and **Delisted** (section 3).
- **Roles as needed.** A drawer creates only the roles it uses; adding one later is minting a key and a few grants,
  and changes nothing existing. Roles are not typed in Keyline, so the descriptor maps role keys to their meaning.
- **One content node per drawer.** Partitions with different access are child drawers, not more content roles.

### 3. The listing replaces the Automerge roster

The roster is derived from the graph by **the current standing of the signer**:

- **Entries** = docs supplied into Shared by a signer who currently stands in Curators, plus owned docs (rooted in the
  Drawer node) attested by a current curator, minus docs with a live de-listing (a delegation to Delisted) signed by a
  current curator.
- "Currently stands in Curators" is a Keyline standing query. Member managers and owners count through nesting.
- **De-listing hides; it does not remove access.** Members still reach a de-listed owned doc. Real removal of an owned
  doc needs compaction (later, section 10).
- **When a curator leaves**, their attestations and de-listings lapse; survivors re-sign the ones worth keeping
  (Keyline's succession discipline). For owned docs anyone can re-sign (every member has an independent route through
  the root edge); for shared docs only someone with their own route can.
- **What a removed curator sees.** The Drawer node never rotates, so their node still recognises its own supplies into
  that drawer from the descriptor it cached, and can offer "you still share N docs into Work, which you left; withdraw?".
  It cannot read new metadata.

Why this is sound now when ADR 019 rejected it: ADR 019 rejected the *naive* graph-as-roster (any grant is an entry).
The signer-standing filter answers that. It needs rotation after admin removal (section 4): without it an ex-admin
could grief the listing by revoking current curators' memberships.

**What the Automerge roster gave, and where each property goes:**

| Roster property (ADR 019 / FDR 001) | Now |
|---|---|
| Official inclusion separate from Keyhive reachability | Listing by signer standing; reachability alone never lists (Q7) |
| Entry records requested access; "pending" when the grant is missing or narrower | Gone as a state: the entry *is* the live supply or attestation, so requested and effective cannot diverge |
| Grant-first / entry-first ordering across two stores; interrupted operations stay visible and retryable | One store. Single-certificate operations are atomic. Multi-certificate operations (rotation) need a big_hive batch committed in one transaction (operator requirement; big_hive scoping it, swarm 2026-12-01) |
| Child entries typed Read/Write/Admin/Relay | Links memberships at a level (section 6); Admin links convey only transit (Q6) |
| Self-doc drawers (a doc that is its own drawer) | Dropped: sharing one doc is a small drawer with one shared doc. It grows in place (the wiki's FIXME is gone) |
| Public docs: per-doc Public grants; public indices project the roster | Unchanged in shape; indices project the listing |
| Open submission needs an explicit admission policy | Unchanged: strangers can supply or root docs, but only curators list them |
| Entry metadata (labels, ordering, dpath) | Datums keyed by doc in the drawer's metadata, or in the doc itself (dpath is a datum of the doc); they describe entries, never decide them |
| Roster sharding for large drawers | Not needed for authority; large drawers serve the listing through XRPC projections (wiki "XRPC") |
| Meta doc slots | Unchanged, rooted in Meta |

### 4. Admin classes and rotation

The classes nest, so a drawer creates only the top class it needs and gets the ones below:

**Owners ⊇ member managers ⊇ curators ⊇ members.**

- **Member managers**: a role that is an Admin member of Members and of Curators. They admit and remove people.
- **Curators**: transit (Edit) members of a Curators role; the listing checks standing in it.
- **Owners**: Admin member of MemberManagers, so they reach every class below.
- A content-only drawer (a DM chat that offers no removal) creates curators but no member managers.
- Metadata managers are deferred until metadata docs mean more than the descriptor; a class separate from Owners may be
  needed if metadata becomes programmable.

**Rotation never touches documents.** Docs are rooted or supplied at Edit and nobody holds Admin over a doc or the Drawer
node, so only rosters are re-issued. Only removing an **Admin** member costs a rotation:

| Event | What changes | What rotates | Cost |
|---|---|---|---|
| Add a member | one membership by a member manager | nothing | 1 cert |
| Remove a member or a curator | one revocation | nothing; a curator's attestations lapse | 1 cert |
| Remove a member manager | owner rotates MemberManagers; a remaining manager rotates Members and Curators (re-adds each at their level); old grants revoked by their issuers | the rosters in the removed manager's reach | O(managers + members + curators), signed by the rotators; members need not act |
| Remove an owner | revoked, not durable (append-only) | nothing can | escape is a new drawer |
| Add a role | owner mints and grants | nothing | few certs |
| Add a doc | owned: root edge + attestation; shared: supply (+ attestation if the supplier is not a curator) | nothing | 1–2 certs |
| Lose a device | the realm proxy group's key revokes it | nothing (Q15) | 1 cert |
| Keyring compromised | a new realm proxy group | everything that group administered; owner seats cannot move | O(drawers) re-admissions by others |
| Owner compromised | other owners revoke the seat | the drawer is finished | new drawer (section 10) |

**Never rotates:** the Drawer node, Owners, Shared, Meta, Sensitive, Delisted, owned docs' root edges, the docs.
**Rotates:** Members, Curators, MemberManagers, Relays, Links.

**CGKA is separate.** Per-document encryption (BeeKEM) moves only for people who lose read: their devices' leaves are
removed from each doc they could read, O(docs × log n). A role rotation that keeps the same readers changes no CGKA.
Ex-admins who only kept revocation power were never readers and cost nothing.

**A cheaper option** for drawers with many members and churning managers: partition management into cohorts (each
manager administers their own cohort role, an Edit member of Members). Removing a manager rotates only their cohort;
only owners act across cohorts. Not the default.

### 5. Metadata discovery

The drawer id is the Drawer node's key. The descriptor is found through a **reverse delegation** made at creation,
`{issuer: Drawer, audience: Descriptor, subject: Drawer, power: Relay}`: it conveys only ciphertext, and it puts the
descriptor in the drawer's closure, so anyone holding the drawer can find it. Relay-readable metadata: the descriptor
(policy, role map, links), anchors (ADR 056), the ciphertext blob inventory meta doc (ADR 026). With the roster gone,
nothing else must be relay-readable.

**Relay-indexable content** (an app wants a relay to index some docs in the clear): a child drawer where the relay holds
Read, under a parent where it holds Relay.

### 6. Parents and children

- **Links are transit (Edit or lower).** Then rotating a parent's managers never rotates a child (Q8b). Nested
  admin across drawers is not used: it would let an ex-parent-admin reach into every child forever, even after the parent
  rotates (Q8).
- **Mechanism.** The child's **Links** role (made when the drawer is first included) is an Edit member of the child's
  Drawer node, added by an owner. The child's member manager adds the parent's Drawer node (or a parent role) as a member
  of Links at the link level. Parent members reach child docs at min(their level, link level); the child's manager cuts
  the link alone (Q9). Inclusion is authorised from the child's side; the parent records it in its metadata.
- **Sharing membership across drawers** goes through the same mechanism: the child admits the parent's members.
- **Managing many drawers**: per-drawer admin memberships. Removal rotates each drawer's roles either way; nesting only
  saves the grants when adding.
- **Sponsorship (amends ADR 005).** Each drawer grants its relays directly (the relay's key links nothing). The
  "drawer of drawers" is encrypted content, never an authority edge: as one it would put a user's sponsorship roster in
  every realm's closure and link their realms.

### 7. People, devices and the keyring

- **Grant the person.** Every grant names a realm proxy group, never a device.
- **The realm proxy group is a Keyline Steward.** Its key is kept in the keyring and signs device additions; devices are
  Edit members of the group, never Admin. Losing a device: the group's key revokes it, the lost device can revoke
  nothing, and nothing in any drawer rotates (Q15). (Making devices Admin members of the group would force a new group on
  every lost device, Q13.)
- **Admin acts need the keyring.** Devices act alone, offline, up to Edit. Admitting members, rotating, de-listing and
  durable device additions are signed with the group's key. A separate admin key would buy nothing.
- **The keyring.** Default: on the relay, encrypted under a recovery key the user keeps in their password manager
  (AT Proto / Matrix-like: lose every device, recover from the key). A local-first keyring, built on Keyline itself, is
  an opt-in path whose user is responsible for it. Web nodes keep no keyring. An "admin-capable device" that caches the
  keyring is a later option. The keyring's design stays separate from the drawer's.
- **Offline.** A device can add a device alone (provisional, hanging off it at Edit) and upgrade it when the keyring is
  reachable. A new realm minted offline keeps its group key on the device until it reaches the keyring; a local-first
  keyring lets it move to another device before the first one dies.
- **Separate keys per realm** for devices and groups (ADR 067 §2), for metadata privacy.
- **Rotating a realm proxy group** happens only on keyring compromise. Other people must re-admit the new group in each
  drawer, which needs them online; Keyline has no in-place key rotation, only fresh keys and re-grants.

### 8. Invites (ADR 067 §3, made concrete)

- **The ticket** carries where to connect, pointers to the drawer's metadata, and a fresh **front key** (a single-use
  invite principal, never admin).
- **Redeeming**: the invitee uses the front key to add their realm proxy group to the front node.
- **Admitting** is a separate, explicit step: a member manager grants that group **directly** into Members. The front
  node has no standing in the drawer, so nothing routes through it; a leaked front key lets someone ask, never enter.
  Extra gates (a signed DID claim) fit between redeem and admit.
- Front keys may be kept in an admin-only metadata doc, so any member manager can mint and process tickets.

### 9. Document kinds and drawer policy

Each drawer has a policy saying which kinds it accepts; there is no single standard:

| Kind | Shape | Survives | Who can pull it | User language |
|---|---|---|---|---|
| Owned | rooted in the Drawer node | everyone | nobody; curators de-list | "Owned by this drawer"; join by branching into the drawer |
| Shared by its owner | supply from the owner's own realm | the owner leaving the drawer | the owner, any time | "Shared by Bob" |
| Re-shared | supply riding standing in another drawer | as long as that standing | the sharer | "From Family, shared by Bob" |
| Included drawer | Links membership | per the link | the child's managers | "Includes Archive" |

A drawer that must not lose docs when people leave (a wiki corpus, a company drawer) accepts owned docs only.

### 10. Later: owner compromise, compaction

Recorded so the design does not paint itself into a corner; not built now.

- **Owner compromise ends the drawer.** The attacker can revoke the real owners back (mutual assured destruction in the
  root role). The playbook is a new drawer: owned docs are branched into it (new ids, fresh CGKA), shared docs are
  re-supplied by those with their own route. Relays keep serving the old drawer's ciphertext; secrecy of new content
  comes from removing the attacker's devices from each doc's CGKA.
- **Docs in two drawers.** The supply into the second drawer rides the adder's own group, so the adder cuts it when the
  first drawer is abandoned (the attacker stops receiving updates), then adds the branch to the second drawer.
- **Compaction** (real removal of de-listed owned docs, rotating de-listings) needs a kept or threshold key; see the
  alternatives.

## Alternatives considered

| Alternative | Why not |
|---|---|
| Naive graph-as-roster | strangers can supply or root docs into the drawer (Q7) |
| Keep the Automerge roster as source of truth | two stores and non-atomic writes; replaced by the signer-standing listing |
| A kept Drawer private key (Steward at drawer level) | makes rotation one actor's job and allows compaction (Q10b, Q11), but keys that move between users must be rotatable and an identity key cannot be |
| Threshold (FROST Ed25519) drawer key with share refresh | keeps the public key while removing a shareholder; durable owner removal and compaction. Deferred: needs threshold signing in big_hive |
| No Owners role (Members as the root role) | Members could never rotate; a removed manager could never be shut out |
| A removal list in an Automerge datum | the Delisted node keeps Keyline the only store |
| Readers / Writers / Relays as separate content roles | one Members role with levels; Relays kept separate for its different portfolio |
| Per-entry caretaker nodes so admins can pull single entries from the graph | O(entries) rotation on admin removal |
| Nested managers across drawers, nested parent admins | rotation cascades into every child (Q8) |
| Devices as Admin members of the realm proxy group | a lost device forces a new group (Q13) |
| Granting devices, or admin to devices only | users grant people, not phones |
| "Drawer of drawers" sponsorship as an authority edge | links a user's realms in every closure |
| Self-doc drawers (the doc is the drawer) | cannot grow in place; a small drawer does the job |
| Keyline adoption certificates, durable delegations | rejected upstream (`alternatives.md`); persistence comes from re-granting by live authority |
| Prekey invitations; a public front group that auto-delegates | linkable (ADR 067); the front group must have no standing |

## Consequences

- big_cabinet's drawer layer is rewritten on big_hive: no roster datum, no groups as ADR 019 defined them; drawer
  creation mints the Drawer, Owners and needed roles; the listing is a query over big_hive's standing evaluation.
- big_hive needs a membership batch committed in one plan transaction (rotation), and standing queries cheap enough
  for listings.
- The descriptor gains a role map and a document-kind policy.
- The XRPC listing surface replaces roster reads.

## Open items

1. Probe and pin the descriptor discovery edge and offline drawer creation (in the scenario suite).
2. Names for the admin classes in the UI.
3. Metadata managers, once metadata docs are defined beyond the descriptor.
4. Compaction and owner-compromise flows (section 10), and the threshold key.
5. Keyline has no in-place key rotation beyond fresh keys and re-grants: confirm nothing more exists upstream.
