# Drawers on Keyline: design ledger

Status: working ledger for the drawer redesign on Keyline (nodules lane, operator sessions of 2026-12-01). It records
every decision, every open point and every alternative dropped, with the reason. The ADR is written from it.
Companion: `drawers-on-keyline-explainer.md`. Evidence: the probes in `~/scratch/nodules-drawer-design/drawer_probe.rs`
(16 scenarios on Keyline's own evaluator, the conformance harness of `dman-os/keyhive` at `25a3de4`); the diagrams in
the "Keyline Vocabulary" artifact (`https://claude.ai/artifact/PdXxHwfF8b74D2j8bLY2n8`), sources in
`~/scratch/nodules-drawer-design/rain/`.
Owner: the nodules lane
Updated: 2026-12-03
Scope: drawers on Keyline; the evidence behind the ADR of that name

## 1. Vocabulary (strict; use these words)

Keyline's own terms (`design/keyline/README.md`, `patterns.md`):

- **Node**: any key. Documents, people, devices and roles are all nodes; nothing marks a key's kind.
- **Delegation**: `{issuer, audience, subject, power}`, signed by the issuer. Drawn issuer → audience; the subject is
  what the power is about. Powers: `relay < read < edit < admin`.
- **Standing**: a key's effective power over a subject, computed from every live route.
- **Root edge**: the subject's own key granting power over itself, once, at creation, to its **root role**.
- **Role**: a node others hold memberships in. **Creation edge**: a new role's key making its first admins; the key is
  then discarded and the role never signs again.
- **Supply**: a delegation to a role about another subject (`{issuer: Dan, audience: Members, subject: Doc}`). How a
  doc gets into a role.
- **Membership**: a delegation whose subject is the role (`{audience: Alice, subject: Members}`). After the creation
  edges, a membership is signed by an existing Admin member with their own key. A membership carries a level.
- **Transit member**: an Edit/Read/Relay member; uses what the role reaches, never manages it. **Admin member**:
  manages the role's roster.
- **Late binding**: a delegation is live only while its issuer has standing over its subject; it dies implicitly
  when the issuer loses standing and revives if they regain it.
- **Admin reach**: every node a key ever held Admin over (directly or through roles), computed ignoring revocations.
  Only grows. An ex-admin keeps deny-only revocation power over it (**the ex-admin sharp edge**).
- **Rotation**: mint a successor role, re-supply it, re-add the survivors, retire the old one. Escapes an ex-admin
  only if the role held at most Edit over what it reaches.
- **Flat / nested**: a role is flat when its Admin members are individuals, nested when one is a role.
- **Closure(S)**: S, every key that ever had standing over S, every certificate about those keys, revocations naming
  them. What a replica of S holds and a relay of S learns.
- **Steward (Keyline pattern)**: a permanent key many docs root in, kept cold; **Officers** are a role the steward
  makes an Edit member and replaces by rotation.
- **Pinning**, **caretaker**: see patterns.md.

Ours:

- **Drawer node**: the drawer's identity is this node's key. Docs the drawer owns are rooted in it at Edit.
- **Owned doc**: rooted in the Drawer node at creation (the operator's "root supply"). An existing doc enters an
  owned-only drawer by **branching into the drawer** (a new doc id rooted there).
- **Shared doc**: supplied into the drawer's **Shared** node from outside: *shared by its owner* (supply from the
  owner's own realm) or *re-shared* (supply riding the sharer's standing in another drawer; "From Family, shared by
  Bob", like Slack shared channels).
- **Included drawer** (child): reached through a parent/child link (section 6).
- **Owners**: the root role of a drawer. Append-only.
- **Members**: the one participant role; each membership carries its level (Read, Edit).
- **Relays**: the relay role (Relay over content, Read over metadata).
- **Links**: a child drawer's role through which parents include it.
- **Delisted**: a node current admins delegate a doc to, to hide it from the listing.
- **Meta**: metadata docs are supplied/rooted for relay-readable metadata; **Sensitive** for metadata relays must not
  read.
- **Realm proxy group**: a person's identity in one realm (metadata privacy: separate keys per realm). **Realm proxy
  device**: a device key used in that realm (devices are per realm too). Name chosen by the operator; "persona" and
  "realm individual" were rejected ("individual" is Keyhive's word for device-like keys).
- **Keyring**: where the realm proxy group's private key lives (section 7).
- **Listing**: which docs count as the drawer's entries (section 4).

## 2. Keyline facts that constrain every design (probed)

| Probe | Fact |
|---|---|
| Q1 | A supply of a doc the adder owns survives the adder's removal from the drawer (it rides their standing over the doc, not the drawer). Only the adder can pull it; once pulled, nobody can re-add it unless they have their own route. |
| Q2 / Q2b | A supply of a doc the adder reaches through another drawer dies with that standing; a re-supply by someone whose only route was that supply dies too (least fixed point). It survives only if the re-signer has independent standing. |
| Q4 | A doc rooted in the Drawer node at Edit outlives its creator; nobody holds Admin over it; nobody (not the drawer's admin, not the creator) can revoke its root edge. |
| Q6 | A child linked at Admin conveys only the parent's transit level (Edit). |
| Q7 | A stranger can root a brand-new doc into our Drawer node and our members reach it: "who may add" must be a listing rule, not graph liveness. |
| Q8 / Q8b | Nested (a parent's admin role is Admin inside the child): an ex-parent-admin keeps the child in reach even after the parent rotates. Flat (transit link): the ex-parent-admin's revocations are inert. |
| Q9 | A child-side Links role lets the child's admin include a parent and cut the link alone; parent members get min(their level, link level). |
| Q10 / Q10b / Q11 | A regular admin cannot rotate a role alone (their grant to the successor rides the old role). A kept Drawer key makes rotation durable and allows compaction (real removal of a de-listed owned doc). The kept key was rejected (section 9). |
| Q12 | The standard drawer with an append-only Owners role: an owner rotates a participant role alone, durably. |
| Q13 | If devices are Admin members of a realm proxy group that administers drawer roles, a lost device keeps the group (and every role it administers) in reach; rotating the roles with the same group does not help; only a new group escapes. |
| Q14 | One Members role carries each member's level; Relays read Meta at Read while holding only Relay on content. |
| Q15 | Steward-style realm proxy (key kept in the keyring, devices are Edit members): losing a device rotates nothing; the lost device can revoke nothing; devices alone act at Edit; Admin acts are signed with the proxy key. |

Keyline's own documentation for the top of a hierarchy (README "The Root Role is Append-Only", "Mutual Assured
Destruction in the Root Role"): rotation works at every layer except the root role; keep the root role minimal (one
key per human owner, or just the creator); do all churn in second-layer roles; a retained (threshold-split) subject key
is the only way to rotate the top.

## 3. The standard drawer (proposal v2, decided shape unless noted)

- **Drawer node**: identity; owned docs rooted in it at Edit. Its creation edges: `Drawer → Owners` (Edit, the root
  role) and a reverse edge marking the descriptor (section 5).
- **Owners**: root role, Edit member of Drawer, append-only. Owners add and rotate every role below; because Owners
  never rotates, their grants stay grounded (Q12).
- **Members**: one role, added by an owner into Drawer (Edit) and Meta (Read). Levels per membership (Q14). Admin
  members of Members are the **member managers**.
- **Relays**: own role (Relay on Drawer, Read on Meta). Admin: an owner.
- **Shared**: made on demand when the drawer first accepts docs it does not own; Shared's creation edge makes the
  Drawer node a member, so everyone in the drawer reaches shared docs.
- **Meta / Sensitive**: metadata docs (all metadata docs are supplied/rooted to the drawer's metadata node; sharing
  metadata docs across drawers is not supported until a use case appears). Owners write metadata for now.
- **Links**: made on demand when the drawer is first included somewhere (section 6).
- **Delisted**: section 4.
- Roles appear only when a drawer needs them ("roles as needed"); the mapping "this key is the Members role" lives in
  the drawer's metadata (roles are not typed in Keyline).

### Admin classes (open: naming and the exact hierarchy)

Operator: classes nest, so a drawer creates only the top class it needs and gets the ones below by encapsulation:

- **Owners** (root role) ⊇ **member managers** (Admin members of Members: invite and remove people) ⊇ **content
  managers / curators** (whose additions and de-listings count in the listing) ⊇ Members (Read/Edit).
- A content-only drawer (e.g. a DM chat where removal is not offered) creates a curator class but no member managers.
- **Metadata managers**: deferred until metadata docs are defined beyond the descriptor; if metadata becomes a
  programmable layer, a class separate from Owners may be needed.
- Open: how curators are expressed in the graph (a Curators role whose membership the listing rule checks, versus
  "member managers and owners curate").

## 4. The listing (replaces the Automerge roster)

Decided direction: the roster is derived from the graph using the **current standing of the signer**, not stored in
Automerge. ADR 019's rejection ("a grant is not an entry", wiki: non-participants can write delegations to the
collection group) covered only the naive graph-as-roster; the signer-standing filter answers it. Rotation after admin
removal is what makes it sound (without rotation an ex-admin could grief the roster by revoking current
contributors' memberships).

- **Entries** = shared docs supplied into Shared by a signer who currently stands as a contributor/curator, plus owned
  docs (rooted in Drawer) attested by a current contributor (Q7: anyone can root a doc into the Drawer node), minus docs
  with a live de-listing by a current curator.
- **De-listing**: a current curator delegates the doc to the **Delisted** node (operator's idea; keeps Keyline the only
  roster store). De-listing hides; access remains (members still reach an owned doc). Real removal of an owned doc
  needs compaction, which needs a kept key (dropped), so for owned docs de-listing is final unless the doc is deleted
  at the content layer.
- **When a curator is removed**: their de-listings and attestations lapse; survivors re-sign the ones worth keeping
  (Keyline's succession discipline). Operator: when an admin is removed, re-supply every delegation they supplied
  (works for owned docs: every member has an independent route; for shared docs only where the re-signer has one).
- **What a removed admin sees**: the Drawer node never rotates (only participant roles do), so their node still
  recognises its own supplies into that drawer from its cached descriptor and can offer "you still share N docs into
  Work, which you left; withdraw?". It cannot read new metadata.
- **Privacy**: a doc's closure includes every key with standing over it, so a doc shared into a drawer exposes the
  drawer's role and member keys (not names) to everyone holding the doc's closure.
- **Open**: the full list of properties the Automerge roster had (ADR 019, FDR 001: ordering, requested access,
  pending vs effective, interrupted-operation visibility, public indices, sharding) and how each is kept or dropped.
  The ADR must not lose any.

## 5. Metadata discovery

The drawer id is the Drawer node's key; metadata lives in separate docs (relays read them, content they do not). To
find the descriptor from the drawer id: a **reverse delegation** for semantic marking (operator), e.g. a creation edge
`{Drawer → Descriptor, subject: Drawer, power: Relay}`: harmless (conveys ciphertext only) and it puts the descriptor in
the drawer's closure. Not yet probed.

Relay-readable metadata after the roster is gone: the descriptor (policy, roles map, links), anchors (ADR 056), the
ciphertext blob inventory meta doc. Sensitive metadata: its own node, Members read, Relays do not.

Relay-indexable content (an app wants a relay to index some docs in clear): a child drawer where the relay holds Read,
under a parent where it holds Relay. One content role per drawer; partitions are child drawers.

## 6. Parents and children

- Links are transit (Edit or lower): then rotating a parent's managers never rotates any child (Q8b). Nesting across
  drawers is not required.
- Mechanism: the child's **Links** role (made on demand) is an Edit member of the child's Drawer node; the child's
  admin adds the parent's node as a member of Links at the link level. Parent members reach child docs at
  min(their level, link level); the child's admin can cut the link alone (Q9). Inclusion is authorised from the child's
  side; the parent's listing records it. A Links rotation costs O(inclusions).
- Managers of many drawers: either per-drawer admin memberships (flat) or a nested Managers role. Removal costs the
  same (every drawer's role rotates); adding is cheaper nested; nested requires rotating Managers on every removal.
  Operator leaning: no nesting for cross-role relationships.
- Sharing membership lists across drawers: through parent/child (the child admits the parent's members via Links).
- The sponsorship "drawer of drawers" is not an authority edge (it would link a user's realms in every closure);
  each drawer grants its relays directly.

## 7. People, devices, keyring

- **Grant the person, never a device.** Every grant names the realm proxy group.
- **Realm proxy group = Keyline Steward** (this is the original operator design: a realm key in a shared keyring that
  signs device additions only; the persona diagram that made devices Admin members was a wrong turn). Devices are Edit
  members of the group. Losing a device: the group's key revokes it; nothing in any drawer rotates (Q15).
- Devices act alone, offline, up to Edit. Admin acts (admitting members, rotating, de-listing, durable device
  additions) are signed with the group's key, so the keyring is in the critical path for admin acts only. A separate
  admin key buys nothing (same keyring).
- **Keyring**: default on the relay, encrypted under a recovery key the user keeps in their password manager
  (AT Proto / Matrix-like: lose every device, recover from the key). Local-first keyring is an opt-in path; whoever uses
  it is responsible for it. Web nodes keep no keyring. "Admin-capable device" (a device that caches the keyring for
  offline admin) is a later option. Keyring design stays separate from drawer design.
- **Offline**: a device can add a device alone (the new one hangs off it at Edit, provisional) and upgrade it when the
  keyring is reachable. Creating a drawer offline works: minting the Drawer and Owners keys needs no keyring; grants a
  device signs are provisional (ride the device) until the group's key re-signs them. Open: confirm by probe.
- **Rotating the realm proxy group** is needed only when the keyring is compromised. It requires other people to
  re-admit the new group in every drawer (O(drawers)); owner seats cannot be moved (append-only root role).

## 8. Rotation catalogue

| Event | Changes | Rotates | Cost |
|---|---|---|---|
| Add a member | one membership by a member manager | nothing | 1 cert |
| Remove a plain member | one revocation | nothing; their attestations lapse | 1 cert |
| Remove a member manager | owner mints Members′, adds it to Drawer and Meta; a remaining manager re-adds every member at their level; owner revokes her grants of the old Members | Members | O(members + their de-listings) |
| Remove an owner | revoked, not durable | nothing can | escape = new drawer |
| Add a role | owner mints and grants | nothing | few certs |
| Add a doc | owned: root edge + attestation; shared: supply | nothing | 1-2 certs |
| Lose a device | group key revokes it | nothing | 1 cert |
| Keyring compromised | new realm proxy group | everything that group administered; owner seats impossible | O(drawers); owner seats: new drawer |
| Owner compromise | other owners revoke the seat (deny-only power remains) | escape = new drawer | owned docs must be branched; shared docs re-supplied by those with their own route |

Open: Keyhive/Keyline has no individual-key rotation beyond "fresh-key discipline" (re-add under a new key, explicitly
revoke the old key's certificates); confirm there is nothing more upstream.

### Rotation costs, precisely (2026-12-01, later)

- Rotation never touches documents. Docs are rooted or supplied at Edit and nobody holds Admin over a doc or over the
  Drawer node, so no rotation re-roots or re-supplies a doc. Only rosters are re-issued.
- Only Admin members cost a rotation. **Curators are transit (Edit) members of Curators**: the listing checks standing
  in Curators, which Edit gives; removing a curator is one revocation (their attestations and de-listings lapse and
  survivors re-sign the ones worth keeping).
- Removing a member manager rotates the rosters in their reach: MemberManagers (if a role), Members, Curators:
  O(managers + members + curators) certificates, all signed by the rotator. Members need not act: everything they
  issued re-grounds by late binding once they are re-added.
- CGKA (per-document encryption) is outside Keyline and only moves for people who lose read: their devices' leaves are
  removed from each doc they could read, O(docs × log n). A role rotation that keeps the same readers changes no CGKA.
- Cheaper option if a drawer has many members and churning managers: partition management (each manager administers
  their own cohort role, an Edit member of Members); removing a manager rotates only their cohort, at the cost that only
  owners can act across cohorts. Not proposed as the default.

### Owner compromise and multi-drawer docs (operator reasoning, for the ADR; building it is later)

- Owner compromise ends the drawer (mutual assured destruction is open to the attacker). The playbook is a new drawer:
  owned docs are **branched** into it (new ids, fresh CGKA), shared docs are re-supplied by those with their own route.
- A doc in two drawers: the supply into the second drawer rides the adder's own realm proxy group. When the first
  drawer is abandoned for owner compromise, the adder cuts their supply into the second drawer (they issued it, so the
  revocation is total): the attacker stops receiving updates (and nobody can update the old doc), then the adder adds
  the branch to the second drawer. Messy but complete.
- Relays keep serving the old drawer's ciphertext; secrecy of new content comes from CGKA removal, not from relays.
- Compaction (and rotating de-listings as part of it) is a later discussion, with a few lines in the ADR.

### Keyring, offline realms

- A local-first keyring (built on Keyline itself) is still wanted: a realm minted offline can be copied to another
  device before the first one dies. Default stays the relay keyring under a recovery key.

### Operator decisions and automata's critique (2026-12-01, evening)

- Decisions: local actors stay on cabinet capabilities (no Keyline); node-local drawers are dropped (metadata leak);
  rotation waits for big_hive's batch API (no N-op fallback); child inclusion needs no admission step (the includer's
  standing in the child; Links optional); no back-compat anywhere; the drawer id is its own node-key type; cabinet's
  incremental workers move onto big_automata's kits; crash safety across services (#240, which is a cabinet-ledger vs
  big_nodule window, not a keyhive grant) waits for wflow; webnode speed first, keep the rest on the ledger.
- Meta docs (what remains: the blob inventories) are created with the drawer by its founder; deterministic derived ids
  were rejected (they would keep a signing key recomputable forever).
- Keyring: this lane designs it (local-first on Keyline, offline, split-tolerant, relay-served as ciphertext; per-realm
  KEKs wrapped by the recovery key; web nodes unlock per act).
- Automata's critique (`~/swarm/automata-critique-adr073.md`): model kept. Folded into ADR 073: four cost columns
  (certs, reach rows, live recompute, CGKA); a lost device is one CGKA remove per doc of the realm; reach rows are
  O(M × D) per role generation and never reclaimed, so a v1 scale target (~100 members, ~10k docs, pending the census)
  and cohorts as the default above ~100; an ingest gate against grounded junk (Q7 amplifies at every replica); the fork
  must allow founding with explicit Edit root edges and no implicit creator Admin (it hardcodes Admin today; founding
  keys are discarded); rotation is one keyhive batch signed by one owner; `retain_others` adoption semantics; the
  descriptor id travels with the drawer id (reverse edge only as fallback); a lapsed-entry projection and curator
  handoff; shared docs pull the roster into the doc's closure (big_hive's sync filter needs a fix for non-member
  holders); `keyline_sqlite` has no browser build yet.

### Operator notes, 2026-12-02 (deferred items unless noted)

- **Reach table vs traversal; a graph database.** `keyline_sqlite` materializes reach (a precomputed closure: standing
  is a lookup, at O(M × D) permanent rows). On-demand traversal trades storage for per-query cost. Evaluate an embedded
  graph database (operator recalls "LadybugDB", a Kùzu successor; to verify) including whether it has a
  replication/streaming story and runs in a browser. Later.
- **`retain_others` becomes richer semantics, not a flag.** What a revocation keeps (adopt the removed member's
  memberships under the revoker, adopt nothing, adopt per class) should be named policies matching the rotation rows.
- **"After removal, never worry about them again."** A removed member can always revoke what they *issued* (issuer
  revocation is total and permanent). The fix is Keyline's: on removal, everything they issued that should survive is
  re-issued under someone else's signature (adoption / re-roster), so their later revocations hit nothing live. What
  they keep is legitimately theirs: supplies of docs they own, and re-shares that rode their own standing anyway.
- **Recovery for adversarial hosts (direction).** The relay holds no special power. The recovery secret is a private key
  plus a pointer to the keyring drawer: the user signs a delegation with it, the relay serves that drawer's ciphertext,
  the user decrypts locally. A password path for normal users can use OPAQUE-style login (the host never learns or can
  brute-force the password). The relay is a paid service relationship, not default SaaS; everything stays local-first
  and works without it. Belongs in the keyring design doc.
- **Vocabulary: "front-door invite"** = the ticket with a front key (identity-level, ADR 067 §3). **"Member grant"** = a
  Keyline membership signed by a member. Plain (Edit) members *can* grant at or below their level, riding their own
  standing (the scenario suite pins it).
- **Decided default: only member managers (and owners) add people.** Grants by plain members are **provisional**.
- **Later (next week): identities and promotion.** The UI needs "who is in this drawer" as identities (DIDs), not
  devices. Proposal: one identity document per person, written only by that person, naming their realm proxy groups
  and linking a DID; member managers watch new grants, and when an identity document names a newly granted realm proxy
  group, they **promote** the transitive grant to a proper membership, recording who invited whom and who promoted
  (lobste.rs-style invite tree in metadata, not in the authority graph). Write access can be restricted; read access
  cannot be cryptographically prevented once granted (data can be copied), and writers can always delegate write.
- **Devices inviting offline** (provisional, riding the device) get a **healing step** once the keyring is reachable
  (the realm proxy group re-signs, flattening the chain).
- **Front-door invites must work fully offline** for the inviter and invitee (ticket local, front key self-add), with
  admission by a manager when online or provisionally by a device. The current design allows it.

### Which realm acts on a document (operator, 2026-12-02; proposal for the tie-breaks)

- The cabinet does not take an identity per API call; it resolves the acting realm from the document, and the actor is
  that realm's device individual.
- Resolution: a doc rooted in one of our realm proxies -> that realm. A doc in a drawer -> the realm proxy we hold
  standing in that drawer through. Another person's doc -> the realm of ours through which that person (their drawer
  or share) reaches us. Built as a doc -> realm index (datum-set style) once realm proxies exist; until then a resolver
  seam returns the node's single individual.
- **Tie-break proposal (a doc reachable through two of our realms):**
  1. **Context first.** A request made inside a realm's context (the user is in that drawer's view, a nodule serving
     that drawer) acts as that realm, even if another realm holds more standing. Acting through realm B on a doc
     reached via realm A would link A and B for anyone holding the doc's closure, so we never cross realms silently.
  2. Without context (background workers): the realm with the highest standing over the doc; then the realm whose
     standing is oldest (first membership certificate); then the lowest realm id, so every node decides the same way.
  3. A background act that would need Admin and finds it only through a realm other than the context's is refused and
     surfaced, not silently performed through the other realm.

### Protocol review outcomes (operator, 2026-12-02)

- **No realm ids yet: the drawer is the realm.** Placement stays `drawer <id>`. Each realm gets a **default drawer**
  for loose docs; nothing wrong with that.
- The node-local drawers that go are exactly those that link things across realms: `present` (every doc on this node),
  `originated` (every doc this node created), `known-drawers` (every drawer it knows), `config` (node-wide config).
  Their contents become node-local state outside the graph or move into per-realm default drawers.
- **Single-document drawers stay** (a drawer holding one doc). Only the "the doc is the drawer" layout goes, so the
  `layout` field of `CreateDrawer` goes.
- **Inviting is multi-step and multi-tier** and is rebuilt with the identity work: a new service resolves a DID to the
  user's realm proxy group; `InvitePrincipal` / `RevokePrincipal` become an advanced, low-level API that apps are not
  expected to use.
- Remaining protocol changes (AddDoc split owned/shared, RemoveDoc -> de-list, include/cut for children, DrawerView kinds
  and lapsed entries, roles management and rotation, hive errors) belong to the drawer layers after the port.

### Node-wide identity today (survey, 2026-12-02)

One seed is the node's iroh endpoint key AND its keyhive individual (`big_node/peers.rs` "One node key"); it is also
the cabinet's `node_issuer` (capability issuer and Automerge actor), big_blobs' verifying key (admission, workers),
the peer key drawer discovery and `Principal::Peer` grants use, the secrets-store key name, and the `node_id` in
tickets, `getNodeInfo` and ADR 056 drawer anchors.
- Stays node-wide: the operator's root capability and local actors' capabilities (never on the graph), the secrets
  store, local bookkeeping (known drawers, mirror policy).
- Must become per realm, or realms are linkable: the network endpoint (C35: one endpoint per contactable identity),
  the keyhive identity, doc and blob attribution (the port's acting-individual seam), grants (realm proxy groups).
- **Endpoints (operator, 2026-12-02):** a connection's identity is its subduction handshake, signed as the
  individual, not the iroh public key. So start with **one iroh endpoint shared by all of a node's individuals**; each
  connection proves its individual in the handshake. The residual cost is network-level linkability (relays and
  observers see one address for all of a node's realms). **C64 (what one more endpoint costs) is ours, later, as an
  optimization**; per-individual endpoints (C35's full shape) follow if it is cheap.
- **Rule: drawer anchors never name a per-node key.** An anchor listing this node's id in every drawer would link the
  user's realms; anchors name relays (mothers, whose keys are shared by many users) or per-realm endpoints.

## 9. Alternatives considered and dropped

| Alternative | Why dropped |
|---|---|
| Naive graph-as-roster | strangers can supply/root docs into the drawer (ADR 019, Q7) |
| Automerge roster as the source of truth | two stores, non-atomic writes (ADR 019's grant-first/entry-first ordering); replaced by signer-standing listing |
| Kept Drawer private key (Keyline Steward at drawer level) | keys that move between users must be rotatable and an identity key cannot be; operator rejected |
| Threshold (FROST Ed25519) drawer key with share refresh | keeps the public key while removing a shareholder; deferred: needs threshold signing in big_hive; a later option for drawers that need durable owner removal |
| Removal list in an Automerge datum | replaced by the Delisted node (Keyline stays the only roster store) |
| Readers/Writers/Relays as separate content roles | one Members role with per-membership levels (Q14); Relays stays separate (different portfolio) |
| Per-entry caretaker nodes for admin removal of single entries | O(entries) rotation on admin removal |
| Nested managers across drawers | rotation cascades into every child (Q8) |
| Devices as Admin members of the realm proxy group | a lost device forces a new group (Q13) |
| Granting devices directly / admin to devices only | the operator does not want users granting devices; identity is the person |
| "Drawer of drawers" sponsorship authority edge | links a user's realms in every closure |
| Adoption certificate, durable delegations (Keyline alternatives.md) | rejected upstream; persistence comes from re-granting by live authority |

## 10. Open items

1. Admin class names and how curators are expressed (section 3).
2. Every property of the Automerge roster accounted for (section 4).
3. Descriptor discovery edge: probe it (section 5).
4. Offline drawer creation and provisional grants: probe them (section 7).
5. Owner compromise and realm-proxy rotation flows end to end.
6. Invites (operator's design): a ticket carries where to connect, drawer metadata pointers and a fresh **front key**;
   redeeming = the invitee uses the front key to add their realm proxy group to the front node; admitting = a member
   manager grants that group directly into Members (front has no standing in the drawer, so a leaked front key lets
   someone ask, never enter). Front keys may be kept in an admin-only doc. Extra gates (signed DID claims) fit between
   redeem and admit. Supersedes the "public front group" of `identity-drawer-grants.md`.
7. big_hive: can a rotation commit as one transaction (operator requirement: whoever revokes does the whole rotation)?
   Ask automata (C41 facade).
8. Scenario suite on big_hive (every row of sections 2, 4, 6, 7, 8 as a test) and the ADR amending 019, 022, 005, 026.

## Settled by the manager, 2026-12-02 (operator away; operator answers in brackets)

- [operator] mbx mount stays manual on alpha; mbx stays 48 GiB; wasm_rt starts now stacked on #467; nothing merges until
  the operator reviews.
- Port order stays 2a → 2c (2b skipped). ADR 073 layers start on top of the port branch, not on main.
- Layer 3 (types) starts now in parallel with 2c: `DrawerId` is the drawer's node key (a keyhive group id), the descriptor
  carries the role map (Owners, Members, Relays, Shared, Meta/Sensitive, Links, Delisted) and the doc-kind policy; one
  default drawer per realm, no realm ids (the drawer is the realm).
- Open item 2 (admin class names in UI): "Owners", "Member managers", "Members". Revisit with design.
- Open items 1, 6, 7: the listing worker (layer 5) waits on automata's facade reads (`standing`, `delegations_about`,
  `supplies_into`, `certificates_after`), the census and the ingest gate; asked again 2026-12-02. Layers 3, 4, 6, 7 do not
  wait on them.
- Open items 3, 4, 5, 8, 9 stay deferred (identity/keyring/compaction work), not on the critical path.

## Deltas found while building layers 3 to 7 (nodules, 2026-12-02)

Where the built drawer (`big_cabinet::drawer::{found, members, listing, host}`, PRs #471, #472, #474) differs from the
ADR as drawn. Each was pinned by a test on a real hive.

- **Shared and Delisted are founded with the drawer, not on first use** (ADR section 2 says Shared is made when the
  drawer first accepts a doc it does not own). Only an owner can write the descriptor that names a new role, and the
  descriptor is how members find a role; a plain member adding a shared doc is not an owner. Both are empty nodes
  (Shared rooted in the Drawer at Edit, Delisted at Read), so founding them costs two groups and nothing else. Sensitive
  is founded with the drawer too, with one empty document of its own; a drawer founded before that has none, and nothing
  adds it yet. Links stays on-demand and owner-minted.
- **Default-drawer tie-break is the lowest id for now** (decision of 2026-12-02: highest standing, then oldest standing,
  then lowest id). Every candidate is a drawer the individual owns, so the first key ties, and the listing records no
  per-signer certificate position for the second. When it does, "oldest standing" slots in before the id.
- **Curators read Meta** (founding and rotation), so a curator opens the descriptor without being a member. The ADR
  drew Meta read by Members and Relays only.
- **The descriptor discovery edge is a founder-signed membership, not a root.** A node signs only root edges inside its
  own founding, and a batch founds groups before documents, so the Drawer node cannot name the descriptor as a root
  audience. The edge (`descriptor` as a Relay member of the Drawer node) is signed by the founder in the same plan, and
  lapses if the founder leaves Owners. The primary path stays the `DrawerRef` (descriptor id travels with the drawer
  id).
- **The descriptor is rooted in Meta and in Owners.** Keyhive lets a document's history be started only by a root
  audience or an Admin of one; the founder administers Owners, not Meta.
- **Creation, rotation and the Links role are one plan** under reserved group identities (`BigHive::reserve_group`);
  the descriptor, or its rewrite, is an entry of the same plan.
- **Rotation copies no Admin entries**: Members' and Curators' rosters list the old MemberManagers as an Admin entry,
  and copying it hands the ex-manager the new roles. Rotation also re-grants Curators' Meta read and retires the old
  Curators from Meta.
- **The listing**: a doc is listed when a live delegation about it into the Drawer or Shared node is signed by someone
  who currently stands in Curators; owned docs additionally need their own root edge. Entries lapse (kept, with the last
  good signer and the certificate position) until dismissed. A curator losing standing over a doc through a group the
  drawer does not follow produces no hint the walker can map; `resync` repairs it.
- **`AddDoc` is one request**: no doc creates one rooted in the Drawer node (owned), an existing doc is supplied into
  Shared (shared). A plain member's add is not listed until a curator attests it.

### 2c decisions (manager, 2026-12-02, operator away)

- No node-local drawers. Per-realm data that lived in them (cartridge registry, nodule config) become docs of their own
  kinds (`cartridge.registry`, `nodule.config`) in the acting individual's default drawer. Node-wide, realm-independent
  settings (listeners, endpoint key, limits) live in the node's SQLite/config, never in drawers. `NodeDrawers` goes; node
  info reports the default `DrawerRef`.
- One shared `BigHive` per node; the acting individual is chosen per realm (`Acting::for_doc`). No hybrid with BigRepo.
- Interim endpoint: one iroh endpoint keyed as the node's single individual (what big_hive_iroh supports today), until
  big_hive_iroh's shared endpoint ("C35 target": own key, identity from the subduction handshake) exists; asked automata.
- ADR deltas accepted from the drawer lane: Shared and Delisted are founded with the drawer (a plain member can't write the
  descriptor, so "on first use" can't work); Curators read Meta; default-drawer tie-break is lowest id until per-signer
  standing times are recorded.

### Identity, settled against ADR 073 §7 (2026-12-02)

- Removed: two manager entries (a "node key" and a "device realm whose members are devices") that contradicted §7.
- Keys: a realm proxy group (Steward, key in the keyring = secret_utils_rs today) per person per realm; a realm proxy
  device key per device per realm (Edit member of the group). Grants and owner seats name groups, never devices; devices
  write and are attributed; admin acts are signed by the group key. The iroh endpoint key is transport only.
- #476 founded drawers with a device key in Owners; the realm-proxies lane (stack/node-138-realm-proxies) redoes it.
- Open (operator): a node's canonical identity (the operator floated using the device's key in the user's
  configuration/device-management realm).

### Realm proxies per direct grant (operator, 2026-12-02)

- At least one realm proxy (group G, steward key S in the keyring, device key D per device) per drawer you hold a
  **direct** grant on; founding a drawer counts. Proxies are never reused across directly granted drawers: if a
  parent/child link later goes away, a shared proxy would link the two.
- Access held only transitively (a child reached through a parent you are granted) uses the granting drawer's proxy.
- Being granted both a parent and its child directly gives two proxies; the identity work (later) links several
  proxies to one DID so members can corroborate they are the same person. Replaces "a family of drawers in one realm".
- Acting realm: the rule in "Which realm acts on a document" above (doc -> realm index, context-first tie-breaks), not
  ADR 066 §3's handle-scoped selection.
- G+S+D is how big_hive realizes the Steward (only registered individuals sign; a group's founding key is spent). A
  device key is never a document root.

### Parked: waiting on document progress (operator, 2026-12-03)

- Ordering is a property of the shared sedimentree (one tree per hive, same heads for every individual); what differs per
  individual is keys, i.e. how far that individual's Document machine has decrypted and applied the tree. The steward
  /device lag is the latter. The real fix is one Document machine per document with the individual as a per-call
  parameter (signer, keys, standing; operator considering it, in automata's ledger). Until then the drawer layer reads
  descriptors as the steward; `read_after(heads)` is cancelled.
- A general single-individual helper stays parked: `until_past(doc, key, V)` over PollDatums (wake on clock greater and
  heads different), plus write receipts returning the written datums' `DatumVersion`. Concurrent writers would need a
  "heads X descend from heads Y" read over the change graph.
- Invariant to design to (operator, 2026-12-03): a node's local individuals behave as perfectly connected peers. A
  committed change is readable at once by every local individual authorized over the document (both hold CGKA secrets
  in the same keyring); their views never differ except where access differs. Any lag is implementation, not protocol.

### Which calls carry a realm (operator, 2026-12-03)

- Only writes are realm-sensitive (signer, actor attestation, sealing are visible to remotes). For today every write
  method takes a mandatory `drawer` parameter; the write acts as that drawer's realm device (steward for admin acts) and
  is refused unless the handle reaches the drawer at write level and the doc is in (or being created into) it.
- Reads, polls and indexes carry no realm: one shared tree, pooled decryption, authorized through any local realm with
  standing; the datum-set index stays realm-free. Interest opens per anchor as the most senior local individual.
- Open (operator): mint N ocaps (one per realm) and make realms a wider concept, possibly with more layers of metadata
  privacy. Multi-realm handles exist today (nodule routines granted several drawers), which a one-realm-per-ocap rule
  would split.

### Implementation status (nodule lane, branch `stack/node-138-realm-proxies`, 2026-12-03)

- Built: realm proxies (G, S, D) per directly granted drawer, keys in the keyring and the public ids in the realm index
  (`big_cabinet_realms`, which also carries the drawer's descriptor, `realm_default` and standing); founding names the
  founder's G as the Owners admin; an invitee prepares admission (`drawers.prepareAdmission`) and the inviter admits the
  returned G, never an identity individual; `e2e::realms` exercises it on two nodes.
- Wire: the old node-local drawer protocol (`drawers.*` of ADRs 019/026: layouts, known-drawers, mirror policy) is
  deleted; the Keyline service took its namespace back, `org.example.daybook.drawers.*` (the interim `drawerHost.*`
  spelling is gone). `day drawers ls` / `members` read through it.
- Reads open as the senior local reader: `Acting::for_doc(hive, doc)` returns the local individual with the most power over
  the doc (lowest id among equals), and `None` when no local individual reads it. There is no fallback: a handler answers a
  clean access error, an interest or observe path skips the doc until it is admitted. The datum-set index is realm-free.
- Writes go through the drawer's realm device: `WriteDatums` and `MergeDoc` carry a mandatory `drawer`, `CreateDoc` and
  `BranchDoc` name it in their placement; the handle must reach the drawer at write level (or hold the doc-addressed write
  grant) and the policy must list the doc in it. The attribution certificate is issued per (actor, device) and signed by
  the device (`Realms::sign`); the gate still requires the issuer to equal the change's author key.
- Descriptor reads stay as the steward (the device/steward lag is the parked question above).
- Open (operator, NOT settled): `Acting::identity()` is the transport/authority identity (the seed-derived individual the
  network serves: subduction handshake signer, the contact card a peer is dialed with, the authority's node key). It founds
  no drawer and authors no doc under realms; whether it should exist at all, or be a device key of a device-management
  realm, is the open identity question above. Realm devices' cards reach an inviter because every local individual takes
  the cards a node receives.

## big_node e2e suites to port when Links/Sensitive land (nodule-e2e lane, 12-03)
- `src/big_node/e2e/blob_discovery/` (nested drawers: parent/child links, selections over nested inventories, transitive
  access through the parent's proxy, sensitive roots, relay-only grants): kept on disk outside the module tree, still on
  the deleted drawer protocol. Port when the descriptor's Links and the Sensitive role are built on Keyline.
- `src/big_node/e2e/blobs/metadata.rs` (the old `CreateMetaDoc` model: public and sensitive metadata docs): same, outside the
  module tree; port with Sensitive.
- Deleted for good (concept gone): root-scoped named inventories (`named_inventory_distribution_is_root_scoped_and_survives_restart`;
  its Sensitive-inventory half returns with Sensitive) and self-doc children (`self_doc_child_uses_containing_drawer_inventories`).
- Ported: `e2e::blobs` (service tests on the default drawer, `blobs/transfer.rs` = a member receives a blob a drawer document references).
