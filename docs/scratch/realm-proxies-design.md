# Realm proxies: design for review (no code written)

Status: Implemented on `stack/node-138-realm-proxies` (§1-§8 record the pre-implementation design and proposals; §6 records the operator simplification; §10 records what was built and open operator questions)
Owner: nodule / realm-proxies lane
Updated: 2026-12-03
Scope: Per-drawer realm proxy groups, steward/device keys and KEKs in the keyring, `Acting` resolution through the drawer listing, and the `org.example.daybook.drawers.*` protocol (ADR 066, ADR 067, ADR 073)

Branch `stack/node-138-realm-proxies`, off `stack/node-129-node-on-hive` (f17cc4c1c). Spec: ADR 073 sections 1 and 7 (+ ledger
sections 2 Q13/Q15 and 7, keyring and offline notes), ADR 066 sections 2-3, ADR 067 sections 2-3. Operator direction: the keyring
is `secrets_rs` as it is (native `SecretStore`; browser: PR #466 wrapped secrets).

## 0. Two facts about big_hive that shape the design (checked in the code)

1. **Only a registered individual signs.** Every verb is `by: IndividualId`; membership steps are signed by that individual's
   keyhive signer (`keyhive_driver/hive/ops.rs::batch`, `Embedder::seed(who)`). A reserved group key (`reserve_group`) signs only
   the group's own founding and is spent by the plan that commits (`cipher::ReservedKey`); nothing can later sign *as a founded
   group*.
2. **A membership's resource is a Document or a Group** (`Resource::{Doc, Group, Founded}`), never an individual. A device can
   therefore be an Edit member only of a keyhive *Group*.

ADR 073 section 7 says the group's own key is kept in the keyring and signs. With (1) and (2) that cannot be literal: the node a
device joins must be a Group (so it is a resource), and the key that signs must be an individual. So the realm proxy group is
realised as a pair, which together play the Steward (question Q1 asks the operator to confirm):

- **G** (the realm proxy group): a keyhive Group founded with the drawer, **the principal every grant, owner seat, member-manager
  seat and curator seat names**. Its reserved key is spent at founding and is never stored.
- **S** (the steward key, "the group key"): an ed25519 individual registered in the hive, the **root Admin member of G** (founding
  `Roots::Admins` with S as the plan's signer). Signs admin acts only. Seed in the keyring.
- **D** (the realm proxy device): an ed25519 individual registered in the hive, an **Edit member of G** (`batch.add(D, G, Edit)`,
  signed by S). Signs plain writes, attribution, actor certificates. Seed in the keyring.

Properties kept (ledger Q15): losing a device = S revokes D from G (one cert; nothing in any drawer rotates; D alone can revoke
nothing, it holds Edit). Keyring compromise = S leaked = new realm (new G, S, D), others re-admit (ADR 073 section 7 last bullet).
Grants never name S or D. Owners' seat is G (append-only root role, ADR 073 section 2).

## 1. Keys: what exists, where, who makes it, when

R = a realm = (for now) one drawer; its id is the Drawer node key, known before founding via `reserve_group`
(ADR 073 context + ledger "for now the drawer is the realm").

| Key | Per | Kind | Stored | Entry (service / name) | Created |
|---|---|---|---|---|---|
| Group G | realm | keyhive Group node | key spent; public id in node SQLite | none | in the drawer's founding plan (or a standalone group founding, when this node is invited into someone else's drawer: it founds its own realm for that drawer first) |
| Steward S | realm | ed25519 seed, hive individual | keyring | `big_node.realm` / `steward.<node>.<R hex>` | before the founding plan (random 32 bytes), written, then `register_individual(S)` |
| Device D | realm | ed25519 seed, hive individual | keyring | `big_node.realm` / `device.<node>.<R hex>` | same moment as S |
| KEK of S, of D | per individual | 32 bytes | keyring | `big_node.hive` / `kek.<node>.<individual hex>` | with the seed (ADR 067 section 2: each identity its own KEK; today one `kek.<node>`) |
| Endpoint key | node | iroh key | keyring | unchanged (`big_node.endpoint`) | unchanged; transport only, never an identity (ADR 066 section 2) |
| `identity_seed` | node | 32 bytes | keyring `seed.<node>` | unchanged | unchanged: names keyring entries before the database opens. Signs and authorizes nothing. |

A realm index (public ids only) in the node SQLite, `big_cabinet_realms(drawer, group, steward, device, created_at)`, replaces
`big_cabinet_drawer_known.individual`. It is how `Embedder::seed(who)` finds an individual's keyring entry (who -> realm ->
entry names) and how boot re-registers realms. A new migration (not blessed).

Not invented: no "device realm", no canonical node id. `identity_seed`/`node_id` keep only naming keyring entries.

## 2. Which key signs which operation, naming which principal

| Operation | Signer | Names | Justification |
|---|---|---|---|
| Found drawer (nodes, roles, memberships, descriptor, main inventory, discovery edge): one plan, `by = S` | S | Owners root Admin = **G** (`Roots::Explicit`), the rest as today; G founded in the same batch (reserved id), `add(D, G, Edit)` in the same batch | ADR 073 section 7 "Grant the person", "Admin acts need the keyring", section 2 Owners "creator's realm proxy group is the Admin member"; creating a drawer is an admin act. Needs keyring only for S, which the founder holds. |
| Add member / curator / member manager / relay, set level, remove | S of the acting realm (must be an owner/manager through G) | the invitee's **G'** (group), never a device | ADR 073 section 7 ("Admin acts... admitting members... signed with the group's key"), section 8 ("a member manager grants that group directly into Members") |
| Provisional invite by a plain member | D | invitee G' | Ledger section 3 default: plain members' grants are provisional; "devices act alone, offline, up to Edit"; healing step later re-signs with S (ledger operator notes 12-02) |
| Add device (durable) | S | D2 as Edit member of G | ADR 073 section 7 "durable device additions" |
| Add device offline (provisional) | D | D2 Edit, hangs off D | ADR 073 section 7 Offline; later healed by S (not built here) |
| Lose a device (revoke D2 from G) | S | D2 | ADR 073 section 7, ledger Q15; cost = CGKA removes per doc |
| Write a doc (datum, create a doc, supply into Shared) | D | (doc root: Drawer node Edit; D is an Edit member of G) | ADR 073 section 7 "devices act alone... up to Edit"; ADR 067 section 2 actors follow the identity |
| Create an owned doc | D (roots: Drawer node Edit and D itself as the history-starting root, as today) | | same |
| Attest (curator lists an owned/shared doc) | D, if G stands in Curators at Edit | | attest is Edit-level (ADR 073 section 3: a curator's signature = standing in Curators, transit member) |
| De-list | S (listed in section 7 as an admin act) | Delisted node | ADR 073 section 7 explicitly lists de-listing |
| Rotate (remove an Admin member) | S | roles | ADR 073 sections 4, 7 |
| Add inventory, rewrite descriptor | S (owner act: only owners write the descriptor) | | ADR 073 section 7 and the ledger (descriptor rewrites) |
| Include a child/parent drawer, cut | D (rides own standing) via Links: S | | ADR 073 section 6 |
| Read | D (its CGKA leaf decrypts) | | ADR 066 section 3 "a handle chooses which identity writes; any identity that can read may read" |
| Boot | none signs: boot re-registers the realms in the index (reads seeds, no signing) | | ADR 066 section 3 (open is identity-free) |
| Open an existing realm | keyring read of S/D seeds + `register_individual` (idempotent: "registering a registered individual changes nothing") | | `BigHive::register_individual` |
| Authority: certify an actor | **D of the realm the write is in**, issued lazily per (actor, realm) | actor URL rooted at D's key | operator direction; ADR 067 section 2 "the attribution certificate must be issued by the drawer's identity, so actor keys never carry across drawers" |
| Peer connection | the realm D (connection identity = keyhive identity, from the subduction handshake) over the node's one shared endpoint | | ADR 066 section 2 (section 4 stale, see section 3) |

## 3. Acting: the ledger's "Which realm acts on a document" rule (operator 12-02, settled)

Decisions of the 12-02 review: G+S+D accepted (no fork change); realm granularity is **one proxy (G/S/D) per drawer this node holds a DIRECT
grant on** (founding counts); a proxy is never reused across directly granted drawers (a later parent/child unlink would otherwise link them);
access held only transitively (a child reached through a granted parent) uses the granting drawer's proxy. No optional-realm parameter, no multi-drawer
realm; stitching proxies to a DID is later identity work. Node-local services act as the realm of what they touch (no default realm for them); per-individual
KEKs; D seeds in the same keyring; stage 6 (authority) is mine; invitee realm founding = library call only. A device key is never a doc root (see Q3).

`Acting` resolves the acting realm **from the document**, as a doc -> realm index (datum-set style, a derived projection kept by a worker over
the Keyline certificate sequence and the realm book):
1. a doc rooted in one of our proxies -> that realm;
2. a doc in a drawer -> the proxy we hold standing through in that drawer (the directly granted drawer's realm, or the granting drawer's for transitive access);
3. another person's doc -> the realm of ours through which they reach us.
Tie-breaks when a doc is reachable through several of our realms: **context first** (a request inside a realm's context, a drawer view or a nodule serving that
drawer, acts as that realm even when another holds more standing; realms are never crossed silently); without context (background workers): highest standing,
then oldest standing (first membership certificate), then lowest realm id; **a background act that needs Admin and finds it only through a non-context realm is
refused and surfaced**, not performed through the other realm. Entry points: `for_doc(doc, context)`, `for_invocation(actor)` (actor -> realm by its attestation),
`for_holder`, `for_drawer(drawer)` (drawer -> its realm directly); `for_node()` is deleted (breaking). The index lives in the realm book next to the listing
(new tables, a migration, not blessed). `BigHive::individuals_with_access(docs, power)` is the Keyline side of rule 2/3.

Review inputs folded in: the endpoint key is transport only and no keyhive principal; a node identity is neither a keyhive identity nor
an actor (ADR 066 section 2), so nothing signs with `identity_seed`/the node id. ADR 066 section 4 (one endpoint per identity) is stale:
the operator overrode it on 12-02 (one shared endpoint per node, identity from the subduction handshake, linkability accepted;
`big_hive_iroh`); each realm's D is served over the shared endpoint. The uncommitted authority work in `.claude/worktrees/cgka-ladder`
(read, not copied) has the shape planned for stage 6: no authority key, a lazily issued per-(actor, individual) attestation signed with
the seed the individual keeps in the keyring, actor rows without a single certificate, an attestations migration, `UnknownIndividual`.
I would key attestations by realm device and keep keyring naming as in section 1 (that draft uses service `big_cabinet.individual`).

big_hive APIs used (all exist): `BigHive::reserve_group()`, `reserve_doc()`; `register_individual(&self, IndividualId) -> Result<(), KeyUnavailable>`;
`individuals()`; `Embedder::seed(&self, IndividualId) -> BoxFuture<Result<Seed, KeyUnavailable>>` and `keks(who)` (today they
`assert_eq!(who, self.individual)`: become a lookup through the realm index and `SecretStore::get_secret`); `MembershipBatch::found_group(Roots, Option<&GroupReservation>)`,
`add`, `revoke`; `Roots::{Admins, Explicit}`; `Plan::memberships(by, batch)`, `Plan::found(by, NewDoc)`; `BigHive::serve(individual)`
(one serving node per realm D, over the shared endpoint). `SecretStore::{get_secret, set_secret, get_or_create_secret, delete_secret}`.
Nothing new is needed in big_hive for the model above (questions Q2/Q3 name what would be nicer).

## 4. Stages (each checkable alone; targeted tests only, no workspace-wide runs)

1. **Probe + found, in `keyline_drawers::found` tests.** Prove on the real hive: S registered, G founded under S, D Edit member
   of G, Owners root Admin = G, descriptor founding accepted with S signing, D reaches Edit but not Admin over G/Owners, S reaches
   Admin over every class, D alone cannot revoke anything. Test: `a_founded_drawer_is_owned_by_a_realm_proxy_group` (+ the existing
   founded-drawer test adapted). Also answers Q2 by inspecting CGKA leaves of S.
2. **`Realm` keys and embedder.** `secrets_rs` entries, realm index table + migration, `NodeEmbedder` serving seeds/KEKs for N individuals,
   `Realm::found_keys`/`open`. Test: create, drop, reopen from the keyring: same ids; locked keyring gives `KeyUnavailable`.
3. **members.rs**: `OpenDrawer` holds the realm (S for admin methods, D for plain); membership methods take the invitee's group
   `GroupId`/`Identifier` of a group; `invite_provisionally` signs as D. Tests: existing members tests re-based on realms
   (admit group, D cannot admit, rotate signed by S, de-list by S).
4. **host.rs / access.rs / placement.rs / follow.rs / host_service.rs + `Acting`**: per-drawer resolution, default realm, known drawers
   keyed by realm. Tests: host tests (`default_drawer` per realm, list/lapse, add_doc), access test, host_service level tests.
5. **big_node**: `NodeHive::boot` registers every realm's S and D (no node individual); `identity_seed` stays as keyring naming
   only; node info lists realms (group + device ids; S is not listed as an identity). Test: e2e::boot, e2e::peers.
6. **Authority**: `open_actor` issues `(actor, device)` certificates lazily with D's key; actor URL roots at D; the node key stops
   signing/authorizing anything. The attribution gate's expected issuer = the realm's D (via actor_base from the writing individual, as today).
   Test: authority tests + an e2e datum write in two realms yields two different issuers.
7. **big_node e2e module (44 tests)** onto the new principals; harness helper `admit(node, drawer, level)` uses the invitee's G.
   Test: `cargo nextest run -p big_node -E 'test(e2e::)'`.
8. **cross_node (#481's branch, if it rebases cleanly)**; otherwise reported.
9. PR body: list of what still uses the node id/seed; checks.

## 5. Open points and conflicts (questions)

- **Q1 (ADR conflict with the hive).** ADR 073 section 7 says the group's own key signs; ADR 066 section 3 says only individuals sign, and
  membership resources are groups, not individuals (facts 0.1, 0.2). Is the G+S split (S = "the group key", root Admin of G) acceptable? The
  alternative is a fork change letting a founded Group be signed for (keep the reservation key, add a `by`-group path), which I would not start without a go.
- **Q2 (CGKA leaves).** S and D are individuals with standing over every doc of the realm, so each gets a CGKA leaf; S's leaf is for
  a key that is offline most of the time. Is a leaf for S acceptable (cost: one extra leaf per doc, ADR 073 table "D x dev adds"),
  or must S not be a reader (a fork change: standing without a leaf)? Stage 1 measures it.
- **Q3 (REJECTED: device roots; GATE = stage 1).** D must never be a doc root. Stage 1 finds how D (Edit member of G) starts a doc's history with roots = Drawer node (and G if needed), no S per doc. Original text: Docs are rooted at the Drawer node Edit plus `by` as Admin today. 
  audience or an Admin to start history). With `by = D` that gives D Admin over docs, which contradicts "nobody holds Admin over a doc" (ADR 073
  section 4 rotation). Options: root `G` at Edit and D only needs to start history as an Edit member (does the fork allow it?), or D keeps Admin over its own docs. Stage 1 probes it.
- **Q4 (ANSWERED 12-02): one proxy per directly granted drawer; see section 3.**
  person with 30 drawers holds 30 steward keys and 30 device keys in the keyring and a doc shared between two of their drawers reaches them through two realms
  (the tie-break above). Or one realm per person-context with several drawers inside it (ADR 073 text "each realm has one default drawer")? I implement the first unless told otherwise.
- **Q5 (invitee).** An invitee admitted to drawer X first founds a realm for X (G', S', D') in a standalone group founding and hands G' to the inviter. That needs
  a no-drawer founding path and the invite/ticket (ADR 073 section 8) is "rebuilt with the identity work": do I build only the library call (`Realm::found_for(drawer)`)
  and leave tickets/front keys out? I propose yes.
- **Q6 (superseded by section 3 index).** Actors: one attestation per (actor, realm device), stage 6.
  from the doc needs the doc->realm index (ledger: "built as a doc -> realm index once realm proxies exist"). Is a listing-based lookup (cached per doc) enough for now?
  Also: one actor path now has one certificate per realm; actor rows key on (path, realm). Does this lane own `open_actor`/`actor_url` changes (I assume yes, "node side")?
- **Q7 (ANSWERED 12-02): node-local services act as the realm of what they touch.**
  Is "node-local services act as the default realm" what you want, given ADR 073 drops node-local drawers that span realms?
- **Q8 (KEKs).** Per-individual KEK entries as table above; ADR 067 itself warns the limit only holds if the embedder keeps them apart. Fine?
- **Q9 (keyring unavailable).** Admin acts need S: when the keyring is locked, admin acts return `KeyUnavailable` (web nodes: unlock per act, ADR 073 section 7).
  Surface as an error from `OpenDrawer`/host handlers; plain writes by D need D only. Confirm D's seed may live in the same keyring (the ADR keeps D on the device).
- **Q10 (what still uses the node id).** To be listed in the PR body: keyring entry names (seed, endpoint, KEK, wrapping key), `NodeInfo.node_id`,
  `delete_secrets`, the authority's sealed node key and its operator actor certificate (removed in stage 6), `NodeTicket`. Anything in that list that signs is removed; nothing else changes.
- **Q11 (coordination).** The cgka-ladder worktree's authority change overlaps stage 6: rebase onto it if pushed, or is stage 6 mine alone?

## 6. Simplification (operator, after the 12-02 review): no realm identifiers

A realm is a drawer this node holds a DIRECT grant on (founded or granted); its id is the DrawerId. The proxy (G/S/D) is keyed by DrawerId;
there is no realm id, no realm table beyond `drawer -> (G, S, D)` public ids, and keyring entries are named by DrawerId
(`steward.<node>.<drawer hex>`, `device.<node>.<drawer hex>`; section 1's `R` is the DrawerId).

Acting resolution replaces section 3's separate doc -> realm index with the existing listing:
1. doc -> the drawer(s) whose listing holds it (`Listing::drawers_with_doc`);
2. if we hold a proxy for one of them, act through it;
3. otherwise walk child -> parent: a parent includes a child by being delegated into the child's Links role, so the parents of a child are
   `supplies_into(child's Links role)`; repeat until a drawer we hold a proxy for (transitive access uses the granting drawer's proxy);
4. several qualify: ledger tie-breaks (context first, then highest standing, then oldest standing, then lowest DrawerId); a background admin
   act found only through a non-context drawer is refused and surfaced.
A doc rooted in one of our drawers' nodes is the same case (its drawer lists it). No new tables for Acting beyond the existing listing.

## 7. Requirements from the test-port lane (#483), to schedule, not built ahead of sign-off

- **(a) Minting is realm-scoped.** Today any actor can mint docs capabilities as the node individual. In the new model a docs/drawers capability is minted as the
  acting realm's device D and scoped to that drawer; an actor can only mint within what its own handle reaches (stage 4/6: the mint takes the realm from the
  handle's drawer scope; refused when the actor's realm does not reach the requested scope).
- **(b) Grants are attenuated.** A cartridge manager can grant any drawer today. A grant (nodule/cartridge drawer grants included) must be no wider than the
  grantor's own scope and at no higher level (stage 4: checked at grant time against the grantor's `HostScope`/standing).
- **(c) Supply into Shared at the supplier's power.** `OpenDrawer::supply` delegates at the supplier's own power over the doc capped at Edit (a Read member's
  import is refused today because supply is always Edit). Stage 3 (members.rs), test: a Read member supplies a doc at Read; an Edit holder at Edit.

## 8. Stage 1 probe results (gate for Q3), `keyline_drawers::found::realm_probe`

Setup: S founds G (S root Admin), Owners (root Admin G), Drawer node (Owners Edit), D and D2 Edit members of G. Standing: S over G/Owners = Admin, over Drawer = Edit;
D over G/Owners/Drawer = Edit. D then founds a doc (`create_doc(by = D)`):

| roots | D founds |
|---|---|
| [Drawer Edit] | Refused |
| [G Edit], [Drawer Edit, G Edit], [Drawer Edit, Owners Edit], [Drawer Edit, G Read] | Refused |
| [Drawer Edit, Starters Relay] / [Drawer Edit, Starters Read] (Starters: a role, D and D2 Admin members, S root Admin) | **Ok** |
| [Drawer Edit, D Admin] (rejected) | Ok (D gets Admin over the doc) |
| S founds with [Drawer Edit] | Refused (S is Admin of G/Owners but only Edit over the Drawer) |

Cause (keyhive fork, `generate_doc_with_roots` and `cgka_op_is_authorized_over`): the signer of a doc's first CGKA operation must be itself a root audience, or hold
exactly `Admin` over a root audience. Membership in a root audience's admin chain does not count when the power is attenuated (D reaches Owners at Edit, never Admin).
So no root set made only of {Drawer, G, Owners} lets D start a history, and neither can S (it reaches Drawer at Edit).

A way through with the current facade, no device root and no S per doc: a per-realm role **Starters**, founded with the drawer (S root Admin), whose Admin members are the realm's devices
(S adds a device once, a durable device addition), named as a root audience of every doc at **Relay** (or Read). Result of the probe: D, D2 and S all hold Edit over the doc (via Drawer),
Starters holds Relay; D holds no Admin. A device founds docs offline; a doc names no device. Costs and risks to decide:
- A device is an Admin member of Starters, so a lost device keeps Admin reach over Starters forever (ADR 073 section 4 "admin reach only grows"; Q13's shape). Its power over docs through
  Starters is Relay (ciphertext, which relays hold anyway), but it can add anyone to Starters (they get Relay on every doc rooted in it) and revoke other devices' Admin membership there.
  The device's lost power over docs and G is nil (Edit through G is revoked by S; nothing rotates), but Starters is permanently contaminated: after a lost device, new docs should name a fresh Starters'
  (docs are rooted per doc, so this is a cheap rotation; old docs keep leaking ciphertext access to Starters members only).
- Starters is one more role per drawer (founded in the same plan), named in every doc's roots; D2 (provisional, offline) cannot start docs until S makes it a Starters Admin.
- Alternative that needs a fork change instead: let the first-op authorization accept any member of a root audience at Edit+ (the same rule that already gates `Read`), or accept "reaches a root audience
  at Edit" for audiences marked as starters. Not asked; reported as the option if Starters is rejected.

## 9. Status (handed to the manager, 12-02)

- **Stage 1**: probe done (section 8). The fork change (named founder, `townframe/founder-claim` at ef0030748c6c, approved by automata) replaces Starters; automata does the pin bump and the keyline_sqlite fix. Not yet merged here: `realm_probe` still runs against the old pin and still shows `[Drawer Edit]` refused for D; after the bump it should show Ok. `realm_probe` prints rather than asserts: turn it into the stage-1 assertions (D founds with [Drawer Edit]; D2 likewise; no one holds Admin over the doc) when the bump lands. Its Starters setup lines and the `[.., Starters ..]` cases are obsolete then and should be removed.
- **Stage 2 (done)**: `keyline_drawers::realm` (`Realms`, `Realm`, `RealmError`): `mint(drawer, group)` makes S and D seeds plus a KEK each in the keyring (service `big_cabinet.realm`, entries `steward|device.<node>.<drawer hex>` and `kek.steward|kek.device.<node>.<drawer hex>`) and the index row (`big_cabinet_realms`, listing migration 004, queries in `listing/sqlite`, gen.rs edited by hand, migration hash NOT blessed); `seed(who)`/`kek(who)` are what a node's `Embedder::seed`/`keks` delegate to (found through the index by individual id); `register_all(&hive)` registers every realm's individuals at open; a lost keyring entry is `KeyUnavailable`. Tests: `keyline_drawers::realm::tests` (2).
- **Not done**: everything from stage 3 on. `Realms` is not yet wired: `big_node::hive::NodeEmbedder` still serves the single node seed, `found_drawer` still founds as one individual, and `Acting` is unchanged. Known follow-ups for stage 3: `found_drawer` must call `Realms::mint` with the drawer's and the group's reservations before the plan, and sign the plan as the steward; the realm row of a mint whose plan never commits is an orphan (resolve by whether the descriptor exists).

## 10. Status (nodule lane, 12-03)

Sections 1-8 are the design; section 9's "Not done" is superseded. As built on `stack/node-138-realm-proxies`:

- Realms are wired end to end: `found_drawer` founds G under the founder's S and D inside the drawer's plan; `found_proxy` founds an invitee's G alone (`prepareAdmission`); the realm index also carries the drawer's descriptor, default flag and standing (the known-drawers tables are dropped); `NodeHive` registers every realm's S and D and its embedder serves their seeds from the keyring. Keyring names are the hash of the node and drawer ids (a name is at most 120 characters).
- The Starters role of section 8 is not used: automata's founder rule is in the pin, and a doc is rooted in the Drawer node only (`add_doc`); a device is never a doc root.
- Wire: the pre-Keyline `drawers.*` protocol is deleted and the service is `org.example.daybook.drawers.*`. `knowDrawer` became `prepareAdmission`. Every doc write names its drawer (`WriteDatums`/`MergeDoc` carry `drawer`; `CreateDoc`/`BranchDoc` name it in the placement) and is made as that realm's device.
- Reads carry no realm: `Acting::for_doc` is the most senior local individual with access, `None` when no local individual reads the doc (no fallback to the identity individual).
- `Acting::identity()` (formerly `for_node`) is the transport/authority identity: the network's individual and the authority's node key. It owns no drawer. Whether it should exist is an open operator question, not settled.
- Tests: `keyline_drawers::` (16), `e2e::boot`/`e2e::peers`, and `e2e::realms` (two nodes: the inviter admits the invitee's G, the invitee's device writes, the inviter reads).
