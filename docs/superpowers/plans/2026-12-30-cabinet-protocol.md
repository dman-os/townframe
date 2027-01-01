# Replace the Cabinet application protocol

**Goal:** an application can organize collaborative documents and compose delegated operations without knowing how a drawer is stored, who synchronizes it, or what a Daytxt user usually does. This replaces the **whole** unstable application surface, not just the listing backend. The [roster plan](2026-12-30-automerge-rosters.md) owns convergence and physical layout. The [application rules](../../../src/big_cabinet/README.md) apply to both. This is work to do, not a description of what ships.

## Contract to design against

A caller binds an actor and a grant once, then names resources. A document has one ID across drawers. A drawer has one ID across layouts. A drawer-local member ID survives role, implementation key and profile changes. It isn't a DID. Use independent opaque invite, bid and grant IDs. An ID selects a resource, **never** authority. Never silently change actor, borrow another guest's authority or publish identifying information.

For example, an app should be able to do the following with one scoped client (illustrative names, not a second API):

```text
members.list({drawer})                              → {you, members, permitted}
docs.describeAccess({drawer, doc})                  → {inclusion, contributions, effective, evidence}
drawers.describe({drawer})                          → {you, descriptorDoc, cipherMetaDoc, rosterRootDoc, memberDocsDoc, inventories, …}
docs.readDatums({docId: descriptorDoc, keys})       → datums   // always a real doc ID, metadata docs included
docs.writeDatums({drawer, docId: descriptorDoc, expected, set, remove}) → receipt
docs.pollDatums({query: inDrawer(drawer), cursor, limit, hold})
```

A drawer in a query selects **where to look**. It does not select a more privileged actor or cap independently held authority. Garden contributes Read for a photo. Carol can edit Garden-owned notes; that doesn't grant Edit on the photo. If the same actor has an independent Family Edit grant within the invocation scope she can edit the photo even when browsing Garden. A Garden-only guest cannot. Neither answer should reveal hidden paths. Missing bytes, stale evidence, unsupported interpretation, invalid proof and denial are distinct. Check live authority again at mutation time.

## The collection API

A drawer is a set of items: three operations on the set, one way to create into it, and sharing always explicit. Roster shards, role groups, proxies and signatures never appear in it. The caller's grant travels in the request envelope; no body carries a `capability` field.

```rust
// org.example.daybook.drawers.*
AddEntry    { command, drawer, item, share }       -> Added
RemoveEntry { command, drawer, item }              -> Removed
ListEntries { drawer, after, limit, holdMs, removed } -> EntryPage // list and long-poll watch in one
ShareDoc    { command, doc, with, level, from }    -> Shared    // access for one member of `from`, without listing
Unshare     { command, share }                     -> ()        // needs Write on the drawer it was made from

// org.example.daybook.docs.*
CreateDoc   { command, drawer, datums }            -> WriteReceipt // drawer-owned and listed, atomically; curator required

enum Item  { Doc(DocId), Drawer(DrawerId) }
enum Share { None, Grant { level: Level, from: DrawerId } }     // required, no default
enum Level { Read, Edit }

struct Entry   { item: Item, youCan: Can, origin: Owned | Shared, addedBy: Option<MemberId> }
enum Can     { None, Read, Edit }
struct Added   { entry: Entry, share: Option<ShareId> }
struct Removed { drawerStillHas: Can }              // access left through this drawer
struct Shared  { share: ShareId }

struct EntryPage { changes: Vec<Change>, through: u64, caughtUp: bool, complete: bool }
enum Change { Put(Entry), Gone(Item) }

enum EntryError {
    NotFound,                             // also for things you may not know about
    Denied { action: Curate | Share },
    Unavailable,                          // couldn't check; nothing changed
    SharedButNotAdded { share: ShareId },
    CommandReused, CommandInFlight, Invalid,
}
```

Rules (settled with the operator, 2026-12-30/31):

1. **Listing never grants access, and removing never revokes it.**
2. **Removal wins over an add that hadn't seen it.** An add clears only the removals it has seen; the adder can add again once it has seen the removal.
3. **Losing access doesn't delete the entry.** It stays with `youCan: none` until a curator removes it.
4. **Success means saved on this node** and visible in its next `listEntries`; it does not mean other devices have it.
5. **Retrying a command is safe:** it returns the first result and never undoes someone's later change.
6. **Search and lists agree:** `inDrawer` uses the same entries and includes nested drawers only when asked.
7. **Sharing more than you hold is refused, not lowered.**
8. **A share is signed by the seat the caller names.** `from` is required: a node has a separate identity in each drawer, and signing from another one shows both sets of members that the two belong to one node. The caller's own grant has to cover `from` at the level given away. The grant ends if that seat loses its access.
9. **`youCan` is what this drawer's own seat may do**, cut to the caller's grant. Stronger access through another drawer is not counted; `describeAccess` explains it later.
10. **A share is one grant per seat, audience and item**, and its ID stays the same when the level rises. Withdrawing it takes back every level that seat gave there, and needs Write on `from`, because it can undo what another user of the seat gave. `shareDoc` and `unshare` belong to the drawers family: a seat in a drawer signs them, they name one of its members, and the docs service does not know what a drawer is. A member's own share outlives their membership.
11. An entry says whether it belongs here or is shared from elsewhere (`origin`); curators can list removed entries (`removed: true`) so a removal can be reviewed and undone; `addedBy` appears once the signing device maps to its member.

Storage: one `docEntry/<id>` or `childEntry/<id>` slot per item with an inline `removals: { id: time }` map (`time` for display/audit only, never the winner rule; fresh key gives removal-wins and keeps one `dmeta` history per entry; `empty` stays optional for cross-shard removal stubs and future author masking; `removals` serializes even when empty so re-adding deletes child keys instead of the parent map). Automerge 0.13 (masking / attestation) is deferred until after this rework lands (`autosurgeon 0.14.0` pins `automerge = "^0.12.0"`). **No `access` field on stored entries** — a second claim about permissions that can disagree with the real grants is the leak being removed; `youCan` is computed from live authority. Within one drawer, grant + entry + command row commit in one plan, so there is no unfinished command to recover: the row is written as done, and a replay answers from it. Across drawers, Hive's single-signer rule for membership batches forces two durable steps (share, then add); a retry finds the grant it already made and only adds, and `SharedButNotAdded` covers an entry that can't be written after the grant. `addEntry` with `{ drawer }` replaces `changeLinks`; where managed links aren't set up, only an owner shares the drawer the first time. The costliest part: `youCan` must update when access changes without a roster edit, so one background worker tracks both.

This replaces `putDoc`, `changeListing`, `changeLinks` and the placement strings.

## Drawer status: standing, holding, serving

A drawer's local status is three independent axes, never one enum: **standing** (what authority says), **holding** (what this device wants and has), **serving** (what we do for others). A drawer can be anchored but not mirrored, or mirrored after access is lost.

```rust
struct DrawerView {
    drawer: DrawerId,
    title: Option<String>,
    membership: None | Joining | Active { role } | Lost,
    you: Option<MemberId>,               // the request's grant, not the node
    permitted: Permitted,                // unchanged
    purpose: Ordinary | Default | System,
    holding: Holding { want: Mirror | OnDemand, have: Unknown | Partial | Complete,
                       listed: u32, here: u32, freshAsOf: Option<Timestamp> },
    anchors: Vec<Anchor { member: MemberId, expiresAt }>,
    hosting: Option<Vec<HostRequest>>,   // only if the grant covers it
}
```

- **Holding is per device.** The known-drawers list syncs across a person's devices; the mirror choice does not (this splits `knownEntry`'s `mirror`). Ship `Mirror` only until automatic pull can be stopped; `OnDemand` is the fetch-on-interest class of the [freshness ADR](../../adrs/2026-12-29-document-freshness-and-last-full-sync.md): no standing interest, a Dialer demand per read, fetch-on-open when stale.
- **"Anchored" is an offer to serve, never "backed up".** Nothing yet proves what an anchor holds.
- **A join request isn't a drawer yet:** the invite hides the drawer ID, so requests stay in their own list until admission.
- Freshness facts follow the ADR: one last-full-sync record per (anchor, local identity), one latest-content-source tag per document, a staleness mark that commits with the cursor advance and fetches on open. The minimal subset ships with slice 5's ticket move; `getDocAvailability` is the read to extend.
- `listDrawers` keeps `permitted` and `title`; `listMembers` stays (live standing and verification are things raw datums can't give).

## Identity and profiles in a drawer

- **Expose the realm proxy as an opaque per-drawer `MemberId`** (`you`). It is already the key of each `drawer.member/<proxy>` record and differs per drawer, so it doesn't link a person across them. Device and steward keys stay hidden. `you` belongs to the request's grant, not the node, so a second simultaneous membership stays possible.
- **Recovery is plain datum reads, no bespoke API:** `describeDrawer` returns `you` and the metadata doc IDs; the client reads `drawer.member/<you>` in `memberDocs` with `readDatums`, then reads the member document that record names. A shortcut to fetch one's own member doc ID directly may come later; it saves only one local read.
- **Member documents are participant-controlled** (Edit root = the member proxy). They hold `DrawerProfile = Name | Identity { identity } | Profile { identity, profile }`; absent means nothing shown. **No optional name field** on `Identity`/`Profile` (operator, 2026-12-31): `Name` covers a deliberately stated name, and placeholder names generated from keys are an upper-layer rendering concern.
- **Profile tickets move to member documents now, still as prekey bundles** (operator, 2026-12-31). The member writes its own `docTicket`; a bid may carry one for review, but nobody copies it; manager-held tickets in `ManagerMeta` are deleted. Interim costs accepted until published keys land: every member holds every other member's reader signing key, and concurrent fetches still disconnect (the `shared_reader.rs` wait-and-retry stays). This lands **with** participant-controlled member documents, not before: moving the ticket without fixing custody only moves the manager dance.
- **Published keys are the target** ([ledger, 2026-12-31](../../scratch/nodule-runtime-ledger.md#reader-identities-tickets-in-member-documents-and-drawer-holding-operator-2026-12-31)): upstream keyhive #396's pattern with the fetcher as a registered identity and no holder layer; the multi-connection fix comes first (replica state keyed by (identity, endpoint), proposed). All prekey-bundle usages migrate later; no upstream repin is needed to port the pattern.
- A drawer grant must also cover reading its member records.

## Disposition of the baseline

Inventory at `08d62adbf`: [49 methods](../../../src/big_cabinet_core/public.md#methods). A retained verb keeps its useful operation, **not** its old envelope. Paths below are relative to `src/`. Replace each slice in place in `big_cabinet` and `big_cabinet_core`, including their errors, tests and generated contracts. No backward compatibility, shims or stored-data conversion. Test fresh state, restart and offline replay within the new format. **Consumers wait for explicit direction**: all work outside Cabinet below is a later integration checklist, not a condition on these cuts.

| Current family and methods | Destination and reason |
|---|---|
| authority: `openActor`, `resolveActor`, `resolveAuthority` | Trusted host binds the invocation. Application sees the acting subject and permitted actions, not signer resolution or global authority. |
| authority: `mintCapability`, `attenuateCapability`, `inspectCapability`, `retractCapability`, `observeCapability` | One authority administration service. A grant being administered is a legitimate operand, not the credential exercising the operation. Keep revocation and attenuation observable. |
| authority: `signDatumClaim` | Keep scoped claim signing where independently needed; ordinary writes sign through the write pipeline, never an unrestricted signing oracle. |
| docs: `mintDocCapability`; drawers: `mintHostCapability` | Move to authority issuance. Separate discovery, creation, acting for a person and administration; no omnibus drawer steward for guests. |
| docs: `createDoc`, `branchDoc`, `mergeDoc` | Document lifecycle with explicit placement intent, guards and local receipts. Preserve branch history and distinguish a new ID from entering an existing one. |
| docs: `readDatums`, `writeDatums` | One generic path over real document IDs: ordinary content and every metadata document alike. A caller learns a drawer's metadata doc IDs from its descriptor (`describeDrawer`) and targets them directly. Keyline grants are the authorization boundary; there is no logical-target indirection and no bespoke setter. Preserve schema admission, revision guards, provenance and explicit deletion. |
| docs: `listDatums`, `pollDatums`, `queryDatumRefs` | One query vocabulary and committed projection. Typed drawer predicates, cursor/limit/hold long polling; no drawer cast to document ID or caller-driven indexing. |
| docs: `getDocAvailability`, `observeDocAvailability` | Separate availability from permission and membership. Make changes consumable over unary transports; internal subscriptions are not XRPC routes. Extend with the freshness facts above. |
| docs: `inspectDatumClaims`, `unsafeInspectDatum` | Evidence on the permitted datum; move unsafe/raw inspection to privileged diagnostics outside ordinary dispatch. |
| drawers: `createDrawer`, `listDrawers`, `describeDrawer`, `defaultDrawer`, `dismissDrawer` | Create and describe collections by ID. Placement default and dismissal belong to local selection/follow state, not shared metadata or removal of another member. |
| drawers: `changeText`, `addInventory` | Delete the text RPC. Use generic datum edits. Move inventory provisioning to the general metadata facility where it needs document founding and grants, **not** a new setter per datum. |
| drawers: `putDoc`, `changeListing`, `changeLinks` | The collection API above. |
| drawers: `listMembers`, `changeMembers`, `prepareAdmission` | Membership service: list including `you`, admit, set role, remove by member ID. No public preparation exchange. Hide first-contact proof, cards and role rotation. |
| drawers.invites: `issueInvite`, `openInvite`, `submitInviteBid`, `listInvites`, `listSubmittedBids`, `manageInvite` | Independent invitation service: issue, inspect, bid, list incoming/outgoing, decide by bid ID, withdraw, close. No intermediate document handles. |
| drawers.profiles: `describeProfile`, `changeProfile`, `fetchProfile`, `presentProfile` | Remove singleton and boolean selection. Identities list/create/resolve; profiles list/create/resolve by identity and profile ID. Edit admitted data generically. Select or clear an explicit `DrawerProfile` separately. |
| anchoring: `requestAnchoring`, `completeAnchoring`, `discoverHostedDevices` | Keep peer negotiation off application dispatch. Expose hosting intent, status and permitted evidence via the node, not connection recipes. |

## Vertical slices

Each slice adds its new operations and deletes the old ones together, in place, with errors, tests and generated contracts. All roster readers change together internally so they agree; never activate partial readers for a drawer while other readers infer its contents from authority. The [roster plan](2026-12-30-automerge-rosters.md)'s gates block the corresponding switches. Write regression tests first; batch builds, Clippy and affected suites at the combined tip.

### Slice 1 — Drawer and contents

- [ ] Collection API request/response/error types and contract tests first; then `listEntries` on the roster projection; then add/remove/create; then delete `putDoc`, `changeListing`, `changeLinks`, the placement strings and the old Keyline listing code (10 production files still use it). *(mostly landed: `addEntry`/`removeEntry`/`listEntries`/`shareDoc`/`unshare` landed and `putDoc`/`changeListing`/`changeLinks` deleted; remaining: `addedBy` still `None`)*
- [ ] **Blocked on roster §§2–4:** switch placement, queries, search, poll, host, follow and inventory together. Recover the four named tests from before `dd2149aaf` (roster §2) while switching `InDrawer`, search, list and poll. Exercise direct application edits independent of the drawer service. One owner per cursor. Wait for a specific receipt when needed; never run `catch_up()` in a request. Keep authoritative writes, projected visibility and remote delivery distinct.
- [ ] `docs.createDoc` takes a drawer ID and creates-and-lists atomically (curator required, always owned by the drawer, attributed to the calling application); `docs.branchDoc` takes one the same way. It lives in the docs family, which already has the write pipeline for initial datums: there is no second create in the drawers family. Remove the `Placement::create_doc` bypass (`placement.rs:58-62`), the `"owned <id>"` / `"drawer <id>"` strings and the ledger's `placement` column. *(mostly landed: `createDoc`/`branchDoc` atomic drawer create-and-list landed and `placement` column dropped; remaining: `Placement::create_doc` still used in tests)*
- [ ] In `big_cabinet_core/doc/`, `big_cabinet/doc/` and `keyline_drawers/titles.rs`, fix the founding graph so each metadata document's editor role *is* its authorization, then delete `changeText` and let callers use ordinary `readDatums`/`writeDatums` on the real doc IDs the descriptor names. No logical/metadata target wrapper, no purpose evidence, no code-side editor check. *(mostly landed: founding graph, role renames, sole-root verification, chained roster shards, and `changeText` deletion landed; remaining: `RoleKind::FOUNDING` still pre-mints 10 roles instead of lazy minting, and `describeDrawer` does not yet return metadata doc IDs)*
  - The defect today (`found.rs` founding batch): `Meta` is a group rooted at **Edit** on `descriptor`, `member_list`, `roster` and `main_inventory` alike, and `MemberManagers` hold direct `Edit` on `sensitive_meta` — so the graph cannot say who writes what, and `changeText` compensates in code. That compensation is not a guardrail: anyone holding the physical grant can write the doc through any client. Roles are cheap Keyline groups; create the ones the documents need instead of checking in code.
  - Naming: rename `Meta` → `clearMeta` (relay-readable), `Sensitive` → `cipherMeta` (members/curators only, never relays), `member_list` → `memberDocs` (or `memberDirectory`). Drop "ciphertext inventory" phrasing: they are simply **inventories** (a pin list doesn't know or care whether referenced blobs are ciphertext or plaintext).
  - Target roots (a role = a Keyline group; a metadata doc = an Automerge doc holding datum slots — both, not either/or):
    - `descriptor` (`DrawerId`, relay-readable): `Owners` Edit only, `clearMeta` Read. No `MemberManagers` Edit (only `Owners` rotate roles and rewrite the role map). Holds the role map, root roster shard pointer, inventory pointer(s), links, and any intentionally public fields.
    - Roster shards (separate from `descriptor`, never inlined for small drawers): current `Curators` generation Edit, `Owners` Edit, `clearMeta` Read. **Chained sharding**: `descriptor` names the root shard; curators split/create new shards autonomously and point to them from an existing shard (owners may optionally hoist pointers into `descriptor`). Readers verify each shard's exact roots/grants against the drawer's `Owners` + current `Curators` + `clearMeta`, with cycle check and hop limit; rotation walks the shard chain.
    - Inventories: `Members` at `Power::Edit` (Keyline attenuates `Read`-level members down to `Read` automatically, so **Editors+** can pin blobs they embed without a new role group), `Curators` / `Owners` Edit, `clearMeta` Read (relays read pin lists).
    - `cipherMeta` metadata docs (drawer titles, descriptions, app-specific pointers/config): `Curators`+ Edit, `Members` / `Curators` Read (`clearMeta`/relays hold nothing). No separate Owners-only private-metadata doc for now; granular app permission partitions use child drawers.
    - `memberDocs` (participant-document bindings/directory): `MemberManagers` Edit, `Owners` Edit, and its own read group, which holds the drawer's members and not its parent drawers. A child drawer's members are hidden from a parent unless the child opts in. Relays read none of it: each member registers its own anchor document once instead (option A).
    - `managerMeta` (moderation logs, invite front keys, manager-only state): `MemberManagers` Edit, `Owners` Edit, no other readers.
    - `clearMeta` / `cipherMeta` themselves are pure read-audience groups; nobody is rooted at Edit through them. Owned content stays rooted in the internal `Drawer` role group.
  - Keep `MemberManagers` (nested `Admin` over `Members` and `Curators`): its job is administering both roles without an Owner online. Because Keyline nesting propagates permanent admin reach, removing a manager rotates `MemberManagers` + `Members` + `Curators` (walking the shard chain), while removing a plain member or plain curator is one revocation and zero rotation. Adding new roles later must stay additive so relays depending only on `clearMeta`, `descriptor`, roster shards and inventories do not break.
  - Role group rooting and graph verification: verify every group's sole root edge matches the drawer's authority (`Owners` for top-level roles/audience groups, current `MemberManagers` generation for `Members`/`Curators` — reject extra/unexpected roots). That turns role/shard/document validity into a verifiable Keyline invariant rather than trusting arbitrary pointers.
  - Lazy, multi-group roles: stop pre-minting all 10 roles (`RoleKind::FOUNDING`). A minimal drawer starts with `Owners` and only the roles/groups actually used; later roles are created on demand, and multiple groups per role support rotation generations and concurrent creation.
  - Fast path to "what is this drawer about": fetch #1 is `descriptor` by `DrawerId` (tiny: role map, root roster shard pointer, `cipherMeta` pointer, inventory pointers); fetch #2 is `cipherMeta` metadata doc (titles, descriptions, app config) — never hydrate a full roster just to understand a drawer. Note that **shard rotation/splitting** (new Automerge doc chained by a curator) is distinct from **role rotation** (new Keyline group key by `Owners` after removing an Admin).
  - What code still checks is discovery/shape, not writer authorization: that a pointed-to shard/doc/role has the verified root and grant shape it claims to have (the #767/#772 checks) before leasing, rotating or following it. A write to any doc by a holder of its Edit grant is legitimate by construction. Preserve independent field provenance, MIME, omitted versus removed fields and unknown data for title/description claims; never silently rewrite one audience while editing another. Verify title invalidation after generic writes, remote updates, restart and a stale expected revision. Delete `changeText` in Cabinet.
- [ ] Replace public `DrawerRef` pairs throughout `big_cabinet_core/{drawer,invite,anchoring,doc_ticket}` and node operations. Resolve internally with verified discovery even at first contact. Never solicit a descriptor, even as a hint. Replace `PrincipalKey = GroupKey`, `offeredGroup`, `inviteRealm`, raw creator/decider keys and manager/relay plumbing with scoped IDs and permitted attribution. Wrong drawer or reused ID must fail without disclosing a hidden resource. *(mostly landed: `DrawerRef` deleted and owner-signed descriptor edge landed; remaining: `descriptor_by_edge` and `offeredGroup`/`inviteRealm` still exist)*
  - Descriptor-as-ID replaces the split identity (`DrawerId` group key + separate descriptor `DocId` in `DrawerRef`) and deletes the `descriptor_by_edge` lookup. The `Drawer ──Relay──▶ Descriptor` edge itself stays, as the proof that the drawer names this descriptor, and has to be signed by an owner. Whether another member's edge can substitute a false descriptor today is suspected, not shown: write that test first. `descriptor` stays relay-readable under `clearMeta` (Option 3: relays need only **one ID**), rooted `Owners` Edit only + `clearMeta` Read (no `MemberManagers` Edit, no document `Admin` anywhere). App-level metadata (titles, descriptions, config) lives in `cipherMeta` (`Curators`+ Edit, `Members`/`Curators` Read, relays hold nothing). Content stays in separate docs under the internal `Drawer` role group — not the self-doc layout (§4 of the roster plan).
- [x] Sign the default and system drawer title and description as separate `TextDatum` claims in the descriptor's founding change. Verify the device, original document, roster and both slots through removal and service reopen. No post-founding setter call or automatic reseed.

### Slice 2 — Access

- [x] Apply the same access evaluator to `docs.describeAccess` and actual operations in `keyline_drawers/{access,placement,host}.rs`. Return lightweight effective actions on list results. Explain one `{drawer, doc}` on demand: owned/supplied, added by, each visible contribution and ceiling, what can be withdrawn and effective actions. Not a full ACL or a second authorization system. Preserve historical attribution when names change. Test Garden/Family above, independent withdrawal, denied actor, unavailable bytes, lapsed supply and no accidental authority via the system drawer. *(landed: `describeAccess` returns `listing`/`drawer_has`/`grants`)*
- [x] Make entries, explicit Read/Edit grants and withdrawals independently usable. A composed operation must check source authority and destination curation; return the particular grant ID. One signer: atomic plan. Separate signers: durable resumable stages, partial receipt and idempotent retry. Test crash between grant and entry, no elevation, no sibling access, unchanged document ID and delisting without revocation. No foundational `Share` object or promise of unlinkability. *(landed: independent add/remove/share/unshare; same-signer atomic, separate-signer returns `SharedButNotAdded`)*
- [x] Fix `KeylineAccess::place`'s no-op on lapsed/delisted entries (`access.rs:226-234`) and replace request-driven `catch_up` with the observation worker (roster §3). *(landed: `KeylineAccess::place` and request-driven `catch_up` deleted)*

### Slice 3 — Members

- [ ] Membership service: `listMembers` including `you` (the request's grant's `MemberId`), admit, set role, remove by member ID. No public preparation exchange; hide first-contact proof, cards and role rotation. Role rooting, rotation and lazy minting follow slice 1's founding graph. Map the signing device to its member so `addedBy` can appear on entries. *(mostly landed: `listMembers`/`setRole`/`removeMember`/`resolveMemberDoc` landed and public `prepareAdmission` deleted; remaining: `you` still comes from `realm.group` rather than grant, and `addedBy` is pending)*
- [x] Test a read-only member updating its own participant document without management rights; manager removal rotating `MemberManagers` + `Members` + `Curators` across the shard chain; sole-root verification rejecting extra roots. *(landed: member-doc control/authorship, manager-removal rotation across shard chain, and sole-root tests)*

### Slice 4 — Invites

- [x] Omission never publishes a title, including summary-only notices (#746).
- [x] Replace notice tiers with explicit fields at the application boundary. Return a preview rather than routing, commitment and custody data. Both CLI and Daytxt support summary without title (#753).
- [x] Use `invite::InviteNotice` for storage, submission and previews. Remove the persisted tier and conversions. Verify all four title/summary combinations and preserve extension fields through signing, opening and submission.
- [x] Remove `inviteDoc` from issue, open and list replies (#762). Compare the invitation ID and explicit notice instead. Preserve the stored record and encoded link for delivery; the logical ID is still called `inviteDrawer`.
- [x] Remove `bidDoc` from submission, pending and decided replies. Delivery still looks up the document in the private attempt record. Bid identifiers and attribution remain in the invocation boundary work.
- [x] Limit pending interests to 32 unambiguous pairs per link, separate approved delivery and release rejected pairs on observed decisions (#754). This does not limit certificate enumeration.
- [ ] Accept admitted application datums for invitations and bids. Bind admission only after proof verification, budget pre-admission interests before fetching, reject ambiguous bidders and release on closure. Test withdrawal, explicit rejection delivered to bidder, offline collection, expiry and restart. Issued, submitted, decided and collected are different receipts. *(pending: admitted application datums for invites/bids and separate RPC family)*
- [x] Evaluate carrying serialized Keyline certificates for the participant's realm proxy and member document inside the bid payload so the accepting manager can import them and record the binding immediately at admission — without simultaneous online presence or requiring `Curators` / roster Edit. Offline *invites* remain open because the invitee's proxy key does not exist when the invite is issued. Keep drawer admission possible without a DID, name or profile. Separate invite mechanics from identity interpretation in `big_cabinet`, split crates only where dependencies justify it. Test read-only participants, wrong bindings and two devices using one identity. *(landed: bid-carried member docs & certificates)*

### Slice 5 — Identity and profiles

- [x] **Depends on roster §5 for publication, not for resolver work:** replace manager-created placeholders with participant-controlled member documents (Edit root = the member proxy), and delete `own_profile.rs` / `member_profile.rs` and the singleton APIs. Register a signed drawer/member/document binding through `memberDocs`; never follow a manager-selected edit target. *(landed: `own_profile`/`member_profile`/`drawers.profiles` deleted)*
- [x] **Move profile tickets into member documents** (operator, 2026-12-31): the member writes its own `docTicket` (interim prekey bundle); a bid may carry one for review but nobody copies it; delete manager-held tickets from `ManagerMeta`. Lands with participant-controlled member documents, not before. Interim costs accepted: members hold each other's reader signing keys; concurrent fetches still disconnect. Published keys (fetcher-as-identity, no holders; multi-connection fix first) are the later target — see the [ledger](../../scratch/nodule-runtime-ledger.md#reader-identities-tickets-in-member-documents-and-drawer-holding-operator-2026-12-31). *(landed: `doc_ticket` neutralized and moved to member docs via `write_member_doc_ticket`/`follow_member_doc_ticket`)*
- [x] **Ship the freshness subset with the ticket move:** last-full-sync record per (anchor, local identity), latest-content-source tag per document, staleness mark committing with the cursor advance, fetch-on-open. Without it, member-visible tickets trade the manager dance for permanently stale profiles (`SharedDoc::fetch` short-circuits on `held()` today). Extend `getDocAvailability`; a refresh is a Dialer demand, not a new dial loop. *(landed: minimal freshness subset)*
- [x] Supersede the singleton ADR with the [identity-first proposal](../../adrs/2026-12-30-identities-and-optional-profiles.md) (#752; amended to generic `DatumReference`s, shared/multi-agent drawers, fresh state only). The implementation is still singleton.
- [ ] Independently verify identity control, profile endorsement of the exact `DatumReference` (`docId` + slot, not hardcoded `"main"`) and membership binding. Support multiple DIDs and zero to many profiles per DID; profiles sharing a DID are linkable. Do not assume a bespoke single-doc profile drawer or sole-writer container (support shared/multi-agent/operator-editable profile drawers where a co-editor edit without the identity's key breaks endorsement rather than rejecting the container). Test `did:key`, atproto DID resolution, external read-only profiles, shared multi-profile drawers, concurrent creates and guarded edits. No implicit default profile on founding, bid or join. Explicit per-drawer `DrawerProfile`: none, `Name`, `Identity` or `Profile`; no optional name field on the latter two. Changing or withdrawing affects neither membership nor authority. Distinguish unsupported, stale, unavailable and invalid evidence; re-evaluate after fetch. *(remaining: move `profile.rs`/identity datums to `intxt_core`, `DrawerProfile`, and removing `attestation_subject` slot-hardcoding)*

### Slice 6 — Authority, document lifecycle, anchoring

- [ ] One authority administration service for issuance, attenuation, inspection, retraction and observation; scoped claim signing where independently needed. Document lifecycle (`branchDoc`, `mergeDoc`) with explicit placement intent, guards and local receipts; branch history preserved, a new ID distinct from entering an existing one. *(partial: `branchDoc`/`mergeDoc` landed; remaining: authority consolidation / `MintHostCapability`)*
- [ ] Anchoring is **online** (operator, 2026-12-31): a hosting request is made when connected to the host; the Dialer retries while the host is away. Offline delivery of the enrollment request stays deferred with offline invites. Self-announcement is a local write that syncs whenever, no ceremony. Keep peer negotiation off application dispatch; expose hosting intent, status and permitted evidence via the node.
- [ ] Anchor option A (roster §5): member docs announce anchorship; relays supply their anchor doc to `clearMeta`; eligibility and the 32-anchor cap checked before leases. Test whether `follow.rs` `refresh()` retries anchors previously refused by the cap after a removed member frees a slot (possible bug: that path releases without re-enumerating). *(partial: `follow.rs::refresh()` cap-refill bug fixed)*

### Cross-cutting: invocation boundary

- [x] Trace `readDatums`, `writeDatums` and `mintDocCapability`. Direct and IRPC pass `Envelope` metadata alongside the request (`service_client_core_rs/transport.rs`). HTTP dispatch authenticates an operation and forwards its bearer in `big_dispatch_router/service.rs`; that is **not** the selected docs grant. `clay_node/egress.rs` injects the grant from the micro binding into query/JSON. `big_nodule/state.rs` mints separate handles per routine; `big_ndk/cx.rs` sends a docs handle in the body and dispatch authority in the bearer, with the workload signer supplied by `big_nodule_exec/egress.rs`.
- [x] Cabinet `readDatums` and `writeDatums` take the selected grant and signer from `Authorization` in the envelope, never the body. Require a live scoped grant matching the presenter. Only a trusted local `DocsRepo` can request a different signer's attribution. Check condition keys as reads and the selected grant again when signing separately. Explicit delegation still names its parent, checks the presenter even when the envelope repeats that parent, and retains `NARROW`, originating actor, dependency and scope checks.
- [ ] Later, bind a routine's grant to its current dispatch handle, not just the actor shared by several routines. Remove query/JSON rewriting.
- [ ] Keep the pair coherent through remint. `big_nodule/state.rs::mint_missing_handles` currently mints dispatch and docs independently, and reconciliation can retain docs when dispatch alone changes. Test replacement of dispatch with **unchanged** docs scope and the converse: retire the old association, never pair a stale handle with the replacement and do not serve a partially minted binding. Keep `clay_node/egress.rs`'s single binding snapshot per request.
- [x] Issue a conditional datum command directly, retry it over IRPC, read back the same revision, retract the grant and deny both replay and read. This checks Cabinet's envelope boundary, not dispatch.
- [ ] Test identical business requests over direct, IRPC and real dispatch HTTP, not only a directly mounted XRPC router. Cover retraction, signer mismatch, replay across guests and sibling routines, remint, narrowed kinds including removal, and delegation escalation. `authority/cap.rs` models dependency retraction, not grant expiry; a request deadline cannot test expiry.
- [x] Remove implementation diagnostics from drawer failures (#756). Permission checks distinguish denial from unavailable evidence. Local startup still reports the underlying error. The rest of the protocol, including document failures, still needs the same review.
- [ ] `big_dispatch_core/node.rs`, `big_node_core/{info,anchoring}.rs`, web node views, CLI and errors: remove realm tables, backend connection scopes, group/proxy names, certificate details, raw transport/repository errors. Keep peer diagnostics separate. Ensure list and describe agree on local default after joining someone else's default and upgrading a dual system/default installation.
- [x] `method_lexicon/tests.rs::cabinet_application_boundary` walks reachable built-in request, result (including subscription messages) and error schemas, not the stored datum catalogue. Check generated error vocabulary and snapshot suspect field paths, including repeated uses behind nested references. Review the differences as each slice lands: identifiers for administered grants are legitimate operands, duplicated caller credentials are not. This is a leak inventory, not protection against a leak under a different name.
- [ ] Remove the recorded leaks and add examples for a non-Daytxt app. Decide how to select a second simultaneous membership for one drawer before allowing it; never infer from a profile.

### Cabinet now, consumers later

- [ ] Switch Cabinet method declarations, handlers, `big_cabinet_core/contract.rs` and crate-local schemas together. Delete obsolete methods and generated files. In `nix develop`, review `cargo x guardrails wire --package big_cabinet_core --bless`, `cargo x guardrails api --package <changed-crate> --bless` and their diffs. The workspace wire generator builds consumers: `intxt_core` still passes `capability` in the datum payloads. Run wire, API and lint checks, Clippy and `cargo nextest run -p big_cabinet_core -p big_cabinet` in one build queue. Record downstream breaks rather than accommodating them.

**Deferred until authorized:**

- [ ] Update `big_node_core/lib.rs` registration and `method_lexicon/lib.rs` builtins and boundary snapshot. Split handlers by related operation. Remove obsolete NSIDs, generated files and guest-only DTO copies. Audit manifests and handwritten `big_ndk_ts/src/operation.ts`, `big_ndk/cx.rs`, `micro_lab/drawers/wire.rs`, `micro_intxt/protocol.rs`, `micro_slides/deck.rs`, `clay_{node,cabinet}`, blobs, cartridges, nodules and Intxt. Test typed clients and round trips, not just Rust compilation.
- [x] Use explicit role permissions for Daytxt management and watches instead of successful invite loading. Match creation replies by request generation. Key note drafts and save settlement by `(drawer, doc, datum)` and ignore old editor events (#755).
- [ ] Finish updating `day_cli/cmds/` and `daytxt_core/browser/{session,people,state,document}.rs`. Use the bound actor and scope in the editing context once selectable. Never fall back to Settings for drawer identity. Regenerate CLI reference and examples.
- [ ] Review the combined tip inside `nix develop`: `cargo x guardrails wire --bless` (crate-local schemas), `cargo x guardrails api --package <changed-crate> --bless`, inspect generated diffs, `cargo x guardrails wire`, `cargo x guardrails api --all --check`, `cargo x guardrails lint`, Clippy on affected packages. Batch `cargo nextest run -p big_cabinet_core -p big_cabinet -p big_dispatch -p day_cli` and affected Hive, node and guest tests with [guest prerequisites](../../../src/AGENTS.md). Run `x/check-daytxt.ts -p clay_node -p clay_cabinet -p daytxt_core` and the roster plan's two-node relay scenario. Record exact results and gaps, not just contract generation.

Keep the [ledger](../../scratch/nodule-runtime-ledger.md) follow-ups visible: node-wide dialer unless required here, offline delivery, the published-key rework (multi-connection fix first), hosting renewals, blob `self` references across branches. The freshness subset is in slice 5; the rest of the freshness ADR (unmirrored collection, stopping automatic pull) follows it. Default-drawer protection, sensitivity/information flow and multi-anchor ticket routing are deferred. None is a reason to carry a bad application contract forward.