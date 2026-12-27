---
status: accepted
date: 2026-12-21
alias: ADR 086
related: [references-and-urls, open-versus-serve-and-identity-above-nodes, default-privacy-identity-per-drawer, keyhive-native-invites, voluntary-anchors-and-drawer-reachability, anchor-enrollment-and-sponsorship, invitations-across-disconnected-lifetimes]
---

# Participant identity and drawer association

**Status:** Accepted direction (operator review, 2026-12-22). The datum shapes in §5 are implemented, and
the member list in §2 is written on every grant and removal and read by `listMembers`. Members' documents are
still the provisional placeholder of §4; the independently rooted document of §1 is not built. An
`identity` is shown as claimed: nothing checks its proof.

**Builds on:** [ADR 035: references](2026-11-10-references-and-urls.md),
[ADR 066: open versus serve and identity above nodes](2026-11-28-open-versus-serve-and-identity-above-nodes.md),
[ADR 067: an identity per drawer](2026-11-28-default-privacy-identity-per-drawer.md),
[ADR 077: Keyhive-native invites](2026-12-05-keyhive-native-invites.md) and
[ADR 080: voluntary anchors](2026-12-15-voluntary-anchors-and-drawer-reachability.md).

**Related:** [ADR 080 §2](2026-12-15-voluntary-anchors-and-drawer-reachability.md#2-the-anchor-announces-itself)
defines the anchor datum, [ADR 087](2026-12-21-anchor-enrollment-and-sponsorship.md) the private anchorship
records, and [ADR 077](2026-12-05-keyhive-native-invites.md) and
[ADR 085](2026-12-21-invitations-across-disconnected-lifetimes.md) the invite datums. All of them use the
node address, identity, profile and contact datums defined here. This ADR does not change the general
content listing rules or Keyhive certificate selection.

## Context

A member needs to present themselves within a drawer: a display name, perhaps an identity that is
recognized elsewhere, and, if they serve the drawer to others, where to reach them. A relay needs to
publish and update its own address without receiving general drawer metadata editing power. None of
this is a grant of access to the drawer.

The drawer also needs a list of its people that every member can read, that shows who added and
removed whom, and that still says something about a member who has been removed. Today only managers
can match a member to a profile, through `InviteAdmission` in `ManagerMeta`. Founders have no
profile, and a sponsored relay leaves no record at all.

The drawer authority graph gives a participant a realm proxy group `G''` and a device `D''`.
Membership in a drawer is granted to `G''`, never to a single device key. `Shared` is a drawer
audience role, not a second drawer or an identity namespace. Supplying the proxy itself to `Shared`
would transit whatever authority that proxy later gains, including manager metadata after promotion;
`G''` cannot be the identity document.

Three constraints shape the design:

- A participant must be able to edit what they say about themselves when no manager is online, and
  no other drawer member should be able to rewrite it.
- At admission a manager knows the offered proxy `G''` and its establishment proof, but not a
  document the participant has not created or delivered yet. A manager must never sign an
  authority grant over an arbitrary bidder-supplied document ID.
- Datums that need each other must say so. Relying on two datums happening to sit in one document
  makes every reader guess, and breaks as soon as one of them moves.

An earlier experiment tried to pre-sign a curator Relay attestation before the independent profile
was known. Ordinary Keyhive selection did not transfer an ungranted certificate about that
unknown subject: only certificates in the closure of subjects a recipient already has standing
over are selected. The signature worked once the manager later observed a live Read supply, but
that required another manager sync opportunity. Relaxing general Shared listing to depend on the
association still could not make the dormant certificate arrive. See the
[predelegation spike](../scratch/nodule-runtime-ledger.md#predelegation-spike-2026-12-21).

## Decision

### 1. Separate the participant's document from the authority proxy

A participant publishes what it says about itself in a separate document `P`, founded for that
drawer and never reused in another. It is an ordinary document. In the durable model:

- `P` is independently rooted with `Edit` for that participant's realm proxy `G''` and nobody else.
  The participant's device edits through `G''`.
- `G''` is not `P`. The document's existence, contents or readership must not carry the proxy's
  other or future authority.
- `P` is supplied to `Shared` at `Read`. Through the Drawer node this gives members `Read` and
  relays `Relay`, so **members read it and relays only carry it**. Do not supply it to `Meta`:
  relays read `Meta`. Never use the Edit supply in
  [`members.rs`](../../src/big_cabinet/keyline_drawers/members.rs) to publish `P`.
- No manager, curator or other drawer member is given `Edit` over `P` through the association.
- A relay or other anchor uses the same arrangement. It can read its own document, since its proxy
  edits it, but not the documents of other participants.

The document is a container, not a meaning. Identity, profile, node addresses and the anchor
announcement are separate datums, and each names the others it needs by reference (§5). They may
sit in one document or several.

**Identity and profile are separate.** An identity says who this is, by some method, and what else
they are known as. A profile is display details. A profile may live in another system (an atproto
record, for example) and need not be in the drawer. Neither is authority, and neither is needed to
dial anyone. An identity is optional: without one, a member is simply their realm proxy in this
drawer.

### 2. The member list is a datum per member, keyed by realm proxy

The drawer records its people as `drawer.member/<realm proxy>` datums (§5) in one document rooted
in `Meta`, so members, curators and relays all read it. The descriptor names that document, as it
names the main inventory.

- **It is a record, not a grant.** Keyline standing decides access. An entry without standing
  confers nothing; standing without an entry shows as an unlisted member. Never derive a grant or a
  refusal from the list.
- **Managers write it.** `MemberManagers` holds `Edit` on the document, rewired when the role
  rotates, as for `ManagerMeta`. The descriptor is owner-written and `ManagerMeta` is manager-only,
  so neither could hold the list. The entry is written in the same plan as the grant or revocation
  it records.
- **Everyone is on it**, including the founder and relays. A relay's entry is written by the owner
  who grants its standing, since only an owner can.
- **It doubles as the moderation log.** Who made a change comes from the attribution certificate in
  dmeta, which the drawer's own device key issues
  ([realm proxies](../scratch/realm-proxies-design.md)), so it identifies the manager within this
  drawer and links nobody across drawers. The entry carries no "added by" field that could disagree.
- **Relays see only part of a member.** They read the proxy key, the role and whether the member was
  removed, which they already need to authorize. The `identity` and `profile` references name
  documents they cannot read.

There is no "invited" entry. A manager does not know an invitee's proxy until the bid arrives, and
pending bids belong in `ManagerMeta`, not in front of every member.

**Resolving a participant.** To present the identity or profile that an entry names, check all of:
the entry is current; that proxy has current standing; the named document is controlled by that
proxy (in the durable model, its only Edit root names `G''`); and the viewer has a live Read supply.
A matching ID, a display name or a stale entry does not qualify. Do not add a second general content
index for this, and do not require a manager's later return to make a participant's document
resolvable.

### 3. Make change, removal and substitution explicit

- A participant edits `P` through `G''`; editing it never grants drawer metadata editing and never
  requires a manager to be online.
- **Removed members keep their entry.** Removal sets `removedAt` in the same plan that revokes
  standing. It is a separate field, not a value of `role`, because datum fields merge separately:
  a role change made concurrently with a removal leaves both in place, and the removal still shows.
  Re-admission clears `removedAt` deliberately.
- An entry that says a member is removed while they still hold standing is evidence of a grant that
  should not be live, for example when concurrent role rotations carry a revoked member across.
  Acting on that evidence is deferred; keeping it is not.
- Removal stops resolving the participant's documents in the drawer. It must also revoke any direct
  document grant made for a placeholder (§4). The participant's independently rooted document is
  not owned by the drawer and is not repurposed for another realm.
- Replacing a profile or identity changes the reference in the entry. Document IDs and stable
  identifiers are not reused across unrelated realms.
- A manager or another member must not be able to pass off their own document as the participant's.
  In the durable model the entry alone cannot confer control; a root at `G''` is the evidence.

### 4. Provisional placeholder for the demonstration

For the 2026-12-24 demonstration a simpler placeholder is accepted:

- The admitting manager mints an ordinary drawer-owned document rooted in the Drawer node,
  attests it as a curator (existing `Owned` listing), and grants the new member's realm proxy `Edit`
  on it. It holds a `profile` copied from the bid, and an `identity` if the bid carried one. The
  document, the role grant, the member entry and the admission record are one plan. No new manager
  authority is needed: `MemberManagers` administers `Curators`; existing
  [member-manager coverage](../../src/big_cabinet/keyline_drawers/members/tests.rs) already
  mints, attests and delists drawer-owned documents as a non-owner manager.
- Because the document is rooted in the Drawer, it is reachable from the moment it exists. This
  avoids an inert predelegation and avoids requiring the new member to publish before a manager can
  associate it.
- `InviteAdmission` keeps the placeholder's document ID as `profileDoc`, because removal has to find
  and revoke the direct grant.
- **Known limits:** the document is not independently rooted or a proof that the participant
  authored it. Other Drawer editors inherit `Edit` through the Drawer root, and managers can rewrite
  or replace it. Show it as provisional where the product claims identity.
- **An anchor announcement never goes in a placeholder.** It would let any editor redirect the
  drawer's traffic. A participant that volunteers as an anchor founds its own document as in §1,
  which it can do as soon as it holds standing, without a manager.

Move to the independently rooted document in §1 when profiles can be published and associated
without another manager ceremony; do not reuse the placeholder as a permanent identity.

### 5. Shared datum shapes

Type names below omit the `org.example.daybook.` prefix. A datum names another by the stored form of
an [ADR 035](2026-11-10-references-and-urls.md) datum reference,
`dtxt:datum:<doc>/<type>/<name>`, where `<doc>` may be `self`. References are explicit even when both
datums share a document. Every shape is open: unknown members and union variants are carried, never
refused.

**`nodeAddress/<name>`** — one datum per reachable node, wherever a node must be named: in a
participant's document, an invite, a bid or a private contact.

```json
{
  "contactCard": "<the key this node answers as here>",
  "addresses": ["dnode:iroh:…"]
}
```

- `contactCard` is the individual to authenticate. A node answers as a different individual in each
  drawer, so the same machine has a different card in each place.
- `addresses` is an ordered preference list in the
  [`dnode:` scheme](2026-12-05-keyhive-native-invites.md#4-node-addressing-dnode-and-the-invite-link), whose
  transport tag need not be Iroh. It may be empty: only nodes that serve others publish addresses.
- Each address is named so that several services can point at the ones they use. Anchoring is only
  the first such service.

**`identity/<name>`** — who this is, by one method. The method is an open union so that each can carry
what it needs, such as where a peer-to-peer method is resolved.

```json
{
  "method": {
    "$type": "org.example.daybook.identity.did",
    "did": "did:plc:…",
    "proof": "<optional: the DID's signature over this drawer and realm proxy>"
  },
  "alsoKnownAs": ["at://alice.example"]
}
```

`alsoKnownAs` lists unverified claims. The proof covers the drawer and the proxy, not the document,
so it stays valid when a manager copies the datum from a bid. Publishing the same DID in two drawers
links the person across them, so it is always the person's choice and never a default. A DID method
whose data is itself held in datums is possible later and would be another variant.

**`profile/<name>`** — display details only. Its existing `didClaim` moves to `identity`.

```json
{ "displayName": "Alice" }
```

**`drawer.member/<realm proxy>`** — §2.

```json
{
  "role": "memberEdit",
  "identity": null,
  "profile": "dtxt:datum:<doc>/org.example.daybook.profile/main",
  "removedAt": null
}
```

`role` uses the words of today's `InviteGrantRole` (`memberRead`, `memberEdit`, `curator`,
`memberManager`) plus `owner` and `relay`. These name what a person may do. `RoleKind` names the
drawer's role nodes and stays separate.

**`contact/<name>`** — private to a user, in the owner's configuration drawer
([ADR 056 §3](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md)), so it reaches their
twins when that drawer does.

```json
{
  "petname": "Sam's server",
  "identities": [],
  "nodes": ["dtxt:datum:self/org.example.daybook.nodeAddress/server-1"]
}
```

This is a general-purpose contact, taken from the petname design in Ink & Switch's
[Backchannel](https://www.inkandswitch.com/backchannel/): the user names the contact, nobody else sees
the name, and the list syncs between the user's devices. `petname` is the user's own name for them,
never one the contact supplied. Other private records say what a contact is for by referring to it,
as [ADR 087](2026-12-21-anchor-enrollment-and-sponsorship.md) does. **Never reference a private contact from
a shared drawer**, and do not record automatically that a drawer participant is a particular contact.

## Consequences

- Members can show who is in a drawer, who added and removed them and under what name, without
  manager access. Relays see keys and roles, not names, identities or addresses.
- An address change is an edit to one datum by the node that owns it.
- Managers can admit and associate a participant without holding Edit over that participant's own
  document. Until the placeholder is retired, drawer editors can alter a displayed name.
- Former members' proxy keys and roles stay readable to members and relays. The proxy is unique to
  the drawer, so this reveals past membership here and nothing elsewhere.
- Dmeta must be written with these datums, or the moderation log has no author.
- The target needs a founding-graph change (the member document and its manager grant), its
  rotation, and removal and replacement tests across independent hives. Drawers founded before it are
  not migrated.

## Deferred

- Acting on a removed member who regains standing through concurrent rotations.
- General private messaging, notifications, sealed-sender delivery, public publishing, twins and
  shared owner keyrings. A future twin mechanism must provide its own authorized participation,
  not copy a participant's document or realm proxy.
- Automerge-native content rosters, migration of existing drawers and broad observation
  optimization.
- Public directories, cross-drawer discovery, DID verification and fetching profiles from elsewhere.
