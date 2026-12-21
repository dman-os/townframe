# ADR 086: Participant identity and drawer association

**Status:** Proposed (draft for operator review, 2026-12-21). Records the accepted
provisional placeholder for the 2026-12-24 demonstration and the durable identity
direction.

**Builds on:** [ADR 066: open versus serve and identity above nodes](066-open-versus-serve-and-identity-above-nodes.md),
[ADR 067: an identity per drawer](067-default-privacy-identity-per-drawer.md),
[ADR 077: Keyhive-native invites](077-keyhive-native-invites.md) and
[ADR 080: voluntary anchors](080-voluntary-anchors-and-drawer-reachability.md).

**Related:** [ADR 087: anchor enrollment and sponsorship](087-anchor-enrollment-and-sponsorship.md)
uses the same service-identity shape for a hosted drawer; [ADR 085: invitations across disconnected
lifetimes](085-invitations-across-disconnected-lifetimes.md) carries the placeholder profile with
the admission. This ADR does not change the general content listing rules or Keyhive certificate
selection.

## Context

A member needs to present a profile within a drawer: at least a display name, and later whatever
details that drawer's audience should see. A Relay or anchor also needs a service record that it
can update itself without receiving general drawer metadata editing power. Neither is a grant of
access to the drawer, and neither should be proof that the participant controls a reusable global
identity.

The drawer authority graph gives a participant a realm proxy group `G''` and a device `D''`.
Membership in a drawer is granted to `G''`, never to a single device key. `Shared` is a drawer
audience role, not a second drawer or an identity namespace. Supplying the proxy document itself
to `Shared` would transit whatever authority that proxy later gains, including manager metadata
after promotion; `G''` cannot be the profile document.

Two constraints shape the association:

- A profile must be editable by its participant even when no manager is online, and no other
  drawer member should be able to rewrite it. The independently rooted document therefore gives
  Edit to the participant's realm proxy and only a separate, narrower Read supply to its audience.
- At admission a manager knows the offered proxy `G''` and its establishment proof, but not a
  document the participant has not created or delivered yet. A manager must never sign an
  authority grant over an arbitrary bidder-supplied document ID.

An earlier experiment tried to pre-sign a curator Relay attestation before the independent profile
was known. Ordinary Keyhive selection did not transfer an ungranted certificate about that
unknown subject: only certificates in the closure of subjects a recipient already has standing
over are selected. The signature worked once the manager later observed a live Read supply, but
that required another manager sync opportunity. Relaxing general Shared listing to depend on the
association still could not make the dormant certificate arrive. See the
[predelegation spike](../scratch/nodule-runtime-ledger.md#predelegation-spike-2026-12-21).

## Decision

### 1. Separate the identity document from the authority proxy

Each participant in a drawer has a separate profile document `P`, founded for that drawer and
never reused in another. In the durable model:

- `P` is independently rooted with `Edit` for that participant's realm proxy `G''`. The
  participant's device edits through `G''`.
- `G''` is not `P`. The document's existence, contents or readership must not carry the proxy's
  other or future authority.
- The audience that may read the profile receives a separate supply capped at `Read`, not Edit.
  Supplying `P` to `Shared` makes it readable to that role's audience; a narrower audience uses
  its own Read supply. Never use the Edit supply in
  [`members.rs`](../../src/big_cabinet/keyline_drawers/members.rs) to publish an identity.
- No manager, curator or other drawer member is given `Edit` over `P` through the association.
- A Relay or anchor uses the same shape for its own service document: an independently rooted
  document with `Edit` for its realm proxy and a deliberate Read supply to the drawer audience
  that needs its service details. It does not receive general drawer metadata editing power.
  This is the document required by [ADR 087 §2](087-anchor-enrollment-and-sponsorship.md).

Display claims, optional `did:key` values and service addresses are data in `P`, not authority
and not prerequisites for dialing. A service-only identity may have no human profile fields, and
a participant profile may have no advertised endpoint.

### 2. Keep association distinct from authority and from content listing

The drawer needs to know which profile document belongs to which participant or service. Record
that as an **association** between the realm principal (or its membership) and the document ID:

- The association is a drawer decision, not a grant over `P`. It does not confer read access to
  the document and cannot substitute for a Keyline root or supply.
- It must be readable by the audience that resolves profiles (including a Relay where the service
  record is meant to be relay-readable) without exposing the profile body or private bid details.
  `ManagerMeta` is manager-only and a descriptor is owner-written, so neither is sufficient alone
  for non-owner managers to maintain associations.
- To resolve a participant profile, check all of: the association names current document `P` and
  the intended realm principal; that principal has current membership/standing; the document is
  controlled by that principal (in the durable model, its Edit root names `G''`); and the viewer
  has a live Read supply for this audience. An arbitrary document with a matching ID or subject,
  a display name, or a stale association does not qualify.
- Associations are not general content listing. The existing listing rules continue to decide
  which documents appear as drawer content and when they lapse. Do not add a second general
  content index merely for profile discovery, and do not require a manager's post-publication
  return to make a participant-owned profile resolvable.
- The exact record layout awaits the forthcoming Automerge-native content/roster migration. The
  first implementation needs an explicit typed association with the validation, revocation and
  concurrency properties above; it is not a parallel generic listing service.

### 3. Make change, removal and substitution explicit

- A participant edits their own `P` through `G''`; editing a profile never grants drawer metadata
  editing and never requires a manager to be online.
- Removing a participant or withdrawing an association stops resolving that profile in the
  drawer and removes any drawer-derived Read audience. The participant's independently rooted
  document is not owned by the drawer and is not silently repurposed for another realm.
- Replacing a profile uses a new document ID and association. Old documents are not automatically
  promoted or aliased, and document IDs or stable identifiers are not reused across unrelated
  realms.
- A manager or another member must not be able to pass off their own document as the
  participant's profile. In the durable model, an association alone cannot confer control, and a
  participant's root at `G''` is the evidence of control.
- Leaving a drawer must not leave a direct profile-read or edit edge behind. Removal paths must
  retire the association and any direct document grant made for a placeholder, as well as the
  role membership.

### 4. Provisional placeholder for the demonstration

For the 2026-12-24 demonstration, until the durable association and roster work lands, a simpler
placeholder is accepted:

- The admitting manager mints an ordinary drawer-owned document rooted in the Drawer node,
  attests it as a curator (existing `Owned` listing), and grants Alice's realm proxy `Edit` on
  that document directly from the document. The grant and profile can be part of the admission
  flow. No new manager authority is needed: `MemberManagers` administers `Curators`, and its
  effective authority composes through that role; existing
  [member-manager coverage](../../src/big_cabinet/keyline_drawers/members/tests.rs) already
  mints, attests and delists drawer-owned documents as a non-owner manager.
- Because the document is rooted in the Drawer, it is reachable through the Drawer from the
  moment it exists. Ordinary sync carries the root, grant and attestation, existing Owned listing
  applies, and Relays can select its ciphertext. This avoids an inert predelegation and avoids
  requiring Alice to publish to `Shared` so a manager can return.
- **Known limits:** the document is not independently rooted or a proof that Alice authored it.
  Other Drawer editors can inherit `Edit` through the Drawer root, and managers/owners can
  rewrite or replace it. The direct grant is independent of membership unless removal explicitly
  revokes it. Treat the document as a provisional drawer-owned profile, never as Alice's reusable
  identity, and show it as provisional where the product claims identity.

The placeholder is a demonstration compromise, not a change to Keyhive certificate selection or
to general Shared listing. Migrate it to the independently rooted document in §1 when profiles
can be published and associated without another manager ceremony; do not reuse the placeholder
document as a permanent identity.

## Consequences

- A participant can own and edit their profile through their realm proxy, while the profile
  remains readable to the intended drawer audience and Relay servers see ciphertext only unless
  explicitly supplied a service record.
- Managers can admit and associate a participant without holding Edit over the participant's
  profile or seeing general metadata keys. The drawer can discover and present profiles without
  making them ordinary listed content.
- The target design needs a typed association surface, validation against current standing and
  roots, and removal/replacement tests across independent hives. Until those exist, the
  placeholder gives the demo a working profile at the cost of drawer-level editability and
  manager custody, so its limits must stay visible.
- Invitations still need to deliver the admission and any profile reference when the manager and
  participant are never online together; that belongs to ADR 085, not this ADR.

## Deferred

- General private messaging, notifications, sealed-sender delivery, public publishing, twins and
  shared owner keyrings. A future twin mechanism must provide its own authorized participation,
  not copy a profile document or realm proxy.
- Automerge-native roster layout, migration of existing drawers, moderation integration and broad
  observation optimization. This ADR defines the authority and association invariants those
  surfaces must preserve.
- Public directories, cross-drawer discovery and arbitrary DID verification.
