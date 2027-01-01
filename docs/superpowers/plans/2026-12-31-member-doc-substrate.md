# Member-document substrate and the identity/profile seam

Status: design for [Cabinet protocol slice 5](2026-12-30-cabinet-protocol.md#slice-5--identity-and-profiles)
and [Automerge rosters §5](2026-12-30-automerge-rosters.md#5-participant-controlled-data-and-separate-services).
Fresh state only. Supersedes the manager placeholder of
[ADR 086 §4](../../adrs/2026-12-21-participant-identity-and-drawer-association.md#4-provisional-placeholder-for-the-demonstration)
and the singleton of `own_profile.rs` / `member_profile.rs`.

## The question: how independent is the identity/profile layer?

**Very.** intxt calls **no** Cabinet identity/profile API today. A read of `intxt_core`,
`intxt_nodule` and `micro_intxt` finds zero uses of `ownProfile`, `changeProfile`, `fetchProfile`,
`presentProfile`, `describeProfile`, `DrawerMember`, `MemberId`, endorsement or attestation. intxt
already composes the way a future identity system would:

- it treats writer identity as **opaque** (`Commits.writer` is an actor uuid, "an attested actor");
- it copies `DatumAuthor.url` verbatim into a sources record, doing no verification or profile lookup;
- it composes content with generic `DatumReference` / `ReferenceDocId::Concrete|SelfDoc` / `DatumPin`;
- it installs its own record schemas through its cartridge and reads/writes datums with
  `readDatums` / `writeDatums`.

All of the coupling lives **inside Cabinet**, not between Cabinet and intxt:

| Coupling | Where | Disposition |
|---|---|---|
| did:key-only Ed25519 proof verification | `big_cabinet_core/profile.rs` (`DidKey`, `Profile::verify`, `IdentityScope::proven_by`) | move to intxt (interpretation) |
| `Identity` / `IdentityMethod` / `Did` datums | `big_cabinet_core/anchoring.rs` | move to intxt (interpretation) |
| `list_members` decodes `Profile`/`Identity`, computes `Claimed/Unavailable/NotPresented`, `display_name`, `identity_did` | `keyline_drawers/members/record.rs` | strip to neutral rows |
| manager placeholder founding + `present_profile` manager writes | `keyline_drawers/member_profile.rs`, `invites/manage.rs` | delete; participant-controlled doc |
| singleton own-profile drawer + ticket | `keyline_drawers/own_profile.rs`, `realm/invites.rs` | delete |
| profiles service family | `big_cabinet_core/drawer/service/profiles.rs`, `host_service.rs` handlers | delete |

So the layer is independent **once Cabinet's surface is neutral**: a participant-controlled member
document, a signed drawer/member/document binding, generic references, and generic datum read/write.
Nothing in intxt blocks the move; the work is removing Cabinet's interpretation, not rewiring intxt.

## The seam

**Cabinet owns the substrate** (neutral to any identity method):

1. **Member document** — a participant-controlled document per (drawer, member). Its only `Edit`
   root is the member's realm proxy `G''`; it is supplied to `Shared` at `Read` (members read it,
   relays only carry it). No manager, curator or other member holds `Edit` through the association.
   It is a **container, not a meaning**: Cabinet never interprets its datums.
2. **Binding** — the `drawer.member/<proxy>` row names the member document with a generic
   `DatumReference`. The row is manager-written (the member list is `MemberManagers`-editable) and
   commits in the same plan as the grant it records. The binding is *registered*, never a grant of
   authority over a bidder-supplied document.
3. **Binding verification** — before following a member-document reference, check all of: the row is
   current; the proxy has live Keyline standing; the named document's **only `Edit` root names the
   proxy**; and the viewer has a live `Read` supply. This is the same grant-graph inspection
   `verified_roster_source` already does (`hive.delegations_about` + root-edge checks). A matching
   ID, a display name or a stale row does not qualify.
4. **Generic read/write** — the participant writes arbitrary admitted datums into its own member
   document through the existing revision-guarded `readDatums` / `writeDatums`, with schema admission
   via the application's cartridge. Cabinet supplies no identity/profile-specific write path.

**intxt (or any future identity system) owns interpretation:**

- the DID/endorsement/verification crypto (`profile.rs`), the `Identity` / `Did` / `DrawerProfile`
  datums, and the per-drawer disclosure choice;
- it ships these as its own cartridge Lexicons and reads/writes them in member documents through the
  generic substrate above;
- it resolves identity control, membership association and profile endorsement **separately**, per
  the [identity ADR](../../adrs/2026-12-30-identities-and-optional-profiles.md) decision 5.

A second identity provider needs no Cabinet change: admission and the roster never import a profile
format, container layout or DID method.

## Data model

`drawer.member/<proxy>` (the `DrawerMember` datum, fresh shape):

```json
{ "role": "memberEdit", "doc": "dtxt:datum:<member-doc>/…/main", "removedAt": null }
```

- `doc` is the generic binding to the participant-controlled member document. It replaces the
  placeholder-era `identity` / `profile` reference fields: those were interpretation, and they move
  into the member document as application datums.
- `role`, `removedAt` and the moderation semantics are unchanged (ADR 086 §2–3): a record, not a
  grant; removal sets `removedAt` in the revoking plan; re-admission clears it.

The member document holds whatever the application admits, for example intxt's:

- `DrawerProfile = Name | Identity { identity } | Profile { identity, profile }` — the per-drawer
  disclosure selection; absent means nothing shown; no optional name on the latter two;
- the `identity` / `profile` datums themselves when the participant keeps them here, or generic
  references to them elsewhere (a private drawer, a shared/multi-agent drawer, an external record);
- the member's own `docTicket` (the ticket move, below);
- any other admitted application datums.

Cabinet decodes none of these. `listMembers` returns neutral rows: `member`, `role`, `standing`,
`removedAt`, and the opaque `doc` reference string.

## Creation and registration

The member document is **participant-controlled**: its only `Edit` root is the member's realm proxy
`G''`, and it is supplied to `Shared` at `Read`. **The participant founds it itself; the manager never
does.** Keyhive's founding rule (`founder_starts_history`) requires the founder to reach a root audience
at `≥ Edit` after attenuation. The only `Edit` root is `G''`, and the `Shared Read` root attenuates to
`Read`, so the sole principal that can start such a document's history is one that reaches `G''` at
`Edit` — the participant's own steward (root Admin of `G''`) or device (an `Edit` member). A manager has
no reach to a joiner's proxy, so **a manager founding a joiner's container is refused**
(`CreateError::Refused` / `PlanError::Founding`). This was verified against the fork; the earlier
"manager founds the joiner's empty container" decision is unimplementable and is withdrawn.

- **Founder.** At founding the founder creates its own member document rooted
  `[own proxy Edit, Shared Read]` and registers the binding in its own `drawer.member` row in the
  founding plan. The founder's steward reaches its own proxy (root Admin, founded in the same batch), so
  the founding is allowed; the founder's device signs the member-list record. No disclosure is founded
  by default.
- **Joiner.** The bidder **premint**s its own realm proxy and an **empty** member document rooted
  `[own proxy Edit, Shared Read]`, and carries the serialized Keyline certificates for both in the bid
  payload — the same shape as the new keyhive `PublishedKey`, whose `events` the importer ingests. The
  accepting manager ingests the certificates, verifies control + authorship + standing + viewer Read,
  and records the binding at admission, **without simultaneous online presence** (ADR 085
  disconnected-lifetime admission). This is rosters §5 / protocol slice 4's bid-carried participant
  document, and it is the direction the operator chose for the automerge-roster migration: the
  manager-minted placeholder was explicitly interim ("a placeholder solution until we migrate to
  [automerge rosters]"), not the target.

The joiner path must solve three invite-mechanics points the earlier adversarial review flagged, which
are in scope here because keyhive leaves no alternative: **Shared-id delivery** (the bidder needs the
target's `Shared` node id to root its container, so the invite carries it), **member-doc placement
outside the bid realm** (a doc rooted inside the bid realm trips the usher's `Ambiguous` refusal), and
**certificate arrival** (the bid carries the founding + `doc→Shared` root certificates so the manager can
import them before binding). Control stays exclusively the participant's (`Edit` root = `G''`); the
manager imports and binds but holds no `Edit` and writes no content.

## Binding verification (control **and** authorship)

Before following a member-document reference, check all of:

1. the row is current and the proxy has live Keyline standing;
2. the named document is a `Known::Document` (re-evaluate on the access feed while `Delegated`);
3. **control** — the only live `Edit` root names `G''`: a `doc→G''@Edit` root edge exists, and no other
   live edge grants `Edit` (or conveys `≥ Edit`) on the document to anyone else. This is stricter than
   the roster check, which tolerates a Curators `Edit` edge;
4. **authorship** — the founding history is empty, **or** the founding change's dmeta author is an
   `Edit` member of the proxy. Control alone is not authorship: a malicious manager could found a doc
   rooted at the victim's `G''` and pre-stage forged content, and the control check would pass. The
   empty-founding-or-proxy-author rule closes that hole (ADR 086 §3's "root at `G''` is the evidence"
   proves control, not authorship);
5. the viewer has a live `Read` supply.

A matching ID, a display name or a stale row does not qualify. This is the same grant-graph inspection
`verified_roster_source` already does (`hive.delegations_about` + root-edge checks), extended with the
authorship rule.

## Removal, rotation, substitution

- **Rotation** rewires the member-list `Edit` grant and the drawer-role grants as today; it does not
  touch member documents, whose `Edit` root is the participant proxy, not a drawer role.
- **Removal** revokes standing and sets `removedAt`. Resolution then fails the standing check, so the
  binding stops resolving. There is **no drawer-side grant to revoke**: the supply is `doc→Shared`,
  issued by the document, which the manager has no authority to revoke. The placeholder-era
  `revoke_profiles` path (revoking a `who→doc` grant found via `ManagerMeta.profile_doc`) is deleted
  with the placeholder. Members who already hold the document keep reading it through `Shared` —
  "whoever has read it can keep it" — but the row no longer resolves, and the removed member's `Edit`
  root is its own, so the drawer cannot repurpose the document. This is decided explicitly, not left
  to a revocation that cannot happen.
- **Substitution / forgery** fails verification: the named document's only `Edit` root must be the
  proxy and its founding must be empty or proxy-authored, so a manager or another member cannot pass
  off their own document as the participant's.

## Ticket move and freshness (lands with the member document)

Per the operator decision of 2026-12-31 (ledger, "Reader identities"): the member writes its own
`docTicket` in its participant-controlled member document; a bid may carry one for review but nobody
copies it; manager-held tickets in `ManagerMeta` and `present_profile`'s manager requirement are
deleted. Interim costs are accepted until published keys land (members hold each other's reader
signing keys; concurrent fetches still disconnect). **ADR tension to resolve:** identity ADR decision 5
still says "never publish a reader signing bundle to members"; the operator's 2026-12-31 decision
accepts exactly that as the interim, so decision 5 must be amended to record the interim acceptance and
the published-keys target — the seam should not ship contradicting its own cited ADR. The freshness
subset (last-full-sync record, latest-content-source tag, staleness mark committing with the cursor
advance, fetch-on-open) ships with this move so a member-visible ticket does not trade the manager dance
for a permanently stale profile. Published keys (fetcher-as-identity, multi-connection fix first) remain
the later target.

## What is deleted / moved

- Delete `own_profile.rs`, `member_profile.rs`, the singleton `realm/invites.rs::own_profile` row, and
  the `drawers.profiles` family (`describeProfile`, `changeProfile`, `fetchProfile`, `presentProfile`)
  with their `host_service` handlers and `PresentedAs` / `ProfileFetch` types.
- Strip `list_members` to neutral rows; drop `MemberEntry.{verification, display_name, identity_did,
  profile_ref}` interpretation fields (keep the opaque `doc` reference).
- Move `profile.rs` crypto and the `Identity` / `IdentityMethod` / `Did` datums out of
  `big_cabinet_core` into the interpretation layer (intxt), along with the `DrawerProfile` selection
  datum. Cabinet keeps `DatumReference`, `DrawerMember`, the member-list writes and the binding
  verification.
- Invites keep carrying an opaque offered disclosure for reviewer display, but admission no longer
  imports a profile format or verifies a DID; bid disclosure and membership are validated independently.

## Phasing

> **Implementation status (this chunk).** The substrate core lands first: participant-controlled member
> documents (founder supplies its own at founding; the manager founds the joiner's empty container at
> admission), the `doc` binding, neutral `listMembers`/`MemberEntry`, `member_profile.rs` and the
> `fetchProfile`/`presentProfile` methods deleted, and `revoke_profiles` removed (removal stops
> resolving via the standing gate). The singleton `own_profile.rs` + `describeProfile`/`changeProfile`
> and the bid's reviewer-display (`bid_profile`/`ProfileReading`) are **kept for now** as the
> interpretation layer; they move to intxt together in the interpretation-move chunk, so Cabinet is not
> left with a half-dead singleton. Binding control+authorship verification is implemented as
> `OpenDrawer::verify_member_doc` (standing, `Known::Document`, sole-`Edit`-root control, empty-or-proxy
> authorship of the founding, viewer Read) and exposed as the neutral `resolveMemberDoc` query
> (`OpenDrawer::member_doc` reads the current row, then verifies). The ticket move follows.

1. **Substrate core** — participant-controlled member document (founder supplies its own; manager founds
   the joiner's empty container), the `doc` binding, control+authorship verification, neutral
   `listMembers`, delete the singleton APIs and manager placeholder, rework `revoke_profiles`.
   Regression tests: Read-only joiner edits its own doc offline; wrong drawer / forged pointer /
   pre-staged-content founding / co-editor on a member doc refused; removed member stops resolving;
   relay carries but cannot read; rotation leaves member docs intact. **Wire caveat:** `MemberEntry` is
   consumed by `daytxt_core/browser/{people,feed,storm}.rs`; stripping its interpretation fields breaks
   those consumers, consistent with this stack's deliberate downstream-break-until-authorization
   approach (recorded in the ledger), not a reason to defer the neutral surface.
2. **Ticket move + freshness subset** — member-written `docTicket`, delete manager-held tickets,
   freshness facts with the cursor advance.
3. **Interpretation move** — `profile.rs` + identity datums + `DrawerProfile` into intxt; intxt ships
   its cartridge Lexicons and reads/writes them through the substrate. Demonstrates the seam end to end.
4. **Offline binding certificates** (rosters §5 evaluation) and published-keys reader target — later.

Consumer changes, tests and rollout wait for explicit authorization, per the protocol plan.
