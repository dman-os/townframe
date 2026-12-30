---
status: superseded
superseded_by: [identities-and-optional-profiles]
date: 2026-12-28
related: [participant-identity-and-drawer-association, keyhive-native-invites, invitations-across-disconnected-lifetimes, a-core-text-datum-titles-documents-and-drawers]
---

# Key DIDs and a referenced profile document

**Status:** Superseded on 2026-12-30 by [independent identities and optional profiles](2026-12-30-identities-and-optional-profiles.md). Retained for the deployed `did:key` verification and ticket mechanism, not as a singleton requirement.

**Original proposal (2026-12-28):** Revises the profile and identity-verification design in
[participant identity and drawer association](2026-12-21-participant-identity-and-drawer-association.md)
(ADR 086). ADR 086's `nodeTicket`, `identity`, `identity.did`, `profile` and `drawer.member`
datums are built, but profiles are still provisional drawer-owned placeholders (§4 of ADR 086) and
`identity.did.proof` is unchecked.
A node founds and presents its own profile, and a manager fetches and checks it (§1, §5). Whoever
manages a drawer can also present a profile to it as a member (§5).

For the **reader mechanism without point reads**, this ADR intentionally reuses the existing
invite-drawer setup (`found_temporary`, frozen `PrekeyBundle` reader, `open_invite` fetch flow) so
referenced profiles work today without waiting for point reads or published-key reader secrets. The
interim key-rotation exposure that inherits is recorded explicitly in §6 and remains the top
priority invite/reader fix to design alongside offline invitations.

## Context

Three facts force this design:

- `SubmitInviteBid` today accepts a hand-typed `display_name: Option<String>` and writes a
  copy of `Profile { displayName }` into the bid doc (`src/big_cabinet/keyline_drawers/invites/document.rs`).
  Admission then mints a drawer-owned placeholder document holding that copy
  (`src/big_cabinet/keyline_drawers/invites/manage.rs`), so the same person gets a fresh,
  disconnected profile in every drawer they join.
- Copying profile data into every drawer does not scale: one profile edit becomes an update in
  every drawer the person belongs to, and copies drift apart.
- `OpenDrawer::read_reference` (`src/big_cabinet/keyline_drawers/members/record.rs`) currently
  checks `self.readable_by_realm(document)` using the drawer's own steward. A drawer steward holds
  **no standing** on an independently rooted profile drawer, and without point reads a bare
  `DatumReference` carries neither the profile drawer's `DrawerRef`, nor a reader credential, nor
  an anchor address to fetch it from.

We also do not need general DID resolution (discovering where a DID's documents live): the bid and
the drawer's manager records carry a ticket to the profile. What a reader needs is narrower: given
a realm proxy, an identity claim, and a profile ticket, fetch the profile document and verify
locally that **`proxy ↔ did:key ↔ profile_doc`**.

## Considered options

- **Copy the profile into each drawer at admission.** Rejected: the thousand-updates problem, drift
  across drawers, and provisional custody where drawer editors can overwrite a member's profile.
- **Resolve DIDs generally.** Rejected for now: invents a discovery network to answer a question
  the profile ticket already answers.
- **Wait for point reads and published-key reader secrets before specifying referenced profiles.**
  Rejected: leaves bids on hand-typed names and placeholder custody indefinitely, when the existing
  invite-drawer reader setup already handles fetching one small read-only document.
- **`did:key`, one referenced profile document in an invite-style read-only drawer, and an explicit
  `docTicket` datum carrying today's interim `PrekeyBundle` behind an open union (chosen).**
  Works immediately on today's `big_hive` / `keyline_drawers` machinery; when published-key reader
  secrets land alongside offline invites, a new union member drops into `docTicket.access`
  without changing `invite.bid`, `drawer.member` or `profile`.

## Decision

### 1. The profile drawer layout (reusing the invite-drawer setup)

A person's profile lives in its own small read-only drawer, founded with the same pattern as
`KeylineDrawers::found_temporary` (`src/big_cabinet/keyline_drawers/invites.rs`):

- A fresh drawer node and its `Meta`-rooted `DrawerDescriptor` (`accepts: [Owned]`,
  `realmDefault: false`).
- Private `owner_steward` + `owner_device` held by the profile owner (so only the owner holds
  `Edit` on the profile document).
- A single content document (`profile_doc`, reserved up front with `hive.reserve_doc()` so its
  `DocId` is known before signing) rooted in the profile drawer node at `Edit` and attested into
  the drawer.
- One frozen reader individual (`reader_bundle: PrekeyBundle`) granted `Power::Read` on the profile
  drawer — the exact mechanism `issue_invite` uses today.
- Anchor hosting/serving: the owner (or an enrolled anchor/mother) holds and serves the profile
  drawer under its `NodeTicket` (`contactCard` + `dnode:iroh:...` `addresses`).

A node has one profile, founded by the first `profiles.changeProfile`
(`src/big_cabinet/keyline_drawers/own_profile.rs`). The `did:key` is the key of a separate individual
that signs claims and has no standing anywhere, so the drawer's founder can be replaced without
changing who the person is. The profile's own ticket is kept in the profile drawer's `ManagerMeta`,
which the reader cannot read; the node's database holds only ids.

`profile_doc` carries:

| Slot | Datum | Purpose |
| --- | --- | --- |
| `org.example.daybook.profile/main` | `Profile` (revised, §2) | Attestation binding `did:key` → `profile_doc` |
| `org.example.daybook.text/title` | `TextDatum` (text ADR) | Display name (`mime: "text/plain"`) |
| `org.example.daybook.text/description` | `TextDatum` (text ADR) | Optional bio/about (`mime: "text/plain"` or `"text/markdown"`) |

Both `title` and `description` are separate core text datum items. Editing them never touches the
attestation and never requires re-signing or updating any drawer that references the profile.

### 2. Revised `org.example.daybook.profile` and attestation

Type names omit the `org.example.daybook.` prefix. Every object flattens `Extra`; every union is
open with `Unknown(UnknownMember)`.

**`profile/main`** (replaces `displayName`-only `Profile` in `src/big_cabinet_core/profile.rs`):

```json
{
  "attestation": {
    "$type": "org.example.daybook.profile.didKeyAttestation",
    "did": "did:key:z6Mk…",
    "subject": "dtxt:datum:<profileDocId>/org.example.daybook.profile/main",
    "signature": "<unpadded base64url Ed25519 signature>"
  }
}
```

- `attestation` is `Option<ProfileAttestation>` (nullable, open union, currently one member:
  `org.example.daybook.profile.didKeyAttestation`). Future DID methods or Keyhive-native proofs
  add new union members without changing `profile`.
- `displayName: Option<String>` may remain as an optional deprecated legacy field while existing
  placeholder profiles are read, never written for new attested profiles. Readers prefer
  `org.example.daybook.text/title` on `profile_doc` and fall back to `profile.displayName` only
  when `text/title` is absent.

**`profile.didKeyAttestation`** (declared with `authority = Profile::ID`):

- `did`: a `did:key:` identifier encoding an Ed25519 public key (multibase base58btc `z`,
  multicodec prefix `0xed 0x01`, 32-byte key). Other DID methods remain representable as claims on
  `identity`, but only Ed25519 `did:key` verifies under this ADR.
- `subject`: the **concrete** (never `self`) `DatumReference` pointing at this exact
  `org.example.daybook.profile/main` slot:
  `dtxt:datum:<profileDocId>/org.example.daybook.profile/main`. Using the concrete `DocId` (known
  from `hive.reserve_doc()` before writing) prevents copying a valid attestation into a different
  document.
- `signature`: unpadded base64url Ed25519 signature by the `did:key` private key over the exact
  domain-separated bytes:

  ```text
  b"daybook.profile.attestation.v1\0" || did_utf8 || b"\0" || subject_canonical_utf8
  ```

Signing the reference rather than the contents avoids self-reference: write authority on
`profile_doc` (only the owner holds `Edit`) protects subsequent edits to `text/title` and
`text/description`, and changing display text never invalidates the attestation.

### 3. `org.example.daybook.identity` and the proxy binding (closing the spoof gap)

`profile.attestation` alone only proves **`did:key` ↔ `profile_doc`**. Without a second link, a
malicious bidder who holds Alice's profile ticket could paste Alice's `did:key` and Alice's
`docTicket` into their own bid and pass the profile attestation check!

The second link is the existing `org.example.daybook.identity` + `org.example.daybook.identity.did`
datum (`src/big_cabinet_core/anchoring.rs`, ADR 086 §5):

```json
{
  "method": {
    "$type": "org.example.daybook.identity.did",
    "did": "did:key:z6Mk…",
    "proof": "<unpadded base64url Ed25519 signature>"
  },
  "alsoKnownAs": ["at://alice.example"]
}
```

This proves **`did:key` ↔ realm proxy** (`offeredGroup`), completing the chain
`proxy ↔ did:key ↔ profile_doc`:

- **Why a bid cannot sign the target `DrawerId`:** by ADR 077 privacy design, an invite link never
  carries the target `DrawerId` — it carries `targetCommitment = H(targetDrawerId, nonce)` and
  `nonce`.
- **Canonical signed bytes for `identity.did.proof` in an invite bid:**

  ```text
  b"daybook.identity.did.bid.v1\0" || did_utf8 || b"\0" || target_commitment_b64url || b"\0" || offered_group_str
  ```

  On admission, the manager knows `target_commitment` and `offered_group` from the invite record
  and bid, so it verifies the proof directly. For non-invite direct association (where the drawer
  id is already known to the member), the proof covers the drawer id in place of the commitment:

  ```text
  b"daybook.identity.did.v1\0" || did_utf8 || b"\0" || drawer_id_str || b"\0" || proxy_key_str
  ```

- `alsoKnownAs` remains unverified and confers nothing.
- Binding is per-drawer and explicit: presenting the same `did:key` and `profile_doc` in two
  drawers links them only by the participant's choice at each bid/admission. A matching DID or
  name never auto-binds a profile across drawers.

### 4. New datum: `org.example.daybook.docTicket`

Without point reads, a bare `DatumReference` is not fetchable by a node that holds no standing on
the profile drawer. A `docTicket` datum (`DocTicket` in `src/big_cabinet_core/doc_ticket.rs`) bundles
the three separate facts required to fetch and read one document from an invite-style read-only
drawer: **which drawer/doc**, **which reader credential**, and **where to dial**.

```json
{
  "drawer": "<DrawerId GroupKey>",
  "descriptor": "<DocId>",
  "doc": "<DocId>",
  "access": {
    "$type": "org.example.daybook.docTicket.prekeyBundle",
    "bundle": "<unpadded base64url PrekeyBundle bytes>"
  },
  "via": [
    "dtxt:datum:self/org.example.daybook.nodeTicket/profile:0"
  ]
}
```

Rust shape (following `lexicon-authoring`):

- `drawer: DrawerId` — the profile drawer's node key.
- `descriptor: Option<DocId>` — the drawer's descriptor document. It is a hint and proves nothing: a
  node that has never seen the drawer goes straight to it instead of walking the drawer's reverse
  closure (`descriptor_by_edge`), and §7 checks that it names `drawer`. It is optional so that the
  field can simply be left out once `DrawerDescriptor` folds into the drawer document.
- `doc: DocId` — the document inside `drawer` to fetch and read (`profile_doc`).
- `access: DocAccess` — open union with `#[datum(other)] Unknown(UnknownMember)`:
  - `org.example.daybook.docTicket.prekeyBundle` (`PrekeyBundleAccess { bundle: String, extra }`,
    interim): unpadded base64url `PrekeyBundle` bytes for a frozen read-only individual granted
    `Power::Read` on `drawer` — the same payload as `InviteLinkV1::reader_bundle`.
  - Reserved for the later combined reader-keys + offline-invites ADR: a `publishedKey` variant
    carrying only the share secret (no signing key). Adding it requires no change to `docTicket`,
    `invite.bid` or `drawer.member`.
- `via: Vec<DatumReference>` — references to `org.example.daybook.nodeTicket` datums naming the
  endpoint(s) serving `drawer`, in the document that holds the ticket. They **must** use
  `ReferenceDocId::SelfDoc` with empty heads and tag `org.example.daybook.nodeTicket` (the
  existing rule in `src/big_cabinet/keyline_drawers/invites/document.rs::resolve`) so a hostile
  peer cannot turn a foreign reference into a read of unrelated local data. Whoever copies a ticket
  into another document copies its `nodeTicket` datums with it. A ticket with an empty `via` reads
  only what is already held.
- `extra: Extra` — open object.

Bounds, checked before anything is dialed: 8 `via` entries and 8192 characters of `bundle`, and per
`nodeTicket` those of `invites/document.rs::contact` (8 `addresses` of at most 8192 characters each,
65536 characters of `contactCard`). A ticket over a bound is `Invalid`.

### 5. Revised `invite.bid`, `SubmitInviteBid` and `drawer.member`

**`org.example.daybook.invite.bid`** (existing fields kept; semantics clarified):

- `profile: Option<DatumReference>` — now points at a self-doc `docTicket` slot
  (`dtxt:datum:self/org.example.daybook.docTicket/profile`) in place of a self-doc copied
  `Profile { displayName }`. Legacy bids pointing at `org.example.daybook.profile/<slot>` may
  still be accepted during migration and rendered as `Claimed`.
- `identity: Option<DatumReference>` — continues to point at
  `dtxt:datum:self/org.example.daybook.identity/claim`, now carrying `did:key:…` and `proof`
  binding `(did, target_commitment, offered_group)` (§3).
- The bid document also stores the `org.example.daybook.nodeTicket/profile:0` (etc.)
  datum(s) referenced by `docTicket.via`. The bidder's own node is named for a direct invite. For a
  hosted one it is the invite's host, which keeps the profile's drawer until the bid expires, so the
  profile can be read after the bidder has left.

**`SubmitInviteBid` / `InviteBidView` / `InviteAdmissionView`:**

- `SubmitInviteBid` gains `presentProfile`. The node makes the ticket and the proof itself: the proof
  covers `offeredGroup`, which exists only once the bid is being made, so a caller could not supply
  it. `displayName` stays for a bidder without a profile and produces a `Claimed` one; the two are
  not accepted together.
- `InviteBidView` and `MemberEntry` gain `verification` (§7) alongside `displayName`, which is read
  from `profile_doc`'s `org.example.daybook.text/title`. `InviteAdmission` keeps the name as it was at
  the decision, for the history after the bid drawer expires.
- `listInvites` and `listMembers` answer from what is held and never wait for the network, so a profile
  is `Unavailable` until `profiles.fetchProfile` has brought it here. Admission does not wait for it
  either.
- Showing or changing the node's own profile, or presenting it, needs a caller that is not limited to
  some drawers, or one that may administer them all.

**Where a member's ticket is kept:**

A member's `docTicket` is stored in the drawer's **`ManagerMeta`** document, which owners and member
managers alone read, keyed by the member's proxy, with the `nodeTicket` datums its `via` names beside
it. It is **not** in the member list, and not in a document rooted in `RoleKind::Sensitive`.

The reason is what the interim ticket carries. `prekeyBundle` is the reader's whole individual,
**signing key included**, so whoever reads the ticket can sign as the reader and lock every other
holder out (§6). `member_list` is rooted in `Meta`, which `Relays` read, and a `Sensitive` document is
read by every member. Neither is a set of people the profile's owner handed that key to.

**The consequence is that ordinary members cannot resolve each other's profiles through the ticket.**
Only owners and member managers can. An ordinary member sees the name the profile had for the manager
who admitted them, as `Claimed`, and not a later one. This lasts until an `access` member that carries no signing key exists; a ticket with
only such an access may then be kept where members read it.

`drawer.member.profile` in `member_list` may still hold the concrete `DatumReference`
`dtxt:datum:<profileDocId>/org.example.daybook.profile/main` (ADR 086 §2). It names the document and
gives no way to read it.

On admission the manager copies the ticket, its `nodeTicket` datums and the `identity` into the
`ManagerMeta` document at the member's proxy, in the same plan as the role grant and the decision. The
identity is there because the copy in the member's own placeholder is the member's to edit. The
manager still mints the placeholder of ADR 086 §4, with the name and without an attestation: it is
what ordinary members read. It goes when they can read the ticket.

**Who chose no profile, and choosing one as a member:**

Whoever founds a drawer has made no bid, so nothing says who they are. The founding node does not
decide it for them: `listMembers` answers `notPresented` until `profiles.presentProfile` is called for
that drawer, with this node's own profile, with a name nothing proves, or with nobody, which takes back
what was presented before. It writes what admission writes, in one plan: the ticket and the identity in
`ManagerMeta`, and the name in the member's document, with a proof over the drawer and the proxy (§3).
Writing `ManagerMeta` takes a manager, so only an owner or a member manager can call it, for itself.
Anybody else chooses in their bid.

A manager is shown the DID that its check judged. The one in the member's own document is the member's
to edit, and only somebody who manages nothing is shown it.

### 6. Reader fetch flow (without point reads, reusing `open_invite`)

`OpenDrawer::read_reference` (`src/big_cabinet/keyline_drawers/members/record.rs`) currently checks
`self.readable_by_realm(document)` using `self.acting.steward`. That **cannot** read an
independently rooted profile drawer because the drawer steward holds no standing there.

A node that holds a `docTicket`, in a bid document or in `ManagerMeta`, reads the profile with
`KeylineDrawers::read_profile_ticket` (`src/big_cabinet/keyline_drawers/doc_ticket.rs`). The fetching
is one flow shared with `KeylineDrawers::open_invite`: `SharedDoc::fetch`
(`src/big_cabinet/keyline_drawers/shared_reader.rs`), because an invite link and a ticket carry the
same three facts.

1. **Resolve `via` within the same snapshot.** Use `invites/document.rs::resolve` semantics:
   every `via` ref must be `ReferenceDocId::SelfDoc`, empty heads, tag
   `org.example.daybook.nodeTicket`. Check size/count bounds.
2. **Decode `access`.** Today only `org.example.daybook.docTicket.prekeyBundle` is operated;
   any unknown `access` union variant yields `Unavailable` (carried, never fatal).
3. **Import and serve the reader individual**, frozen, with interest in the descriptor document and in
   `doc` (both are required: the descriptor verifies the profile drawer, and `doc` holds the profile
   and text datums). The reader is **never recorded as served**, so a node that stops in the middle
   does not serve it again when it starts. Two calls with the same reader take turns, since both are
   the same individual to the network and the first to finish would end the other's session.
4. **Check what is held, then dial.** If both documents are already here nothing is dialed. Otherwise
   connect to the first of `via` that answers, and wait until both have arrived. Dialing and syncing
   share one deadline (`HOST_WAIT`).
5. **Stop serving the reader, whatever happened**: arrival, error, timeout, or a caller that went
   away. A node keeps one connection per individual, the newest, so every holder of the same bundle that
   arrives puts out the one before it. One that is put out before its document arrived dials again
   after a random pause, and a reader left running would do that to every later holder. The reader's
   keys stay in the keyring, so what was fetched stays readable.
6. **Verify locally (§7).**

A profile that is held is not fetched again, so an edit reaches a node only while something else syncs
the profile's document to it. How a cached profile is refreshed is left open: explicitly, periodically,
or by serving the reader while the drawer that uses the profile is open.

**Known interim limits (accepted until the later ADRs):**

- **Shared signing key risk (top priority in ledger):** because `prekeyBundle` carries the reader's
  signing key, any holder can add a prekey, rotate the shared key out, sign a CGKA update moving the
  reader leaf onto their own key, and lock every other holder out of future epochs — or sign
  delegations as the reader. Acceptable only while profiles use unrotated frozen reader bundles
  and wait for the published-key + offline-invites ADR.
- **No GC of fetched profile graphs:** without point reads, every fetched profile drawer's Keyline
  bootstrap events and `profile_doc` remain in the local hive's shared store (tracked under C50).
  Acceptable while profiles are few and small.
- **Online anchor required for first fetch:** if every `via` node is offline and the profile is not
  cached, resolution returns `Unavailable` rather than blocking admission or `listMembers`. It
  takes up to `HOST_WAIT` (60 s) to say so, and as long again behind another read with the same
  reader, so a list must not wait for it row by row.

### 7. Verification algorithm and rendering status

All checks are local, offline and deterministic — zero network calls during verification:

1. **Drawer/descriptor consistency:** the descriptor names `ticket.drawer`, and `ticket.doc` is rooted
   in `ticket.drawer`: a delegation issued by the document's own key grants it to the drawer. A
   document that a member merely shared into the drawer is not rooted there. This prevents a forged
   descriptor or a foreign document being substituted. The ticket's own reader must also have `Read`
   on both documents: a hive reads a document if any of its individuals can, so without this a ticket
   could name a document the node holds by other means and have it shown as somebody's profile.
2. **Profile attestation check:** read `org.example.daybook.profile/main` from `ticket.doc`. If
   `attestation` is `didKeyAttestation`:
   - `attestation.subject` must parse to a concrete `DatumReference` equal to
     `dtxt:datum:<ticket.doc>/org.example.daybook.profile/main`.
   - `attestation.did` must decode as a valid Ed25519 `did:key`.
   - `attestation.signature` must verify over
     `b"daybook.profile.attestation.v1\0" || did || b"\0" || subject`.
3. **Identity-to-proxy binding check:** read `identity` (from `bid.identity` or `member.identity`).
   If `identity.method` is `Did`:
   - `identity.method.did == attestation.did`.
   - `identity.method.proof` must verify under the same decoded Ed25519 public key over the
     bid-scoped payload (during bid review) or drawer-scoped payload (for a member record).
4. **Display text read:** read `org.example.daybook.text/title` (display name) and optional
   `org.example.daybook.text/description` from `ticket.doc`. Fall back to legacy
   `profile.displayName` only if `text/title` is absent.

Resulting rendering status (computed on read, **never persisted as a trusted flag**):

| Status | Meaning |
| --- | --- |
| `Verified` | Steps 1–3 all pass (`proxy ↔ did:key ↔ profile_doc`). |
| `ProfileOnly` | Steps 1–2 pass, and step 3 has nothing to check: no identity, an identity without a `proof`, or a method this build does not know (proves DID owns the profile doc, not yet tied to this proxy). |
| `Claimed` | Legacy copied profile, missing or unknown attestation, or a DID that is not a `did:key`: nothing this build can check. |
| `Invalid` | What was presented is wrong, and trying again changes nothing: a malformed or oversized ticket, a failed step 1, a signature that does not hold, or an identity that names another `did:key`. No name is shown. |
| `NotPresented` | There is no profile and no name. |
| `Unavailable` | The profile is not held here: not fetched yet, its nodes unreachable or too slow, or an unknown `access` union variant. It says nothing against the profile. No name is shown. |

`profiles.fetchProfile` answers why it brought nothing: `unreachable` and `timedOut` are worth trying
again, `noRoute` (no node named, or an unknown `access`) and `invalid` are not, and `notPresented`
means that there is no profile.

### 8. Failure cases and invariants

| Attack / failure | What catches it |
| --- | --- |
| Mallory copies Alice's `did:key` + `docTicket` into Mallory's bid | Step 3 fails: Mallory cannot sign `identity.did.proof` for Mallory's `offeredGroup`. |
| Mallory copies Alice's `profile/main` datum into Mallory's own doc | Step 2 fails: `attestation.subject` names Alice's `DocId`, not Mallory's. |
| Attacker swaps a forged descriptor claiming another drawer | Step 1 fails: `descriptor.drawer` mismatch or `doc` not rooted in `drawer`. |
| A ticket names a document its reader cannot read, which the node holds by other means | Step 1 fails: the ticket's reader has no `Read` on it. |
| Hostile `via` points at an unrelated local `nodeTicket` datum | Step 1 of §6 refuses non-`SelfDoc` or non-empty-heads `via` references. |
| A verified member writes somebody else's DID into its own member document | A manager is shown the DID that was judged, from `ManagerMeta`. |
| Holder rotates interim `prekeyBundle` signing key | Known interim limit (§6); eliminated when `publishedKey` access variant lands. |
| Profile anchor is offline | Uncached read returns `Unavailable`; admission and `listMembers` degrade cleanly. |
| Non-`did:key` DID (e.g. `did:plc`) | Carried untouched; renders as `Claimed` until another verification method is added. |

### 9. Ticket lifetime and keeping anchors fresh (deferred)

Invite drawers can be open for weeks or months, and a profile drawer has no end date. Only the
individuals that found them are disposable. `found_temporary` and `host_temporary` are named for the
invite case and do not describe a profile drawer.

**A ticket's addresses are a copy.** The `nodeTicket` datums that `via` names sit beside the ticket in
the referencing drawer. An anchor keeps its own announcement fresh in an identity document in the
*target* drawer, and has no `Edit` on the referencing one. When its endpoint changes, the copy is
wrong until somebody rewrites it. A reader has nothing else to go on: the fetch in §6 brings the
descriptor and the profile document, not the anchors' announcements. So an anchor should keep its
endpoint for as long as it can.

**Hosting ends with the invite.** A profile drawer is hosted only when the bidder answers an invite
that names a host, and only until that invite expires. Otherwise the owner's node alone serves it.
The lasting anchor that §1 allows for is not built.

**Direction.** A ticket names every anchor of its drawer, like Nostr's publication relays. `via` is
already a list and is read in order, but the writer puts at most one node in it. Unlike Nostr, a
changed list has to be rewritten in every drawer that holds the ticket. That is little better than a
copy of the profile in each, except that it can happen late, for as long as one listed anchor still
answers. The owner need not do it: owners and member managers can edit the `ManagerMeta` document that
holds an admitted member's ticket, and can update it when they refresh the profile. That needs lasting
anchors, a refresh, and a fetch that brings the anchors' announcements. None of the three is built.

## Verification chain (when implemented)

Per `lexicon-authoring`, `Profile` (revised), `DidKeyAttestation`, `DocTicket` and
`PrekeyBundleAccess` must each pass:

1. **Declaration:** `Declaration::of::<T>()` succeeds.
2. **Publication:** registered in `big_cabinet_core::UNIVERSE` (including union member types
   `DidKeyAttestation` and `PrekeyBundleAccess`); lexicons and sidecars generated under
   `src/big_cabinet_core/schemas/lexicons/` and `schemas/sidecars/`.
3. **Admission:** `Bundle::validate_lexicon` accepts every published file with all others carried.
4. **Codec round-trip:** unknown fields, unknown `attestation` variants and unknown `access`
   variants decode, re-encode byte-identically, and report `Claimed` / `Unavailable` at the
   operating seam.

## Consequences

- One profile edit in one document is the only write, however many drawers refer to it. A manager who
  already holds the profile does not see the edit until refreshing is built (§6).
- Identity verification is a local Ed25519 check. Managers still mint a placeholder with a copy of the
  name for every member, because ordinary members cannot read the ticket.
- `OpenDrawer::read_reference` gains a sibling, `KeylineDrawers::read_profile_ticket`, that reads as
  the ticket's own reader.
- Owners and member managers resolve a member's referenced profile, and ordinary members do not
  (§5), for as long as a ticket carries a signing key.
- Upgrading from interim `prekeyBundle` to published-key reader secrets later is one new union
  member on `docTicket.access`; `profile`, `identity`, `invite.bid` and `drawer.member` do
  not change shape.
- Point reads later replace the `open_invite` set-reconciliation fetch and eliminate the un-GC'd
  bootstrap events in the local hive store.
