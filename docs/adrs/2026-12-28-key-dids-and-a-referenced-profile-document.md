---
status: proposed
date: 2026-12-28
related: [participant-identity-and-drawer-association, keyhive-native-invites, invitations-across-disconnected-lifetimes, a-core-text-datum-titles-documents-and-drawers]
---

# Key DIDs and a referenced profile document

**Status:** Proposed (2026-12-28). Revises the profile and identity-verification design in
[participant identity and drawer association](2026-12-21-participant-identity-and-drawer-association.md)
(ADR 086). ADR 086's `nodeAddress`, `identity`, `identity.did`, `profile` and `drawer.member`
datums are built, but profiles are still provisional drawer-owned placeholders (§4 of ADR 086) and
`identity.did.proof` is unchecked.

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
the membership record already carry the profile's pointer. What a reader needs is narrower: given a
realm proxy, an identity claim, and a profile pointer, fetch the profile document and verify
locally that **`proxy ↔ did:key ↔ profile_doc`**.

## Considered options

- **Copy the profile into each drawer at admission.** Rejected: the thousand-updates problem, drift
  across drawers, and provisional custody where drawer editors can overwrite a member's profile.
- **Resolve DIDs generally.** Rejected for now: invents a discovery network to answer a question
  the profile pointer already answers.
- **Wait for point reads and published-key reader secrets before specifying referenced profiles.**
  Rejected: leaves bids on hand-typed names and placeholder custody indefinitely, when the existing
  invite-drawer reader setup already handles fetching one small read-only document.
- **`did:key`, one referenced profile document in an invite-style read-only drawer, and an explicit
  `readerPointer` datum carrying today's interim `PrekeyBundle` behind an open union (chosen).**
  Works immediately on today's `big_hive` / `keyline_drawers` machinery; when published-key reader
  secrets land alongside offline invites, a new union member drops into `readerPointer.access`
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
  drawer under its `NodeAddress` (`contactCard` + `dnode:iroh:...` `addresses`).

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
malicious bidder who holds Alice's profile pointer could paste Alice's `did:key` and Alice's
`profile_doc` pointer into their own bid and pass the profile attestation check!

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

### 4. New datum: `org.example.daybook.readerPointer`

Without point reads, a bare `DatumReference` is not fetchable by a node that holds no standing on
the profile drawer. A `readerPointer` datum bundles the three separate facts required to fetch and
read one document from an invite-style read-only drawer: **which drawer/doc**, **which reader
credential**, and **where to dial**.

```json
{
  "drawer": {
    "drawer": "<DrawerId GroupKey>",
    "descriptor": "<DocId>"
  },
  "doc": "<DocId>",
  "access": {
    "$type": "org.example.daybook.readerPointer.prekeyBundle",
    "bundle": "<unpadded base64url PrekeyBundle bytes>"
  },
  "via": [
    "dtxt:datum:self/org.example.daybook.nodeAddress/profile-anchor-0"
  ]
}
```

Rust shape (following `lexicon-authoring`):

- `drawer: DrawerRef` — the profile drawer's node key and descriptor doc id (required under today's
  layout to avoid the expensive `descriptor_by_edge` reverse-closure walk; once `DrawerDescriptor`
  folds into the drawer doc, `descriptor` collapses into the drawer doc id).
- `doc: DocId` — the document inside `drawer` to fetch and read (`profile_doc`).
- `access: ReaderAccess` — open union with `#[datum(other)] Unknown(UnknownMember)`:
  - `org.example.daybook.readerPointer.prekeyBundle` (`{ bundle: String, extra }`, interim):
    unpadded base64url `PrekeyBundle` bytes for a frozen read-only individual granted `Power::Read`
    on `drawer` — the same payload as `InviteLinkV1::reader_bundle`.
  - Reserved for the later combined reader-keys + offline-invites ADR: a `publishedKey` variant
    carrying only the share secret (no signing key). Adding it requires no change to
    `readerPointer`, `invite.bid` or `drawer.member`.
- `via: Vec<DatumReference>` — references to `org.example.daybook.nodeAddress` datums naming the
  endpoint(s) serving `drawer`. Inside a bid or invite doc, `via` **must** use
  `ReferenceDocId::SelfDoc` with empty heads and tag `org.example.daybook.nodeAddress` (the
  existing rule in `src/big_cabinet/keyline_drawers/invites/document.rs::resolve`) so a hostile
  peer cannot turn a foreign reference into a read of unrelated local data. `via` may be empty only
  for a locator-free hint (not directly dialable).
- `extra: Extra` — open object.

Bounds matching `invites/document.rs::contact` / `Routes::read`: cap `via` length (e.g. 8),
`addresses` per `nodeAddress` (8), address string length (8192) and `contactCard` size (65536),
and `bundle` size.

### 5. Revised `invite.bid`, `SubmitInviteBid` and `drawer.member`

**`org.example.daybook.invite.bid`** (existing fields kept; semantics clarified):

- `profile: Option<DatumReference>` — now points at a self-doc `readerPointer` slot
  (`dtxt:datum:self/org.example.daybook.readerPointer/profile`) instead of a self-doc copied
  `Profile { displayName }`. Legacy bids pointing at `org.example.daybook.profile/<slot>` may
  still be accepted during migration and rendered as `Claimed`.
- `identity: Option<DatumReference>` — continues to point at
  `dtxt:datum:self/org.example.daybook.identity/claim`, now carrying `did:key:…` and `proof`
  binding `(did, target_commitment, offered_group)` (§3).
- The bid document also stores the `org.example.daybook.nodeAddress/profile-anchor-0` (etc.)
  datum(s) referenced by `readerPointer.via`.

**`SubmitInviteBid` / `InviteBidView` / `InviteAdmissionView`:**

- `SubmitInviteBid` gains an optional `profile_pointer` (replacing the hand-typed `display_name`
  for referenced profiles; `display_name` stays optional only as a migration fallback and produces
  a `Claimed` profile).
- `InviteBidView` and `InviteAdmissionView` gain a `verification` status enum (§7) alongside the
  resolved `display_name` (read from `profile_doc`'s `org.example.daybook.text/title`).
  `InviteAdmission` may continue snapshotting `display_name` for rejected-bid history after the
  bid drawer expires.

**`org.example.daybook.drawer.member` and Relay visibility:**

`member_list` is rooted in `Meta`, which **`Relays` can read**. Putting a `readerPointer` carrying
an interim `prekeyBundle` directly inside `member_list` (or on a `Meta`-rooted doc) lets relays:

1. read the member's display profile (display-only, low sensitivity), **and**
2. hold the interim reader **signing key** (higher risk — §6).

This ADR makes the placement choice explicit:

- **Target placement (recommended once `RoleKind::Sensitive` is minted):** `drawer.member.profile`
  in `member_list` holds the locator-free concrete `DatumReference`
  `dtxt:datum:<profileDocId>/org.example.daybook.profile/main` (matching ADR 086 §2: relays see
  only a reference to a document they cannot read). The corresponding `readerPointer` (keyed by
  member proxy key) lives in a `Sensitive`-rooted document readable by `Members` and above, not
  `Relays`.
- **Interim placement (before `RoleKind::Sensitive` is minted):** `drawer.member.profile` points at
  a `readerPointer` written into `member_list` alongside the member row (or a sibling `Meta` doc)
  so ordinary members — not just managers — can resolve each other's profiles. Callers must accept
  that relays then hold the display-only profile's interim `reader_bundle` until either
  `Sensitive` is minted or published-key reader secrets land. (If a drawer refuses that exposure,
  it keeps the `readerPointer` in `ManagerMeta` and accepts manager-only resolution until
  `Sensitive` exists.)

On admission, the manager no longer mints a placeholder drawer-owned document when the bid
supplies a verified `readerPointer`; it copies the verified `readerPointer` (and `identity`
reference/datum) into the drawer's member record in the same plan as the role grant and admission
decision.

### 6. Reader fetch flow (without point reads, reusing `open_invite`)

`OpenDrawer::read_reference` (`src/big_cabinet/keyline_drawers/members/record.rs`) currently checks
`self.readable_by_realm(document)` using `self.acting.steward`. That **cannot** read an
independently rooted profile drawer because the drawer steward holds no standing there.

When `drawer.member.profile` or `invite.bid.profile` resolves to a `readerPointer` (tag
`org.example.daybook.readerPointer`), the node fetches it with the exact flow
`KeylineDrawers::open_invite` (`src/big_cabinet/keyline_drawers/invites.rs`) already implements:

1. **Resolve `via` within the same snapshot.** Use `invites/document.rs::resolve` semantics:
   every `via` ref must be `ReferenceDocId::SelfDoc`, empty heads, tag
   `org.example.daybook.nodeAddress`. Check size/count bounds.
2. **Decode `access`.** Today only `org.example.daybook.readerPointer.prekeyBundle` is operated;
   any unknown `access` union variant yields `Unavailable` (carried, never fatal).
3. **Import and serve the reader individual.**
   - `realms().import_invite_individual(hive, &reader_bundle, /*frozen*/ true, /*served*/ true)`.
   - `serve_individual(reader_id).await`.
   - Register `hive.interest(reader_id, Subject::Document(desc_doc))` and
     `hive.interest(reader_id, Subject::Document(profile_doc))` (both docs are required: the
     descriptor verifies the profile drawer, and `profile_doc` holds the profile and text datums).
4. **Check local cache, then dial.**
   - If `profile_doc` is already hydrated locally with `org.example.daybook.profile/main`, verify
     and return it immediately without dialing. (A node that already fetched this profile for
     another drawer shares the same `IndividualId` locally and hits cache.)
   - Otherwise, for each `via` contact in preference order:
     `hive.receive_keyhive_contact_card(reader_id, &node_card)` and
     `invite_net().connect_individual(&addresses, local_key, &node_card)`.
   - Wait (bounded timeout, e.g. `HOST_WAIT`) on `hive.moves()` until both descriptor and
     `profile_doc` hydrate.
5. **Verify locally (§7).**
6. **Teardown / refresh.**
   - One-shot fetch (e.g. reviewing a bid): `set_invite_individual_served(reader_id, false)` and
     `unserve_individual(reader_id)` immediately after hydration, matching `open_invite`.
   - Ongoing member display: either keep cached and refresh explicitly / periodically, or keep
     the reader served while the referencing drawer is open so profile edits sync automatically.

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
  cached, resolution returns `Unavailable` rather than blocking admission or `listMembers`.

### 7. Verification algorithm and rendering status

All checks are local, offline and deterministic — zero network calls during verification:

1. **Drawer/descriptor consistency:** `descriptor.drawer == pointer.drawer.drawer`, and
   `pointer.doc` is rooted in `pointer.drawer.drawer` (prevents a forged descriptor or foreign doc
   being substituted).
2. **Profile attestation check:** read `org.example.daybook.profile/main` from `pointer.doc`. If
   `attestation` is `didKeyAttestation`:
   - `attestation.subject` must parse to a concrete `DatumReference` equal to
     `dtxt:datum:<pointer.doc>/org.example.daybook.profile/main`.
   - `attestation.did` must decode as a valid Ed25519 `did:key`.
   - `attestation.signature` must verify over
     `b"daybook.profile.attestation.v1\0" || did || b"\0" || subject`.
3. **Identity-to-proxy binding check:** read `identity` (from `bid.identity` or `member.identity`).
   If `identity.method` is `Did`:
   - `identity.method.did == attestation.did`.
   - `identity.method.proof` must verify under the same decoded Ed25519 public key over the
     bid-scoped payload (during bid review) or drawer-scoped payload (for a member record).
4. **Display text read:** read `org.example.daybook.text/title` (display name) and optional
   `org.example.daybook.text/description` from `pointer.doc`. Fall back to legacy
   `profile.displayName` only if `text/title` is absent.

Resulting rendering status (computed on read, **never persisted as a trusted flag**):

| Status | Meaning |
| --- | --- |
| `Verified` | Steps 1–3 all pass (`proxy ↔ did:key ↔ profile_doc`). |
| `ProfileOnly` | Steps 1–2 pass, step 3 missing or unchecked (proves DID owns the profile doc, not yet tied to this proxy). |
| `Claimed` | Legacy copied profile, missing attestation, non-`did:key` DID, or failed signature check. |
| `Unavailable` | Anchor unreachable, timed out, unknown `access` union variant, or malformed pointer. |

### 8. Failure cases and invariants

| Attack / failure | What catches it |
| --- | --- |
| Mallory copies Alice's `did:key` + `readerPointer` into Mallory's bid | Step 3 fails: Mallory cannot sign `identity.did.proof` for Mallory's `offeredGroup`. |
| Mallory copies Alice's `profile/main` datum into Mallory's own doc | Step 2 fails: `attestation.subject` names Alice's `DocId`, not Mallory's. |
| Attacker swaps a forged descriptor claiming another drawer | Step 1 fails: `descriptor.drawer` mismatch or `doc` not rooted in `drawer`. |
| Hostile `via` points at an unrelated local `nodeAddress` datum | Step 1 of §6 refuses non-`SelfDoc` or non-empty-heads `via` references. |
| Holder rotates interim `prekeyBundle` signing key | Known interim limit (§6); eliminated when `publishedKey` access variant lands. |
| Profile anchor is offline | Uncached read returns `Unavailable`; admission and `listMembers` degrade cleanly. |
| Non-`did:key` DID (e.g. `did:plc`) | Carried untouched; renders as `Claimed` until another verification method is added. |

## Verification chain (when implemented)

Per `lexicon-authoring`, `Profile` (revised), `DidKeyAttestation`, `ReaderPointer` and
`PrekeyBundleAccess` must each pass:

1. **Declaration:** `Declaration::of::<T>()` succeeds.
2. **Publication:** registered in `big_cabinet_core::UNIVERSE` (including union member types
   `DidKeyAttestation` and `PrekeyBundleAccess`); lexicons and sidecars generated under
   `src/big_cabinet_core/lexicons/` and `sidecars/`.
3. **Admission:** `Bundle::validate_lexicon` accepts every published file with all others carried.
4. **Codec round-trip:** unknown fields, unknown `attestation` variants and unknown `access`
   variants decode, re-encode byte-identically, and report `Claimed` / `Unavailable` at the
   operating seam.

## Consequences

- One profile edit in one document updates every referencing drawer on sync — no thousand-update
  fan-out and no stale per-drawer copies.
- Managers stop minting provisional placeholder profile docs for bids that bring a verified
  `readerPointer`; identity verification is a local Ed25519 check.
- `OpenDrawer::read_reference` gains a sibling reader-individual fetch path matching `open_invite`;
  until `RoleKind::Sensitive` is minted, drawers choose explicitly between member-wide resolution
  (relay-visible interim `reader_bundle`) and manager-only resolution (`ManagerMeta`).
- Upgrading from interim `prekeyBundle` to published-key reader secrets later is one new union
  member on `readerPointer.access`; `profile`, `identity`, `invite.bid` and `drawer.member` do
  not change shape.
- Point reads later replace the `open_invite` set-reconciliation fetch and eliminate the un-GC'd
  bootstrap events in the local hive store.
