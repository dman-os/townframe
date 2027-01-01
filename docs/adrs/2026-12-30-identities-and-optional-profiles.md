---
status: proposed
date: 2026-12-30
supersedes: [key-dids-and-a-referenced-profile-document]
amends: [participant-identity-and-drawer-association]
related: [keyhive-native-invites, invitations-across-disconnected-lifetimes]
---

# Independent identities and optional profiles

**Status:** Proposed. On 30 December the operator rejected the singleton, required identities to be primary, chose separate services, and dropped the bespoke single-doc/sole-writer profile container assumption. Fresh state only; no singleton migration.

## Context

The [previous proposal](2026-12-28-key-dids-and-a-referenced-profile-document.md) solved a real problem: a member should not have to issue a new copy of a profile to every drawer whenever a name changes. But `keyline_drawers/own_profile.rs::found_own_profile` creates an identity as a side effect of creating a profile, `realm/invites.rs::own_profile` finds one row for the node, and `member_profile.rs` hardcodes a single slot (`"main"`) and a bespoke read-only profile drawer. A boolean on a bid can select only that row. This confuses control of an identity, who participates in a drawer, where profile data lives, and what a participant chooses to disclose.

A person may want work and family to see different profiles of one DID. Those profiles are linkable by that DID. Someone who needs different identities must be able to choose those too. Someone joining anonymously should not have to create either resource. Meanwhile, an agent swarm or team may keep multiple agents' profiles inside one shared content drawer (different slots in one document, or different documents in one drawer) where agents or an operator share `Edit` — so profile verification must never assume a dedicated single-document drawer or a sole-writer container.

## Considered options

- Keep one profile per device or per drawer. Neither supports choosing two profiles of one DID, reusing one in several drawers or resolving an external profile.
- Give a drawer manager custody of each member's profile. This lets management overwrite what someone says about themselves and makes an ordinary change depend on an online manager.
- Require all profiles to be bespoke single-document, sole-writer Cabinet drawers and all DIDs to resolve like `did:key`. This fixes both a container layout and a representation in the application protocol. Privacy-minded humans will usually pick a dedicated drawer they control alone, while multi-agent or team deployments may place several profiles in a shared drawer, and an atproto DID may point to an external read-only record.
- **Separate identity control, profile references/resolution and membership association.** This needs explicit selectors and evidence for each step. It lets the drawer service admit a participant without importing a profile format, container layout or DID method.

## Decision

1. **A caller may control many identities.** The identity service lists, creates or connects and resolves identities. A DID is a method-qualified identifier, not a public key with a fixed encoding. Resolving one does not prove the caller controls it. Control of one does not authorize a document write or confer drawer membership. Keep private keys and resolver credentials out of application data.
2. **An identity has zero or more profiles, stored as generic `DatumReference`s.** List by identity. Give each profile a stable selector independent of display name, storage location and the last one edited. Do not assume a bespoke profile drawer or a hardcoded `"main"` slot: a Cabinet-backed profile is a generic `DatumReference` (`docId` + slot) carrying a `Profile` datum in any drawer the caller chooses — a dedicated private drawer for a human, or a shared/multi-agent/operator-editable content drawer holding multiple profiles. Create must not replace an existing profile. Resolve a selected profile independently of resolving its identity. Edit writable profile datums through generic revision-guarded `readDatums`/`writeDatums` edits. A read-only resolver must say so, not fork a local copy on save.
3. **Membership stands on its own.** Expose a stable drawer-local member ID, including `you`. The drawer service owns standing and registers participant-supplied bindings through `memberDocs` rather than the manager placeholder in [participant identity §4](2026-12-21-participant-identity-and-drawer-association.md#4-the-placeholder). Verify the binding and reader audience before following a document; do **not** reject a profile container solely because multiple principals hold `Edit` on its drawer or document. A manager may remove a member, not impersonate one. Applications can put other admitted datums there.
4. **Disclosure is a choice for one audience.** A `DrawerProfile` selection is none, a stated name, an identity alone, or an identity with a particular endorsed profile reference. No fallback to the first profile, Settings, an earlier drawer or the last bid. An invitation service can accept the same selection for a bid, but showing something to reviewers does not by itself publish it to all members. Joining and founding default to no disclosure. Changing or withdrawing a selection changes neither standing nor other drawers. Withdrawing cannot erase copies or rewrite historical attribution.
5. **Verify facts separately.** For a verified attribution establish identity control, association to this exact membership and, if selected, endorsement of this exact profile reference and content (not who holds `Edit` on the containing drawer — if a co-editor alters an endorsed profile without the identity's key, endorsement stops verifying). A name alone is stated, never verified. An unavailable proof is not an invalid one; a missing fetch, unsupported method or stale result must not become a negative assertion. Re-evaluate after fetch, rotation or change. Target rule: never publish a reader signing bundle (`PrekeyBundle`) to members or leak it into `managerMeta` as a substitute for safe member-readable resolution; the replacement is a published-keys reader mechanism that does not hand out signing keys. **2026-12-31 interim amendment:** while the published-keys mechanism is not yet built, a participant may temporarily place a member-visible `docTicket` carrying a `PrekeyBundle` reader inside its own member document (never in the member list, which relays read too) so tickets leave `managerMeta` immediately and follow the participant-controlled member-doc substrate. This exception is bounded to this transition and must be retired once published-keys access lands.

## Consequences

An application can use invitations and membership without using identity services. A second identity provider does not require changes to admission or the drawer roster. A profile provider may supply its own resolver without defining a new drawer RPC. Humans can keep private single-writer profile drawers while agents and operators share multi-writer profile drawers without changing the protocol. The cost is more than a SQL cardinality change: identity custody, generic `DatumReference` pointers, disclosure and evidence must evolve independently.

**Fresh state only** (operator, 2026-12-30). There is no import or migration from the old singleton profile drawer, hardcoded `"main"` slot, or manager-held `DocTicket` signing bundles. New member-visible references need a reader mechanism that does not hand out signing keys.

## Deferred

The [protocol work](../superpowers/plans/2026-12-30-cabinet-protocol.md) includes resolver conformance, generic `DatumReference` profile tests (including shared/multi-agent drawers) and deleting the singleton API. A second simultaneous membership for one actor in one drawer is a separate selection question. The [runtime ledger](../scratch/nodule-runtime-ledger.md#to-do) tracks shared-reader isolation and delivery. Neither profile selection nor a change of DID solves those problems.
