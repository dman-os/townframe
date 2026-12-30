---
status: proposed
date: 2026-12-30
supersedes: [key-dids-and-a-referenced-profile-document]
amends: [participant-identity-and-drawer-association]
related: [keyhive-native-invites, invitations-across-disconnected-lifetimes]
---

# Independent identities and optional profiles

**Status:** Proposed. On 30 December the operator rejected the singleton, required identities to be primary and chose separate services. The resolver and migration rules below are proposals, not deployed behavior.

## Context

The [previous proposal](2026-12-28-key-dids-and-a-referenced-profile-document.md) solved a real problem: a member should not have to issue a new copy of a profile to every drawer whenever a name changes. But `keyline_drawers/own_profile.rs::found_own_profile` creates an identity as a side effect of creating a profile. `realm/invites.rs::own_profile` finds one row for the node. A boolean on a bid can select only that row. This confuses control of an identity, who participates in a drawer and what a participant chooses to disclose.

A person may want work and family to see different profiles of one DID. Those profiles are linkable by that DID. Someone who needs different identities must be able to choose those too. Someone joining anonymously should not have to create either resource.

## Considered options

- Keep one profile per device or per drawer. Neither supports choosing two profiles of one DID, reusing one in several drawers or resolving an external profile.
- Give a drawer manager custody of each member's profile. This lets management overwrite what someone says about themselves and makes an ordinary change depend on an online manager.
- Require all profiles to be Cabinet documents and all DIDs to resolve like `did:key`. This fixes a representation in the application protocol. A DID backed by atproto could point to a Cabinet profile, or a Cabinet user could select an external, read-only record.
- **Separate identity control, profile resolution and membership association.** This needs explicit selectors and evidence for each step. It lets the drawer service admit a participant without importing a profile format or DID method.

## Decision

1. **A caller may control many identities.** The identity service lists, creates or connects and resolves identities. A DID is a method-qualified identifier, not a public key with a fixed encoding. Resolving one does not prove the caller controls it. Control of one does not authorize a document write or confer drawer membership. Keep private keys and resolver credentials out of application data.
2. **An identity has zero or more profiles.** List by identity. Give each profile a stable selector independent of display name, storage location and the last one edited. Create must not replace an existing profile. Resolve a selected profile independently of resolving its identity. Edit writable profile datums through generic revision-guarded edits. A read-only resolver must say so, not fork a local copy on save.
3. **Membership stands on its own.** Expose a stable drawer-local member ID, including `you`. The drawer service owns standing and registers participant-controlled documents as in [participant identity §1](2026-12-21-participant-identity-and-drawer-association.md#1-separate-the-participants-document-from-the-authority-proxy), not the manager placeholder in §4. Verify the binding, sole participant writer and reader audience before following a document. A manager may remove a member, not impersonate one. Applications can put other admitted datums there.
4. **Disclosure is a choice for one audience.** A `DrawerProfile` selection is none, a stated name, an identity alone, or an identity with a particular endorsed profile. No fallback to the first profile, Settings, an earlier drawer or the last bid. An invitation service can accept the same selection for a bid, but showing something to reviewers does not by itself publish it to all members. Joining and founding default to no disclosure. Changing or withdrawing a selection changes neither standing nor other drawers. Withdrawing cannot erase copies or rewrite historical attribution.
5. **Verify facts separately.** For a verified attribution establish identity control, association to this exact membership and, if selected, endorsement of this exact profile. A name alone is stated, never verified. An unavailable proof is not an invalid one; a missing fetch, unsupported method or stale result must not become a negative assertion. Re-evaluate after fetch, rotation or change. Preserve the existing `did:key` checks for old records, including the intended document and reader, rather than trusting a document merely because another local principal can read it. Never publish the old manager-held reader signing bundle to members.

## Consequences

An application can use invitations and membership without using identity services. A second identity provider does not require changes to admission or the drawer roster. A profile provider may supply its own resolver without defining a new drawer RPC. The cost is more than a SQL cardinality change: identity custody, references, disclosure and evidence must evolve independently.

Import an existing singleton as **one** identity and **one** profile, preserving its DID, document, custody and existing references. Replaying that import must not mint a second identity, announce it anywhere, convert a stated name into a verified one or discard unknown evidence. Existing manager-only data stays private. New member-visible references need a reader mechanism that does not hand out signing keys.

## Deferred

The [protocol work](../superpowers/plans/2026-12-30-cabinet-protocol.md) includes resolver conformance, migration tests and deleting the singleton API. A second simultaneous membership for one actor in one drawer is a separate selection question. The [runtime ledger](../scratch/nodule-runtime-ledger.md#to-do) tracks shared-reader isolation and delivery. Neither profile selection nor a change of DID solves those problems.
