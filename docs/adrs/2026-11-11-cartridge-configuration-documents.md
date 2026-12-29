---
status: accepted
date: 2026-11-11
alias: ADR 044
related: [cartridges-nodules-and-operation-contracts, cartridge-identity-naming-and-dependencies, what-a-node-is, references-and-urls, node-orientations-and-the-relay-alpha]
---

# Cartridge configuration documents

**Status:** Accepted (operator, 2026-11-12; questions settled in §7). Proposed by the manager 2026-11-11. It implements the operator's ledger decision D42 ("Config datums"). The shape of the datums and documents is the manager's proposal, to review with the operator.

**Related:**
- [ADR 027: cartridges, nodules and operation contracts](2026-11-05-cartridges-nodules-and-operation-contracts.md) §4, §6 (today's config datums)
- [ADR 028: cartridge identity, naming and dependencies](2026-11-04-cartridge-identity-naming-and-dependencies.md)
- [ADR 033: what a node is](2026-11-04-what-a-node-is.md) (local drawers)
- [ADR 035: references and URLs](2026-11-10-references-and-urls.md) (`#datumPin`)
- [ADR 038: node orientations](2026-11-10-node-orientations-and-the-relay-alpha.md) (sisters share configuration)

## Context

Today one document in the node's config drawer holds every installed cartridge's configuration (`big_nodule_core::config`). Per cartridge, it holds:
- `nodule.install/<cartridgeId>`: the whole published cartridge envelope, the selected revision, and `enabled`;
- `nodule.settings/<cartridgeId>`: an untyped `values` map;
- `nodule.grants/<cartridgeId>`: one datum holding every drawer and method grant;
- `nodule.substitution/<cartridgeId>`;
- `blob/nodule.artifact/<cartridgeId>/<key>`: pins for the handler artifacts.

The operator rejected four things about this (D42):
1. **The envelope is copied into `install`.** Enabling a cartridge already pins its document in the registry drawer, so `install` should reference it: a full URL with heads.
2. **The settings are an untyped map.** That is a step back from daybook's plugs, which declared their own typed config facets (`daybook_types` manifest). A cartridge should declare its settings datums in its Lexicons, and configuration then *is* those datums.
3. **Grants are one datum per cartridge.** Every datum is signed as a whole. One datum per grant records who granted each thing, and grants made on different devices don't collide.
4. **Everything is per node.** Settings and grants should follow the user to sister nodes (an email cartridge's mailbox drawer and its settings are usable on a new sister right away). Only whether a cartridge is enabled, and at which version, is per node.

A fifth problem follows once settings become datums the nodule reads. If every cartridge's settings sit in one document, granting a nodule read on it shows it every other cartridge's settings too.

## Decision

### 1. Two kinds of document

| Document | Where | Holds | Synced to sisters |
| --- | --- | --- | --- |
| **Node config** (one per node) | the node's config drawer, as today | `nodule.install/<cartridgeId>`, artifact pins | no |
| **Cartridge config** (one per installed cartridge) | a new **shared config drawer** | the cartridge's settings datums and its grant datums | yes, once sisters exist |

Until sisters exist (ADR 038), the shared config drawer is a local drawer created at boot like the registry drawer. Its sync policy is the sister work's to decide. Nothing in this ADR depends on it.

The node config document records, per cartridge, the URL of its cartridge config document. A sister that installs the same cartridge finds that document through the shared drawer, rather than creating a new one.

### 2. `install` references the cartridge

`nodule.install/<cartridgeId>` becomes `{ cartridge: #datumPin, enabled, configDoc: docUrl }`.
- `cartridge` is a pin (ADR 035 `#datumPin`, URL plus heads) to the cartridge's document in the registry drawer. Its heads select the revision. Holding the pin is what keeps that version.
- `revision` and `envelope` go. The admission cache keeps what the reconciler needs from the pinned version, keyed by the pin's heads.
- The artifact `Blob` pins stay in the node config document: whether the bytes are held is per node.

### 3. Settings are the cartridge's own datums

A cartridge's Lexicons declare which of its records are settings: a manifest list of settings NSIDs, next to `implements` and `requires`. Each settings record is an ordinary datum in the cartridge config document, under its own NSID and slot (for example `org.example.photos.settings/main`). It is admitted against the cartridge's Lexicon like any datum, with no `values` map. A cartridge with no settings declares none.

The nodule reads its settings with ordinary datum reads. At admission it gets **read** on its own cartridge config document (a doc capability, not drawer access), so it sees its own settings and grants and nothing else.

### 4. One datum per grant

Grants are datums in the cartridge config document, one per grant, with the grant as the slot:
- `cartridges.grant.drawer/<drawerId>`: `{ access }`, where access is `relay|read|write|admin`; `cartridges.grant.cartridge/<cartridgeId>`: `{ access }`; `cartridges.grant.net/<host[:port]>`: `{ empty: true }` (the `#net` permbind, ADR 049 §4.1);
- `cartridges.grant.method/<nsid>` and `cartridges.grant.authority/<prefix or *>`: `{ empty: true }`. A grant states no privilege bit (ADR 049 §4.1 amends ADR 047 §5: grants are per cartridge and feed the nodule and the micro alike, so the `nodule.grant`/`micro.grant` split is gone).

The slot is the grant's identity. So the same grant made on two devices converges to one datum, and two different grants never touch the same datum. Every grant datum carries its own signature, so its author is recorded. Revoking a grant deletes its datum.

Grant keys use only portable ids (drawer ids, NSIDs), never per-node actors, so they mean the same thing on a sister. The nodule's actor and the capabilities minted from its grants are rebuilt on each node, as today.

### 5. The reconciler reads both

`NoduleConfig` hydrates from the node config document plus every cartridge config document that an `install` names. The state actor watches both kinds through the wake-up watch (`DatumStoreHandle::watch`). A change to a cartridge config document reconciles that cartridge only.

### 6. Writes

- Writing `install` and grant datums is privileged (the existing nodule-managing methods: `admitNodule`, `setNoduleEnabled`, and the grant setters, which become per grant).
- Settings writes are ordinary datum writes, and the nodule may write its own settings (operator, 2026-11-12): it is the one that knows their shape. So a nodule gets read and write on its own cartridge config document's settings datums, but not on its grant datums, which stay privileged. Editors are the nodule's own micro (a settings panel), or generic editing UX over the declared settings Lexicons in the CLI or a GUI, the way VS Code edits extension settings from their declared schema. Either way the write goes through the same datum API.

### 7. Substitution is out of scope

`nodule.substitution` is replaced by the routing/dev-hook split decided in D42, in its own change. Until then it stays in the node config document unchanged.

### 7. Settled with the operator (2026-11-12)

- **Settings datums are always optional; nothing auto-populates them.** An absent datum means the nodule's own default, which lives in the nodule's code. That matches daybook's config, whose store held only the user's overrides and whose reads fell back to the plug's declared defaults (`daybook_core/config.rs`, `get_facet_display_hint` then `plug_repo.get_display_hint`). A nodule that wants a datum present from the start writes it from an init routine (D7: `Initializer { key, target, mode: Once }`, run once per node per revision). A generic editor may show a Lexicon's `default` as a placeholder, but showing it doesn't write it.
- **Uninstall keeps the cartridge config document**, so a reinstall, or the same cartridge on a sister node, finds its settings and grants. Clearing it is an explicit act: a privileged "clear a cartridge's config" method (`clearCartridgeConfig`) that deletes the settings and grant datums, offered in the config UX.
- **The shared config drawer is ADR 038's synced configuration drawer**, the same one that will hold orientations and preferences.

### 8. Micros join the same documents (with the Clay lane, 2026-11-12)

A cartridge can contribute a nodule, a micro, or both (`docs/scratch/clay-on-the-node.md`). The micro runs as its own actor under a `micros` subsystem actor, parallel to `nodules`.

- **One install per cartridge, not one per component.** The nodule and micro ship in one envelope and must run the same revision, so there is one pin. The install datum replaces `nodule.install` (§2):
  `org.example.daybook.cartridges.install/<cartridgeId>`: `{ cartridge: #datumPin, configDoc: docUrl, nodule?: { enabled }, micro?: { enabled } }`.
  A component's member is present exactly when the pinned envelope contributes it, and each is enabled independently (the shell can disable a micro while its nodule runs). The nodule service reconciles the `nodule` part and the micro host reconciles the `micro` part, both from the same datum.
- **Grants are per cartridge** (ADR 049 §4.1, amending this section's earlier per-subsystem split): one set of `cartridges.grant.<kind>/<thing>` datums feeds the nodule and the micro, and each one's `uses` decides what of it that runtime reaches. The grant datums are written only by the cartridges service (`setCartridgeGrant`), never by a cartridge.
- **Settings are the cartridge's**, shared by its nodule and its micro, and both may write them (§6/§7). The Clay manifest's settings sections declare the same settings NSIDs.
- **Not in these documents:** per-device UI state stays in Clay's device-local documents, and manifest-declared collections (ADR 031) live in user drawers reached through drawer grants.

**Methods.** These are one cartridge-level set, not a parallel set per subsystem (AGENTS.md: no symbol proliferation). They live on the cartridges service. The `*` ones are privileged:
- `cartridges.install*` (pins a published version and creates or reuses its cartridge config document);
- `cartridges.setEnabled* { cartridgeId, component: nodule|micro, enabled }`;
- `cartridges.uninstall*` (removes the install, keeps the config, per §7);
- `cartridges.setGrant* { cartridgeId, subsystem: nodule|micro, grant, access? }`, where `access` absent revokes;
- `cartridges.clearConfig*` (deletes the settings and every grant datum, nodule and micro);
- `cartridges.listInstalls` and `cartridges.observeInstalls`, a subscription with the same rows, so the shell reacts live to enable and disable.

These replace the nodule service's `admitNodule`/`setNoduleEnabled`/`setNoduleDrawerGrants`/`setNoduleMethodGrants`/`uninstallNodule`. The nodule service keeps reconciling, resolution and its records (`listNodules`/`getNodule`, `confirmNoduleResolution`, `setNoduleDevTakeover`, `setMethodRoute`).

### 9. Following a cartridge's grants: `awaitCartridgeGrants` (D54, 2026-11-18)

A micro host has to apply a cartridge's grants as they change, and the grants live in this document, so the registry serves them as a long poll: `awaitCartridgeGrants { cartridgeId, since?, holdMs } -> { grants, revision }`.
- `grants` is the same `CartridgeGrantRecord` list `listCartridgeGrants` returns, not a `ResolvedGrants`; the host applies `ResolvedGrants::from_grants` itself. The call is operator-only, as the list is.
- `revision` is `<boot uuid>.<feed seq>`. A call whose `since` equals the current revision holds for up to `holdMs` (capped at 15 s, the registry watch's cap in ADR 023 rule 3) and answers when it changes. The boot uuid makes a revision from before a restart never match, so a host that survived the restart is answered at once with the full list instead of waiting on a sequence that restarted from zero.
- The revision is published at the end of every reconcile (§5), which every grant change runs, so a waiter never observes a half-applied grant set.

## Implementation notes (2026-11-12)

What building §1-§8 settled where the text left it open:

- **Method names.** `cartridges.install` would be the NSID of the install datum too (`org.example.daybook.cartridges.install`), so the methods follow the registry service's own naming: `installCartridge`, `setCartridgeEnabled`, `uninstallCartridge`, `setCartridgeGrant`, `clearCartridgeConfig`, `listCartridgeInstalls`, `observeCartridgeInstalls`. They are declared in `big_cartridges_core::protocol` and fail with `CartridgesError`, but the nodule service hosts them: the node and cartridge documents they change are the ones its reconciler reads.
- **Install takes a pin, not an id.** `installCartridge { cartridge: #datumPin }` names the version datum in the registry document, pinned at heads. The nodule service reads it at those heads (it holds Read on the registry drawer), checks the envelope and its signature as the registry would, and refuses an install whose heads are absent or unreadable. A pin whose heads have not synced yet is refused on the record and read again on the next reconcile.
- **Grant slots.** `method:<nsid>` is one method and `authority:<prefix>` (or `authority:*`) an NSID prefix. A name such as `org.example.tags` is both a valid NSID and a valid authority, and the two grant different things (a prefix never stretches to a dev build's additions, ADR 028 §3), so the kind is in the slot.
- **The cartridge config document names its cartridge** with `org.example.daybook.cartridges.config/main`, which is how an install (here, or on a sister) finds the document an earlier install left, by scanning the shared config drawer.
- **`NoduleSettings.values` and its schema go.** A nodule's manifest lists its settings NSIDs (`Nodule.settings`), each a datum it declares under its own authority. The old `config` schema and `configureNodule` are removed with it.
- **Access to the cartridge config document.** A docs capability scopes to whole documents, never to datum tags or keys, so "the nodule reads and writes its settings datums but not its grant datums" (§6) cannot be minted today. See the report that came with this change for what was built in its place.

- **Which drawer these documents are in (2026-12-29).** They were in the default drawer, along with the node's own config document and the cartridges themselves. An invitation to that drawer therefore shared every cartridge's grants, and a member with Edit could change them and so decide what runs on the node. They now go to the node's system drawer, which the drawer service refuses to share. A node made before this keeps them in its default drawer, which can't be shared either.

## Consequences

- `big_nodule_core::config` breaks: `NoduleSettings.values`, `NoduleGrants` as one datum, and `NoduleInstall.envelope`/`revision` go. There's no migration: pre-release, and no node with nodules has shipped.
- `setNoduleDrawerGrants`/`setNoduleMethodGrants` become per-grant methods (`grantNodule`/`revokeNodule`, or datum writes through a privileged handle; to be decided in implementation by what the cabinet API makes simplest).
- A cartridge manifest gains its settings NSIDs. `big_ndk`'s `CartridgeBuilder` emits them.
- intxt's install flow changes with it (admit, grant, enable).

## Open questions

None. §8 records the micro side, agreed with the Clay lane.
