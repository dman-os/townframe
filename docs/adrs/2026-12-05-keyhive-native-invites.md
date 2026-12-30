---
status: accepted
date: 2026-12-05
alias: ADR 077
amends: [default-privacy-identity-per-drawer]
related: [relay-sponsorship-retention-admission, open-versus-serve-and-identity-above-nodes, one-machine-per-document, one-iroh-endpoint-per-node, drawers-on-keyline, voluntary-anchors-and-drawer-reachability, invitations-across-disconnected-lifetimes, participant-identity-and-drawer-association, anchor-enrollment-and-sponsorship]
---

# Keyhive-native invites via per-invitee bid drawers and isolated ushers

**Status:** Accepted direction (operator review, 2026-12-22). First drafted 2026-12-05 and implemented in that form.
The native implementation now uses the revised references in §§3–7. Links point to the issuer for direct
sharing or to the assigned invite-drawer device at the selected host. See the [implementation checklist](../superpowers/plans/2026-12-22-anchored-invitations.md).

**Amends:** [ADR 067 §3](2026-11-28-default-privacy-identity-per-drawer.md) (replaces the shared staging group and front-key self-add with a read-only invite drawer, an isolated usher, and per-invitee bid drawers).

**Related:** [ADR 005](2026-08-23-relay-sponsorship-retention-admission.md) (relay sponsorship and unknown-peer admission), [ADR 066](2026-11-28-open-versus-serve-and-identity-above-nodes.md) (multi-individual hives), [ADR 074](2026-12-02-one-machine-per-document.md) (one Document machine per document), [ADR 075](2026-12-02-one-iroh-endpoint-per-node.md) (one shared endpoint, routing by subduction identity); also builds on ADR 073 (drawers on Keyline). [ADR 080](2026-12-15-voluntary-anchors-and-drawer-reachability.md) (anchors), [ADR 085](2026-12-21-invitations-across-disconnected-lifetimes.md) (delivery), [ADR 086](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes) (shared datum shapes) and [ADR 087](2026-12-21-anchor-enrollment-and-sponsorship.md) (anchorships) refine it.

## Context

Admitting a new member to a drawer currently uses a five-step live handshake (`prepareAdmission`, `realmCard`, `introduceRealm`, `welcome_group`, `addMember` across [peers.rs](../../src/big_node_core/peers.rs) and [host.rs](../../src/big_cabinet/keyline_drawers/host.rs)). Both nodes must be online and exchange cards out of band in both directions. That cannot be delivered as an asynchronous invite link (URL fragment, chat message, QR code), and it does not generalize to twin-device pairing or other asynchronous handshakes.

Forces that shape the invite mechanism:

1. **Keyhive-native and local-first.** Invites must run on the same Keyline/Keyhive authority graph, Automerge documents, and Subduction sync that drawers already use — no parallel transport with bespoke ACLs or storage.
2. **Default privacy (ADR 067).** A shareable link is effectively public to whoever obtains it (including a relay that harvests it). An invite must not expose the target drawer ID, the drawer's role nodes (`Owners`, `MemberManagers`), or any manager's drawer realm proxy. Invitees using the same link must not be able to see or count each other's attempts. Each bid must mint a fresh drawer realm proxy `G''` so separate joins cannot be correlated.
3. **Multi-manager custody and soft front door.** Any member manager (or owner) of a drawer must be able to review incoming bids, admit an invitee, edit or close an invite, and see drawer-side records of active invites and who was admitted through each. Expiry and duplicate admission can only be enforced at the accepting point, never at a bearer front door; admission caps and single-use wait for big tasks' distributed coordination.
4. **Drawer verification.** Because the invite does not publish the raw drawer ID, an invitee needs a way to verify after admission that the drawer it was admitted to is the one the invite promised.
5. **Generalization.** The same mechanism must serve **drawer invites**, **pairing invites** (twin devices), and future handshakes, using a general node-address scheme (`dnode:`) rather than an invite-specific address format.
6. **Current codebase facts.**
   - `BigHive`'s `Keyring::register` ([facade.rs](../../src/big_hive/facade.rs)) generates fresh prekeys when storage is empty; `keyhive_core` `0.12.3` reconstructs an active individual from its stored `(ShareKey, ShareSecretKey)` pairs (`encode_key_pairs`) and signed `KeyOp`s (`SignedKeyOp`), which `BigHive` does not yet expose as an import-first `PrekeyBundle` or freeze across restarts (`prekey_floor: 0`).
   - `Realms::mint` ([realm.rs](../../src/big_cabinet/keyline_drawers/realm.rs)) keys realms by `DrawerId` upfront rather than allowing an unbound realm to be minted before admission.
   - `found_drawer` ([found.rs](../../src/big_cabinet/keyline_drawers/found.rs)) mints standard Keyline drawer roles upfront; collapsing minimal single-doc drawers without inadvertently giving relays `Read` over the content document is unresolved and deferred, so both invite drawers and per-invitee invite realms use standard Keyline drawers (`found_drawer`).
   - `closure.rs` ([closure.rs](../../src/big_hive/keyhive_driver/hive/closure.rs)) extends `reach` only from `audience → subject` (`extend`) and keeps member chains only for groups in `members` (`descend`).
   - Relay sponsorship (ADR 005 / ADR 073 §6) is not yet implemented.

## Considered options

- **Expose the five-method live handshake to UI.** Requires simultaneous liveness and a bidirectional out-of-band exchange; cannot work as a link. Rejected as the user-facing invite protocol (retained as the low-level admission primitives).
- **Shared staging group with front-key self-add (ADR 067 §3 as first sketched).** Invitees add their realm proxies to one shared staging group or document. Anyone holding the link sees every other invitee's attempt and realm proxy (count leak and cross-invitee enumeration). Rejected.
- **Sealed-box XRPC inbox (prekey ECDH + write-only post token).** Hides counts from other link holders and keeps links short, but introduces a parallel non-keyhive transport with its own ACL, storage, and sync semantics outside local-first Keyline/Subduction. Rejected.
- **Invite usher as a Keyline group administered by `MemberManagers` (or containing managers' drawer devices).** Avoids sharing an usher private key among managers, but `closure.rs::descend` replicates the usher group's member chain to every sender. That leaks `MemberManagers`, `Owners`, and manager realm keys to link holders and opens those nodes to grounded-junk DDoS (Q7 / C91). Rejected.
- **Bid drawers linked as children of the invite drawer for relay sponsorship.** Re-exposes bid counting to every invite link holder through the invite drawer's closure, defeating per-invitee bid drawers. Rejected.
- **Read-only invite drawer + isolated usher + per-invitee bid drawers (chosen).** Keeps everything in Keyline/Keyhive drawers over Subduction, severs all graph edges between invites and the target drawer, hides counts and bids between invitees, works both direct P2P and through relays, and generalizes to pairing and future sponsored inboxes.

## Decision

### 1. Vocabulary

Use **invite** as the single base noun, qualified by adjectives rather than inventing parallel metaphors:

| Term | Meaning |
|---|---|
| **invite** | The mechanism; kinds include **drawer invite** and **pairing invite** (open vocabulary). |
| **invite link** | The versioned bearer envelope delivered to an invitee (URL fragment, paste, or QR). |
| **invite drawer** | Standard Keyline drawer (`found_drawer`) holding the invite document. |
| **invite document** | Read-only description of the invite (tiered notice, usher, where to bid and collect, commitment, status, expiry). |
| **invite owner** | Throwaway realm proxy that owns the invite drawer so managers can update or close it without exposing any drawer realm. |
| **invite reader** | Standalone keyhive individual granted `Read` (in `Members`) on the invite drawer; its `PrekeyBundle` travels in the invite link. |
| **invite usher** | Standalone keyhive individual `U_ind` per invite (with an optional isolated inbox group `U_inbox`) granted `Read` (in `Members`) by each invitee's invite realm; managers hold `U_ind`'s `PrekeyBundle` to read bids. |
| **invite realm** | Standard Keyline drawer (`found_drawer`) founded by an invitee (one per invitee) to hold its bid. |
| **invite bid** | Document inside an invitee's invite realm carrying its unbound target realm proxy card/proof and optional claim data. |
| **target commitment** | Hash commitment in the invite document allowing the invitee to verify the admitted drawer (or pairing target) after admission. |
| **invite record** | Manager-scoped drawer datum tracking one active or retired invite and its custody keys. |
| **invite admission** | Manager-scoped drawer datum tracking one reviewed, admitted, or rejected bid. |

Verbs: **issue** (manager), **open** (invitee), **bid** (invitee), **usher** / **review** (manager), **admit** (manager), **close** / **expire** (manager).

### 2. Graph isolation invariant

There must be **zero Keyline authority edges** between the target drawer's graph (including `Drawer`, `Owners`, `MemberManagers`, `Members`, `Curators`, `Meta`, `ManagerMeta`, and any manager's drawer realm proxy) and any invite object (**invite drawer**, **invite owner**, **invite reader**, **invite usher**, or **invite realm**).

- The **invite drawer** is founded by a fresh throwaway **invite owner**, never by the issuing manager's drawer realm. It grants `Read` to the **invite reader** and, when relay-backed, `Read` on `Relays` to the serving relay.
- The **invite usher** `U_ind` is a fresh standalone keyhive individual per invite. It holds no standing on the target drawer and never signs any drawer operation.
- When a relay-backed non-drawer inbox group `U_inbox` is used, its only members are `U_ind` (`Admin`) and the relay (`Relay`). `MemberManagers` and manager drawer realms are never added to `U_inbox`.

### 3. Manager-only drawer storage (`ManagerMeta`) and custody

`Meta` is relay-readable, not manager-only. `RoleKind::Sensitive` is not manager-only either: plain `Members` and `Curators` read it, and only `Relays` do not. The legacy `MetaRoot::Sensitive` used by blob admission is a separate surface and does not provide a Keyline metadata role for invites.

- Add a non-rotating drawer metadata role **`ManagerMeta`** to `RoleKind`, rooted in `Owners` at `Edit`, with `MemberManagers` granted `Edit` (never `Admin`). Plain `Members`, `Curators`, and `Relays` have no access to `ManagerMeta`.
- When `MemberManagers` rotates (`OpenDrawer::rotate`), `Owners` grants `Edit` on `ManagerMeta` to the new `MemberManagers` generation and revokes the old generation in the same plan. No document root edges move. Rotation must refuse descriptors containing an unknown role before issuing any certificate: carrying unknown roles is safe for readers, but a writer cannot know which authority edges it must retire. This cannot protect against already-built writers that silently skip unknown roles; upgrade all drawer owners that can rotate before using this layout. Pre-077 drawers are not migrated by this ADR.
- Each drawer has one descriptor-named document rooted in `ManagerMeta` and `Owners`. The invite methods read and edit this document directly through BigHive, which enforces Keyline standing. It is neither listed as general drawer content nor registered as a blob inventory. It stores:
  - **Invite records:** invite ID (= invite drawer ID), kind, status (`open | closed | expired`), `createdBy`, `createdAt`, `expiresAt`, `nonce`, `targetCommitment`, and the key bundles for the **invite usher** `U_ind` and the **throwaway invite owner**. Retaining the invite owner lets any manager later update the invite document (for example, marking it closed) or revoke the invite reader. A record holds no addresses: they are in the invite document. For a co-hosted invitation, optional `bootstrap` pairs an explicit `via` reference to a verified target anchor's `nodeTicket` with the separate invite-device `contactCard`. A manager who received custody but not the invite can then fetch it as the throwaway owner. Only the transport addresses are reused; no target key is used for invite sync. Without that common route a second manager can open the ordinary link to seed the bulletin.
  - **Invite admissions:** invite ID, invite realm and bid document IDs, offered `G''`, its device card and establishment proof, the bid's display name, status (`pending | admitted | rejected`), `decidedBy`, `decidedAt`, and `profileDoc` for a placeholder minted at admission. The name is a copy so that a rejected bid stays readable after its drawer expires. An admission holds no addresses and no DID claim. The lasting public record of an admitted person is their [`drawer.member`](2026-12-21-participant-identity-and-drawer-association.md#2-the-member-list-is-a-datum-per-member-keyed-by-realm-proxy) entry, not this one.
- Expiry and duplicate detection are enforced **solely at admission** against these records, never at the invite drawer. Admission caps and single-use are **not** part of this version: no cap field is carried, and every reviewed bid is admitted. Distributed counting belongs with big tasks.

### 4. Node addressing (`dnode:`) and the invite link

- Define **`dnode:`** as the node-address scheme across the system (not invite-only). This version models one transport, the only one the node can dial:
  - `dnode:iroh:<iroh-endpoint-ticket>`
  The scheme keeps a transport tag so a future transport is a variant rather than a new scheme. HTTPS and WSS were sketched before any such sync transport existed and are removed: nothing dials them, and they may never ship. Unknown transport tags are refused at parse. Keyhive contact cards stay separate from `dnode:` addresses because transport endpoints and keyhive identities are distinct keys.
- In datums, addresses appear only in [`nodeTicket`](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes) datums, which pair them with the contact card of the node that answers there. Everything else refers to those datums by reference.
- An address list is an **ordered preference list**, not a set: a dialer tries it first-success and does not retry the list after the chosen connection ends. A drawer, including an invite drawer, may have several anchors, each with its own `nodeTicket`; the link names one of them. Relay federation of drawers via cross-relay signatures is deferred (see Deferred).
- The **invite link** is a versioned postcard envelope encoded as unpadded multibase base64url (`u…`); base32 is only used inside Iroh's own endpoint ticket. For web delivery, the envelope travels in the URL fragment (`https://<app>/invite#<envelope>`) so it is never sent to HTTP servers. Bare tokens work for paste and QR.
- Envelope v1 contains:
  - `kind` (`drawer-invite`, `pairing-invite`, open),
  - `invite_drawer: DrawerRef`,
  - `reader_bundle`: `PrekeyBundle` (signing seed + `keyhive_codec`-encoded prekey pair and signed `AddKeyOp` for a single prekey) for the **invite reader**,
  - `addresses: Vec<DnodeAddress>` and `node_card: ContactCard`, copied from one anchor of the invite drawer. This is the first contact: the holder cannot read the drawer yet, so it cannot look the address up. Once it can, it uses the anchors' own datums,
  - `expires_at_ms: u64` (advisory). The envelope is our own binary format, not a token standard, and milliseconds are shorter there. Every datum uses a timestamp string, `expiresAt`.
- The link carries **no target drawer ID**.

### 5. Invite document and drawer verification (`targetCommitment`)

The **invite document** is the single content document that the invite owner writes in the invite drawer. Because the invite reader bundle is a bearer secret, treat everything in the invite drawer as readable by anyone who obtains the link (including a relay that harvests links). The invite reader is an ordinary `Read` member of the whole invite drawer, so it can also read that drawer's anchor announcements without another grant.

```json
"org.example.daybook.invite/main": {
  "kind": "drawerInvite",
  "status": "open",
  "notice": { "tier": "titled", "title": "…" },
  "usher": "dtxt:datum:self/org.example.daybook.nodeTicket/usher",
  "bidAt": ["dtxt:datum:self/org.example.daybook.anchorOffer/bids"],
  "collectAt": ["dtxt:datum:self/org.example.daybook.nodeTicket/collect"],
  "expiresAt": "2026-12-31T00:00:00Z",
  "nonce": "…",
  "targetCommitment": "…"
}
```

The document holds the datums it refers to, in the [shared shapes](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes). References are explicit all the same.

- **`notice`** is the human-readable preview the issuer supplied. Applications provide optional `title` and `summary` independently. The stored `tier` above is derived for compatibility with existing invite documents, not an input to disclosure. In particular a summary never authorizes a drawer title lookup. (An optional `inboxGroup` ID is unchanged.)
- **`usher`** is a `nodeTicket` with the usher's contact card, to which the bidder grants `Read`. Its `addresses` are filled when the issuer's own node answers as the usher, and empty when bids go through a host. **The usher has no identity datum.** It is a throwaway key, and tying it to a person would expose the inviter to everyone holding the link.
- **`bidAt`** lists hosts where the usher watches for bids and which accept anchoring requests, as [`anchorOffer`](2026-12-21-anchor-enrollment-and-sponsorship.md#6-the-private-records) datums with a null `contact`. It is empty when the issuer's node takes bids directly.
- **`collectAt`** lists where to collect an admission. Each is a copy of the contact card and addresses of an anchor of the **target** drawer, since only a node holding the target can serve the grant ([ADR 085 §4](2026-12-21-invitations-across-disconnected-lifetimes.md)). It is a copy because the bidder cannot yet read the target drawer, where the original is. The issuer refreshes it through the invite owner if the anchor's address changes.
- **`targetCommitment`** lets the bidder check which drawer it was let into without the invite naming it:
  - For a drawer invite: `BLAKE3("drawer-invite" || drawer_id || nonce)`.
  - For a pairing invite: `BLAKE3("pairing-invite" || target_group_id || nonce)`.
- The raw `drawer_id` is never placed in the invite document.

These replace `usherCard`, `bidNodeCard`, `bidAddresses` and `collectCard`.

**The invite drawer has anchors like any drawer.** They announce themselves in it with a `drawer.anchor` ([ADR 080 §2](2026-12-15-voluntary-anchors-and-drawer-reachability.md#2-the-anchor-announces-itself)). The issuer obtains one by asking a host from its anchor offers; without a host, the issuer's own node announces itself, even if it is a laptop.

**Expiry.** `expiresAt` on the invite is also the term of the invite drawer's anchorship, so its host can drop the drawer on time without knowing it was an invite. An anchorship always has a term, so an invite served by a host always expires. Expiry cleans up; it is not revocation. A host dropping its copy cancels no access already granted.

### 6. Per-invitee invite realm and bid protocol

1. **Open.** The invitee decodes the invite link, registers the **invite reader** via an import-first `PrekeyBundle` path (with durable frozen prekeys so its prekeys never refill), dials a listed `dnode:` address as the invite reader, and syncs the invite document.
2. **Mint two separate realms.** The invitee creates:
   - a fresh throwaway **invite realm** (a standard Keyline drawer founded via `found_drawer`), granting the **invite usher** `Read` in `Members` (`subject = Members, audience = usher, power = Read`) and, when relay-backed, the bid relay `Read` on `Relays`; and
   - a fresh, **unbound** target drawer realm proxy **`G''/S''/D''`** (never reused across bids).
3. **Why invitees cannot count or see each other.** Each invitee delegates *its own* invite realm's `Members` role to the usher (`audience = usher`). Because [closure.rs](../../src/big_hive/keyhive_driver/hive/closure.rs) extends `reach` only from `audience → subject` and never from `members`, invitee A's closure contains neither invitee B's invite realm nor any delegation targeting the usher from B.
4. **Write and sync the invite bid.** Inside its invite realm, the invitee writes the **invite bid** document, which reuses the [shared datums](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes) for everything that is not specific to a bid:

   ```json
   "org.example.daybook.invite.bid/main": {
     "kind": "drawerInvite",
     "offeredGroup": "<G''>",
     "proof": ["<G'' establishment events, for welcome_group>"],
     "node": "dtxt:datum:self/org.example.daybook.nodeTicket/main",
     "profile": "dtxt:datum:self/org.example.daybook.profile/main",
     "identity": null,
     "expiresAt": "2026-12-31T00:00:00Z"
   }
   ```

   - `node` carries `D''`'s contact card. Its `addresses` are normally **empty**: only a node that serves others publishes an address, and a bidder collects instead of being called (ADR 085 §4). A bidder that can be reached may fill them.
   - `profile` and `identity` are what the bidder chooses to show the managers. Both are optional.
   - `G''` is **never** added to the invite realm's authority graph.
   - **Where it goes.** If the invite lists a host in `bidAt`, the invitee asks that host to anchor the invite realm with the two enrollment calls of [ADR 087](2026-12-21-anchor-enrollment-and-sponsorship.md), and the host announces itself there like any anchor. Otherwise the invitee syncs directly to the usher's `addresses`. The bid's `expiresAt`, no later than the invite's, is also the term of that anchorship.
5. **One bid per invite realm.** The invitee founds the realm for exactly one attempt and roots exactly one document (the bid) in it. A realm that roots more than one document is **ambiguous**: nothing distinguishes a retry, an updated bid, or another writer's document, so no guess is safe. Review hides such a realm and `admitBid`/`rejectBid` fail with `AmbiguousInviteBid` rather than admitting one of its documents. Each new attempt mints a new realm.

### 7. Usher watch, admission, and verification

1. **Usher watch.** The usher discovers a bid by watching its own closure for new grants of `Read` over an invite realm. With a host, a manager's node connects to the host in `bidAt` as `U_ind` and watches there; without one, the issuing node serves `U_ind` at the usher's `addresses`. Other managers can import `U_ind` from `ManagerMeta` and watch the same host, which is what makes review possible while the issuer is offline. The native flow uses sequential review. Concurrent use of an usher key by several managers remains deferred.
2. **Review and admit.** A manager checks the invite record (`status == open`, not expired, not duplicate), ingests `G''`'s establishment proof via `welcome_group`, then uses one BigHive plan to grant **`G''` directly** into the target role as the manager's drawer steward `S` and write the **invite admission** in `ManagerMeta`, the `drawer.member` entry and the placeholder document. The profile and identity are copied from the bid, since the bid drawer is temporary ([ADR 086 §4](2026-12-21-participant-identity-and-drawer-association.md#4-provisional-placeholder-for-the-demonstration)). The plan requires the same local `ManagerMeta` heads the manager checked, which serializes admissions on one replica only. There is no cross-replica coordination and none is needed while invites have no admission cap: two replicas admitting the same bid write the same idempotent grant and one visible decision, and two replicas admitting different bids is the intended outcome. Conflicting role overrides are additive in Keyline (the higher power wins), while the visible decision shows one; a single visible role is a policy nicety, not a consistency requirement. A bid realm that roots more than one document is not reviewable (§6.5): listing omits it and both decisions fail with `AmbiguousInviteBid`.
3. **Bulletin-board invariant.** The invite is never an authority chain. Closing the invite drawer, revoking the invite reader, or retiring `U_ind` cannot affect an admitted member's standing in the target drawer.
4. **Admission discovery and commitment check.**
   - **Mechanism:** The invitee dials a node in `collectAt` as `D''` and watches `G''`'s closure there for the grant ([ADR 085 §4](2026-12-21-invitations-across-disconnected-lifetimes.md)). If the bid published an address, the admitting manager also dials `D''`. Either way the invitee discovers `drawer_id` from the grant and verifies `BLAKE3("drawer-invite" || drawer_id || nonce) == targetCommitment`. Without this check, anyone who could read the bid could add `G''` to a different drawer and have it taken for the promised one.
   - On match, the invitee requests the descriptor as `D''`. Until the descriptor is readable and names `drawer_id`, the attempt and its collection route survive a restart. Only then does the invitee bind `G''` to `drawer_id` in its realm index and follow the drawer normally. On mismatch — or if `G''` is admitted to an unexpected second drawer — the invitee ignores the unwanted drawer and discards `G''/S''/D''`.
   - A committed local grant does not imply that the invitee has received it. ADR 085 covers delivery across disconnected lifetimes; replacing the watch with a message is deferred.

### 8. Implementation prerequisites

1. **Import-first `PrekeyBundle` and frozen prekeys in `BigHive`.** Add a single-prekey `PrekeyBundle` codec (`keyhive_codec`-encoded `encode_key_pairs` + `SignedKeyOp`) and an import-first registration path on `BigHive` so a node imports an existing individual's prekey pair and signed `AddKeyOp` instead of generating new ones. Persist frozen shared individuals (`006_frozen_individuals.sql` in `big_hive`, setting `prekey_floor: 0` on their boundary lanes across restarts) so neither the issuer nor consumers ever refill or diverge prekeys on `invite reader` or `U_ind`.
2. **Unbound realms in `Realms`.** Store unbound realms separately from `big_cabinet_realms` and key their secrets by `group`. Only insert the bound realm and descriptor into the normal index after verification (or discard `G''/S''/D''` on commitment mismatch or duplicate admission). An unbound realm refers to its invite and bid documents and copies no addresses out of them.
3. **Standard Keyline drawers first, sponsored inboxes later.** Invite drawers and per-invitee invite realms use standard Keyline drawers (`found_drawer`), while `Curators` (or above: `Owners ⊇ MemberManagers ⊇ Curators ⊇ Members`) remains the required signer when child-drawer listing is wired. The protocol runs end-to-end direct P2P (the usher's `addresses`) or through a host that anchors the drawers (ADR 087). Later, relays may support general **sponsored inboxes** (non-drawer groups separately metered for count, size, and expiry, admitting unknown peers presenting a bounded batch targeting a sponsored inbox) that plug into the same usher slot with zero change to the invite graph.

### 9. Node integration and MVP handoff

- Claytxt can use the five methods in `org.example.daybook.drawers.invites` without calling the low-level handshake. The [wire snapshot](../../src/big_cabinet_core/schemas/lexicons) contains the request and response schemas:
  - `issueInvite` returns a bearer `inviteLink` and, when given a `baseUrl`, an `inviteUrl` with the token in its fragment. Do not log either value.
  - `openInvite` accepts either form and returns the read-only preview. `submitInviteBid` accepts the same link, creates a bid and returns its reference; it does not grant access.
  - `listInvites` takes the drawer id. It returns pending bids and recorded decisions, never custody.
  - `manageInvite` accepts `admitBid`, `rejectBid`, or `close`. Successful `admitBid` means the grant and decision committed locally, not that the invitee received the grant. `admitBid` and `rejectBid` return `AmbiguousInviteBid` when the named bid realm roots more than one document.
- The existing drawer follower registers BigHive interests for usher-visible bid documents and verifies and binds incoming admissions on the invitee. It never approves a bid: approval is an explicit `manageInvite` action.
- The node's invite adapter dials Iroh addresses; `dnode:` currently carries no other transport.

## Consequences

- **Unified substrate.** Drawer invites, pairing invites, and direct P2P invites all use Keyline drawers, Automerge documents, and Subduction sync — no extra transport, storage, or ACL layer.
- **Privacy properties.** Invitees cannot enumerate or count each other; link holders cannot learn the target drawer ID, `MemberManagers`, `Owners`, or any manager's drawer realm proxy; each bid uses a fresh `G''`.
- **Residual visibility (accepted).** A relay mediating an invite sees bid count and timing, can correlate the invite drawer with the usher if it harvests the link, and can verify `targetCommitment` if it also relays the target drawer. `collectAt` names a target anchor by the card it uses in the target drawer, so someone holding two links to one drawer can tell that they match, though not which drawer it is. Hiding counts from the relay itself requires a mixnet or ORAM and is out of scope.
- **Departed-manager residual (accepted).** Keyhive can retain historical membership and revocation events; seeing an event is not permission to pull or decrypt newer `ManagerMeta` content. The serving peer checks current Keyline standing, even when the departed manager's replica still has stale standing. Rotation does not erase records or custody keys the manager already copied. Expiry is an admission check, not a way to erase old custody.
- **Spam boundary.** A leaked link can produce unwanted bids. Expiry and duplicate checks do not meter incoming bid traffic. The separate invite and bid realms keep that traffic out of the target drawer's authority graph, and a host's limits per anchorship and in total bound what bids can store there (ADR 087 §7).

## Deferred

- **Minimal / single-doc drawer founding.** Collapsing invite drawers or other minimal single-doc drawers to fewer roles without giving relays `Read` over the content document (and deciding whether non-owner editors can grow a minimal drawer) is unresolved and deferred; standard `found_drawer` is used for both invite drawers and invite realms.
- **Relay sponsored inboxes and bounded unknown-peer handshake.** Separate ADR when relay sponsorship (ADR 005 / ADR 073 §6) is built; covers user-minted non-drawer inbox groups, per-inbox spam/size/count/expiry budgets, and bounded first-contact ingest from unknown bid-realm peers.
- **Admission signaling / general messaging.** Replacing `G''` closure watching with an explicit admission notification (via a sponsored inbox or future messaging layer) so admission discovery works cleanly across relays and with many pending bids.
- **Several managers watching one host.** Anchored bids (§§5–7) give every manager a route to them: the host in `bidAt`, dialed as the usher. An invite whose bids go straight to the issuer still has no such route, and review elsewhere only works on replicas that happened to sync those documents. Concurrent use also needs the transport to tolerate several connections naming the same peer individual from different nodes (today `peers` keys a session by `(ours, peer)` and refuses `peer == ours`).
- **Admission caps and single-use.** Removed from this version (`max_admissions` is gone); distributed counting belongs with big tasks.
- **Deterministic bid identity.** The current rule enumerates the documents rooted in a bid realm, so review can change as that set changes and a replica that has not synced an extra document can admit before another refuses it. The fix is to make the bid immutable by construction: found the bid document in the invite realm's founding plan and name its `DocId` in the realm descriptor content (or a dedicated `bid` field), as `ManagerMeta` is named today. Review then reads that id and never re-enumerates; extra documents cannot become "the bid", and the ambiguity check becomes a defensive assertion rather than a policy.
- **Admission notification through the bid document.** Instead of dialing `D''`, the usher could be granted `Edit` on the bid document and write the admission decision into it; the bidder watches the nodes it seeded (usually one) and then syncs the grant from the admitted drawer. Bid fields and the decision should be separate datum slots so the bidder's authorship stays visible. Deferred with the dial work: it still leaves the bidder watching every seeded node.
- **Programmable dialing.** A dial policy as datums in drawers (targets, roles such as relay/anchor/preferred, backoff, session identity) replacing the configured `Vec<NodeTicket>` list and per-scenario one-shot dials. This is the prerequisite for retries, N-node seeding and watching, and multi-manager fetching.
- **Multiple dissemination nodes per invite.** Letting an invite name N serving nodes (so each manager can add a preferred poll node, and bidders seed and watch N nodes) scales better than one. The shapes allow it: `bidAt` and `collectAt` are lists and the invite drawer can have several anchors. The link still names one, and seeding and watching several is not built.
- **Relay federation with cross-relay signatures.** Drawer descriptors could carry signatures authorizing relays to federate a drawer across each other. Cross-relay programming would need signatures from paying users on both relays, plus metering; candidate for the ledger.
- **DID verification.** A bid can carry an `identity` datum with a proof; checking it lands with the DID identity work.
- **Bearer anchor tokens** for bidders, once hosts stop accepting anybody (ADR 087 §7).
- **Pairing-invite payload schema.** Envelope `kind = pairing-invite` and `"pairing-invite"` commitment domain are reserved now; the pairing bid payload and device-group admission steps are specified when twin-device pairing is built.
