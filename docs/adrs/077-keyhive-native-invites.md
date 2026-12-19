# ADR 077: Keyhive-native invites via per-invitee bid drawers and isolated ushers

**Status:** Proposed (draft for operator review, 2026-12-05).

**Amends:** [ADR 067 §3](067-default-privacy-identity-per-drawer.md) (replaces the shared staging group and front-key self-add with a read-only invite drawer, an isolated usher, and per-invitee bid drawers).

**Related:** [ADR 005](005-relay-sponsorship-retention-admission.md) (relay sponsorship and unknown-peer admission), [ADR 066](066-open-versus-serve-and-identity-above-nodes.md) (multi-individual hives), [ADR 074](074-one-machine-per-document.md) (one Document machine per document), [ADR 075](075-one-iroh-endpoint-per-node.md) (one shared endpoint, routing by subduction identity); also builds on ADR 073 (drawers on Keyline).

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
| **invite document** | Read-only description of the invite (tiered notice, usher card, addresses, commitment, status, expiry). |
| **invite owner** | Throwaway realm proxy that owns the invite drawer so managers can update or close it without exposing any drawer realm. |
| **invite reader** | Standalone keyhive individual granted `Read` (in `Members`) on the invite drawer; its `PrekeyBundle` travels in the invite link. |
| **invite usher** | Standalone keyhive individual `U_ind` per invite (with an optional isolated inbox group `U_inbox`) granted `Read` (in `Members`) by each invitee's invite realm; managers hold `U_ind`'s `PrekeyBundle` to read bids. |
| **invite realm** | Standard Keyline drawer (`found_drawer`) founded by an invitee (one per invitee) to hold its bid. |
| **invite bid** | Document inside an invitee's invite realm carrying its unbound target realm proxy card/proof and optional claim data. |
| **invite commitment** | Hash commitment in the invite document allowing the invitee to verify the admitted drawer (or pairing target) after admission. |
| **invite record** | Manager-scoped drawer datum tracking one active or retired invite and its custody keys. |
| **invite admission** | Manager-scoped drawer datum tracking one reviewed, admitted, or rejected bid. |

Verbs: **issue** (manager), **open** (invitee), **bid** (invitee), **usher** / **review** (manager), **admit** (manager), **close** / **expire** (manager).

### 2. Graph isolation invariant

There must be **zero Keyline authority edges** between the target drawer's graph (including `Drawer`, `Owners`, `MemberManagers`, `Members`, `Curators`, `Meta`, `ManagerMeta`, and any manager's drawer realm proxy) and any invite object (**invite drawer**, **invite owner**, **invite reader**, **invite usher**, or **invite realm**).

- The **invite drawer** is founded by a fresh throwaway **invite owner**, never by the issuing manager's drawer realm. It grants `Read` to the **invite reader** and, when relay-backed, `Read` on `Relays` to the serving relay.
- The **invite usher** `U_ind` is a fresh standalone keyhive individual per invite. It holds no standing on the target drawer and never signs any drawer operation.
- When a relay-backed non-drawer inbox group `U_inbox` is used, its only members are `U_ind` (`Admin`) and the relay (`Relay`). `MemberManagers` and manager drawer realms are never added to `U_inbox`.

### 3. Manager-only drawer storage (`ManagerMeta`) and custody

`Meta` is relay-readable, not manager-only. `RoleKind::Sensitive` is reserved but is not founded or used by Keyline drawers today. The legacy `MetaRoot::Sensitive` used by blob admission is a separate surface and does not provide a Keyline metadata role for invites.

- Add a non-rotating drawer metadata role **`ManagerMeta`** to `RoleKind`, rooted in `Owners` at `Edit`, with `MemberManagers` granted `Edit` (never `Admin`). Plain `Members`, `Curators`, and `Relays` have no access to `ManagerMeta`.
- When `MemberManagers` rotates (`OpenDrawer::rotate`), `Owners` grants `Edit` on `ManagerMeta` to the new `MemberManagers` generation and revokes the old generation in the same plan. No document root edges move. Rotation must refuse descriptors containing an unknown role before issuing any certificate: carrying unknown roles is safe for readers, but a writer cannot know which authority edges it must retire. This cannot protect against already-built writers that silently skip unknown roles; upgrade all drawer owners that can rotate before using this layout. Pre-077 drawers are not migrated by this ADR.
- Each drawer has one descriptor-named document rooted in `ManagerMeta` and `Owners`. The invite methods read and edit this document directly through BigHive, which enforces Keyline standing. It is neither listed as general drawer content nor registered as a blob inventory. It stores:
  - **Invite records:** invite ID (= invite drawer ID), kind, status (`open | closed | expired`), `created_by`, `created_at`, `expires_at`, `nonce`, `invite_commitment`, and the key bundles for the **invite usher** `U_ind` and the **throwaway invite owner**. Retaining the invite owner lets any manager later update the invite document (for example, marking it closed) or revoke the invite reader.
  - **Invite admissions:** invite ID, invite realm ID, offered `G''`, device card, optional DID claim summary, status (`pending | admitted | rejected`), `decided_by`, `decided_at`.
- Expiry and duplicate detection are enforced **solely at admission** against these records, never at the invite drawer. Admission caps and single-use are **not** part of this version: no cap field is carried, and every reviewed bid is admitted. Distributed counting belongs with big tasks.

### 4. Node addressing (`dnode:`) and the invite link

- Define **`dnode:`** as the node-address scheme across the system (not invite-only). This version models one transport, the only one the node can dial:
  - `dnode:iroh:<iroh-endpoint-ticket>`
  The scheme keeps a transport tag so a future transport is a variant rather than a new scheme. HTTPS and WSS were sketched before any such sync transport existed and are removed: nothing dials them, and they may never ship. Unknown transport tags are refused at parse. Keyhive contact cards stay separate from `dnode:` addresses because transport endpoints and keyhive identities are distinct keys.
- Address lists (`addresses`, `bid_addresses`, invitee `invitee_addresses`) are **ordered preference lists**, not sets: a dialer tries them first-success and does not retry the list after the chosen connection ends. There are no relay/anchor/preferred role tags and no dissemination across several nodes in this version; adding roles or multiple serving nodes per invite would change the envelope and the dial policy together. N-node dissemination, and relay federation of drawers via cross-relay signatures, are deferred (see Deferred).
- The **invite link** is a versioned postcard envelope encoded as unpadded multibase base64url (`u…`); base32 is only used inside Iroh's own endpoint ticket. For web delivery, the envelope travels in the URL fragment (`https://<app>/invite#<envelope>`) so it is never sent to HTTP servers. Bare tokens work for paste and QR.
- Envelope v1 contains:
  - `kind` (`drawer-invite`, `pairing-invite`, open),
  - `invite_drawer: DrawerRef`,
  - `reader_bundle`: `PrekeyBundle` (signing seed + `keyhive_codec`-encoded prekey pair and signed `AddKeyOp` for a single prekey) for the **invite reader**,
  - `addresses: Vec<DnodeAddress>` and `node_card: ContactCard` for the node(s) serving the invite drawer,
  - `expires_at: u64` (advisory).
- The link carries **no target drawer ID**.

### 5. Invite document and drawer verification (`invite_commitment`)

The **invite document** is the single content document inside the invite drawer. Because the invite reader bundle is a bearer secret, treat the invite document as readable by anyone who obtains the link (including a relay that harvests links):

- Fields: `kind`, `status` (`open | closed`), tiered human-readable notice (exposure tier chosen by the issuer; may omit drawer title or details), `usher_card: ContactCard` (and optional `inbox_group` ID), `bid_addresses: Vec<DnodeAddress>` and `bid_node_card: ContactCard`, `expires_at`, random 32-byte `nonce`, and `invite_commitment`.
- **Commitment:**
  - For a drawer invite: `invite_commitment = BLAKE3("drawer-invite" || drawer_id || nonce)`.
  - For a pairing invite: `invite_commitment = BLAKE3("pairing-invite" || target_group_id || nonce)`.
- The raw `drawer_id` is never placed in the invite document.

### 6. Per-invitee invite realm and bid protocol

1. **Open.** The invitee decodes the invite link, registers the **invite reader** via an import-first `PrekeyBundle` path (with durable frozen prekeys so its prekeys never refill), dials a listed `dnode:` address as the invite reader, and syncs the invite document.
2. **Mint two separate realms.** The invitee creates:
   - a fresh throwaway **invite realm** (a standard Keyline drawer founded via `found_drawer`), granting the **invite usher** `Read` in `Members` (`subject = Members, audience = usher, power = Read`) and, when relay-backed, the bid relay `Read` on `Relays`; and
   - a fresh, **unbound** target drawer realm proxy **`G''/S''/D''`** (never reused across bids).
3. **Why invitees cannot count or see each other.** Each invitee delegates *its own* invite realm's `Members` role to the usher (`audience = usher`). Because [closure.rs](../../src/big_hive/keyhive_driver/hive/closure.rs) extends `reach` only from `audience → subject` and never from `members`, invitee A's closure contains neither invitee B's invite realm nor any delegation targeting the usher from B.
4. **Write and sync the invite bid.** Inside its invite realm, the invitee writes the **invite bid** document containing `G''`, `D''`'s contact card, `G''`'s establishment proof (`welcome_group` proof), an optional `did_claim` + `did_proof` slot (for future DID verification), and any kind-specific payload. `G''` is **never** added to the invite realm's authority graph. The invitee syncs the invite realm to `bid_addresses` (direct P2P to the inviter's node, or to the relay).
5. **One bid per invite realm.** The invitee founds the realm for exactly one attempt and roots exactly one document (the bid) in it. A realm that roots more than one document is **ambiguous**: nothing distinguishes a retry, an updated bid, or another writer's document, so no guess is safe. Review hides such a realm and `admitBid`/`rejectBid` fail with `AmbiguousInviteBid` rather than admitting one of its documents. Each new attempt mints a new realm.

### 7. Usher watch, admission, and verification

1. **Usher watch.** The issuing node serves `U_ind` at `bid_addresses`. Other managers can import `U_ind` from `ManagerMeta` to read bid documents they have replicated. Custody alone does not replicate the issuer's bids: a route for other managers to fetch those documents still needs to be established and tested. Do not assume review or full close works while the issuer is offline.
2. **Review and admit.** A manager checks the invite record (`status == open`, not expired, not duplicate), ingests `G''`'s establishment proof via `welcome_group`, then uses one BigHive plan to grant **`G''` directly** into the target role as the manager's drawer steward `S` and write the **invite admission** in `ManagerMeta`. The plan requires the same local `ManagerMeta` heads the manager checked, which serializes admissions on one replica only. There is no cross-replica coordination and none is needed while invites have no admission cap: two replicas admitting the same bid write the same idempotent grant and one visible decision, and two replicas admitting different bids is the intended outcome. Conflicting role overrides are additive in Keyline (the higher power wins), while the visible decision shows one; a single visible role is a policy nicety, not a consistency requirement. A bid realm that roots more than one document is not reviewable (§6.5): listing omits it and both decisions fail with `AmbiguousInviteBid`.
3. **Bulletin-board invariant.** The invite is never an authority chain. Closing the invite drawer, revoking the invite reader, or retiring `U_ind` cannot affect an admitted member's standing in the target drawer.
4. **Admission discovery and commitment check.**
   - **Initial mechanism (MVP):** The invitee serves `D''` and includes its `dnode:` addresses in the bid. After granting access, the admitting manager dials `D''` from their drawer realm device. The invitee watches `G''`'s closure for the grant, discovers `drawer_id`, and verifies `BLAKE3("drawer-invite" || drawer_id || nonce) == invite_commitment`.
   - On match, the invitee binds `G''` to `drawer_id` in its realm index and follows the drawer's descriptor and relays normally. On mismatch — or if `G''` is admitted to an unexpected second drawer — the invitee ignores the unwanted drawer and discards `G''/S''/D''`.
   - **Known weakness:** Initial delivery requires a reachable invitee endpoint when the manager dials. A committed local grant does not imply that the invitee has received it. Durable delivery via an inbox or general messaging is deferred.

### 8. Implementation prerequisites

1. **Import-first `PrekeyBundle` and frozen prekeys in `BigHive`.** Add a single-prekey `PrekeyBundle` codec (`keyhive_codec`-encoded `encode_key_pairs` + `SignedKeyOp`) and an import-first registration path on `BigHive` so a node imports an existing individual's prekey pair and signed `AddKeyOp` instead of generating new ones. Persist frozen shared individuals (`006_frozen_individuals.sql` in `big_hive`, setting `prekey_floor: 0` on their boundary lanes across restarts) so neither the issuer nor consumers ever refill or diverge prekeys on `invite reader` or `U_ind`.
2. **Unbound realms in `Realms`.** Store unbound realms separately from `big_cabinet_realms` and key their secrets by `group`. Only insert the bound realm and descriptor into the normal index after verification (or discard `G''/S''/D''` on commitment mismatch or duplicate admission).
3. **Standard Keyline drawers first, sponsored inboxes later.** Invite drawers and per-invitee invite realms use standard Keyline drawers (`found_drawer`), while `Curators` (or above: `Owners ⊇ MemberManagers ⊇ Curators ⊇ Members`) remains the required signer when child-drawer listing is wired. The protocol runs end-to-end direct P2P (inviter's `dnode:` in `bid_addresses`) or against a dev relay without waiting on relay sponsorship. When relay sponsorship is built, relays will support general **sponsored inboxes** (non-drawer groups separately metered for count, size, and expiry, admitting unknown peers presenting a bounded batch targeting a sponsored inbox) that plug into the same usher slot with zero change to the invite graph.

### 9. Node integration and MVP handoff

- Claytxt can use the five methods in `org.example.daybook.drawers` without calling the low-level handshake. The [wire snapshot](../../src/wire_surfaces/snapshot/index.json) contains the request and response schemas:
  - `issueInvite` returns a bearer `inviteLink` and, when given a `baseUrl`, an `inviteUrl` with the token in its fragment. Do not log either value.
  - `openInvite` accepts either form and returns the read-only preview. `submitInviteBid` accepts the same link, creates a bid and returns its reference; it does not grant access.
  - `listInvites` takes a flattened drawer reference. It returns pending bids and recorded decisions, never custody.
  - `manageInvite` accepts `admitBid`, `rejectBid`, or `close`. Successful `admitBid` means the grant and decision committed locally, not that the invitee received the grant. `admitBid` and `rejectBid` return `AmbiguousInviteBid` when the named bid realm roots more than one document.
- The existing drawer follower registers BigHive interests for usher-visible bid documents and verifies and binds incoming admissions on the invitee. It never approves a bid: approval is an explicit `manageInvite` action.
- The node's invite adapter dials Iroh addresses; `dnode:` currently carries no other transport.

## Consequences

- **Unified substrate.** Drawer invites, pairing invites, and direct P2P invites all use Keyline drawers, Automerge documents, and Subduction sync — no extra transport, storage, or ACL layer.
- **Privacy properties.** Invitees cannot enumerate or count each other; link holders cannot learn the target drawer ID, `MemberManagers`, `Owners`, or any manager's drawer realm proxy; each bid uses a fresh `G''`.
- **Residual visibility (accepted).** A relay mediating an invite sees bid count and timing, can correlate the invite drawer with the usher if it harvests the link, and can verify `invite_commitment` if it also relays the target drawer. Hiding counts from the relay itself requires a mixnet or ORAM and is out of scope.
- **Departed-manager residual (accepted).** Keyhive can retain historical membership and revocation events; seeing an event is not permission to pull or decrypt newer `ManagerMeta` content. The serving peer checks current Keyline standing, even when the departed manager's replica still has stale standing. Rotation does not erase records or custody keys the manager already copied. Expiry is an admission check, not a way to erase old custody.
- **Spam boundary.** A leaked link can produce unwanted bids. Expiry and duplicate checks do not meter incoming bid traffic. The separate invite and bid realms keep that traffic out of the target drawer's authority graph; relay inbox quotas are deferred.

## Deferred

- **Minimal / single-doc drawer founding.** Collapsing invite drawers or other minimal single-doc drawers to fewer roles without giving relays `Read` over the content document (and deciding whether non-owner editors can grow a minimal drawer) is unresolved and deferred; standard `found_drawer` is used for both invite drawers and invite realms.
- **Relay sponsored inboxes and bounded unknown-peer handshake.** Separate ADR when relay sponsorship (ADR 005 / ADR 073 §6) is built; covers user-minted non-drawer inbox groups, per-inbox spam/size/count/expiry budgets, and bounded first-contact ingest from unknown bid-realm peers.
- **Admission signaling / general messaging.** Replacing `G''` closure watching with an explicit admission notification (via a sponsored inbox or future messaging layer) so admission discovery works cleanly across relays and with many pending bids.
- **Manager bid-fetch route.** Custody in `ManagerMeta` replicates the usher and owner bundles, not the invite realm or its bid documents. The usher is read-only and never writes a document; managers hold its key, so the gap is a dial route, not a write path. Until bidders can seed invite realms on shared serving nodes and managers can watch them as the usher, review and full close of an invite issued elsewhere only work on replicas that happened to sync those documents. This is the same delivery decision as sponsored inboxes, and it needs the transport to tolerate several connections naming the same peer individual from different nodes (today `peers` keys a session by `(ours, peer)` and refuses `peer == ours`).
- **Pending-bid redial (deferred behind programmable dialing).** `submitInviteBid` dials `bid_addresses` once and the manager's post-commit `D''` dial is best effort; neither side retries. Retrying belongs to a dial layer programmed by datums in drawers, not to an ad-hoc loop in the invite follower. The data is already split: the manager has the bid's `device_card` and `invitee_addresses` in the bid datum, while the bidder would need `bid_addresses`/`bid_node_card` saved with the unbound row (`open_invite` holds them in memory only).
- **Admission caps and single-use.** Removed from this version (`max_admissions` is gone); distributed counting belongs with big tasks.
- **Deterministic bid identity.** The current rule enumerates the documents rooted in a bid realm, so review can change as that set changes and a replica that has not synced an extra document can admit before another refuses it. The fix is to make the bid immutable by construction: found the bid document in the invite realm's founding plan and name its `DocId` in the realm descriptor content (or a dedicated `bid` field), as `ManagerMeta` is named today. Review then reads that id and never re-enumerates; extra documents cannot become "the bid", and the ambiguity check becomes a defensive assertion rather than a policy.
- **Admission notification through the bid document.** Instead of dialing `D''`, the usher could be granted `Edit` on the bid document and write the admission decision into it; the bidder watches the nodes it seeded (usually one) and then syncs the grant from the admitted drawer. Bid fields and the decision should be separate datum slots so the bidder's authorship stays visible. Deferred with the dial work: it still leaves the bidder watching every seeded node.
- **Programmable dialing.** A dial policy as datums in drawers (targets, roles such as relay/anchor/preferred, backoff, session identity) replacing the configured `Vec<NodeTicket>` list and per-scenario one-shot dials. This is the prerequisite for retries, N-node seeding and watching, and multi-manager fetching.
- **Multiple dissemination nodes per invite.** Letting an invite name N serving nodes (so each manager can add a preferred poll node, and bidders seed and watch N nodes) scales better than one issuer node, but the invite bulletin is a single Automerge document today: per-manager appends need per-node slots or one document per node, and the envelope gains a node list. Defer until the sponsored-inbox work picks the delivery shape.
- **Relay federation with cross-relay signatures.** Drawer descriptors could carry signatures authorizing relays to federate a drawer across each other. Cross-relay programming would need signatures from paying users on both relays, plus metering; candidate for the ledger.
- **DID verification.** `did_claim` and `did_proof` slots are reserved in the invite bid schema now; verification lands with the DID identity work.
- **Pairing-invite payload schema.** Envelope `kind = pairing-invite` and `"pairing-invite"` commitment domain are reserved now; the pairing bid payload and device-group admission steps are specified when twin-device pairing is built.
