---
status: accepted
date: 2026-11-28
alias: ADR 067
related: [open-versus-serve-and-identity-above-nodes, node-orientations-and-the-relay-alpha, cabinet-drawers-and-selective-mirroring]
---

# Default privacy: an identity per drawer, invites by capability, and what forward secrecy costs

**Status:** Accepted in direction (operator, 2026-11-28). Nothing here is built except what ADR 066 builds. Revised 2026-11-28: that now
includes **individuals that read and write**, several per hive, each with secrets under its own key-encryption keys and its own
connections (`7bff38db`, `3d0cb637`, `833fe198`, `0b7410e5`); decision 2 is therefore *possible* in the hive, but no drawer yet uses it.
The invite protocol, forward-secrecy retention, the observer simulation and the messaging shape are still unbuilt. The mechanism of
forward secrecy and the messaging-first shape are marked open. As of [ADR 075](2026-12-02-one-iroh-endpoint-per-node.md),
individuals on the same default endpoint **are linkable by its QUIC key**; distinct drawer identities alone do not prevent that correlation.

**Evidence:** [`docs/scratch/adr-evidence/067.md`](../scratch/adr-evidence/067.md).

**Related:** [ADR 066](2026-11-28-open-versus-serve-and-identity-above-nodes.md) (the identity machinery this needs),
[ADR 038](2026-11-10-node-orientations-and-the-relay-alpha.md), [ADR 019](2026-10-27-cabinet-drawers-and-selective-mirroring.md) (drawers).

## Context

Drawers live on relays run by different, and possibly hostile, operators. Access is federated and interoperable: the whole point is that
your local authority can host your data and you can still use it, and that a drawer you share is held by whichever relay each member
chooses, not by one trusted vendor. So the defaults have to minimize what any one operator learns and prevent correlation **across drawers
and across operators**.

What a relay already cannot do: read content (it holds ciphertext at Relay standing). What it can see: the Keyline graph (who delegated what to
whom), the signer of every commit and fragment, which peer fetches which tree and when, and IP addresses.

How we compare, in the operator's own framing of the question ("how much weaker is it, and how much can we improve?"):

- **Post-compromise security:** yes. BeeKEM is a concurrent TreeKEM variant; rotations heal like MLS.
- **Forward secrecy:** **no, by design.** Causal encryption makes each block carry its ancestors' keys so a member can read all history, which a CRDT
  needs. MLS has forward secrecy because it deletes old epoch secrets and gives new members no history. Equal on post-compromise security, weaker on forward
  secrecy, better on history access.
- **Sender hidden from the relay:** no (Signal's sealed sender hides the sender from the server; we cannot).
- **Identity across contexts:** one per hive, so **linkable**. Signal is also one account across groups; per-context identity would go beyond it.

A second observation changed the design: BeeKEM re-derives past root secrets from stored CGKA operations (which relays store and serve) **plus the member's leaf
and prekey secrets**. A node key compromised therefore opens everything that identity was ever granted, back through history until revocation. Using the node's identity as the
context identity, as the previous implementation did, makes one stolen key a total loss and lets any relay link every drawer the node touches.

## Decision

### 1. Maximize privacy by default

- The default posture is the most protective one we can offer for day-to-day chats and documents; bespoke, stronger modes (activists) are separate and later.
- **This, over** a convenient default with opt-in privacy: the failure the operator named was "we sort of became lazy with our previous implementations and designs".

### 2. An identity per drawer

- Each device has its own keyhive identity **per drawer**, plus a small per-drawer group of "my devices". No identity, prekey or actor key is ever reused across drawers.
  Each identity's secrets are under their own key-encryption key.
- **Why:** unlinkability across relays and across drawers comes first (a relay cannot tell two drawers belong to one person). The blast radius of one identity's leaked
  keys is limited, **but only because each identity has its own KEK**: a full device compromise still opens every drawer on it.
- Inside one drawer a relay can tell a user's devices belong together; it learns that anyway. Across drawers, it cannot.
- big_cabinet's actors follow: the attribution certificate must be issued by the *drawer's* identity, so actor keys never carry across drawers (docs.md "Actors").
- **This, over** one node identity for everything: there is no value in reusing an identity across drawers, and the previous design's linkage came only from convenience.
- It requires "identities that read and write" (ADR 066 §3), which moved from "wait for dark nodes" to required. Revised 2026-11-28: built. Each individual's secrets are under key-encryption keys and a seed that **the embedder** supplies (`Embedder` seed, keks, rng) and that never enter the database; the hive asks for them when it first opens an individual. Whether the KEKs of different individuals are reachable from one keyring is the embedder's, so the "each identity has its own KEK" limit above holds only as far as the embedder keeps them apart (see the first review notes).

### 3. Invites by capability: the invitee mints its own identity

- A prekey-based invitation (the offline-invite mechanism) ties the invitee to whatever it later joins through the same prekey publication: anyone using that publication can
  link our joins. So invite **by capability** instead. The inviter makes a group (or invite principal) with power to add one member, and the link carries its **private key**. The invitee
  mints a **fresh** identity and uses that authority to add itself to a staging group. The inviter notices, confirms it is who they meant, and **re-grants that identity directly from its own
  authority**; only then does the inviter retire the invite principal (revoke it, or simply ignore it from then on).
- **Single use, scoped** (one member at a given power, never admin), and the new identity brings its own fresh prekey within the join, so prekeys are never reused.
- **Why the re-grant step:** in Keyline a delegation issued by the invite principal depends on that principal's chain, so revoking the invite principal first would cut the invitee off too.
  Re-granting from the inviter's own authority makes the invitee's standing independent of the invite key.
- **This, over** pre-key invitations (linkable) and over a second subduction session as the invite principal over the node's endpoint and identity (the earlier design note), which contradicts one
  identity per drawer: the joiner connects as its fresh drawer identity and the invite principal only signs the self-add.
- The behaviour of Keyline's revocation chaining must be **verified against `design/keyline` before building**.

### 4. Forward secrecy is a per-space retention policy, not a default

- Deleting derived document keys alone gives nothing, because BeeKEM re-derives past roots from stored CGKA operations plus leaf secrets. Forward secrecy therefore means
  **deleting old leaf secrets** (the `kh_key_pair` rows) after rotating past them, and it deliberately costs history. It is a per-space policy that keyhive would have to support
  ("prune leaf secrets older than epoch E").
- For private conversations: a **new keyhive document per shard**, with old shards' leaf secrets and keys deleted after retention. This gives coarse forward secrecy for one key agreement per shard,
  which is cheap at private-conversation scale; no envelope change is needed. (The "envelope mode" idea, a way to stop envelopes carrying ancestors' keys, was dropped as a result.)
- **This, over** making FS the default: it would give up history access, which an automerge document needs.

### 5. What stays out of reach, and what comes later

- Not available to us: Signal's sealed sender (the relay evaluates Keyline, so it sees signers). Membership is visible to relays, as it is in Matrix.
- Later layers, independent of identities: hiding membership from relays (capability-based serving, with Keyline certificates encrypted to members); traffic analysis (batching, cover
  traffic); IP privacy (Tor through Arti, or a VPN, under iroh). Per-context identities should come **first**, so that IP correlation is the only link left to break.

### 6. How we keep the properties: state them as laws

- **Unlinkability:** no two drawers share an identity, prekey or actor key; a structural check over the facade plus a generative test.
- **What an observer may see:** a relay-observer in the multi-hive simulation records everything a relay stores and receives; laws over that view: only ciphertext, no identity in more than one
  drawer, no prekey reused (this generalises the old test suite's ciphertext-only assertion).
- **The invite protocol:** a Quint model (single use, scope, revocation after use) with conformance, as for the keyhive boundary.

### 7. Messaging-first (later): one key agreement per space, messages as a non-causal stream

- **Open, not decided.** A messaging product would use one keyhive document per space (one BeeKEM) and carry messages as opaque blobs in an append-only stream (the part store and revision
  streams), each with its own application key derived from the epoch. A message's envelope carries no ancestors' keys, so a reader needs the epoch, not the history. **Not** a sedimentree per message:
  a tree is a sync and storage unit and would cost a sync summary and rows per message. This is where the comparison with Matrix's Megolm (a per-message hash ratchet) sits; it is recorded for
  direction only.

### 8. Direction (open): against MLS, and the default chat path

The Context compared us with MLS and Signal property by property. This section records where a discussion between the operator and the lead leaned for chat. **Nothing here is decided**; it is a direction.

**The default chat path** (direction, nothing built). Each layer removes one thing a relay could otherwise correlate:

1. **Per-context individuals** (section 2): one identity per drawer, so a relay cannot join two drawers by identity.
2. **Tor or a proxy under iroh**, so the source address is not a join key either (section 5's IP-privacy layer, promoted into the chat default).
3. **Sealed sender over a message transport that is not sedimentree.** Sedimentree commits are signed by their author and the relay evaluates Keyline, so a relay always sees the signer (section 5). Chat messages therefore travel as opaque blobs (the stream of section 7), where the sender can be sealed to the recipients and the relay authorizes the delivery without learning who sent it.
4. **An anonymous upload session, authorized by a member credential.** The uploader proves it is *a* member, not which one.
5. **Blinded-token sponsorship in the style of Privacy Pass,** so that a relay can bill or admit without learning whose drawer it is serving. **This amends ADR 005** (relay sponsorship and free-tier admission, which names the sponsoring account); the amendment is an open item, not made here.

**What remains weaker than MLS, even on that path:**

- **Forward secrecy.** MLS deletes epoch secrets. We can delete leaf secrets only by the retention policy of section 4, which costs history; the default path gets it per shard, not per message.
- **Membership and its timing are visible to the relay,** from the Keyline certificates it evaluates (who joined or left, and when). MLS hides membership from its delivery service.
- **G3:** a relay can evict members from a document's CGKA group (`design/threat_model.md`, G3 in the keyhive fork; see `docs/scratch/big-hive-known-problems.md` P3). Denial of service only. An MLS delivery service can drop or reorder messages but cannot sign removes.

**The high-privacy direction.** Keep Keyline, but encrypt its certificates to the members, and have relays authorize by anonymous capability tokens instead of by evaluating the graph. That hides membership and timing from relays (the first "later layer" of section 5). It is the same idea as items 4 and 5, applied to the whole graph.

**Considered, not chosen:**

- **Adopting MLS.** It needs a server that orders commits, and it has no partition-tolerant authority model. It would also be a second authority model beside Keyline, with the seam between the two where bugs would live.
- **BeeKEM without Keyline.** Group membership would then need an authority of its own, and anything partition-tolerant would reinvent Keyline (the operator's point).

## Consequences

- A user with many drawers has many identities and many prekeys; the Keyline graph a relay sees is per-drawer pseudonyms, so it reveals each drawer's structure but nothing across drawers.
- big_cabinet's drawer, actor and invite designs have to be built around identity per drawer (the operator: "most of the drawer stuff we just discussed is something we'll have to do when we get to big cabinet").
- Per-drawer identities multiply connection counts (ADR 066 §5): the privacy default is what makes "a connection per identity" necessary.
- A device compromise is still a total loss unless secrets are separated by KEK *and* the device's key storage is.

## Deferred

- The implementation, except what is built (revised 2026-11-28: multi-tenant secrets, per-individual KEKs and the individual-scoped handle are built, ADR 066): the invite protocol and its Quint model, leaf-secret retention for forward secrecy, and retiring an individual (dropping its secret rows, the forward-secrecy lever; open question 4 of the multi-individual design, not decided).
- The relay-observer simulation and the unlinkability laws (they need the multi-hive simulation).
- Hiding membership, traffic analysis and IP privacy.
- The messaging-first stream.
- The chat direction of section 8 (open), including its possible amendment of ADR 005.

## Review notes

These are critique, not decisions.

- **The transport is settled; the network is not.** One iroh endpoint per identity is forced (ADR 066 decision 4), so two drawers' identities present no common endpoint key. What still links them to a relay that sees both connections is the source IP address and timing, which is the later IP-privacy layer; until then a relay or colluding relays can correlate by address, and the operator's own note is that this is separate from, and second to, per-context identities.
- **The KEK claim is half the blast-radius argument and is untested.** "Each identity's secrets under their own KEK" limits one identity's leak only if the KEKs are not all held in the same process memory or
  reachable from the same keyring. The secrets store (`secret_utils_rs`) is not designed here.
- **Invite semantics rest on unverified Keyline behaviour.** The re-grant step is the fix for chain-dependent delegations, but whether revoking the invite principal after the re-grant leaves the re-granted identity untouched
  is what `design/keyline` must confirm (the ADR says so; no one has checked). There is also an interval in which the invitee holds a valid add-authority that the inviter has not yet confirmed.
- **The staging group is visible.** The inviter confirms "who it is" by watching a group: that group and the self-add are Keyline certificates every relay can see. It tells a relay that an invite was redeemed and when.
- **Per-drawer device groups reintroduce intra-drawer linkage by design.** A relay learns which devices of one person share a drawer. Acceptable, but it makes "identity per device per drawer" cost a group per drawer.
- **Forward secrecy by shard needs a retention clock nobody owns.** "Delete old shards' leaf secrets after retention" requires a policy, a deletion that actually happens on every device (including a backed-up one), and a way
  for a member who was offline to still read what they are owed. None of that is specified.
