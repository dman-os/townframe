# big_hive identities and default privacy

Status: Design direction agreed with the operator on 2026-11-28. Nothing here is built yet, except open versus serve and serving-only identities (stack branch 63).
Owner: the automata lane.
Updated: 2026-11-28
Scope: big_hive identities, invites, forward secrecy and relay-visible metadata, ahead of the big_cabinet drawer work.

## Threat model

Drawers live on relays run by different, possibly hostile operators. Access is federated and
interoperable, so a local authority can host your data. So the defaults must:

- minimize what any one relay learns;
- prevent correlation across drawers and across relays.

Relays already see only ciphertext. They do see:
- the Keyline graph (who delegated what to whom);
- the signer of every commit and fragment;
- which peer fetches which tree, and when;
- IP addresses.

## Where we stand against Signal, Megolm and MLS

| Property | big_hive today | Note |
|---|---|---|
| Relay can't read content | yes | |
| Post-compromise security | yes | BeeKEM rotations, like MLS's TreeKEM |
| Forward secrecy | no, by design | Causal encryption carries ancestors' keys so members read all history, and automerge needs that history. MLS has FS because it deletes old epoch secrets and gives no history. |
| Sender hidden from relay | no | Signal: sealed sender |
| Membership hidden from relay | no | Relays evaluate Keyline. Matrix leaks membership too. |
| Identity across contexts | one per hive, so linkable | Signal is also one account across groups |
| IP privacy | no | Same for Signal and Matrix |

## Decisions

**Identity per drawer.**
- Each device has its own keyhive individual per drawer, plus a per-drawer group of "my devices".
- No identity, prekey or actor key is ever reused across drawers.
- Each identity's secrets are under their own key-encryption key, so one identity's leak doesn't open the others. A full device compromise still opens all of them.
- The win is unlinkability across relays, plus a limit on the blast radius of a single identity's key leak.

**Invites by capability, single use.** An invite link carries the private key of an invite principal that may add one member, at a scoped power, never admin.
1. The invitee mints a fresh identity and uses the invite key to add it to a staging group.
2. The inviter confirms the identity and re-grants it directly from their own authority.
3. The inviter then retires the invite principal.

Revoking the invite principal *before* the re-grant would cut the invitee off, because Keyline evaluates delegation chains. This still needs checking against keyhive `design/keyline`.

The old note in `big-hive-design.md` ("a second subduction session over the same iroh endpoint and node identity") is superseded. There is one identity per endpoint, and the joiner connects as its fresh drawer identity.

**Forward secrecy is a per-space retention policy.**
- BeeKEM re-derives past root secrets from stored CGKA operations plus leaf secrets, so deleting derived keys alone gives nothing.
- FS means deleting old leaf secrets (`kh_key_pair`) after rotating past them, which costs history.
- For private conversations: a new keyhive document per shard, with old shards' leaf secrets and keys deleted after retention.

**Messaging-first products (later).**
- A keyhive document per space, so one BeeKEM.
- Messages are opaque, non-causal blobs in an append-only stream: the part store and `RevStream`, not automerge.
- Each message gets its own application key from the epoch.
- Not a sedimentree per message.

## What big_hive must change

1. **Keyhive per identity over one shared store.** One Keyline graph and one CGKA-operation store. Multi-tenant secrets: an identity column on `kh_key_pair`, `kh_content_key`, `kh_dek`, `kh_prekey_op` and `kh_pending_event`. A KEK per identity. The main design call is one keyhive driver multiplexing identities against one driver per identity, both sharing the database writer.
2. **The document's acting identity in the directory.** Encryption and decryption go through it.
3. **Writes sign as that identity.** The translator's signer is chosen per document, and the automerge actor's key bytes are that identity's. big_cabinet's actor attribution certificates follow.
4. **A full serving node per identity,** each on its own endpoint: rounds, content path and Hub peering. Hub sessions and standing are keyed by (local identity, peer).
5. **The facade:** `BigHive::open` takes no identity. An identity-scoped handle creates, opens, reads, writes and grants, since reads need the identity to decrypt.
6. **The invite protocol** as public API, with a Quint model and conformance.
7. **Later:** leaf-secret retention for FS; the message stream.
8. **Laws:**
   - unlinkability: no identity, prekey or actor key across drawers;
   - a relay observer in the multi-hive simulation, recording everything a relay stores or receives: only ciphertext, no cross-drawer identity, no prekey reuse;
   - the invite model.

## Later layers

- **Hiding membership from relays:** capability-based serving, with Keyline certificates encrypted to members.
- **Traffic analysis:** batching and cover traffic.
- **IP privacy:** Tor through Arti, or a VPN, under iroh.
