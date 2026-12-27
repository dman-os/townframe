---
status: accepted
date: 2026-12-15
alias: ADR 080
amends: [node-relationships-drawer-roles-and-the-default-topology]
related: [default-privacy-identity-per-drawer, one-iroh-endpoint-per-node, keyhive-native-invites, participant-identity-and-drawer-association, anchor-enrollment-and-sponsorship]
---

# Voluntary anchors and drawer reachability

**Status:** Accepted direction (operator review, 2026-12-15; §2 replaced 2026-12-22). The code follows
the revised §2: a host publishes an expiring announcement in its own document, and followers make the checks there
before dialing. The rest is direction, not an implementation report.

**Amends:** [ADR 056](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md) §§3–5 and their consequences.
Keep the relationship vocabulary, the distinction between relationship and machine profile, and K1–K6.
Replace automatic mother grants and publication, mother-only dialing, the inline node/address list and the
assumption that all drawers at one anchor share one connection.

**Related:** [ADR 067: privacy per drawer](2026-11-28-default-privacy-identity-per-drawer.md),
[ADR 075: shared Iroh endpoint](2026-12-02-one-iroh-endpoint-per-node.md),
[ADR 077: introductions](2026-12-05-keyhive-native-invites.md),
[ADR 086: shared datum shapes](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes),
[ADR 087: private anchorship records](2026-12-21-anchor-enrollment-and-sponsorship.md),
[observation ledger](../scratch/private-observation-ledger.md#2026-12-15--baseline-for-adr-review).

## Context and requirements

Alice and Bob share a drawer. Alice edits a note on a train and closes her laptop before Bob wakes up.
If their devices never overlap, Bob needs somewhere else to get the edit. If they do overlap and have a
way to contact each other, they should not need a provider at all. Neither should have to publish a permanent
address to every drawer they join.

- **Work offline first.** Installation, local writes and direct synchronization between introduced peers must
  work without a provider account, global directory or user-managed mesh. Expect most traffic to go through
  always-on replicas. A family server and a commercial provider should be able to serve the same role.
- **Make asynchronous delivery possible.** Writers can initiate contact on reconnect, even for closed drawers.
  Readers can fetch while writers sleep. Neither requires an anchor to call a member back. Without a reachable
  replica holding the change, accept delay rather than claim availability.
- **Limit disclosure by default.** A provider may be adversarial. Require neither a global user or device ID
  nor a mother on unrelated paths. Don't reuse principals across unrelated direct grants, send a plaintext
  watchlist to a general observer or let an outsider test private activity with just a drawer ID. Publishing
  a contact is itself a disclosure.
- **Keep costs proportional to work.** Knowing or holding a drawer alone must not require an endpoint, live
  session or continuous watch. Count cold-open delay, idle traffic and battery as well as throughput.
- **Permit replacement.** A change of address, storage shard, observation distributor or transport should not
  require regranting drawer access. Changing the authorized principal is a different operation.

## Decision

### 1. An anchor is an offer to serve a drawer, not a new access level

A **twin** is another node of the same owner. A **mother** is an optional hosting or backup relationship.
Neither relationship by itself grants access to a drawer or publishes a route. A hosting policy can arrange
both where authorized. A **relay** can hold ciphertext at Keyline `Relay` standing. Merely forwarding a
network connection requires no such standing and does not make the forwarder a drawer anchor.

An **anchor** is an eligible replica that volunteers to be reachable for this drawer by a particular audience.
A laptop can volunteer; an always-on server can decline. Never assume that an anchor is always online or that it
holds only ciphertext. Distinguish three facts:

| Question | Who decides? | What it does not imply |
|---|---|---|
| May A serve this drawer? | Current Keyline standing, at least `Relay` | A has the latest data or will retain it. |
| Will A serve it, and where? | A, in its own announcement | A is available, honest or the only source, or that anyone else vouches for it. |
| Should I use A now? | My node, given its obligations and eligible routes | Anyone else must contact A. |

A drawer can have zero, one or several anchors. It is not a replica census: membership alone advertises no route,
and most members should never announce one.

For example, Bob can prefer his mother B if B consents and someone authorized grants B standing. B need
not announce itself as an anchor. The preference is private; the grant need not be invisible in the graph.
A copy at B can protect Bob from device loss without making his edit available to Alice. Do not count it as
publication to Alice unless she has a usable path to that copy.

### 2. The anchor announces itself

Any participant with at least `Relay` standing can announce itself as an anchor of the drawer, without an owner's
approval. It publishes a `drawer.anchor` datum in a document only it can edit. The descriptor lists no anchors.

```json
"org.example.daybook.drawer.anchor/main": {
  "drawer": "<drawer id>",
  "member": "<the anchor's realm proxy>",
  "nodes": ["dtxt:datum:self/org.example.daybook.nodeAddress/server-1"],
  "expiresAt": "2027-01-21T00:00:00Z"
}
```

- **`nodes`** names the [`nodeAddress`](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes)
  datums that serve this drawer, in order of preference. There may be several. Addresses live only in those datums,
  so other services a node offers later can point at the same ones, and an address change is one edit.
- **What the anchor can read is not stated here.** Its role in the
  [member list](2026-12-21-participant-identity-and-drawer-association.md#2-the-member-list-is-a-datum-per-member-keyed-by-realm-proxy)
  already says so: a `relay` carries ciphertext, a member's laptop can read.
- **Who arranged the anchoring is not stated either.** That is private between the two parties
  ([ADR 087](2026-12-21-anchor-enrollment-and-sponsorship.md)). Members see that R serves the drawer, not who asked.
- It does not contain a stream of change notifications. An observation publication would be another datum.

```text
Anchor's realm proxy G ── only Edit root ──► anchor's document ── Read ──► Shared ──► members read it
                                                                                 └──► relays only carry it
```

**This datum is the only source of an anchor's contact address.** Only a node knows its own address, so only it
publishes one. Copies exist solely for someone who cannot read the drawer yet: the invite link and the invite
document ([ADR 077](2026-12-05-keyhive-native-invites.md)).

**Discovery.** A follower enumerates the documents supplied to the drawer's `Shared` node from the graph and reads
the anchor datums in them. It needs neither the curator-attested content listing nor an index of anchors. Before an
announcement produces a dial, check that:

1. `drawer` is this drawer and `expiresAt` has not passed;
2. `member` has current standing of at least `Relay`;
3. that proxy is the document's **only** Edit root, so nobody else could have written the announcement; a
   manager-minted placeholder therefore never qualifies;
4. each node's contact card names a device of that proxy.

An invalid announcement is ignored, not an error. Announcing costs a member nothing, so bound how many anchors and
addresses are considered per drawer, and prefer ones that have worked. A member can still attract dials from others
and learn when they connect; revoking its standing is the remedy.

**Audience.** Members can read announcements; other relays cannot, and neither can an outsider. The earlier
arrangement supplied the document to [`Meta`, which relays read](../../src/big_cabinet/keyline_drawers/found.rs#L393),
and so told every relay about every other. A public mirror can still advertise publicly. Don't put a narrower
secret in a wider announcement. Who can discover a route, who may initiate contact and what an authenticated caller
may fetch are separate checks.

**Every drawer has anchors the same way.** Invite drawers and bid drawers are ordinary drawers here: their anchors
announce themselves with the same datum, and that is where the parties watch for new grants.

### 3. Bootstrap and failure

1. **Introduce.** A new peer needs a usable first contact from an invite, another peer or an existing copy.
   An advertisement inside an inaccessible drawer cannot bootstrap itself. An introduction is not a grant.
   [ADR 077](2026-12-05-keyhive-native-invites.md#4-node-addressing-dnode-and-the-invite-link) carries a copied address
   for this purpose only; once the peer can read the drawer, it uses the anchor's own datum.
2. **Dial.** Ordinary members initiate outbound contact. Use an eligible announcement, check current standing and
   authenticate the serving individual for the expected realm. A route alone cannot substitute a different
   principal. Retain allow-only inbound policy; advertising one drawer does not open the rest of the node.
   Either side can pull over the relationship. The writer can dial so the anchor can pull; opening the
   connection is not evidence that it did.
3. **Change.** An anchor can refresh routes or move services under the same principal. Distribute replacements
   before retiring the old path where possible. Stop relying on an expired or withdrawn announcement; try another
   eligible route. A stale offline copy cannot reveal a withdrawal it has not received.
4. **Remove.** An anchor withdraws by removing its announcement or letting it expire. That revokes no access and
   erases no copy. To stop a member acting as an anchor against its will, revoke its standing;
   an old announcement cannot restore it. There is no separate step for withdrawing a recommendation.
5. **Recover.** If the last known route disappears, two surviving peers may have to exchange fresh contacts
   out of band, authenticate, reconcile and arrange a replacement. A known human identity alone is not a route.
   No automatic rendezvous is promised, nor recovery of bytes held only by a vanished replica.

### 4. Keep transport identity replaceable

Use [one realm proxy per direct drawer grant](../scratch/realm-proxies-design.md#L81), including at a service
provider. Access solely through a parent uses the granting realm. A person may disclose a link between their
principals to particular readers. A common operator, graph edge or destination is not consent to link the
caller's unrelated realms. An anchor can deliberately reuse its own advertised address without imposing that
choice on callers.

**The architecture must not require a common transport identity across unrelated realm contexts.**
The first delivery must demonstrate independently identified outbound sessions to the same anchor. Measure
creation, concurrent and idle cost, reconnects and teardown before choosing the default. Compare temporary
identities lasting through a live relationship with today's shared endpoint, not a permanent endpoint per
known drawer. Preserve [ADR 075's pair and endpoint binding](2026-12-02-one-iroh-endpoint-per-node.md#L22) across
Subduction and part-store XRPC for the life of the session. Other transports need not use Iroh identities.

This is not a claim that the current implementation is unlinkable. [Today's node](../../src/big_node_core/peers.rs#L7)
exposes the same endpoint key even on separate outbound sessions weeks apart. If retained, document that
link explicitly. Independent keys still leave IP, timing, billing, graph relationships and subsequent reads
observable. Neither a hidden return address nor encryption of drawer content solves those problems. Transport
abuse controls and alternatives to Iroh remain separate decisions.

## Alternatives and costs

- **Advertise every replica.** More opportunities to meet without coordination, but discloses devices and
  relationships, and turns membership churn into dialing work. Accept explicit introductions and the
  last-anchor failure instead.
- **Make the mother the universal rendezvous point.** Cheap reuse of a few connections and straightforward
  offline delivery, but one provider can learn unrelated interests and becomes a dependency. Keep the
  convenience where chosen, not a protocol requirement.
- **Have administrators maintain every address, or let relays edit shared metadata.** The former makes an
  operator's address change wait for a drawer editor; the latter gives the operator power over other announcements.
  Independent documents cost replication and stale-state handling. Unlike a lookup only
  at the serving anchor, another replica can supply a previously published announcement while its author is offline.
- **Have the descriptor endorse each anchor** (this ADR's first version, and ADR 056's list). The descriptor is
  owner-written, so a member's laptop could not volunteer without an owner online, and replacing an anchor needed
  an owner twice: once to grant standing, once to endorse. Standing already gates who may announce. The cost of
  dropping it is that any member can attract dials; §2 bounds that.
- **One authenticated subscription for everything at a provider.** Saves handshakes and state but hands the
  provider the association. Prefer separate live contexts for unrelated work. Measure the cost; do not
  silently combine them when under pressure.

## Consequences and evidence required

Keep [K1–K6](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md#L36). Compare direct peers on
overlap, two people with disjoint schedules and a shared anchor, and independent anchors with one unavailable.
Measure freshness and write-to-safe separately, availability with writers asleep, cold-open and connection
cost, disclosures to each observer, storage, bandwidth and battery. Include an offline edit across restart and
two unrelated drawers at the same provider. Verify that replacing a route needs no new drawer grant, that a
member can volunteer with no owner online, and that an announcement that has expired, belongs to a member without
standing or sits in a document someone else can edit never produces a dial.

**Privacy can cost bandwidth while the user does nothing.** A common summary lets readers test watches
locally instead of giving the publisher a list. A reader with no relevant changes still downloads opaque
summaries covering other drawers in the selected feeds. For scale, ten Bloom filters each covering 10,000
changed drawers every five minutes at about three bytes per distinct drawer (false-positive rate 10⁻⁵)
cost **3.6 MB/hour or 86.4 MB/day** before envelopes, reads and repair.
This is [an estimate, not a measured budget](../scratch/private-observation-ledger.md#incremental-notifications-and-ten-anchor-client-budget).
Measure bytes per hour and day and wakeups with no watches, empty feeds, busy feeds with no hits, and actual
hits. Smaller channels save bytes only if clients fetch less total activity, and their selection can identify
interests. Longer intervals can save wakeups but delay discovery. Separate publishers and caches can help
with distribution; they need not become anchors or learn the drawer mapping.

The initial five-minute target is for online discovery of watched inactive drawers from a cooperating source,
not delivery from an offline writer. Active work uses live sync. Hints do not authorize access or replace
reconciliation. The dialer's scheduling and progress rules, observation labels and rotation, publication
formats, implementation order and MVP boundaries belong in later decisions.
