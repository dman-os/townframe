# ADR 080: Voluntary anchors and drawer reachability

**Status:** Proposed for review (direction agreed with the operator, 2026-12-15). Not an implementation report.

**Amends:** [ADR 056](056-node-relationships-drawer-roles-and-the-default-topology.md) §§3–5 and their consequences.
Keep the relationship vocabulary, the distinction between relationship and machine profile, and K1–K6.
Replace automatic mother grants and publication, mother-only dialing, the inline node/address list and the
assumption that all drawers at one anchor share one connection.

**Related:** [ADR 067: privacy per drawer](067-default-privacy-identity-per-drawer.md),
[ADR 075: shared Iroh endpoint](075-one-iroh-endpoint-per-node.md),
[ADR 077: introductions](077-keyhive-native-invites.md),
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
A laptop can volunteer; an always-on server can decline. Distinguish four facts:

| Question | Who decides? | What it does not imply |
|---|---|---|
| May A serve this drawer? | Current Keyline standing, at least `Relay` | A has the latest data or will retain it. |
| Will A serve it, and where? | A, in a scoped offer | The drawer recommends A. |
| Is A a recommended anchor? | An authorized drawer metadata editor | A is available, honest or the only source. |
| Should I use A now? | My node, given its obligations and eligible routes | Anyone else must contact A. |

The drawer can recommend zero, one or several anchors. Keep the list small; it is not a replica census.
Membership alone neither advertises a route nor authorizes a member to direct everyone else's traffic.

For example, Bob can prefer his mother B if B consents and someone authorized grants B standing. Bob need
not publish B as a shared anchor. The preference is private; the grant need not be invisible in the graph.
A copy at B can protect Bob from device loss without making his edit available to Alice. Do not count it as
publication to Alice unless she has a usable path to that copy.

### 2. The drawer controls inclusion; the anchor controls its offer

The drawer endorses a binding between an expected drawer-scoped principal and a service document. The anchor
can update that document without being able to edit the drawer descriptor or any other anchor's offer.
The offer describes how to contact the serving identity, the services offered and their validity. It can name
an observation publication and cadence. It does not contain a stream of change notifications.

```text
Drawer descriptor  ── endorses (anchor principal, service document) ──┐
Anchor realm G     ── Edit ──────────────────────────────────────────┤ service document
Drawer Meta        ── Read ──────────────────────────────────────────┘
```

This is the first Keyline arrangement to validate, not a new role or a wire schema. The anchor founds a
separate document for this drawer. Its editing power comes from its own realm, not from `Relay` standing.
The descriptor reference supplies discovery, not access. Check both the author and the audience: an arbitrary
document readable through `Meta` is not an endorsement. There are precedents for
[descriptor-named documents](../../src/big_cabinet/keyline_drawers/found.rs#L291) and
[founding through an Edit role](../../src/big_hive/e2e/test2/plan_memberships.rs#L460); the combined graph,
including what happens when either party leaves, still needs testing.

Choose the audience deliberately. [Today `Meta` is readable by Relays](../../src/big_cabinet/keyline_drawers/found.rs#L393)
as well as members and curators. That suits cooperating replicas. It is neither public nor a way to hide a
family server from a ciphertext-only relay. Use separately protected data or a bilateral introduction for a
narrower audience. A public mirror can advertise publicly. Don't put a narrower secret in a wider offer.
Who can discover a route, who may initiate contact and what an authenticated caller may fetch are separate checks.

### 3. Bootstrap and failure

1. **Introduce.** A new peer needs a usable first contact from an invite, another peer or an existing copy.
   An advertisement inside an inaccessible drawer cannot bootstrap itself. An introduction is not a grant.
   [ADR 077](077-keyhive-native-invites.md#L78) already separates contact cards from transport addresses.
2. **Dial.** Ordinary members initiate outbound contact. Use an eligible offer, check current standing and
   authenticate the serving individual for the expected realm. A route alone cannot substitute a different
   principal. Retain allow-only inbound policy; advertising one drawer does not open the rest of the node.
   Either side can pull over the relationship. The writer can dial so the anchor can pull; opening the
   connection is not evidence that it did.
3. **Change.** An anchor can refresh routes or move services under the same principal. Distribute replacements
   before retiring the old path where possible. Stop relying on an expired or withdrawn offer; try another
   eligible route. A stale offline copy cannot reveal a withdrawal it has not received.
4. **Remove.** The drawer can withdraw its endorsement without taking control of the document. Stop treating
   that reference as a recommendation. This does not revoke access, erase retained copies or cancel a separate
   private introduction. Revocation changes Keyline standing; an old recommendation cannot restore it.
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
known drawer. Preserve [ADR 075's pair and endpoint binding](075-one-iroh-endpoint-per-node.md#L22) across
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
  operator's address change wait for a drawer editor; the latter gives the operator power over other offers.
  Independent documents cost an extra reference, replication and stale-state handling. Unlike a lookup only
  at the serving anchor, another replica can supply a previously published offer while its author is offline.
- **One authenticated subscription for everything at a provider.** Saves handshakes and state but hands the
  provider the association. Prefer separate live contexts for unrelated work. Measure the cost; do not
  silently combine them when under pressure.

## Consequences and evidence required

Keep [K1–K6](056-node-relationships-drawer-roles-and-the-default-topology.md#L36). Compare direct peers on
overlap, two people with disjoint schedules and a shared anchor, and independent anchors with one unavailable.
Measure freshness and write-to-safe separately, availability with writers asleep, cold-open and connection
cost, disclosures to each observer, storage, bandwidth and battery. Include an offline edit across restart and
two unrelated drawers at the same provider. Verify that replacing a route needs no new drawer grant and that
an unendorsed, expired or revoked offer cannot act as a current recommendation.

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
