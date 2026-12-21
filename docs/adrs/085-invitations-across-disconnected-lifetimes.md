# ADR 085: Invitations across disconnected lifetimes

**Status:** Proposed (draft for operator review, 2026-12-21). A delivery contract and its first
application of [ADR 083](083-dialer-demand-contacts-and-scheduling-policy.md); not an
implementation report. The bid-destination path in §4 is the part still to prove.

**Builds on:** [ADR 077: Keyhive-native invites](077-keyhive-native-invites.md),
[ADR 083: the Dialer](083-dialer-demand-contacts-and-scheduling-policy.md) and
[ADR 086: participant identity](086-participant-identity-and-drawer-association.md).

**Amends:** ADR 077 §7.4 (admission discovery's known weakness) and its Deferred items
*Pending-bid redial*, *Admission signaling* and *Manager bid-fetch route*. It keeps 077's graph
isolation invariant, read-only usher, one bid document per bid realm and bulletin-board rule.

## Context

Bob opens an invite link on his phone, submits a bid and locks the screen. Alice reviews the bid
an hour later and admits him. At [`manage.rs`](../../src/big_cabinet/keyline_drawers/invites/manage.rs)
the grant to `G''` and the admission record commit in one plan, and then the manager dials Bob's
offered device `D''` **once**, best effort. Bob's phone is offline: the dial fails, the warning is
logged, and nothing tries again. Bob reopens the app and waits for a grant to appear in `G''`'s
closure. It never does, because the only node that would serve it just gave up.

Two different interruptions are being conflated:

- **Interrupted direct admission.** The manager committed the grant and tried to deliver it. The
  bidder was unreachable, or the connection opened but the grant was not ingested before it closed.
  The work exists and is owed; only the path was missing.
- **Asynchronous delivery.** The bidder was never reachable while the manager acted. The bidder
  returns later and must be able to *collect* an admission using only what it already knows, without
  the manager waking again.

Neither node may assume the other advertises an endpoint or accepts incoming calls. The invite
link is public to whoever holds it, so a collection mechanism must not let link holders enumerate
attempts or learn the target drawer, and must not connect the invite graph to the target's.

## Decision

### 1. Commit the owed work with the decision, derive the pending attempt from the bid

Delivery is a consequence of durable facts, never of a later enqueue.

| Side | Durable fact | Committed when | Drives |
|---|---|---|---|
| Bidder | **Pending attempt**: bid realm, bid document, unbound `G''/S''/D''`, bid destination addresses and node card, invite commitment and expiry | Before the first dial to submit the bid | Resubmitting the same bid until receipt is confirmed; later, collecting the admission |
| Manager | **Owed admission**: the committed grant and decision, offered `G''`, device card and addresses, the [profile](086-participant-identity-and-drawer-association.md) minted with it | In the same plan as the grant | Delivering until receipt is observed, the grant is revoked or the attempt expires |

The pending attempt is what [`unbound_realms`](../../src/big_cabinet/keyline_drawers/realm/invites.rs)
already stores, extended with the bid destination and its own contact evidence. The owed admission
is derived from the `InviteAdmission` record plus the grant; it needs no separate queue that could
diverge from the decision. Both are restored on restart before any connection is attempted.

A committed grant is not a delivered grant. `manageInvite` continues to report **committed**, and
the UI must not say Bob was admitted until receipt is observed (§6).

### 2. The Dialer owns retries; the invite layer owns meaning

Submit, deliver and collect are demands in the sense of [ADR 083 §1](083-dialer-demand-contacts-and-scheduling-policy.md),
each with a stable reason ID, acting individual, contacts and a completion condition. The invite
layer adds and withdraws them and decides when evidence satisfies one. It does not open sockets,
loop on failures or keep timers. Peers applies backoff; the Dialer replans on contact, standing or
deadline changes.

Withdrawing a demand never cancels the underlying fact. Discarding an attempt removes its demand
and its unbound keys; a committed grant stays live until someone with authority revokes it.

### 3. Submission is idempotent and stops on receipt

The bidder resubmits the **same** bid realm and document; a reconnect never mints another `G''`.
Receipt of the bid is positive evidence: the bid destination has ingested the bid document and the
bidder has observed that, through ordinary sync confirmation. Stop submitting on receipt, on
expiry, or when the bidder discards the attempt. Submission does not require the manager to be
online; it requires a reachable copy of the bid destination, which may be the issuer's node or a
host serving the invite drawer.

Review while the issuer is offline additionally needs a route for other managers to the bid
documents. That is 077's deferred manager bid-fetch route; it uses the same demands and is not
solved here.

### 4. Two delivery paths, one grant

The grant is one set of certificates. Either path may carry it; neither creates a second grant, a
reply document or a message type.

```text
                 (a) direct                                   (b) collection
 Manager target device ──dial──► offered D''      Bidder D'' ──dial──► bid destination
        serves G'' closure over ordinary sync           serves G'' closure over ordinary sync
                         └──────────────┬──────────────────────┘
                             bidder verifies commitment, binds once
```

**(a) Direct delivery — the manager initiates.** Keep 077 §7.4's path: the manager's target
device connects to the offered `D''` and serves the grant. Change only its lifetime: it is an owed
admission demand, retried under the Dialer while the offered contacts are valid and the grant is
live, instead of one attempt. The offered addresses are contact evidence, not proof of reachability.

**(b) Collection — the bidder initiates.** The bidder already knows a node that holds the target
drawer's certificates: the bid destination it submitted to, whose addresses and node card are in
the invite document. Once the manager's grant has replicated to that node (for the issuer, at
commit; for another manager, by ordinary sync of the target drawer between their nodes), the
bidder's `D''` can sync `G''`'s closure from it under ordinary standing: `G''` now stands over the
role it was granted, so the grant is in that role's closure, and the serving node selects it for
`D''` as it would for any member device.

**What this costs: two bounded closure watches.** Without a push channel, both sides have to watch
a reachable anchor for newly grounded grants. Keeping the usher read-only keeps both paths on
ordinary closure discovery rather than introducing a second shared-writer reply protocol (which
would still leave the manager-side watch in place and add Hub law 12 duplicate-sequence risk for a
shared usher writer):

- **Manager-side usher watch (Review).** Every eligible manager node watches the bid destination as
  the isolated usher to discover new bid-realm grants while an invite is active. It ends on close
  or expiry. (Hardening multiple manager nodes connecting concurrently under the same usher
  identity is deferred; see Deferred.)
- **Bidder-side collection watch (Discover).** One demand per **pending attempt**, for one
  destination (the bid destination) and one purpose. It is not a subscription over drawers or
  peers, and it never grows with the number of invites or other bidders. It runs on eligible
  connections: when the app opens, when the bidder syncs the invite drawer, on an explicit *check
  for admission*, and otherwise under the Dialer's ordinary backoff for that one contact. No busy
  tick, and no redial loop outside the Dialer. It ends on binding, expiry or discard, and losing
  the device ends it with the attempt.

A node that has nothing for the bidder answers as it would to any stranger; a link holder without
a submitted bid learns nothing from asking. No owed-admission lookup is exposed on the wire, and
the usher stays read-only: nothing is written into the bid document or the bid realm.

**The collection anchor must hold the target drawer.** The grant lives in the target drawer's
graph, so only a node that holds both the invite and the target can serve it: the issuer's node by
construction, or a host that anchors both and can therefore correlate them (a residual 077
already accepts for a relay that carries both). A host serving only the invite drawer cannot serve
collection. Do not give such a host target standing per invitee to make it work: that grows the
target graph with every invitation and is deferred (see Deferred).

**What (b) still has to show before it is relied on**, each as a test with the manager's node
stopped after commit:

- The bid destination's serving principal holds the target drawer's certificates for `D''` and the
  ingress filter accepts the grant for an unbound proxy with no prior target standing.
- A manager other than the issuer (sequentially; concurrent multi-node usher connections are
  deferred): the grant reaches the bid destination by ordinary sync, and collection works from a
  second manager's node that never dialed the bidder.
- A bidder that only ever collects, never answers a dial, ends admitted; a link holder that
  connects without a bid observes nothing about attempts, the target or other bidders.
- Loss of the final sync before binding, restart of the bidder mid-collection, and a grant revoked
  between commit and collection: the bidder does not bind, or binds and then loses access, with no
  stale success shown.

If the serving-principal or ingress check fails, the fallback is not a new RPC: it is naming, in
the invite document, the principal at the bid destination that serves admissions, so the bidder
can address it. That remains ordinary sync at an already-advertised address.

### 5. Preferred: replace both watches with wake-up signals

The two closure watches in §4 are the cost of having no push channel, not the desired design.
**Future messaging infrastructure is the preferred solution**, and it needs to carry very little:

- An untrusted signal per active scope: *something may be waiting at your invite anchor* (for a
  bidder's pending attempt, or for a manager's active invite). It carries no grant, no target
  drawer ID and no authority, and it is addressed so that other bidders and link holders cannot
  read it or count attempts.
- On receipt the peer connects and collects by ordinary sync exactly as in §4, and verifies the
  commitment as before. A lost, delayed or forged signal costs a wasted check or a later
  arrival; it can never admit anyone.

With those signals, both demands become reactive (connect when signalled) and the interim
closure watches are removed from the Dialer. Until messaging exists, both scoped watches are
accepted as interim and should not be extended to other protocol steps.

### 6. Receipt is observed, not inferred

The bidder's receipt is binding after commitment verification ([077 §7.4](077-keyhive-native-invites.md#7-usher-watch-admission-and-verification)).
The manager's evidence of receipt is any of: the bidder's `D''` synced the grant from this node;
the bound `G''` or its device appears as an authenticated peer of the target drawer; or a
[status read](084-replication-progress-and-remote-holdings.md) reports the grant held. A
successful dial, an open connection or the passage of time is not receipt.

The owed admission retires on observed receipt, on revocation of `G''`, or on the attempt's expiry.
Until then it stays **pending**, and an admitted bid shows *committed, not yet received* rather
than *admitted*. Collection after the manager has retired the record still works: the grant, not
the record, is what the bidder verifies.

### 7. Carry the placeholder profile with the admission

Under [ADR 086 §4](086-participant-identity-and-drawer-association.md), the admitting manager mints
the provisional profile in the admission plan: the drawer-rooted document, the grant of `Edit` to
`G''` and the curator attestation are entries of the same batch as the role grant and the
`InviteAdmission` record, which stores the profile's document ID. Because the profile is rooted in
the Drawer, both delivery paths carry it with the grant, and the bidder can edit it as soon as it
binds, with the manager offline. Removing the participant must retire the profile grant with the
role grant (086 §3).

This does not change what the bidder must verify: the commitment check binds `G''` to the target
drawer, and the profile is accepted only as a document the drawer associates with that binding.

### 8. First admission without any overlap

Paths (a) and (b) need the bidder and a manager each to overlap a serving copy, not each other and
not the same copy. They do not provide first admission when no manager ever reviews while a copy
of the bid is reachable. That needs hosted bid serving for managers and stays deferred; it must not
be simulated by letting a ciphertext host decide admission or hold usher keys.

## Consequences

- A grant that committed is delivered when either party next reaches a node holding it, without a
  second approval, a new message type, a store-and-forward service or a private intake drawer.
- `manageInvite`'s result stays honest about what it means; the product can show pending delivery
  and later confirm receipt from evidence.
- The bidder does more work: it keeps a collect demand and syncs on each eligible contact. The
  bid destination learns when a bidder collects, as it already learns when a bidder submits.
  Eligible manager nodes likewise keep a bounded usher watch per active invite.
- The invite graph and the target's stay disconnected; the usher remains read-only and is never
  promoted to deliver admissions.

## Deferred

- Review and close of an invite while the issuer is offline (manager bid-fetch route), N-node
  dissemination of invites, relay sponsored inboxes and admission caps, as in 077.
- **Duplicate/multi-connection support under the same usher identity.** Transport sessions key by
  `(local, peer)`, so read-only connections from multiple manager nodes using one usher identity
  are distinct in principle, but concurrent multi-node usher use has not been tested or hardened
  and is deferred. Do not rely on it for Thursday.
- **Writable bid-realm reply.** Writing a reply carrying the real drawer ID into the bid realm
  would remove the bidder's closure watch (at the cost of a document sync and a manager-side
  single-writer rule to avoid Hub law 12 conflicts under the shared usher identity), while leaving
  the manager-side usher watch in place. Keeping the usher read-only uses closure watching in both
  places until messaging (§5) replaces both.
- Twin takeover of a pending attempt: a twin needs its own authorized bid and target standing, not
  a copy of `D''` or the dial plan.
- A negative reply. A rejected bid stays rejected in `ManagerMeta`; telling the bidder is a
  separate decision, since it must not become an oracle for who has bid.
- Sealed-sender or traffic-analysis resistance for bids and collections.
- **Push instead of watch.** A bidder could name an anchor of its own in the bid (a host with a
  per-drawer proxy), and the manager could deliver to it rather than dial `D''`. The host would
  then need Relay standing on the target drawer for each invitee, which only an owner can grant
  today, grows the target graph with every invitation and lets that host correlate bid and target.
  Revisit only with the messaging signal in §5, which needs none of that.
