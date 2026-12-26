---
status: accepted
date: 2026-12-21
alias: ADR 085
amends: [keyhive-native-invites]
related: [dialer-demand-contacts-and-scheduling-policy, participant-identity-and-drawer-association, anchor-enrollment-and-sponsorship]
---

# Invitations across disconnected lifetimes

**Status:** Accepted direction (operator review, 2026-12-22; drafted 2026-12-21). A delivery contract and its first
application of [ADR 083](2026-12-20-dialer-demand-contacts-and-scheduling-policy.md); not an
implementation report. The native [disconnected tests](../../src/big_node/e2e/invites/anchored.rs)
exercise delivery through anchors (§4) separately from the direct issuer path.

**Builds on:** [ADR 077: Keyhive-native invites](2026-12-05-keyhive-native-invites.md),
[ADR 083: the Dialer](2026-12-20-dialer-demand-contacts-and-scheduling-policy.md),
[ADR 086: participant identity](2026-12-21-participant-identity-and-drawer-association.md) and
[ADR 087: anchorships](2026-12-21-anchor-enrollment-and-sponsorship.md).

**Refines:** ADR 077 §7.4 (admission discovery) and its Deferred items on admission signaling and
several managers watching one host. It keeps 077's graph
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
| Bidder | **Pending attempt**: invite document, bid realm, bid document, unbound `G''/S''/D''`, nonce, target commitment and expiry | Before the first dial to submit the bid | Resubmitting the same bid until receipt is confirmed; later, collecting the admission |
| Manager | **Owed admission**: the committed grant and decision, offered `G''`, its device card, the bid document, and the [member entry and placeholder](2026-12-21-participant-identity-and-drawer-association.md) written with it | In the same plan as the grant | Delivering until receipt is observed, the grant is revoked or the attempt expires |

The pending attempt is what [`unbound_realms`](../../src/big_cabinet/keyline_drawers/realm/invites.rs)
stores without any destination addresses: where to submit and collect is read from the
bidder's own replica of the invite document, which it keeps while the attempt is pending even after the
invite's host has dropped it. The owed admission
is derived from the `InviteAdmission` record plus the grant; it needs no separate queue that could
diverge from the decision. Both are restored on restart before any connection is attempted.

A committed grant is not a delivered grant. `manageInvite` continues to report **committed**, and
the UI must not say Bob was admitted until receipt is observed (§6).

### 2. The Dialer owns retries; the invite layer owns meaning

Submit, deliver and collect are demands in the sense of [ADR 083 §1](2026-12-20-dialer-demand-contacts-and-scheduling-policy.md),
each with a stable reason ID, acting individual, contacts and a completion condition. The invite
layer adds and withdraws them and decides when evidence satisfies one. It does not open sockets,
loop on failures or keep timers. Peers applies backoff; the Dialer replans on contact, standing or
deadline changes.

Withdrawing a demand never cancels the underlying fact. Discarding an attempt removes its demand
and its unbound keys; a committed grant stays live until someone with authority revokes it.

### 3. Submission is idempotent and stops on receipt

The bidder resubmits the **same** bid realm and document; a reconnect never mints another `G''`.
Receipt of the bid is positive evidence: the host or the issuer's node has ingested the bid document and the
bidder has observed that, through ordinary sync confirmation. Stop submitting on receipt, on
expiry, or when the bidder discards the attempt.

Where a bid goes depends on the invite. If it names a host in `bidAt`, the bidder asks that host to
**anchor the bid realm** with the ordinary enrollment calls, and submission is then ordinary sync to
an anchor. No manager has to be online. The host sees an anchorship request like any other, from
someone it doesn't know, for a small drawer that expires with the bid. If the invite names no host, the
bidder syncs to the issuer's node, which has to be reachable.

A bid held by a host is also reachable by managers other than the issuer, who watch the same host as
the usher (§4).

### 4. Collection first, direct delivery where possible

The grant is one set of certificates. Either path may carry it; neither creates a second grant, a
reply document or a message type.

```text
              (a) direct                             (b) collection, the normal path
 Manager target device ──dial──► offered D''   Bidder D'' ──dial──► node in collectAt
        serves G'' closure over ordinary sync        serves G'' closure over ordinary sync
                         └──────────────┬──────────────────────┘
                             bidder verifies commitment, binds once
```

**(a) Direct delivery — the manager initiates.** Only for a bid whose `nodeAddress` lists an address.
The manager's target device connects to the offered `D''` and serves the grant. It is an owed
admission demand, retried under the Dialer while the offered contact is valid and the grant is
live, instead of one attempt. The offered addresses are contact evidence, not proof of reachability.
If `D''` happens to be connected already, ordinary sync delivers the grant with no dial at all.

**(b) Collection — the bidder initiates.** This is the path that always applies, because a bidder
normally publishes no address and nothing here calls a member back. The invite's `collectAt`
([ADR 077 §5](2026-12-05-keyhive-native-invites.md#5-invite-document-and-drawer-verification-targetcommitment))
names nodes that hold the target drawer: its anchors, or the issuer's own node when it has none.
Once the manager's grant has replicated to such a node (for the issuer, at
commit; for another manager, by ordinary sync of the target drawer), the
bidder's `D''` can sync `G''`'s closure from it under ordinary standing: `G''` now stands over the
role it was granted, so the grant is in that role's closure, and the serving node selects it for
`D''` as it would for any member device.

**What this costs: two bounded closure watches.** Without a push channel, both sides have to watch
a reachable anchor for newly grounded grants. Closure watching is the accepted approach for now.
Keeping the usher read-only keeps both paths on
ordinary closure discovery rather than introducing a second shared-writer reply protocol (which
would still leave the manager-side watch in place and add Hub law 12 duplicate-sequence risk for a
shared usher writer):

- **Manager-side usher watch (Review).** A manager node watches as the isolated usher to discover new
  bid-realm grants while an invite is active. It watches at the hosts in the invite's `bidAt`, or on
  the issuer's own node when bids go there directly. It ends on close
  or expiry. (Hardening multiple manager nodes connecting concurrently under the same usher
  identity is deferred; see Deferred.)
- **Bidder-side collection watch (Discover).** One demand per **pending attempt**, for the nodes in
  `collectAt` and one purpose. It is not a subscription over drawers or
  peers, and it never grows with the number of invites or other bidders. It runs on eligible
  connections: when the app opens, when the bidder syncs the invite drawer, on an explicit *check
  for admission*, and otherwise under the Dialer's ordinary backoff for that contact. No busy
  tick, and no redial loop outside the Dialer. A grant and a descriptor ID alone cannot retire it:
  the descriptor contents can arrive in a later sync. It ends on binding, expiry or discard, and losing
  the device ends it with the attempt.

**Where to watch is always read from datums.** Invite and bid drawers have anchors that announce
themselves like any other drawer's ([ADR 080 §2](2026-12-15-voluntary-anchors-and-drawer-reachability.md#2-the-anchor-announces-itself)),
and `bidAt` and `collectAt` refer to [node addresses](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes) and anchor offers. Neither side
keeps a separate copy of an address in its own state.

A node that has nothing for the bidder answers as it would to any stranger; a link holder without
a submitted bid learns nothing from asking. No owed-admission lookup is exposed on the wire, and
the usher stays read-only: nothing is written into the bid document or the bid realm.

**A collection node must hold the target drawer.** The grant lives in the target drawer's
graph, so an anchor of only the invite drawer cannot serve it. That is why `collectAt` is separate from the
invite drawer's own anchors. One host may anchor the invite, the bids and the target, and can
then correlate them (a residual 077 already accepts). Using different hosts avoids that. Do not give
an invite-only host target standing per invitee: that grows the
target graph with every invitation and is deferred (see Deferred).

**Proof obligations for (b)**, each with the manager's node stopped after commit. A dial, active agreement
or readable invite is not a receipt. The [native cases](../../src/big_node/e2e/invites/anchored.rs)
check placement separately from activation and follow the bid all the way to a pre-admission note:

- A host that anchors the target holds its certificates, serves them to `D''`, and the
  bidder's ingress filter accepts the grant for an unbound proxy with no prior target standing. A
  ciphertext-only host must serve certificates to a member it has never met.
- A bidder with no address anchors its bid realm at the host in `bidAt`, and a manager watching there
  as the usher finds it, with the bidder stopped.
- A manager other than the issuer (sequentially; concurrent multi-node usher connections are
  deferred): the grant reaches the collection node by ordinary sync, and collection works
  without that manager's node ever dialing the bidder.
- A bidder that only ever collects, never answers a dial, ends admitted; a link holder that
  connects without a bid observes nothing about attempts, the target or other bidders.
- Loss of the final sync before binding, restart of the bidder mid-collection, and a grant revoked
  between commit and collection: the bidder does not bind, or binds and then loses access, with no
  stale success shown.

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

The bidder's receipt is binding after commitment verification ([077 §7.4](2026-12-05-keyhive-native-invites.md#7-usher-watch-admission-and-verification)).
The manager's evidence of receipt is any of: the bidder's `D''` synced the grant from this node;
the bound `G''` or its device appears as an authenticated peer of the target drawer; or a
[status read](2026-12-21-replication-progress-and-remote-holdings.md) reports the grant held. A
successful dial, an open connection or the passage of time is not receipt.

The owed admission retires on observed receipt, on revocation of `G''`, or on the attempt's expiry.
Until then it stays **pending**, and an admitted bid shows *committed, not yet received* rather
than *admitted*. Collection after the manager has retired the record still works: the grant, not
the record, is what the bidder verifies.

### 7. Carry the placeholder profile with the admission

Under [ADR 086 §4](2026-12-21-participant-identity-and-drawer-association.md#4-provisional-placeholder-for-the-demonstration), the admitting manager mints
the provisional document in the admission plan: the drawer-rooted document holding copies of the bid's
profile and identity, the grant of `Edit` to `G''`, the curator attestation and the new member's
`drawer.member` entry are part of the same plan as the role grant and the
`InviteAdmission` record. The admission record stores the document's ID so that removal can find it. Because the profile is rooted in
the Drawer, both delivery paths carry it with the grant, and the bidder can edit it as soon as it
binds, with the manager offline. Removing the participant must retire the profile grant with the
role grant (086 §3).

This does not change what the bidder must verify: the commitment check binds `G''` to the target
drawer, and the profile is accepted only as a document the drawer associates with that binding.

### 8. First admission without any overlap

With the invite, the bid and the target each anchored at a host, the bidder and a manager never need to
be online together: the bid waits at one anchor and the grant at another. A manager still has to
review, and nobody is admitted until one does. Without hosts, each side needs to overlap the issuer's
node. Never simulate review by letting a host decide admission or hold usher keys.

Everything stored for an invitation expires. The invite drawer's anchorship ends with the invite and the
bid drawer's with the bid, which is how a host cleans up without understanding either. Expiry revokes
nothing. The bidder also stops collecting at expiry (§4), so someone admitted just before it may never
arrive: the grant stays live, the member list shows them, and they need a new invite. Managers should
review with time to spare, and the product should show such a member as not yet received (§6).

## Consequences

- A grant that committed is delivered when either party next reaches a node holding it, without a
  second approval, a new message type, a store-and-forward service or a private intake drawer.
- `manageInvite`'s result stays honest about what it means; the product can show pending delivery
  and later confirm receipt from evidence.
- The bidder does more work: it arranges an anchorship for its bid, keeps a collect demand and syncs on
  each eligible contact. The hosts learn when a bidder submits and collects.
  Eligible manager nodes likewise keep a bounded usher watch per active invite.
- The bidder's address is not needed, so it stays private unless the bidder publishes it.
- The invite graph and the target's stay disconnected; the usher remains read-only and is never
  promoted to deliver admissions.

## Deferred

- A grace period for collecting an admission committed shortly before the invite expired.
- N-node dissemination of invites, relay sponsored inboxes and admission caps, as in 077. Bearer
  tokens that let bidders anchor once hosts stop accepting anybody, as in
  [087 §7](2026-12-21-anchor-enrollment-and-sponsorship.md#7-hosts-accept-anybody-for-now).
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
- **Push instead of watch.** The manager could deliver the grant to the bid drawer's anchor rather
  than have the bidder collect from a target anchor. That host would
  then need Relay standing on the target drawer for each invitee, which only an owner can grant
  today, grows the target graph with every invitation and lets that host correlate bid and target.
  Revisit only with the messaging signal in §5, which needs none of that.
