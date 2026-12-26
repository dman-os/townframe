---
status: accepted
date: 2026-12-20
alias: ADR 083
related: [voluntary-anchors-and-drawer-reachability, realm-scoped-dialing-and-delivery-progress, private-change-observation-and-independent-distribution, keyhive-native-invites]
---

# The Dialer — demand, contacts and scheduling policy

**Status:** Accepted direction (operator review, 2026-12-20). A local coordination contract, not an implementation report or a wire protocol.

**Builds on:** [ADR 080: voluntary anchors](2026-12-15-voluntary-anchors-and-drawer-reachability.md),
[ADR 081: realm-scoped dialing and delivery progress](2026-12-15-realm-scoped-dialing-and-delivery-progress.md) and
[ADR 082: private change observation](2026-12-15-private-change-observation-and-independent-distribution.md).
The first application is [ADR 077: invitations](2026-12-05-keyhive-native-invites.md). This takes up its deferred
dialing work without changing its authority graph.

## Context

Bob submits a bid and closes his browser before the first connection succeeds. Alice later admits him
and goes offline before her callback reaches him. On reopening, **which node should call whom, as which
individual, for what work, and until when?** Neither node can answer from a list of successful connections.

On the Forge MVP baseline (`5a30c5f06`), `big_node_core::invite_net` remembers a realm dial **after**
`connect_realm` succeeds. `realm_dials.rs` restores those pairs across restarts. The [manager](../../src/big_cabinet/keyline_drawers/invites/manage.rs)
commits the grant and decision before trying the offered device. Remembering the first successful dial
misses both interruptions. Keeping every successful pair connected forever would also keep obsolete
invitation identities alive and turn a history of contacts into policy.

The same question arises when a writer closes a drawer before an anchor has pulled an edit. We want one
place to spend the node's connection budget, without teaching it what constitutes admission, a stored
blob or a completed backup.

## Decision

**One Dialer per node reconciles demand with eligible contacts and observed coverage.** Its output is a
dial plan: which relationships and which work on them should be active now. The plan is disposable.
The facts that justify it are not. A demand may be pending with no open connection, and a connection
may be useful to more than one demand.

### 1. Program the Dialer with facts, not calls to connect

| Fact | Supplied by | Meaning |
|---|---|---|
| Demand | Owner of the work | Stable reason ID, acting context, scope, direction, service, urgency or due time, and the goal to satisfy. Distinguish a new version of a goal from a second independent reason. |
| Contact | An introduction, current offer or configured relationship | Expected serving identity, allowed context and services, candidate addresses, validity and provenance. An address is not an identity; an introduction is not a grant. |
| Eligibility | Authority and placement owners | Which contacts may be used for this demand and which destinations count. A request to enroll with a mother does not authorize drawer transfer. |
| Coverage | Connection and service drivers | What is actually open, which work is active in each direction, and what results have been observed, with their scope and freshness. |
| Constraints | Local runtime | Connectivity, time, capacity, unavailable paths and changes to them. |

The owner can add, replace or withdraw its own demand. It decides when evidence satisfies a particular
version and durably records or derives that fact. The Dialer can share work, not erase the underlying
reasons. A private backup and publication to other readers can require the same transfer but have
different completion conditions. Losing the last eligible contact makes an unsatisfied goal **blocked**,
not complete. Revocation stops unauthorized work immediately; it does not authorize a substitute.

Resolve the local principal from the actual grant or protocol phase. A link reader, a bid device, an
usher and an unbound target device are not interchangeable. Bootstrap uses the permission for that
phase; it must not require membership in a drawer whose identity has not yet been disclosed. Validate
eligibility again when acting and enforce authority at the serving boundary, not just in the planner.

### 2. Separate planning, connecting and doing the work

```text
owners of commitments and live requests      contacts, standing, placement
                   \                                    /
                    +----------- Dialer ----------------+
                                 | plan changes
                         +-------+--------+
                         v                v
                  connection needs    service interests
                         |                |
                       Peers         Hive, blobs, other services
                         +-------+--------+
                                 | actual paths, work and evidence
                                 v
                      Dialer and demand owners
```

- **Dialer:** a sans-IO machine with injected time and a replaceable local policy. Choose among eligible
  paths, admit work within budgets, and release needs. The node driver applies the plan and feeds back
  observations. No dependency on an Iroh ticket, a BigSync cursor, or a particular notification format in
  the decision logic. Start with typed inputs and a simple policy, not a policy language.
- **[Peers](../../src/big_node_core/peers.rs):** execute physical dials, authenticate the expected pair,
  deduplicate attempts, and own connection failure backoff. Report changes in availability. A failed
  attempt frees a dial slot; another eligible contact can be tried. Retain backoff through replanning so
  removing and re-adding a need cannot defeat it. Stop automatic redial when the need ends. Remembered
  addresses are contact evidence, not independent permanent redial orders. Explicit keep-connected
  configuration, if wanted, is a demand too.
- **[Hive Hub](../../src/big_hive/hub.rs), [Interest](../../src/big_automata/sessions/interest.rs) and
  [Sessions](../../src/big_automata/sessions/session.rs):** retain leases, logical session admission and
  object routing. The current [Connections::dial](../../src/big_hive/facade/net.rs) looks up an existing
  authenticated connection; it cannot bootstrap an endpoint. Do not make both session retry and Peers
  retry open the same transport. Surface unmet physical needs to the Dialer.
- **Service drivers:** own subscription, reconciliation and transfer retries. A slow object does not
  justify tearing down a healthy connection. A workflow can own a durable sequence of operations;
  it submits demand and waits for the result instead of running another connection retry loop.

For direct sessions the key is the authenticated **(local individual, remote individual)** pair. Do not
collapse pairs at one endpoint. A service need additionally identifies direction and authorized scope
(including namespace for BigSync). Reuse an inbound path if it actually covers the need. Releasing our
last outbound need stops maintaining that path; it does not unconditionally close an inbound connection
or a path still in use. Unserving a principal or withdrawing permission takes precedence over idle grace.

This requires splitting two operations that `RememberDial` and `ForgetDial` combine on the baseline:
**remember or forget a contact** and **maintain or release a connection**. A browser going offline can
release every path without forgetting a single introduction. At boot, load remembered contacts as inputs;
do not start their old automatic redials in parallel with the plan. If an operator request and a bid
both need a pair, withdrawing the bid leaves the operator request intact.

### 3. Reconcile on change, not on a periodic scan

1. On a changed fact, outcome or deadline, reconsider affected demands and shared capacity. Remove
   ineligible work first. Prefer compatible open paths, then eligible introductions or offers in local
   preference order. A laptop can volunteer as an anchor. A drawer with no advertised anchor can still
   use a private introduction. Never manufacture an address from a member roster.
2. For the first policy, request one suitable path per unmet destination at a time. Try due work promptly
   on reconnect. Prioritize unsent work, reserve opportunities for interactive opens, and give overdue
   background work a turn under sustained load. Bound in-flight dials, live contexts and catch-up work
   separately. Rotate equally eligible waiters. Peers enforces the physical attempt limit even for retries;
   a path in backoff holds no attempt slot. A connected recipient may not yet be pulling. Ask for current
   evidence without waiting for its next request. If a bounded service turn ends without progress, yield
   capacity and try another eligible path or schedule a later check. Do not mark a healthy transport failed.
3. Coalesce compatible needs. `flush(now)` emits only changes to desired paths and service interests,
   plus the next policy deadline, if any. An unchanged plan emits no new attempts. The driver waits for
   input or that deadline. With no contact, wait for a relevant change; with an unavailable contact,
   respect Peers' retry schedule. Never rearm an already-due timer just because work is blocked.
4. Tag effects with the incarnation of the need and correlate completions with the attempt. A late
   success after withdrawal must be accounted for and released unless independently wanted. A stale
   failure or disconnect cannot retire a replacement connection. On driver restart, reconcile against
   actual state, not the last plan we tried to send.

**Interactive work is due now by default.** A fresh edit, blob pin or explicit progress check wakes the
planner immediately. Use an eligible path or request one on this turn if capacity and backoff permit.
Don't wait for an inactive-watch interval, a batch to fill or another edit. On the first usable path,
request [current evidence](2026-12-21-replication-progress-and-remote-holdings.md) for outstanding placement
without waiting for the recipient's first pull. Coalesce subsequent updates, not the first response.
Immediate scheduling is not a latency guarantee; show when work is queued or blocked.

**A relay can plan pulls without dialing.** For an inbound-only relay, never emit a need to open or
redial a peer relationship. On each authenticated arrival, match the local realm and remote source to
current [hosting commitments](2026-12-21-anchor-enrollment-and-sponsorship.md). The hosting service supplies
selected resources, limits and eligibility; the Dialer schedules authorized pulls on that path. The
source need not be the sponsor. A connection alone is not a reason to mirror everything visible.
Reconcile in both orders: a commitment becoming active on an existing connection must start eligible
work just as an arrival does. Observe changes to selection, budget, expiry and standing while connected.
Release only affected interests. On disconnect keep unmet demand for the next eligible arrival, not a
callback to the writer.

For example, Alice opens a drawer and edits it. The live view and publication goal use the same pair.
Closing the view drops its interest, not the obligation to serve the edit. The anchor pulls under **its
own** hosting demand. If it reports holding version 42 while Alice has written 43, keep 43 pending.
After sufficient evidence for 43 the publication owner retires that goal. With no other reason, release
the pair. Neither the dial nor Alice's own pull retired anything.

### 4. Recover from the facts that created the work

A durable obligation must be recoverable **before the first network attempt**. Commit the necessary
facts with the originating action or derive them from a durable history that cannot skip that action.
Do not depend on a later enqueue succeeding. Restore from a consistent snapshot plus changes after its
watermark, or subscribe before reading and reconcile duplicates. A lost notification may delay work,
not erase it. Reconstruct live demands from current requesters, not yesterday's views.

Recheck validity on recovery. If completion evidence was lost, ask again or repeat an idempotent step;
never infer success from silence. A remote update is not a new local publication obligation by default.
Keep attempts, timers and session handles node-local even if the underlying goal came from replicated
state. Another device needs its own authorized participation, not a copy of this node's dial plan.

### 5. First application: interrupted invitations

Keep the existing direct return path and read-only usher. The following are distinct demands, not
successive uses of one persistent session:

| Phase | Acting individual and contact | Recovery and release |
|---|---|---|
| Preview | Bearer reader → invite service from the link | Fetch the preview; release the transient reader when done or cancelled. |
| Submit | Bid drawer device → advertised bid destination | Retain the attempt, bid reference and scoped destination/card before dialing. Retry the same bid, never mint another on reconnect. Stop submitting on confirmed receipt or when no longer valid. |
| Review | Manager acting as the isolated usher → authorized bid source | One of the two bounded, interim closure watches for invites ([ADR 085](2026-12-21-invitations-across-disconnected-lifetimes.md)): reconcile incoming grants and follow the bid documents. Manager custody supplies keys, not a route. End routine checks on close or expiry. Concurrent connections from multiple manager nodes under one usher identity are deferred (085 Deferred). |
| Deliver admission | Manager's target device → offered `D''` | Derive owed delivery from the committed grant and decision with the offered card and addresses. Retry while authorized. Closing review does not revoke a committed grant or prove delivery. |
| Discover | Bidder serves `D''` and follows grants to `G''`; or, per [ADR 085](2026-12-21-invitations-across-disconnected-lifetimes.md), collects from the bid destination | Restore the unbound attempt, verify the target commitment and bind once. Replace temporary needs with ordinary drawer demand. Never bind on a callback alone. The other bounded, interim closure watch: one demand per pending attempt, one destination, ending with the attempt. Both watches are interim until messaging wake-ups replace them (085 §5). |

An attempt may lack a usable return address. Report that gap; a closure watch cannot establish contact.
The first cut permits bounded closure reconciliation for active attempts. It requires eventual overlap
for direct delivery. It does **not** guarantee first admission while the issuer and bidder never overlap.
The invitation protocol must define positive evidence of receipt and terminal conditions; until then,
keep unconfirmed work explicit and allow bounded sessions to end without claiming receipt.

A future observer owns publication windows and gaps. It can request communication to fetch a shared
summary, then submit a scoped check on a possible hit. The Dialer chooses a source, not necessarily the
publisher. A hint never grants access, advances replication, or postpones independent repair. Do not
extend broad drawer observation to a list of usher subscriptions.

## Alternatives and costs

- **Remember every successful connection.** Good for a warm restart, but misses an interrupted first
  attempt and retains stale contacts as work. Persisting intent instead requires a recovery source per owner.
- **Let each feature redial.** Easy to start, but competing loops defeat backoff and cannot decide when
  the last user of a connection has left. One planner requires explicit feedback from the drivers.
- **Put placement and discovery inside peer sync.** A peer driver cannot choose an as-yet unconnected
  alternative or know that a backup is not publication. Keeping policy outside costs an explicit coverage
  contract. It also keeps direct sync, hosting and later observation independently replaceable.

## Evidence required before relying on it

- Follow [ADR 069](2026-11-28-verification-strategy-for-big-automata-and-big-hive.md): compare incremental plans
  with a naive recomputation under generated input orders; simulate crashes, time, partitions and stale
  completions. Check the bounded interacting machines against a model and plant faults in release,
  fencing and fairness. Assert caps, no double dial, no idle spin, and progress given eligible recurring
  connectivity, fair service and a cooperative peer.
- On the real invite path, interrupt before first contact, after manager commit and before binding. Restart
  in both orders without test-only redials. Exercise a non-owner manager, expiry, withdrawal during dial,
  two local realms at one provider, and no contact followed by a fresh introduction. Verify no unrelated
  role gains access and one attempt produces only one binding.
- With spare capacity and no timer advance, pin a blob and check the first plan on a warm path and a
  cold one. On the inbound-only relay, permute arrival and activation, exhaust and restore quota, then
  withdraw one of two sponsors. Assert the right pull interests without an outbound peer dial, including
  after disconnect. Check that a different realm at the same endpoint cannot inherit the work.
- Separately, with participants already admitted, close the reader, write a new edit, let a persistent
  ciphertext anchor pull it, stop the writer, restart the anchor, then retrieve the edit as the reader.
  Delay blob bytes and lose final feedback. Check actual retrieval and the anchor's plaintext denial,
  not just status. Compare with direct overlap without a provider.
- Expose scoped reasons, selected path, blocking condition and last evidence without bearer tokens or
  unrelated realms. Measure idle traffic, attempts, time to first usable path and time to an independently
  reachable copy. Pair separation alone does not hide the [shared transport identity](2026-12-02-one-iroh-endpoint-per-node.md).

Open separately: enrollment and retention terms, service document publication, backend evidence and
status RPCs, asynchronous first admission, and policy tuning. None requires a private intake drawer,
a particular workflow runtime or a new transport as part of this decision.
