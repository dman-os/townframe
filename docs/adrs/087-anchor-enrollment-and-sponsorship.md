# ADR 087: Anchor enrollment and sponsorship

**Status:** Accepted direction (operator review, 2026-12-21). The hosting agreement between two nodes, not a deployed service or a wire schema.

**Builds on:** [ADR 080: voluntary anchors](080-voluntary-anchors-and-drawer-reachability.md),
[ADR 081: delivery progress](081-realm-scoped-dialing-and-delivery-progress.md) and
[ADR 083: the Dialer](083-dialer-demand-contacts-and-scheduling-policy.md).
**Refines:** [ADR 005: relay sponsorship](005-relay-sponsorship-retention-admission.md) and
[ADR 026 §8: sponsorship and mirror discovery](026-drawer-native-blobs.md#8-sponsorship-mirror-discovery-and-relay-visibility)
for a directly enrolled drawer.

## Context

Alice shares a review with Bob. She wants to close her laptop before Bob next opens it. She can grant
R permission to hold ciphertext, but cannot commit R's disk space. R can agree to store the review,
but cannot grant itself access. Bob needs an introduction to R, not Alice's hosting credentials. And
Alice needs to know whether R actually has **this edit**, not just whether R accepted her request.

An Iroh relay forwards traffic. A sync session can move a tree. Neither promises to keep that tree when
the session ends. Conversely, a private backup may keep the tree without offering to serve Bob.

## Decision

**A sponsor asks a host to retain a scope under explicit terms. The host accepts or declines.**
Acceptance creates durable work at the host. It is neither a Keyline grant nor a storage receipt.
An anchor is a host that also offers to serve an audience. A willing laptop can make that offer locally;
not every direct relationship requires a provider account or even a remote enrollment request.

### 1. Keep the decisions independent

| Question | Who answers it? | Evidence |
|---|---|---|
| Who may spend this hosting allowance? | Host | A scoped sponsor authorization, not the identity of whoever last sent bytes. |
| What will R retain, and for how long? | Host | An accepted enrollment with scope, limits and expiry. |
| What may R obtain or serve? | Current authority graph and serving policy | Standing for the actual principals and resources, checked in each direction. |
| Where should Bob connect? | R offers; a drawer editor endorses or a peer introduces; Bob chooses | A valid service contact bound to the expected drawer principal. |
| Can Alice stop trying to place version V? | Alice's placement policy | Fresh evidence covering V and its dependencies at a suitable destination. |

A mother relationship can supply a contact and a standing hosting allowance. It does not enroll every
drawer, advertise the mother, or confer authority. A member may sponsor a copy without having the power
to grant R access. A drawer owner may grant R access without being allowed to spend Alice's allowance.
Neither side may silently exercise the other's powers.

Keep ADR 005's distinction between sponsorship, admission and storage. ADR 026's account sponsorship
drawer can express desired coverage for many drawers. **The first enrollment can name one drawer directly**
without requiring the sponsor to build an account-wide graph or the host to join it. A future sponsorship
walk produces requests under the same rules; a child link alone cannot spend unbounded storage. Do not
count the same request twice when it is rediscovered.

### 2. Share admission primitives, specialize the two enrollment RPCs

Alice already knows how to reach R's hosting service. Use two hosting-specific methods on the
[cross-node service protocol](068-cross-node-rpc-is-the-service-protocol.md). **Serving a drawer and
accepting remote enrollment requests are independent capabilities.** A laptop can volunteer after
joining a drawer without running an enrollment service. Ordinary devices need not publish an Iroh or
`dnode:` address to receive invitation RPCs.

Share the **realm offer** and admission steps with [ADR 077](077-keyhive-native-invites.md), not a
new generic invitation service. A realm offer introduces an unbound proxy group, its serving device's
contact card, the group establishment proof and routes. An ordinary `InviteBid` carries these in a bid
document; here R returns them directly. In both cases the grantor welcomes the group and device, grants
standing to the group, then connects to the device. The recipient verifies the grant before binding the
proxy. The realm offer is not the anchor's later offer to serve the drawer.

```text
Alice (sponsor and owner here)                         R (host)
  persist intent and request ID
  requestAnchoring ──────────────────────────────────► check allowance; reserve proxy and capacity
  ◄────────────────────────────────────────────────── enrollment ID, conditional terms, realm offer
  welcome proxy; grant standing in Relays
  connect drawer device to offered device ──────────► exchange grants by ordinary sync
  completeAnchoring(enrollment ID) ─────────────────► await or report activation
  ◄────────────────────────────────────────────────── on success: agreement, service document reference

  serve authorized changes ◄───────────────────────── R pulls under its own hosting demand
  query coverage of version V separately ───────────► report evidence, possibly incomplete
```

**Who is calling?** Both RPCs use the administrative relationship, not the drawer session. Follow the
[authenticated identity-pair binding](075-one-iroh-endpoint-per-node.md) used by part-store XRPC:
`x-hive-as` and `x-hive-to` name a pair verified against a live session at that endpoint. Reauthenticate
on reconnect. R checks the calling principal's current authority over the allowance and enrollment on
every call. A provider may bind several authorized devices to one account and apply its own verification,
rate limits and quota. A configured allowance suffices without an account system. Neither the endpoint,
a supplied account ID nor a request or enrollment ID grants authority. R keeps the association between
sponsor, enrollment and proxy privately. Bob needs only his own standing to use the shared service;
never put sponsor credentials in a drawer, invitation link, service offer, log or diagnostic dump.

**`requestAnchoring` — reserve.** Before sending, persist the intended host, stable request ID, sponsor
authorization reference, drawer, requested scope and terms. Identify the introducing drawer device so R
can admit the expected first contact without opening sync to strangers. R checks policy and capacity
before allowing graph growth. On success it persists a bounded, expiring reservation, makes the offered
device reachable and returns the enrollment ID, conditional terms and realm offer. Use a distinct proxy
per drawer, never the general hosting principal. Do not silently narrow the request. Activation may proceed
on the grant alone only under terms the sponsor already authorized.

**Between calls — admit.** The owner verifies the offer and grants the expected proxy standing or reuses
suitable existing standing. The current [owner-only Relays path](../../src/big_cabinet/keyline_drawers/members.rs)
grants Read in `Relays`, yielding **Relay on content and Read on public metadata** through the
[founding graph](../../src/big_cabinet/keyline_drawers/found.rs), not `MemberRead` or `ManagerMeta` access.
The current invite grant roles do not include Relay. Sharing the welcome and binding steps must not give
member managers that power. Alice initiates the drawer session; R need not dial her back. R checks the
actual drawer, proxy, standing, selection, audience and unexpired reservation. Refuse a ciphertext-only
configuration that exposes plaintext by another path.

**`completeAnchoring` — acknowledge activation.** R can activate as soon as it verifies the grant. The
call is a point at which Alice can wait for that work or learn why it is outstanding, not a command to
start fetching. If the call races grant delivery, report pending rather than treating Alice's assertion
as proof. Return success with the active agreement and service identity document reference only once:

- R has verified standing and durably bound the offered proxy to the intended drawer.
- R has committed acceptance and the budget charge together and established a replication obligation
  recoverable from that commitment.
- R has created and populated a separate identity document for this realm with its anchoring details.
  The proxy has Edit on that independently rooted document; only the intended audience receives Read.
  Supply the document, not the proxy. R needs no general drawer metadata editing power.

Success is **not** evidence that Alice has synced the document, the drawer recommends R, or R holds
version V. An authorized editor can endorse the returned principal/document binding as in ADR 080, or a
peer can introduce R privately. Give Bob a usable first contact; a reference available only through the
unreachable copy cannot bootstrap him. R can update its address without a new grant. Replacing the
principal requires a fresh authority check.

### 3. Make retries and withdrawal unambiguous

Both calls are idempotent. Scope `requestAnchoring` by sponsor authorization and request ID, not a
transient session. Repeat `completeAnchoring` with the returned enrollment ID to learn the current
outcome after interruption. Only an authorized party can inspect or change the agreement. No global
lookup by drawer ID.

| Interruption or change | Required behavior |
|---|---|
| Reservation reply lost | Repeating the same authorized request returns the same live reservation or its outcome, not another principal. Reject reuse with different terms. |
| Grant committed, host never accepts | Resume verification or report refusal/expiry. Surface the outstanding grant to its owner. Refusal does not undo it; never revoke a grant another relationship uses. |
| Host restarts during activation | Recover the same binding, commitment, charge and demand. Finish any missing document work under the same document identity before reporting success. |
| Completion reply lost | Retry against the same enrollment. Return the same agreement and document reference if still active, otherwise report its changed state. Never re-enroll. |
| Capacity exhausted during catch-up | Identify the limit and incomplete coverage. Do not report later versions held, discard older promised copies silently, or redial to cure a quota refusal. |
| Endorsement removed or address expires | Stop relying on that recommendation or route. A private contact or retention agreement can still be valid. |
| Standing lost | Stop affected fetches and service when the loss is learned. Report blocked coverage. A still-paid agreement cannot restore authority. |
| Sponsor withdraws, host ends service or term expires | End that commitment, notify through queryable state and withdraw any offer no longer backed. Stop its demand. Release only data with no other retention reason under the disclosed cleanup policy. |

Renewal must be explicit about any changed terms. Fence delayed acceptance, renewal and cancellation by
the agreement version they refer to. Retain enough outcome information through the retry window to
prevent resurrection: an old retry must not create a fresh agreement after expiry. Withdrawal is not proof
of erasure, and a disconnected client cannot know about a change it has not observed.

A workflow may coordinate the requester's steps. It cannot make a local grant and a remote acceptance
one transaction. Each effect must be recoverable even if the workflow stops between them.

### 4. Follow the accepted selection, not everything the host can see

A commitment identifies its root, selected content and dependencies, any child traversal and inventory
selection, serving audience, duration and limits. For the first review, support a single drawer and its
required encrypted history and pinned ciphertext blobs. Do not promise recursive hosting for selections
the host cannot resolve. Explicitly surface unsupported dependencies. Bound reservations, graph growth,
object counts, bytes and transfer work at admission **and as the drawer grows**. A small first sync is not
a lifetime quota check. Concurrent requests must not each spend the last available capacity.

R submits replication demand to its own Dialer. Alice can initiate the relationship while R pulls.
Reconcile existing content on acceptance even if nobody edits again. Resume on a new eligible connection;
no permanent connection or published address for Alice is required. R checks Bob's authority when serving,
not just Alice's authority when enrolling. A separate local reason can retain the same bytes, but cannot
lend its authority to a different caller.

[Hive](../../src/big_hive/sync.rs) advertises ciphertext tree heads. [Inventory mirrors](../../src/big_blobs/admission/runtime.rs)
track byte acquisition separately. Compare evidence against Alice's required version and dependencies,
not just the set R has discovered so far. An empty local inventory, a committed scan position and an
accepted enrollment are each insufficient. Use the [scoped status read proposed in ADR 084](084-replication-progress-and-remote-holdings.md)
for evidence of holdings, not `completeAnchoring`. If the final report is lost, Alice can query again on
contact, even before R starts its next pull. Until then, preserve the unmet placement goal.

### 5. Initial distribution and invitations

Offer a disclosed, optional default host. Remember the user's choice so ordinary use does not require
re-entering contacts. Support direct sharing on overlap without that provider. Local founding and edits
must work while hosting is unavailable. Distinguish **saved here**, **hosting pending**, **accepted but
incomplete**, and **confirmed for this version**. Show refusals, expired terms and stale evidence.
Disclose the experimental service, actual limits and retention, browser storage loss, metadata visible to
R and the absence of a recovery guarantee. A shared endpoint or sponsor account can correlate requests;
realm-scoped grants alone do not provide transport unlinkability.

[ADR 077](077-keyhive-native-invites.md) remains the path for ordinary invite links. Its isolated invite
and bid drawers are the encrypted store-and-forward mechanism for parties that need not meet online.
Do not queue RPCs through a second delivery system. The invite owner can enroll the invite drawer itself
through the two calls above, without first inviting R, handing it the bearer link or giving it a route
into the target. Hosting both drawers requires separate proxies. Hosting either does not sponsor bids.

The first hosted proof concerns **already admitted participants**. Storing invitation documents alone
does not establish asynchronous first admission.
If an inviter later sponsors unknown bidders, the invitation may convey only a bounded, expiring ability
to request hosting for an eligible attempt, never the account credential or the ability to enumerate other
bids. Require aggregate limits even when a link is copied. R must not need the usher's keys or decide
membership. This does not choose an inbox, a private intake drawer or a new admission return path.

## Alternatives and costs

- **Expose a generic direct invitation RPC.** This could suit other reachable services, but they need
  different authorization and completion rules. Share the realm offer and admission logic instead.
- **Return only the reservation and rely on grant discovery.** R can still activate autonomously, but
  Alice needs to know when the service document exists and which reference to endorse. The second call
  costs a round trip and gives her that acknowledgement without waiting for full replication.
- **Adopt every grant or upload.** Fewer steps, but strangers could impose storage obligations and a
  private introduction could become an unintended service. Explicit acceptance costs a recoverable round trip.
- **Require a sponsorship drawer for every first contact.** Useful for account-wide management, but makes
  onboarding and graph traversal prerequisites for one review. Direct enrollment needs its own durable
  request identity and later reconciliation with account policy.
- **Let a successful sync stand for acceptance.** Avoids a control operation, but gives neither side a
  retention term, a refusal reason nor a way to distinguish a transient cache from a serving commitment.

## Evidence required before relying on it

1. Interrupt each transition, lose replies, duplicate concurrent requests and retry after expiry. Check one
   agreement, one charge, no automatic regrant, and no orphaned permanent reservation. Exercise two sponsors
   for the same bytes, loss of one sponsor, quota exhaustion and an unauthorized completion attempt.
   Call `completeAnchoring` before the grant arrives and interrupt service document creation. Neither
   case may report premature success. Also withhold the call, let R activate, reconnect and verify the
   returned document, its author and audience, and a stable reference across retries.
2. Admit Bob and introduce R. Stop Bob, write a unique edit with a blob, delay the bytes and observe incomplete
   coverage. Let R acquire it, stop Alice, restart R on persistent storage and only then reopen Bob. Retrieve
   the unseen edit and bytes with no manual dial. Reverse the writers. The existing [relay test](../../src/big_node/e2e/relay.rs)
   waits for the phone to read before stopping the writer; that does not establish this ordering.
3. Deny R a plaintext read and access to manager custody. Verify Bob cannot reach an unrelated drawer at R.
   Remove standing while a stale offer remains, replace an address without regranting, and exercise a missing
   last contact. Compare with the same direct share without hosting.

Open before public operation: actual provider limits, sponsor admission policy, expiry and cleanup terms,
and evidence for the supported review selection. Billing, federation, general invitation sponsorship and
account-wide migration are separate decisions.
