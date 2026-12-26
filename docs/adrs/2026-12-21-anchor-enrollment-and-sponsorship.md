---
status: accepted
date: 2026-12-21
alias: ADR 087
amends: [relay-sponsorship-retention-admission]
related: [voluntary-anchors-and-drawer-reachability, realm-scoped-dialing-and-delivery-progress, dialer-demand-contacts-and-scheduling-policy, participant-identity-and-drawer-association, drawer-native-blobs]
---

# Anchor enrollment and sponsorship

**Status:** Accepted direction (operator review, 2026-12-21; records and open admission added 2026-12-22). The hosting
agreement between two nodes, not a deployed service. The implementation follows §6 and §7: each side keeps its own
private records, and a host that opts in accepts any caller within its limits. SQLite holds only the offered proxy's
local slot, its frozen proof and rebuildable indexes.

**Builds on:** [ADR 080: voluntary anchors](2026-12-15-voluntary-anchors-and-drawer-reachability.md),
[ADR 081: delivery progress](2026-12-15-realm-scoped-dialing-and-delivery-progress.md),
[ADR 083: the Dialer](2026-12-20-dialer-demand-contacts-and-scheduling-policy.md) and
[ADR 086 §5: shared datum shapes](2026-12-21-participant-identity-and-drawer-association.md#5-shared-datum-shapes).
**Refines:** [ADR 005: relay sponsorship](2026-08-23-relay-sponsorship-retention-admission.md) and
[ADR 026 §8: sponsorship and mirror discovery](2026-10-31-drawer-native-blobs.md#8-sponsorship-mirror-discovery-and-relay-visibility)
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
The agreement is an **anchorship**, and both sides keep their own private record of it in the same shape (§6).
An anchor is a host that also announces itself in the drawer
([ADR 080 §2](2026-12-15-voluntary-anchors-and-drawer-reachability.md#2-the-anchor-announces-itself)). A member's willing laptop can
announce itself with no request to anyone; not every direct relationship requires a provider account or a remote
enrollment request. Nothing here assumes the host is an always-on relay.

### 1. Keep the decisions independent

| Question | Who answers it? | Evidence |
|---|---|---|
| Will R spend its disk on this request? | Host | Its admission policy, for now anybody within its limits (§7), not the identity of whoever last sent bytes. |
| What will R retain, and for how long? | Host | An accepted anchorship with scope, limits and expiry. |
| What may R obtain or serve? | Current authority graph and serving policy | Standing for the actual principals and resources, checked in each direction. |
| Where should Bob connect? | R announces itself or a peer introduces it; Bob chooses | A valid anchor datum written by the expected drawer principal. |
| Can Alice stop trying to place version V? | Alice's placement policy | Fresh evidence covering V and its dependencies at a suitable destination. |

**The anchorship is private to the two parties.** Nothing in the drawer says who asked R to serve it, or on what
terms. A mother relationship can later supply a contact and a standing offer. It does not enroll every
drawer, advertise the mother, or confer authority. A member may ask for a copy without having the power
to grant R access. Neither side may silently exercise the other's powers.

Keep ADR 005's distinction between sponsorship, admission and storage. ADR 026's account sponsorship
drawer can express desired coverage for many drawers. **The first enrollment can name one drawer directly**
without requiring the sponsor to build an account-wide graph or the host to join it. A future sponsorship
walk produces requests under the same rules; a child link alone cannot spend unbounded storage. Do not
count the same request twice when it is rediscovered.

### 2. Share admission primitives, specialize the two enrollment RPCs

Alice already knows how to reach R's hosting service. Use two hosting-specific methods on the
[cross-node service protocol](2026-11-28-cross-node-rpc-is-the-service-protocol.md). **Serving a drawer and
accepting remote enrollment requests are independent capabilities.** A laptop can volunteer after
joining a drawer without running an enrollment service. Ordinary devices need not publish an Iroh or
`dnode:` address to receive invitation RPCs.

Share the **realm offer** and admission steps with [ADR 077](2026-12-05-keyhive-native-invites.md), not a
new generic invitation service. A realm offer introduces an unbound proxy group, its serving device's
contact card and the group establishment proof. An ordinary `InviteBid` carries these in a bid
document; here R returns them directly. In both cases the grantor welcomes the group and device, grants
standing to the group, then connects to the device. The recipient verifies the grant before binding the
proxy. The realm offer is not the anchor's later announcement in the drawer, and Alice doesn't need R's addresses in
it: she is already connected to R.

```text
Alice (sponsor and owner here)                         R (host)
  write anchorship (requested)
  requestAnchoring(anchorship ID) ───────────────────► check limits; write anchorship; reserve proxy
  ◄────────────────────────────────────────────────── conditional terms, realm offer
  welcome proxy; grant standing in Relays
  connect drawer device to offered device ──────────► exchange grants by ordinary sync
  completeAnchoring(anchorship ID) ─────────────────► await or report activation
  ◄────────────────────────────────────────────────── on success: terms, reference to R's anchor datum

  serve authorized changes ◄───────────────────────── R pulls under its own hosting demand
  query coverage of version V separately ───────────► report evidence, possibly incomplete
```

**Who is calling?** Both RPCs use the administrative relationship, not the drawer session. Follow the
[authenticated identity-pair binding](2026-12-02-one-iroh-endpoint-per-node.md) used by part-store XRPC:
`x-hive-as` and `x-hive-to` name a pair verified against a live session at that endpoint. Reauthenticate
on reconnect. R records the authenticated caller as the anchorship's `counterparty` and accepts later calls about
that anchorship only from it. Anybody may ask, but nobody may act on someone else's agreement: neither the endpoint
nor knowing an anchorship ID grants authority. R keeps the association between requester, anchorship and proxy
privately. Bob needs only his own standing to use the shared service; never put a requester's key or terms in a
drawer, invitation link, anchor datum, log or diagnostic dump.

**`requestAnchoring` — reserve.** Before sending, write the `anchorship` with its ID, the host, drawer and terms.
The request carries that ID, the drawer reference, the requested limits and expiry, and the introducing drawer
device, so R can admit the expected first contact without opening sync to strangers. R checks policy and capacity
before allowing graph growth. On success it writes its own `anchorship` with the offered proxy in `member`, makes the
offered device reachable and returns the conditional terms and realm offer. A reservation lapses after a short
window the host sets, counted from `requestedAt`. Use a distinct proxy
per drawer, never the general hosting principal. Do not silently narrow the request.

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
as proof. Return success with the terms and a reference to R's anchor datum only once:

- R has verified standing and durably bound the offered proxy to the intended drawer.
- R's `anchorship` is `active`. That one write is the acceptance, the budget charge and the replication obligation:
  the charge is the sum of the live records, so the three cannot disagree after a crash.
- R has founded its own document in this drawer, holding its `nodeAddress` datums and its `drawer.anchor`. The
  proxy is its only editor, and it is supplied to `Shared` at Read
  ([ADR 086 §1](2026-12-21-participant-identity-and-drawer-association.md#1-separate-the-participants-document-from-the-authority-proxy)).
  R needs no drawer metadata editing power.

Success is **not** evidence that Alice has synced the document or that R holds version V. No endorsement follows:
members discover R's announcement by themselves. Give Bob a usable first contact; an announcement available only
through the unreachable copy cannot bootstrap him. R can update its address without a new grant. Replacing the
principal requires a fresh authority check.

### 3. Make retries and withdrawal unambiguous

Both calls are idempotent. Scope them by counterparty and anchorship ID, not a transient session. Repeat
`completeAnchoring` to learn the current outcome after interruption. Only the counterparty can inspect or change
the agreement. No global lookup by drawer ID.

| Interruption or change | Required behavior |
|---|---|
| Reservation reply lost | Repeating the same authorized request returns the same live reservation or its outcome, not another principal. Reject reuse with different terms. |
| Grant committed, host never accepts | Resume verification or report refusal/expiry. Surface the outstanding grant to its owner. Refusal does not undo it; never revoke a grant another relationship uses. |
| Host restarts during activation | Recover the same binding, commitment, charge and demand. Finish any missing document work under the same document identity before reporting success. |
| Completion reply lost | Retry with the same anchorship ID. Return the same terms and anchor reference if still active, otherwise report its changed state. Never re-enroll. |
| Capacity exhausted during catch-up | Stop taking more, and **keep serving what is already held** to those entitled to it. Identify the limit and incomplete coverage. Keep the requester's demand so it can learn the outcome. Do not report later versions held, discard older promised copies silently, or redial to cure a quota refusal. |
| Announcement withdrawn or expired | Stop relying on that route. A private contact or retention agreement can still be valid. |
| Standing lost | Stop affected fetches and service when the loss is learned. Report blocked coverage. A still-paid agreement cannot restore authority. |
| Sponsor withdraws, host ends service or term expires | End that commitment, notify through queryable state and withdraw any offer no longer backed. Stop its demand. Release only data with no other retention reason under the disclosed cleanup policy. |

Renewal must be explicit about any changed terms, and names the `expiresAt` it extends, so a delayed renewal cannot
revive or shorten a newer one. `ended` is final: another agreement needs another ID. Keep an ended record at least
until its `expiresAt`. After that a retry carries an expired term and is refused on its own, so nothing has to be
remembered to prevent resurrection. Withdrawal is not proof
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

The selection is what the drawer lists, plus its own metadata. A document that a plain editor adds is granted to the
drawer but not listed until a curator signs it, so R does not carry it, and it reaches others only when the devices
overlap. Invite somebody who is to add documents as a curator.

R submits replication demand to its own Dialer. Alice can initiate the relationship while R pulls.
Reconcile existing content on acceptance even if nobody edits again. Resume on a new eligible connection;
no permanent connection or published address for Alice is required. R checks Bob's authority when serving,
not just Alice's authority when enrolling. A separate local reason can retain the same bytes, but cannot
lend its authority to a different caller.

[Hive](../../src/big_hive/sync.rs) advertises ciphertext tree heads. [Inventory mirrors](../../src/big_blobs/admission/runtime.rs)
track byte acquisition separately. Compare evidence against Alice's required version and dependencies,
not just the set R has discovered so far. An empty local inventory, a committed scan position and an
accepted enrollment are each insufficient. Use the [scoped status read proposed in ADR 084](2026-12-21-replication-progress-and-remote-holdings.md)
for evidence of holdings, not `completeAnchoring`. If the final report is lost, Alice can query again on
contact, even before R starts its next pull. Until then, preserve the unmet placement goal.

### 5. Initial distribution and invitations

Offer a disclosed, optional default host. A build supplies it as an ordinary contact and `anchorOffer` (§6) in the
user's configuration drawer, where it can be changed or deleted; it is not a constant in the code. A visitor can then
create a drawer and share it without setting anything up. Support direct sharing on overlap without that provider. Local founding and edits
must work while hosting is unavailable. Distinguish **saved here**, **hosting pending**, **accepted but
incomplete**, and **confirmed for this version**. Show refusals, expired terms and stale evidence.
Disclose the experimental service, actual limits and retention, browser storage loss, metadata visible to
R and the absence of a recovery guarantee. A shared endpoint or sponsor account can correlate requests;
realm-scoped grants alone do not provide transport unlinkability.

[ADR 077](2026-12-05-keyhive-native-invites.md) remains the path for ordinary invite links. Its isolated invite
and bid drawers are the encrypted store-and-forward mechanism for parties that need not meet online.
Do not queue RPCs through a second delivery system. The invite owner can enroll the invite drawer itself
through the two calls above, without first inviting R, handing it the bearer link or giving it a route
into the target. Hosting both drawers requires separate proxies. A bidder likewise enrolls its own bid drawer at a
host the invite names. Every invite and bid anchorship expires with the invite or bid it serves, so R can drop the
data without knowing what it was.

The first hosted proof concerns **already admitted participants**. Storing invitation documents alone
does not establish asynchronous first admission. [ADR 085 §4](2026-12-21-invitations-across-disconnected-lifetimes.md)
separately requires bid pickup and grant collection, with no participant overlap.

An opted-in host also serves one read-only routing query, not a third enrollment step:
`DiscoverHostedDevices {}` returns the cards of hosted devices the authenticated caller can already
contact. No selector, claim of identity, grant, bid or receipt is accepted. The host rechecks Read or
better for the session principal, Relay for the served device, active or held coverage and a still-live
agreement. The current open-host concurrency budget bounds the result at 32 distinct devices. The node
principal cannot serve a hosted device's closure: the caller connects to that device at the same endpoint
and performs ordinary Keyhive sync. The host never dials.
While hosts accept anybody, bidders need no authorization from the inviter. Once hosts stop doing so, see the
bearer tokens in §7. R must not need the usher's keys or decide
membership. This does not choose an inbox, a private intake drawer or a new admission return path.

### 6. The private records

Both records live in the owner's configuration drawer ([ADR 056 §3](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md)),
on the requester's side and the host's alike, and reach the owner's twins when that drawer does. They are datums rather
than a table so that twins can share them and any node can inspect them the same way. SQLite may index them if the
index can be rebuilt. The offered proxy's secret keys stay in the node's key store and are never in a datum. Type names
omit the `org.example.daybook.` prefix.

**`anchorOffer/<name>`** — nodes that let us ask. This is kept apart from anchorships because knowing whom one may ask
is a relationship, not an agreement. Mothers will build on it.

```json
{
  "contact": "dtxt:datum:<doc>/org.example.daybook.contact/main",
  "nodes": ["dtxt:datum:<doc>/org.example.daybook.nodeAddress/server-1"],
  "accepts": "anyone",
  "limits": { "bytes": 4194304, "objects": 1000, "concurrent": 4 }
}
```

`accepts` is an open vocabulary with one value so far. `limits` is what the host was last known to allow per anchorship;
the host decides on each request. An invite document carries the same datum, with `contact` null, to tell
bidders where they may anchor a bid ([ADR 077 §5](2026-12-05-keyhive-native-invites.md#5-invite-document-and-drawer-verification-targetcommitment)).

**`anchorship/<id>`** — "contact A, on their nodes B, anchors drawer C". The requester creates the ID; each side keeps
its own copy and is the only one to write it.

```json
{
  "side": "requester",
  "contact": "dtxt:datum:<doc>/org.example.daybook.contact/main",
  "nodes": ["dtxt:datum:<doc>/org.example.daybook.nodeAddress/server-1"],
  "counterparty": "<the other node's authenticated key>",
  "drawer": { "drawer": "…", "descriptor": "…" },
  "member": "<the anchor's realm proxy, once offered>",
  "status": "active",
  "limits": { "bytes": 4194304, "objects": 1000, "concurrent": 4 },
  "requestedAt": "2026-12-22T00:00:00Z",
  "expiresAt": "2027-01-21T00:00:00Z"
}
```

- **`side`** is `requester` or `host`. **`status`** is `requested`, `active` or `ended`. On the host, `requested` with a
  `member` is a live reservation. Being over a limit is measured, not stored as a status.
- **`counterparty` is what checks use.** `contact` and `nodes` are for people and for dialing, and can be edited or
  deleted without changing who may act on the agreement.
- **A host's record of a stranger has a null `contact` and empty `nodes`.** An open host would otherwise fill its owner's
  contact list with people they never met, and it never dials a requester.
- The two copies can differ for a while. Neither side treats its own copy as proof of the other's: the requester
  learns the host's state from `completeAnchoring`.
- A requester can hold several anchorships for one drawer, at different hosts.

### 7. Hosts accept anybody, for now

A host that offers anchoring accepts requests from any caller. The requester still has to get the offered proxy
granted standing by an owner of the drawer, so an open host does not let anyone attach R to somebody else's drawer.

What protects the host is therefore not who is asking. Keys are free, so a limit per caller stops accidents, not
abuse. The host must set: a total for bytes and objects across all anchorships; a maximum per anchorship; a maximum
term, which every agreement has; a bound on outstanding reservations; and a limit on request rate. Reaching the
total refuses new requests and leaves existing agreements alone. **One visitor can still use up a public host's
free space until the terms run out.** That is accepted for an experimental service, and has to be disclosed.

Later gates change the host's policy and the value of `accepts`, not these records. The first planned one is a
**bearer anchor token**: a node asks its host for a token that allows a tiny anchorship (one document, a few
kilobytes) under that node's name, and puts it in an invite so that bidders can anchor their bids. The host would
check that the invite's usher has Read on whatever is anchored with it. Not part of this version.

## Alternatives and costs

- **Expose a generic direct invitation RPC.** This could suit other reachable services, but they need
  different authorization and completion rules. Share the realm offer and admission logic instead.
- **Return only the reservation and rely on grant discovery.** R can still activate autonomously, but
  Alice needs to know when R is ready to serve before she relies on it. The second call
  costs a round trip and gives her that acknowledgement without waiting for full replication.
- **Adopt every grant or upload.** Fewer steps, but strangers could impose storage obligations and a
  private introduction could become an unintended service. Explicit acceptance costs a recoverable round trip.
- **Keep the agreement in SQLite** (the first implementation). Transactions with the budget are easier, but twins
  cannot see it, each side needs its own schema, and it is invisible to every tool that reads datums. One datum per
  agreement keeps the atomicity that matters.
- **Publish the terms in the drawer.** Members could see how long an anchor will last, but it would tell every member
  who pays for hosting. The announcement's expiry gives them the useful part.
- **Require a sponsorship drawer for every first contact.** Useful for account-wide management, but makes
  onboarding and graph traversal prerequisites for one review. Direct enrollment needs its own durable
  request identity and later reconciliation with account policy.
- **Let a successful sync stand for acceptance.** Avoids a control operation, but gives neither side a
  retention term, a refusal reason nor a way to distinguish a transient cache from a serving commitment.

## Evidence required before relying on it

1. Interrupt each transition, lose replies, duplicate concurrent requests and retry after expiry. Check one
   agreement, one charge, no automatic regrant, and no orphaned permanent reservation. Exercise two sponsors
   for the same bytes, loss of one sponsor and a completion attempt by someone other than the counterparty.
   Exhaust the quota and check that held history is still served. Accept a caller the host has never met, then
   refuse one when the total is reached. Rebuild any index from the datums alone.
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

**Correlation.** One administrative key used for every request lets a host link all of a user's drawers. With open
admission nothing requires reusing it, so a requester could use a fresh key per anchorship; the shared
transport endpoint would still link them. Record what is chosen; do not claim unlinkability.

Open before public operation: actual provider limits, expiry and cleanup terms,
and evidence for the supported review selection. Billing, federation, general invitation sponsorship and
account-wide migration are separate decisions.
