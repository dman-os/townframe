---
status: accepted
date: 2026-12-15
alias: ADR 081
related: [voluntary-anchors-and-drawer-reachability, node-relationships-drawer-roles-and-the-default-topology, default-privacy-identity-per-drawer, one-iroh-endpoint-per-node, part-store-namespaces]
---

# Realm-scoped dialing and delivery progress

**Status:** Accepted direction (operator review, 2026-12-15). Specifies what the dialer needs to know, not a new RPC or an MVP sequence.

**Builds on:** [ADR 080: voluntary anchors](2026-12-15-voluntary-anchors-and-drawer-reachability.md). Refines the
outbound defaults of [ADR 056 §5](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md#L114).
Retains the authority and transport checks of [ADR 067](2026-11-28-default-privacy-identity-per-drawer.md),
[ADR 075](2026-12-02-one-iroh-endpoint-per-node.md) and [ADR 076](2026-12-03-part-store-namespaces.md).

## Context and requirements

Alice edits a note offline, quits the app and restarts her phone. On reconnect she has a minute
of connectivity and a thousand inactive watches. Nobody else knows about the edit. An honest anchor's
summary will not mention it. The phone must initiate contact even if Alice never opens that note again.
Bob, who comes online after Alice disconnects, needs a copy he can reach, not just a successful dial in
Alice's history.

The same policy must work when Alice and Bob can only meet directly. It cannot invent an always-on copy
or delivery deadline without a cooperative, authorized source and an opportunity to connect. It must bound
connections and background work, keep interactive work responsive and avoid disclosing unrelated interests
as a side effect of saving handshakes.

Today [a realm dial is one-shot](../../src/big_node_core/peers.rs#L261). The [node test harness](../../src/big_node/e2e/harness.rs#L653)
introduces and connects realm devices itself. Reconnecting the legacy node identities alone doesn't recreate
the relationship between the principals that actually have standing. Conversely, making every possible
pair a persistent redial target turns membership into a mesh.

## Decision

### 1. Retain the reasons to connect, not the connections

The local node owns the decision to dial. Keyline determines what each side may serve. Placement policy
says which copies are wanted. The dialer chooses an eligible path and when to keep it open. `big_sync`
reconciles the authorized targets in each direction. Keep route selection, budgets and freshness policy
outside the per-peer sans-IO sync machine.

These reasons can overlap. None follows merely from a grant, a known drawer ID or a local copy.

| Reason | Default action | When it stops needing a connection |
|---|---|---|
| Outstanding local write | Prioritize a path to a suitable recipient, even for a closed drawer. | Evidence covers the outstanding version and destination goal, or the goal is explicitly withdrawn. |
| Live interest | Reconcile immediately, then hold the relevant live routes. | The last requester releases the interest; a bounded linger can avoid churn. |
| Inactive watch | Obtain common hints at the requested freshness; reconcile possible hits. | No dedicated connection between checks. Removing the watch doesn't cancel an unsent edit. |
| Replication commitment | Pull the promised scope when a source is available. | Caught up for now, unless continuous service was promised. The commitment survives disconnect. |
| Independent repair | Recheck authorized state even without a hint. | This check finishes; the next one remains due under local policy. |

A reason can remain pending **without** holding a socket. Coalesce work for the same target; release only
the reason that ended. On closing the last live view, retain any independent watch, offload or repair work.
On opening a cold view, do not wait for the next publication. Five minutes is an initial online discovery
target for broad watches, neither the live delay nor a write-to-safe deadline.

Durable obligations must survive or be reconstructible from durable state. A crash after committing an
edit but before delivering a local wake-up must not lose it. Retain enough to identify the affected data,
required version and placement goal. Reconstruct transient interests from current requesters, not yesterday's
sessions. A received replica update is not by itself a new local publication obligation; otherwise two
replicas can keep waking each other forever.

### 2. Choose coverage within a realm

1. Resolve the acting realm from the resource. A direct grant has its own proxy; access solely through a
   parent uses the granting realm. Resolve the expected serving individual from a current scoped offer or
   introduction. Neither same-owner status nor a reachable machine substitutes for the authorized pair.
2. Reuse an existing path only for work it can cover: the appropriate principals, direction, authorized
   resources, service and freshness. A live connection to A does not establish that A has seen B's changes.
   A filter covers only the publisher's reported scope and windows, not delivery or completeness. One
   provider's two addresses are not evidence of two independent copies.
3. Prefer useful open paths. Otherwise try eligible anchors or introduced peers, respecting private
   preferences and the destination goal. With no provider, use direct overlap. With no route, retain unmet
   work and wait for an introduction or other change in reachability. No mandatory mother, twin shortcut or
   background search for arbitrary members.
4. Bound concurrent dials, live contexts and catch-up work. Give unsent writes priority on reconnect, leave
   room for interactive work and give overdue repair a turn even under continuous writes. Back off failed
   routes independently; a failed anchor must not block another. Reconsider on changes in connectivity,
   offers or standing. Don't add a second dial loop around a live sync driver's object retries.
5. On loss or eviction, release the session, not unfinished obligations. Re-evaluate eligibility before
   redial. Stop using withdrawn routes or revoked authority. If no allowed destination remains, distinguish
   blocked work from success. An exhausted budget can postpone work, not authorize a new disclosure.

Use the authenticated **local and remote individual pair**, not just the remote address, for session
lifetime. A disconnect on one pair must not retire another's routes. Within a pair, replay scopes targets
by [namespace](2026-12-03-part-store-namespaces.md#L23). Don't merge unrelated realms into a single identifiable
target set. A common address, shared graph edge or DID is not permission to publish a co-hosting claim.

Separate sessions still expose [today's shared Iroh key](2026-12-02-one-iroh-endpoint-per-node.md#L28). As
[ADR 080 requires](2026-12-15-voluntary-anchors-and-drawer-reachability.md#4-keep-transport-identity-replaceable),
demonstrate independent outbound identities to the same anchor and measure before choosing the default.
Keep each identity through the Subduction relationship and its part-store XRPC binding. Do not require
published inbound addresses or permanent endpoints for inactive contexts. Report remaining joins, including
those from repair traffic, rather than counting separate session IDs as unlinkability.

### 3. The writer dials; the recipient pulls

```text
Alice                                                   Anchor A
  edit while offline; retain delivery goal
  ───── open authenticated realm relationship ──────────────▶
  ◀──── subscribe to the view Alice serves A; pull ─────────
  ───── serve authorized changes and tree bytes ────────────▶
  ◀──── report committed progress on Alice's view (proposed)
```

Either party can pull independently over the relationship. Alice need not subscribe to A's copy to make
A interested in hers. A must actually follow the relevant data. A dial, a request from A, or Alice's own
`Synced` fact about what she pulled from A says nothing sufficient about that transfer.

There is a cost hidden in the word “connect”. [The hive starts a driver](../../src/big_hive/facade/content.rs#L605)
with the connecting principal's part as well as additional part and object routes. An exact live object
interest can therefore bring more data than that object. [Live lanes](../../src/big_automata/replay/lanes.rs#L16)
and [held rounds](../../src/big_automata/replay.rs#L103) prioritize changes, not selective replication.
Measure actual routes and bytes on cold open; don't promise cheap article-level access to a massive drawer
on the strength of the object subscription alone.

### 4. Progress is directional and scoped

Distinguish **replication progress** (A processed Alice's served view through a position), **offload** (an
eligible replica reports holding the required data) and **publication** (a suitable copy is available to
the intended audience). A private backup can satisfy a device-loss goal without satisfying publication.
A shared anchor can satisfy both. Neither means every member has read the edit or that a malicious holder
will retain or serve it tomorrow.

First investigate cumulative reports of committed progress within the existing relationship. Interpret a
position only for the authenticated recipient and source, served view, backend, namespace, part and part
generation it describes. This is a semantic scope, not a list of new wire fields. Do not compare a global
revision against an unrelated part or reuse a position after the part is recreated. Reconcile again when
the relevant view changes or the old position no longer applies.

| Signal | Why it cannot by itself retire a delivery obligation |
|---|---|
| Next replay request | [Scanned progress](../../src/big_automata/sync/cursor.rs#L37) can lead pending fetches or split a revision. |
| Applied cursor in memory | A [walk can hold progress](../../src/big_automata/sync/lifecycle.rs#L54) and [persistence may lag](../../src/big_automata/driver.rs#L37). An object route's resume cursor is [session-only](../../src/big_automata/sync.rs#L61). |
| Committed part cursor | [Removal can release work](../../src/big_automata/sync/cursor.rs#L17). The hive settles [invalid adverts](../../src/big_hive/sync.rs#L59) and [processed revocations](../../src/big_hive/sync.rs#L88) without acquiring those bytes. |
| Blob inventory progress | Learning a digest does not store the blob. A promise covering bytes needs evidence for those bytes. |

Use a committed position for offload **only where the backend can establish that it covers the required
version and dependencies**. For documents the relevant data is the [stored ciphertext tree and history](../../src/big_hive/sync.rs#L34),
not a relay materializing plaintext. Otherwise seek scoped confirmation of holdings or leave delivery
unconfirmed. Do not turn “processed” into “stored” by renaming the cursor.

For example, if A's evidence covers edits through 42 and Alice has since written 43, keep 43 pending.
A duplicate or late report for 41 changes nothing. Don't wait for an entire busy part to go quiet. Coalesce
reports, but allow the final one to arrive even when no more traffic follows. On reconnect, restate or
re-establish coverage after a lost report. No durable cross-realm progress list is required at the provider.

### 5. Earlier requirements the policy must accommodate

The owner of a reason supplies its scope, eligible contacts and completion or cancellation condition. It
must not need its own retry loop. These are requirements on that boundary, not a claim that all the
following features ship together. [ADR 066's transient leases](2026-11-28-open-versus-serve-and-identity-above-nodes.md#L107)
still expire; a durable obligation can request a fresh lease after restart. [The opener owns redial](../scratch/big-hive-remaining-work.md#L149).

- **Child drawers.** [ADR 019](2026-10-27-cabinet-drawers-and-selective-mirroring.md#L429) describes attenuated
  access through a parent. Cabinet knows which paths remain valid; `big_sync` sees parts, not containment.
  [Avoid a second replay](../scratch/big-automata-port-ledger.md#L1229) if a parent's mirror or sponsorship
  already covers the child's required data at the same peer, in the same authorized context and at adequate
  freshness. A parent edge alone proves none of that. Keep both reasons. If the link is cut, recompute
  coverage: stop work authorized only through it and resume any uncovered, independently authorized work
  in its proper realm. Keyline [implements inclusion and cutting](../../src/big_cabinet/keyline_drawers/members.rs#L394)
  and [tests standing](../../src/big_cabinet/keyline_drawers/members/tests.rs#L451); [listing excludes Links](../../src/big_cabinet/keyline_drawers/listing.rs#L48).
  Don't infer recursive mirroring, replay deduplication or a child notification from that authority machinery.
- **Selective mirrors and sponsorship.** In [ADR 019's catch-up case](2026-10-27-cabinet-drawers-and-selective-mirroring.md#L625),
  the origin event can precede local selection. Adding an old document to an accepted selection creates
  durable catch-up even if the origin never changes again. Any eligible carrier can satisfy it; require
  the selected heads and requested bytes, not another part event. Dropping one reason must not erase another.
- **Invites.** [ADR 077](2026-12-05-keyhive-native-invites.md#deferred) defers pending-bid redial, admission delivery
  and manager bid fetching. These are different directions and identities. A bidder needs to retain the
  bid contact beyond the initial attempt; a manager may need to fetch as the usher and later reach the
  invitee's offered device. Possession of the usher keys is not possession of the bid documents. A committed
  admission isn't evidence that the invitee learned it. Respect each phase's authority and lifetime; don't
  revive an expired invitation or discard an already owed delivery just because review ended. Multiple
  serving nodes and sponsored inboxes remain separate delivery choices.

## Alternatives and consequences

- **Persist every link.** Simple redial and low warm latency, but scales with grants, leaks associations and
  spends resources on dormant work. Persist obligations instead; pay for cold opens and fair scheduling.
- **Poll everything or rely only on hints.** Polling bounds staleness at the cost of battery and a potentially
  identifiable watchlist. Hints alone can strand writes and missed changes. Separate discovery, offload and
  periodic repair. Repair itself still costs traffic and can reveal interests.
- **Push each edit and acknowledge every event.** Gives a convenient receipt but duplicates reconciliation
  and couples traffic to write rate. Prefer reverse pulls and cumulative evidence where sound. Durable
  cross-part summaries may later help deliberately shared replication, but can expose unrelated interests.

## Evidence required and open decisions

Exercise the [two-drawer scenario](../scratch/private-observation-ledger.md#proposed-adr-boundaries-and-first-delivery)
without test-only redials. Contrast direct overlap with an anchor serving while the writer sleeps. Interrupt
fetches, lose the final report, restart before persistence, supersede an edit, revoke access, recreate a part,
miss a window and exhaust the connection budget. Check that neither a silent publisher nor a busy unrelated
realm prevents eventual repair given a cooperative reachable source. Record [K1–K6](2026-11-25-node-relationships-drawer-roles-and-the-default-topology.md#L36),
including time to an independently accessible copy, idle traffic and what one common provider can correlate.

Still open: mapping a local write to evidence for each backend, the report protocol if needed, persistence
of pending goals, limits and linger by profile, and the outbound endpoint default. Publication formats,
MVP ordering and adaptive scheduling are separate decisions.
