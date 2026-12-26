# Dialer Chunk 1: implementation design

Owner: nodules / Dialer Chunk 1 lane
Scope: Code-level design of the minimal local Dialer and its first application to disconnected invitations (`big_cabinet` invite demands, durable pending attempt, owed admission and collection).
Updated: 2026-12-21
Status: Implementation design for Chunk 1 on `stack/node-186-browser-net-e2e`; reflects the code in this worktree, not a wire protocol or qualification claim.

**Date:** 2026-12-21. Short code-level note for the first exercise of
[ADR 083](../adrs/2026-12-20-dialer-demand-contacts-and-scheduling-policy.md) with
[ADR 085](../adrs/2026-12-21-invitations-across-disconnected-lifetimes.md) and the provisional profile of
[ADR 086 §4](../adrs/2026-12-21-participant-identity-and-drawer-association.md). This is an implementation
note, not a wire protocol or a claim that receipt is observed.

## Shape in code

- **Sans-IO machine:** `big_cabinet::keyline_drawers::dialer` is private to `keyline_drawers`.
  `Dialer::reconcile(demands, now)`, `flush(now) -> Vec<DialAttempt>`, `complete(id, incarnation,
  now, connected) -> bool` and `next_deadline(now)` take injected `jiff::Timestamp` time. The machine
  owns no socket, timer task, Iroh ticket or BigSync cursor.
- **Inputs and policy:** `Demand { id, local, contact, expires_at }`, `Contact { addresses, card }`
  and `DialerPolicy { initial_backoff, max_backoff }` (initially 250 ms doubling to a 60 s cap).
  `Demand.id` is stable per durable fact. `reconcile` keeps an unchanged entry's attempt state and
  failure history, treats a changed local principal or contact as a new incarnation, and withdraws
  removed entries. Withdrawn failures keep their count and remaining window in `forgotten`, so
  removing and re-adding the same reason cannot bypass backoff.
- **Outcomes:** `flush` emits an attempt once and marks it `Dialing`; a successful connection is a
  path, not completion, and schedules one check after `max_backoff`. A failure increments the count
  and schedules exponential backoff. An expired demand is never dialed and has no deadline. Stale
  outcomes for a withdrawn or replaced incarnation return `false` and are ignored. `next_deadline`
  is the only timer input the driver waits on; with no waiting demand it waits on facts, outcomes or
  owner wakes.
- **Driver:** `keyline_drawers/follow.rs` calls `pump_dialer` at the top of its loop and on every
  wake: derive demands, reconcile, spawn due attempts into a `tokio::task::JoinSet` applying
  `InviteNetwork::connect_individual`, and report back through `Dialer::complete`. It selects on the
  listing move barrier, Hive moves, the `pub(super)` `KeylineDrawers::dialer_wake` `Notify` field,
  attempt joins, cancellation, and the next deadline. Cancellation aborts and joins dial tasks.
  `submit_invite_bid` and admission call `dialer_wake.notify_one()` after committing facts;
  listing/Hive moves and deadlines cover the rest. No periodic scan exists.

## Durable facts and demands

The invite layer owns meaning and withdraws a demand when its fact no longer supports it; the
Dialer never decides that a partner is admitted or bound.

| Demand ID | Acting individual | Contact | Durable source and withdrawal |
|---|---|---|---|
| `invite-submit:<G''>` | Bid realm device (`bid_device`) | Invite bid destination addresses + usher card (`bid_node_card`) | Pending attempt row in `big_cabinet_unbound_realms`, written by `submit_invite_bid` before its first dial; withdrawn when the unbound row is removed by binding or discard, or at invite expiry. Retries the same bid, never mints another. |
| `invite-collect:<G''>` | Unbound `D''` (`UnboundRealm.device`) | Bid destination addresses + target-standing collection card (`collect_card`) | Same pending attempt row; withdrawn when `bind_unbound`/`discard_unbound` removes it, or at invite expiry. One demand per pending attempt, one destination, one purpose. |
| `invite-deliver:<target>:<invite_drawer>:<invite_realm>` | Manager realm device (`open.acting().device`) | Offered `D''` card (`InviteAdmission.device_card`) + `invitee_addresses` | Derived from an `Admitted` `InviteAdmission` in managed `ManagerMeta` while the offered group still has standing on the target drawer node and the invitation is not expired. No separate queue. A committed grant survives closing the review record. |

`invite_demands` derives these three sets on each pump. The pending-attempt row stores the bid
destination list, usher card, collection card, bid realm device, attempt expiry, nonce and
commitment (migration `010_unbound_destinations.sql`), so a restart reconstructs the same submit and
collect demands from SQLite before any connection. The owed admission needs only the committed
`ManagerMeta` record and the grant graph; a restarted manager reconstructs it from those facts.
`collect_pending_admissions` remains an explicit immediate check that dials each unbound attempt's
saved collection contact without waiting for backoff.

Submission no longer dials synchronously in `submit_invite_bid`, and admission no longer makes the
one-shot best-effort callback in `manage.rs`; both only commit facts and wake the Dialer. A failed
first delivery therefore remains owed, and a bidder who was offline can collect from the bid
destination after the issuer's follower has stopped.

## Direct, collect and the two interim watches

- **Direct delivery** is the manager `invite-deliver` demand to the offered `D''`. Retrying while
  authorized and unexpired replaces ADR 077's single attempt. The manager does not know receipt yet:
  the demand stays until grant revocation or expiry because no receipt evidence is wired; future
  work may retire it on observed receipt.
- **Collection** is the bidder `invite-collect` demand (or the explicit check) dialing as `D''` to
  the target-standing principal named in `collect_card`. The issuer's target realm device serves the
  grant over ordinary Keyhive sync; the bidder verifies the commitment in `follow_unbound` and binds
  once. A node serving only the invite drawer cannot serve collection. No reply document, usher Edit
  or private intake drawer exists.
- **Manager-side usher watch (Review)** stays the existing read-only usher document interests
  (`invite_interests` / follow refresh): the usher has no Edit, follows bid-realm documents it was
  granted Read on, and its interests end when the invite is no longer open. It is not extended into
  a broad drawer subscription.
- **Bidder-side collection watch (Discover)** is exactly the per-attempt `invite-collect` demand
  above; it ends at binding, expiry or discard. Both watches are bounded interim closure watching
  until messaging wake-up signals replace them (ADR 085 §5); those signals carry no authority and
  only cause an ordinary-sync check.

## Deferred and temporary ownership

- **Duplicate identity / multi-node sync under the same usher identity is deferred.** Concurrent
  connections from multiple manager nodes serving the same usher identity are not hardened or
  claimed here; `test` qualification covers one serving node per identity. Same for a durable
  manager bid-fetch route when the issuer is offline, and for local bidder/bid realm twin takeover.
- **Retry ownership is temporary.** In ADR 083 §2, Peers owns physical dial attempts and failure
  backoff. Until Peers accepts demand input, this Dialer owns the bounded retry schedule and applies
  attempts through the existing `InviteNetwork::connect_individual` adapter (in tests the in-memory
  mesh; in the node the transport adapter). Moving to Peers should keep the demand IDs and
  withdrawal rules, replace `Contact`/attempt application with Peers contacts and coverage feedback,
  and remove the local retry loop rather than running both.
- **Observed receipt and first admission without overlap** remain open. The grant can be collected
  after a manager stops, but a manager must still review the bid while a copy of the bid is
  reachable; delivery does not require the parties to overlap each other, only each party to reach a
  serving node holding the relevant fact.
- **Placeholder profile limits** follow ADR 086 §4: the drawer-rooted document is mutable by other
  drawer editors and its direct `Edit` grant is independent of role membership unless removal
  revokes it. `remove_member` / `remove_curator` now revoke the direct profile grants recorded in
  admitted decisions, and the placeholder is not a reusable identity.

## Tests in this chunk

- Unit tests in `dialer.rs`: unchanged reconcile emits nothing; exponential capped backoff; success
  schedules a bounded recheck rather than retiring; remove/re-add preserves backoff; contact change
  fences stale outcomes; expiry suppresses dials and deadlines.
- `admitted_participant_edits_placeholder_profile_offline_and_removal_revokes_it`: admission mints
  and lists an owned profile in the same batch; the bound `D''` edits it via `edit_hydrated` after
  the manager's follower stops; member removal revokes both drawer standing and the direct profile
  grant.
- `disconnected_bidder_collects_admission_after_the_manager_stops`: the bidder's `D''` is unserved
  during admission, the manager's follower stops while its endpoint keeps serving the collection
  contact, then the bidder re-serves, explicitly collects, binds the commitment, receives/edits the
  profile and appears listed. A second opened link holder sees no attempt, target drawer, profile or
  target standing; the target/invite zero-edge invariant is asserted after admission. The same test
  pins the derived demand set (bidder: `invite-submit` + `invite-collect`; manager after the
  decision: one `invite-deliver`; bound participant or bare link holder: none).
- Real Iroh, `big_node::e2e::invites`: `a_bid_made_while_the_issuer_is_offline_is_delivered_after_both_nodes_restart`
  submits a bid from the already-held invite document with the issuer stopped, restarts both nodes
  with no harness link, and lets the Dialer's `invite-submit` reach the issuer at the address the
  invite named; admission, delivery, binding and two-way note sync follow. The arena binds a fixed
  loopback port per node so a stored address survives a restart. `a_member_manager_runs_invites_while_an_editor_and_a_relay_are_refused`
  runs issue/list/admit through the `Drawers` host API as a non-owner member manager, with the
  editor and the Relay refused `Denied`.
