# Keyhive closure filter: keep only what lies in a local individual's closure

Status: built on `stack/automata-159-closure-filter` (`keyhive_driver/hive/closure.rs`). Designed against `07cf3bb04`.
Owner: the automata lane (prod-readiness), C78.
Date: 2026-12-01
Updated: 2026-12-01 (built; operator decisions below)
Scope: option B of ADR 005 section 2 for big_hive: what a hive keeps of the keyhive events a peer
hands it. Options A (solicited-only ingest), C (budgets) and D (dropping never-resolvable ops)
are later and are not designed here, except where this filter leaves a residue they take.
The operator's framing (C78): *keep only what lies in some local individual's closure; data
outside every local individual's closure is not kept.*

## What "closure" means here

Not Keyline's `closure(subject)` (the certificates a subject's standing depends on). Here:

> **Reach(i)**: the subjects (documents and groups) individual `i` has positive standing over,
> through any chain of delegations, groups of groups included, revocations ignored, at any power
> from `Relay` up. Plus `i` itself.

Keyline already materialises it: `keyline_reach (s, n, lvl)` is "node `n` has at least `lvl`
over `s`, every revocation ignored", append-only, with the index `keyline_reach_by_target
(n, lvl, s)`; `positive_reach_in(tx, i)` is one range scan of it. Because revocations are ignored
and rows are never deleted, **reach only grows**, so a closure decision never has to be taken back
when a revocation lands: an individual that lost access still holds the subject in its reach, and
a revocation of one of its own grants (which it must keep to converge) stays in the closure.
`lvl 0` is `Relay`, so a relay's reach is the subjects it was delegated `Relay` over.

## Which local individuals

Union over the hive's individuals is the operator's wording; the cheaper reading is the
**ingesting individual's** reach (`by` of `LockedOp::Ingest`, the principal of the session the
frame came on). They differ only for an event that a peer sends on `a`'s session about a subject
only `b` (another local individual) has standing over. An honest peer never does: its round sends
what both it and the *session's* individual may see (`own_events`, `keyhive_driver/hive/ops.rs`),
and anything dropped is re-offered by the next round (below). So the per-individual reading loses
nothing against honest peers and reads one individual's reach instead of `L`'s; the union reading
lets a hostile peer deliver to `a` what `b` could hold. The measurement below prices both.
**Recommendation: the ingesting individual's reach.** The union is the same code over
`registered_individuals`.

## What is kept, per event kind

The decision is made on the **batch as a whole**: the batch's own delegations extend the reach
before any event is judged, so a document shared with us (founding, the chain, the grant to us,
the CGKA ops, the sender's prekey op, in one `SyncOps`) is judged by what the batch would make
reachable, not by what is reachable before it.

Let `X0` = `{by}` plus `positive_reach_in(by)`, and `X` = the least fixpoint of: *for every
delegation `d` in the batch with `d.audience` in `X`, add `d.subject` to `X`* (iterate over the
batch's delegations until nothing moves; at most `K` rounds, in practice 2 to 3).

| Event | Kept iff | Why |
|---|---|---|
| Delegation | its `subject` is in `X` or in `M` (member groups, below) | A grant to us (or to a group of ours) puts its subject in `X`; the founding and the proof chain of that subject name the same subject, so they follow without being chased through proofs. A delegation about a subject no chain reaches us through is the stranger's own business. |
| Revocation | the subject of the delegation it revokes is in `X` or `M` (found in the batch or in Keyline, as `operation_subjects` already does) | A revocation whose target is unknown here is dropped, and re-offered when the target is held (below). |
| CGKA operation | its `doc_id` is in `X` | CGKA ops of a document we cannot read are noise to us; a relay holds the document's CGKA ops (it serves them to members), and its `Relay` reach contains the document. |
| Prekey op (expand, rotate) | its issuer is *known*: `by`, the session's peer, the audience or issuer of a delegation kept in this batch, the added id of a kept CGKA add, or an individual that already has prekey rows here | Prekey ops are the unbounded-individuals vector (`receive_prekey_op` creates an Individual per signing key). A new member's prekey op arrives in the batch that adds it, which is why the kept events name it. A rotation by someone already held stays allowed. |
| Contact card | the card's individual is the session's peer (already enforced: `Access::receive_contact_card` looks the session up by the card's id) | One per authenticated session; a card of a third party is refused today. No change. |

### Member chains: the groups under the reach (`M`)

A first cut kept a delegation only if its subject was in `X`. That drops the member chain of a
document held by a direct grant. Individual `H` holds document `D` by a grant to `H`; `D` has a
group `G` among its members (`D` delegates to `G`), and `G` has a member `M` (`G` delegates to
`M`). When `M` writes to `D`, `H` needs the chain `D -> G -> M` to verify `M`'s operations, and
the last link is a delegation *about `G`*, a subject `H` has no standing over (`H` is not in `G`),
so it was dropped and `M`'s operations on `D` stayed pending for good. Pinned by
`the_member_chain_of_a_document_we_hold_is_kept`, a real-keyhive test that was red before this.

The corrected definition adds a second set and nothing else:

> **`M`**, the *member groups* of the reach: a group `g` is in `M` when it has standing under
> something in `X`: its stored reach (`positive_reach_in(g)`, read for the subjects of the batch
> that `X` does not hold) meets `X`, or a delegation of the batch has a subject in `X` or `M` and
> `g` as its audience, to a fixpoint (a member group of a member group is one too).

`X` is unchanged: it still grows only from audience to subject. `M` is a set of its own and never
feeds `X`, because a member's other memberships are not the individual's concern: if `M` extended
`X`, a member who also belongs to a stranger's group `G2` (for a document `D2` of the stranger's)
would pull `G2` and `D2` in, though nothing `H` reaches is connected to them. Pinned by
`a_members_other_groups_are_not_our_member_chain`. The law
`after_any_ingest_nothing_stored_lies_outside_the_reach` now bounds a stored delegation's subject
by `X` plus the groups whose stored reach meets `X`.

Cost: one more `positive_reach_in` read per distinct subject of the batch that `X` does not hold
(a stranger's batch pays one per subject it names, each a range scan of a node's own, small,
reach), and a second fixpoint over the batch's delegations. CGKA operations are unchanged: a
document's operations are kept when the document is in `X`, and `M`'s prekey operations follow from
the kept `G -> M` delegation naming `M`.

The filter runs in `Hive::run`, on `Operation::Ingest`, **before** `operation_subjects`, `ingest`
and `write_events` see the events, so everything downstream (hydration, notification subjects,
pending set, rows, the feed) is of the kept events only. It is a pure function of: the decoded
batch, `positive_reach_in(by)` read in the run's own transaction (the Keyline store is routed into
it), the session's peer, and a membership test for known individuals. No call into keyhive, so no
`Refused` path, no rollback and no reopen on a drop: a hostile batch costs the reads and the
decode, not an instance reopen.

### Why not Keyline `effective_power`, or keyhive's own reachability, after the fact

Both answer "does standing hold *now*", which needs the batch applied first. Applying and then
judging means keyhive's memory has changed, and the only undo is the refusal path (rollback and
reopen the instance), which a stranger can make us pay on every frame. `effective_power` is also
the wrong question: it counts revocations and proofs, where the filter only asks whether the
subject is *claimed to concern us*. Validity stays keyhive's and Keyline's job after the filter
(signature, proof lineage, attenuation); the filter bounds *which subjects* a stranger can make us
spend them on. The cost of the syntactic reach is the residue in the next sections.

## What drop means for honest peers (and why it is safe)

A round offers `events_for_agent(us)` minus what we report as `found`. We report what we hold, so a
dropped event is **re-offered every round until it is kept**. This is also why a wrong drop is a
livelock rather than a loss, which is why the batch is judged after the fixpoint and not event by
event: an honest ordering (the founding in one frame, the grant to us in the next, if a sender
ever chunks) drops the founding once and keeps it when the grant arrives, one round later. The
cost is bandwidth in that rare split, not correctness. An honest peer never offers what we may not
see, so a steady-state drop is only ever a stranger's.

## Pending events: kept only if they name the closure

After the filter, keyhive may still hold some kept events pending (a missing dependency). They are
in the closure by construction: the kept delegation's subject is in `X`. What the filter decides is
that *nothing outside `X` is ever pending*, which the pins check (zero pending after a stranger's
batch). It does **not** decide that what is pending will resolve: a delegation that names one of
our groups as audience, with a proof chain that does not exist, is indistinguishable from the
honest late arrival of its proof. So the residue is: a stranger can still park events that
**claim to concern us**, as many as it can sign, and they are replayed on every ingest. That is
options C and D (cap and age per source), and the filter makes them decidable by shrinking the set
to events with a claim on us. It is not decidable by structure alone; we do not pretend otherwise.

Pending events written under the old rule (before this lands) are not migrated: `kh_pending_event`
is per individual and replayed; a one-off at open can run the same filter over the stored pending
events and drop what is outside the reach (follow-up, not in the first cut).

## Relays

A relay is an individual with `Relay` standing: delegations over subjects at `lvl 0`. `reach`
includes them, so: a delegation to the relay on `D` is kept (`D` in `X`); the founding and chain
of `D` follow; `D`'s CGKA ops are kept (the relay serves them to members, which need them); the
members' prekey ops named by kept events are kept. A document nobody delegated the relay over is
dropped, which is the relay's retention rule restated for keyhive state (ADR 005: a relay holds
what it was asked to hold). A stranger's founding of its own document names no relay: dropped.
The relay's own onboarding (the card exchange) is the session peer's card and prekey ops: kept.

## Where it goes, what changes

- `keyhive_driver/hive/ops.rs`: a `closure::filter(events, reach, peer, known) -> Vec<StaticEvent>`
  (one function, one test module). The decode of delegations, CGKA ops and revocations is the one
  `ingest` and `operation_subjects` already do; the filter is placed so each event decodes once
  (hand the decoded form on, instead of decoding in three places).
- `LockedOp::Ingest` gains the session's peer id (the known-individual set needs it); the
  boundary machine does not look inside it.
- A count of dropped events per frame in the tracing (no ids), so a hostile peer is visible.
- Tests: the two pins turn green; onboarding, share-to-us (founding + grant in one batch), a
  relay (`Power::Relay` delegation, its CGKA ops kept, a stranger's document dropped), a grant
  through a group, and a revocation of our access kept.

## Cost

Per ingest batch of `K` events: one `positive_reach_in` range scan per individual read (1 for the
per-individual reading, `L` for the union), `K` decodes that exist already, and a fixpoint over
the batch's delegations. Measured with `census_closure_filter_cost`
(`e2e/two_hives/stranger.rs`, uses `e2e/costs.rs`'s allocator counter), dev profile, each local
individual owning 50 documents (the reach):

| Local individuals | Batch (events) | Ingest today (wall / allocations) | Reach reads | Decode + fixpoint |
|---|---|---|---|---|
| 1 | 38 | 95.6 ms / 11,633 | 1.4 ms / 228 (51 subjects) | 4.5 ms / 164 |
| 1 | 308 | 818.6 ms / 85,754 | 1.6 ms / 228 | 45.7 ms / 1,430 |
| 10 | 38 | 102.5 ms / 18,104 | 10.3 ms / 1,897 (510 subjects) | 4.7 ms / 221 |
| 10 | 308 | 741.8 ms / 91,792 | 10.4 ms / 1,901 | 45.1 ms / 1,491 |

(One run, dev profile, so read the ratios: wall times are inflated by debug and a loaded machine.)

- **The reads scale with the individuals read, not with the batch**: about 1.4 ms for one
  individual, about 10 ms for ten (union), and the same at 38 and 308 events. Per-ingesting-
  individual is the 1-row of the table whatever the hive holds: **1.4 ms**, 1.5% of a small
  ingest and 0.2% of a large one.
- **Decode plus fixpoint** is linear in the batch, about 0.12 to 0.15 ms per event in debug, 5% of
  today's ingest. The decode is shared with the ingest's own (`ingest` and `operation_subjects`
  decode each event already), so the added work in the built filter is the fixpoint alone, a hash
  set walk, not the decode measured here.
- **A stranger's batch gets cheaper, not dearer**: dropped events skip hydration, keyhive's ingest,
  `write_events`, the feed and the notifications, which is the 95 to 800 ms above. The filter pays
  for itself on the first hostile batch. An honest batch (all kept) pays the reads plus the
  fixpoint on top of today's ingest, about 5%.
- Union over 10 individuals costs 7 times the reads of one for no gain against honest peers
  (above); with a cache of each individual's reach keyed by Keyline's last stamped revision the
  reads are free until a certificate lands, which is a later optimisation, not needed at these
  numbers.

## Decisions (operator, 2026-12-01)

1. **The ingesting individual's reach**, not the union: local sibling sync (lane 139, branch 158) spreads kept events to the siblings they concern in process. Stated at the filter's site (`closure::apply`).
2. **Stored pending events outside the reach are pruned once at open**, in one write transaction with the reads that decide it (`closure::prune`, from `Hive::inst`, before keyhive loads them). Pinned by `pending_events_outside_the_closure_are_dropped_at_open`.
3. **The residue is accepted**: proof-less claims on us wait for the growth budgets (C81) and the pending-event GC. Documented at the site (`closure` module docs, "What this does not bound").

`LockedOp::Ingest` carries the session's peer (`peer: [u8; 32]`), `Handle::ingest` takes it, `Access::ingest_events` passes the frame's sender.
