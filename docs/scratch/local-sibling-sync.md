# Local sibling sync

Status: built on `stack/automata-158-local-sibling-sync` (design approved; the adjustments are in "As built" at the end).
Owner: the automata lane (`stack/automata-158-local-sibling-sync`, off `185d1e92b`).
Updated: 2026-12-01
Scope: how the individuals of one hive learn what a sibling's commit changed, as if each pair were a connected peer pair for keyhive state, in process. Subsumes lane 141's `Command::Told` / `tell_siblings` and the audit's F5 (waiting events), and is the one place the audit's F4 (`rotated`) and the epoch eviction of a locked run belong.

Line references are to `185d1e92b` and to the keyhive fork at `3de53ee` (`~/.cargo/git/checkouts/keyhive-a06ceed0eb8b6077/3de53ee`).

## What is shared and what is not

One database serves every individual. **Shared:** the Keyline graph (delegations and revocations land there as keyhive receives them, `keyhive_driver/hive/ops.rs` "Certificates land in Keyline"), the CGKA operations and their epochs, the prekey operations, the content keys' rows, the frontier rows. **Per individual:** the keyhive *instance* in memory (`Inst`, `keyhive_driver/hive.rs:553`): its loaded documents (CGKA state), the individuals whose prekeys it hydrated, its waiting events (`Keyhive::pending_events`, persisted per individual in `kh_pending_event`), and its machine's per-session queues of events owed to peers (`keyhive_boundary.rs`).

So a commit through individual A changes nothing in the database that B cannot read. What B can miss is **in-memory**: a document it holds loaded at the old epoch (`rotated`, the `moved` eviction), a waiting event the new rows resolve (F5), and the events its own sessions owe their peers (`Told`).

## What "see them" means, and what a closed instance needs

The events are already in the rows, so nothing is copied. A sibling needs one of three things, and only if it has the thing:

1. **Its loaded documents of the touched resources are reloaded.** Today: eviction (`Inst::evict`, `rotated`, `Answer::Commit`'s `moved` loop), and `Notice::EpochMoved` for the hub. Unchanged by this design.
2. **Its waiting events are retried.** `Keyhive::ingest_unsorted_static_events` prepends *all* the instance's pending events to what it is given (`keyhive.rs:4613-4623`), so ingesting the committed events (already applied, which keyhive skips: `has_signed_cgka_op`, the Keyline's idempotent insert) retries the waiting ones with the new rows. This is also what "behave as a connected peer" means: a peer that received the events does exactly this.
3. **Its sessions are told the events** (`Told`), so a peer that has this sibling as its only path is sent them.

**A sibling with no open instance needs none of 1 and 2.** It holds no document, and it opens from the rows (`Hive::inst`). One exception, found while reading: `Keyhive::open` loads the waiting events (`keyhive.rs:427-433`) and never retries them, so an instance that closed with waiting events (the idle close, 300 s) and reopens holds them until its next ingest. So the open itself retries once when the loaded set is non-empty. (A sibling with no open instance and sessions still needs 3; its machine is not the instance.)

## Which siblings: closure intersection, from indexes that exist

An op's `affected` set is computed already, once per op and independent of N: the subjects of what it brings or releases (`operation_subjects`) plus everything those subjects reach positively (`Keyline::positive_reach_of`, `keyhive_driver/hive.rs:1916`). A sibling is concerned if its *tracked set* meets `affected`:

- **tracked(X)** = the keyhive documents X has a view of (`Names::by_id`, the driver's map of view to (document, individual)) ∪ the resources X has positive standing over (`positive_reach_of(X)`, a Keyline index) ∪ `{X}`.
- A **reverse map** `resource -> individuals` over the tracked sets is the cheap lookup. It is kept by the driver in memory (no new table): built from `Names` and from `positive_reach_of` of each of our individuals, rebuilt lazily when a delegation or revocation lands (membership events are rare next to writes, CGKA operations and prekeys), extended when a view is named.
- Two sets that need no closure: **`with_pending`** (individuals whose instance holds waiting events: set after each run from `pending_now`, and at open from the loaded set; empty in the common case) and **`with_sessions`** (siblings whose machine has a session; for `Told`).

Siblings to act on for a commit by A with events E and affected set S: `reverse(S) ∪ with_pending`, minus A. For `Told` only those of them with sessions. Eviction (1) only applies to the ones with an open instance.

Nothing is asked of the sibling's instance to find out: no lock, no call into keyhive.

## Relation to `Told`, `rotated`, `moved`

One mechanism replaces the three call sites, `Siblings::committed(who, Touch { docs, events })`, called by:

| today | becomes |
|---|---|
| `Command::Told` -> `tell_siblings` loops **every** lane, each queues the events for each of its peers, and Keyline's `Eligible` is then asked per (session, event) (`keyhive_driver.rs:2134`) | `Told` to `reverse(S) ∩ with_sessions`: siblings with no stake in the closure are never told, so their sessions run no `Eligible` for it |
| `rotated(writer, doc)` (good apply; now also dropped and refused, F4, `keyhive_driver.rs:1810`) | `Touch { docs: [doc] }` from the apply and the settle: evict the other individuals' views of `doc`, `EpochMoved` |
| `Answer::Commit`'s `moved` loop (`keyhive_driver.rs:2087`) | the same `Touch`, with the run's moved documents |
| (nothing) | retry of waiting events on `with_pending` siblings, at a run's commit (F5), and once at open |

`Told`'s caveat is real: a sibling owes a peer events about a document it has **standing over but no view of** (the peer's only path). `reverse(S)` includes it, because tracked(X) holds `positive_reach_of(X)`, not only views.

## Cost

Per committed op, with N individuals, k = |affected|, m = siblings in `reverse(S)`, p = |with_pending|:

| | today | proposed |
|---|---|---|
| tell | O(N) lanes, then one `Eligible` (SQL) per session of every sibling, per commit: **O(N) SQL per commit, O(N^2) per burst where every individual writes** | O(k log N + m) memory, `Eligible` only for the m |
| evict / `EpochMoved` | O(views of moved documents) | the same |
| waiting events | never | O(p) ingests of E, each O(\|E\| + pending) |
| index | none | O(sum of reach) memory; rebuilt O(N * reach) per membership event, none per write |

At N = 1: nothing to do (no siblings). **N = 10 and N = 100, no shared closures:** `reverse(S)` is empty, `with_pending` is empty: a commit costs the lookup, zero sibling work, zero `Eligible`. Today it costs 9 or 99 sibling queues and, for each sibling with sessions, SQL. **One shared group of 10 of 100:** m = 9, p = 0: nine evictions and nine told, independent of the other 90. Worst case (a group of all N): m = N-1 per commit, O(N) per commit as for a real mesh of N, which no scheme avoids; a *burst* of one individual's writes coalesces (a told set is a set, an eviction is idempotent).

## Pins

- F5's red pin (`stack/automata-149b-f5-red-pin`) turns green.
- 141's law: a sibling with sessions that the events concern is told, and `Eligible` still filters by standing (existing `individuals` tests and the `tell` tests).
- New law, at every quiet point in the driver's generative test and in one scene: after any commit, every **open** sibling whose tracked set meets the commit's affected set holds no waiting event that the rows now resolve (re-ingesting its pending set against the rows leaves it unchanged).
- A scene for the reopened instance with waiting events.
- A scene for the closure filter: N individuals, one shared group; the unconcerned siblings are not told and not evicted.

## Open points

1. **The reverse map's staleness.** A stale map would skip a sibling that should be woken: the failure is the F5 liveness bug again, and a `with_pending` backstop covers the waiting-event half. The rebuild trigger is every Keyline write the driver makes (`operation_subjects` of the op), which covers all membership changes that go through it (peers' too: they arrive through an ingest of one of ours).
2. **Does the sibling's ingest of E cost a hydrate of every document E concerns** (`ingest` hydrates the documents and individuals the events name, `hive/ops.rs:136`)? Yes, for the m concerned siblings. To bound it, the retry runs only for `with_pending` siblings (not for every concerned one: the others either have the document loaded and are evicted, or load it on use).
3. **Order.** A sibling's retry must run after the originating commit, and under the lock like any ingest: it is a locked operation of the sibling's lane, queued behind the commit (the lock is already one writer; the cost is p more short runs per commit that has pending siblings).
4. **Not in scope:** the session-level `Told` for a *peer's* ingest (those events reach every individual through the shared store only if it is a peer of ours; it is the same path, through the committing lane).

## As built

Adjustments the lead made to the design, and what was built.

- **The reach is rebuilt eagerly.** A locked run reads Keyline's version before and after; if it moved (or the index does not cover every individual that has a machine), the run rebuilds the whole reach map, for every individual of ours, in its own transaction (`Hive::run`, `Ran::reach`). The driver installs it when that run's commit lands (`Answer::Commit`), before the commit's touch is looked up, and drops it if the run is refused or rolled back. The index is first built by a shared-lock call (`Call::Reach`) when a machine is made. The law: at the start of every locked run in a test world, what the driver holds equals a rebuild from the Keyline (`Hive::run`'s `believed`), and `Siblings` and `Names` each equal their own inverse.
- **Who is told, on a peer ingest too.** `Command::Told` (from the machine's `publish`, which every commit that registers events reaches: a locked operation including a peer's ingest, an encryption's apply, a dropped preparation) is `Driver::committed(who, Touch::Events)`. The concerned siblings are `standing_over(touched) ∪ viewers(touched)` minus the committer, where `touched` is, per event, its subject and, for a delegation or revocation, everything the subject reaches positively (`Events::touch`, recorded when the event is registered). Only those with a session are told. 141's guarantee (events a hive learned through one individual's **peer ingest** reach a sibling's peers) is `e2e::multi_individual::events_a_hive_learned_through_one_individual_reach_the_peer_of_its_sibling` and `..._before_a_peer_of_its_sibling_connected_reach_it`, which now pass through this path. "Peer-ingest Told out of scope" in the open points meant only that the *peers* of the committing individual are not told by it a second time (they are the source); it did not mean the ingest was left out.
- **The retry hands in nothing.** The sibling's replay is `LockedOp::Retry`, an ingest of no events: keyhive prepends all the instance's waiting events to what it is handed, and the events that landed are in the rows. `ingest` hydrates the individuals and documents the *waiting* events name, so a replay of nothing can resolve them. What it applies is a commit like any other and is told and retried from in turn; a replay that applies nothing publishes nothing, so there is no loop.
- **Only `with_pending` siblings with an open instance** are replayed, queued behind the commit (`Machine::retry_waiting`, no ticket, deduplicated); closing an instance removes it from the set; an instance opened holding waiting events replays them once (`Hive::take_reopened_pending`).
- **Replaced and deleted:** `tell_siblings`, `rotated()` and the `moved` loop of `Answer::Commit` are one function, `Driver::committed`, called with `Touch::Run`, `Touch::Rotated` and `Touch::Events`.
- **Prekey events are not named** (they have no subject and travel by the hub's keyhive round), so they are not told. A prekey operation a sibling applied is replayed by `with_pending` siblings (`Ran::applied`).
