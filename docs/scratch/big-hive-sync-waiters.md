# big_hive: sync waiters (doc-sync, keyhive, and what a want waits for)

Status: Design (phase 1, read only), revised after the operator's answers. Nothing was built or run. Read from the code at `620ef81e`; line numbers are of that tree.
Owner: lane 83, implemented by lane 85.
Updated: 2026-11-28 (section 4 superseded by lane 85 phase 0: no outbox, the driver's fetch)
Scope: the caller API for doc sync and keyhive sync on `BigHive`, the Hub's waiters, and the hive's fetch pipeline.
Companion: `big-hive-hub-accounting.md` has the full old-Hub-against-new-Hub table, the dropped-unjustified list, the placement table ("Where each gap lands") and the per-machine detail with citations. This document is the design for the waiter rows (A1-A3, A5, A11, A12).

Decisions from the operator that shape everything below:
1. **Wants do not gate on apply.** A want lands at "stored". The head-equality shortcut stays stored-based.
2. **`sync_doc_with_peer` stays**, and its doc case comes cheaply from the transactional projection: no second pipeline.
3. **Freeze and hold were test helpers** of the old stress harness; production does not need them.
4. D3 (a parked Document does not wake on new content) and D4 (non-causal decrypt) are being fixed by **a separate lane**; they are out of this plan.

## 0. The gap, restated

Old big_repo answered "has this sync completed successfully, and been applied?" with Hub waiters. A caller's doc sync resolved with a receipt from a doc-worker reconsider ordered after the round's own content apply (`Ready`/`Stored`/`Pending`); keyhive rounds had per-peer waiters with admitted-set cascade; and `sync_obj` (`src/big_repo/backend.rs:142-250`) sat on `sync_doc_with_peer_receipt`, so a fetch finished only once its content was applied. big_hive ported the keyhive rounds (`hub/rounds.rs`) and nothing else, and the facade has none of `sync_doc_with_peer`, `sync_doc_with_peer_receipt`, `sync_keyhive_with_peer`.

What the operator settled: the pipeline half is **not** a gap (§4). What remains is the caller API and the keyhive waiter gaps.

## 1. Inventory of the old waiter machines

Citations are `src/big_repo/runtime2/` unless a path is given; the accounting has every `file:line`.

| # | Waiter machine | State | Inputs | Resolved by | Cancel and cascade | Coalescing / single-flight | Connection and worker lifecycle |
|---|---|---|---|---|---|---|---|
| W1 | **Doc-sync waiter** (`pending_doc_syncs`, `hub.rs:90-96, 253-259`) | `Pending` -> removed | `SyncDocWithPeer{doc, peer, waiter_id}` (`:906`), `DocSyncRoundDone`/`DocSyncFailed` (`:1993-2034`), `CancelDocSyncWaiter` (`:1001`) | success: a worker reconsider routed after the round's content (`Ready`/`Stored`/`Pending`/`NotFound`); failure: `NotFound`, `Unauthorized`, `Policy`, `TransportError`, `IoError`, `Other`, `WorkerUnavailable` | cancel removes the waiter; the round keeps running; nothing cascades | none: one subduction call per waiter, the waiter id is the request nonce | no link to a connection (a disconnect is a transport error). Worker evicted: blocked by the internal lease the apply message carries. Worker stopping: send fails, `WorkerUnavailable`, and a dropped *content* apply fails every waiter of (doc, peer) |
| W2 | **Keyhive sync waiters per peer** (`hub.rs:69-77, 214-251`) | per peer: none / `Active` (`admitted_ids`) / `Deferred`; per waiter: admitted or queued | `SyncKeyhiveWithPeer`, `KeyhiveSyncDone{admitted_seq}`, `KeyhiveSyncFailed`, `KeyhiveAdmissionAdvanced`, `ConnEstablished/Lost`, `CancelKeyhiveSyncWaiter` | `Ok` when its round completes and `admitted_head >= admitted_seq`; `Err` on failure (all waiters of the peer) or loss (`KeyhiveSyncCancelled{reason}`) | cancel removes the id; **a cancelled waiter never starts a follow-up round**; waiters admitted during a round cascade | one round per peer; one follow-up for all demand that arrived meanwhile; a latched notification is consumed by a queued waiter | `deregister_connection` ptr-eq gate; a waiter queued while unconnected waits for the establishment |
| W3 | Reconciliation waiters (`hub.rs:80, 984-1000, 2071-2097`) | `(captured head, Sender)` | `WaitForKeyhiveReconciliation`, `GroupPartWorkerSettled` | watermark reaches the capture | none | | |
| W4 | Quiescence waiters and probe (`hub.rs:98, 595-723`) | probe with activity generation | `WaitForQuiescence{freeze}`, fences, `TrackedWorkDone` | nothing pending | receiver drop | one probe | |
| W5 | Per-document fence (`doc_worker.rs:2287-2311`) | | `DocWorkerMsg::Fence` | fragment queue empty | | | |
| W6 | Readiness (`usable` watch, `doc_worker.rs:701-715`) | `bool` | after every message | `Live`/`Transient` | receiver drop | `watch` | |
| W7 | Materialization retry latch (`hub.rs:143-153, 2113-2190`) | `NoRetry`/`InFlight(seq)`/`Requested` | keyhive completions, admissions | a walk's completion, re-verified if the head moved | | latched | |
| W8 | Frozen command buffer, test holds (`hub.rs:103-107, 3697-3720`) | | | `Unfreeze` | | | |
| W9 | `apply_sync_session` reply (`doc_worker.rs:1402-1520, 1797-1914`) | reply in a mailbox message | | `report_sync_outcome` | | | an error also fails the worker |

Of these, W1 and W2 are the requirements. W3-W5 and W8 are justified away (accounting A13, A14; **W4, W5 and W8 were test helpers**, the operator says: they checked after a stress that nothing unneeded still ran, and the stress harness may re-add an equivalent if it needs the check). W6 and W7 exist in other shapes (accounting C10, D1).

## 2. Mapping onto big_hive

### 2.1 What already exists, and does most of the work

- A pull of one tree from one peer is `SubductionPull::pull` (`sync/pull.rs:92-120`, `Subduction::sync_with_peer(&session, tree, false, CallTimeout::Default)`). It stores through `SedimentreeStore`, which in **one transaction** writes the commits and fragments, minimizes, bumps the tree's `rev`, and writes the tree object's payload (the sedimentree heads) into the part store (`sync.rs` "What peers replay" and "The content side"). Group-part membership is already written in the keyhive transaction (ADR 064 §4). So when the pull returns, the content is stored **and projected**; there is nothing transactional left to wait for.
- What is *not* transactional is the Document applying that content and publishing its frontier. It is owed by the Hub's durable catch-up, and the Hub already knows when it is done: `Running::settled()` (a status that describes the machine after everything sent: `status.consumed == sent`, nothing held), `Status.catching_up` and `Status.parked` (`hub.rs` `Status`, `Hub::availability`, `hub/availability.rs:32`, `check_pursuit`, `hub.rs:1287`).
- The driver already has a waiter for exactly this: `HubHandle::ready(doc)` pushes `(doc, reply)` on `Driver.ready` and `settle_ready` answers it when `Hub::availability` is `Ready` and the tree holds readable content, with `reply.is_canceled()` handling a dropped caller and `Draining` on drain (`hub/driver.rs:597-606, 850-860, 1023-1050`). It never ends for pending, parked or missing documents ("a caller that gives up waits with its own timeout").
- The driver already turns storage facts into the Hub's knowledge: `epoch_moves` reads frontier revision, then tree revision, then readability, and gives the Hub an `EpochMove` per document (`hub/driver.rs:~1050-1075`), which `Hub::epoch_moved` forwards to the Document as a `Notice{tree, readable}` and uses to queue or leave catch-up (`hub.rs:834`).

### 2.2 What "applied" still has to wait for, and is the Document's frontier report enough?

After a pull returns, three things are true or not, and all are already observable:

1. **Did the Hub learn of the new tree revision, and did the Document consume the notice?** Not necessarily yet: the feed row arrives asynchronously. If a caller asked `availability` straight after the pull it could read `Ready` from a status that predates the pull. The fix is not a new machine: the driver reads the tree as `epoch_moves` does (frontier before tree) and hands the Hub the resulting `EpochMove` **before** judging. The Hub's `epoch_moved` notices the Document with `tree = target` (held by the window, so `settled()` is false until it is consumed) and queues catch-up if the document is readable and stale.
2. **Has the Document applied through that revision?** After the notice is consumed, `Status.catching_up == false` *is* "applied through everything I was told", because the Document derives `catching_up` from `known_rev > frontier_rev`, `Behind`, `Applying`, a stale or publishing frontier (`document/pump.rs:63-80`). The frontier is only published once content is applied and never for a blocked document ("a frontier for half a document would stop the Hub from finding it stale", `document.rs` "Frontier publication"), so `frontier_rev >= target` implies applied. Therefore **the Document's existing frontier/status report is enough**: no new `applied` field in `Status`, no new Hub state. (An `applied: Rev` field would only let the sim check the receipt against its oracle; the oracle already holds `frontier_rev` per document, so it is not needed.)
3. **Is it applied, blocked or unreadable?** `Availability` already says: `Ready` (applied, nothing owed), `Parked` (stored but blocked on keys: `Status.parked`), `Pending` (still catching up), `Missing` (nothing this node can read: the document is unreadable here). Map to the receipt: `Ready` -> `Applied`, `Parked` -> `Pending`, `Missing` -> `Stored`.

So the doc case of `sync_doc_with_peer` is: **pull, then one existing-style driver wait** that, like `ready`, is a list of `(doc, reply)` in the driver; unlike `ready` it resolves on the first *settled* availability (any of Ready, Parked, Missing) after the move was delivered, instead of waiting only for Ready. It is `ready` with a different resolution predicate and a preceding `EpochMove`, not a second pipeline.

**Stored against Applied.** Old `Ready`: a live worker merged the content. Old `Stored`: persisted, but nobody holds the document so no worker materialised it. In big_hive a readable document is always caught up whether or not a handle exists, so `Applied` is the receipt of every readable document and is *stronger* than old `Ready` for a handle-less one (the Document applied it and published the frontier). `Stored` narrows to "content is here and this node cannot read it" (a relay, or a grant not yet arrived; when it flips readable the Hub applies it). `Pending` is "stored but blocked on keys". It carries a count in v1 (`Status` is `Copy` and has `parked: bool`); carrying the refs is an open question.

**`WorkerUnavailable`.** Its cause (a closed mailbox, a stopping worker) cannot occur: there is no mailbox to close, and the settled wait is only answered by a status of the current machine (`settled()` is false until the new generation reports). What remains: drain (`settle_ready` already answers `Err(Draining)`) and a Document loop that ends, which is a panic by design. Recommend `SyncDocError::Draining` and deleting `WorkerUnavailable` (open question 3).

### 2.3 Lifecycle: cancellation, disconnect, restart, eviction

- **Cancellation.** The pull runs in the caller's future and the settled wait is a driver-held reply; dropping the future cancels the pull (it is cancel-safe and idempotent, like the outbox's fetch) and the driver skips a cancelled reply (`reply.is_canceled()`, as `settle_ready` does). Nothing in the Hub holds state for the caller, so a cancelled sync cannot cascade or keep a Document alive. This is the old guarantee (`DocSyncWaiterGuard`, `handle.rs:759-776`) by construction instead of by a cancel command.
- **Single flight.** None, as in the old code (one subduction call per waiter). Two syncs of one (doc, peer) pull twice; both are idempotent. (Pinned by `tier9_duplicate_concurrent_sync_converges`.) Overlap with an outbox fetch of the same tree is open question 5.
- **Disconnect mid-round.** The pull fails with a transport error or is `NotServed` (as the old subduction round did); the API maps it to `Disconnected`/`TransportError`. The wait that follows a *successful* pull is independent of the connection: the content is stored and will be applied whatever the peer does.
- **Restart of the Document machine.** The wait is answered only from a `settled()` status of the current generation, so a machine stopped and restarted in between simply reports again (`running.status` is reset at start, `stop_answered`). A stop is only granted to an evictable machine, and a document owed catch-up is `wanted` (`Pursuit::Running`, `maybe_stop`), so eviction cannot strand a wait on a document that has something to apply; a document with nothing to apply is already `Ready`.
- **Restart of the Hub (process).** Waiters are not durable; their callers are gone. Storage is: the cursor and startup scan re-find stale documents.
- **Drain.** Answers `Draining`, as `ready`.

### 2.4 Keyhive waiters (W2): the gaps that remain

`hub/rounds.rs` has the states, admitted/waiting cascade, coalescing, sticky deferral, cancel on disconnect and drain. The rows to close, with their placement (accounting "Where each gap lands"):
1. **Per-waiter cancel (A5).** `Hub::keyhive_cancelled(waiter)` removes it from `admitted` and `waiting`; no follow-up is started for it; the driver's `reconcile` gets a drop guard that sends `Input::CancelReconcile` and removes its `reconciling` entry. Law 9b.
2. **Typed resolution (A11).** `RoundEnd::{Reconciled, Failed, Cancelled(reason), PeerGone, Draining}` replaces `ok: bool`.
3. **Stuck-round report (A12).** The round's start `now` is kept in `RoundState::Active`; `next_due` includes the threshold; a one-shot `Command::RoundSlow` per round; no deadline (old policy, `hub.rs:161-175`).
4. **Superseded connections (B1).** `Peering::{Connected, Disconnected}` carry a connection id minted by the node; the Hub ignores a `Disconnected` that is not the current connection's and promotes a replacement; `Sessions` and the outbox's attach/detach follow the same gate (placement table). Overlaps P9.
5. **What `sync_keyhive_with_peer` promises (A13).** `NetRounds` ends a round when the peer's reply is ingested durably (`facade/net.rs:~455-497`). The old call also waited for the group-part projection, which is now in that transaction. The residual is that the Hub hears of the epoch moves via `Notice::EpochMoved` after the commit; promising "and the Hub has been told" needs the round to wait for the notice pump (open question 4).

## 3. The public API, in the facade's service shape, with the acting individual

A hive serves N identities (`serve_as`); a session is (connection, local identity) (ADR 066 §4); `Slot::node(principal)` finds the node of an identity (`facade/net.rs:585`). The caller names who acts. Old signatures: `BigRepo::sync_doc_with_peer(doc_id, peer_id) -> Result<SyncDocReceipt, SyncDocError>` (`lib.rs:712`); `BigRepoConnection::sync_doc_with_peer(doc) -> Result<(), SyncDocError>` and `_receipt` (`lib.rs:1406-1430`); `sync_keyhive_with_peer(peer) -> Res<()>` (`lib.rs:707`); runtime level `sync_doc_with_peer -> ()` and `_receipt -> receipt` (`handle.rs:399-461`).

```rust
impl<D: SqliteDb> BigHive<D> {
    /// `sync_doc_with_peer_receipt` with the receipt dropped (old semantics, `handle.rs:399`).
    pub async fn sync_doc_with_peer(
        &self, acting: Identifier, doc: DocumentId, peer: Identifier,
    ) -> Result<(), SyncDocError>;

    /// Pull the tree from the peer as `acting`, then wait until the Document has applied it,
    /// or knows it cannot: `Applied` (old `Ready`), `Stored`, `Pending(blocked)`.
    pub async fn sync_doc_with_peer_receipt(
        &self, acting: Identifier, doc: DocumentId, peer: Identifier,
    ) -> Result<SyncDocReceipt, SyncDocError>;

    /// Run a keyhive round with the peer that started after this call, and wait for it.
    pub async fn sync_keyhive_with_peer(
        &self, acting: Identifier, peer: Identifier,
    ) -> Result<(), SyncKeyhiveError>;
}
```

- **Receipt.** `SyncDocOutcome::{Applied, Stored, Pending(..)}`. `Ready` is renamed `Applied` because the meaning is now "the Document applied through the target and published its frontier"; callers that matched `Ready` break at compile time, on purpose (AGENTS: break interfaces).
- **Errors.** Keep `NotFound`, `Unauthorized`, `Policy(_)`, `TransportError`, `IoError`, `Other`; add `Draining` and `Disconnected`; drop `WorkerUnavailable`. The mapping from the pull's outcome is the old `F::sync_doc_with_peer`'s (`hub.rs:1741-1779`) and `HiveSync::fetch`'s classification (our Keyline `serving` asked *before* the pull, so a refusal we caused is `Policy` and the peer's is `Unauthorized`). That classification should be one function shared by `fetch` and this API, not a copy.
- **Acting individual.** Resolves `Slot::node(acting)` for the pull's `Session::new(peer, acting)` (as `Connections::dial` does, `facade/net.rs:~610`). The Hub's `peers` map is keyed by peer alone until P9, so until then the facade asserts the acting identity is the node the peer is connected to (`Slot::rounds(peer)` finds it) rather than silently using another. `ServingNode` gets thin wrappers that fill `acting` with `self.identity()`; they are conveniences, not shims, because a `ServingNode` *is* an identity.
- **`sync_doc_with_peer` stays**, with the old pair: the short name returns `()`, `_receipt` returns the receipt. (Old `BigRepo::sync_doc_with_peer` returned the receipt under the short name while the runtime and connection ones returned `()`; I follow the runtime. Open question 2.)
- A call for a peer that is not connected answers `Disconnected` from the pull (no session), as the old per-connection `is_closed` gate did for a stopped connection.

## 4. The pipeline: a fetch lands at "stored" (deliberate, not a gap)

> **Superseded by lane 85 phase 0 (the operator's correction).** The hive no longer uses the
> durable outbox, wants, per-provider heads (lane 80b) or P15. `PeerBackend::record` returns
> `Settle::Fetch` and the `PeerDriver` calls `PeerBackend::fetch`, which is the subduction pull;
> the part's cursor passes an item only after its fetch returned `Ok`, a failed fetch holds it
> and is retried on the driver's backoff, and a restart resumes from the cursor with the
> head-equality shortcut (in `record`, stored-based) skipping what is held. A refusal is
> classified as old `sync_obj` did (keyhive round with the provider, then our Keyline's word of
> our standing): see `sync.rs` "The notification side" and ledger 9.1a. "Stored, not applied" and
> everything below about what the landing means still holds, with "fetch returns `Ok`" for "the
> outbox lands the want", and "`sync_doc_with_peer` and the driver share the pull" for "and the
> outbox".

`HiveSync::fetch` pulls and checks `holds(union of providers' heads)`, answers `Fetched::Durable`, and the outbox lands the want. That is the right landing, for the reasons the operator gave, which I checked against the code:
- A want is "this object's content, from one of these peers" (`durable_outbox.rs` module docs, `Want`); the outbox's job ends when the content is durable (law 12). The backend's content is the payload in the part store, and the pull writes it **in the transaction** that stores the tree (`sync.rs`; `SedimentreeStore::head_payloads`).
- The other projections are transactional too: membership and access rows ride the keyhive transaction (ADR 064 §4), and the frontier is a local signal for local consumers that peers and wants never use (`sync.rs` "The frontier law"; ADR 063).
- The Document's apply is owed by the Hub's catch-up, which is durable (laws 3 and 7, startup scan). A crash between store and apply loses nothing; the refetch is a no-op.
- Gating the landing on apply would hold an outbox slot (`C`, law 8) for work the outbox does not own, and would couple `HiveSync` to the Hub, which is the hidden coupling the sans-IO split avoids.

Consequences kept from the old design's concerns:
- **The head-equality shortcut stays stored-based.** `PeerBackend::record` skips an advert whose heads we hold, by an indexed lookup of stored commits and fragment heads where "a reference is not a hold" (commit `2965dc62`). The old shortcut's extra `Materialized` condition existed because the old runtime applied in the fetch path; here, holding means the rows are stored, and the apply is the Hub's.
- **Per-provider heads (lane 80, `stack/automata-80b-wants-union`).** The want's identity records `peer=heads;peer=heads`, `holds` takes the union over the providers present, `refuse` rewrites the identity so a refused provider's heads cannot block landing from the others, and an offline provider keeps its heads (P15). Nothing here changes it.
- **`sync_doc_with_peer` and the outbox share the pull**, not a pipeline: both call `Pull::pull` through the acting node, and the API additionally waits on the Document, which the outbox never does. That is the whole difference.

The old per-backend timeout (`backend_doc_sync_timeout`, `backend.rs:142`) is gone with `sync_obj`; the pull is bounded by subduction's `CallTimeout::Default`. The API's settled wait is unbounded by design (a Document retries hydration on a backoff); callers apply their own timeout, as the old docs say (`hub.rs:161-175`).

## 5. Laws, simulation, and a model

The Hub has **no Quint model**; Quint models exist for the Document (`document/spec/document.qnt`, replayed by `document/tests/conformance.rs`), the keyhive boundary and big_automata's replay. The Hub is covered by laws in the `hub.rs` module docs, `hub/tests.rs` (`law_N_*`) and the proptest simulation `hub/sim.rs` (real Document machines, a fake world, planted bugs, a post-quiet drain check).

Because the doc case adds no Hub state, the doc-sync laws are **driver laws** plus one Hub input, not a new Hub machine:

- **D-1 A settled wait is answered exactly once** (a status, a cancel, or `Draining`). Driver law "every waiter answered once", tested like `ready`.
- **D-2 Applied means applied.** A settled wait resolved `Applied` only after the `EpochMove` it was registered behind was delivered and the Document's settled status of the current generation had `!catching_up`; the sim checks `world.frontier_rev >= target` for the document at that moment.
- **D-3 Pending means blocked; Stored means unreadable here.** `Pending` only for a settled `parked` status, `Stored` only for a document the driver read as unreadable.
- **D-4 A dropped caller changes nothing.** No Hub state exists for it; a cancelled wait is skipped.
- **D-5 Drain answers every wait** (extends law 10; `settle_ready` already does).

Keyhive waiters: law 9 gains **9b, a cancelled waiter never starts or keeps a follow-up round**, and typed resolution; the planted bug `CascadeCancelled` is caught by a sim case like `planted_lost_waiters_are_caught` (`hub/sim/cases.rs:109`). The stuck-round report is checked as "at most one per round". Superseded connections add **a stale connection's loss changes nothing** and a sim op `Reconnect`.

A Quint model: not recommended for the doc case (nothing to model). If one is written, it should be for the keyhive waiters and connection replacement together (rounds, cascade, cancel, `Deferred`, `conn` ids), in the Document's arrangement (`document/spec/README.md`: TLC graphs replayed by a `conformance.rs`). Open question 6.

## 6. Phased plan (each commit leaves the suite green)

Each phase: tests first where possible, then the change; `cargo clippy -p big_hive --all-targets --all-features` and the narrow nextest filter; `cargo x guardrails api --all --check` where public API moves. D3 and D4 are another lane's and not in this plan; the doc-sync e2e for content written concurrently with a grant needs them to pass.

1. **Rounds: cancel and typed resolution** (A5, A11): `Hub::keyhive_cancelled`, `RoundEnd`, `reconcile` drop guard, law 9b, plant, sim op.
2. **Round observability** (A12): `RoundSlow`, once per round.
3. **Driver: the settled wait.** `HubHandle::settled(doc)` and `Input::Settled`, resolving on the first settled availability after the `EpochMove`; laws D-1 to D-5; e2e with a held hydration (`hub/driver_faults.rs`) showing the wait does not answer before the Document applies.
4. **Shared pull classification.** Factor the `serving` + `NotServed` classification out of `HiveSync::fetch` into one function used by `fetch` and the API (no behaviour change; the existing sync tests pin it).
5. **Facade API.** `BigHive::sync_doc_with_peer`, `_receipt`, `sync_keyhive_with_peer`, `SyncDocOutcome::Applied`, the error enum; port the old tests: duplicate concurrent syncs, closed connection, interrupted retry, unauthorized and missing, "receipt follows apply" with a held Document (replaces the dropped-apply test: its cause no longer exists).
6. **Superseded connections and per-connection close** (B1, B3): connection id on `Peering`, the Hub's stale-loss gate and promotion, outbox detach, `ServingNode` close; port the `tier5_conn_*` tests. Coordinates with P9's lane; may need to come first.
7. **Reconcile on a local refusal** (E17), if the operator wants it: a `Documents` method the facade implements with `keyhive_changed`.
8. **Optional:** a Quint model of rounds and connection replacement.

## 7. Open questions for the operator (reported, not decided)

Answered since the first draft: wants gate on apply (no); head-equality shortcut (stored-based); freeze and hold (test helpers); the cause of D4 (our API choice, fixed elsewhere).

1. **`WorkerUnavailable`.** Its cause cannot occur. Delete it and add `Draining` and `Disconnected`, or keep the name for "the Hub is going away"?
2. **Names.** `()` for `sync_doc_with_peer`, receipt for `_receipt`, on `BigHive` with an explicit `acting: Identifier` plus thin `ServingNode` wrappers. Confirm.
3. **`Pending` payload.** A count, or the blocked refs (needs a driver read of `Document::missing()`)? Old receipts carried `MaterializationBlocker`s.
4. **What does `sync_keyhive_with_peer` promise?** "Ingested durably" (what `NetRounds` gives) or "and the Hub has been told of the epoch moves" (the old "applied and projected"), which needs the round to wait for the notice pump.
5. **Overlapping pulls.** The API and the outbox may pull one tree from one peer at once. I did not read how subduction treats overlapping `sync_with_peer` of one tree; if it is unsafe or wasteful the API could record a heads-less want and await its landing (the shortcut's "always a pull" case), at the cost of per-version bookkeeping.
6. **Superseded connections.** Confirm the Hub key `(identity, peer, connection)` and that P9's lane owns the Hub change with this lane adding the rest after it. Is `ServingNode::close_connection(peer)` wanted?
7. **Quint.** A model of the keyhive waiters and connection replacement, or leave the Hub to its proptest simulation?
8. **Demand-driven keyhive round on a local refusal** (E17): add it, or accept connect-time and notification rounds plus backoff?
