# big_hive: sync waiters (doc-sync, keyhive, and the apply gate of the pipeline)

Status: Design (phase 1, read only). Nothing was built or run. Read from the code at `620ef81e`; line numbers are of that tree.
Owner: lane 83.
Companion: `big-hive-hub-accounting.md` has the full old-Hub-against-new-Hub table, the list of dropped-unjustified rows and the per-machine detail with citations. Read its summary table first; this document is the design that closes rows A1-A5, A11, A12, D3 and D4 and the open questions at the end.

## 0. The gap in one paragraph

Old big_repo answered "has this sync completed successfully, and been applied?" with waiters in the Hub. A caller's doc sync (`sync_doc_with_peer[_receipt]`) resolved with a receipt from a doc-worker reconsider that was ordered after the round's own content apply; the keyhive rounds had per-peer waiters with admitted-set cascade; and the notification pipeline sat on top: big_sync's per-object task called `BigRepoSyncBackend::sync_obj`, which awaited `sync_doc_with_peer_receipt` (`src/big_repo/backend.rs:142-250`), so **a fetch was done only when its content was applied to the live document**. big_hive ported the keyhive rounds (`hub/rounds.rs`) and nothing else: `HiveSync::fetch` returns `Durable` as soon as `holds` says the heads are *stored* (`src/big_hive/sync/backend.rs`, `fetch`), and the facade has none of the three calls.

What is *not* lost is durability of the apply. The Hub owes every readable stale document a catch-up (law 3), its feed cursor is durable and a restart re-finds stale documents by a query (law 7, driver "Startup"). So an unapplied-but-stored tree is never forgotten. What is lost is the **observable, awaitable fact** "applied", which callers (the old API, tests, the pipeline's "this want is finished") relied on.

## 1. Inventory of the old waiter machines

Citations are `src/big_repo/runtime2/` unless a path is given. Details, including every `file:line` of the behaviours below, are in the accounting doc, section A and the table rows A1-A14.

| # | Waiter machine | State | Inputs | Resolved by | Cancel and cascade | Coalescing / single-flight | Connection and worker lifecycle |
|---|---|---|---|---|---|---|---|
| W1 | **Doc-sync waiter** (`pending_doc_syncs`, `hub.rs:90-96, 253-259`) | `Pending` -> removed | `SyncDocWithPeer{doc, peer, waiter_id}` (`:906`), `DocSyncRoundDone`/`DocSyncFailed` events (`:1993-2034`), `CancelDocSyncWaiter` (`:1001`) | success: a worker reconsider routed after the round's content (`Ready`/`Stored`/`Pending`/`NotFound`); failure: `NotFound`, `Unauthorized`, `Policy`, `TransportError`, `IoError`, `Other`, `WorkerUnavailable` | cancel removes the waiter; the round keeps running and its completion is a no-op. Nothing cascades | none: one subduction call per waiter, the waiter id is the request nonce, so concurrent syncs of one (doc, peer) never confuse each other | no link to a connection (a disconnect is a transport error). Worker evicted: blocked by the internal lease the apply message carries. Worker stopping: send fails, waiter gets `WorkerUnavailable`, and a dropped *content* apply also fails all waiters of (doc, peer) |
| W2 | **Keyhive sync waiters per peer** (`keyhive_waiters` + `active_keyhive_syncs`, `hub.rs:69-77, 214-251`) | per peer: no round / round `Active` (with `admitted_ids`) / `Deferred` (`pending_admission_seq`); per waiter: admitted or queued | `SyncKeyhiveWithPeer`, `KeyhiveSyncDone{admitted_seq}`, `KeyhiveSyncFailed`, `KeyhiveAdmissionAdvanced`, `ConnEstablished/Lost`, `CancelKeyhiveSyncWaiter` | `Ok` when its round completes and `admitted_head >= admitted_seq`; `Err` on round failure (all waiters of the peer), on connection loss (`KeyhiveSyncCancelled{reason}`) | cancel removes the id (O(1) by `ids`); **a cancelled waiter never starts a follow-up round**. Waiters admitted during a round cascade to the next | one round per peer; one follow-up for all demand that arrived meanwhile; a latched change notification is consumed by a queued waiter (`coalesce_keyhive_demand`) | `deregister_connection` ptr-eq gate: a superseded connection's teardown touches nothing; a waiter queued while unconnected waits for the establishment |
| W3 | **Reconciliation waiters** (`keyhive_reconciliation_waiters`, `hub.rs:80, 984-1000, 2071-2097`) | `(captured admitted_head, Sender)` | `WaitForKeyhiveReconciliation`, `GroupPartWorkerSettled{seq}` | when `group_part_settled_seq >= captured` | none (caller drops) | none | none |
| W4 | **Quiescence waiters** (`quiescence_waiters`, `hub.rs:98, 595-723`) | probe with activity generation, per-doc fences, required settle seq | `WaitForQuiescence{freeze}`, fences, `TrackedWorkDone`, every activity | probe resolves when nothing is pending; activity restarts it | caller timeout drops the receiver | one probe, many waiters | evicted docs are removed from the probe (`:3355-3359`) |
| W5 | **Per-document fence** (`doc_worker.rs:2287-2311`) | `quiescence_waiters` in the worker | `DocWorkerMsg::Fence` | when the fragment-request queue is empty | none | | |
| W6 | **Readiness** (`usable` watch, `doc_worker.rs:701-715`; `interest.rs:30-45`) | `bool` watch per worker | `publish_usable` after every message | `Live`/`Transient` | receiver drop | broadcast by `watch` | worker replaced: a new watch |
| W7 | **Materialization retry latch** (`hub.rs:143-153, 2113-2190`) | `NoRetry`, `InFlight(seq)`, `Requested` latch | keyhive completions, admissions, CGKA ops, delegations | a walk's completion; re-verified if `admitted_head` moved | | a request during a walk is latched and re-issued | removed on worker stop (`:3353-3358`) |
| W8 | **Frozen command buffer** (`hub.rs:103-107, 3697-3720`) and test holds | | | `Unfreeze` | | | |
| W9 | **`apply_sync_session` reply** (`doc_worker.rs:1402-1520, 1797-1914`) | the waiter's reply travelling in a mailbox message | | `report_sync_outcome` / `finish_sync_outcome` | dropped reply is benign (`warn_loc`) | | an error also fails the worker |

W1 and W2 are the machines the operator named; W3-W9 are the "lot of other things [that] have waiters". Of these only W1, W2 and (as a policy of the pipeline) the apply gate of W1 survive as requirements; W3-W5, W8 are justified away (accounting A13, A14); W6 and W7 exist in other shapes (accounting C10, D1).

## 2. Mapping onto big_hive

### 2.1 What exists

- **Hub** (`hub.rs`, sans-IO; inputs are methods, outputs are `Command`s from `flush`): document lifetime (`Run`), catch-up (`Pursuit`), the feed cursor, **keyhive rounds** (`hub/rounds.rs`), `Interest` and `Sessions`, draining. The Hub *already knows how to tell that a Document applied what it was told*: `Running::settled()` is true only when the Document's latest `Status` describes the machine after everything sent (`status.consumed == sent`, nothing held), and `Hub::availability` (`hub/availability.rs:32`) and `check_pursuit` (`hub.rs:1287`) use exactly that to decide "nothing left to catch up" (`status.catching_up == false`) or "parked" (`status.parked`).
- **Document** reports `Status { consumed, catching_up, parked, evictable }` (`hub.rs`, `Status`; built in `document/driver.rs:572-582`). `catching_up` is "a readable document with remote content or a frontier still to bring up to date" (`document/pump.rs:63-80`), `parked` means content with no key (`missing()` non-empty, for `Parked` and `Blocked`). Its machine has `known_rev`, `applied_rev` (`Live`), `frontier_rev` (`document.rs` law 5: `frontier_rev <= applied_rev <= known_rev`). The Hub never sees `applied_rev`.
- **Driver** (`hub/driver.rs`): `HubHandle::reconcile(peer) -> bool` (`:624`) for rounds (test-only caller), `ready(doc)`, `availability(doc)`. Waiters are driver-held `oneshot`s keyed by the Hub's `Waiter = u64` (`:850-851, 995-998, 1259-1266`).
- **Sync**: the outbox `fetch` pulls (`SubductionPull::pull`, `sync/pull.rs:92-120`, `Subduction::sync_with_peer(&session, tree, false, CallTimeout::Default)`) and checks `holds` (stored rows). There is no Hub involvement.
- **Facade**: `Slot::node(principal)` finds the node serving as an identity and `Slot::rounds(peer)` the node a peer is connected to (`facade/net.rs:585-605`); nodes are per identity (`serve_as`, ADR 066).

### 2.2 What is missing, and where it belongs

1. **The doc-sync waiter machine belongs in the Hub**, next to `rounds.rs`, as `hub/syncs.rs`. It is policy (who is waiting for what, when it resolves, what cascades) and it needs the Hub's facts (which Documents run, their settled statuses, which peers are connected). The IO it needs (a subduction pull of one tree from one peer, and a storage read of the tree revision) are **commands and inputs**, like `StartRound`/`round_done`.
2. **Applied is a fact the Hub learns from the Document**, not a thing the Hub computes. Today the Document tells the Hub only booleans. The Document must report **how far it has applied**: add `applied: Rev` (the tree revision through which content was applied or found blocked, `Live.applied_rev`; for `Cold`/`Parked` the last known) to `Status`, beside `catching_up` and `parked`. `Status` stays `Copy`. With it a waiter's resolution is a comparison, not an inference: "resolved Applied implies `status.applied >= target`" becomes a law the sim can check against the world oracle. (Minimal alternative with no new field: register the target through a notice, then resolve on the first `settled()` status with `!catching_up`; this is `availability`'s logic and is sound, but it cannot be checked against an oracle and cannot tell "applied through T" from "nothing owed because the tree it was told of was already applied". I recommend the field.)
3. **Per-waiter cancel** and **typed resolution** for rounds too (accounting A5, A11).

### 2.3 The doc-sync waiter, step by step

Identity: a waiter is `Waiter = u64` named by the caller's driver, keyed in the Hub by `(DocId, P)` where `P` is the peer (after P9: `(Identity, P)`; see §3).

**States of one `(doc, peer)` pull** (mirrors `PeerRound`): `Idle`, `Pulling { call }`. **States of one waiter**: `Queued` (arrived while a pull is in flight, so cascades), `Admitted` (the pull in flight owns it), `Applying { target }` (the pull ended `Done`; waiting for the Document), then resolved.

Sequence for `sync_doc_with_peer(doc, peer)`:

1. Caller: `HubHandle::sync_doc(doc, peer) -> Result<Receipt, SyncError>`. The driver registers the oneshot under a fresh `Waiter` and calls `Hub::sync_wanted(doc, peer, waiter)`.
2. Hub refuses at once if `life != Open` (`Draining`) or the peer is not connected (`PeerGone`; same rule as `keyhive_wanted`, and for the same reason: `Peering::Connected` travels through the same FIFO as the call). Otherwise: if no pull is in flight for `(doc, peer)`, the waiter is `Admitted` and the Hub emits `Command::PullTree { call, doc, peer }`; if one is in flight, the waiter is `Queued` and a follow-up pull will start when the current one ends (one follow-up for everything that arrived meanwhile). A waiter must not be admitted to a pull that started before it asked, because that pull may have summarised the remote tree before the content the caller is waiting for existed: this is the same rule as `PeerRound.admitted`/`waiting`. (Old runtime2 had no coalescing and one subduction call per waiter; coalescing is a deliberate divergence that bounds work, while preserving what each waiter is promised: a pull that started after it asked.)
3. Driver executes `PullTree` through a new `Pulls<P>` trait next to `Rounds<P>` (implemented over `SubductionPull::pull`, the *same* call the outbox uses), as a pool call with an `Aborts` entry so `CancelPull` can drop it. Outcome: `Pulled::{Done, NotServed, Failed(kind), Cancelled}`. `NotServed` is `NotFound` or `Unauthorized` or `Policy` as classified by the facade (our Keyline `serving` question asked before the pull, as `HiveSync::fetch` does: a refusal when we are not allowed to ask is `Policy`, a refusal by the peer when we are is `Unauthorized`; `NotFound` when subduction says so).
4. `Hub::pull_done(call, outcome)`: `Failed`/`NotServed`/`Cancelled` resolve the admitted waiters with the error (`Cancelled` only by disconnect or drain) and start the follow-up for the queued ones only if the outcome was not a disconnect or drain; `Done` moves the admitted waiters to `Applying`.
5. **Applying.** The Hub needs the tree revision the pull produced and whether the document is readable. Those are storage facts, so the Hub asks: `Command::ReadTree { call, doc }`, answered by `Hub::tree_read(call, TreeRead { tree_rev, frontier_rev, readable })` (the driver reads the frontier revision *before* the tree revision, exactly as `epoch_moves` does, `hub/driver.rs:1065-1090`, so the pair can only err towards "older frontier"). The waiter's `target` is `tree_rev`. Because tree revisions are one monotone sequence for the hive and the pull's content was stored before the pull returned, `target >=` the revision at which the pulled commits landed; later local commits only raise it, and the Document's `applied_rev` also covers its own commits (a local commit advances `applied_rev` to its revision only when `prior_rev == applied_rev`, `document.rs` "How a local commit and remote content meet"), so `applied >= target` is the right comparison.
   - not readable: resolve `Stored` at once. Nothing will apply it (Document law 8) and nothing is owed.
   - readable and `frontier_rev >= target`: resolve `Applied` at once (already applied: this is the head-equality case).
   - otherwise the Hub treats the read as an epoch-style move for that document: `notice.tree = max(.., target)`, `notice.readable`, `ensure_running`, `want_catch_up(doc, target)`; the waiter is registered in `Doc.waiters` and **counts as demand** (`maybe_stop`'s `wanted`), so the machine is not asked to stop, and a machine already `Stopping` is replaced when its stop is answered, as for any demand (`stop_answered`, `hub.rs:1174-1214`).
6. On every `Hub::reported` for the document (after `running.status` is updated), the Hub scans that document's waiters. Each `Applying` waiter resolves when the status is `settled()` and `status.applied >= target`:
   - `status.parked` -> `Pending` (content is stored but blocked on keys; the Hub's park and wake owns it from here; holding the waiter would pin the caller on keys that may never come);
   - else -> `Applied`.
   - A Document `Hydrating` after a failed write or a restart reports `catching_up`, so a waiter simply keeps waiting; the Document retries on its own backoff (Document "Failures").
7. Resolutions leave as `Command::SyncResolved { waiter, result }`; the driver answers the oneshot (a caller that stopped waiting needs no answer, as for `RoundResolved`).

**`Stored` against `Applied` (answers the operator's question).** Old `Ready` was "the live worker merged the newly persisted state"; old `Stored` was "persisted, but no worker materialised it because nobody holds the document" (`types.rs:88-100`). In big_hive a readable document is *always* caught up whether or not a handle exists, so there is no "stored but nobody applied it" case for a readable document. `Applied` is therefore the receipt for every readable document (the Document applied the content to its live automerge and published the frontier, which is *stronger* than old `Ready` for a handle-less document). `Stored` narrows to "content is here and this node cannot read it" (a relay, or a document whose grant has not arrived, readable flips later and catch-up then applies it). `Pending` stays "stored but blocked", from `Status.parked`; it carries the number of missing refs in v1 (the `Document::missing()` set is not in `Status`); carrying the list is open question 5.

**`WorkerUnavailable`.** Its cause (a closed mailbox, a stopping worker) cannot occur: there is no mailbox to close, a Document is stopped only when evictable (law 2), and a waiter is demand so it is never evictable while one waits. What remains are two ends of the Hub's life: drain, which resolves every waiter `Draining` (as `cancel_rounds` does for round waiters), and a Document loop that ends without answering, which is a panic (the process dies, AGENTS: crash on invariant). I recommend the new error is `SyncDocError::Draining` and `WorkerUnavailable` is deleted rather than kept as a shim; flagged as open question 4 because the type is public.

**Cancellation.** `Hub::sync_cancelled(waiter)` (and `keyhive_cancelled(waiter)` for rounds) removes the waiter from whichever set holds it. Laws: a cancelled waiter is never resolved, never starts a follow-up pull or round, and does not keep a Document alive. The pull in flight is **not** aborted by a waiter's cancel (the content it brings is useful and the old Hub also let the round finish); it is aborted by disconnect and drain only. The handle's guard (`HubHandle::sync_doc`'s future) sends `Input::Cancel{waiter}` on drop, exactly like `DocSyncWaiterGuard` (`handle.rs:759-776`), `try_send(..).expect(..)` per the existing `Held::drop` convention.

**Disconnect mid-round.** `Hub::peer_disconnected` (`peers.rs:43`) already calls `drop_rounds`; it also drops pulls for the peer: `CancelPull` for the call in flight (the cancelled call still reports `Cancelled`, and the Hub swallows it as `cancelled` does for rounds), admitted and queued waiters resolve `PeerGone` (new `SyncError::Disconnected`; old behaviour was a transport error), and `Applying` waiters are **not** touched: their content is stored, the Document will apply it, and the peer is irrelevant to that half. Superseded connections need the connection identity first (accounting B1, §3 below).

**Restart of the Document machine.** A waiter is keyed to the document, not the generation. A stop that is granted while waiters exist cannot happen (they are demand). A stop that was already asked (`Stopping`) is answered `Stopped`, the Hub starts the next generation (`stop_answered`), and the waiter sees the new machine's first settled status (`running.status` is reset on start; `settled()` is false until `consumed == sent`). **Restart of the Hub (process)**: waiters are not durable, their callers are gone; wants are durable and refetch.

**Eviction.** Covered by "a waiter is demand". The law the sim must check is W-law 5 below.

### 2.4 Keyhive waiters (W2)

Already in `hub/rounds.rs`. Gaps to close, in order of importance:
1. Per-waiter cancel (accounting A5): `Hub::keyhive_cancelled(waiter)` removes it from `admitted` and `waiting`; if it was the only reason for a pending follow-up the follow-up is not started; the driver's `reconcile` gets the drop guard and removes its `reconciling` entry.
2. Typed resolution (A11): `RoundEnd::{Reconciled, Failed, Cancelled(Reason), PeerGone, Draining}` instead of `ok: bool`.
3. Stuck-round report (A12): a `Hub` timer (`next_due`) per `Active` round, a one-shot `Command::RoundSlow { peer, call, age }` (or a tracing event emitted by the driver from `Hub::rounds_older_than(now)`), once per round, and no deadline (the old policy: "an application-level deadline belongs to the caller", `hub.rs:161-175`).
4. Superseded connections (B1): rounds and pulls are keyed by `(peer, connection)`; see §3.
5. Reconciliation (A13): decide whether `sync_keyhive_with_peer` promises "ingested durably" or "and the Hub has been told". The first is what `NetRounds` gives. For the second the round's driver must wait for the notice pump to have forwarded the round's `EpochMoved` before answering `Done`. Open question 6.

## 3. The public API, in the facade's service shape, with the acting individual

big_hive's multi-individual design: a hive serves N identities (`serve_as`), each a node on its own endpoint, and a session is (connection, local identity) (ADR 066 §4; `Slot::node(principal)` finds the node of an identity). The caller therefore names **who acts**. Old signatures, for reference: `BigRepo::sync_doc_with_peer(doc_id, peer_id) -> Result<SyncDocReceipt, SyncDocError>` (`lib.rs:712`), `BigRepoConnection::sync_doc_with_peer(doc) -> Result<(), SyncDocError>` and `_receipt` (`lib.rs:1406-1430`), `BigRepo::sync_keyhive_with_peer(peer) -> Res<()>` (`lib.rs:707`); at runtime level `sync_doc_with_peer -> ()`, `_receipt -> receipt` (`handle.rs:399-461`).

```rust
impl<D: SqliteDb> BigHive<D> {
    /// Sync one document's tree with one peer and wait until the result is applied. Old
    /// `sync_doc_with_peer` semantics: Ok means the pull succeeded and the content reached the
    /// live document (or cannot be applied here: see the receipt).
    pub async fn sync_doc_with_peer(
        &self, acting: Identifier, doc: DocumentId, peer: Identifier,
    ) -> Result<(), SyncDocError>;

    /// The same with the receipt kept: `Applied` (old `Ready`), `Stored`, `Pending(blocked)`.
    pub async fn sync_doc_with_peer_receipt(
        &self, acting: Identifier, doc: DocumentId, peer: Identifier,
    ) -> Result<SyncDocReceipt, SyncDocError>;

    /// Run keyhive rounds with the peer until one that started after this call has reconciled.
    pub async fn sync_keyhive_with_peer(
        &self, acting: Identifier, peer: Identifier,
    ) -> Result<(), SyncKeyhiveError>;
}
```

- **Receipt**: `SyncDocReceipt { outcome: SyncDocOutcome }` with `SyncDocOutcome::{Applied, Stored, Pending(..)}`. `Ready` is renamed `Applied` because the meaning shifted from "a live worker merged it" to "the Document applied through the target revision and published its frontier"; old `Ready` callers that matched `Ready` break at compile time, which is the point (AGENTS: break interfaces, do not shim).
- **Errors**: keep `NotFound`, `Unauthorized`, `Policy(_)`, `TransportError`, `IoError`, `Other`; add `Draining` and `Disconnected` (§2.3); drop `WorkerUnavailable` (open question 4). The mapping from the pull's outcome to these is the one the old `F::sync_doc_with_peer` did (`hub.rs:1741-1779`), done in the facade's `Pulls` implementation.
- **Acting individual**: resolves `Slot::node(acting)` for the pull's session (`Session::new(peer, acting)`, as `Connections::dial` does, `facade/net.rs:~610`) and keys the Hub's waiter state by `(acting, peer)` once P9 lands. Until the Hub is keyed that way, the facade asserts the acting identity is the one the peer is connected to (`Slot::rounds(peer)` already finds the node a peer is on) rather than silently using another. `ServingNode` gets thin wrappers that fill `acting` with `self.identity()`, for the common single-identity caller; these are conveniences, not shims, because `ServingNode` is the type that *is* an identity.
- **`sync_doc_with_peer` stays** (operator-confirmed) with the old pair of semantics: it is the receipt call with the receipt dropped (`handle.rs:399-409`). The old `BigRepo::sync_doc_with_peer` returned the receipt under the short name; the connection and runtime ones returned `()`. I follow the runtime (`()` for the short name, `_receipt` for the receipt) and flag it (open question 3).
- **Cancel safety**: dropping the future cancels the waiter (§2.3), never the pull.
- Old connection-level fail-fast (`is_closed`) has no analogue because a `BigHive` method has no connection handle; a call for a peer that is not connected answers `Disconnected` at once from the Hub.

## 4. The pipeline: a want is done only when its content is applied

Old: big_sync's per-object task -> `sync_obj` -> head-equality shortcut -> `sync_doc_with_peer_receipt` (all receipts are success; `WorkerUnavailable` is a retry; a timeout `backend_doc_sync_timeout` is a retry) -> `ChangedObject`/`Noop` (`backend.rs:99-275`).

New, using the doc-sync machine's second half (the apply wait):

1. **The outbox keeps pulling itself.** `HiveSync::fetch` is cancel-safe and idempotent and runs against the outbox's provider choice, backoff and refusal laws (outbox laws 5-12, 16); moving the pull into the Hub would duplicate provider selection. It already ends with `holds(union of providers' heads)` true (lane 80b: `holds` takes the `peer=heads;peer=heads` identity's per-provider heads, so the union, `backend.rs` diff of `stack/automata-80b-wants-union`).
2. **New last step of `fetch`:** after `holds`, call `Documents::applied(&names)` (a new method on the trait that `HiveSync` is generic over, implemented by the facade with `HubHandle::applied(doc)`). `applied` is the Hub's apply wait *without a pull*: `Hub::apply_wanted(doc, waiter)` goes straight to §2.3 step 5 (read the tree, notice, register, resolve on `status.applied >= target`). Result `Applied`, `Stored`, `Pending` all map to `Fetched::Durable` (old: all receipts were success); `Draining` is `Err` (the outbox is stopped before the Hub drains, so it should not be reachable; reaching it is a shutdown-order bug and may panic). Because the read of the tree revision happens **after** `holds` is true, `target` covers every head of the union.
3. **Why this keeps the laws.** The await is part of the cancellable network phase of the fetch: a want superseded or withdrawn mid-wait drops the future, the guard cancels the waiter (law "a cancelled waiter does not keep a document alive"), and landing (outbox law 13) is never cancelled. A new version of the want (a changed identity) restarts the fetch, which re-reads and re-waits. A `Pending` does not hold an outbox slot: a document parked on keys lands its want and the Hub's park and wake owns the rest; otherwise `C` slots would be pinned by documents waiting on keys that may never come (the old code resolved `Pending` as success for the same reason).
4. **The head-equality shortcut.** Old required the local doc to be `Materialized` (`backend.rs:121-140`) because equal *advertised* heads proved only logical convergence: "a partially materialized sedimentree can still be missing the blobs needed to reconstruct those heads". New `PeerBackend::record` skips an advert whose heads we **hold**, where holding is an indexed lookup of stored commits and fragment heads, and "a reference is not a hold" (commit `2965dc62`), so partial storage is not mistaken for convergence. I recommend **keeping the shortcut stored-based, not applied-based**: for a document whose heads are held but unapplied, the apply is already owed by the Hub's durable catch-up (laws 3 and 7), so dropping the advert loses nothing; recording a want just to wait for the apply would put a per-advert row in the outbox for work the Hub already owns. The apply gate belongs in `fetch` only, where a pull happened. (If the operator wants "no want is finished until applied" to hold for adverts of held heads too, the shortcut returns `Settle::Done` only when `frontier_rev >= tree_rev` for a readable document and records a want otherwise; open question 2.)
5. **Per-provider heads (lane 80, `stack/automata-80b-wants-union`).** The want's identity records `peer=heads;peer=heads`; what a fetch must leave held is the union over the providers present; `refuse` rewrites the identity (new version) so a refused provider's heads cannot block landing from the others; an offline provider keeps its heads (P15). The apply wait composes without change: it is entered only after `holds(union)` passes, its target is the tree revision read then, and a rewritten identity cancels the fetch (and so the waiter) and restarts. What it does **not** cover: a provider that is offline forever keeps the want from landing, by design (P15), and this is orthogonal to the apply gate.
6. **Timeouts.** The old per-backend timeout (`backend_doc_sync_timeout`) is gone with `sync_obj`; the pull is bounded by subduction's `CallTimeout::Default`. The apply wait is unbounded by design (a Document retries hydration on a backoff), so the only bounds are the caller's and the outbox's cancellation. A stuck apply must be *visible*: the same slow-waiter report as A12, keyed on the waiter's age.
7. **What the apply gate buys.** `Landed` implies applied or parked-or-unreadable, so "outbox quiet" means "everything fetched has been applied", which the old `wait_for_quiescence` + `sync_obj` pair gave the stress and convergence tests, and which big_hive's e2e and stress lanes need as their public condition (ADR 064 §9: "public conditions replace" the quiescence seams). Whether the gate should exist for wants at all, given the durable catch-up, is open question 1.

**Related D3/D4 (not waiter code, but the waiter exposes them).** An apply wait on a document that is parked with the key arriving in a *descendant* would resolve `Pending` (correct) and the document would stay blocked forever (D3: `tree_changed` does not wake `Parked`; D4: no causal decrypt). The accounting records both; the fix is Phase 4 and 11 below, and the waiters' e2e tests need them to pass for concurrent-with-grant content.

## 5. Laws, simulation, and a model

The Hub has **no Quint model**; Quint models exist for the Document (`document/spec/document.qnt`, replayed by `document/tests/conformance.rs`), the keyhive boundary and big_automata's replay. The Hub is covered by laws in `hub.rs` module docs, `hub/tests.rs` (`law_N_*`), and the proptest simulation `hub/sim.rs` with real Document machines, a fake world, planted bugs (`Plant`) and a post-quiet drain check.

### 5.1 Laws (numbered after the existing 13)

Doc-sync waiters:
- **14. A waiter resolves exactly once** (any outcome, including cancel-by-drain). Never twice, never zero times by the end of a quiet drain.
- **15. An admitted waiter resolves with its pull.** Its result is the pull's outcome, or (on `Done`) the Document's. A waiter queued after a pull started is never resolved by that pull (it cascades).
- **16. A cancelled waiter never cascades.** After `sync_cancelled(w)`, no `PullTree` and no `StartRound` exists whose only reason was `w`, and `w` is never answered.
- **17. Applied means applied.** A waiter resolved `Applied` had, at resolution, a settled status of the current generation with `applied >= target` and `!parked`; the sim checks it against the world's committed revisions.
- **18. Pending means blocked, Stored means unreadable.** `Pending` only for a settled `parked` status, `Stored` only for a document the tree read said was not readable.
- **19. A waiter is demand.** The Hub never asks to stop a document that has an `Applying` waiter; a stop in flight is replaced by a new machine and the waiter survives it.
- **20. Disconnect and drain.** `peer_disconnected` resolves the peer's admitted and queued waiters and cancels the pull; it leaves `Applying` waiters alone. Drain resolves all, and `Drained` is not sent while a pull is out (extends law 10).
- **21. Single flight and window.** At most one pull per `(doc, peer)`; the pulls in flight toward the driver are bounded by a `Config::pulls` window (as `catch_up` bounds catch-up).

Keyhive waiters: law 9 gains **9b: a cancelled keyhive waiter never starts or keeps a follow-up round**, and typed resolution.

Pipeline:
- **22. A want lands only after apply.** In the e2e with a held Document (fault-driver hold of hydration, `hub/driver_faults.rs`), the want row exists until the Document reports applied through the target, and the want is gone afterwards; a `Pending` lands without holding.
- **23. Applied is durable by other means.** After a crash between store and apply, a restart applies without the want (existing law 7 + startup scan), and the refetch is a no-op.

### 5.2 Simulation

Extend `hub/sim`: ops `SyncWanted(doc, peer, waiter?)`, `PullDone(pick, outcome)`, `TreeRead` delivery, `CancelWaiter(pick)`, and the existing `Disconnect`/`Drain`/`Restart`; the Documents are real, so statuses and `applied` come from the real machine, and checks 14-21 go in `checks.rs` against the world oracle (`world.committed`). Plants, each with a `planted_*_is_caught` case like `planted_lost_waiters_are_caught` (`hub/sim/cases.rs:109`): `ResolveOnPull` (resolve at pull `Done` without waiting for apply, law 17), `ResolveTwice` (law 14), `CascadeCancelled` (law 16), `StopWithWaiter` (law 19), `AdmitLate` (admit a queued waiter to a running pull, law 15), `DrainEarlyPulls` (law 20). Post-quiet check: every waiter resolved, no pull out.

### 5.3 A Quint model

Recommended but optional, in the Document's arrangement: `hub/spec/waiters.qnt` modelling one `(doc, peer)` pull + waiters (`Queued`, `Admitted`, `Applying`), the cancel input, the Document abstracted to `applied` / `parked` / `readable` / generation changes, peer connect and disconnect, and drain. Invariants are laws 14-20; liveness: "every waiter not cancelled eventually resolves when the peer stays connected, the Document is fair and keys eventually arrive". TLC exports the reachable graph for `conformance.rs` to replay against the real `Hub` (the arrangement in `document/spec/README.md`). The rounds waiters (law 9, 9b) go in the same model because the cascade and cancel logic is the same shape and they have no Quint coverage today.

## 6. A phased plan (each commit leaves the suite green)

Each phase: tests first where it can be (laws with planted bugs, sim cases), then the change; `cargo clippy -p big_hive --all-targets --all-features` and the narrow nextest filter for the phase; `cargo x guardrails api --all --check` where public API moves.

1. **Rounds: cancel and typed resolution.** `Hub::keyhive_cancelled`, `RoundEnd`, `reconcile` drop guard, law 9b, planted `CascadeCancelled`, sim op. (Closes A5 for rounds and A11.)
2. **Round observability.** `rounds_older_than`/slow report once per round, no deadline. (A12.)
3. **`Status.applied`.** The Document reports `applied: Rev`; the Hub stores it; sim check "status.applied <= tree and >= frontier" (Document law 5, now visible to the Hub). No behaviour change.
4. **Document: `tree_changed` wakes `Parked` (and `Hydrating` reads again if it began before the rev).** Update `document.qnt` and regenerate its conformance graphs (`python3 document.py regen`), sim case "content arrives while parked". (D3; lane 81's B1, half.)
5. **Hub: apply wait.** `Hub::apply_wanted`, `Doc.waiters`, `Command::ReadTree`/`SyncResolved`, laws 14, 17-19, plants, sim. Pure machine, no driver yet.
6. **Driver: apply wait.** `HubHandle::applied(doc)`, `Input::Apply`, cancel guard, `ReadTree` execution; e2e on the real driver with held hydration.
7. **Hub + driver: pull.** `Command::PullTree`, `Pulls<P>` trait, `Hub::sync_wanted`, `pull_done`, laws 15, 16, 20, 21, plants, sim; facade implements `Pulls` over `SubductionPull`.
8. **Facade API.** `BigHive::sync_doc_with_peer`, `_receipt`, `sync_keyhive_with_peer`, `SyncDocOutcome::Applied`, error enum; port the old tests (§1 test list: dropped-apply becomes "stopped Document", duplicate concurrent syncs, closed connection, interrupted retry, unauthorized/missing, receipt-follows-apply with a held Document).
9. **Pipeline.** `Documents::applied`, `HiveSync::fetch` awaits it, laws 22 and 23, e2e through the outbox. Updates `sync.rs` module docs ("what the fetch answers") in the same commit (AGENTS: state the mechanism at the site).
10. **Connection identity.** `Peering::Connected{conn}`, rounds and pulls keyed by `(identity, peer, conn)`, replacement promotion, per-connection close on `ServingNode`; port the `tier5_conn_*` tests. Coordinates with P9's lane; may need to precede 7-8 if P9 lands first.
11. **Causal decrypt.** `keyhive_driver/hive.rs` `decrypt` uses causal decrypt with the ciphertext set; descendants first; blocker classification as old `native.rs:1150-1215`; test: change written concurrently with a grant (GAP4) opens through a descendant. (D4; lane 81's B1, other half.) Keyhive-fork work if `try_causal_decrypt_content` needs a store the driver does not have; per AGENTS the forks are ours to change.
12. **Quint model** (optional, 5.3) and conformance.

Phases 1-4 and 11 are independent of the waiter machine and unblock lane 81; 5-9 are the waiter work in dependency order.

## 7. Open questions for the operator (reported, not decided)

1. **Gate wants on apply at all?** The Hub's durable catch-up already owes every readable stale document an apply (laws 3, 7), so a want that lands at "stored" loses nothing durable. Gating makes "outbox quiet implies applied" true and gives the old pipeline's ordering, at the cost of a fetch holding an outbox slot for the duration of an apply (not for `Pending`). Recommended: gate (phase 9).
2. **Head-equality shortcut: stored or applied?** I recommend stored-based as it is (§4.4). If "no want finishes before apply" must also hold for adverts of heads we hold, the shortcut must check `frontier_rev >= tree_rev`.
3. **Names.** Old `BigRepo::sync_doc_with_peer` returned the receipt; the runtime and connection ones returned `()`. I propose `()` for the short name and `_receipt` for the receipt, on `BigHive` with an explicit `acting: Identifier` plus thin `ServingNode` wrappers. Confirm.
4. **`WorkerUnavailable`.** Its cause cannot occur in big_hive. Delete it and add `Draining` and `Disconnected`, or keep it as the name of "the Hub is going away"?
5. **`Pending` payload.** `Status` is `Copy`; carry a count, or the `ContentRef` list (reading `Document::missing()` through a driver read)? Old receipts carried `MaterializationBlocker`s (missing key vs missing ciphertext).
6. **What does `sync_keyhive_with_peer` promise?** "The round's events are ingested durably" (what `NetRounds` gives) or "and the Hub has been told of the epoch moves" (the old "applied and projected"). The second needs the round to wait for the notice pump.
7. **Pull ownership.** The caller API pulls through the Hub (`PullTree` command) while the outbox pulls itself, so two pulls of one tree from one peer can overlap. Subduction's behaviour for overlapping `sync_with_peer` of one tree is not something I read; if it is unsafe or wasteful, the API should instead record a heads-less want (identity empty, "always a pull", `PeerBackend::record` comment) at high priority and await its landing, at the cost of waiter-per-version bookkeeping in the outbox.
8. **Superseded connections** (accounting B1): confirm the Hub key `(identity, peer, connection)` and that P9's lane owns the Hub change, with this lane adding the waiter keys after it.
9. **Quint.** Model only the waiters (5.3), or leave the Hub to its proptest simulation as now?
10. **Per-connection close** (accounting B3): is `ServingNode::close_connection(peer)` wanted, or is node-level shutdown the only stop?
11. **The demand-driven keyhive reconcile on a refusal** (accounting E17): add `hub.keyhive_changed(peer)` when `fetch` finds our own Keyline withholding (the "gap of ours" branch), or accept the connect-time and notification rounds plus backoff?
