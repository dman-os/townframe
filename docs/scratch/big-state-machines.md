# big_* state machine catalogue

Status: Research input (round 1 of N: big_blobs and big_cabinet). Read-only mapping from `git show`
of the refs below; nothing was built, run or committed. Items marked (inferred) were not read
directly from code.
Scope: every actor, worker, singleton task, phased ledger, retry/park loop, lease, cache that must
match disk, reconcile loop and multi-step protocol across await points in `src/big_blobs` and
`src/big_cabinet`. Other big crates (big_repo, big_sync, big_node, big_cartridges, ...) come in
later rounds. Test-only machines are skipped.
Refs: T = `origin/stack/node-108-dpath` @ f2bc1ba8b (read target). A = `origin/stack/automata-125-sim-step2`
@ 7ed247091 (format reference: `docs/scratch/big-hive-runtime-inventory.md`). W = `origin/feat/native-wflow`
@ b3b614d30 (wflow, #117; skimmed `docs/scratch/wflow-replacement-ledger.md` only).
Updated: 2026-12-01.

Conventions: [D] = durable state that must match the machine. Verdicts: SQL (plain SQL would do),
WALKER (a ConcurrentDeltaWalker + TokioKeyedScheduler would do), MACHINE (genuine machine, keep),
WFLOW (should be a wflow job), SUSPICIOUS (explained). Line numbers are in T.

## What a walker gives for free (the yardstick)

`big_sync_core/concurrent_delta_walker.rs` + `tokio_keyed_scheduler.rs`: one durable cursor per
consumer (`DeltaWalkerStateRepo`), keyed supersession (newest cursor per key wins, older acks
folded), watermark = contiguous prefix of acked cursors, a cancelled-commit repair
(`durable_pending`), crash replay from the durable prefix, bounded concurrency (budget), per-key
serialisation, `park`/`wake`/`retry` with capped backoff and `tick` deadlines. Used today by:
`big_blobs/permissions.rs`, `big_cabinet/index/datum_set.rs`, `big_node/peers/access.rs`,
`big_repo/runtime2/*_worker.rs`, and all of `daybook_core/{blobs,index}` (legacy). The scheduler
(`TokioKeyedScheduler`) is used by no new-crate worker at all; datum_set hand-rolls its parts.

---

## big_blobs

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| B1 | Blob worker loop (dirty-doc queue) | `workers.rs:311-460`, `work_queue.rs` | worker over a durable dirty/generation queue | SUSPICIOUS (hand-rolled walker; serial; head-of-line blocking) |
| B2 | Work queue ledger | `work_queue.rs:15-130`, `work_queue/sqlite/*` | ledger (`dirty`,`waiting`,`generation`) + per-source progress | WALKER (keyed ack + park) |
| B3 | Drawer poll tasks | `workers.rs:498-562` | one long-poll task per drawer | WALKER |
| B4 | Inventory poll tasks | `workers.rs:564-700` | dynamic set of long-poll tasks, one per writer doc | WALKER |
| B5 | Materialization wake reader | `workers.rs:326-340`, `:430-447` | reader branch inside B1 | MACHINE (but belongs to B1's parking) |
| B6 | BlobProjection | `projection.rs:76-560` | worker: cursor + parked table + routes | SUSPICIOUS (no non-test consumer) |
| B7 | Retention (inventory pins, writer effects) | `retention.rs:43-738` | ledger (effects) driven from B1's loop head | MACHINE-ish, SUSPICIOUS (flush at every loop head) |
| B8 | ByteOwnership actor + effects outbox | `ownership.rs:88-130`, `:316-440` | actor + outbox ledger | MACHINE |
| B9 | PairRoots / virtual pairs + provider registry | `pair_roots.rs`, `encrypt/serve.rs:238-405` | ledger + in-memory cache that must match disk | MACHINE; SUSPICIOUS (boot cost) |
| B10 | Upload hold receipts | `ownership.rs:~240-300`, migrations 002/004/005 | ledger with expiry (`released`, `held_at`) | SQL (+ B7 trigger) |
| B11 | Admission actor | `admission/coordinator.rs:15-60` | actor serialising closures over SQL | SQL (a tx per op) |
| B12 | Admission pair ledger | `admission.rs:30-70`, `:415-561`, `admission/sqlite/*` | ledger (`dirty`,`generation`,`attempt`,`bytes`) | MACHINE |
| B13 | Mirror runtime (fetch scheduler) | `admission/runtime.rs:218-267` | singleton loop, FuturesUnordered(8) | MACHINE; SUSPICIOUS (per-pair IO, polling `dirty()`) |
| B14 | Pair publish protocol | `admission/project.rs:30-110`, `admission.rs:415` | multi-step across await points | MACHINE |
| B15 | Drawer discovery (reach/claims) | `admission/discovery.rs`, `runtime/observe.rs:17-110` | worker + SQL graph recompute | SUSPICIOUS (full recompute per observation) |
| B16 | Discovery input reader | `admission/runtime/observe.rs:~128-160` | reader over datum_set frontier | WALKER |
| B17 | Permissions ingress | `permissions.rs:77-150` | walker, serial | MACHINE (walker used right, but see S-5) |
| B18 | Subscription driver | `admission/runtime/subscriptions.rs:8-68` | watch-driven diff loop | MACHINE (small) |
| B19 | Availability feed + `local()` waiter | `service.rs:~313`, `service/mount.rs:~213-250` | keyed frontier + per-call tail | MACHINE (small) |
| B20 | Mount `follow` tasks | `service/mount.rs:~280-300` | one task per live handle | MACHINE (small) |
| B21 | Encrypt pass / provider restore | `encrypt/store.rs`, `encrypt/serve.rs:~350-390` | one-shots with crash windows | see B9 |
| B22 | Download (`DownloadPeers::fetch`) | `sync.rs:19-70` | one-shot, no retry of its own | see B12 |

### B1 + B2: blob worker loop and work queue (`workers.rs`, `work_queue.rs`)

- Wakes: `queue.changed` Notify; `availability` frontier read (`:422-430`); `materialized` AFW
  frontier read (`:431-446`); `policy` watch (`:447-452`). Inputs enter the queue only via
  `WorkQueue::ingest`/`enqueue`/`wake_materialized`/`rearm` (`work_queue.rs:33-130`).
- Single task, strictly serial: one document at a time. Per document, in order (`:343-420`):
  `retention.flush()` -> `queue.next()` -> `enqueue_root_members` (drawer observe) -> inventory-or-doc
  branch -> `ReadDatums(datums: None)` of the whole doc -> `adapter.reconcile` (may run the full §11
  encrypt pass, `documents.rs:232`, `create` at `:445`) -> `retention.replace` -> `poll_writer_documents`
  -> second `retention.flush()` -> `mirrors.reconcile` -> `roots.unresolved()` scan + `resolve_pair` ->
  `queue.finish(doc, generation, waiting)`.
- States per doc [D `big_blobs_work`]: clean / dirty(generation g) / waiting. Hidden transitions:
  `finish` only settles if `generation` still matches (a concurrent `enqueue` bumps it); `rearm()` bumps
  `generation` WITHOUT setting `dirty` (`work_queue/sqlite/queries/rearm.sql`), so it only invalidates
  an in-flight `finish`; `rearm_waiting` (availability) and `wake_materialized` do re-dirty.
- Parking: `waiting=1` is "could not read / deferred"; woken by availability, materialization or the
  poll tasks, never by a timer or a retry budget. A `DocsError::Denied` read parks and keeps all
  retention rows (`:372-380`).
- Crash: queue and progress rows are durable; a crash mid-doc leaves `dirty=1`, redone from scratch.
  `boot` re-enqueues every drawer and every pair-root `claimed_by` document (`:166-172`). Repairs are
  idempotence of `reconcile` (`install_with_provenance` is deterministic in (key, plaintext)).
- Across awaits: docs RPC reads and writes, `install_with_provenance` (a full sequential plaintext
  read + encrypt + outboard, minutes for big media), keyhive `can_write`, `observe_metadata`, SQL.
- Verdict: SUSPICIOUS / WALKER. The queue is a hand-built walker: `dirty+generation` is the keyed
  supersession, `big_blobs_progress` is the cursor, the `waiting` flag is `park`. It lacks concurrency
  and a budget (see S-1), orders by `doc_id` rather than arrival (`next.sql`), and has no retry/backoff
  (a transient `Err` returns out of the loop and `.unwrap()`s, taking the process down; parking exists
  only for the enumerated "not ready" errors).
- Open: `rearm()` as used for policy change (`:449`) and at boot (`:166`) does not re-dirty clean or
  waiting rows. Intended (it only fences in-flight work) or a latent bug (a policy change would not wake
  a doc parked as `Denied`)? Only the `permissions` path re-enqueues the changed doc.

### B3 + B4 + B5: poll tasks and the wake readers

- `poll_drawer` (`:498`): one task per configured drawer (4 at boot), `PollDatums{hold_ms: 5000}` loop,
  cursor `poll:<drawer>` in `big_blobs_progress` advanced with `ingest` in one tx. Crash: resumes from
  the durable cursor. Verdict: WALKER (this is a keyed delta stream; polling is the transport the
  walker avoids).
- `poll_document` (`:564`): one task per writer document (inventory), created lazily from SQL
  (`poll_writer_documents`, `:657`) and tracked only by the in-memory `polled` set (lost on restart,
  rebuilt by the first call at `:330`). Denied/NotFound/Pending parks on the `policy` watch (`:602`),
  i.e. wakes only on a policy change. Task count unbounded (one per inventory). `affected_documents`
  (`:633`) encodes a delicate fan-out rule (a `drawerDocEntry` row names one doc, anything else
  stales the polled doc).
- B5 (`:326-340`, `:431-446`): node-wide AFW reader re-dirties parked rows when their content
  materializes (cursor `materialization`). Two things from the old walker world are reinvented here:
  datum_set parks on exactly this signal and `daybook_core/index/facet_set.rs:908-1010` parks on
  `drawer.open_materialization_reader`.

### B6: BlobProjection (`projection.rs`)

- Consumes `datum_set.open(Blob tag, cursor)`, reads each entry's datum at its heads through the docs
  RPC (`prepare`, `:310-390`), settles `routes` (+ `KeyedFrontier`) in one tx per entry (`:220-260`),
  parks unreadable entries in `big_blobs_projection_parked` (`:183-205`), and rescans ALL parked rows
  after every batch (`retry_parked(Some(through))`, `:548`) and on `rearm`.
- States per route [D routes/parked/progress]: absent / projected(rev) / parked(rev). Supersession
  checked by `superseded()` per entry (a SELECT per entry).
- Crash: progress advances only with the last entry of a revision (`Progress::Complete`), so a crash
  replays the revision; `superseded` makes replay a no-op.
- Verdict: SUSPICIOUS. (1) Its only readers (`query_digest`, `query_doc`, the `RevisionedStore` impl)
  have no non-test caller in T (`git grep` outside `big_blobs/projection*` and public-api.txt finds
  none); `workers.rs:278` only spawns `run`. Maintaining three tables for no reader. (2) If kept it is
  `datum_set` over `Blob` joined with the datum value: a column on the existing frontier entry or an
  SQL view. (3) per-entry docs RPC + tx, O(parked) rescan per batch. (4) `lib.rs:1-10` carries a
  recursion-limit workaround written for this task's `select!` nesting.

### B7: Retention (`retention.rs`)

- Not a loop of its own: `Retention::replace` (`:482`) writes `retention_*` rows and runs
  `OwnershipTransaction::reconcile` (`:107`) inside one ownership tx, then `refresh_targets` (`:212`)
  derives writer targets (`writer_effects`). `flush()` (`:700`) is driven by B1 at the TOP OF EVERY LOOP
  ITERATION plus after every doc (`workers.rs:345`, `:407`): `expire_uploads` (SQL), `flush_writers`
  (`:640`: SELECT effects; per effect: `claim_lengths` SELECT, `write_pin` = ReadDatums + WriteDatums
  `IfDocUnchanged`, 3 part-store calls, an ownership tx), then `retention_effect_digests` and per digest
  2 ownership txs + `announce`.
- Ledger states [D `writer_effects`, `retention_effects`]: effect pending -> pin written (CAS on inventory
  heads; `Conflict`/`Denied`/`Pending` returns `false` and the effect stays) -> part updated -> effect
  deleted. Crash between pin write and part update/effect delete repeats the write (idempotent: value
  compare in `write_pin`, `:582`).
- Crash/repair: effects are durable; the next `flush` retries. But a pin that cannot be written
  (`false`) has no wake source of its own: it rides B1's next iteration, which waits on the other
  sources. (inferred: a persistently denied inventory is retried on every B1 wake, no backoff.)
- Verdict: MACHINE for the effect ledger; SUSPICIOUS for placement: the pin write is the old
  pin_worker's job and the old one ran it as a keyed task per branch with the facet-delta supersession.

### B8: ByteOwnership (`ownership.rs`)

- Actor (`:88-130`, mpsc 128 of boxed closures) owning `State{sql, store, provider, roots, tags}`.
  Every mutation: SQL tx (`byte_owners`, `byte_dependencies`, `byte_pin_roots`, `byte_effects`) ->
  commit -> `apply_pending` (`:~345-405`): per effect digest, 3 SELECTs, set/delete iroh tags
  (`owned:`/`pin:`), then one more tx per digest to drop dependency/pin-root/effect rows. TempTags
  held across the tx so bytes cannot be GC'd between claim and commit.
- Outbox pattern: `byte_effects` = "tags for this digest may disagree with SQL". Boot `recover()`
  (`:~360`) re-marks EVERY digest from owners/dependencies/pin_roots as an effect (`mark_effects.sql`)
  and replays them all, so cost is O(all owned blobs) at every boot.
- Crash: between commit and tag set -> effect row survives -> replayed at boot. Between tag delete and
  row delete -> replay is idempotent. TempTags die with the process (intended).
- Verdict: MACHINE (outbox is the right shape). Flags: per-digest N+1 (`retained`,`pinned`,`managed_pin`,
  `dependencies`, `is_claimed`, tag get, tx) in `apply_pending`; the actor exists to serialise SQL txns
  that SQLite already serialises, but it also serialises tag IO and TempTag lifetime, which is real.

### B9 + B21: pair roots, virtual pairs, provider registry

- Tables [D]: `blob_pair_root(cipher_hash, doc_id, branch_path)`, `big_blobs_virtual_pairs` (key,
  encoding, source), triggers in migration 003. In-memory: `CipherBlobProvider.pairs` (RwLock map of
  `PlainPair`), which must match `virtual_pairs` + the `ct:`/`pt:` iroh tags.
- Protocol (`encrypt/serve.rs:408-470`, `register_prepared_pair`): prepare (full encrypt pass, no
  state) -> `roots.record_virtual` (tx: virtual_pairs + root + provenance) -> `prepared.install`
  (store virtual entry) -> `set_pair_tags` -> `pairs.insert`. Order is "record before root" so a crash
  after tags always has a ledger row. Resolution: B1 calls `resolve_pair` (`ownership.rs:~299`) once the
  claiming doc is no longer waiting; the boot drain is `workers.rs:166-172`.
- Boot `provider.restore` (`serve.rs:~350`, called from `service.rs:~303`) walks all virtual pairs
  and, for any whose ciphertext is not in the store, re-runs a full `prepare_virtual_encrypted` pass
  sequentially before the node serves. No bound.
- Stale text: `pair_roots.rs:1-30` still says the drain lives in `daybook_core::blobs::pin_worker`.
- Verdict: MACHINE (crash-window design is sound). Flag the boot cost and the doc comment.

### B11 + B12 + B13 + B14: admission

- B11 (`coordinator.rs`): mpsc(128) actor running boxed closures against `State`; every method of
  `Admission` is `run(|state| ...)` (a oneshot round-trip) for what are single SQL statements or
  small txns. Verdict SQL: the actor adds a hop, a closure allocation and a global serialisation point
  and replaces nothing SQLite does not already give; B14's `publish` is the one place that holds the
  actor across IO (the `effect` future), which is the actual reason it exists (inferred).
- B12 pair ledger [D `big_blobs_admission_pairs`; registry; producer/mirror claims; source
  observations]: per (inventory, digest): `dirty`, `generation`, `attempt`, `bytes`, plus derived
  `PairState{selected,writer,pinned,observed,readable,bytes,fetching}`. Transitions: any fact change ->
  `generation+1, dirty=1`; `begin_from` (`:487`) sets `attempt=generation` (fetching); `complete`
  (`:523`) -> `bytes=1,dirty=1` on success, `generation+1,dirty=1` on failure; `fail_attempt` ->
  `generation+1, attempt=NULL` and NOT dirty ("parked until facts change", no retry timer, no
  backoff, `runtime.rs:204-206`); `publish` (`:415`) = `invalidate_publish` -> effect -> `settle_publish`
  guarded by generation. Boot `recover` (`:107`) marks every pair dirty and every inventory unreadable
  (`authorization+1`), so boot re-decides the whole corpus.
- B13 (`runtime.rs:218`): singleton loop: `dirty()` (LIMIT 128, ordered by inventory, digest) -> per
  pair `project_pair` (`:133`: `refresh_authorization` = keyhive `agent_access_on` + `permissions::seed`
  = `agents_for_membered` + `set_part_members`; `state`; `local_bytes` = temp_tag + stat + 1-3 tag gets;
  maybe start a fetch, <=8 in a FuturesUnordered; `apply`). In-memory hidden state: `deferred` set of
  pairs that wanted a fetch while 8 transfers were running (not durable; recovered because boot marks
  all dirty). Wakes: `changed` Notify, transfer completion, `peers` watch (-> `rearm`).
- B14 publish (`project.rs:30-110`): inside the actor and inside the ownership actor: `local_bytes` ->
  `claim`(tags) -> if advertisable: `ensure_part`, `set_obj_payload`, `add_obj_to_parts`, `announce`;
  else `remove_obj_from_part` -> maybe `release`. Three different stores (SQLite admission, part
  store, iroh tags) are updated non-atomically; the `dirty`/`generation` bracket plus boot
  mark-all-dirty is the repair.
- Verdict: B12/B14 MACHINE (the generation bracket is the right idea and mirrors walker supersession);
  B13 SUSPICIOUS: it polls `dirty()` after every wake and does O(authorization) work per pair per
  iteration, and a failed transfer is not retried until some unrelated fact bumps the pair (open: is
  "parked until facts change" the intended policy for a peer that was momentarily down? the old
  `BlobSyncBackend` rode big_sync's task retry). B11 SQL.

### B15 + B16: drawer discovery

- State [D `big_blobs_discovery_*`: policies, documents(dirty,generation,waiting,attempt,observed),
  edges, roots, slots, reach, claims, next_* scratch]. Worker (`observe.rs:17-110`): pick a dirty
  drawer (`discovery_work` marks `attempt`), `observe_metadata`, `observe_drawer(generation)` (tx:
  snapshot + `reconcile_discovery`), loop. `discovery_input` (`:~128`) feeds `datum_set.open_all`
  entries into `invalidate_metadata`. Per wake it rebuilds `interests` (`BigRepo::interest` per
  drawer/inventory/sensitive root, held for the process lifetime) and a fresh `FuturesUnordered` of
  readiness watches.
- `reconcile_discovery` (`discovery.rs:108`): 13 SQL statements, including a recursive CTE over ALL
  policies/edges, run for every observed drawer; `next_reach`/`next_claims` are scratch tables the
  rebuild diffs against `reach`/`claims`. Cost grows with total drawer graph size per change.
  `queries/reconcile_reach.sql` has a generated function but no Rust caller (`gen.rs:214`), an unused
  second copy of the same recompute.
- Crash: all state durable; `attempt` is cleared by `rearm`/boot (`initialize_discovery`, inferred).
  Verdict: SUSPICIOUS (full-recompute per change; a delta-maintained closure or per-root recompute
  would do), machine shape OK.

### B17: permissions ingress (`permissions.rs`)

- ConcurrentDeltaWalker over `KeyhiveAccessRevisionStore`, batch 32, serial, acks per delta. Cursor
  namespaced `{scope_key}:big-blobs-permissions-v1` in the repo DB (`:46-62`). Boot: `seed_known` for
  every inventory, `refresh_policy` (O(inventories)), and a gap repair if the access log was archived
  past the cursor (`resume > durable`: rearm + fast-forward the cursor).
- Per delta: seed the part members (keyhive `agents_for_membered` + `set_part_members`), `queue.rearm`,
  `queue.enqueue`, `mirrors.refresh_policy()` (re-authorizes EVERY inventory, `rearm_discovery`,
  `rearm` admission) then `ack`. A burst of N deltas costs N full policy refreshes.
- Verdict: MACHINE; the old `permission_writer.rs` ran the same walker with a keyed scheduler (budget
  8, merge by subject) and did only the subject's own `set_part_members`; the rest of today's per-delta
  work is the new global rearm.

### B18-B20: small machines

- B18 `drive_subscriptions` (`subscriptions.rs`): diff of (readable selected inventories x peers)
  against previous sets, pushes `SubscriptionUpdate`s. Pure function of (watch, watch); state is the two
  `previous_*` sets (lost on restart, harmless: first pass sends full set). MACHINE, small.
- B19: `availability` keyed frontier [D `big-blobs-availability-v1`]; `BlobService::local` (`mount.rs`)
  reads the head first, stats, then tails the feed until the digest appears (no durable state per call).
- B20: `follow` task per working-mount handle: waits for `capabilities.retracted` then unlinks. Mount
  dir is wiped at `WorkingMounts::open` (`service.rs:300`).

---

## big_cabinet

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| C1 | DatumSet index worker | `index/datum_set.rs:1062-1190`, `:985-1030`, `:486-580` | worker: walker + hand-rolled scheduler | SUSPICIOUS (rebuilds TokioKeyedScheduler) |
| C2 | Reference-tag backfill | `index/datum_set.rs:888-985` | one-shot at boot with a durable "seen" ledger | MACHINE (one-shot migration) |
| C3 | Indexes boot handshake | `index.rs:28-70` | oneshot readiness | MACHINE (small) |
| C4 | DatumRef store | `index/datum_ref.rs` | read surface only | SQL (done) |
| C5 | Capability ledger actor | `authority/cap.rs:81-545` | in-memory actor (mpsc 64) | MACHINE |
| C6 | ObserveCapability stream | `authority/observe.rs:1-60` | per-subscriber stream | SUSPICIOUS (herd) |
| C7 | Grants actor | `grants.rs:85-130` | actor with gate caches | MACHINE; SUSPICIOUS (raw `tokio::spawn`) |
| C8 | Docs command ledger | `doc/commands.rs`, `doc/pipeline.rs:166-660`, `doc.rs:811` | ledger pending -> committed -> done + boot recovery | MACHINE, WFLOW candidate |
| C9 | Drawer op ledger | `drawer/ledger.rs:253-400`, `drawer.rs:1098` | ledger begun -> done + resume | MACHINE, WFLOW candidate |
| C10 | Drawer policy worker | `drawer/access.rs:110-290` | actor (mpsc) serialising Refresh/Place | MACHINE |
| C11 | Drawer projection (SQL) | `drawer/state.rs`, `drawer.rs:924-1085` | cache of roster datums that must match docs | MACHINE (reconcile loop at boot) |
| C12 | PollDatums | `doc/observe.rs:154-250` | stateless long-poll handler | SQL/WALKER (see S-3) |
| C13 | DatumStore owner | `datum_store.rs:100-740` | per-doc client actor + poll task | MACHINE |
| C14 | Availability observer | `doc/availability.rs:89-364` | per-subscription 2 tasks + stream | MACHINE |
| C15 | Domain namespace retire task | `capability.rs:70-95` | one-shot at shutdown | one-shot |
| C16 | Successor resolution | `drawer/successor.rs` | bounded loop, cycle check | plain code |

### C1: DatumSet worker (`index/datum_set.rs`)

- Source: `AutomergeFrontierRevisionStore` (`:1037`) via `ConcurrentDeltaWalker` keyed by DocId
  (`:1082`), cursor in `input_state` [D walker progress]. Output [D]: `DatumSetCodec` keyed frontier
  entries (`DatumRoute -> DatumMembership`), `doc_state(heads, epoch, cursor)`, and (same tx) ref edges.
- Scheduler, rebuilt by hand (`:1098-1186`): `pending: BTreeMap<DocId, Work>` (newest unacked),
  `running`, `ready_work`, `parked`, `early_wakes`, `FuturesUnordered` bounded by `concurrency`, plus
  a materialization listener `wakes` from `repo.subscribe_local_listener`. Transitions per doc: delta
  arrives -> pending (+ready unless running; a parked doc is un-parked) -> task `prepare` -> (a) newer
  cursor arrived meanwhile -> requeue; (b) `Some(prepared)` -> `settle` (`:486`, one tx) -> `walker.ack`
  -> drop pending; (c) `None` (doc missing / `PendingMaterialization`) -> if an `early_wake` was seen,
  requeue, else `parked`; a `DocMaterializationReady`/`HeadsUpdated` notification re-readies a parked doc
  or records an early wake for a running one.
- Crash: settle is one tx before the walker ack, so a crash replays from the durable prefix and
  `prepare` short-circuits on `previous.cursor >= work.cursor` (`:996`) and on equal heads+epoch (`:1015`).
  A cancelled shutdown: `stopping` drains `tasks` then returns.
- This is exactly the walker + `TokioKeyedScheduler::{park, wake, replace}` machine
  `daybook_core/index/facet_set.rs:908-1100` already had (pending / pending_wakes / park), re-expressed
  without the shared scheduler: no `tick`/backoff, no `retry`, a `BTreeSet` pop instead of the scheduler's
  per-key queue. A bug in either (e.g. the early-wake rule) would have to be fixed twice (facet_set and
  here) so long as legacy stays in tree.
- Verdict: SUSPICIOUS-as-code, MACHINE-as-design. Moving it back onto `TokioKeyedScheduler` is a
  net deletion (~80 lines) with the park/wake semantics preserved.

### C2: reference-tag backfill (`:888-985`)

- One-shot before the worker starts (`:1040`): tags that newly declare references (schema registry) and
  are not in the `ref_tags` ledger get their edges extracted from stored entries at each entry's recorded
  `doc_heads`; ledger row written only when EVERY doc was readable, else retried next boot (the frontier
  never re-emits a doc that already settled). Boot-blocking and O(docs holding the tag), with its own
  FuturesUnordered bounded by `concurrency`. MACHINE (a migration), fine. Note
  `datum_ref/sqlite` migration 001 still carries the retired `progress`/`parked` tables, unread
  (`datum_ref.rs:13-21`).

### C5-C7: authority ledger, observe, grants

- C5 (`cap.rs`): the in-memory capability graph (`caps`, `actors`, `actor_caps`, `namespaces`,
  `liveness`, `dependents`) owned by one task; commands Mint/Attenuate/Retract/Resolve/OpenNamespace/
  AdmitActor/BindActor via oneshots. NOT durable: boot (`authority.rs:~270-296`) rebuilds only the
  node namespace + operator root; actor rows are in SQL (`actor_rows`, sealed keys) and capabilities
  are minted again by every service at boot (`big_node/blob_boot.rs:45-72` is one). Crash: all
  handles are lost by design. `respond` (`:497`) drops the work if the caller already gave up.
  Verdict MACHINE.
- C6 (`observe.rs`): each `ObserveCapability` subscriber wakes on EVERY global retraction
  (`changes.changed()`, a `watch<u64>`) and sends a `Resolve` to the ledger; N subscribers x M
  retractions ledger round-trips. Terminates on `InvalidCapability`. Each `ObserveDocAvailability`
  (C14) opens one of these.
- C7 (`grants.rs:100`): unjoined `tokio::spawn` (not the crate's `Spawner`/`StopToken`) owning
  `gates` and `temporary` caches of capability ids; the only shutdown signal is the last sender
  dropping. Caches must match both the C5 ledger (volatile) and the grants table (SQL), so the cache is
  coherent only because it is per-process and starts empty. AGENTS.md's task-lifecycle rule would have
  this on a `StopToken`.

### C8: docs command ledger and write pipeline (`doc/commands.rs`, `doc/pipeline.rs`)

- Ledger [D `commands`]: `pending -> committed -> done` per command id (kinds Create / Write / Branch
  / Merge) with a request digest (reuse -> refusal), receipt, `DONE_TTL` 7 days, in-flight refusal for a
  non-done row. Write pipeline: dry stage -> sign -> real stage under the doc lock (`condition` checked
  twice) -> commit -> persist -> advance. `Failure::Ambiguous` keeps the row for boot.
- Boot `recover` (`pipeline.rs:466-593`, entry `doc.rs:811`): per row, decides which side of the crash
  the command fell on from facts elsewhere (BigRepo reservation + keyhive doc for creates; the command id
  in the Automerge change message for writes; target holds source heads for merges). A row whose doc is
  still materializing stays in flight until the next boot (`:630-636`).
- Across awaits: big_repo reservation/commit, keyhive doc creation, persist. Verdict: MACHINE and the
  closest thing to a wflow job in the crate (idempotency key + durable steps + resume). Caveat for
  WFLOW: W's accepted decisions WFR-006/-007 make a key an immutable idempotency identity with NO receipt
  expiry; this ledger and C9 both expire done rows after 7 days and re-execute on retry.

### C9: drawer op ledger (`drawer/ledger.rs`)

- [D `ops`]: `begun -> done` + `Op` enum with phase payloads (`Create{groups, sensitive_root}` filled
  in as steps land), request digest, receipt, 7-day TTL, `purge_done` at boot. In-memory `running` set
  for the in-flight refusal. Retry of the same command resumes the row; failures classified by
  `keeps_ledger_row` (refusals free the id, transport/keyhive/storage keep it). Boot `recover`
  (`drawer.rs:1098-1124`) runs every unfinished row (`resume_add_doc`, `resume_create`, ...), then
  `rescan` of every known drawer and `sync_discovered` (`:1135-1155`).
- Eight resume paths, each idempotent "by observed state" (grant only what is not granted, etc.),
  with test-only `CrashPoint`s at the 8 boundaries between keyhive, roster doc and projection row.
- Verdict: MACHINE; the strongest WFLOW candidate (multi-step, cross-system, resumable, keyed by
  command id). Cost: boot replays every unfinished row serially and blocks `boot` (a keyhive outage at
  boot turns into a boot failure, `?` at `:1135`).

### C10-C11: drawer policy worker and projection

- C10 (`access.rs:110-175`): one task, mpsc commands `Refresh(Option<DocId>)` | `Place{actor, doc,
  placement}`; each command runs `policy_command` under the caller's context with cancel/expiry racing
  it. `Place` enters the doc into the target drawers at Admin via `enter` (`add_doc.rs:126`), which is
  the same protocol as C9's `AddDoc`.
- C11: `big_cabinet_drawers`, rosters, meta docs, child edges (SQL, migrations 001-005) are a
  *projection* of the roster datums on the drawer docs, not authority (`state.rs` header). Reconciled
  by `rescan` per drawer at boot and by `Projection::effective` calling `Refresh` when its ancestor
  bounds are short (`access.rs:~190`). A `watch<u64>` (`state.rs:154`) publishes changes to B15/B1.
  Open: what repairs a roster change that arrives by sync after boot (via datum_set discovery,
  `sync_discovered`?) (inferred).

### C12-C14: observation machinery

- C12 `poll_datums`: stateless per request: open a fresh frontier reader on the predicate+selection
  namespaces at `after`, page until `limit` events, if caught up with nothing and `hold_ms > 0`
  `timeout_at(deadline, reader.next())` (`:225-245`). The cursor is client-held. The blob workers (B3,
  B4) and DatumStore (C13) are its consumers; every 5 s per poller they re-open a reader.
- C13 `StoreOwner` (`datum_store.rs:257-485`): per-document client actor: `{raw, current, version,
  seen_head_hashes, needs_full_refresh, terminal_error}`; `poll_pages` task tails `PollDatums` (cursor
  only in memory; `replay_cursor` pages the WHOLE frontier from 0 to find the end at every open);
  availability stream demotes to `terminal_error` (`fail`, `:713`). States: Live <-> NeedsFullRefresh,
  Terminal (absorbing). Crash: all in-memory, rebuilt on open.
- C14 (`availability.rs:89-364`): per `ObserveDocAvailability`: a pump task (coalescing channel of 1) +
  `watch_access` (authority change + policy change -> `authorize`) + delivery stream that re-authorizes
  before handing out a snapshot. Ends quietly on `Denied`/cancel. Each subscription: 2 tasks, 1 local
  listener, 1 `ObserveCapability` (C6), 1 interest.

---

## Suspicious list (cross-cutting; questions, not decisions)

- S-1 B1 is serial and runs the minutes-long §11 encrypt pass inline (`workers.rs:~372`,
  `documents.rs:445-490`); the old encryption worker gave it its own budget so it would not occupy a
  pin slot (`daybook_core/blobs/encryption_worker.rs` `ENCRYPTION_TASK_BUDGET`). Today a large import
  blocks pin writes, availability wakes, inventory mirrors' queue feeding, and everything else on B1.
- S-2 `queue.rearm()` does not set `dirty` (B1/B2 Open above).
- S-3 Polling vs delta streams: B3/B4/C13 use 5 s long-polls of C12 where the same source is a
  frontier reader a walker could consume in-process (B16 and B6 do exactly that over datum_set).
- S-4 B6 BlobProjection has no non-test reader.
- S-5 B17 does a global `refresh_policy` per delta; B12 recover re-decides every pair at boot; B8
  recover replays every owned digest at boot; B9 restore may re-encrypt per missing pair at boot; C9
  recover blocks boot on keyhive. Boot cost scales with corpus in four places.
- S-6 `fail_attempt` parks a failed fetch with no retry timer (B12).
- S-7 Hand-rolled schedulers/queues: B1/B2, B13 (`deferred` + FuturesUnordered(8)), C1, C2, B15's
  `FuturesUnordered` readiness set; `TokioKeyedScheduler` has zero users in new crates.
- S-8 Dead or stale: `reconcile_reach` SQL (no caller), `datum_ref` migration's `progress`/`parked`
  tables, `pair_roots.rs` header pointing at `daybook_core::blobs::pin_worker`, `grants.rs:100` raw spawn.
- S-9 Redundancy between ledgers: C8 and C9 are two implementations of "idempotency key + digest +
  receipt + 7-day TTL + boot resume" over different step enums.

## Checked, not machines

`doc/claim_history.rs`, `doc/gate.rs`, `drawer/successor.rs` (bounded loop with cycle check), `drawer/known.rs`
(datum reads/writes), `encrypt/{codec,keys,params,windowed}.rs` (pure), `drawer/keys.rs`,
`authority/{mint,attenuate,retract,sign,resolve*}.rs` (thin wrappers over C5), `peer_net.rs` and
`test_poll.rs` (`#[cfg(test)]`). `big_blobs/sync.rs` (176 lines) is the download adapter (B22), no state.

## Not yet read (round 2 targets)

`big_blobs/encrypt/download.rs` (a spawn at `:518` and bounded channels at `:386-391`),
`big_blobs/encrypt/store.rs:204` (`add_progress_to_tag` loop, trivial), `big_blobs/service/mount.rs`
`WorkingMounts` lifecycle, `drawer/add_doc.rs:126` (`enter`) and `drawer/create.rs` resume bodies,
`doc/availability.rs:300-364` tail, `big_cabinet/doc/e2e` (tests). Other crates: big_repo, big_sync,
big_node (`peers/access.rs`), big_cartridges, big_nodules.
