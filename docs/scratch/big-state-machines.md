# big_* state machine catalogue

Status: Research input (rounds 1-2: big_blobs, big_cabinet, big_node, big_nodule (+ big_nodule_wasm),
big_cartridges, big_sync (+ big_sync_core), and a boot-path walk). Read-only mapping from `git show`
of the refs below; nothing was built, run or committed. Items marked (inferred) were not read
directly from code.
Owner: nodules lane
Scope: every actor, worker, singleton task, phased ledger, retry/park loop, lease, cache that must
match disk, reconcile loop and multi-step protocol across await points in the crates above.
big_repo, big_dispatch and the remaining crates come in later rounds (A's inventory covers big_repo).
Test-only machines are skipped.
Refs: T = `origin/stack/node-108-dpath` (round 1 read f2bc1ba8b; round 2 read b5abe67a6, which only
adds this file, so every line number below holds in both). A = `origin/stack/automata-125-sim-step2`
@ 7ed247091 (format reference: `docs/scratch/big-hive-runtime-inventory.md`). W = `origin/feat/native-wflow`
@ b3b614d30 (wflow, #117; skimmed `docs/scratch/wflow-replacement-ledger.md` only).
Updated: 2026-12-01 (round 2).

Conventions: [D] = durable state that must match the machine. Verdicts: SQL (plain SQL would do),
WALKER (a ConcurrentDeltaWalker + TokioKeyedScheduler would do), MACHINE (genuine machine, keep),
WFLOW (should be a wflow job), WFLOW-CLEANUP (a wflow job whose restart behaviour is to clean up and
re-key rather than resume), SUSPICIOUS (explained). Line numbers are in T.

Operator framing (round 2): boot speed is critical, on the web above all; workers move onto wflow
(an interrupted job cleans up rather than continuing; idempotency keys are minted deterministically
from the work); reuse the walker/keyed scheduler and big_automata's machinery where it fits.
Precedent already in tree for deterministic keys: `drawer/create.rs:18-25` derives the sensitive-root
DocsRepo command from the drawer's own command so a replay lands on the same doc.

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


---

# Round 2

## Round-1 leftovers, now read

- B22 / download (`big_blobs/encrypt/download.rs`, `sync.rs:19-70`): two download shapes. (1) The
  mirror runtime's `DownloadPeers::fetch` is a one-shot future with a TempTag guard and a
  length check; no retry of its own (see S-6). (2) `download_encrypted` (`:282`): a resumable
  encrypted pull with `FsDownloadLedger` (`:160`). [D] a spill file per ciphertext hash whose
  *length is the watermark* (plaintext arrives in whole records, so no separate counter); states
  fresh -> partial (spill prefix on disk) -> complete (import the spill into the store, `clear`
  the ledger) with a bounded 64-item bao channel -> decrypt `consume_decrypted` -> 16-item
  plaintext channel -> `spill_writer`. Crash: the next attempt resumes from the spill length and
  requests only the missing record suffix; completion re-encrypts the whole plaintext once to
  re-install the virtual entry (`:12-22`). Verdict: WFLOW-CLEANUP candidate on a platform where
  disk spill is cheap to drop; MACHINE as written (the resume trick is the point). `FsDownloadLedger`
  has no GC of abandoned spills (inferred from `clear` being the only remover).
- `WorkingMounts` lifecycle (`service/mount.rs:36-80`): `open` at every boot `remove_dir_all`s every
  leftover mount under `<store root>/mounts` before anything starts (cost grows with the files a
  crashed run had placed; hard links make it metadata-only); `create` makes one directory per
  workload (`mount-<u128>`); `remove` cancels `closed` (ends the `follow` tasks) then deletes the
  dir; the wasm executor also removes the mounts of workloads the host stopped for it at shutdown
  (`big_nodule_wasm/lib.rs:322-332`). A crash leaves directories nobody references; the boot wipe
  is the whole repair. Verdict: WFLOW-CLEANUP exactly (an interrupted workload's mount is deleted,
  never resumed; the directory name could be derived from the workload id so cleanup is keyed).
- `drawer/add_doc.rs:126-200` `enter`: the ordering protocol the ledger resumes. Per drawer compare
  Keyhive level to the wanted one: equal -> nothing; higher (narrowing) -> publish roster entry,
  then revoke, then re-grant; lower or none (widening) -> grant (concurrently across drawers, all
  reconciled) THEN publish entries concurrently, then the projection row. "Widen: grant before
  publish; narrow: publish before re-grant" so an interruption leaves the entry at or below its
  authority. `resume_add_doc` (`:200-232`) simply re-runs `enter` and `ledger.finish`. INSTR at
  `:~156-196` times issue/reconcile/publish (the only keyhive-wait timings in cabinet). Verdict:
  WFLOW (idempotent re-run is the resume; no cleanup needed).
- `drawer/create.rs` resume bodies (`:148-583`): three. `resume_create_self_doc` (`:148`): if the
  descriptor landed, finish the projection record + Admin grant, else `forget` the row (`:213`).
  `resume_create` / `resume_create_meta_doc` (`:439`, `:575`): groups and sensitive root are
  recorded in the `Op` as they come into being; before the groups are recorded a replay makes them
  again and the first two are leaked (Keyhive has no group deletion; `:219-221`). Crash points
  at `MetadataDocCreated/Granted/Recorded/Published` (`:425`, `:435`, `:529-564`). Deterministic keys:
  the sensitive root is created under a command derived from the drawer's command (`:18-25`).
  Verdict: WFLOW; the leaked-groups window is a WFLOW-CLEANUP case if groups became deletable or
  were parented to the op.
- `doc/availability.rs:300-364` tail: `next()` (delivery side) selects over cancel/expiry/pump
  completion/queued snapshot and re-authorizes before handing a snapshot out; the two handlers
  race the same cancellation sources. No new state (C14).

## big_node

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| N1 | Boot sequence + stop-stage stack | `big_node/lib.rs:366-557`, `Stage` enum `:~1170`, `stop` `:1205-1260` | one-shot saga with reverse-order stack | MACHINE (see "Boot path") |
| N2 | `ensure_core_cartridge` | `core_cartridge.rs:185-230` | one-shot reconcile (publish + install) | SQL/compare-then-act; WFLOW if kept |
| N3 | Peers actor | `peers.rs:588-680`, state `Slot` `:517-550` | actor over per-peer slots + redial backoff | MACHINE |
| N4 | Access feed | `peers/access.rs:20-108` | walker, serial, ack-after-handoff | WALKER (correct) |
| N5 | Listeners | `listeners.rs:60-300`, `:598-640` | accept loops + per-connection tasks + drain counters | MACHINE (small) |
| N6 | Policy hook | `peers/policy.rs` | stateless trait + change watch | not a machine |
| N7 | Node info provider | `info.rs` | stateless | not a machine |
| N8 | Built-in provider registrations | `lib.rs:559-630` | register/unbind bracket (stage) | MACHINE (lifecycle only) |

### N1: boot and stop

- One `boot_with` future, every step awaited in sequence (nothing is joined or spawned in the
  background by the composition root; the spawned workers are inside the services). A failure runs
  `stop.stop()` over the stages pushed so far (`:545-556`), so each step pushes its stage
  immediately. Stage order = reverse of construction (`Stage::Service|Indexes|Repo|DrawerWorker|
  Listener|Peers|BuiltIns`). Crash mid-boot leaves whatever each service left durable; every
  service's boot repairs its own rows (see "Boot path").
- Capability handles minted at boot are in memory only (C5), so a restart re-mints all of them:
  blob_boot (`blob_boot.rs:45-72`), `boot_nodules` (4 delegators `:~930-1000`), `boot_dispatch`
  (2), cartridges (1). That is the constant-size part of boot; the per-nodule part is in B/Q below.

### N3: Peers actor (`peers.rs`)

- States per peer [in-memory only]: absent -> `Connecting{closed: None|Some}` -> `Connected{conn,
  rpc, addr}` -> teardown -> absent (+ redial backoff `Redial{failures, due}` doubling to a cap,
  reset on registration). Inputs: commands (connect), incoming connections, connection end
  signals, internal messages, stats broadcast, policy change watch (`reapply` all), access deltas
  (batched with `try_recv`, recomputed once per burst), `sweep` (policy dial targets, every 15 s
  and at `next_due`). Unbounded mpsc for commands/incoming/ends/internal/access.
- Hidden: `watched_docs` set (docs whose descriptor arrival re-applies parts); stale end signals
  ignored by an end flag.
- Crash: nothing durable except the two big_sync workers' cursors and the access walker cursor.
  A restart re-dials from policy and recomputes parts from live keyhive state (`access.rs:27-31`).
- Verdict: MACHINE, and the cleanest actor in these crates (state enum documented at `:19-45`).
  `sweep` calls `policy.dial` (an `await`) on every tick and event, so a slow policy stalls the
  actor (inferred; policy is the embedder's).

### N4: access feed (`peers/access.rs`)

Walker over `KeyhiveAccessRevisionStore` (namespaced cursor `{scope_key}:big-node-peers-v1`),
batch 32, serial, acks after `send` to an unbounded channel (the actor's state is in memory, so
acking handoff is enough). Gap repair identical to B17 (`resume = max(durable, archived_through)`).
This is the same machine as B17 written twice; both want a `TokioKeyedScheduler` only if per-subject
work becomes slow. Verdict WALKER (as is).

### N5: listeners (`listeners.rs`)

TCP / unix / fd-passing accept loops (`:183-250`), a `Counted` stream wrapper that maintains a
`watch<usize>` of live connections (`:542-560`) for `wait_until_idle`/`drain`, owner-uid admission
(`:522`). State: listening -> closed (`close_listener`) -> idle (count 0). Stop stage: listeners
stop first. Verdict MACHINE (small); no durable state.

## big_nodule and big_nodule_wasm

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| Q1 | Nodule state actor + reconcile | `big_nodule/state.rs:999-1360`, `:1859-2025` | actor owning inventory; reconcile loop | MACHINE (+ WALKER shape for triggers) |
| Q2 | Per-nodule reconcile (`reconcile_admitted`, `serve`) | `state.rs:2644-2816`, `:2197-2356` | per-cartridge saga across authority/dispatch/executor | WFLOW (job per (cartridge, revision)) |
| Q3 | Initializer runs | `state.rs:329-368`, `:2356-2563` | per-cartridge run with `epoch`, `done`, `Once` ledger | WFLOW-CLEANUP |
| Q4 | Applied capability bookkeeping | `state.rs:821-980`, `store.rs`, `holds.rs` | ledger + in-memory caches that must match authority | MACHINE; SUSPICIOUS (mint per start) |
| Q5 | `CartridgeDocs` | `cartridge_docs.rs:93-420` | per-install loaded DatumStore + wake | MACHINE |
| Q6 | `GrantRequests` | `requests.rs:44-470` | in-memory request queue, per boot | MACHINE (volatile by design) |
| Q7 | `ReensureQueue` | `executor.rs:105-140` | set + Notify | MACHINE (small) |
| Q8 | Service long-polls | `big_nodule/lib.rs:406-545` | watch-driven holds | MACHINE (small) |
| Q9 | `WasmExecutor` | `big_nodule_wasm/lib.rs:235-680` | executor: hosted map + workload start/stop | MACHINE; SUSPICIOUS (compile inline) |
| Q10 | Blob arrival feed | `big_nodule_wasm/lib.rs:337-368` | one task over availability frontier from `head` | MACHINE (small) |
| Q11 | stdio pipes, net clients, egress | `stdio.rs`, `net.rs`, `egress.rs` | bounded per-workload buffers | not machines (bounded state) |

### Q1: state actor (`state.rs`)

- One task, mpsc(64) commands, owns `State` (`:390-451`): `persisted_actors`, `actors`,
  `applied_grants`, `service_drawers`, `applied_operations`, `routine_capabilities` (in-memory),
  `applied_settings`, `locks`, `applied_heads`, `records`, `observed_heads`, `admission_cache`,
  `hosted`, `registered_schemas`, `inits`, `init_done`, `next_epoch`, `docs`. `select!` arms
  (`:1100-1160`): cancel, `reensure.requested()`, `finished_inits`, command inbox, node-config
  watch, `docs_changed` Notify. Each wake that may have changed config re-reads the whole
  snapshot (`config()`: node doc + every installed cartridge doc + every pin) and, if heads moved,
  runs `reconcile` over EVERY nodule (`:1859`): that is a reconcile loop with no per-key
  granularity, O(nodules) per config change, each iteration doing RPCs per nodule
  (`is_cap_live`, mints, `executor.ensure` lookup).
- Triggers (`Boot|Change|InitResult`, `:329`) decide what re-runs; a failed initializer is retried
  by every trigger but its own result, "no backoff yet" (`:2356` doc).
- [D]: sqlite tables from `store.rs` migrations 001-010 (actors, applied grants/operations/settings,
  service drawers, init_done, resolution locks, config docs, shared config drawer id). Desired
  state is in config documents (portable), SQL is host-local application records.
- Crash: partially applied reconcile leaves caps minted but rows unwritten or vice versa
  (`apply_grant` `:3108`, `grant_with_cap` `:3008`); the next boot reconcile re-derives desired and
  reapplies (`Trigger::Boot` regrants applied grants, checks `is_cap_live`, `:2720-2790`), and
  capabilities lost on restart are re-minted. Repair = full re-reconcile at boot.
- Verdict: MACHINE as the single owner, but the reconcile body should be keyed (walker semantics:
  per-cartridge dirty + generation, cursor = config heads) so a change to one cartridge does not
  touch the rest and boot becomes "enqueue every nodule" instead of "reconcile every nodule
  inline" (see Boot path step 12).

### Q2 / Q3 / Q4 detail

- Q2 per cartridge: ensure actor -> apply capabilities (revoke or mint) -> resolve requests ->
  `serve_nodule` (disabled -> withdraw; unmet requests -> retire + NeedsConfiguration; missing
  providers -> ProviderMissing; no handler -> nothing; else retire-if-revision-moved, build
  `HandlerSpec`, `executor.ensure(&spec).await`, advance inits, register claims in dispatch) ->
  collect apply errors -> grant statuses. Readiness states `Disabled | NeedsConfiguration |
  ProviderMissing | ArtifactsUnavailable | ExecutorUnavailable | Initializing | InitFailed |
  Refused | Ready` (from `Readiness`). This is a durable-ish saga whose desired state is the
  config and whose steps are idempotent; a wflow job keyed `(cartridge_id, revision)` fits, with
  `executor.ensure` as an effect step that may complete later.
- Q3 (`InitRun`, `:340-358`): per (cartridge, revision, start) `epoch` names the run; results from a
  superseded epoch are dropped (`:343-347`); `done` set; initializers run one at a time in
  declaration order as spawned tasks (`spawn_init` `:2476`) whose results return as messages;
  `Once` initializers persist `(cartridge, init key) -> revision` in `init_done`. Crash: an
  initializer in flight is lost; at boot `done` is rebuilt from `init_done` (Once) and the rest
  re-run. Failed = `failed` flag, retried only by a non-InitResult trigger, no backoff. This is
  precisely a wflow job: key `(cartridge, revision, init key)` (deterministic from the work),
  `Once` = idempotency receipt, `Always` = per-start key including a boot epoch. The shape fits
  WFLOW-CLEANUP only if an initializer is safe to abandon; an interrupted `Once` init today is
  re-run (continue), not cleaned up, so cleanup semantics would be a behaviour change (open question).
- Q4: three kinds of capability state. Durable rows (applied grants/ops/settings) must match
  caps in the C5 ledger, which is volatile; boot reconcile checks `is_cap_live` per row and
  re-mints dead ones. `routine_capabilities` is explicitly not persisted: "a start mints afresh"
  (`:~581`), so every boot mints docs/drawers/blobs handles for every routine of every
  enabled nodule. `service_drawers` mirrors holds (`holds.rs`) with an origin (`Granted` given back
  vs `Created` kept).

### Q5-Q8 small machines

- Q5 `CartridgeDocs`: `known` map (cartridge -> config doc, mirrored to sql `upsert_config_doc`),
  `loaded` per-cartridge `DatumStoreHandle<CartridgeConfig>` + a watch task that rings `wake`
  (`handle`, `:332-374`), `sync(wanted)` brings the loaded set to the install set (`:376`),
  `find`/`scan` (`:164-250`) pages the shared drawer's identity datums from cursor 0 to find an
  existing doc, `read_pins` memoizes pin admission in `AdmissionCache` (in-memory). Each loaded
  handle costs: replay-to-end paging + one read + 2 tasks (C13). Boot: O(installs) handles.
- Q6 volatile by design (`requests.rs:1-7`): "only this time" and declined requests live until
  the next node start; a routine refiles after restart. Not a boot cost.
- Q7: `ReensureQueue` (`executor.rs:105-140`) is a `Mutex<BTreeSet>` + `Notify` permit; coalesces,
  never loses a wake. It is the correct re-arm seam for "slow executor work finished".
- Q8: `awaitCartridgeGrants`, subscriptions, request long-polls follow the state actor's three
  `watch` channels (`Handle::installs/requests/grants`) with a hold deadline; stateless per call.

### Q9 + Q10: WasmExecutor

- `hosted: Mutex<BTreeMap<CartridgeId, Running{revision, components, provider}>>`, never held
  across an await (`:239-243`). `ensure(spec)` (`:529`): a fast path returns the running provider
  when revision and every component digest match (refreshing capabilities and config doc); else
  stop the stale workload; register arrival waiters BEFORE the store check (so an announcement racing
  the check wakes the reconcile); `stat` + `read_all` each component (cap `MAX_HANDLER_OCTETS`) +
  blake3 verify; `start_component` per component = create a working mount + register signer and
  stdio pipes + `host.workload_start` (wasmtime compile + instantiate); on any failure stop the
  started ones and return `ExecutorUnavailable`. `retire` removes and stops workloads and arrival
  waiters.
- Compile cost is inline in `ensure`, which the state actor awaits during reconcile, in a loop over
  all nodules at boot. The trait comment says `ensure` "must not block on slow work: a not-yet-ready
  workload returns `Hosted::NotReady` and calls `Reensure::request` when that changes"
  (`executor.rs:~95`), but this implementation does the slow work inline and returns only `Ready` or
  `ExecutorUnavailable` for hard failures. That is the largest single boot cost in these crates
  that grows with nodules (see Boot path 12).
- Q10 (`:337-368`): a task follows blob announcements from `head` read before any `ensure` so boot
  does not replay history (`:~331-336` comment); on an announced blob it fires `Reensure::request`
  for waiting cartridges. No durable cursor (starts at head each boot, by design: `ensure` registers
  before it checks).
- WFLOW fit: an `ensure` is `(cartridge, revision, component digests)`-keyed, idempotent, cleanup =
  stop workload + remove mount. A restart already cleans up (the host dies with the process); the
  job's useful output is a compiled module, i.e. a cache entry keyed by component digest.

## big_cartridges

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| R1 | Registry state task + follower | `registry.rs:139-153`, `:596-672`, `:1590-1684`, `lib.rs:675-756` | in-memory fold of drawer docs, cursor 0 each boot | SUSPICIOUS (full scan on boot) |
| R2 | Stage -> publish protocol | `registry.rs:866-1350`, `lib.rs:430-465` | two-phase write under a `Semaphore(1)` gate | WFLOW-CLEANUP |
| R3 | First-seen record | `store.rs`, `registry.rs:117-175` | durable ledger (first seen envelope per (id, version)) | SQL |
| R4 | Resolution cache | `registry.rs:149`, `:357-425` | in-memory cache keyed (doc, revision) -> heads + outcome | MACHINE (cache; no disk match needed) |
| R5 | `watch` long-poll | `lib.rs:573-640`, `registry.rs:500-537` | `changes_after` over in-memory `seq` + `epoch` | MACHINE (small) |
| R6 | Registry drawer ensure | `lib.rs:197-310` | one-shot create-or-find under fixed command | WFLOW (already ledger-backed) |
| R7 | Import | `import.rs` | stateless library | not a machine |
| R8 | Domain stop task | `capability.rs:70` via `lib.rs:700` | one-shot at shutdown | one-shot |

- R1: [D] only `first_seen` rows persist. `Registry::load` (`:602`) reads them, spawns a task
  that owns `State` (mpsc 64: `Run` closures and `Fold{touched,left}`), then `follow`
  (`:1594`) polls the registry drawer's `PollDatums` from cursor 0 with `hold_ms 0` until
  `caught_up`, signalling `ready`; `boot` blocks on that signal (`lib.rs:~730-736`). Each polled
  doc is re-read and folded (`fold_doc_resolved`: signature verification, envelope check against
  first-seen, resolution) so a restart re-verifies every published version. After catch-up the
  loop holds 15 s per poll (`WATCH_MAX_HOLD_MS`). `epoch = Uuid7::new()` per boot makes
  `CartridgesCursor`s from earlier boots restart their watchers (R5).
  Crash: nothing to repair (rebuilt). Verdict: SUSPICIOUS for boot: O(cartridge docs x versions) with
  crypto, blocking. Incremental: persist per-doc `(heads, folded view)` or at least the resolved
  outcome keyed by heads (R4 already has the key) and resume the poll from a stored cursor, and let
  boot proceed with "scanning" readiness (serve `NotReady` for ids not yet folded).
- R2: `stage` (create/pick the registry doc, check component blobs exist, stage payload datums) then
  `publish` (verify, write the envelope, insert first-seen) both behind one `gate` semaphore, so
  publishes are serialised per node. A crash between stage and publish leaves a staged registry
  doc without a published envelope: unreferenced, harmless, and re-staged by the retry
  (`stage` is idempotent by content). Interrupted publish cleans up by not being visible
  (first-seen is written last). WFLOW-CLEANUP: key = `(cartridge id, version)`, which is already how
  `first_seen` keys it; cleanup = drop unpublished staging docs.
- R3/R6 as annotated; `ensure_registry_drawer` replays the drawer create ledger under a fixed command.

## big_sync and big_sync_core

big_sync already has the explicit-machine shape the automata lane wants: `BigSyncMachine`
(`big_sync_core/lib.rs:853+`) is a pure event/command/tick state machine with a `Scheduler<TaskSeed>`
(`scheduler.rs`), and `big_sync/worker.rs` is its driver.

| # | Machine | Where (T) | Kind | Verdict |
|---|---|---|---|---|
| S1 | `BigSyncMachine` + worker driver | `big_sync_core/lib.rs:853-3500`, `big_sync/worker.rs:488-1420` | pure machine + driver loop | MACHINE (the model to copy) |
| S2 | `Scheduler` / `KeyedScheduler` (retry, backoff, delayed, spawn/stop queues) | `big_sync_core/scheduler.rs` | pure scheduler | MACHINE (library) |
| S3 | Decide-strategy / bucket diff tasks | `tasks/decide_peer_strat.rs`, `list_bucket.rs`, `leaf_buckets.rs`, `bucket.rs` | per-(peer, part) protocol | MACHINE |
| S4 | Replay lanes (`ReplayPageTask`) | `tasks/replay_page.rs`, `rpc.rs:613-1000` | long-poll subscription rounds with credit | MACHINE |
| S5 | RPC responder state | `big_sync/rpc.rs:652-1000`, `spawn_big_sync_rpc` `:394` | per-peer subscription table + held requests | MACHINE (in-memory) |
| S6 | `SubscriptionSource` + routes | `worker.rs:31-150`, `:928-1130` | subscription deltas -> effective routes | MACHINE (small) |
| S7 | Stat machine / full-sync waiters | `big_sync_core/lib.rs:457-850` | derived flags + waiters | MACHINE |
| S8 | Part store write path (frontier revision log in tx) | `part_store/sqlite_write.rs`, `sqlite_frontier.rs`, `keyed_frontier/*` | revision-stamped log inside the data tx | MACHINE (library) |
| S9 | Peer-part cursors | `part_store.rs:424-431` | durable per (peer, part) | SQL |
| S10 | Delta walker state | `delta_walker_state.rs`, `big_sync_core/delta_walker_state.rs` | durable cursor + sparse memory + retention reader id | MACHINE (library) |
| S11 | Walker / watermark / scheduler | `concurrent_delta_walker.rs`, `watermark.rs`, `serial_delta_walker.rs`, `tokio_keyed_scheduler.rs` | libraries | the yardstick |

- S1: [D] only the part store (membership, payload, per-part bucket summaries `part_dirty_count`
  `part_store.rs:61`, peer cursors) is durable; every task, retry and lane is in memory and is
  rebuilt from `set_peer` after boot. Driver (`machine_loop`, `worker.rs:771`): wake on host msg,
  subscription msg, sync/task completion, `next_wake()` timer (idle sleep bounded, `:737-760`);
  drains machine spawn queue (uncapped) and sync spawn queue (capped, `:840-855`), zombie reaping
  for aborted tasks. Crash behaviour: a crash mid-sync loses in-flight tasks only; replay lanes
  resume from `get_peer_part_cursor`; objects re-sync idempotently via `SyncBackend::sync_obj`
  (`backend.rs:9-23`, "idempotent"). The retry storm on `Policy(DocumentNotFound)` is intended
  (AGENTS.md "big_sync <-> keyhive racing").
- S3/S4: `DecidePeerStrategy` -> `SetPeerStrategy` (`CursorOnly` vs `Bucket`), `ListBuckets` /
  `LeafBuckets` descent for diffs, `ReplayPage` rounds: at most one `Update` then one page per
  round, `request_id`/`supersede` to replace an in-flight round, `hold_ms` long-poll only for an
  established live lane, `LIMIT` 1024 events per page (measured, `replay_page.rs:~85`). Per-lane
  state in `PeerState.replay_pages` (`task_id`, `request_id`, `lane`, `caught_up`,
  `waiting_for_credit`).
- S5: responder keeps per-subscription state (`ReplaySubscriptionState` with `changed: Notify`,
  generation + refused entries `:613-640`), a registry of held page requests with a `supersede`
  flag, `sweep_replay_subscriptions`, and a permit pool for handlers (`spawn_rpc_handler`).
  Everything in memory, so a restart makes every client re-`Update`.
- S8: the part store's write path stamps each change with a global revision in the same SQLite
  transaction (`StagedFrontierWrite::commit` `sqlite_write.rs:278`), which is what every
  `KeyedFrontierRevisionReader` consumer (datum_set, availability, projection, access) reads. This
  is the substrate that makes walker consumers crash-safe.
- S10: `SqliteDeltaWalkerStateRepo` = (namespace, consumer) -> `upstream_revision` progress, a
  retention reader id so the producer can prune its log only past the slowest consumer
  (`note_retention`), plus sparse `get/put/delete` memory keyed per consumer. A consumer whose cursor
  falls below the pruned floor must repair a gap (B17, N4 both do, by hand: `resume = max(durable,
  archived_through)` + fast-forward).
- Verdicts: nothing here to move onto wflow; S1 is itself the "pure machine + driver" the
  automata lane wants, and the two consumers in big_node/big_blobs show the right way to attach.

## Suspicious list, round 2

- S-10 Boot is a straight line of awaits with no concurrency and no timing (see Boot path). Costs
  that grow with the corpus are on the line at steps 4, 8, 9, 10, 12.
- S-11 `WasmExecutor::ensure` compiles inline while the trait forbids slow work (Q9).
- S-12 Reconcile in Q1 re-reads and re-reconciles every nodule on every config change (no per-key
  dirty).
- S-13 Registry (R1) re-verifies every published version on every boot and blocks on it.
- S-14 `DatumStoreHandle::load` replays the document's whole frontier from 0 to find the cursor
  (`datum_store.rs:737-757`); boot loads one per installed cartridge config doc plus the node config
  doc (Q5, Q1). Cost grows with each document's edit history.
- S-15 Gap repair for archived walker logs is written twice by hand (B17, N4: `resume = max(durable,
  archived_through)` + fast-forward + `note_retention`).
- S-16 Per-boot capability minting (N1, Q4): O(routines x 3 + constants) authority round trips.
- S-17 `ensure_core_cartridge` runs a list RPC on every boot and, on first boot or upgrade, the whole
  publish pipeline inline before listeners attach.

## Boot path

Order is `big_node::BigNode::boot_with`, `big_node/lib.rs:381-557`. Every step is awaited in
sequence; nothing is joined or backgrounded by the composition root. "Blocks" = boot does not
return until the step's await completes. "Grows with" names the corpus dimension.

Probes (existing): none of the steps below is timed by an `INSTR` probe or a tracing span. A grep of
`#[tracing::instrument]`, `info_span!`, `debug_span!`, `Instant::now` over `big_node/lib.rs`,
`big_nodule/{lib,state}.rs`, `big_cartridges/{lib,registry}.rs`, `big_blobs/{workers,service,lib}.rs`,
`big_cabinet/{index,drawer,authority}.rs`, `big_cabinet/index/datum_set.rs`, `big_nodule_wasm/lib.rs` and
`big_node/peers.rs` returned only request-hold deadlines (`Instant::now()` for long-poll holds and
peer redial backoff). What does exist, and it is not per-step:
(a) the test-only whole-restart measurement `big_node/e2e/costs.rs:639-646`
(`INSTR phase reboot begin/end` around `table.run("reboot node holding {count} notes", cluster.restart(1))`)
and `:697` (`"boot one node"`), i.e. one wall-clock number against note count;
(b) `big_cabinet/drawer.rs:1103` `tracing::info!("resuming drawer op")` per resumed ledger row (no
duration);
(c) first-iteration INSTR in the blob worker loop after boot (`big_blobs/workers.rs:347` "INSTR blob worker
next", plus 8 more), which time documents, not boot steps.
No probe exists for any step's duration, for what the corpus-sized steps did (rows scanned), or for how
long the process spent before listeners attached.

| # | Step (T file:line) | What it does at boot | Cost vs corpus | Blocks boot? | Make it incremental / lazy | Timed today? |
|---|---|---|---|---|---|---|
| 0 | schemas `lib.rs:393-395` | merge the node's schema groups into the registry | constant (groups are static; cartridge Lexicons join later at reconcile) | yes | none needed | none |
| 1 | `boot_authority` `:397`, `:631` | migrate, read keyring wrapping key, unseal node key, build C5 ledger with node namespace + operator root | constant | yes | none | none |
| 2 | 6x `open_actor` `:398-404`, `:833` | OpenActor + open_namespace for documents, drawers, nodules, cartridges, dispatch, blobs | constant (6 RPCs); (`micros` opens later, step 11) | yes | mint lazily per subsystem (low value) | none |
| 3 | `boot_repo` `:405`, `big_repo/lib.rs:353-` | 3 scoped SQLite stores, keyhive storage, `restore_from_storage_archive` + `import/save_prekey_state`, `spawn_native_runtime2` (workers, dispatcher) | keyhive archive size: grows with groups, members and documents known to keyhive (inferred; not measured); runtime2 workers start their own walkers (replay in background) | yes (archive load) | upstream keyhive/subduction rewrite owns this; local lever = lazy load per doc; nothing in our crates | none (big_repo has INSTR for pcs, not boot) |
| 4 | `big_blobs::boot` `:406`, `service.rs:297-` | WorkingMounts wipe; PairRoots migrate; `provider.restore`; availability frontier; `ByteOwnership::boot` -> `recover` (re-mark ALL digests + replay) | mounts: leftover files from a crash (usually 0); restore: grows with virtual pairs, and with bytes of any pair whose ciphertext is missing (full re-encrypt pass, sequential); ownership recover: grows with owned digests (`mark_effects.sql` unions owners, dependencies, pin roots; `apply_pending` is ~7 queries + 1 tx per digest) | yes, all of it | ownership: mark effects only where a tx left one (it already does, `dirty()`); boot mark-all is a safety net for tag/SQL divergence, so replace by "replay rows already in `byte_effects`" + a clean-shutdown marker. restore: register pairs lazily on first `reader_for` miss (row lookup) and re-encrypt only on demand; mounts: delete keyed by workload id in the background (WFLOW-CLEANUP) | none |
| 5 | `Indexes::boot` `:415`, `index.rs:28-70` | datum_set migrations + keyed frontier; spawn worker; await `ready` | constant, plus `backfill_reference_tags` (`datum_set.rs:888`) only when a reference tag is new to the schema registry (compare of `ref_tags` set otherwise, O(tags)); the frontier REPLAY since the durable cursor happens after `ready`, in the background | yes (backfill) | backfill is already incremental by tag; move it behind readiness (serve a not-extracted flag per tag) | none |
| 6 | `open_drawer_access` `:423`, `access.rs:309` | resolve issuer, `State::open`, `Grants::open` (spawns actor), `Ledger::open` (migrations) | constant | yes | none | none |
| 7 | `docs::prepare` `:433` | commands ledger open, services, mint spawner | constant | yes | none | none |
| 8 | `start_drawers` `:447`, `:736`, `drawer.rs:1098-1160` | start policy worker; `docs.recover()` (unfinished command rows); `boot_drawers`: drawer ledger `unfinished` resume, `purge_done`, `rescan` EVERY known drawer, `ensure_local_drawers`, `sync_discovered` | grows with unfinished ledger rows (normally ~0) + drawers (a rescan is `observe_metadata`: a handful of docs reads per drawer) + drawer-tagged docs not yet projected | yes | `rescan` only drawers whose roster/descriptor doc heads moved since last scan: persist heads per projection row, or consume a durable cursor over the datum_set `Drawer`/roster tags (a walker); `sync_discovered` as a walker over the same cursor; resume of unfinished rows stays at boot (it is the repair) | `drawer.rs:1103` log only |
| 9 | `blob_boot::boot` `:450`, `blob_boot.rs:17-110`, `workers.rs:163-310` | ensure registry drawer (create-or-find + grant), mint doc capability, part store; `workers::boot`: `queue.rearm` (UPDATE all work rows), enqueue unresolved pair roots, `Retention::new` (`refresh_effects` re-marks every retained digest and `reconcile`s each in ONE ownership tx, then `expire_uploads`), `InventoryMirrors::boot` (`Admission::recover`: UPDATE every pair dirty + every inventory unreadable; `initialize_discovery` rearm; per inventory `refresh_authorization` = 2 keyhive reads + 1 `set_part_members`, and enqueue), spawn discovery, permissions, 4 drawer polls, projection, worker | grows with retained digests (Retention::new; ~4 queries + a store `stat` each), inventories (keyhive per inventory), pairs (single UPDATE, cheap); AFTER boot returns, every pair is dirty so the mirror runtime re-decides the whole corpus (per pair `refresh_authorization`, `local_bytes`) and discovery re-observes every drawer | the synchronous part yes; the re-decide storm runs in the background but competes with everything | Retention::new: drive from `byte_retention_effects` rows left by a crash instead of re-marking everything. Admission recover: do not mark all dirty; mark only pairs whose `attempt` is non-null or whose inventory authorization moved (a keyed generation bump per policy change, which B17 already does per delta). Replace "enqueue every inventory" with the walker cursor on pins. Defer per-inventory `refresh_authorization` to first use | `workers.rs` INSTR is post-boot per doc; none for these |
| 10 | `boot_cartridges` `:464`, `big_cartridges/lib.rs:675-756` | migrate, mint cap, `Registry::load` (first_seen rows), spawn follower, AWAIT first scan to `caught_up` | grows with registry docs x versions: each doc is re-read and re-verified (signature, envelope, resolution) every boot | yes (`scanned.await`) | persist resolved outcome keyed by doc heads + a poll cursor, or serve per-id on demand and let the follower finish in the background (readiness `Scanning`) | none |
| 11 | `boot_dispatch` `:476`, `:1078` | open `micros` actor, boot dispatch (in-memory router), mint 2 dispatch delegators, spawn retract task | constant | yes | none | none |
| 12 | `boot_nodules` `:483`, `:878-1070` + `big_nodule::boot` `lib.rs:1013`, `State::recover` `state.rs:999`, `WasmExecutor::ensure` `big_nodule_wasm/lib.rs:529` | register built-ins; wash host start (engine + loopback ingress socket); grant drawers x2; `ensure_shared_config_drawer`; mint 4 delegators; `DatumStoreHandle::load` of the node config doc; 6 SQL loads; `CartridgeDocs::new`; `config()` = load each installed cartridge's config doc (replay to end + read + 2 tasks) and read each pin; `reopen_actors` (1 RPC per nodule); `reconcile(Boot)` SERIALLY per nodule: ensure actor, mint/regrant capabilities (`is_cap_live` per applied grant; routine handles re-minted: ~3 per routine), `executor.ensure` (read component bytes, blake3, wasmtime compile per component), advance inits (spawn), register claims | grows with nodules (every sub-step), routines (mints), component bytes (read + hash), and each document's edit history (S-14); wasmtime compile is the dominant term (unmeasured) | yes: `State::recover` awaits the boot reconcile (`state.rs:1061-1090`), and `ensure` compiles inline | (a) make `ensure` return `NotReady(ExecutorUnavailable|Initializing)` at once and compile in a spawned job that calls `Reensure::request` (the seam and the trait doc already say so); (b) persist/pre-compile modules by component digest; (c) reconcile keyed per nodule with the cursor = config heads, boot only enqueues; (d) persist routine capabilities or mint on first call; (e) load cartridge config docs lazily on first reconcile touching them; (f) run independent nodules concurrently (the actor serialises state, not RPC waits) | none |
| 13 | `ensure_core_cartridge` `:532`, `core_cartridge.rs:185` | `ListCartridgeInstalls`; compare the pinned version key; if absent/older: `publish_version` (stage, put component blobs, sign, publish) + `InstallCartridge` | steady state: one list RPC, O(installs) to filter; first boot or upgrade: the whole publish pipeline | yes | compare a build-time content digest with a persisted marker and skip the RPC; do publish-on-upgrade as a job after listeners attach (the core cartridge hosts micros, so ordering matters: open question) | none |
| 14 | `attach` `:533`, `:342`: `attach_peers` `peers.rs:361` | bind iroh endpoint; repo/big_sync RPC servers + router; `BigRepoSyncBackend::boot`; two big_sync workers; spawn demand driver, subscription driver, access feed (walker open at durable cursor); spawn Actor whose first `sweep` asks the policy for dial targets and dials | constant; the access feed replays only unseen deltas; dial work grows with policy targets (peers), not documents | yes for the bind and spawns; dials and syncs are background | none for boot; the later sync is where corpus cost lands | none |
| 15 | `register_late_built_ins`, `attach_listeners` `:762` | register `builtin:nodules` and `builtin:node`; bind unix/fd/tcp sockets, spawn accept loops | constant | yes | none | none |

### Where the corpus grows boot, in descending order of risk (my reading, unmeasured)

1. Step 12: nodules, routines, component bytes, wasmtime compile, per-document frontier replay (S-14).
2. Step 9: retained digests, pairs, inventories (a synchronous O(blobs) reconcile plus a background
   re-decide of everything).
3. Step 4: ownership recover over all owned digests; provider restore with possible re-encrypts.
4. Step 10: re-verifying every registry version.
5. Step 8: rescan of every drawer.
6. Step 3: keyhive archive load (not ours).

### Shapes that make them incremental

- Durable cursor instead of rebuild: steps 8 (datum_set `Drawer`/roster tags), 9 (pins), 10 (registry
  drawer folded view), 12 (config heads per nodule). These are walker-shaped (keyed, cursor,
  ack-after-effect) and `TokioKeyedScheduler`-shaped for the per-key work.
- Replay only pending rows: steps 4 (`byte_effects`), 9 (`retention_effects`, `admission pairs` with
  non-null `attempt`), 8 (non-`done` ledger rows, already so).
- Defer to first use: step 12 `ensure`/compile, step 4 `restore`, step 9 per-inventory authorization,
  step 12 routine handle minting.
- Run independent steps concurrently: steps 1-2 are tiny, but 4 (blobs), 5 (indexes) and 3 (repo)
  have no mutual dependency other than the repo handle; 10 and 12 depend on 8/9 only through the
  registry drawer and docs. Today none is joined.
- WFLOW-CLEANUP fits: step 4 mounts wipe (keyed by workload id), step 12 a failed or interrupted
  `ensure` (stop the workload, remove the mount, retry under the same `(cartridge, revision, digest)`
  key), the cartridge publish (R2), the encrypt/download spill (B22), blob transfer attempts (B12).
  WFLOW (resume) fits: drawer ledger ops (C9), docs command ledger (C8), per-nodule reconcile as a job
  keyed `(cartridge, revision)` (Q2), initializers keyed `(cartridge, revision, init key)` (Q3).
- On the web: steps 14-15 (iroh endpoint, unix/tcp/fd listeners) and the wasmtime executor (12) do not
  exist as written; the first six constant steps plus 4, 8, 9, 10 are the whole boot there, which is
  why the walker-cursor changes (8-10) matter more than the compile deferral.

## Not yet read (round 3 targets)

`big_repo` (A's inventory covers runtime2; boot step 3 is only skimmed), `big_dispatch` (router,
provider registration, routes), `big_nodule_wasm/{net,stdio}.rs` bodies (only headers read),
`big_cartridges/import.rs`, `big_cabinet/doc/e2e` (tests), `big_sync/part_store/*` bodies beyond
the write adapter, `big_sync_core/{bucket,cursor,watermark}.rs` internals.
