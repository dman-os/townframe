# big_hive: the public facade, one design

Status: Design. Nothing was built or run. Read from the code at `7dcce3ed`; line numbers are of that tree.
Owner: lane 99 (facade design).
Updated: 2026-11-28
Scope: `BigHive` and `BigDocHandle` (`src/big_hive/facade.rs`, `facade/{sync,net,content,edit,directory}.rs`) as the replacement for `big_repo`'s `BigRepo` facade (`src/big_repo/lib.rs`, `runtime2/`). Not the machines under it.
Inputs: the port ledger (`docs/scratch/big-repo-port-ledger.md` on `stack/automata-82-port-ledger`, section 8, rows `F1`-`F81`, section 12 rows `C5`, `C12`, `C14`, `C32`), `big-hive-sync-waiters.md`, `big-hive-hub-accounting.md`, ADRs 063-070.

Settled by the operator (not re-argued here): opening a document takes options (interest is one), so there is no `get_doc_for_projection`; the public agent is dropped; the patch change feed, the domain listener and `with_document_with_origin` are dropped; `automerge_heads` is the name for "frontier / materialized heads"; `hidden_parts` is dropped; one service-shaped facade with an acting `Individual` argument; `sync_doc_with_peer` returns `SyncDocReceipt::{Applied, Stored, Pending{blocked}}`; `sync_keyhive_with_peer` returns after ingest and after the Hub hears of epoch moves; the errors are `Draining` and `Disconnected`; the outbox is not the hive's.

## 0. How to read this

Every proposal says what it replaces, who calls the old thing today, and what it costs. Points that need the operator are marked **DECIDE** and collected in "Operator decisions". Anything the ledger says that the code at `7dcce3ed` contradicts is in the last section.

"Callers" means production code in `big_cabinet`, `big_node`, `big_blobs`, `day_cli` (and `daybook_core`, which ADR 064 line 132 calls legacy and ignored). Tests are not listed. `nothing but big_hive_web` consumes `big_hive` today, so every row marked "changed" or "proposed" is a change that a migration of the other crates will meet.

## 1. Every old facade item, its callers, its fate

Fates: **ported** (same meaning, same shape), **changed** (same job, new shape), **dropped** (who decided), **proposed** (designed in this document, section in brackets).

### 1.1 Lifecycle, configuration, storage

| Old item | Callers | Fate |
|---|---|---|
| `BigRepo`, `SharedBigRepo`, `boot`, `BigRepoStopToken::stop` (F1-F3) | node `lib.rs:510,842`; cabinet `index.rs`; blobs; day_cli through node | **changed**: `BigHive<D>::open(embedder, config)` and `shutdown(self: Arc<Self>)`. Storage faults panic instead of returning `Err` (`facade.rs:636`). |
| `Config` (F4) | day_cli `context.rs:480-488`; node; cabinet; blobs | **changed**: `Config { hub, coordinator, keyhive, backoff, actor_base, heads_scope }` (`facade.rs:253`). |
| `Config::scope_key` (F4a) | day_cli `context.rs:483` (the constant `"day"`); node `lib.rs:225-358`, `peers/access.rs`; blobs `workers.rs:138`, `permissions.rs` | **dropped**, proposed here [A5]. **DECIDE** D7. |
| `Config::hidden_parts` (F4b) | day_cli `context.rs:484` (empty); blobs and cabinet tests (empty) | **dropped** (operator). Note: not dead in old big_repo, see the last section, item 3. day_cli's `hidden_parts: default()` line goes with it. |
| three `*_group_scope` knobs, `set_automerge_frontier_group_scope` (F4c) | day_cli `context.rs:486-488` (defaults) | **changed**: one `Config::heads_scope` and `BigHive::set_heads_scope/heads_scope` already exist (`facade.rs:815,822`, `scope.rs`). The causal-checkpoint and group-part scopes have no counterpart by design (`scope.rs` "The other two scopes"). |
| `keyhive_change_notifs` (F4d) | tests | **dropped** (ADR 069 line 69). |
| `Storage`, `KeyhiveFiles` (F5), `database()` (F12) | node `lib.rs:174`; blobs `permissions.rs:66`; node `peers/access.rs:56` | **changed**: the embedder owns the database and keys (`Embedder`, `facade.rs:225`). |
| `local_peer_id()` (F6) | cabinet `peer_net.rs`, `drawer/discovery.rs`; blobs `workers.rs:190`, `permissions.rs`, `admission/project.rs`; node `peers.rs:347` | **changed**: the caller already holds the `IndividualId` it acts as; `BigHive::individuals()` lists them (`facade.rs:944`), `ServingNode::individual()` names a node's. No `local_peer_id`. |
| `shared_part_store`, `frontier_part_store` (F9, F10) | cabinet `peer_net.rs:65`, `index/datum_set.rs:1048`; blobs `workers.rs:332`; node `peers.rs:366` | **changed**: `ServingNode::part_store()` and `BigHive::frontier_part_store()` (`facade.rs:853`). |
| `derived_part_store` (F11), `big_sync_store_snapshot` (F13) | daybook only; tests | **dropped** (ADR 064 line 132; ADR 069 line 69). |
| `BigRepoSyncBackend`, `BACKEND_ID` (F8) | node `peers.rs:48`; cabinet `peer_net.rs:12` | **changed**: wired inside `serve` (`HiveSync`); not an embedder surface. |

### 1.2 Keyhive, membership, agents

| Old item | Callers | Fate |
|---|---|---|
| `keyhive() -> &BigKeyhiveHandle` (F7) and its wrapper types (F75) | blobs `permissions.rs:28`, `workers.rs:193`, `admission/project.rs:30`; node `peers/policy.rs:123`, `peers.rs:839`; cabinet `drawer/create.rs:50` | **dropped as a handle**; its questions are **proposed** as four reads [A4]. `agent_access_on` and `can_write` are **ported** (`net.rs:1298`). |
| `get_group_by_id` (F14), `keyhive_agent_for_peer` (F18) | cabinet `drawer.rs:863,1021`, `drawer/principal.rs:19,28` | **proposed**: one `known_as` read [A4]. |
| `documents_in_group` (F25) | no production caller | **dropped** (no caller; ledger agrees). |
| `has_keyhive_document` (F26) | cabinet `doc/pipeline.rs:509` | **changed**: `doc_head_state(&id).is_some()` answers it without starting the document (`facade.rs:1124`). |
| `local_keyhive_agent` (F15), `add_admin_member_to_*` (F19) | node `peers/policy.rs:122` | **dropped**: the `IndividualId` is the agent; `Power::Admin` is public. |
| `local_keyhive_contact_card`, `receive_keyhive_contact_card` (F16, F17) | blobs `permissions.rs:233`; day_cli `cmds/devices.rs:51` | **ported** with `by` (`net.rs:1267,1283`). |
| `create_group_with_parents`, `add_member_to_group`, `remove_member_from_group`, `grant_doc_access`, `revoke_doc_access` (F20-F24) | cabinet `drawer/create.rs:271`, `drawer/add_child.rs`, `add_doc.rs`, `remove_doc.rs`, `principal.rs`; blobs `permissions.rs:244,268` | **ported** with `by` (`facade.rs:1143-1240`). They return at local commit; the old reconciliation wait is gone. Error type changes [A7]. |
| `wait_for_keyhive_reconciliation` (F27) | day (legacy) | **dropped**: membership rows are written in the keyhive transaction. |
| `sync_keyhive_with_peer` on `BigRepo` and on the connection (F28, F55) | no production caller outside tests (day bootstrap is legacy) | **ported** by operator decision: `BigHive::sync_keyhive_with_peer(by, peer)` and the `ServingNode` form (`facade/sync.rs`). The ledger calls it dropped; it was built after the ledger. |
| `KeyhiveAccessRevisionStore`, `KeyhiveAccessDelta` and friends (F71) | node `peers/access.rs`, `peers.rs:571,885`; blobs `permissions.rs:3-7,86` | **proposed** [A4]. **DECIDE** D5. |

### 1.3 Documents, identity allocation, head state, sync, interest

| Old item | Callers | Fate |
|---|---|---|
| `create_doc`, `create_doc_with_parents(initial, parents)` (F29) | production only in test boots (cabinet `index.rs`, blobs `permissions.rs`); day (legacy) | **changed**: one `create_doc(by, NewDoc)` [A2]. |
| `allocate_id`, `reserved_doc_ids`, `abandon_allocation`, `commit_reserved` (F30, F31, F33, F34) | cabinet `doc/create.rs:57,76`, `doc/branch.rs:91,126`, `doc/pipeline.rs:375,515,525` | **proposed**: `reserve_doc()` returns an in-memory `DocReservation`; the other three disappear [A3]. **DECIDE** D2. |
| `commit_id(id, content, initial_keys, coparents)` (F32) | cabinet `doc/create.rs:86`, `doc/branch.rs:135` | **proposed**: `create_doc(by, NewDoc{reservation, content, parents})` [A2]. `initial_keys` dropped (believed unneeded, to verify). |
| `content_keys` (F61) | day (legacy branching) | **dropped** with `initial_keys` [A2]. |
| `get_doc(&id)` (F35) | cabinet `doc.rs:466`, `index/datum_set.rs:945`; big_hive_web `worker.rs:165` | **changed**: `get_doc(by, &id, OpenOptions)` [A1]. |
| `get_doc_for_projection` (F37) | cabinet `index/datum_set.rs:945,1020` | **dropped** (operator): `OpenOptions { interest: false }` [A1]. |
| `interest`, `DocInterest` (F46) | cabinet `doc/observe.rs:95`, `doc/availability.rs:239`; blobs `admission/runtime/observe.rs:61,89` | **proposed**: `OpenOptions { interest: true }` plus handle `availability` [A1]. **DECIDE** D1. |
| `sync_demand`, `DocSyncDemand` (F44) | cabinet `doc/availability.rs:75,240` (wire field `syncDemand` in `big_cabinet_core/doc/availability.rs:23`) | **proposed**: `BigHive::interests(by)` watch [A1]. |
| `drive_sync_demand`, `DocSyncDemandDriver` (F45) | node `peers.rs:425` | **dropped as an embedder call**: the Hub's `Interest` and `Sessions` machines do it inside `serve`. Per-document object routes are not served yet (`facade/content.rs:34-39`): a gap, not a decision [A1]. |
| `doc_head_state`, `inspect_doc_head_state`, `DocHeadState`, `MaterializationState` (F38, F39) | cabinet `doc/availability.rs:63,256` | **changed**: `doc_head_state` (revisions) stays (`facade.rs:1124`); cabinet's usability field maps to a new `Availability` read [A1]. |
| `contains_sedimentree_id`, `doc_payload_heads` (F40, F41) | day (legacy) | **dropped**: `doc_head_state(..).is_some()`, `doc_ids()`. |
| `sync_doc_with_peer`, `_receipt`, `SyncDocReceipt`, `SyncDocError` (F42, F43) | no production caller outside tests; day bootstrap (legacy) | **ported** by operator decision (`facade/sync.rs`). Receipt vocabulary changed as the operator settled. Error type [A7]. |
| `inspect_stored_doc_blobs`, `document_sync_snapshot`, `document_sync_diagnostics` (F47-F49) | tests | **dropped** (ADR 064 lines 50-55; ADR 069 line 69). |
| `subscribe_local_listener`, `BigRepoLocalNotification` (F56) | cabinet `doc/availability.rs:233`, `index/datum_set.rs:1079` | **changed**: availability wake-ups come from the handle's availability watch [A1]; the datum index follows the frontier part store (ADR 063). |
| `AutomergeFrontier*` (F70) | cabinet `index/datum_set.rs:18-21,1048`; blobs `workers.rs:25-28,332` | **changed**: `frontier_part_store()` exposes the rows; the typed event/selector API is not rebuilt in the hive. Named `automerge_heads` in the facade (section 2 rule 6). |
| `automerge_doc_obj_id`, `automerge_obj_to_doc_id` (F74) | blobs `workers.rs:435` | **proposed**: a fn on the frontier parts [A6]. Small. |
| `ephemeral()`, `BigEphemeral` (F59) | none outside big_repo | **changed**: `ServingNode::ephemeral()` (`net.rs:1588`). |

### 1.4 Connections

| Old item | Callers | Fate |
|---|---|---|
| `open_connection_iroh`, `accept_connection_iroh` (F50, F51) | node `peers.rs:698,309`; cabinet `peer_net.rs:130,31` | **changed**: `ServingNode::connect/accept(transport, rpc)`; the embedder owns the transport (`net.rs:1608,1637`). |
| `BigRepoConnection`, `ConnFinishSignal`, `is_closed`, `stop` (F52-F54) | node `peers.rs:289,540,568,723` | **partly ported**: `connect/accept` return a `Connection`, and `ServingNode::close_connection(&Connection)` is the per-connection stop (`net.rs:201,1668`). **Still missing**: an end signal to the embedder and a liveness query. Not designed here (needs the operator: D8). |

### 1.5 Handle

| Old item | Callers | Fate |
|---|---|---|
| `BigDocHandle`, `document_id()` (F60) | cabinet, day | **changed**: not `Clone`, carries `individual()` (`facade.rs:1288-1320`). |
| `with_document_read`, `export` (F64, F65) | cabinet `doc/create.rs:90` and 12 more; blobs (12 sites) | **changed**: run on the document's loop, fallible (`Rejected`). |
| `with_document`, `reconcile_prop_with_actor`, `hydrate_path[_at]` (F66, F68, F69) | cabinet `index/datum_set.rs:959`, `doc/write.rs`; day_cli `cmds/dump.rs:7` | **changed**: `with_document`, `edit(DocEdit)`, `ingest(changes)`; autosurgeon is the caller's (`facade.rs:1351-1402`). |
| `with_document_with_origin` (F67), change listener (F57), domain listener (F58) | none | **dropped** (operator). |
| `is_partially_decrypted`, `current_causal_epoch` (F62, F63) | none (tests) | **dropped**; `availability` says `Parked` [A1]. |
| test seams `wait_for_quiescence*`, `hold_hub_events`, `fail_next_doc_lookup`, runtime seams (F77-F81) | tests | **dropped** (ADR 064 line 132; ADR 069 line 69). |

### 1.6 New in big_hive

`register_individual`, `individuals`, `individuals_with_access`, `keyhive_events_for`, `doc_ids`, `until_evicted`, `migrations`, `serve`, `ServingNode`, `DocEdit`, `ingest`, `subscribe`, `set_heads_scope`. They stay.

## 2. The shape: six rules every call follows

The facade is a service over many individuals. These rules decide every signature below, so the surface does not grow by exception.

1. **A call that acts takes `by: IndividualId` first.** Reads that are about the hive's shared state (the Keyline, the registry) take none: `agent_access_on`, `doc_ids`, `known_as`.
2. **A document is named by `DocumentId`, always.** The hive's `u64` never leaves (`facade.rs` "Documents").
3. **Keeping a document running is a hold.** A `BigDocHandle` is the only hold. What the hold asks of the hive (read-only, or also wanted from peers) is its options. There is no second kind of guard.
4. **Observation is a state query plus a wake-up.** Every watch hands back state to re-read, never a patch. State queries are snapshots. There is no repo-wide event feed; consumers that follow many documents follow a part store (ADR 063).
5. **A condition of the world is a typed error; a bug panics.** Acting as an unregistered individual, using a handle after shutdown, and a storage fault panic. Draining, a disconnected peer, a locked keyring and a refused operation are values [A7].
6. **Names:** `automerge_heads` is the word for the heads of a document's materialized copy (what `DocHeadState::frontier_rev` stands for and what `frontier_part_store` carries). The sedimentree's heads stay "tree heads". The words "frontier", "materialized heads" and `MaterializationState` leave the facade.

## Area 1: opening, interest and sync demand

### What exists

The Hub already has the machine: `Held` (demand: the document runs) and `Lease` (interest: demand plus a route to eligible sessions, 30 s grace after the last drop, `hub.rs:257,324`), `availability(doc) -> Availability::{Missing, Pending, Parked, Ready}` and `ready(doc)` (`hub/driver.rs:588-606,728-737`). `BigHive` uses only `Held`: `get_doc` calls `hub.open` (in `facade.rs`). `lease` is unused outside tests (`e2e/hub_driver.rs:801,858`).

### Proposal

```rust
#[derive(Clone, Copy, Default)]
pub struct OpenOptions {
    /// Count this hold as interest: the document is wanted, so the Hub keeps it routed to
    /// the sessions that may serve it for as long as the handle lives and 30 s after.
    /// `false` keeps the document running and asks nothing of peers: a projection or an index.
    pub interest: bool,
}

impl<D: SqliteDb> BigHive<D> {
    pub async fn get_doc(self: &Arc<Self>, by: IndividualId, id: &DocumentId, options: OpenOptions)
        -> Result<DocLookup<BigDocHandle<D>>, Draining>;

    /// Where the document stands for `by` now. Starts nothing; `Missing` if the hive holds nothing readable.
    pub async fn availability(&self, by: IndividualId, id: &DocumentId) -> Availability;

    /// The documents `by` holds interest in right now. Old `sync_demand`.
    pub fn interests(&self, by: IndividualId) -> watch::Receiver<Arc<BTreeSet<DocumentId>>>;
}

impl<D: SqliteDb> BigDocHandle<D> {
    /// Availability now and each change (wake-up, then re-read). Old `DocInterest::readiness`.
    pub fn watch_availability(&self) -> watch::Receiver<Availability>;
    /// Wait for `Ready`. Does not end for a document that stays missing, pending or parked.
    pub async fn ready(&self) -> Result<(), Draining>;
}
```

`get_doc_for_projection` becomes `OpenOptions { interest: false }`, the default. `interest(doc)` becomes `OpenOptions { interest: true }`. Dropping the handle drops both guards. Interest is declared by opening and withdrawn by dropping; there is no separate call, so a caller cannot hold interest without also holding the document (the old `DocInterest` held a worker lease too, `big_repo/interest.rs:15-18`; it was `Clone` and handle-less, which D1 option B would keep).

`Availability` replaces cabinet's `MaterializationState` mapping one to one: `NoLocalContent` is `Missing`, `PendingMaterialization` is `Pending` or `Parked`, `Usable` is `Ready`.

### Relation to old `sync_demand` and `drive_sync_demand`

- `sync_demand()` was the set of documents with a live lease. `interests(by)` is the same set, per individual, typed. Cabinet keeps its `syncDemand` wire field only if the wire keeps it (D1b).
- `drive_sync_demand(&worker, peers)` fed that set to big_sync as per-object routes. In big_hive the Hub's `Interest` and `Sessions` machines do the feeding inside `serve`, so the embedder drives nothing and `big_node/peers.rs:425` goes.
- **The honest gap.** The content path serves only whole-part routes: "object routes ... are accepted and do nothing" (`facade/content.rs:34-39`). So today an interest changes keep-alive and the demand set, and fetches nothing that the part pull would not fetch anyway. ADR 066 section 4 promises per-document routes for interest ("for a document nobody has yet an object route stays open"). That is implementation work under this facade, not a facade change; this document does not close it.

### The open question: interest in a document the hive does not hold yet (**DECIDE** D1)

Cabinet's `observe_availability` and blobs' discovery both take interest in documents they have not synced yet, and wait. `get_doc` says `Missing` for those today, and the Hub needs a `DocId` to lease, which the registry gives only to founded or received documents (the registry law, `facade.rs` "Documents").

- **A (recommended).** With `interest: true`, `get_doc` never says `Missing`: it names the view with an in-memory loan (as `directory.lend` does for a caller's pull, `facade/directory.rs:257`) and returns a handle whose `availability` is `Missing` until content arrives, and whose reads wait, exactly as the facade already says for a held-but-unreadable or key-parked document. The registry law is untouched: no row is written, `doc_ids()` does not list it. `Missing` stays a result only of `interest: false`.
- **B.** A separate `want(by, id) -> Want` guard that is only interest (no handle). Honest about "I do not hold it", but it is the second kind of guard rule 3 forbids, and it duplicates `availability` and `ready` on `Want`.
- **C.** Interest only for held documents; callers that want an unheld document poll `get_doc`. Loses the case that justified interest.

A is smallest on the surface and uses what the facade already says about unreadable documents. Its cost: a handle on a document nobody holds starts a Document machine over an empty tree, which needs checking against the Hub's laws (a `Document` for a doc with no tree has not been exercised; the Hub's `demand` does start one for any `DocId`).

### Small Hub additions this needs

A watch of availability (the Hub has the snapshot and `ready`, not a watch), and the set of leased documents as a watch (the `Interest` machine holds it). Both are reads of existing state.

## Area 2: create from content, and whole-document import

### What the old path guaranteed

`commit_id` (F32) staged the record in the reservation row, created the keyhive document from the reserved signer, persisted events and the sedimentree, materialized, and deleted the reservation last, so a crash at any step was finished by `commit_reserved`. The founding was five steps and the reservation row was the recovery record. `create_doc(initial)` (F29) was the same with a fresh id. Content was the whole `Automerge`, and `initial_keys` carried the content keys of a forked document.

big_hive founds a document atomically (`facade.rs:1038`: "one atomic transaction in keyhive", registry row in the same transaction, runs to its end if the future is dropped) but **empty**. Content comes as a second transaction through `get_doc` and `edit`. Ledger C14 and C32 are this gap.

### One path

C14 (founding with content) and C32 (importing an existing Automerge history) are the same operation: the document's first history is a whole `Automerge`.

```rust
pub struct NewDoc {
    /// Principals made admins in the founding itself (as `create_doc_with_parents` did).
    pub parents: Vec<Identifier>,
    /// The document's first history. `None` is an empty document.
    pub content: Option<automerge::Automerge>,
    /// The identity to found under; `None` draws a fresh one. See area 3.
    pub reservation: Option<DocReservation>,
}

pub async fn create_doc(&self, by: IndividualId, new: NewDoc) -> Result<DocumentId, MembershipError>;
```

This replaces `create_doc` and `create_doc_with_parents` (breaking them is right: AGENTS.md says change the interface, not shim it). It returns the id, as now, because a founding that finishes after its future is dropped cannot hand back a handle; the caller opens one with `get_doc`.

### The guarantee, and the one hard part

**The guarantee:** after `create_doc` returns, or after a crash at any point, the document either does not exist, or exists with all of `content` stored. No empty-but-registered window.

**How** (**DECIDE** D3):

- **A (recommended).** The founding transaction carries the genesis. Under keyhive's lock, after it generates the document, the instance encrypts `content`'s changes in causal order as one chain (the same keys-chained batch ADR 065 section 10 prescribes for a burst), and the same transaction writes the tree rows, the fragments (the imported history is stored already split at fragment boundaries, ADR 065 section 10) and the registry row. Precedent for one transaction shared by machines: the Keyline is already routed into the keyhive driver's transaction (`facade.rs` `routed_keyline`). The hard part: the tree rows are written today by the executor, not the keyhive driver, so the driver needs the executor's plan for a founding. That is a change in the machines, to be designed by whoever builds it; the facade signature above does not depend on how.
- **B.** Two transactions with a hidden state: found with a durable "genesis pending" marker, `doc_ids()` and `get_doc` treat the document as absent until `ingest` of the content lands, recovery re-runs. That brings back a reservation-shaped row and the recovery API the old facade had. Rejected unless A proves unbuildable.
- **C.** Keep two steps and tell callers to make them idempotent (derive the key from the command id, see D2 option B). Shifts the guarantee to every caller; cabinet would need to keep the staged content, which is what its reservation row did.

### What import means for authors and keys

- Every imported change is stored in a commit **signed by `by`**, the founder. ADR 070 judges authors by the signing key of the sedimentree commit (`translate.rs:28`; `backend.rs` header), so history authored by other automerge actors still applies: the founder holds Edit. The automerge actors inside the changes are kept as they are.
- `initial_keys` and `content_keys` (F61, F32) existed to seed the keys of a forked document's causal predecessors. Re-encrypting the whole history under the new document's own epoch, as one chain, makes each predecessor's key a product of the batch itself, so no key of the old document is needed. **Believed, not verified**: the implementer of A confirms it against the pinned keyhive's causal-envelope rules. If wrong, the signature gains `keys: Vec<(ContentRef, [u8; 32])>` and nothing else changes.
- Import into an *existing* document is `BigDocHandle::ingest(changes)` (`facade.rs:1402`), already there, all-or-nothing and idempotent.

## Area 3: id reservation

Cabinet's need is real and narrow. It writes the id into its command ledger before founding (`doc/create.rs:57-58`: `allocate_id`, then `commands.set_document`) and the **content itself contains the id** (`Plan { document: &doc_id, ... }`, `branch_key(&branch)` in `doc/branch.rs:91-105`). So the id must be known before the content is built. That is the whole requirement.

What the old durable reservation row bought beyond that was crash recovery of the half-founded window (`commit_reserved`). With atomic founding (area 2) that window does not exist, so the row has nothing left to protect.

### Proposal (**DECIDE** D2)

```rust
/// An identity to found under. Holds a fresh signing key in memory. Nothing durable.
pub struct DocReservation { /* private: the key */ }
impl DocReservation { pub fn id(&self) -> DocumentId }

impl<D: SqliteDb> BigHive<D> {
    pub fn reserve_doc(&self) -> DocReservation;   // no `by`, no IO, no row
}
```

Dropping a reservation abandons it: nothing was written, so `abandon_allocation` and `reserved_doc_ids` have nothing to do. `create_doc` consumes it. A crash between `reserve_doc` and `create_doc` loses the key, and the id is simply never founded.

Cabinet recovery (`doc/pipeline.rs:360-400,495-540`) collapses to one test, and the cabinet's own ledger already decides what to do with each case:

| Command row | Old | New |
|---|---|---|
| `Pending`, no document recorded | discard | discard |
| `Pending`, document recorded, no keyhive document, reservation open | `abandon_allocation`, discard | `doc_head_state(&id)` is `None`: discard |
| `Pending`, document recorded, keyhive document exists, reservation open | `commit_reserved` | cannot occur: founding is atomic with content |
| `Pending`, document recorded, keyhive document exists, no reservation | open a handle | `doc_head_state(&id)` is `Some`: open a handle |

`has_keyhive_document` becomes `doc_head_state(..).is_some()`, which starts no document (`facade.rs:1124`), answering the old objection that a handle-based answer would start a worker.

**Alternative B (idempotent derived key).** `reserve_doc` derives the key from a caller-supplied command id and the individual's seed, so a retry after a crash computes the same id and the founding is a no-op if it committed (the keyhive driver already answers `created: false`, `keyhive_driver.rs:215-232`). It needs no state at all. Two problems: the facade does not reach that path today (`create_doc_with_parents` asserts `created` and `directory.reserve` asserts the document is new, `facade.rs:1038-1075`, `directory.rs:237-247`), and it would need the seed from the embedder on every reservation. It is the right answer if cabinet later wants to retry creates without keeping content. Not needed for the cabinet's recovery as it is.

## Area 4: agent and card lookups, and the access-delta stream

For each old read, who calls it, and where it belongs.

| Old read | Caller and use | Where | New |
|---|---|---|---|
| `get_group_by_id(id)` | cabinet `drawer.rs:863,1021`, `drawer/principal.rs:28`: refuse a forged or unknown group id; the returned group object is only passed back to membership calls, which now take `GroupId` | facade | `known_as` |
| `keyhive_agent_for_peer(peer)` | cabinet `drawer/principal.rs:19`: is this peer a known agent (a card was received) | facade | `known_as` |
| `agent_access_on(agent, resource)` | cabinet `drawer/discovery.rs`; blobs `admission/project.rs:30` | facade | **ported** (`net.rs:1298`) |
| `can_write(agent, doc)` | blobs `workers.rs:193` | facade | `agent_access_on(..) >= Edit`, no new call |
| `direct_access_on(group, doc)` | cabinet `drawer/create.rs:50`, three sites: is this document a direct admin member of the metadata group | facade | `members_of` |
| `agents_for_membered(doc)` | blobs `permissions.rs:28`: who may read this inventory, to set the big_sync part members | facade | `members_of` |
| `membered_for_agent(local)` | node `peers/policy.rs:123`: the groups and documents the local agent is in, to ask peers for them | **gone** | one part per principal replaces "wanted" (`facade/content.rs` "What a connection starts"): the part to pull is our own principal's |
| `groups_with_member(keyhive, peer, groups)` | node `peers.rs:839`: which wanted groups the peer is in, to set routes | **gone** | same reason |

So the node's two reads are not ported: its job was to compute per-group routes, and the hive's content path pulls the principal's single part. Three reads remain, and they are one idea, "what does the Keyline say":

```rust
pub enum Known { Agent, Group, Document }
impl<D: SqliteDb> BigHive<D> {
    /// What the hive knows `id` as, if anything: an agent whose card some individual received,
    /// a group, or a document. Hive-wide: every individual knows a received card (`net.rs:1283`).
    pub async fn known_as(&self, id: Identifier) -> Option<Known>;

    /// The members of each resource and their power, from one Keyline snapshot (the read
    /// `individuals_with_access` already makes, `facade.rs:957`). `individuals_with_access` stays
    /// as the registered-individuals filter of it.
    pub async fn members_of(&self, resources: &[Identifier], reach: Reach) -> Vec<Vec<(Identifier, Power)>>;
}
pub enum Reach { Direct, Flattened }   // cabinet needs Direct; blobs needs agents through groups
```

Two reads on the facade, not a handle. **Verify before building:** that the Keyline can tell kinds apart for `known_as` (keyhive's serve has "is known agent"), and whether `members_of` as the Keyline exposes it is direct or flattened (`Reach` exists because the two callers want different answers).

### The access-delta stream (**DECIDE** D5)

`KeyhiveAccessRevisionStore` (F71) is a durable, revisioned, selector-based stream of who gained or lost access, with retention and walker resume. Its callers: node `peers/access.rs` (recompute a peer's parts when a grant lands) and blobs `permissions.rs` (re-seed an inventory part's members when access to the inventory changes). It does not belong in the facade as a store with its own selector API.

Both callers are level-triggered after boot: blobs calls `seed_known` from live keyhive state before it walks deltas (`permissions.rs:41-55`), and node's own doc says "a peer that connects later computes its parts from live keyhive state, so nothing is owed for a delta the actor never saw" (`access.rs:38-42`). A wake-up plus the state read `members_of` is enough, and the node's use disappears with `wanted` above.

The wake-up cannot be the Hub's `Notice::EpochMoved`, which lists "only documents the machines named" (`keyhive_driver.rs:419-424`): blobs' inventories need not be loaded. It should be the shape the facade already uses for heads (ADR 063):

- **A (recommended).** A local-only part in the part store that the keyhive driver writes in the **same transaction** as the membership change, one object per subject (document or group), its revision bumped when that subject's members changed. Exposed as `access_part_store()` beside `frontier_part_store()`; consumers follow its rev stream with the delta walkers they already use. Durable, resumable, no new mechanism, and the transaction rule gives read-your-writes.
- **B.** A `broadcast::Receiver<AccessMoved>` on the hive. Cheap, not durable; a lagged receiver must rescan everything, and a consumer that misses a notice across a restart relies on its boot reseed. Acceptable for blobs as it is; wrong if anything wants exactly-once.
- **C.** Port the old store. Rejected: it is the old admission log under another name.

## Area 5: `scope_key`

### What it did

`scope_key` isolated several `BigRepo`s sharing one SQLite database: it named the repo's frontier and derived store scopes (`lib.rs:472,486`) and was the prefix consumers put on their own state (`{scope_key}:big-blobs-permissions-v1`, `{scope_key}:big-node-peers-v1`; `big_blobs/permissions.rs:58-67`, `big_node/peers/access.rs:36-47`). Its tests: `repos_with_distinct_scope_keys_share_a_database` (`big_repo/test.rs:3877`), and big_node's two-nodes-one-database arrangement (`big_node/lib.rs:92`).

### Is day_cli's use legacy?

Yes. day_cli passes the constant `"day"` (`context.rs:483`) for one repo in one directory. Nothing there shares a database. The multi-repo-per-database use survives only in tests and in `big_node`'s documented option.

### The equivalent under big_hive

**None, by construction.** One hive per database (`BigHive::migrations()` is unscoped, `facade.rs:617`), and several tenants in one hive are *individuals*, which already partition views, keys and nodes. The heads scope is not a replacement: `GroupScope` chooses which documents of **one** hive are hydrated and have their `automerge_heads` published (`scope.rs`), it does not separate tenants.

What the old prefix did for consumers is real and moves with the consumer: a consumer that keeps its own walker state or cursors in the hive's database names it with a fixed constant of its own (`big-blobs-permissions-v1`), plus the `IndividualId` where the state is per individual. Under multi-identity, per-individual state is the right grain: a node's peer-access cursor is per served individual, which `scope_key` could never express.

**DECIDE** D7: confirm "one hive per database" as a rule, so `scope_key` leaves `big_node::Config` and day_cli's line goes. If two hives must ever share a database, `migrations()` and every table become scoped, which is a large change to take on deliberately, not by leaving `scope_key` around.

## Area 6: the ciphertext store

**Nothing outside the decrypt path needs it, and nothing outside `big_repo` ever did.**

- The old `NativeCiphertextStore` (`runtime2/native.rs:158-340`) is private to `runtime2` and used only by `try_causal_decrypt` (ledger C11). No crate outside `big_repo` references it (`rg CiphertextStore src` outside `big_repo`: only `big_hive` itself). The "ciphertext" hits in `big_blobs` and `big_cabinet` are blob encryption and sealed keys, unrelated.
- In big_hive the keyhive's `MemoryCiphertextStore` is the keyhive instance's type parameter (`facade.rs:426-433`, `keyhive_driver/hive.rs:652,662`), and the causal decrypt builds a store of the batch's own closed items per call (`hive.rs:1030-1035`, `try_causal_decrypt_from_keys`).
- Ledger C12 says it is "missing together with C11" and that decrypt is non-causal; both are stale at `7dcce3ed` (last section, item 6). The four old store tests (durable `mark_decrypted`, cache identity, fragment-over-loose, plaintext-blob rejection) tested a cache that is gone, not a facade promise.

Fate: **not a facade item.** Nothing to add. Delete the C12 row.

`automerge_doc_obj_id` and `automerge_obj_to_doc_id` (F74, blobs `workers.rs:435`) are the one real leftover of that family: blobs maps a document id to the frontier object key. That is a function of `frontier_part_store`'s layout, so it belongs next to it: `BigHive::heads_object(id: &DocumentId) -> ObjKey`, beside `frontier_part`. **DECIDE** D6 if the operator prefers blobs to read the key from the part instead.

## Area 7: errors

### What there is now

`Draining` (Hub), `LockedError { Refused, Trapped }` (keyhive driver), `KeyUnavailable`, `NotFound`, `Rejected<O>` and `PlanError<E>` (writes), `SyncDocError` (`NotFound`, `Unauthorized`, `Policy`, `TransportError`, `Disconnected`, `Draining`), `SyncKeyhiveError` (`NotConnected`, `Lost`, `Failed`, `Draining`), `NetError`, `PublishError`. The same two conditions are spelled differently in different calls: "not connected" is `Disconnected` in one and `NotConnected` plus `Lost` in the other; "draining" is `Draining` in three types and `Trapped` in the fourth.

### Proposal

One rule, not one umbrella enum (an umbrella makes every caller match variants its call cannot produce):

- **Shared leaf conditions have one name and one type.** `Draining` (the hive is ending). `Disconnected` (the acting individual has no live connection to that peer, whether it never had one or lost it during the call: merge `NotConnected` and `Lost`; the call does not need the distinction, the caller reconnects either way). `KeyUnavailable` (the embedder's keyring is locked). `Refused` (keyhive refused a membership or founding operation; nothing changed).
- **Each call's error lists the leaves it can produce plus only the variants that carry an answer the caller acts on.**
- **`Trapped` leaves the type.** A storage fault panics the hive (the notice `pump` in `facade.rs`); a caller cannot act on it, and AGENTS.md says such faults crash. A driver that ended because the hive is shutting down is `Draining`.

```rust
pub struct Draining;  pub struct Disconnected;  pub struct KeyUnavailable;  // unit structs, `thiserror`

pub enum MembershipError { Refused, Draining }          // was LockedError. create_doc, grant, revoke, groups, cards
pub enum SyncDocError {                                  // operator-settled leaves + the pull's answers
    Draining, Disconnected,
    NotFound, Unauthorized, Policy { local_state: String }, Transport(eyre::Report),
}
pub enum SyncKeyhiveError { Draining, Disconnected, Failed(RoundFailure) }
// get_doc, `OpenOptions` opens, availability waits:  Result<_, Draining>
// register_individual, serve:                        Result<_, KeyUnavailable>
// handle reads/writes:                               Rejected<O> / PlanError<E>, unchanged
```

`Rejected` and `PlanError` stay: they are the typed channel for the caller's own failure (`Rejected::Aborted`). `expect("the hive cannot drain while a handle is held")` (in `BigDocHandle::edit`) stays the invariant that keeps `Draining` out of them.

**Needs the operator (**DECIDE** D4):** the settled sentence "the errors are `Draining` and `Disconnected`" reads two ways. If it means those are the two *connection-state* errors the sync calls share, the proposal above is that reading. If it means `SyncDocError` has *only* those two, then `NotFound`, `Unauthorized`, `Policy` and `Transport` have to go. The first three are real answers a caller needs ("this peer does not hold it", "we have no standing", "our own policy refused it"), and `Transport` is what remains of a pull that failed; collapsing them to `Disconnected` makes a refusal retry forever. I read it the first way.

## Operator decisions

| # | Decision | Recommendation |
|---|---|---|
| D1 | Interest on an unheld document: A (handle that waits), B (separate guard), C (held only). Also D1b: does the wire keep `syncDemand`? | A; keep `interests(by)` only if D1b is yes |
| D2 | Reservation: in-memory token (A), derived idempotent key (B), or durable row as before | A; B later if cabinet wants retry-without-content |
| D3 | How a founding carries content atomically: genesis in the founding transaction (A), hidden pending state (B), caller-idempotent (C) | A. Needs the founding to reach the executor's plan: the one hard implementation step |
| D4 | Reading of "the errors are `Draining` and `Disconnected`" (Area 7) | the shared-leaf reading; keep the pull's answers |
| D5 | The access feed: part-store rows written in the keyhive transaction (A), a broadcast (B) | A; B is acceptable for blobs alone |
| D6 | `heads_object` on the facade, or blobs reads the key from the part | on the facade |
| D7 | "One hive per database" as a rule, so `scope_key` goes | yes |
| D8 | The connection end signal and liveness query (F52, F53): node `peers.rs:289,540,568,723` still drive teardown from them. Not designed here | design as its own item with the node migration |

## Where the ledger disagrees with the code at `7dcce3ed`

1. **F28, F42, F43 are marked dropped; they are built.** `sync_doc_with_peer` and `sync_keyhive_with_peer` exist on `BigHive` and `ServingNode` (`facade/sync.rs`, commit `5737fd88`, `bbcb1d74`), with the receipt the operator settled. The ledger note that no sentence names the API as removed is moot.
2. **F4c says "no scope knob remains".** `Config::heads_scope`, `set_heads_scope` and `heads_scope` exist (`facade.rs:815-824`, `scope.rs`, commit `8bd5e632`).
3. **`hidden_parts` is not dead in old big_repo.** It is destructured as `_` at `lib.rs:458` in `boot_inner`, but `boot` already consumed it two screens earlier into the store (`lib.rs:360,371` to `store/sqlite.rs:403`), which hides parts from `summarize_parts` and the cursor paths (`store/sqlite/parts_cursors.rs:25,205,295`). It was live. Every production caller passes an empty set (day_cli `context.rs:484`; the stress hid `/seds`), so dropping it loses nothing in production, but the premise "dead" is wrong and the old stress used it.
4. **F6 and the big_hive column of F29-F40 are stale.** `local_peer_id()` does not exist; `create_doc`, `get_doc`, grants and groups take `by: IndividualId`; every `facade.rs` line cited in the ledger section 8 has moved.
5. **F52-F54 say `connect` returns the peer only and there is no per-connection close.** `connect` and `accept` return a `Connection`, and `ServingNode::close_connection(&Connection)` exists (`net.rs:201,1668`, commit `99611241`). The end signal and liveness query are still missing.
6. **C11 and C12 (decrypt) are stale.** Decrypt is causal at `7dcce3ed` (`keyhive_driver/hive.rs:1035`; `try_causal_decrypt_from_keys` over a per-batch store), and the checkpoint the ledger lists as "Not yet built" (F21, ADR 065 section 9) was built in `dab760f8` and `214c289c`. The `hive.rs:695` citation points at unrelated code.
7. **F34's claim "no test pins a crash mid-founding".** There is no such test, but the keyhive driver documents the idempotent reserved-key founding (`keyhive_driver.rs:215-232`) and returns `created: false` for it; the facade cannot reach that path because of two asserts (Area 3). A pinning test belongs to whoever builds D2 or D3.
8. **The ledger's `day_cli` line numbers are off by one**: `scope_key` and `hidden_parts` are at `context.rs:483-484`, not `484-485`.
9. **F29 "founds an empty document" is right, but F30's "no reserved state" understates the cost.** Cabinet's content embeds the document's own id (Area 3), so "no id before founding" is not a cleanup, it blocks create. That is why `reserve_doc` is in the design.
