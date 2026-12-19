# big_hive: the public facade, one design

Status: Design. Nothing was built or run. Read from the code at `7dcce3ed`; line numbers are of that tree.
Owner: lane 99 (facade design).
Updated: 2026-11-28 (revised after the operator's answers D1-D8)
Scope: `BigHive` and `BigDocHandle` (`src/big_hive/facade.rs`, `facade/{sync,net,content,edit,directory}.rs`) as the replacement for `big_repo`'s `BigRepo` facade (`src/big_repo/lib.rs`, `runtime2/`). Not the machines under it.
Inputs: the port ledger (`docs/scratch/big-repo-port-ledger.md` on `stack/automata-82-port-ledger`, section 8, rows `F1`-`F81`, section 12 rows `C5`, `C12`, `C14`, `C32`), `big-hive-sync-waiters.md`, `big-hive-hub-accounting.md`, ADRs 063-070.

Settled by the operator (not re-argued here): opening a document takes options (interest is one; interest is also first-class over documents, groups and group parts), so there is no `get_doc_for_projection`; the public agent is dropped; the patch change feed, the domain listener and `with_document_with_origin` are dropped; `automerge_heads` is the name for "frontier / materialized heads"; `hidden_parts` is dropped; one service-shaped facade with an acting `Individual` argument; `sync_doc_with_peer` returns `SyncDocReceipt::{Applied, Stored, Pending{blocked}}`; `sync_keyhive_with_peer` returns after ingest and after the Hub hears of epoch moves; the errors are `Draining` and `Disconnected`; the outbox is not the hive's.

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
| `Config::hidden_parts` (F4b) | day_cli `context.rs:484` (empty); blobs and cabinet tests (empty) | **dropped outright** (operator), nothing replaces it. What it did: `HostPartStore` refused remote peers' part reads of any listed part (`store/sqlite/parts_cursors.rs:25` `summarize_parts`, `:205` cursor pages, `:295` bucket walks, answering "unknown part"); a local reader of the store bypasses it. Its only non-empty user was the old stress (`/seds`). day_cli's `hidden_parts: default()` line goes. |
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
| `interest`, `DocInterest` (F46) | cabinet `doc/observe.rs:95`, `doc/availability.rs:239`; blobs `admission/runtime/observe.rs:61,89` | **proposed**: `BigHive::interest(by, Subject)` over documents, groups and group parts, with `Interest::{ready, changed, availability}` [A1]. |
| `sync_demand`, `DocSyncDemand` (F44) | cabinet `doc/availability.rs:75,240` (wire field `syncDemand` in `big_cabinet_core/doc/availability.rs:23`) | **proposed**: `BigHive::interests(by)` watch of `Subject`s [A1]. |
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

## Area 1: interest, over documents, groups and group parts

### What exists

The Hub already has the machine. `Held` is demand: the document runs. `Lease` is interest: demand plus a route to the sessions that may serve the subject, kept 30 s after the last drop (`hub.rs:257,324`). `availability(doc)` answers `Missing`, `Pending`, `Parked` or `Ready`, and `ready(doc)` waits for `Ready` (`hub/driver.rs:588-606,728-737`). `BigHive` uses only `Held`: `get_doc` calls `hub.open`. `lease` is unused outside tests (`e2e/hub_driver.rs:801,858`).

The Interest machine itself is generic: "It knows nothing about documents, blobs, keyhive or Keyline: the object key `K` and the session key `S` are type parameters" (`big_automata/sessions/interest.rs` header). The Hub instantiates it with `K = DocId`. That is why a second kind of subject is a change of `K`, not a second machine.

### What big_cabinet, big_node and big_blobs actually need

Read from the code, not from the ledger.

| Call site | What it does with interest | Subject |
|---|---|---|
| cabinet `doc/observe.rs:95` | A held poll takes `interest(doc)` for each anchor document and drops it when the poll ends. A comment says the grace is longer than `MAX_HOLD`, so a caller that keeps polling stays synced. It never waits on it. | document, **possibly absent** |
| cabinet `doc/availability.rs:239-290` (`observe_availability`) | Takes `interest(doc)`, then selects on: `wait_until_ready()` (once, to re-read local usability), `demand.changed()` (re-emit when `doc` enters or leaves the demand set), and the local listener (re-read on a local change). The snapshot is `{ local_usability, sync_demand }`. | document, **possibly absent** |
| cabinet `doc/availability.rs:63,75` (`get_availability`) | No interest. A snapshot: `inspect_doc_head_state` for usability and `sync_demand().documents().contains(doc)` for the flag. | document |
| cabinet `doc/e2e/capabilities.rs:1961` `a_held_document_poll_acquires_interest_in_an_absent_document` | The pinned behaviour: a held poll on a document the node has never seen puts it in `sync_demand().documents()` within 2 s, while the poll is still pending. | document, **absent by construction** |
| cabinet `index/datum_set.rs:945,1020` | Reads a document for projection and must not count as interest. | none: `get_doc` with `interest: false` |
| blobs `admission/runtime/observe.rs:61,89` | Keeps `HashMap<DocId, (DocInterest, watch::Receiver<bool>)>` for the drawer and inventory documents it discovers, and selects over every receiver's `changed()` to re-evaluate that document when it becomes usable. | document, possibly absent |
| node `peers.rs:425` | `drive_sync_demand(&docs, peers_rx)`: feeds the set of leased documents to big_sync as per-object routes. | document |
| node `peers.rs:806-852` with cabinet `drawer/mirror.rs` | `Drawers::mirrored()` answers `Mirrored { groups, docs }`: the meta, docs and sensitive **groups** of every mirrored drawer, and the descriptor document of each. The node intersects `groups` with the groups the peer is a member of (`groups_with_member`), turns each into a big_sync part (`group_part_id`) and calls `set_peer(parts, objects)`. It re-asks on a drawer change, on a doc arriving, and on every access delta. | **group parts**, and documents |
| node `peers.rs:885`, `PeersEvent::PartSynced` | A part is "fully synced" from a peer. | group part, a wait |
| cabinet `drawer.rs:863`, `drawer/principal.rs:28` | A group named in a descriptor may not be in keyhive yet: the drawer reports `MetadataRootStatus::Pending { "metadata group ... is not locally available" }` and retries. | **group**, a wait |

So the needs are: interest in documents the hive does not hold; interest in group parts, which today is the node's whole peer-routing job; a wait and a watch of readiness per subject; and a view of "what is wanted now" for the cabinet's `syncDemand` field. The group wait is a poll today (cabinet re-asks `get_group_by_id`); the part wait is a stat event.

### Proposal

One subject enum, one guard, one observation.

```rust
/// What a caller can want from peers. Named by keyhive ids, never by the hive's own numbers,
/// so a subject the hive holds nothing of is still nameable (no registry row is written).
pub enum Subject {
    /// A document: its tree, and the keys to read it. Held or not.
    Document(DocumentId),
    /// A group: the keyhive events that define it and its members, so that the hive knows it.
    Group(GroupId),
    /// The part of a principal (a group, or an individual): every document object in it, as
    /// one part route to each session that may serve it. `Group(g)` wants this part too.
    GroupPart(Identifier),
}

pub enum Availability {
    /// The hive holds nothing of the subject it can use.
    Missing,
    /// Content is here and being brought up to date, or a part is still being pulled.
    Pending,
    /// A document only: content is stored and some of it has no key yet.
    Parked,
    /// Usable and nothing is owed to it.
    Ready,
}

impl<D: SqliteDb> BigHive<D> {
    /// Want `subject`, as `by`. Held until dropped, and for the Hub's 30 s grace after.
    /// Works for a subject the hive holds nothing of.
    pub async fn interest(&self, by: IndividualId, subject: Subject) -> Result<Interest, Draining>;

    /// What `by` wants now: a snapshot and each change (a wake-up; re-read it). Old `sync_demand`.
    pub fn interests(&self, by: IndividualId) -> watch::Receiver<Arc<BTreeSet<Subject>>>;

    /// Where `subject` stands for `by`. Starts nothing, holds nothing.
    pub async fn availability(&self, by: IndividualId, subject: &Subject) -> Availability;
}

/// Held until dropped, and for the Hub's grace after. Holds the hive, so it is dropped before
/// `shutdown`, like a handle.
pub struct Interest<D> { /* the Hub lease, the demand-set count, the Hub's moves watch */ }
impl<D> Interest<D> {
    pub fn subject(&self) -> &Subject;
    /// Where the subject stands now.
    pub async fn availability(&self) -> Availability;
    /// Resolves when anything the standing may depend on moved since the last call: a wake-up,
    /// then re-read `availability`. (A watch of the value was the first draft; a wake-up keeps
    /// the rule that every watch hands back state to re-read, and needs no producer task.)
    pub async fn changed(&mut self) -> Result<(), Draining>;
    /// `loop { availability == Ready ? return : changed }`.
    pub async fn ready(&mut self) -> Result<(), Draining>;
}

/// `get_doc` takes the options the operator settled.
pub struct OpenOptions { pub interest: bool }   // default false: a projection or an index
pub async fn get_doc(self: &Arc<Self>, by: IndividualId, id: &DocumentId, options: OpenOptions)
    -> Result<DocLookup<BigDocHandle<D>>, Draining>;
```

`get_doc` with `interest: true` is `get_doc` plus `interest(by, Subject::Document(id))`, and the handle owns the guard (`BigDocHandle::interest()` borrows it). It says `Missing` for an absent document and takes no interest then. **That is an edge, and the doc names it so no caller trips on it:** a caller that wants an absent document calls `interest` first, waits on `ready`, and opens the handle after. `get_doc_for_projection` is `OpenOptions::default()`.

**As built (Area 1 is implemented on this branch).** The Hub's `Interest` machine is keyed by `hub::Subject`: `Doc(DocId)` for a view the hive holds, `Absent { by, doc }` for a document it holds no view of (named by keyhive id, so no registry row and no Document machine: the first draft's in-memory name loan was dropped because a Document started over a name that is later unmade would panic), `Group { by, group }` and `Part { by, part }`. `Subject` is not generic in the principal; `by` is the owner's 32 bytes, so two individuals' leases of one group are two subjects. A part route is a real `RouteUpdate` on the node's `PeerDriver` for the peer (the content path keeps them across a reconnect); a group's route is our own part, which every peer is already asked for. `Availability` of a part and a group reads the drivers' `Facts` (`Facts::synced`), which the node forwards to the Hub as `Peering::NetworkMoved` so `HubHandle::moves()` wakes every waiter.
What each subject means for the hive, and when it is `Ready`:

| Subject | The hive does | `Ready` when |
|---|---|---|
| `Document(id)` | Demands the view's Document if the hive holds it. Routes the object to eligible sessions (see the gap below). | The Hub's `Availability::Ready`: applied, nothing owed. |
| `Group(id)` | Needs a session to every peer that has standing on the group, so keyhive rounds run with it; implies `GroupPart(id)`. | The individual stands in the group (its effective power over it is at least `Relay`) **and** its own part is caught up on every routed session. |
| `GroupPart(p)` | Adds a part route for `p` on each eligible session; the content path's `PeerDriver` pulls it. | Every routed session's part driver has reported the part fully synced to the peer's advertised head, and at least one session is routed. |

Eligibility of a session for a subject is the Keyline's: a route exists only on a session whose peer and principal hold standing over the subject (Hub law 11, `hub.rs`). `Mirrored.groups` meeting `groups_with_member` is exactly that test, so the node's per-peer arithmetic (`apply`, `reapply`, `watch`, `wanted`) is replaced by the node holding one `Interest` per mirrored subject. That deletes `big_node/peers/policy.rs`'s `wanted` and the access-delta wake-up of `peers.rs:885` for this job.

### Mapping every cabinet, blobs and node call site

| Old call | New call |
|---|---|
| `repo.interest(doc)` (observe, availability, blobs) | `hive.interest(by, Subject::Document(doc))` |
| `interest.wait_until_ready()` / `ready()` | `interest.ready()`; then `hive.get_doc(by, &doc, OpenOptions::default())` for the handle |
| `interest.readiness()` (`watch<bool>`) | `interest.changed()` then `interest.availability() == Ready` |
| `repo.sync_demand().documents().contains(doc)` | `hive.interests(by).borrow().contains(&Subject::Document(doc))` |
| `demand.changed()` | `hive.interests(by).changed()` |
| `repo.inspect_doc_head_state(doc)` mapped to `LocalDocUsability` | `hive.availability(by, &Subject::Document(doc))`: `Missing` is `NoLocalContent`, `Pending` and `Parked` are `PendingMaterialization`, `Ready` is `Usable` |
| `repo.subscribe_local_listener(doc filter)` as a wake-up for usability | `interest.changed()` (usability only changes when availability does) |
| `repo.get_doc_for_projection` | `get_doc(.., OpenOptions::default())` |
| `repo.drive_sync_demand(worker, peers)` | gone: `serve` wires the Hub's Interest and Sessions machines |
| `Mirrored.groups` through `set_peer(parts)` | `interest(by, Subject::GroupPart(group))` per mirrored group |
| `Mirrored.docs` through `set_peer(objects)` | `interest(by, Subject::Document(doc))` per descriptor document |
| `get_group_by_id` poll until present | `interest(by, Subject::Group(id))` then `ready()` |
| `PeersEvent::PartSynced` | `Availability::Ready` of the `GroupPart` interest |

The pinned test `a_held_document_poll_acquires_interest_in_an_absent_document` is satisfied by `interest` for an absent document appearing in `interests(by)` at once, which needs the lease to be keyed by `Subject` and not by the hive's `DocId` (see below). The cabinet's `syncDemand` wire field stays only if the wire keeps it.

### What this costs in the machines

- **The lease key.** The Hub's `Interest<DocId, ..>` becomes `Interest<(IndividualId, Subject), ..>`. A `DocId` is a registry number given only to a founded or received document, so a lease on an absent one has none; the Hub's `demand` still uses `DocId` once the document is held. The Document's own interest count (`document/spec/document.qnt` `INTEREST`) is unchanged: the Hub forwards it for held documents only.
- **Standing for groups and parts** is a new input to `Interest::standing`: the pump already recomputes standing for documents on `Notice::EpochMoved`; it needs the same for the sessions that may serve a group or a part.
- **A part-synced fact.** `PeerDriver`'s `Facts` already emit the part-fully-synced stat that node reads as `PartSynced`; the hive must expose it per (session, part) so `GroupPart` readiness can be computed.
- **A watch of availability** and of the leased set, both reads of Hub state it already holds.
- Roughly 400-600 lines in `hub.rs`, `hub/driver.rs`, `facade.rs` and `facade/content.rs`, plus tests. One lane.

### The honest gap

The content path serves only whole-part routes: "object routes ... are accepted and do nothing" (`facade/content.rs:34-39`). So a `Document` interest today changes keep-alive and the demand set, and fetches nothing the part pull would not fetch anyway. ADR 066 section 4 promises per-document routes for interest ("for a document nobody has yet an object route stays open"). `GroupPart` interest is not affected: part routes are what the content path does. Per-document object routes are implementation work under this facade, not a facade change, and this document does not close it.

### Decision still open (**DECIDE** D1b)

Does the wire keep `syncDemand`? If not, `interests(by)` goes, and cabinet reads `availability` only.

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

**How (D3, settled by the operator):** the founding transaction carries the genesis. Under keyhive's exclusive lock, after it generates the document, the instance encrypts `content`'s changes in causal order as one chain (the keys-chained batch of ADR 065 section 10), and the same transaction writes the tree rows, the fragments (imported history is stored already split, ADR 065 section 10), the frontier row and the registry row.

**Size of that change in the machines (an estimate from reading, not a trial):**

- `keyhive_driver/codec.rs` (599 lines): `Founding` gains `genesis: Vec<Vec<u8>>` (change bytes, fragments' bundles), encoded in `FoundKind::Document`. About 40 lines.
- `keyhive_driver/hive.rs` (2058 lines), the locked run (`run`, around line 1330-1420): after `ops::apply` founds the document, call the existing `prepare_encrypt_content` chain (`encrypt`, line 748, which today runs under the shared lock) inside the run, build the `DocCommit`s with the `Translator` and add them to the run's `CommitPlan`, which today carries no documents for a founding. The run already commits one plan through the executor in one transaction (`executor.rs` "What an execution does"), so no new transaction is needed. About 200-300 lines. The new difficulty is that the run now needs `Signers` and the directory names (`translate.rs:211`) that the driver does not hold.
- `translate.rs` / `document/pump.rs` (`draft`, `bundle`, line 619-651): the drafts of a whole `Automerge` (a causal-order walk, a `Bundle` at each boundary change) are made today by a method of the Document's pump over the live document. Extract it to a free function over `&Automerge`. About 100 lines moved and a test.
- `executor.rs` (862 lines): a plan with documents from a locked run. Probably unchanged; the `if_epoch` and `if_prior_rev` checks need the founding's values (epoch of the new CGKA, prior rev 0). About 30 lines.
- `facade.rs`: `NewDoc`, `create_doc`, dropping the two asserts that a founding is new. About 100 lines.
- `keyhive_boundary.rs` (`LockedOp::Found`): the machine "does not look inside the spec", so no code change; law 13 gains a sentence that the founding also stores the genesis. `keyhive_boundary/spec/boundary.qnt`: unchanged, because the operation is opaque to it.
- `document/spec/document.qnt`: unchanged. The founded document starts with a tree at revision 1 and a published frontier, which is a state the model already has (a document hydrating from a non-empty tree). A conformance scenario for it is worth adding.
- `coordinator.rs`: untouched. A founding is a locked run, not a plan.
- Tests: a crash-at-every-statement law for the founding with content (the keyhive driver already tests founding crashes), an import of a 10 000-change history, an author check for the imported commits. About 400-600 lines.

Total: about 600-800 lines of production code and 400-600 of tests, in **one lane**, with the draft extraction as its first commit. Two costs to say out loud: the exclusive lock is held while a whole history is encrypted, so a very large import stalls that individual's other keyhive work for its duration; and the executor's plan for a founding validates an epoch that does not exist yet, which the lane must define.

### What import means for authors and keys

- Every imported change is stored in a commit **signed by `by`**, the founder. ADR 070 judges authors by the signing key of the sedimentree commit (`translate.rs:28`; `backend.rs` header), so history authored by other automerge actors still applies: the founder holds Edit. The automerge actors inside the changes are kept as they are.
- `initial_keys` and `content_keys` (F61, F32) existed to seed the keys of a forked document's causal predecessors. Re-encrypting the whole history under the new document's own epoch, as one chain, makes each predecessor's key a product of the batch itself, so no key of the old document is needed. **Believed, not verified**: the implementer of A confirms it against the pinned keyhive's causal-envelope rules. If wrong, the signature gains `keys: Vec<(ContentRef, [u8; 32])>` and nothing else changes.
- Import into an *existing* document is `BigDocHandle::ingest(changes)` (`facade.rs:1402`), already there, all-or-nothing and idempotent.

## Area 3: id reservation

Cabinet's need is real and narrow. It writes the id into its command ledger before founding (`doc/create.rs:57-58`: `allocate_id`, then `commands.set_document`) and the **content itself contains the id** (`Plan { document: &doc_id, ... }`, `branch_key(&branch)` in `doc/branch.rs:91-105`). So the id must be known before the content is built. That is the whole requirement.

What the old durable reservation row bought beyond that was crash recovery of the half-founded window (`commit_reserved`). With atomic founding (area 2) that window does not exist, so the row has nothing left to protect.

### The check the operator asked for: does anything persist the id before founding?

- **Cabinet does, in its own ledger.** `commands.set_document` writes the id into the command row (`doc/commands.rs:171`) right after `allocate_id` (`doc/create.rs:57-58`, `doc/branch.rs:91-92`), before founding. Its ledger header says the boot pass reads "a create's BigRepo reservation and Keyhive document" to decide "which side of `commit_id` the crash fell on".
- **Blobs and node do not.** `rg 'allocate_id|commit_id|reserved_doc_ids|commit_reserved|abandon_allocation' src` outside `big_repo`, `big_hive` and daybook (legacy) hits only `big_cabinet/doc/{create,branch,pipeline,commands}.rs` and its tests.
- **What the old reservation served.** `recover` (`doc/pipeline.rs:360-400,495-540`): reservation open and no keyhive document: `abandon_allocation` and discard the command. Reservation open and a keyhive document: `commit_reserved` (finish the half-founded document from the staged content). No reservation and a keyhive document: open a handle. The staged content mattered only in the middle case, and atomic founding removes that case. In the first case the staged content was thrown away, so the old recovery never re-founded an id from a reservation.
- **So the cabinet's persisted id is the caller's record, and recovery reads only whether the founded document exists.** Read literally, the rule "if nothing persists the id, in-memory; otherwise the smallest durable form" lands on durable, because the cabinet persists it. But the hive has nothing to add to that record: a durable hive reservation would only let a recovery re-found the same id, and cabinet cannot rebuild the content (it contains a fresh `Uuid7` and a timestamp). **Recommendation: in-memory token.** If the operator wants a durable form anyway, the smallest is one table `hive_reservation(doc_id PRIMARY KEY, sealed_signing_key)` written by `reserve_doc`, deleted by `create_doc` in the founding transaction, listed by a `reserved_doc_ids()`; it buys nothing the evidence above uses.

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

**Settled (D5, operator): a separate scope in the part store, written in the keyhive transaction, with no broadcast and no worker.**

Does it keep the durability the consumers rely on? The old stream was "an inert mapping over the durable admission log" read through a `ConcurrentDeltaWalker` over the consumer's own cursor (`keyhive_access_stream.rs` header). Consumers rely on three things: (1) entries survive a crash and are replayed from the consumer's cursor (`permissions.rs:112` walker, `archived_through`, `note_retention`); (2) one entry per subject, superseding earlier ones (the walker is keyed by `entry.subject`, and the delta carries "the full resulting set, not a diff", so entries coalesce safely); (3) an entry never lags the state it names ("a closure may lead its revision, never lag it").

The design keeps all three:

- **The scope.** A second `SqlitePartStore` scope on the embedder's database, opened beside the frontier one, exposed as `access_part_store()`. One object per subject, `ObjKey` = the subject's identifier bytes, in one part. The payload is the Keyline `version` after the commit. Nothing else: consumers read the state they need with `members_of`/`agent_access_on` (Area 4), which is what the old stream did at read time ("the log carries when to look, Keyhive carries what is true").
- **Transactional.** The keyhive driver's locked run already knows the subjects it touches before it runs (`operation_subjects`, `keyhive_driver/hive.rs` around line 1360) and writes `PartRows` in the run's one transaction. It writes the access object rows there too, so the revision bump commits with the delegation or revocation and with nothing else. A crash leaves both or neither: (1) holds.
- **One object per subject; the part store assigns a revision.** Re-writing a subject's object bumps its revision, which supersedes the earlier one: (2) holds, with the same coalescing the walker already applies.
- **Subjects.** Every subject of a committed delegation, revocation or founding, not only the documents the machines have named. The hub's `Notice::EpochMoved` lists "only documents the machines named" (`keyhive_driver.rs:419-424`), so it is not this feed; the access rows come from `operation_subjects`, which is complete. Verify when implementing that `operation_subjects` includes groups.
- **Consumers.** `big_blobs/permissions.rs` and `big_node/peers.rs` open a `ConcurrentDeltaWalker` over `access_part_store()` exactly as the cabinet does over `frontier_part_store()`. `peers.rs:571,885` goes away with the node's per-peer routing (Area 1).
- **Retention.** The old store had `note_retention`/`archived_through` because the admission log was append-only and pruned. An upserted object per subject has nothing to prune, so that machinery is unneeded; the part store's own change feed is the cursor.


## Area 5: `scope_key`

### What it did

`scope_key` isolated several `BigRepo`s sharing one SQLite database: it named the repo's frontier and derived store scopes (`lib.rs:472,486`) and was the prefix consumers put on their own state (`{scope_key}:big-blobs-permissions-v1`, `{scope_key}:big-node-peers-v1`; `big_blobs/permissions.rs:58-67`, `big_node/peers/access.rs:36-47`). Its tests: `repos_with_distinct_scope_keys_share_a_database` (`big_repo/test.rs:3877`), and big_node's two-nodes-one-database arrangement (`big_node/lib.rs:92`).

### Is day_cli's use legacy?

Yes. day_cli passes the constant `"day"` (`context.rs:483`) for one repo in one directory. Nothing there shares a database. The multi-repo-per-database use survives only in tests and in `big_node`'s documented option.

### The equivalent under big_hive

**None, by construction.** One hive per database (`BigHive::migrations()` is unscoped, `facade.rs:617`), and several tenants in one hive are *individuals*, which already partition views, keys and nodes. The heads scope is not a replacement: `GroupScope` chooses which documents of **one** hive are hydrated and have their `automerge_heads` published (`scope.rs`), it does not separate tenants.

What the old prefix did for consumers is real and moves with the consumer: a consumer that keeps its own walker state or cursors in the hive's database names it with a fixed constant of its own (`big-blobs-permissions-v1`), plus the `IndividualId` where the state is per individual. Under multi-identity, per-individual state is the right grain: a node's peer-access cursor is per served individual, which `scope_key` could never express.

**D7, clarified:** **one database per hive**, not per individual. Every individual of a hive shares that one database, including its Keyline graph (one shared copy of the certificates; `facade.rs` "Individuals and views"). `scope_key` therefore has no job: two *hives* never share a database, and two *individuals* already partition what they own by `IndividualId`. If two hives must ever share a database, `migrations()` and every table become scoped, which is a large change to take deliberately, not by leaving `scope_key` around. The operator's cost point is right: each extra SQLite database costs memory.

**What an individual opens, from the code** (`keyhive_driver/hive.rs:610-690`, `keyhive_sqlite/store.rs:48-90`, nothing optimised): opening an individual's keyhive instance makes no connection, no cache and no database. `SqliteKeyhiveStore::new(db.clone(), who, keks)` holds a clone of the shared `Database` handle (an `Arc`), the `IndividualId`, its key-encryption keys behind an `Arc` and the shared routed transaction. The Keyline store is **shared** between instances (`open_sibling`: "they share one Keyline store and its insert lock"). What is per individual is memory only: the `Keyhive` object graph of what it has loaded (the 250-650 KB), a `MemoryCiphertextStore::new()`, a `Capture`, the `persisted_pending` set and the `listed` map, plus the signer and KEK copies in `Keys`. A started `ServingNode` adds an endpoint, its subduction node and session state, per individual served; an individual that is registered and not served opens none of that.

## Area 6: the ciphertext store

**Nothing outside the decrypt path needs it, and nothing outside `big_repo` ever did.**

- The old `NativeCiphertextStore` (`runtime2/native.rs:158-340`) is private to `runtime2` and used only by `try_causal_decrypt` (ledger C11). No crate outside `big_repo` references it (`rg CiphertextStore src` outside `big_repo`: only `big_hive` itself). The "ciphertext" hits in `big_blobs` and `big_cabinet` are blob encryption and sealed keys, unrelated.
- In big_hive the keyhive's `MemoryCiphertextStore` is the keyhive instance's type parameter (`facade.rs:426-433`, `keyhive_driver/hive.rs:652,662`), and the causal decrypt builds a store of the batch's own closed items per call (`hive.rs:1030-1035`, `try_causal_decrypt_from_keys`).
- Ledger C12 says it is "missing together with C11" and that decrypt is non-causal; both are stale at `7dcce3ed` (last section, item 6). The four old store tests (durable `mark_decrypted`, cache identity, fragment-over-loose, plaintext-blob rejection) tested a cache that is gone, not a facade promise.

Fate: **not a facade item.** Nothing to add. Delete the C12 row.

`automerge_doc_obj_id` and `automerge_obj_to_doc_id` (F74, blobs `workers.rs:435`): in old big_repo the heads object's key **is** the document id, `ObjKey(doc_id bytes)` (`automerge_frontier_worker.rs:104`), kept collision-free by a separate store scope. **big_hive's executor does not key it the same way.** It uses one part store, so the heads object is `ObjKey("frontier/" ++ document id)` (`facade/directory.rs:71-75`, `frontier_key`), in the `frontier-scope/` parts (`executor.rs:171-175`), and the document's own tree object is the bare id (`object_key`). So `heads_object` is dropped as a method, but the identity must be stated as a rule, not assumed: **the heads object of `d` is `frontier_key(d)`, and `DocumentId` converts to and from it with a `From<DocumentId> for HeadsKey` and `TryFrom<ObjKey> for DocumentId` pair that strips the prefix**, exported with `frontier_part_store()`. If the operator prefers the old identity (key = document id), the heads must move to their own scope as old big_repo did. **DECIDE** D6 on that.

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

## Area 8: the connection end signal and liveness (D8)

### What node does with them today (`big_node/peers.rs`)

- **The end signal.** Every connection the node opens or accepts is given an `mpsc::UnboundedSender<ConnFinishSignal>` (`peers.rs:290,540`). When that connection's transport ends, big_repo sends `ConnFinishSignal { peer_id, closed, err }`: who, an identity flag for *that* connection, and why. The node's actor selects on the receiver (`peers.rs:569,~600`) and calls `ended(signal)`.
- **The liveness flag.** `BigRepoConnection::closed_flag()` is an `Arc` that flips when that connection ends. The node stores it in its slot (`Slot::Connecting { closed }`, `Link.conn`, `peers.rs:723,771`) and compares it with the signal's by `Arc::ptr_eq` (`peers.rs:916`). That is the whole use of `is_closed`: not a query for callers, an **identity check** so that when a peer reconnects, the old connection's late end does not tear down the new one.
- **Teardown driven from them** (`ended`, `peers.rs:912-955`): if the signal is the *current* connection's, the node unregisters the peer everywhere (RPC peer map, blob address book, both workers' `set_peer`), removes the slot, schedules a redial after `backoff.0`, and emits `PeersEvent::Disconnected { reason }`. A superseded connection's end changes nothing. Without the signal the node would keep routing to a dead peer and never redial.

### What big_hive and `big_hive_iroh` give now

`ServingNode::connect/accept` return a `Connection { peer, id }` and `close_connection(&Connection)` ends exactly that one (`net.rs:201,1668`). The hive already applies a lost session internally (`Command::Lost`, `Command::PeerLost`, `net.rs:1226-1260`): it ends the keyhive session, detaches the drivers and tells the Hub (`Peering::Disconnected`). `big_hive_iroh` (`ee92c3bf`) adds `IrohConnection::ended()`, which is `quic.closed()`: it follows the **QUIC connection** and nothing else.

### What is missing

`PeerLost` is subduction dropping the session while the transport stays up (`Hooked::on_peer_disconnect`, `net.rs:485`; "a handler's failure drops a connection with its transport up", `net.rs:1222`). The hive applies it and the embedder is not told, and the QUIC connection stays open, so `IrohConnection::ended()` never fires. The embedder (node) then keeps a half-dead link: the hive has no session, the transport is up, nobody redials.

### Proposal (**DECIDE** D8)

The hive owns the truth of "this connection's session is over", whatever the cause, so it reports it:

```rust
pub struct Connection { pub peer: Identifier, id: SessionId, /* + shared end state */ }
pub enum Ended {
    Transport(String),   // the link reported its transport ended or failed
    SessionDropped,      // subduction dropped the session with the transport up (PeerLost)
    Closed,              // close_connection
    Replaced,            // a newer connection of the same peer took over
    Shutdown,            // the node stopped
}
impl Connection {
    /// Resolves once, when this connection (not another of the peer) is over, with why.
    pub async fn ended(&self) -> Ended;
    /// Not yet ended. The end flag node used for identity is the `Connection` itself: `Eq` by id.
    pub fn is_live(&self) -> bool;
}
```

`Connection` is `Clone` and `PartialEq` by `id`, so node keeps one in its slot and compares `signal.id == link.conn.id`, replacing `Arc::ptr_eq`. `big_hive_iroh` closes the QUIC connection when `Ended::SessionDropped` arrives, so the transport and the session end together, and its own `ended()` becomes `hive.ended()` (QUIC close still ends the hive's session through the link, so `Transport` arrives there). That is one signal, one meaning, and `close_connection` stays the per-connection stop. Cost: a `watch`/oneshot in the node's per-session record, written in `ended`/`lost`/`close_connection` (about 100 lines in `net.rs`), a small change in `big_hive_iroh`, and a law test (every cause resolves `ended` once).

## Operator decisions

Settled: D1 (interest over `Subject`, Area 1, built; a group is `Ready` when the individual stands in it and its own part is synced by a fact made after the standing), D2 (the in-memory `DocReservation`: a crash before founding leaves cabinet's command row naming an id with no document, which cabinet discards as before), D3 (genesis in the founding transaction, sized in Area 2), D5 (a part-store scope, Area 4), D6 (the heads object of a document `d` is `ObjKey("frontier/" ++ d)`, stated in Area 6; the facade has no `heads_object`), D7 (one database per hive). A document interest fetches nothing beyond the part pull for now; the module docs of `facade/interest.rs` say so.

| # | Open decision | Recommendation |
|---|---|---|
| D1b | Does the wire keep `syncDemand`? | if not, drop `interests(by)` |
| D4 | Reading of "the errors are `Draining` and `Disconnected`" (Area 7) | the shared-leaf reading; keep the pull's answers |
| D8 | `Connection::ended()` with `Ended::{Transport, SessionDropped, Closed, Replaced, Shutdown}` and `is_live()` (Area 8) | yes |

## Where the ledger disagrees with the code at `7dcce3ed`

1. **F28, F42, F43 are marked dropped; they are built.** `sync_doc_with_peer` and `sync_keyhive_with_peer` exist on `BigHive` and `ServingNode` (`facade/sync.rs`, commit `5737fd88`, `bbcb1d74`), with the receipt the operator settled. The ledger note that no sentence names the API as removed is moot.
2. **F4c says "no scope knob remains".** `Config::heads_scope`, `set_heads_scope` and `heads_scope` exist (`facade.rs:815-824`, `scope.rs`, commit `8bd5e632`).
3. **`hidden_parts` was live in old big_repo, but only against remote peers.** `lib.rs:458` destructures it as `_` because `boot` had already passed it into the store (`lib.rs:360,371` to `store/sqlite.rs:403`), where `parts_cursors.rs:25,205,295` answer "unknown part" to a remote reader; a local reader bypasses it. Every production caller passes an empty set; only the old stress hid `/seds`. Dropped outright by the operator.
4. **Heads object key (D6).** The operator wrote that the heads object's key is the document id. In old big_repo it is; in big_hive it is `"frontier/" ++ id` (`facade/directory.rs:71-75`).
5. **D2's rule versus the evidence.** Cabinet does persist the id before founding (its own command row), so the stated rule points to a durable form, while the evidence says the hive gains nothing from one (Area 3).
4. **F6 and the big_hive column of F29-F40 are stale.** `local_peer_id()` does not exist; `create_doc`, `get_doc`, grants and groups take `by: IndividualId`; every `facade.rs` line cited in the ledger section 8 has moved.
5. **F52-F54 say `connect` returns the peer only and there is no per-connection close.** `connect` and `accept` return a `Connection`, and `ServingNode::close_connection(&Connection)` exists (`net.rs:201,1668`, commit `99611241`). The end signal and liveness query are still missing.
6. **C11 and C12 (decrypt) are stale.** Decrypt is causal at `7dcce3ed` (`keyhive_driver/hive.rs:1035`; `try_causal_decrypt_from_keys` over a per-batch store), and the checkpoint the ledger lists as "Not yet built" (F21, ADR 065 section 9) was built in `dab760f8` and `214c289c`. The `hive.rs:695` citation points at unrelated code.
7. **F34's claim "no test pins a crash mid-founding".** There is no such test, but the keyhive driver documents the idempotent reserved-key founding (`keyhive_driver.rs:215-232`) and returns `created: false` for it; the facade cannot reach that path because of two asserts (Area 3). A pinning test belongs to whoever builds D2 or D3.
8. **The ledger's `day_cli` line numbers are off by one**: `scope_key` and `hidden_parts` are at `context.rs:483-484`, not `484-485`.
9. **F29 "founds an empty document" is right, but F30's "no reserved state" understates the cost.** Cabinet's content embeds the document's own id (Area 3), so "no id before founding" is not a cleanup, it blocks create. That is why `reserve_doc` is in the design.
