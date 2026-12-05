# big_blobs on big_hive: survey and map

Status: Implemented on `stack/node-128-blobs-on-hive` (survey and port map; §Decisions records the design choices made for the port)
Owner: blobs-on-hive port lane
Updated: 2026-12-02
Scope: Moving `big_blobs` and `big_blobs_core` off `big_repo`/`big_sync` onto `big_hive` and `big_automata` (`SqlitePartStore<Database, BlobPolicy>`, `BlobSyncBackend`); `big_node` boot and `big_repo` deletion stay in the cabinet/node port lane

Branch `stack/node-128-blobs-on-hive`, off the cabinet port (`stack/node-115-cabinet-docs`). The port lane keeps
big_node boot, the shared iroh endpoint, peers, and deleting big_repo; this lane moves `big_blobs`
(and `big_blobs_core` if needed) off `big_repo`/`big_sync`.

## What big_blobs takes today, and where it goes

| Site | Takes | Becomes |
|---|---|---|
| `permissions.rs` `seed` | `repo.keyhive().agents_for_membered(doc)` writes membership rows of the inventory part | gone: membership is no longer rows, it is a verdict. `BlobPolicy` (below) asks `BigHive::agent_access_on(peer, inventory)` at read time |
| `permissions.rs` `run` | `KeyhiveAccessRevisionStore` + `ConcurrentDeltaWalker` + `SqliteDeltaWalkerStateRepo` over the admission log | a tail of the hive's access feed (`big_hive::access_feed`, `BigHive::access_part_store`), position in blobs' own sql; every entry is a hint (enqueue the doc, rearm, refresh policy), so a plain tail with a stored position replaces the walker |
| `workers.rs` materialization wake | `AutomergeFrontierRevisionStore::new(repo.frontier_part_store())` | a tail of the hive heads part (`big_hive::heads::all_part()` of `automerge_heads_part_store`), as `big_cabinet`'s datum-set worker reads it; `automerge_doc_obj_id` is `big_cabinet::hive::doc_id` |
| `workers.rs` retention `can_write` | `repo.keyhive().can_write(local, inventory)` | `BigHive::agent_access_on(local individual, inventory) >= Edit` |
| `admission/project.rs` `readable` | `keyhive().agent_access_on` | same verb on the hive |
| `admission/runtime/observe.rs` | `repo.interest(doc)` + `readiness()` | the hive's document interest (`BigDocHandle::interest()`, `ready()`/`availability()`) |
| `retention.rs`, `project.rs` | `SharedPartStore` (`ensure_part`, `set_obj_payload`, `add_obj_to_parts`, `remove_obj_from_part`) | blobs' own `SqlitePartStore<Database, BlobPolicy>` (`PartStoreWrite` in one transaction per call) |
| `sync.rs` | `big_sync::SyncBackend` (`sync_obj`, `remove_obj_from_parts`) | `big_automata::driver::SyncBackend` (`record`, `fetch`); object presence is observed from the part store's job, bytes still move over iroh-blobs |
| `admission/runtime/subscriptions.rs` | `big_sync::SubscriptionSource/Update` (which parts a peer interest set names) | the big_automata sync interest/`Strategy` surface (to be read); kept as the blobs backend's own set of wanted parts |
| `service.rs`, `projection.rs`, `service/mount.rs` | `big_sync::keyed_frontier` (`SqliteKeyedFrontier`), `RevisionedStore`/`RevisionRead` | **unchanged**: local SQLite data structures with no big_repo in them; `big_cabinet`'s datum-set index still uses them after its port. They leave with `big_sync_core` when the port lane retires it |
| `big_blobs_core` | `big_sync_core::ObjKey`, `PeerKey`, `PartKey` | `big_automata_rpc_core` types (same bytes) |

## Decisions

1. **Blob parts live in a part store of blobs' own, not in the hive's.** The hive's part store is one namespace for its
   group parts (declared principals), and its group-part worker derives the membership of a declared part as documents
   the node holds, so blob objects in a declared part would be removed as non-members; the hive's `GroupPartPolicy`
   also answers `UnknownPart` for any part it does not declare, so it could not serve blob parts. A separate
   `SqlitePartStore<Database, BlobPolicy>` on a database the embedder supplies (the tables are shared by name, so it
   cannot share the hive's database) needs no hive change. `inventory_part` keeps its derived key.
2. **Membership rows become a policy.** `BlobPolicy::verdict(part, peer)`: `Granted(Read)` iff the peer's effective
   standing over the part's inventory document is at least Read (the inventory the part belongs to is found in blobs'
   own sql). This is the same rule `seed` applied, asked at read time (ADR 071 decision 6) instead of materialized.
3. **The peer-facing serving of that store and the `blobs` sync backend registration are the port lane's boot work**:
   `BlobWorkers` exposes the store and the `BlobSyncBackend`.
