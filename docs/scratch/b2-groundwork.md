# big_node_core for wasm32-unknown-unknown: what is done and what remains

Status: Groundwork, 2026-12-03. Checked with `cargo check --config 'resolver.feature-unification="selected"' -p big_node_core --target wasm32-unknown-unknown --keep-going`; the native `cargo check -p big_node_core -p big_node` is clean.
Owner: nodules lane (B2 groundwork)
Updated: 2026-12-03
Scope: The portable boot (`big_node_core`) and its dependency tree for the browser; the big_cabinet DB layer and `big_blobs*` are other lanes'.

## Done here (big_node_core's own manifest and code)

- No crate-local database alias: the node names `sqlite_rs::Database`, which automata's `sqlite_rs` lane makes the name on both targets (an alias of `WebDb` on wasm32), so nothing here changes when it lands.
- Timers are `n0_future::time` (`Instant`, `sleep_until`), not `tokio::time`, whose clock panics on wasm32-unknown-unknown.
- A browser endpoint binds no sockets: `bind_endpoint` binds loopback or a fixed port only on native, and refuses those settings on wasm32.
- The manifest asks tokio only for `sync`, `rt`, `macros`; the `net` features (tokio and `service_utils_rs`) belong to `big_node`, the native composition.

Every other crate of the tree checks for wasm32 on its own (`service_utils_rs`, `service_client_*`, `secret_utils_rs`, `method_*`, `big_hive*`, `big_automata*`, `big_dispatch_*`, `big_nodule*`, `big_cartridges_core`, `big_blobs_core`, `keyhive_sqlite`, `sqlite_rs`, `utils_rs`), except the blockers below.

## Remains (not this lane's)

1. `big_blobs`: tokio `fs`, `rustix` and `fs4` (the owner lock, working mounts, descriptor import), which errno and mio reject. The blobs-native lane's split (`big_blobs_native`, `big_blobs_web`) removes them.
2. iroh and iroh-blobs default features: iroh-blobs' defaults (`fs-store`, `rpc`) pull tokio `net` and `rt-multi-thread` through noq; the cut belongs to the same lane. Until it lands the wasm32 check of `big_node_core` stops at `mio`.
3. The big_cabinet DB layer: `keyed_frontier_sqlite` (and so `big_cabinet`, `big_dispatch`, `big_nodule`) names `WebWrite` methods `commit` and `rollback` that do not exist; it follows automata's `sqlite_rs` aliases (2a).
4. Once 1 to 3 land, `big_node_core`'s own code has not yet been type-checked for wasm32 (its dependencies stop the check first): expect a short second pass for whatever the browser lacks that the first pass could not show.
5. `big_cabinet_core/datum/mod.rs`: `pub use codec::reconcile_json_in;` lacks the `#[cfg(feature = "schemars")]` its module has; harmless in the node's build (schemars is on), a compile error for a build without it.
