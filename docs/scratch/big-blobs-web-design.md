# big_blobs in the browser: crate split, store seam and the protocol for the modes web lacks (node-140)

Design only; nothing here was built. Facts come from `origin/stack/node-129-node-on-hive` (f17cc4c1c) as read,
PR #475/#476/#485 bodies, ADR 026/051/056, `docs/scratch/iroh-upgrade-survey.md` (node-139), the node-137 branch
(`big_cartridges::ArtifactStore`) and a read of the upstream iroh-blobs 0.105 tree. Items marked UNVERIFIED need
a build to confirm. Operator decisions of 2026-12-02 are taken as given: web uses the `mem` store now and an
OPFS store later through `Store::from_client` (iroh-blobs #259, merged); split by crates, not feature flags;
the protocol, not the platform, carries the missing modes.

## 0. What reading the code changed

1. **The seam already exists.** Every byte path in big_blobs goes through iroh-blobs' `api::Store` (`store.blobs()`,
   `store.tags()`, `sync_reader`, the fork's virtual providers). `Storage::memory()` is a complete store today and
   is exactly what the browser needs. The split is therefore not "introduce a store trait": it is "take the
   filesystem constructors, the working mounts and the fd import out of the crate that holds `Store`".
2. **The native surface is small.** Outside tests, `rustix`/`fs4`/`tempfile`/`tokio::fs`/`std::fs` appear in
   `service.rs` (owner lock, `Storage::filesystem`, `import_descriptor` with `pread`, `Blobs::import_file`),
   `service/mount.rs` (the whole file) and `encrypt/download.rs` (`FsDownloadLedger`, the spill file). `tempfile`
   is used in prod only for the memory store's mount scratch dir (mount.rs:46). I found **no** staged-upload
   tempfiles and no "retention files" in production code (`ImportedBlob` staging is an in-memory id,
   `retention.rs` is SQLite only); see open question 9.
3. **Not native-only by name but not browser-safe either** (these are real code changes, not file moves):
   `tokio::task::spawn_blocking` x3 (`documents.rs:814` reading a `SyncReader` chunk, `encrypt/store.rs:301`
   computing an outboard through `SyncIoBridge`, `service.rs:563` the fd `pread`), `tokio::spawn`
   (`encrypt/download.rs:518`), `tokio::time::timeout` (`encrypt/store.rs:470`), `std::time::SystemTime::now()`
   (`ownership.rs:25`, panics on wasm32-unknown-unknown). tokio `fs` and `rt-multi-thread` features go.
4. **The dependency that really gates a wasm32 build is not blobs' own code.** `big_blobs` depends on `big_cabinet`
   (`[builds.native]` only), `keyed_frontier_sqlite` (no `[builds]` at all), `big_sync_core`, `big_automata_sqlite`,
   `big_hive`, `sqlite_rs::Database` (native only; browser has `WebDb`). `big_hive`, `big_automata`,
   `big_automata_sqlite`, `service_utils_rs`, `service_client_native_rs`, `sqlite_rs` already declare
   `wasm32-unknown-unknown` builds. So `cargo check -p big_blobs --target wasm32-unknown-unknown` cannot get past
   `big_cabinet`/`keyed_frontier_sqlite` until the webnode lane's 2a/2d land (survey, #485 blocker 4). Section 5
   therefore proves wasm cleanliness with `cargo tree` feature-leak checks per stage and flips to a real
   `cargo check` as soon as those two crates build.
5. **State and bytes must have the same lifetime, and today they are coupled.** `CipherBlobProvider::restore`
   (`encrypt/serve.rs:380`) walks `PairRoots` rows in SQLite and **bails** (`eyre::bail!`) if a plaintext has no
   readable stored data. `ByteOwnership`, retention, the availability frontier and `Parts` all record "this node
   holds X" in SQLite. A persistent database over a `mem` store (the browser's `WebDb` can sit on OPFS via
   `install_opfs_pool`) would fail boot after the first reload. This is the main correctness risk of the whole plan
   and is decided in section 2.4.

## 1. Module map: core / native / web

Crate names (proposal): `big_blobs_core` stays the transport-neutral protocol/contract crate (wasip3 guests use it).
`big_blobs` is the **browser-capable core** (it keeps its name, so `big_node`, `big_nodule`, `big_nodule_wasm`,
`big_ndk_testing`, `big_cartridges` keep their dependency edge). `big_blobs_native` and `big_blobs_web` are the
compositions. Dependency direction: `big_blobs_{native,web}` -> `big_blobs` -> `big_blobs_core`. `big_blobs` never
names either helper, and its `guardrails.toml` `allowed_dependencies` enforces it.

| Today (`src/big_blobs/...`) | Goes to | Notes |
|---|---|---|
| `lib.rs`, `interlude.rs`, `schema.rs` | core | `recursion_limit`, prelude unchanged |
| `service.rs`: `BlobService`, `Blobs`, `boot`, `Config`, handlers, `put`, `stat`, `read_all`, `announce`, `import_stream`, `adopt_import`, `release_import`, `authorize*` | core | `Config.storage: Storage` stays; see 2.1 for `Storage` |
| `service.rs`: `Storage::filesystem`, `owner.lock` + `fs4`, `root: Option<PathBuf>` | native | becomes `big_blobs_native::filesystem(root)` returning a core `Storage` |
| `service.rs`: `import_descriptor`, `Blobs::import_file(OwnedFd)` (`rustix::pread`, `spawn_blocking`) | native | the `ImportFile` method stays declared in `big_blobs_core`; its handler is registered by the native composition, web answers `Unsupported` (3.3) |
| `service/mount.rs` (+ `mount/tests.rs`): `WorkingMounts`, `WorkingMount`, `link_into`, reflink, `place`, `follow` | native | its `materialize` needs `BlobService` internals: core exposes two small seams (2.3) |
| `service.rs`: `local()` (availability wait), `availability*`, `announce` | core | pure SQLite frontier + `tokio::select!`; used by materialize and by lazy read (3.5) |
| `parts.rs` (`Parts`, `BlobPolicy`, `BlobPartStore`) | core | on `sqlite_rs`; only the `Database` type is per-target (2.5) |
| `encrypt.rs`, `encrypt/{codec,keys,params,serve,store,windowed}.rs` | core | pure crypto + `Store`; edits: `spawn_blocking` (store.rs:301), `timeout` (store.rs:470), `spawn_blocking` in `documents.rs` |
| `encrypt/download.rs`: `download_encrypted` non-ledger path, `consume_decrypted` | core | the stream-through-decrypt flow is store-neutral |
| `encrypt/download.rs`: `FsDownloadLedger`, spill/meta files, resume branch | native | core's `download_encrypted` loses its `ledger` parameter; the resumable variant lives in native (see 2.2) |
| `admission*`, `ownership*`, `retention*`, `projection*`, `work_queue*`, `workers*`, `documents*`, `drawers*`, `pair_roots*`, `permissions.rs`, `tail.rs`, `sync.rs`, all `*/sqlite/*` | core | SQLite-only; `ownership.rs:25` clock goes through the existing `big_automata::kit::Clock` |
| `sync.rs` `DownloadPeers::fetch` (`store.downloader(&endpoint)`) | core | takes an `iroh::Endpoint`, not a socket; the browser endpoint is relay-only (`big_hive_web` builds it); `downloader` is not `rpc`-gated upstream (UNVERIFIED for the fork) |
| `test_hive.rs`, `*/tests*.rs` | follow their module | the filesystem-restart tests (`filesystem_boot_*`, `filesystem_restart_*`) move to `big_blobs_native` |
| (new) | web | `big_blobs_web`: `memory(quota)` storage, quota guard, web `BlobModes`, later `opfs()` |

Dependencies after the split:
- `big_blobs` loses `rustix`, `fs4`, `tempfile`, tokio `fs`; takes `iroh-blobs` with `default-features = false`
  (no `fs-store`, so no redb/reflink/libc; keep `rpc` off unless the compiler demands it). `sqlite_rs` stays.
- `big_blobs_native`: `iroh-blobs` with `fs-store`, `rustix`, `fs4`, `tempfile`, tokio `fs`/`rt-multi-thread`.
- `big_blobs_web`: `iroh-blobs` mem only, `web-time`, `wasm-bindgen`/`web-sys` for `StorageManager`.
- Feature unification: any crate in the wasm graph that asks iroh-blobs for defaults silently re-enables `fs-store`.
  The per-stage guard is `cargo tree --target wasm32-unknown-unknown -e features -i redb` (must be empty).

## 2. The store seam

### 2.1 Decision: iroh-blobs' `Store` is the seam; no new store trait

A second storage trait over `Store` would re-describe `blobs()/tags()/sync_reader` and gain nothing. The OPFS store
is a `Store::from_client` backend, i.e. it is already a `Store` to everything in big_blobs. `Storage` becomes a
plain value both compositions construct:

```rust
// big_blobs (core)
pub struct Storage { /* private */ }
impl Storage {
    /// `store` and the virtual-blob registry its constructor returned (`new_with_virtuals`).
    pub fn new(store: Store, providers: VirtualProviders, modes: StorageModes) -> Res<Self>;
    /// Anything that must live as long as the store (the fs owner lock, an OPFS handle lease).
    pub fn keep_alive(self, guard: impl Send + Sync + 'static) -> Self;
}
pub struct StorageModes { pub durability: Durability, pub quota: Option<Quota> /* + the BlobModes bits that depend on the store */ }
```

`root: Option<PathBuf>`, `owner: Option<std::fs::File>` leave `Storage` and `BlobService`: the owner lock is a
`keep_alive` guard (`Box<dyn Any + Send + Sync>`), the root belongs to the native composition because only mounts
read it. `Storage::memory()` stays in core as the test/default constructor (it is what `big_blobs_web::memory`
wraps with a quota).

Per AGENTS.md this is a breaking interface change; callers (`big_node/lib.rs:252` `Storage::filesystem`,
`big_ndk_testing`, e2e harness) move to `big_blobs_native::filesystem(...)`.

### 2.2 Web composition (mem store)

```rust
// big_blobs_web
pub fn memory(quota: Quota) -> Res<Storage> {
    let (mem, providers) = iroh_blobs::store::mem::MemStore::new_with_virtuals(Default::default());
    Storage::new(Store::from(mem), providers, StorageModes { durability: Process, quota: Some(quota), .. })
}
```
- Virtual (encrypted) blobs and `SyncReader` are not `fs-store`-gated in the fork (survey section 4), so the cipher
  provider works on the mem store unchanged. The fork's own wasm CI line (`--no-default-features`, getrandom
  `wasm_js`) is the gate for that claim; it is part of the node-139 rebase and must exist before stage 4.
- Resumable encrypted downloads are native-only: web calls the non-ledger `download_encrypted` (a reload loses a
  mem store anyway, so a spill file would be false hope). With OPFS the ledger becomes a `DownloadLedger` trait
  (meta bytes + an `AsyncRead+AsyncWrite+AsyncSeek` spill); until then no trait, so no top-level symbol that has one
  implementor.
- Quota: `Quota { limit_octets, used_octets }` is enforced in the put path (`BlobService::put` already takes a
  `limit`; it becomes `min(MAX_PUT_OCTETS, quota remaining)`), because the mem store itself has no cap and a
  browser tab dies on out-of-memory rather than erroring. The limit comes from
  `navigator.storage.estimate()` (clamped to a conservative memory budget) at boot; `used_octets` from the store.

### 2.3 What materialize needs from core

`WorkingMounts::materialize` (mount.rs:177) interleaves three things: authorization (`capabilities.source`,
`authorize_read`), waiting for the bytes (`local()`), and file placement + following retraction (`track`, `place`,
`follow`, `revoke`). Only placement and revoke touch the filesystem. Core exposes the first two as one call and the
retraction wait as another; native composes them (inherent `impl BlobService` blocks cannot live in another crate,
so this is a real, small public surface):

```rust
impl BlobService {
    /// Authorize `authorization` to read `blob_id`, wait until the node holds it whole, answer the handle and info.
    pub async fn reach(&self, ctx: &RequestContext, authorization: Authorization, blob_id: BlobId)
        -> Result<Reached, BlobsError>;           // Reached { handle: CapId, info: BlobInfo }
    /// Resolves when `handle` is retracted. The caller spawns it on `self.spawner()`.
    pub async fn retracted(&self, ctx: &RequestContext, handle: CapId) -> Res<()>;
    pub fn spawner(&self) -> &Spawner;
}
```
`WorkingMounts`, `WorkingMount::{track, untrack, revoke, place}` and the hard-link/reflink/copy ladder move
as-is to `big_blobs_native`; `BlobService::working_mounts()` goes, so `big_blobs_native::boot` returns
`(Blobs, NativeParts { mounts }, StopToken)` for `big_nodule_wasm`'s Egress. Materialize is not a `BlobsProtocol`
method: it is the executor's XRPC NSID (`big_nodule_wasm/materialize.rs`, ADR 051 §2), because the destination is
the calling workload's own mount.

### 2.4 State/bytes coherence rule (the invariant)

> A node's blob state database must not outlive its blob store: `durability(sql) <= durability(store)`.

- **Stage 4 (mem store): option A, recommended.** The browser composition gives `big_blobs` its own
  **ephemeral** `WebDb` (in-memory VFS) for the blob tables, next to the node's persistent database. Everything
  big_blobs keeps there is derivable on boot: the drawer mirror and retention targets are rebuilt by the drawer
  follower from `list_drawers` plus the inventories (#476, "the follower re-lists... one writer"), cursors restart and
  replay, `PairRoots` is empty (so `restore` has nothing to bail on), upload holds die with their bytes. `Parts`
  already has its own database (`Config::blob_parts`); it too is ephemeral on web, which also means a web node
  withdraws every claim it published when it goes away, rather than leaving stale pins in a persisted part store.
- **Stage 8 (OPFS): option B.** A persistent database over a store that can still lose data (the browser may evict
  OPFS unless `storage.persist()` was granted) needs a boot `reconcile`: for each availability/ownership row whose
  digest the store lacks, release the claim and re-enqueue the fetch, instead of `restore`'s `bail!`. That
  reconcile is also the right behaviour for a corrupted native store, so it is built once for both. A boot check
  compares `StorageModes.durability` with the database's durability and refuses a persistent database over a
  `Process` store with a typed error instead of failing deep in `restore`.
- Cost of A: re-deriving blob state each boot. Measure with the costs harness before arguing it away; the plan
  adds no cache (the "no caches before fixes" rule) and no persistence until OPFS.

### 2.5 The database type

`lib.rs` already carries `pub(crate) use sqlite_rs as sqlite_rs_alias;` and the generated `gen.rs` files already
spell `crate::sqlite_rs_alias::{Migration, SqlResult, Executor, ...}`. The alias is the per-target switch the
automata lane plans: native `sqlite_rs::Database`, browser `sqlite_rs::WebDb`, both behind the `SqliteDb` trait.
big_blobs' own work is (a) naming the alias type once (`type Db = ...`), (b) not reaching for `Tx` types that exist
only on native, (c) passing the single-connection rule. The risk in (c): `ByteOwnership::transaction` and
`Parts::publish` hold a transaction across several awaits; with one connection any second use of the same database
while a transaction is open deadlocks. Reads of `sql` inside `BlobPolicy::verdict` use the node database while
`Parts` holds the part database, so the two-database layout already avoids the obvious case. The proof is to run the
suites on a one-connection native runtime (section 5, stage 3) before the browser ever sees them.

## 3. Protocol and capability design for the modes web lacks

### 3.1 Principles (conventions followed, not invented)

| Need | Convention | What we take |
|---|---|---|
| A node says which modes it has | libp2p Identify / IPFS Routing V1 provider records (a `Protocols` list per provider), gRPC server reflection | **Discoverable, never required**: a node publishes a `BlobModes` value; callers may read it to choose a strategy |
| A node refuses a mode it lacks | gRPC `UNIMPLEMENTED`, HTTP `501 Not Implemented`; iroh-blobs' own `RequestMode::Disabled` per request kind on the provider (`EventMask`) with `AbortReason::{Permission, RateLimited}` | **Every refusal is typed**, so discovery is an optimization: a caller that never asked still gets `Unsupported { mode }` and can fall back |
| Quota exhausted | gRPC `RESOURCE_EXHAUSTED`, HTTP `507`/`413`, libp2p circuit-relay v2 limits (data/duration caps advertised in the reservation) | `QuotaExceeded { limit_octets, used_octets }`, retryable after eviction; limits are part of the advertised modes |
| Keep bytes somewhere durable on my behalf | IPFS Pinning Service API (a pin request with `origins`; status `queued`->`pinning`->`pinned`->`failed`; the service replies with `delegates` to upload to); Holepunch blind peers; ADR 056 §6 (already equates this with `relay` membership) | A pin is the existing inventory `blobPin`; the delegate is an **anchor** (ADR 056); its status is observed, not asked for |
| Fetch bytes only when read | git partial clone with a promisor remote (`--filter=blob:none`), "files on demand" | A per-node mirror mode `Demand` and the anchor as promisor |
| Ephemeral node uploads to a server it dialed | iroh-blobs `Push` request (outcome reported to the pusher in 0.105, #348), disabled unless the provider's event mask allows it | Offload is a **push to an anchor over the connection the web node opened** (ADR 056 §3: a mother never dials its owner's nodes) |

### 3.2 `BlobModes`: the advertisement

A plain value in `big_blobs_core::protocol`, answered by a new unary method `GetBlobModes` (no capability: like
node info it names no blob), `procedure("org.example.daybook.blobs.modes")`:

```rust
pub struct BlobModes {
    pub durability: Durability,                // Process (mem) | Origin (OPFS) | Disk
    pub quota: Option<Quota>,                  // { limit_octets, used_octets }; None = bounded by disk only
    pub materialize: MaterializeMode,          // Hardlink | Copy | Virtual | Unsupported
    pub import_descriptors: bool,              // ImportFile over fds
    pub serve: ServeModes,                     // { get: bool, push: bool }: what peers may ask of this node's iroh-blobs ALPN
    pub fetch: FetchMode,                      // this node's default mirror mode: Eager | Demand
}
```
- `Durability` and `quota` come from the `Storage`; `materialize`/`import_descriptors` from which native seams the
  composition registered (none registered = `Unsupported`/`false`, so a composition cannot forget to say it);
  `serve` from the events handler (3.4); `fetch` from policy.
- Where peers read it: blob modes are a `blobs` section of the **node profile** that ADR 056 §2 already says a node
  declares for itself ("storage class, always on, reachable from outside"). That datum has no schema in code yet, so
  the interim is the local `GetBlobModes` method plus the profile datum when it lands. The transport-level fact
  (relay-only, reachable) stays in the profile's transport section, not in `BlobModes`: it is the endpoint's, not
  the store's. At the iroh layer the existing ALPN (`/iroh-bytes/4`) already is the libp2p-style "protocol
  supported" bit; `serve` refines it.

### 3.3 Typed refusals

Two new `BlobsError` variants (serde enum, tagged; a breaking change, per AGENTS.md we make it):

```rust
Unsupported { mode: BlobMode }            // gRPC UNIMPLEMENTED / HTTP 501; BlobMode = Materialize | ImportDescriptors | Push | ...
QuotaExceeded { limit_octets: u64, used_octets: u64 }   // RESOURCE_EXHAUSTED / 507; TooLarge stays for a single oversized put (413)
```
`ImportFileRefusal` gains the same two codes (it is a per-item refusal mirror of `BlobsError`). The error-to-status
table in `service_core_rs` gets the two rows. On the web node:

| Method / host call | Web (mem) | How a caller adapts |
|---|---|---|
| `mintCapability`, `stat`, `put`, `read` | supported; `put` bounded by quota | `QuotaExceeded` -> wait for offload/eviction or surface a toast |
| `importFile` (fds) | `Unsupported(ImportDescriptors)` | browser file import is `put` with a body from `File.stream()` |
| `materialize` (executor NSID, ADR 051) | `Unsupported(Materialize)` today | the executor falls back to a `read` into guest memory; when the virtual `wasi:filesystem` of ADR 051 §7 exists on web, the mode becomes `Virtual` and the call succeeds without a disk |
| iroh-blobs `Push` accepted | disabled (`RequestMode::Disabled`) | peers do not push to a web node; it pulls |
| iroh-blobs `Get` served | on, throttled | a web node is a last-resort source, not a seed (3.6) |

The decision "who answers materialize" stays local on purpose: it places a file in the **caller's** mount, which
only the node running the workload can do, so "served by another node" cannot apply to materialize. What another
node can serve is the bytes (lazy fetch, 3.5); the placement stays local, through whatever mode the node has.

### 3.4 Where refusal lives

The serve side already has the slot: `big_node/peers.rs` builds `BlobsProtocol::new(store, None)` (no events). The
node composition passes an `EventSender` whose `EventMask` is derived from `BlobModes.serve`: `get: Notify/Intercept`,
`push: Disabled` on web, `Intercept` on an anchor. That is the upstream-intended shape (0.105, #271: observe is
disabled by default and opt-in), and it keeps big_blobs from inventing a second refusal channel at the transport.
The `Intercept` callback on an anchor is also where push authorization goes: accept a push iff the digest is pinned in
an inventory the pusher may write (the same `Parts`/`authorize_read` knowledge, already per-inventory).

### 3.5 Pin delegation and the lifecycle of a web node's bytes

A web node holds its blobs for as long as the tab lives, so a pin on a web node means little unless somebody durable
holds the bytes. No new pin object is needed: the pin is the inventory `blobPin/<digest>` (ADR 026), and the
delegate is whoever mirrors that inventory (ADR 056's anchors; interim until the `anchors` datum exists: connected
peers that mirror the inventory and whose profile is always-on).

1. **Write.** `put` -> mem store, claim, pin in the inventory (unchanged). Status of that pin on this node:
   `Held` (local, `Process` durability).
2. **Offload (K2, write-to-safe).** The blob worker, on a node whose `durability < Disk`, pushes the bytes to each
   delegate over the connection the web node dialed (iroh-blobs `Push`, outcome reported to the pusher per #348).
   Authorization is the anchor's push intercept (3.4). Plaintext and ciphertext both work: the cipher provider serves
   `C` from `P` on demand (`encrypt` module), so the web node pushes `C` without materializing it.
3. **Observe.** The anchor then lists the digest in its own inventory part membership, which the web node already
   observes (`admission.observe(inventory, digest, peer, present)`); that observation, not a reply, is the
   `pinned` of the IPFS Pinning API. `BlobStat` gains `durable: Option<Durability>`: the best durability among
   holders including this node, so a UI can say "safe" or "only in this tab".
4. **Evict.** Under quota pressure the retention release path (existing) drops the local claim of blobs that are
   offloaded (oldest first); un-offloaded blobs are never evicted, `put` answers `QuotaExceeded` instead. This is
   a quota policy over existing claims, not a new cache structure.
5. **Read.** `read`/`stat` on a blob the node does not hold: today `NotFound` ("not locally available"). With
   `FetchMode::Demand` the service files a *demand* on the admission machine (it already knows which peers
   observed the digest and picks one) and either waits on the availability feed (the generic wait loop `local()`)
   or, for range reads, uses the fork's ranged fetch to stream just the range from the chosen anchor into the
   response. Without `Demand` (native defaults) behaviour is unchanged. The anchor is the promisor remote.

Details to confirm in implementation: that `Push` of a virtual (ciphertext) blob works end to end (UNVERIFIED), and
the admission machine's interface for a priority demand (today work items come from inventory pins only; ADR 051
§2 says "there is no on-demand fetch from peers yet").

### 3.6 How peers adapt

- Source selection (admission peer choice) ranks by the holder's advertised `durability`/`serve.get`, so a web peer
  is a source only when no anchor has the blob; a peer that advertises `serve.get = false` is never chosen.
- A web node's published inventory claims are withdrawn when it goes away (the ephemeral state of 2.4 means nothing
  stale survives a reload), so other nodes never wait on a vanished tab.
- Nothing else in the sync protocol changes: the part-store service, drivers and `PeerBlobs::record` are
  store-agnostic.

## 4. `big_cartridges::ArtifactStore`

On node-137, `ArtifactStore { length, read(max), put }` is the registry's only question of a store, implemented by
`big_node::BlobArtifacts` (over `BlobService::{stat, read_all, import_stream}`) and, for the browser's first target,
by a table in the node's own database.

Recommendation: **delete the trait, but not at the mem-store stage; at lazy fetch (stage 7) or OPFS, whichever
lands first.** Reasons:
- Today's browser impl is *more durable* than a `mem` blob store: component bytes in a SQLite table that sits on
  OPFS survive reload; mem blobs do not. Replacing it at stage 4 would make a reloaded web node stage a registry
  whose component bytes are gone and whose check `length(digest) == declared` fails.
- With lazy fetch (3.5), the registry's check becomes "the digest is held or fetchable": component bytes are
  pinned in the registry drawer's inventory, an anchor holds them, and the first use pulls them. Then the trait has
  one implementor and every node answers through the blob service, which is why it can go.
- The replacement is small: big_cartridges already lists `big_blobs` as a dependency. `registry.rs` and `import.rs`
  take `Arc<BlobService>` (or the `Blobs` client) and call `stat`/`read_all`/`import_stream`, which are the exact
  trusted in-process calls `BlobArtifacts` makes. `BlobArtifacts` and `ArtifactError` are deleted, `big_node`'s
  `artifacts: Arc<dyn ArtifactStore>` field goes, and the sqlite-table implementation is retired.
- Until then nothing about this design touches it: the trait stays a one-method-per-need seam beside, not under,
  the blob service.

## 5. Staged implementation plan

Rules for every stage: native suites stay green (`cargo nextest run -p big_blobs` is 197 tests today, plus the new
crates), clippy once at the tip, heavy runs on mothership. "wasm32 check" means two things until `big_cabinet` and
`keyed_frontier_sqlite` build for the browser (webnode 2a/2d): (i) `cargo tree -p <crate> --target
wasm32-unknown-unknown -e features -i <leaks>` with leaks = `mio`, `redb`, `fs4`, `rustix`, `tempfile`, `libc`
must be empty (it resolves without compiling); (ii) `cargo check --target wasm32-unknown-unknown` on every crate
reachable so far. Afterwards (ii) covers `big_blobs` itself and `[builds.wasm32-unknown-unknown]` goes into its
guardrails.

| # | Stage | Mostly mechanical? | Native proof | wasm32 proof |
|---|---|---|---|---|
| 0 | **Vocabulary.** `BlobModes`, `Durability`, `Quota`, `MaterializeMode`, `Unsupported`, `QuotaExceeded`, `GetBlobModes` in `big_blobs_core`; status-table rows in `service_core_rs`; schemars/`public-api.txt` blessed | yes (additive types; two enum variants break exhaustive matches the compiler lists) | `nextest -p big_blobs_core` (serde round trips, a schema snapshot test), `cargo x guardrails api --all --check` | `cargo check -p big_blobs_core --target wasm32-wasip3` (already its contract) and `wasm32-unknown-unknown` |
| 1 | **Seam and native crate.** `Storage::new/keep_alive`, drop `root`/`owner`/`working_mounts` from `BlobService`; add `reach`/`retracted`/`spawner`; create `big_blobs_native` with `filesystem`, owner lock, `mount.rs` (+tests), `import_descriptor`, `import_file`, `FsDownloadLedger`; port `big_node`, `big_nodule_wasm`, `big_ndk_testing` | **yes**: moves plus one signature change | `nextest -p big_blobs -p big_blobs_native` (mount, hard-link/copy/cross-device, `filesystem_*` restart tests moved), `-p big_node -E 'test(e2e::boot) or test(e2e::peers)'`, `big_nodule_wasm` materialize tests; guardrails `lint` (symbol budget: native crate absorbs `mount.rs`, so the exemptions follow) | `cargo tree -p big_blobs ... -i fs4/rustix/tempfile` empty (they are gone from `big_blobs`) |
| 2 | **De-tokio, de-std.** Replace the three `spawn_blocking`s (`SyncReader` chunk read and outboard compute are in-memory on mem, so run inline/yield; keep a native `spawn_blocking` only inside native), `tokio::spawn`, `tokio::time::timeout`, `SystemTime`; tokio features -> `macros, io-util, rt, sync` (no `fs`; `time` only if the project's wasm timer shim exists); iroh-blobs `default-features = false`; native composition turns on `fs-store`; split the resumable download into native | **partly**: the blocking-call sites are real rewrites (the outboard `SyncIoBridge` is the hard one; a Send-everywhere inline pipe, per the browser-async research) | `nextest -p big_blobs` encrypt suites (1,231 test lines) and `documents` tests unchanged; add a mem-store-only test that runs `add_encrypted_stream` on a current-thread runtime | `cargo tree ... -i mio` and `-i redb` empty; `cargo check -p big_blobs_core` |
| 3 | **Database alias.** Name `type Db` once through `sqlite_rs_alias`; no native-only `Tx`; once the automata lane lands the per-target alias, switch | yes, mechanical (the alias is already in `lib.rs`) | the whole `big_blobs` suite on a **one-connection native runtime** (`SqliteRuntime` inline/pool of 1): it must pass unchanged. Any deadlock is a transaction held across a second use of the same database and is fixed here, not in the browser | with webnode 2a: `cargo check -p big_blobs --target wasm32-unknown-unknown` starts being meaningful once `big_cabinet`/`keyed_frontier_sqlite` build |
| 4 | **`big_blobs_web` over `mem` with an ephemeral blobs database (2.4 A).** `memory(quota)`, quota enforcement in `put`, `BlobModes` for web, `Unsupported` for `importFile`/`materialize` | new code, small | `nextest -p big_blobs_web` on native with the same code (the crate compiles on native for tests: mem store, quota, modes, refusals) | `cargo check -p big_blobs_web --target wasm32-unknown-unknown`; add `[builds.wasm32-unknown-unknown]` to `big_blobs` and `big_blobs_web` guardrails; `cargo x guardrails check-matrix` |
| 5 | **Browser test, single node.** `wasm-bindgen-test`/Playwright (`.agents/skills/playwright`, `dayframe_web` pattern): boot blobs on `WebDb` + mem store, `put` -> `stat` -> `read` (range) -> cipher pair (`add_encrypted`, serve `C` virtually) -> quota refusal -> `importFile` and `materialize` answer `Unsupported` | n/a | the same scenario as a native test on the same crate | runs in headless Chromium against the web fixture |
| 6 | **Offload to an anchor.** Events mask from `BlobModes.serve`; anchor push intercept; worker push; observation -> `BlobStat.durable`; quota eviction of offloaded blobs | new; the integration is the cost | native two-node test (web-config node + native anchor on the in-process relay fixture): blob appears on the anchor, `durable` flips, eviction frees quota, unoffloaded `put` over quota is refused | extended Playwright test with the `web_fixture` relay and a native anchor process |
| 7 | **Lazy fetch on read + ArtifactStore removal (section 4).** `FetchMode::Demand`, a demand entry in admission, ranged streaming read from the chosen holder, registry check becomes `stat`-with-demand, delete `ArtifactStore`/`BlobArtifacts` | new; the admission change is the cost | native: a node with `Demand` mirrors nothing until read; range read streams from a peer; registry suites pass on `Arc<BlobService>` | Playwright: reload the page, the registry's component is fetched from the anchor on first use |
| 8 | **OPFS store (later).** `Store::from_client` backend; `Durability::Origin`; persistent blobs database + boot `reconcile` (2.4 B); `DownloadLedger` trait for resumable downloads | new, contingent on open question 4 | the reconcile logic on native with a fault-injecting store (drops blobs between runs) | OPFS test in a Playwright worker; reload-survival |

Stages 0-3 are native-only changes with no browser risk and are the "mostly mechanical" part the operator expects
(1 and 3 are mechanical in the strict sense; 2's blocking-call rewrites are the honest exception). Stages 4-5 are the
first time anything runs in a browser; 6-7 are the protocol work; 8 is deferred by decision.

## 6. Open questions for the operator

1. **State lifetime now (2.4).** Ephemeral blobs databases on web with the mem store (A, recommended), or a
   persistent database plus the reconcile from day one (B)? B is the right end state either way; A is what keeps the
   first browser milestone from needing it.
2. **Offload direction (3.5).** Push from the web node to its anchor (recommended: matches "a mother never dials" and
   upstream's `Push`), or have the anchor pull over an ALPN connection the web node opened? Push needs an events
   handler on the anchors (today `BlobsProtocol::new(store, None)`).
3. **Where blob modes are published (3.2).** A `blobs` section of the node profile datum (ADR 056 §2; no schema in
   code yet) with the local `GetBlobModes` meanwhile, or only the local method and per-peer discovery by ALPN?
4. **OPFS backend and the fork.** The upstream `from_client` docs list `ExportBao`, `Observe`, `ImportBao`; our
   encrypted blobs also need the fork's virtual-blob `Command`s (PR #257, open, dirty). Should the OPFS store
   implement them, or be a write-through persistence layer under a `MemStore` (hot in mem, cold in OPFS) so virtual
   blobs come for free? The second is far less code and keeps one implementation of the virtual path.
5. **Naming.** Is `big_blobs` = the browser-capable core with `big_blobs_core` kept as the protocol/contract crate
   (this doc's assumption), or should the runtime crate be renamed?
6. **Quotas.** Who sets the default web quota (a fraction of `navigator.storage.estimate()`, a fixed budget, per
   user config)? A `mem` store lives in the tab's heap, so the realistic ceiling is hundreds of MiB, not the origin
   quota.
7. **Does a web node serve `Get` at all?** It costs relay bandwidth and a tab that reloads vanishes. Proposal: on,
   throttled, last in source ranking; the alternative is `serve.get = false` until OPFS.
8. **ADR 056 dependency.** Delegation needs the `anchors` datum, which waits on keyline. The interim (connected,
   always-on peers that mirror the inventory) is a stopgap: acceptable, or hold stage 6 for anchors?
9. **Discrepancy with the brief.** The brief lists "retention files" and "staged-upload tempfiles" as native
   pieces. At f17cc4c1c I found neither in production code (retention is SQLite; `tempfile` is only the mount
   scratch dir for a memory store; staged uploads are in-memory ids). If those live on another branch, point me at
   it; the map in section 1 would grow a row.
10. **iroh-blobs features on web (UNVERIFIED).** Whether `store.downloader(&endpoint)` and `BlobsProtocol` need
    blobs' `rpc` feature (noq endpoint setup) under wasm, as the node-139 survey asks. The plan assumes no; stage 2's
    `cargo tree` and the fork's wasm CI decide it, and it depends on the rebase another lane is doing.
11. **Gate on webnode.** Stages 4 onward need `big_cabinet` and `keyed_frontier_sqlite` to build for
    `wasm32-unknown-unknown` (webnode 2a/2d). Is the intended order to land stages 0-3 now and wait, or to pull the
    cabinet wasm build forward?
