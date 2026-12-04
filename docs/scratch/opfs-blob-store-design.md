# OPFS-backed iroh-blobs store for web nodes (node-142): design for review

Status: Design, B1 approved by the manager (2026-12-02). S1 (fork seam) and S2 (`iroh_blobs_opfs` with in-memory and directory backends) are implemented; S3 (OPFS backend and the browser test) is next. Sections 0-7 are the reviewed design, section 8 the browser patterns it follows.
Owner: nodules lane (node-142)
Updated: 2026-12-03
Scope: A durable iroh-blobs store for web nodes: persistence seam in the fork, file backends, SQLite metadata, crash consistency, testing.

Status: design only, no implementation until reviewed. Reads against the fork `dman-os/iroh-blobs`
`townframe/rebase-main` @ cf0d792f (upstream main + virtual blobs, ranged fetches, `SyncReader`), and against
`docs/scratch/big-blobs-web-design.md` (node-140) sections 2.1, 2.4 and question 4.

## 0. Findings that shape the choice

1. **`Store::from_client` is not what we need to build on.** It exists so a custom actor can answer `proto::Request`
   (23 commands, below). Option B never uses it: the persistent store *is* the fork's `MemStore` actor, converted with
   `Store::from(mem)` as `big_blobs_web::memory` already does. `from_client` matters only for option A.
2. **The mem actor is the full store.** `src/store/mem.rs` (1851 lines) already implements all 23 commands, gc
   sessions that freeze entries, temp tags and batch scopes, `Observe` via a `watch` per entry, virtual entries
   (`BaoFileStorage::Virtual { outboard, size, provider }`), `SyncReader`, and a browser-only incremental outboard
   (`mem/import_outboard.rs`, `wasm_browser` cfg). What it lacks is exactly two things: bytes that live outside the
   heap, and any durability. Everything in `BaoFileStorage` is `Bytes` / `SparseMemFile` / `Bitfield`.
3. **The read path is synchronous.** `DataReader` implements `bao_tree::io::mixed::ReadBytesAt`
   (`fn read_bytes_at(&self, offset, size) -> io::Result<Bytes>`), as does `SyncReader`, and the
   outboard goes through `Outboard`'s sync reads. OPFS `FileSystemSyncAccessHandle` is synchronous (`read({at})`,
   `write({at})`, `truncate`, `flush`, `getSize`), available only in a dedicated worker, which is where the web node
   runs. So an OPFS file is a better fit for `ReadBytesAt` than an async API would be. Only *opening* a handle
   (`createSyncAccessHandle`) is async, and a handle is exclusive per file (a second open fails while one is held).
4. **Blob bytes are the large part, bookkeeping is not.** The pre-order outboard at the fork's `IROH_BLOCK_SIZE`
   (chunk group 16, 16 KiB blocks) is 64 bytes per parent node, about 0.2% of the data (1 GiB blob: roughly 2 MiB).
   Outboards, bitfields, tags and the entry table can stay resident; data cannot.
5. **The fork's `fs` store cannot be ported cheaply.** `fs.rs` + `fs/*` is about 9.1k lines on `std::fs`, redb,
   `libc`, reflink and `tokio/rt-multi-thread`, all behind `fs-store`. Its entity/metadata actor design is the
   reference for *crash ordering* (section 3), not code to reuse.
6. **Gaps in the mem actor a persistent version must close** (both options): `import_byte_stream` accumulates the
   whole stream in a `Vec` and then computes the outboard (`mem.rs:1237`), so a large upload peaks at the blob size
   in the heap even if it is later spooled out. With OPFS it must spool to a temp file with an incremental outboard.
   `import_bytes` takes a caller-supplied `Bytes`, so its peak is the caller's problem.
7. **WebDb is not on main yet.** `sqlite_rs::WebDb` (`open_memory`, `open_opfs` over the `sahpool` VFS, one
   connection, `install_opfs_pool`) lives on the webnode lane (`.claude/worktrees/nodule-e2e`, `src/sqlite_rs/web.rs`).
   The sahpool owns a pool of pre-allocated OPFS files in its own directory with exclusive handles, so a store file
   directory beside it does not collide, but both live in the same worker and the same capacity budget.

The fork's `proto::Request` has 27 variants (upstream's 23 plus the fork's SyncReader, BuildOutboard, AddVirtual and
AddVirtualWithOutboard): ListBlobs, Batch, DeleteBlobs, ImportBao, ExportBao, ExportRanges, SyncReader, Observe,
BlobStatus, ImportBytes, ImportByteStream, BuildOutboard, AddVirtual, AddVirtualWithOutboard, ImportPath, ExportPath,
ListTags, SetTag, DeleteTags, RenameTag, CreateTag, ListTempTags, CreateTempTag, SyncDb, WaitIdle, Shutdown, GcRun.
The `Store::from_client` doc (api.rs) says a custom store answers what it supports and errors or drops the rest;
per the brief the downloader/provider minimum is `ExportBao`, `Observe`, `ImportBao`.

## 1. Option A: a full store actor over OPFS files

Shape: a new actor serving every command; per blob two OPFS files (`<hash>.data`, `<hash>.obao`) plus a metadata
store holding entry state (partial/complete/virtual + provider + size), partial-blob bitfields, tags; temp tags
in memory; gc over the metadata.

- **Commands to implement:** all of them. The ones the downloader/provider need (ImportBao, ExportBao, Observe,
  ExportRanges, BlobStatus, ListBlobs) are about a third; tags, temp tags, batch scopes, gc session freezing,
  DeleteBlobs, ImportBytes/ByteStream, BuildOutboard, virtuals, SyncReader, WaitIdle, SyncDb, Shutdown are the rest.
  ImportPath has a `wasm_browser` variant in mem already (no filesystem paths in a browser).
- **Crash consistency:** designed from scratch against the fs store's ordering rules (section 3). Full control, full
  burden, plus a new copy of the entry/gc/freeze concurrency rules the mem actor has already hardened (the
  `update_unfrozen` + gc freeze interplay, `deferred` queue while a gc session runs).
- **Virtual blobs:** reimplemented. `AddVirtual`/`AddVirtualWithOutboard`/`BuildOutboard` and the
  store-before-virtual precedence rule exist in mem and fs; a third copy would be the third place to keep in sync with
  fork rebases.
- **Memory:** best possible. Nothing resident but the entry table.
- **Size:** 3,000-4,000 lines in practice (a mem.rs-sized actor 1.8k + persistence 1k + the streaming import
  and tests), most of it a duplicate of logic the mem actor owns.
- **Where:** a separate crate is feasible (no fork changes) but it duplicates the actor and must track
  `proto::Command` changes in every fork bump.

## 2. Option B: write-through persistence under the MemStore actor

B has three variants; only the third is worth building.

- **B0, no fork change (wrap `MemStore`):** a `from_client` actor in front of an inner `MemStore`, forwarding commands
  and recording effects, replaying everything into the inner store at boot. Boot hashes every byte again
  (O(library) CPU) and the whole library is in the heap forever. Rejected: it moves neither the memory ceiling nor
  boot cost, and observing effects from outside the actor is racy.
- **B1, the seam in the fork (recommended):** give the mem actor a persistence/backing seam and keep one actor.
  - `BaoFileStorage::Complete { data: Bytes, .. }` and `Partial { data: SparseMemFile, .. }` get a data location:
    `enum Data { Mem(Bytes | SparseMemFile), File(Arc<dyn SyncFile>) }`, where `SyncFile` is
    `read_at / write_at / set_len / flush / len` (sync, mirroring `ReadBytesAt`/`WriteAt`). `DataReader` and
    `SyncReader` read through it, so large blobs are served straight from OPFS with no resident copy. No cache (house
    rule: no caches before fixes).
  - Outboards (about 0.2% of data) and bitfields stay resident, also persisted. Virtual entries are resident
    (outboard + size + provider name) and persisted; provider re-registration at boot is the application's job, as
    the fork already documents.
  - A `Persistence` trait the actor calls at the few mutation sites: `restore()` at construction (entries + tags),
    `open_data(hash, size) -> SyncFile`, `commit_complete(hash, outboard)`, `commit_partial_progress(hash, bitfield)`,
    `commit_virtual(hash, ..)`, `delete(hashes)`, `set_tag / delete_tags / rename_tag`. The mem actor has a handful of state
    mutation sites for entries (`import_bao`, `finish_import`, `finish_build_outboard`, `AddVirtual*`,
    `DeleteBlobs`/gc sweep) and for tags, so the seam is narrow.
  - `Options { persistence: Option<Arc<dyn Persistence>> }` with `None` = today's behaviour, so the plain mem store
    and every existing test are unaffected.
  - Streaming ImportByteStream: spool to a temp `SyncFile` and compute the outboard incrementally (reusing
    `import_outboard`'s yielding reader over a file instead of `Bytes`), so a large upload never holds the blob in
    the heap.
- **Commands to implement:** none new. All 23 stay in the one actor; the seam touches the commands that mutate entries or
  tags and the readers that need `SyncFile`.
- **Virtual blobs:** free, and stay one implementation across mem/fs/OPFS.
- **Memory:** data off-heap, outboards resident. 10 GiB of blobs costs ~20 MiB. The real wasm ceiling then becomes
  the entry table plus transient import buffers, not the library size.
- **Size:** fork seam + streaming import + tests about 600-900 lines; the backend crate about 1,000-1,300 (below).
  Total about 1.6-2.2k, about half of A, with no duplicated actor.
- **B2 (explicitly not now):** hot data cache in front of `SyncFile`. Only if measured reads are slow.

Recommendation: **B1.** A reimplements what the mem actor already proves (freeze/gc/scopes/virtuals) and doubles
the fork-tracking surface for a benefit (no resident outboards) of about 0.2% of data. B1 is the smaller diff, keeps
the virtual-blob path unique, and the seam is also what lets the same crate serve a native temp-dir store in tests.

## 3. Crash consistency and partial blobs (the same rules for A and B1)

Rules taken from the fs store (data written and flushed before the metadata that claims it):

- **Complete blob:** write data to `tmp/<id>`, compute/verify outboard, `flush()` data, then one metadata
  transaction inserts the entry as `Complete` (with outboard) and the data file is renamed/keyed by hash. OPFS has no
  atomic rename for sync handles, so the data file is named by a store-generated id from the start and the metadata
  row maps hash to file id; the commit is the single row insert. A crash before the row leaves an orphan file, swept at
  boot.
- **Partial blob:** data and outboard sparse files by file id. The persisted bitfield is a *lower bound*: it is
  written only after the corresponding `write_at`s are `flush()`ed, batched (every N leaves or T ms, and on
  `WaitIdle`/`SyncDb`/`Shutdown`). A crash after a write but before the bitfield update loses only the unflushed range
  (re-downloaded), never claims bytes that are absent. Bao verification makes stale-or-torn leaf data unreachable
  because a range is claimed only when its bitfield bit is persisted.
- **Delete / gc:** metadata row first (committed), file removal after; orphan sweep at boot removes files without a
  row. A row with a missing/short file (browser eviction when `storage.persist()` was not granted) is dropped at
  boot and reported, which is exactly the reconcile in node-140 2.4 option B.
- **Tags:** one transaction per tag command; multi-tag commands (RenameTag, DeleteTags) are one transaction.
- **Metadata store:** SQLite through `WebDb` on one private connection (tables: `entry(hash, kind, size, file_id,
  outboard, bitfield, provider)`, `tag(name, hash, format)`). Atomic multi-row commits are what makes the above cheap;
  a hand-rolled OPFS journal would be about 300 more lines and re-derive them. The store's own database, separate
  from the node database and from `big_blobs`' ephemeral/persistent blob-state databases (2.4 invariant
  `durability(sql) <= durability(store)` holds because the store's metadata is part of the store).
  Dependency note: `WebDb` is not on main; until it lands, native tests use `sqlite_rs` native and the wasm side waits
  on the webnode lane (open question 2).
- **Single owner:** the node worker's existing leader Web Lock (section 8), not a second lock. A second opener
  fails in `createSyncAccessHandle` and that is a fatal start-up error (section 8). Handles close on drop.
- **Handle budget:** one open `SyncFile` per blob being written or read; closed when the entry has no readers
  (a small LRU of open handles, capped, because handles are exclusive and each pins an OPFS file).

## 4. Where the code lives

- **Fork (`townframe/rebase-main`):** the seam only: `Persistence` + `SyncFile` traits, `Data` enum, `Options`
  field, streaming byte-stream import. It rebases as a contained diff in `mem.rs` and is upstreamable as "mem store
  with pluggable storage". PR #259's `from_client` is not involved.
- **Townframe: new crate `iroh_blobs_opfs`** (`src/iroh_blobs_opfs`, deps: iroh-blobs fork, `sqlite_rs`; no `big_*`):
  `trait BlobFiles` (directory-level: create/open/remove/list returning `SyncFile`), `Persistence` implementation over
  `BlobFiles` + sqlite metadata, boot restore + orphan sweep, backends: `MemFiles` and `DirFiles` (native, tempdir)
  always; `OpfsFiles` behind `cfg(wasm_browser)` (web-sys `FileSystemSyncAccessHandle`, directory handles, Web Lock).
  `big_blobs_web` composes `iroh_blobs_opfs::open(..)` instead of `memory(..)` (its quota still applies in the put
  path; the ceiling is now OPFS quota, not heap). Guardrails: add a `[builds]` contract for native and
  `wasm32-unknown-unknown`.
  Not in the fork because it carries townframe policy (sqlite, Web Locks) and only the seam needs upstream review.

## 5. Testing

- **Native, no browser:** the `BlobFiles`/`SyncFile` seam has `MemFiles` (BTreeMap of locked `Vec<u8>`) and
  `DirFiles` (temp dir). A third, `CrashFiles<F>`, wraps either and models flush semantics: writes sit in a pending
  buffer until `flush()`, and a test calls `crash()` to drop pending writes (optionally tearing the last write).
  Tests, all in-crate modules (no integration tests):
  1. a conformance suite run against the plain `MemStore` and the persistent store on `MemFiles` and `DirFiles`: import
     bytes/stream, ImportBao partial then complete, ExportBao ranges, Observe, tags, temp tags, batch, gc, delete,
     virtual add + provider serve, SyncReader;
  2. reopen tests: drop store, reopen on the same files, state equal;
  3. crash tests with `CrashFiles`: crash at every flush boundary during an import and during a partial ImportBao;
     after reopen no entry claims absent bytes and a resumed download completes (proptest over crash points);
  4. eviction test: delete a data file behind the store, reopen, entry dropped and reported;
  5. wasm-gated unit tests of pure logic (outboard streaming, bitfield batching) run natively.
- **Browser:** one `wasm-bindgen-test` in a dedicated worker (`run_in_dedicated_worker`) on headless Chromium through
  the flake-pinned Playwright browser farm (`.agents/skills/playwright`): import 5 MiB via byte stream, set a tag,
  start a partial ImportBao and stop it, close the store (handles released), reopen a new store on the same OPFS
  directory, assert the tag, ExportBao verifies the complete blob, the partial resumes, an `AddVirtualWithOutboard`
  entry survives, and a second opener without the lock gets the typed error. A second tab is not needed; a second
  store in the same worker covers handle exclusivity.

## 6. Plan (after review)

1. Fork: `Persistence`/`SyncFile` seam + `Data` enum + streaming byte-stream import; mem conformance tests still green
   with `persistence: None`. Separate PR on the fork branch, pin bump in townframe.
2. `iroh_blobs_opfs` with `MemFiles`/`DirFiles`/`CrashFiles` and the native suites.
3. `OpfsFiles`, Web Lock, browser test.
4. `big_blobs_web` composition, quota, boot reconcile hook (node-140 2.4).

## 7. Open questions

1. Accept the seam in the fork (B1), versus keeping the fork untouched and copying the actor (A)?
2. Metadata in SQLite via `WebDb` (needs the webnode lane's `sqlite_rs` web module on main), or an OPFS-only journal
   to remove the dependency and the 1-connection constraint?
3. Durability knob: partial-bitfield flush interval and whether `flush()` on every completed blob is acceptable on
   mobile browsers (flush cost varies). Default proposal: flush on complete, batched for partials.
4. `storage.persist()`: do we request it at boot and refuse to claim `Durability::Persistent` if denied? (feeds
   `StorageModes.durability` in node-140.)
5. Crate name and home: `iroh_blobs_opfs` in townframe (proposed), or fold into `big_blobs_web`?
6. Anything on the web side that wants the store usable from a different worker than the owner? Exclusive handles
   make that impossible without proxying through the owner (the node already is one worker).

## 8. Browser patterns we follow (not invented here)

Read: n0-computer/iroh-blobs #187 (browser builds, mem store only), #323 (mem store does not block the browser
thread while hashing), #339 (wasm test that timers fire during a large import), issues #90/#84 (the fs store's
`std::fs` is not abstracted for browsers; upstream's answer for browsers is the mem store); ours: `sqlite_rs::web`
and `big_hive_web::worker` (on origin/stack/node-129-node-on-hive). Note: `secrets_rs` on that branch has no
WebCrypto/IndexedDB backend (browser secrets are rows in `WebDb`, `big_hive_web/secrets.rs`), so there is nothing
to take from it.

1. **Yield while hashing (#323).** Browser work runs on one thread; a long synchronous loop starves the page and the
   node's own timers and messages. The mem store's `import_outboard` computes the outboard incrementally and yields
   to the event loop (`n0_future::time::sleep(ZERO)`, a `setTimeout`) once a turn exceeds `MAX_TURN` = 8 ms
   (browsers clamp nested timeouts to >= 4 ms, so yielding more often only waits). Applied: the streaming import
   (S1) feeds the same `compute` from a file-backed reader instead of `Bytes`, with the same turn budget, and
   every other loop over file data in the store (restore at boot, outboard reads) also yields per turn. Sync
   `SyncFile` calls are short and are not themselves a reason to yield.
2. **Prove it in wasm (#339).** Upstream proves the yielding with a `wasm-bindgen-test` that keeps a timer ticking
   during a large import. S3's browser test includes the same assertion for the file-backed import (ticks counted
   between start and end of a multi-MiB `import_byte_stream`).
3. **Timers, time, spawn, entropy, cfg.** Only `n0_future::time` (`sleep`, `Instant`, `SystemTime`), never
   `tokio::time` or `std::time::Instant` (panics on wasm); tasks through `n0_future::task` (`spawn`, `JoinSet`);
   code that differs by target uses the `wasm_browser` cfg alias from the fork's `build.rs`; `getrandom` with the
   `wasm_js` backend; no multi-threaded runtime assumptions. The fork's CI line is `cargo build --target
   wasm32-unknown-unknown --no-default-features` plus a check that the wasm has no `import "env"`; the seam
   must keep that green, and S3 adds the same check for `iroh_blobs_opfs`.
4. **Non-`Send` handles (sqlite_rs).** `FileSystemSyncAccessHandle` is `!Send`; store futures are `Send` on every
   target. Follow `sqlite_rs::web`: wrap once, at the boundary, in `send_wrapper::SendWrapper` (it panics if touched
   from another thread, the signal to revisit), never a blanket `unsafe impl Send`. The store runs on the worker's
   one thread, so no actor or channel hop is needed.
5. **Handle lifetime and locking (big_hive_web).** The worker takes one exclusive Web Lock at start-up
   (`navigator.locks.request`, never settling, held for the life of the worker) and only then opens OPFS: a reload
   starts a new worker while the old one is torn down, and exclusive sync access handles cannot be opened by two
   workers. The blob store uses that same lock (the node is one leader worker) and its own OPFS directory beside
   the sqlite pool's (`POOL_DIRECTORY`); it does not add a second lock. Handles are opened lazily, held while an
   entry is read or written, and released on drop; the pool of open handles is capped.
6. **Errors when OPFS is unavailable or full.** In `big_hive_web` a storage fault at start-up (`install_opfs_pool`
   fails: no secure context, not a dedicated worker, handles held) panics the worker; a storage fault later is a
   bug or a dead disk and panics; only requests the page got wrong are answered with errors. Applied: opening the
   store returns an `io::Error` the node's start-up treats as fatal, and there is **no silent fallback to the mem
   store** (it would break the `durability(sql) <= durability(store)` invariant). Quota exhaustion on a write is an
   external edge error and is answered to the requester (`api::Error` on the `ImportBao`/import reply), not a
   panic. Background write failures are sticky and surface on the next `sync()` (S1's `Persistence` contract).
7. **One connection (C87, sqlite_rs).** The store's metadata database is its own `WebDb`: one connection, one
   writer XOR many snapshots through a FIFO semaphore; a task holding a snapshot must not wait for the writer. The
   store's writer task is the only user and never holds a snapshot while awaiting a write. Migrations via
   `WebDb::apply_migrations`.

## 9. Persistence is the page's to request (found by the browser test)

`StorageManager.persist()` exists only in a window; a worker has `persisted()` and `getDirectory()` but not `persist()`
(the first browser run died on `arg0.persist is not a function`). So `OpfsFiles::open` only reads
`navigator.storage.persisted()` and reports it (`OpfsFiles::persisted`); asking the browser to make storage persistent
is the page's job, before it starts the node worker (`iroh_blobs_opfs_web`'s page does, and shows the answer). The
store never depends on the answer: an evicted blob is found by `FilePersistence::open` (`Opened::dropped`) either way.
Section 3's and section 7's "request `storage.persist()` at boot" is superseded by this.

## 10. Evicted blobs: what the store reports and what the node must do (design call open)

`iroh_blobs_opfs::open` drops entries whose files are gone or short and returns their hashes (`Opened::dropped`).
`big_blobs_web::opfs` hands them on through the returned `Storage` (`Storage::with_lost`, read as
`Blobs::lost_at_boot()`): no second constructor, and a store that loses nothing never calls it. The reconcile itself
is not written; this is what it has to touch, and the one call that is not mine to make.

- **The retraction machinery exists.** `Admission::available(inventory, digest, false)` sets the pair's `bytes` to 0
  and marks it dirty; the projection (`admission/project.rs::apply`) then recomputes `state.bytes` from the store
  (`local_bytes`), withdraws the pair's part (so the node stops advertising it) and claims bytes only for a pair that
  `retains_bytes()`. The workers' normal selection fetches a selected pair whose bytes are absent. So for a pair an
  inventory still pins, "retract" and "re-fetch" are one path: flip `bytes`, and the existing loop re-fetches it.
- **What is missing is the lookup from a lost store hash to the pairs.** A pair is keyed by `(inventory, digest)` and the
  store hash of a plaintext blob is `Hash::from(digest)`, but an encrypted blob's store entry is its ciphertext, found
  by the `ct:<hash>` tags (themselves persisted, their target now lost). A lost hash therefore maps to the digest equal
  to it and to every digest whose ciphertext tag names it. A bulk `UPDATE ... SET bytes = 0, dirty = 1 WHERE digest IN
  (...) AND bytes = 1` plus one wake-up is the whole write.
- **The call:** claims that are not pins. `ByteOwnership` also holds claims for owners that are not inventories (an
  upload staged by `put`, until something references it). Bytes of those cannot be fetched again, so for them the
  choices are to release the claim (the uploader's `reach` then fails as for any absent blob) or to keep it and surface a
  typed error on the next read. This is the retract-versus-refetch question; pins re-fetch, uploads cannot.
- **Native parity:** the filesystem store has no equivalent report today (it fails or treats a missing file as an
  error); if it should drop and report like OPFS, `big_blobs_native` calls `with_lost` the same way and the reconcile is
  shared.

Needs a decision on the upload claims before the reconcile is written; the plumbing above is in place for it.
