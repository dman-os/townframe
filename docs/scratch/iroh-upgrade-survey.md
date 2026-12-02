# iroh-family upgrade survey (node-139)

Survey and plan only; nothing here was built. Facts come from crates.io metadata, upstream
CHANGELOGs, `gh api` compares and our manifests/lockfiles at `origin/stack/node-129-node-on-hive`
(f17cc4c1c). Items marked UNVERIFIED need a build to confirm.

## 0. Findings that change the brief

1. **Our iroh-blobs fork is not "0.104.1 plus add_stream".** The add_stream fix is upstream 0.104.1
   (#333). Our pin `8e077111` (branch `townframe-0.104.1`) is exactly v0.104.1 plus 5 commits:
   virtual blobs, a virtual-blob example, ranged fetches, `SyncReader`, and a gc test fix. big_blobs
   depends on all of it (`new_with_virtuals`, `load_with_virtuals`, `virtual_blob::{Provider,
   SyncReader, DynVirtualSource, VirtualProviders}`). The fork stays; it needs a rebase (section 3).
2. **irpc 1.0 has no `irpc-iroh`.** It was folded into irpc (`irpc` feature `iroh`, changelog
   "Move irpc-iroh into irpc #122"). irpc-iroh 0.17.0 requires `irpc ^0.17` and is dead-ended. The
   only user of irpc-iroh in our tree is `src/daybook_core` which is out of the workspace, so the
   `irpc-iroh` line in root `[workspace.dependencies]` is deletable, not portable.
3. **irpc 1.0 dropped the `spans` feature** (spans are created by irpc itself, opentelemetry moved to
   a separate `irpc-opentelemetry` crate). Nine manifests name `features = [.., "spans"]`
   and will fail to resolve.
4. **iroh's default TLS provider is already ring.** iroh 1.4.1 and 1.5.0 both have
   `default = [metrics, fast-apple-datapath, portmapper, tls-ring]`; aws-lc is opt-in
   (`tls-aws-lc-rs`). The only aws-lc-rs in our root lock comes from async-nats/rustls/
   tokio-websockets, not iroh. The browser crates already pass `default-features = false,
   features = ["tls-ring"]` (big_hive_web, big_automata_web); that is still right because default
   also pulls `portmapper`/`fast-apple-datapath`/`metrics`.
5. iroh-blobs 0.105.0 is the first release built on irpc 1.0 (`irpc ^1.0.0`) and iroh `^1.0.0`
   (so 1.5.x is fine). irpc 1.0 and iroh-blobs 0.105 move together: irpc must go to 1.0 in the
   same step as iroh-blobs, otherwise two irpc majors coexist (blobs' protocol types would not
   unify with ours; `Client`/`Service` of different versions are distinct crates).
6. big_hive_iroh uses a different subduction rev (`13c2126a`, subduction_iroh 0.13.0) from the
   workspace pin (`082f51f4`, 0.10.2); both are in the root lock. Both require `iroh = "1.0"` and do
   not use irpc/noq, so neither blocks the iroh bump.

## 1. Inventory

Lock versions (root `Cargo.lock`; `src/wasm_utils_rs/Cargo.lock` has only irpc 0.17.0, noq/noq-proto/
noq-udp **1.5.0**, n0-error 1.0.3, n0-future 0.3.2; `src/btress_sysadmin/Cargo.lock` has none).

| crate | locked (root) | latest | target | notes |
|---|---|---|---|---|
| iroh | 1.4.1 | 1.5.0 | 1.5.0 | semver-minor; 1.4.2/1.5.0 are relay fixes, `set_affinity`, path-wait helpers; no breaks |
| iroh-base | 1.4.1 | 1.5.0 | 1.5.0 | transitive (blobs/tickets/subduction use it) |
| iroh-relay | 1.4.1 | 1.5.0 | 1.5.0 | req `^1.4.2` from iroh 1.5; used with `server` feature in big_hive_iroh dev-deps |
| iroh-dns | 1.4.1 | 1.5.0 | 1.5.0 | transitive |
| iroh-tickets | 1.0.0 | 1.0.0 | no change | |
| iroh-metrics | 1.0.2 | 1.0.3 | follows | transitive |
| iroh-util | 0.7.0 | 0.7.0 | no change | blobs dep |
| iroh-io | 0.6.2 | 0.6.2 | no change | blobs dep |
| iroh-blobs | fork 0.104.1+5 | 0.105.0 | fork rebased on v0.105.0 | needs irpc ^1.0.0 |
| irpc / irpc-derive | 0.17.0 | 1.0.0 | 1.0.0 | blobs 0.105 requires `^1.0.0` |
| irpc-iroh | 0.17.0 | 0.17.0 (last) | remove | merged into irpc feature `iroh`; only daybook_core (excluded) used it |
| noq / noq-proto / noq-udp | 1.4.0 | 1.5.0 | 1.5.0 | iroh 1.5 requires `^1.5.0`; wasm lock already at 1.5.0 |
| n0-future | 0.3.2 | 0.3.2 | no change | |
| n0-watcher | 1.0.1 | 1.0.1 | no change | |
| n0-error | 1.0.1 (root) / 1.0.3 (wasm) | 1.0.3 | 1.0.3 | irpc 1.0 requires `^1.0.3`; root lock moves |
| netwatch, portmapper | 0.19.3 | follows iroh | follows | native-only transitive |
| quinn 0.11.x | present | n/a | n/a | not iroh-family; comes from other deps |

Compatible target set: iroh/iroh-relay/iroh-base 1.5.0, noq 1.5.0, iroh-tickets 1.0.0, iroh-blobs
0.105.0 (fork), irpc 1.0.0 (with `iroh` feature if anything needs it; none of ours does), n0-future
0.3.2, n0-watcher 1.0.1, n0-error 1.0.3. There is no 1.0-compatible irpc-iroh and none is needed.

### Who uses what (workspace manifests; daybook_* are excluded and ignored)

- iroh: big_node, big_cabinet (dev), big_blobs, big_hive_iroh, big_hive_web and big_automata_web
  (`default-features = false, features = ["tls-ring"]`), service_utils_rs (optional, literal
  `version = "1"`), service_client_iroh_rs (literal `version = "1"` plus a dev `workspace = true`).
- iroh-relay: big_hive_iroh (dev, `server`).
- iroh-tickets: big_node. iroh-blobs: big_node, big_blobs.
- irpc (workspace or literal 0.17.0): big_nodule, big_dispatch, big_cartridges_core, big_dispatch_core,
  big_cabinet, big_cabinet_core, big_nodule_core, big_blobs, big_blobs_core, big_automata_rpc_core,
  big_hive, service_core_rs, service_utils_rs, service_client_native_rs. Literal `0.17.0`
  (not workspace) in: big_automata_rpc_core, big_hive, service_core_rs. `spans` in: big_blobs_core,
  big_hive, big_nodule_core, big_cartridges_core, big_dispatch_core, big_cabinet_core,
  big_automata_rpc_core.
- n0-future: big_automata, big_hive, big_hive_iroh, big_automata_rpc, service_core_rs,
  service_utils_rs, service_client_native_rs, service_client_iroh_rs (literal `"0.3"`).
- noq, n0-watcher, n0-error, irpc-iroh: no direct dependency in any workspace crate (transitive only).
- subduction_iroh: workspace pin (082f51f4, 0.10.2, dev-dep of big_blobs and via big_hive) and
  big_hive_iroh (13c2126a, 0.13.0).

## 2. Breaking changes mapped to our sites

### iroh 1.4.1 -> 1.5.0, iroh-relay, noq 1.4 -> 1.5
No documented API breaks. Release notes list only additions (`SendStream::set_affinity`, path wait
helpers, relay URL path prefix) and relay robustness fixes. Expect a lock-only bump plus a green
rerun of the iroh-touching tests (below). Sites: service_client_iroh_rs, service_utils_rs/xrpc/iroh.rs,
big_hive_iroh, big_node/peers.rs, big_automata_web/host.rs, big_hive_web/embedder.rs. Behavioural
risk to watch: relay actor timing (1.4.2 reworks backoff and close bounds) in
`big_hive_iroh` e2e and the browser fixture relay (`web_fixture`).

### irpc 0.17 -> 1.0 (the real work)
Changelog items that can touch us (`[breaking]` unless noted):

- **`spans` feature removed**; request spans now created by irpc (#142), opentelemetry integration
  moved out (#129). Fix: drop `"spans"` from the 9 manifests above. Check that tracing output on
  the client and server span names still satisfies anything that asserts on them (UNVERIFIED; grep
  found no test asserting irpc span names).
- **Default features are now `rpc, iroh, stream, derive`.** The root entry
  `irpc = { version = "0.17.0", features = ["derive"] }` has defaults on, so adopting 1.0 would add a
  direct `iroh` dependency through irpc to every crate that uses `irpc.workspace = true`
  (big_nodule, big_dispatch, big_cabinet, big_blobs, service_utils_rs, service_client_native_rs).
  Fix: root entry becomes `default-features = false, features = ["derive"]`; crates that want
  `rpc` already say so. Keeps the wasm graphs iroh-free.
- **`WithChannels` is non-exhaustive (#139) and channel internals are hidden (#172).** Our sites build
  it with `WithChannels::from((request, tx))` (service_client_native_rs/transport.rs lines 156, 226)
  and name it in `From<WithChannels<Envelope<P>, Proto>>` bounds (service_core_rs/protocol.rs,
  big_dispatch/service.rs, big_nodule/e2e.rs, big_cabinet/authority/tests.rs, service_utils_rs/host.rs).
  Struct-literal construction or exhaustive field patterns break; `From<(R, tx)>` should survive.
  Any code that matched fields of a channel type or relied on channel internals will need adjusting.
- **Error reorg (#130, #138, #164) and removed deprecated functions (#136).** irpc errors are
  restructured into an enum with codes. Our own `type SendError`/`RecvError` impls in big_hive
  (e2e/rounds.rs, e2e/nodes/sim.rs, facade/net.rs) are for the big_hive `Connection` trait, not
  irpc's, and are unaffected. Grep for `irpc::Error`, `irpc::channel::...::RecvError/SendError`,
  `irpc::RequestError` found no direct use outside daybook_core, so the exposure is through `?`
  conversions on irpc `Result`s: the compiler will find them.
- **Cancellation semantics (#167, #169, #143, #140).** A cancelled send is treated as a dropped
  sender; a cancelled oneshot sender future resets the stream; remote-mpsc sends no longer block
  while the remote waits for closed. Mostly local in-process for us (`Client::local`, `mpsc::channel`)
  but behaviour-visible in `service_utils_rs` cancellation e2e (`e2e/cancellation.rs`) and
  service_client_native_rs transport. These are the tests that should prove the bump.
- **`rpc_requests`/derive (#121 hidden re-exports, #158 attributes and visibility preserved).** Three
  `irpc::rpc_requests` invocations (big_blobs_core and the *_core crates); #158 changes how
  attributes/visibility on protocol enums are emitted, so a `#[derive]`/`pub(crate)` that used to be
  dropped may now apply. Compile will tell.
- **`Handler` becomes a struct (#123), `IncomingRemoteConnection` cleanups (#128).** Only matters if
  we use irpc's remote listener; we do not (our wire is `service_utils_rs/xrpc/iroh.rs` over raw iroh
  streams), so none.
- **Mpsc receiver is pollable/`Stream` (#149):** additive; `mpsc::Receiver` sites
  (3 in tree) keep working, may allow simplification.
- Portable-atomic (#107): additive; MSRV 1.91 (check the pinned toolchain in `rust-toolchain`/flake).

### iroh-blobs 0.104.1 -> 0.105.0 (breaks relevant to big_blobs/big_node)
- irpc 1.0 (#335): types in blobs' public API change identity; our big_blobs `irpc` use of blobs
  protocol types must be on 1.0.
- `Store::from_client` for custom backends (#259, breaking): store implementations/trait shape
  changed. Our fork adds `Command` variants for virtual blobs in `src/api/proto.rs` and
  `store/{fs,mem,readonly_mem}.rs`; this is the main rebase conflict zone.
- Tag and temp-tag listings now stream (#344, breaking): call sites that `.list().await?` tags
  (big_blobs retention/ownership, big_node) get a stream instead of a Vec. Grep for `.tags()` and
  `temp_tags` in big_blobs when doing the stage.
- Provider event mask rules, observe disabled by default (#271, breaking): any `EventSender`/
  `EventMask` construction in big_blobs/serve and big_node/peers must opt into observe if it needs it.
- Push outcome reported to pusher (#348, breaking): `push` result type changes (big_blobs sync).
- Empty hash answered in the client, never in the store (#341, breaking): check
  `Storage`/`CipherBlobProvider` for special-casing the empty hash (a virtual provider must not
  be asked for it now).
- fs-store: imports sync before being recorded complete (#351, breaking, perf cost on imports),
  CrashConsistency (#353); both fs-store only.
- `unstable-util` feature gates rand-using helpers (#305, breaking): if big_blobs tests use
  `iroh_blobs::util::...` random helpers, enable `unstable-util` in dev-deps.
- Newer upstream main (not in 0.105.0): #349 "replace write protection with GC sessions"
  reshapes the gc `protect` API, which our fork's last commit touches. Rebase on the v0.105.0
  tag, not main, and revisit when 0.106 ships.

## 3. The iroh-blobs fork

Remote `dman-os/iroh-blobs`: branch `townframe-0.104.1` = `8e077111` = `v0.104.1` + 5 commits (no
behind). Diff, 18 files, about +2300/-120:

| commit | change |
|---|---|
| bb4d2799 | virtual blob entries from a caller-supplied outboard: `store/virtual_blob.rs` (+186; `Provider`, `VirtualProviders`, `DynVirtualSource`), `proto.rs`, `blobs.rs`, `mem.rs` (+459), `fs.rs` (+498), `fs/meta*.rs`, `fs/entry_state.rs`, `readonly_mem.rs` |
| 1334e397 | `examples/encrypted_virtual_blob.rs` |
| 8463ba62 | ranged fetches (`api/remote.rs` +174) |
| e8e69861 | wip sync reader (`SyncReader`, used by big_blobs `encrypt/{windowed,serve}.rs`) |
| 8e077111 | `fix(gc): pass the protect callback in gc_temp_to_named_handover`. Upstream landed this as #340 (test fix) and it is in 0.105.0, so drop on rebase |
| Cargo.toml | dev-deps `aes-gcm, hkdf, sha2, blake3` for the example |

The upstream PR for virtual blobs is ours: n0-computer/iroh-blobs#257, OPEN since 2026-10-03,
mergeable_state `dirty`, no review comments. Branch `feat/virtual-blobs` (b3d64103) is the
older shape of the same work (4 commits, 60 behind). So **upstream 0.105 does not contain the
fork's patch** (only the add_stream and gc test fixes are upstream). Do not drop the fork.

Rebase plan:
1. New branch `townframe-0.105.0` on tag `v0.105.0` (not main, which has #349 on top). Cherry-pick the
   four feature commits in order; skip 8e077111 (superseded by #340).
2. Expected conflicts: `api/proto.rs` (new `Command` variants vs `Store::from_client`/stream tag
   listings/proto rules `proto::rules`), `store/fs.rs` and `fs/meta.rs` (#351 sync-before-complete,
   #353 crash consistency, #334 file cleanup), `store/mem.rs`, `api/remote.rs` (#348 push outcome,
   #329/#341), `src/tests.rs`. Our added `Command`s must be threaded through the new
   `from_client` custom-backend path if the trait now requires it (UNVERIFIED).
3. Gate: fork `cargo nextest` (all features) plus our two native test suites that exercise it:
   `big_blobs` encrypt/serve/service tests, then wasm build (section 4).
4. Push as the fork's new branch, repin root `rev`, and keep the open PR #257 rebased in step
   (own it: fix/push without asking). Instrumentation, if any, in a separate commit.

## 4. Browser capability

Upstream 0.105.0 already CI-builds `wasm32-unknown-unknown` with `--no-default-features`, and with
`--no-default-features --features irpc/rpc` (browser irpc clients), asserting no `import "env"`.
The manifest has `cfg(all(target_family="wasm", target_os="unknown"))` sections (chrono
`js-sys/wasmbind`, `getrandom 0.4 wasm_js`) and the mem store no longer blocks the browser
thread (#323). Features:

- `fs-store` (default): redb, reflink-copy, libc, `bao-tree/fs`, `tokio/rt-multi-thread`. Native only.
- `rpc` (default): `noq`, `irpc/rpc`, `irpc/noq_endpoint_setup` (rustls/rcgen/futures-buffered,
  `noq/rustls-ring`). Needed for the blobs protocol over an iroh connection, which a browser peer
  wants. noq already builds for wasm32-unknown-unknown (wasm_utils_rs lock carries it); whether
  `noq_endpoint_setup`'s rcgen/rustls graph does is UNVERIFIED; the upstream CI "irpc/rpc" job
  suggests the rpc client part does, endpoint setup may not (it is for self-signed local test
  endpoints). If it does not, the browser needs `--no-default-features` plus the irpc `rpc`
  feature and iroh's endpoint, not blobs' `rpc` feature.
- `hide-proto-docs`, `metrics`, `unstable-util`: irrelevant to wasm.
- iroh is `default-features = false` in blobs; the browser build must supply `tls-ring` itself via
  its own `iroh` dep (the unified feature set; big_hive_web already does).
- Our fork adds stores code to `mem.rs`/`readonly_mem.rs`; virtual blobs and `SyncReader` are
  not fs-store gated (`virtual_blob` is an unconditional module), so they are available to the
  mem store in the browser. After rebase, the fork must pass the same wasm CI commands (add its own
  `cargo build --target wasm32-unknown-unknown --no-default-features` check; needs
  `RUSTFLAGS=--cfg getrandom_backend="wasm_js"`).

What this means for big_blobs. Today it is native-only (`[builds.native]` in its guardrails) and
`big_blobs_core` is the wasip3 contract crate. `Storage::memory()` and `Storage::filesystem()` already
split at service.rs; the fs-only items are `rustix` (fs), `fs4`, `tempfile`, `std::fs::File`
owner lock, `tokio::fs`, and heavy use in `service/mount.rs` (24 hits) and `encrypt/download.rs`
(11 hits) plus 1 each in documents, ownership, encrypt/store. Recommendation, smallest first:

1. Workspace `iroh-blobs` becomes `default-features = false`; big_blobs adds a cargo feature
   `fs-store` (default on) enabling `iroh-blobs/fs-store` + `rpc` and gating `Storage::filesystem`,
   `rustix`, `fs4`, `tempfile`, and the mount module. This is one crate, one feature, no new
   top-level symbols; big_node and native hosts keep default features, a browser host sets
   `default-features = false`.
2. Only if the gate pulls cfg through most of big_blobs (mount.rs and download.rs are the large
   ones) split the filesystem pieces into a `big_blobs_fs` crate; do not pre-split. Decide after step 1
   shows how entangled mount.rs is.
3. big_blobs' other dependencies are not browser-clean by default (big_hive, big_cabinet already build for
   wasm via big_hive_web; `keyhive_*` pins are the forks; `sqlite_rs` has the wasm backend). So the
   wasm build contract for big_blobs (`[builds.wasm32-unknown-unknown]` in its `guardrails.toml`)
   should be added only after stage 6 below and will likely expose more native-only code
   (`tokio::fs`, `Instant::now`, `spawn_blocking`) beyond blobs itself; keep it a separate,
   later stage.

## 5. subduction fork (automata lane)

- Both pinned revs (`082f51f4` 0.10.2, `13c2126a` 0.13.0) and upstream main (0.14.0) declare
  `iroh = "1.0"` in the workspace Cargo.toml and `subduction_iroh` consumes `iroh = { workspace = true }`.
  No irpc/noq/n0-* direct dependency. A caret `1.0` accepts 1.5.0, so **no fork change or repin is
  required** for the iroh bump; only the lock entries (`iroh` shared by both) move.
- subduction_iroh is on a pre-1.0 line of its own (0.10 vs 0.13 in the same lock); that duplication
  predates this work. A stage should not try to unify them.
- Asks for the automata lane: (a) confirm no unreleased subduction work touches `iroh::endpoint`
  APIs that 1.5 added/changed (none found upstream); (b) after our iroh bump lands, run
  subduction_iroh's own tests against iroh 1.5 in the fork and its wasm check; (c) tell us when
  they next repin so the two subduction revs can converge in the root lock; (d) keep the
  `keyline/iroh-no-tokio` behaviour (tokio dev-dep only) since it is load-bearing for the wasm graph.

## 6. Staged plan (dependency order)

Each stage: manifests and lockfiles only unless noted; run in `nix develop`, nextest, clippy once at
the tip; keep all three lockfiles in sync (root, `src/wasm_utils_rs`, `src/btress_sysadmin` has no
iroh and should not change, verify with `git diff --stat`). Heavy runs on mothership.

**Stage 0. Housekeeping, no version change.** Make the literal `iroh = "1"` and `n0-future = "0.3"`
in service_utils_rs and service_client_iroh_rs and the literal `irpc = "0.17.0"` in
big_automata_rpc_core, big_hive, service_core_rs use `workspace = true`; delete the dead
`irpc-iroh` workspace line. Proof: `cargo metadata` resolves identically (`cargo tree -i irpc`,
`cargo tree -i iroh` unchanged), `cargo x guardrails doctor`. Risk: none.

**Stage 1. iroh 1.5.0, iroh-relay 1.5.0, noq 1.5.0 (lock-only).** `cargo update -p iroh -p iroh-relay
-p noq` (and transitive), root lock only (wasm lock already at noq 1.5.0; sync its iroh-free set).
Proof: `cargo nextest -p service_client_iroh_rs -p service_utils_rs -p big_hive_iroh -p big_node`
(the iroh wire and e2e tests), plus `cargo x guardrails check-matrix` for big_hive_iroh and
big_hive_web wasm builds, and the browser fixture (`web_fixture` + playwright e2e from
`.agents/skills/playwright`). Risk: relay timing changes in 1.4.2/1.5.0; low.

**Stage 2. Rebase the iroh-blobs fork on v0.105.0 (fork repo only).** Section 3. Proof in the fork:
`cargo nextest --all-features`, the fork's example builds, and the two wasm CI commands from
section 4. No townframe change. Risk: medium-high (conflicts in store/fs.rs, mem.rs, proto.rs).
Do this in parallel with stage 1; stage 3 consumes it. Ask the operator before force-pushing
`townframe-0.105.0` and PR #257.

**Stage 3. irpc 1.0.0 + iroh-blobs fork 0.105 together (the atomic stage).** Both must move at once
because blobs 0.105 requires irpc 1.0. Changes: root `irpc = { version = "1", default-features =
false, features = ["derive"] }`, drop `"spans"` in 9 manifests, repin iroh-blobs `rev`, repin
daybook-independent crates; fix compile fallout in `WithChannels` and error sites (section 2) and
big_blobs/big_node blobs call sites (tags streaming, event mask, push outcome, empty hash). Proof,
narrowest first: `cargo clippy -p service_core_rs -p service_utils_rs -p big_dispatch -p big_nodule
-p big_cabinet -p big_hive -p big_blobs -p big_node`, then nextest of `service_utils_rs` (xrpc,
cancellation), `service_client_native_rs`, `big_blobs` (encrypt, serve, service, sync tests) and
`big_node` blob_discovery e2e, then `check-matrix`. Risk: highest (spread of irpc, cancellation
semantics). If the diff is too wide, split into 3a irpc 1.0 only against iroh-blobs still 0.104.1
is impossible (version conflict), so instead split by crate within the stage; the compiler errors are
mechanical.

**Stage 4. Lock sync and doctor.** Regenerate `src/wasm_utils_rs/Cargo.lock` (seed from root),
check `src/btress_sysadmin/Cargo.lock` unchanged, run `cargo x guardrails lint`,
`cargo x guardrails api --all --check`, `cargo x guardrails doctor`, `nix flake check`. Risk: low.

**Stage 5. big_blobs `fs-store` feature (browser prep).** Section 4 step 1: iroh-blobs
`default-features = false` at workspace level, big_blobs feature gate, big_node keeps defaults.
Proof: `cargo clippy -p big_blobs` with default and with `--no-default-features`, nextest of the
memory-store tests only under the latter. Risk: low-medium (feature unification: any crate in the
graph asking blobs for defaults re-enables fs-store; `cargo tree -e features -i redb` must be empty
in the wasm graph).

**Stage 6. wasm build contract for big_blobs.** Add `[builds.wasm32-unknown-unknown]` to
`src/big_blobs/guardrails.toml` with `default-features = false`; `cargo x guardrails check-matrix`.
Expect to remove or cfg native-only code outside blobs (see section 4 step 3); decide then on a
`big_blobs_fs` split. Risk: unknown scope; timebox and report the residue, do not boil it.

Ordering: 0 -> 1 || 2 -> 3 -> 4 -> 5 -> 6. Stages 1 and 2 are independent. Stage 3 is the only point
where the tree can break; everything before it is reversible by reverting the lock.

## 7. Open questions for the operator

- Rebase the fork on the v0.105.0 tag (recommended) or wait for 0.106 (GC sessions rework #349)?
- Is PR #257 still intended for upstream? A rebased, mergeable #257 would let us drop the fork.
- Should big_blobs' browser story use blobs' `rpc` feature (needs noq endpoint setup under wasm,
  UNVERIFIED) or only the irpc client over our own iroh connection?
