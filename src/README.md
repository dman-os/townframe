# The crates

Every crate is a directory here, with its sources beside its `Cargo.toml`. The one exception is
[`browser_tests`](#browser-tests), which groups the crates that only test others. A crate that others can link has a
`public.md` listing its public API, and that is the quickest way to see what a crate offers.

Where to start reading:

- **The app, daytxt:** `daytxt_core` (composition and shell), then a micro such as `micro_counter`.
- **The node:** `big_node_core` (which services a node runs), then `big_cabinet` (documents) or `big_hive` (sync).
- **The CLI, `day`:** `day_cli`, over `day_node`. Its commands are in [docs/cli/day.md](../docs/cli/day.md).

## Map

Names carry the layer: `big_*` is the node, `clay_*` hosts and renders micros, `micro_*` is a micro, `daytxt_*` puts an
app together. A `*_core` crate holds portable types and logic, `*_web` a browser host, `*_native` the native half, and
`*_manifest` a micro's declarations without its code.

| Crates | What they are |
|---|---|
| `day_cli`, `day_node` | The `day` command, and how a process boots a node from its directory |
| `big_node`, `big_node_core`, `big_node_web` | The node: its services composed, for a machine and for a browser |
| `big_cabinet`, `big_cabinet_core`, `datum_core` | Documents, drawers and grants, and the vocabulary datums are declared in |
| `big_hive`, `big_hive_iroh` | Encrypted document sync over keyhive and subduction, and its iroh half |
| `big_automata`, `big_automata_rpc`, `big_automata_rpc_core`, `big_automata_sqlite` | The sans-IO state machines under sync, their protocols and storage |
| `big_sync_core`, `keyed_frontier_sqlite`, `keyhive_sqlite`, `keyline_sqlite` | Contracts and SQLite stores the node's projections and authority are built on |
| `big_blobs`, `big_blobs_core`, `big_blobs_native`, `big_blobs_web`, `iroh_blobs_opfs` | Blobs, and where each platform keeps them |
| `big_cartridges`, `big_cartridges_core` | The catalogue of installed packages |
| `big_dispatch`, `big_dispatch_core`, `big_dispatch_router` | The node's XRPC reverse proxy |
| `big_nodule`, `big_nodule_core`, `big_nodule_exec`, `big_nodule_rt`, `big_nodule_wasm`, `big_nodule_blobs` | Nodules: node-side plugins, how they're described, managed and run |
| `big_ndk`, `big_ndk_testing`, [`big_ndk_ts`](big_ndk_ts/README.md) | What a nodule author builds on, in Rust and in TypeScript |
| [`forges_nodule`](forges_nodule/README.md), `intxt_nodule`, `micros_nodule`, `micros_nodule_guest` | Nodules |
| `method_core`, `method_lexicon`, `lexicon_contract`, `service_*` | Typed services over XRPC: methods, clients, transports, their Lexicons, and the [contract each crate checks in](xtask/README.md#wire-contracts) |
| `clay_host`, `clay_collection`, `clay_docs`, `clay_store`, `clay_surface`, `clay_cabinet`, `clay_node` | The host micros run in: composition, collections, documents, rendering surface, its node |
| `clay_rt_wasmtime`, `clay_rt_wcmp`, `clay_rt_wcmp_web`, `clay_rt_wcmp_wasmi`, `clay_guest_session` | Engines that run a micro as a Wasm component |
| [`clay_mdk`](clay_mdk/README.md) | What a micro author builds on |
| `clay_dioxus`, [`clay_dioxus_kit`](clay_dioxus_kit/README.md), `clay_dioxus_specimens`, [`claytxt_showcase`](claytxt_showcase/README.md) | The Dioxus renderer, the component kit, its specimens and the app that shows them |
| `micro_*`, `review_mock` | Micros: settings, shell, toolbar, layout, [intxt](micro_intxt/README.md), lab, and examples |
| `intxt_core`, `intxt_capture` | intxt's datums and reader, and what captures agent sessions into it |
| `daytxt_core`, `daytxt_views`, `daytxt_native`, [`daytxt_desktop`](daytxt_desktop/README.md), [`daytxt_mobile`](daytxt_mobile/README.md), [`daytxt_web`](daytxt_web/README.md) | The app and its three shells |
| `wasm_rt`, `wasm_rt_wasmtime`, `wasm_rt_wcmp`, `wcmp_wasi` | The engine-neutral layer a node hosts components through |
| `utils_rs`, `wasm_utils_rs`, `macros`, `secret_utils_rs`, [`sqlite_rs`](sqlite_rs/README.md) | Shared utilities, guest utilities, attribute macros, secrets on devices, SQLite |
| `sim_rs`, `dioxus_storm`, `test_*` | Deterministic simulation, event storms for components, fixtures |
| `browser_tests/*` | [Pages that run a crate's tests in a browser](#browser-tests) |
| `pierre_diffs`, `pierre_diffs_dioxus` | A port of Pierre's diff view |
| `wflow`, `wflow_core`, `wflow_tokio`, `wflow_sdk`, `wash_plugin_*` | Durable workflows. In the workspace, but used only by the legacy stack and their own tests |
| `btress_auth`, `btress_sysadmin` | The btress web pages |
| [`xtask`](xtask/README.md), [`nix`](nix/README.md), `infra` | `cargo x`, the Nix files, Terraform |

`am_utils_rs` and `native_utils_rs` are in the workspace, but nothing current uses them.

### Legacy

`daybook_*`, `plug_*` and `mltools` are the previous app. They stay in the tree until their remaining claytxt concerns
are settled, but they're out of the workspaces, don't build, and nothing checks them. `x/check-dayb.ts` still type
checks the Kotlin app, `daybook_compose`, when asked.

## Workspaces

| Workspace | Members | Why it's apart |
|---|---|---|
| The root | Everything not listed below | |
| [`wasm_utils_rs`](wasm_utils_rs/Cargo.toml) | itself, `test_wflows`, `test_nodule_guest`, `micros_nodule_guest`, `clay_rt_wcmp_web` | Every member is Wasm, so no native feature leaks in |
| `btress_sysadmin` | itself | cargo-leptos assumes that a package lives under its workspace's root |

Each has its own committed lockfile.

## Targets

- **Native.** Everything on a machine, including the tests that drive guests through `clay_rt_wasmtime` and
  `clay_rt_wcmp_wasmi`.
- **Host, `wasm32-unknown-unknown`.** What runs in a page: `daytxt_web`, `big_node_web`, the [browser tests](#browser-tests). It
  runs components with the polyfill engine, `wcmp`, on the page's own `WebAssembly`. No WASI.
- **Guest, `wasm32-wasip3`.** Components that every engine instantiates: the micros, the nodules and the test guests.
  rustc emits a component directly. What a guest may import from WASI is listed in
  [ADR browser-guest-engine](../docs/adrs/2026-10-23-browser-guest-engine.md), under "Migration result", plus the
  `townframe:dayframe` WIT.

Micros are root members. `micro_shell` and `micro_settings` are linked into the app; the ones `packagedMicros` lists in
`x/daytxt-packages.ts` are built as guests. The browser hosts are root members too, and their native binary is empty on
purpose, because Cargo builds every workspace binary for the native lanes.

### Building a guest or a host

```sh
# the packaged micros, for tests or a shell; prints the DAYTXT_* variables
node x/check-daytxt.ts --prepare-only
# the members of the guest workspace
cargo build --locked --manifest-path src/wasm_utils_rs/Cargo.toml --target wasm32-wasip3 --release
# the web app, and the smaller browser hosts
node x/daytxt-web.ts
node x/big-node-web.ts
```

### Browser tests

A crate that has to be tested in a browser gets a page to run in: a binary crate `browser_tests/<crate>_web`, with its
Playwright specs in `e2e/` and a script in `x/` that builds and serves it. Nothing ships it and nothing depends on it.
A `*_web` crate that another crate links, or that ships, is part of the product and stays in `src/`.

| Page | Tests | Run |
|---|---|---|
| `big_automata_web` | `big_automata` over iroh, against a native peer | `pnpm -C src/browser_tests/big_automata_web run e2e` |
| `big_hive_web` | `big_hive` and `big_hive_iroh` on OPFS | `pnpm -C src/browser_tests/big_hive_web run e2e` |
| `iroh_blobs_opfs_web` | `iroh_blobs_opfs` | `pnpm -C src/browser_tests/iroh_blobs_opfs_web run e2e` |

CI compiles these pages but doesn't run their specs, so run them when you change what they test.

### Contracts

A crate declares the targets and features it supports in its `guardrails.toml`:

```toml
[builds.native]

[builds.wasm32-unknown-unknown]
features = ["web"]
```

- `cargo x guardrails check-matrix` compiles each declared configuration on its own: no features, each feature alone,
  all of them, and the crate's defaults on top. `powerset = true` asks for every subset instead. `required_features`
  names what a target can't build without. For the browser it also refuses the clocks, timers and threads a page
  doesn't have ([`clippy-web.toml`](clippy-web.toml)), which plain Clippy runs don't check.
- A new feature must be added to a contract (`ERROR_FEATURE_CONTRACT`).
- A platform is a target or a separate crate, never a feature (`ERROR_PLATFORM_FEATURE`). Features add up across a
  build, and platforms can't.
- A Wasm build may only depend on crates whose contract covers that target (`ERROR_TARGET_BOUNDARY`). Native
  dev-dependencies are exempt, since they are never built for the guest.

### Feature unification

`.cargo/config.toml` sets `resolver.feature-unification = "workspace"`: every build in a workspace resolves features as
if the whole workspace were being built. Switching between `-p` selections then doesn't rebuild shared dependencies.

It also means that a crate built from the root gets the native features of every root member. `cargo build -p utils_rs
--target wasm32-unknown-unknown` fails in `mio` for that reason. So every Wasm build from the root resolves alone:

```sh
cargo build -p micro_counter --target wasm32-wasip3 --config 'resolver.feature-unification="selected"'
```

The scripts in `x/`, the Nix packages and `check-matrix` all pass it. The guest workspace doesn't need it, since all of
its members are Wasm.
