# The kit's QuickJS runtime

componentize-qjs embeds a prebuilt QuickJS runtime module in every component it makes. The
runtime npm `componentize-qjs@0.6.2` ships targets WASI preview 2 through the preview 1 adapter;
the kit needs one that imports WASI 0.3 only, so it builds the same release for `wasm32-wasip3`.

- Source: [andreiltd/componentize-qjs](https://github.com/andreiltd/componentize-qjs) at
  `2720c11a` (v0.6.2), crate `componentize-qjs-runtime`, features
  `--no-default-features --features component-model-async`.
- Patch: [`componentize-qjs-wasip3.patch`](componentize-qjs-wasip3.patch):
  - The preview 1 adapter state reset used after Wizer is compiled out on p3, which has no adapter.
  - The async task state moves from context slot 0 to a thread local. wasi-libc keeps the task's
    stack pointer in slot 0 (WebAssembly/wasi-libc#870, #872) and gives each task its own TLS;
    sharing the slot corrupted the stack pointer after an async import resumed, which crashed in
    `dlfree`.
- Link flags: the runtime is a shared library that wit-component links. It must export
  `__wasm_library_tls_info`, or the linker gives it a `__wasm_set_tls_base` that traps in
  `__wasm_init_memory`.
- Toolchain: the townframe dev shell's nightly Rust (`wasm32-wasip3` target, cargo through mbx)
  and wasi-sdk 35 for the C parts and bindgen's libclang.
- Output SHA-256: [`componentize-qjs-runtime.sha256`](componentize-qjs-runtime.sha256).
  Release panic locations include absolute dependency paths. `build.sh` remaps Cargo home and the
  Rust sysroot to `/cargo` and `/rust` and uses the upstream lockfile. Two separate checkouts with
  different Cargo home paths produced byte-identical `50f5437f…` modules on Linux x86-64 with
  `rustc 923c95cdf` and `wasi-sdk-35.0-x86_64-linux.tar.gz` (SHA-256
  `92848e3c1e3ba924d88489232ab916af7e7ff143ae9dd5f0e437ee0ba4e88d72`).

## Build

In the dev shell (`nix develop`), from the repository root:

```sh
export BIG_NDK_TS_RUNTIME=$(deno run --allow-all x/big-ndk-ts-runtime.ts)
```

The [script](../../../x/big-ndk-ts-runtime.ts) prints the path of a runtime with the pinned
SHA-256. The first run builds it. It fetches the pinned commit and the WASI SDK, checks the SDK
archive's SHA-256 before unpacking it, and runs `build.sh`. It keeps the runtime in `big_ndk_ts/`
under Cargo's target directory and deletes everything else. Later runs check the kept file and
print its path. Each worktree has its own target directory, so each builds once. To share one
runtime, set `BIG_NDK_TS_RUNTIME` to it: the script then checks that file and builds nothing. A
SHA-256 that does not match is always an error.

The SDK's `clang` and `libclang` load shared libraries from the system. NixOS has no system
library directory, so the script links the missing ones from the nixpkgs in `flake.lock`. On
another Linux without Nix, install the ones it names.

### By hand

```sh
git clone https://github.com/andreiltd/componentize-qjs && git -C componentize-qjs checkout 2720c11a
nix develop -c env WASI_SDK=/path/to/wasi-sdk-35 \
  bash src/big_ndk_ts/runtime/build.sh "$PWD/componentize-qjs" "$PWD/componentize_qjs_runtime.wasm"
```

Check the SDK archive's SHA-256 yourself, and put the libraries it lacks on `LD_LIBRARY_PATH`.
`build.sh` applies the patch, builds, prints the SHA-256 and reverts the patch, leaving the
checkout clean. `componentize.mjs` refuses any runtime whose SHA-256 is not the pinned one; a
deliberate runtime change updates the pin with the evidence that it was tested.

## Known limits

- Tested under Wasmtime 49.0.2 `serve -Sp3 -Scli -Wcomponent-model-async` and on a native `day`
  node. Nodules get a fresh instance per dispatch (`big_nodule_wasm` uses `pool_size: 0`, and
  `wcmp_wasi` also instantiates per request). Do not rely on heap state surviving a call. The
  [Chromium forge proof](../../forges_nodule/README.md#browser-proof) covers the current pin
  on a worker webnode, not persistent interactive guests.
- Stage 1 ships this prebuilt runtime inside each ordinary `#wasm` component (about 6.7 MB for the
  forges nodule). Sharing it across components is source-first packaging, Stage 2.
