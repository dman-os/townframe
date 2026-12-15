#!/usr/bin/env bash
# Builds the kit's QuickJS runtime: componentize-qjs's async runtime (v0.6.2) for wasm32-wasip3,
# patched by componentize-qjs-wasip3.patch. See README.md.
#
#   WASI_SDK=/path/to/wasi-sdk-35 runtime/build.sh <componentize-qjs checkout> <out.wasm>
#
# Run it in the townframe dev shell (`nix develop`), whose nightly Rust has the wasm32-wasip3
# target and whose cargo is mbx's shim. The checkout must be at the pinned commit, unpatched.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
checkout=$1
out=$2
: "${WASI_SDK:?WASI_SDK must name a wasi-sdk 35 install}"
pinned=2720c11a3568f56265262bcf75eddae76b75c956
cd "$checkout"
if [ "$(git rev-parse HEAD)" != "$pinned" ]; then
  echo "componentize-qjs must be at $pinned" >&2
  exit 1
fi
git apply --check "$here/componentize-qjs-wasip3.patch"
git apply "$here/componentize-qjs-wasip3.patch"
trap 'git apply -R "$here/componentize-qjs-wasip3.patch"' EXIT
# A shared library linked by wit-component: `__wasm_library_tls_info` must be exported, or the
# linker gives the library a `__wasm_set_tls_base` that traps during `__wasm_init_memory`.
export CARGO_TARGET_WASM32_WASIP3_RUSTFLAGS="-Clink-arg=-shared -Clink-arg=-Wl,--no-entry -Clink-arg=-Wl,--allow-undefined -Clink-arg=-Wl,--export=__wasm_library_tls_info -Clto=fat -Copt-level=3"
# Rust embeds absolute source paths in panic locations, even in a release Wasm library.
# Keep the digest independent of the builder's home and the Nix store path of rustc.
export CARGO_TARGET_WASM32_WASIP3_RUSTFLAGS+=" --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo --remap-path-prefix=$(rustc --print sysroot)=/rust"
export CARGO_TARGET_WASM32_WASIP3_LINKER=$WASI_SDK/bin/clang
export CC_wasm32_wasip3=$WASI_SDK/bin/clang
export CFLAGS_wasm32_wasip3="-fPIC -O3"
# rquickjs-sys runs bindgen, which needs a libclang; the SDK's is the one that knows the target.
export LIBCLANG_PATH=$WASI_SDK/lib
export WASI_SDK_PATH=$WASI_SDK
export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_INCREMENTAL=0
cargo build --locked --release --target wasm32-wasip3 -p componentize-qjs-runtime \
  --no-default-features --features component-model-async
cp target/wasm32-wasip3/release/componentize_qjs_runtime.wasm "$out"
sha256sum "$out"
