# Throwaway forge / WASI 0.3 compatibility probe

Status: Superseded diagnostic probe (Evidence 7 in the ledger); `src/forges_nodule` is the nodule.
Owner: Townframe maintainers
Updated: 2026-12-14
Scope: Reproduction of the Jco/componentize-qjs forge probe on mixed P2/P3 components.

This is **not a cartridge**. Run only in isolated scratch with two assigned loopback ports. Node starts a fixture and Wasmtime, drives requests, reads the Wasmtime process's Linux `smaps_rollup`, and checks results. It does not implement guest HTTP or execute the provider. The component's anonymous `live` path calls GitHub from Wasmtime, **not** via Townframe permissions. No credentials. Do not expose the listener or accept user-supplied URLs.

## Reproduce

Copy this directory to scratch **before** installing. Tested on alpha, Linux x86-64, Node 22.22.2, `wasm-tools` 1.261.0, `wac` 0.12.0, `wasmtime` 49.0.2 on PATH. Set `PASEO_PORT` and `PASEO_PORT2` to your assigned ports; the second gets baked into the probe. These are prebuilt tools. Any follow-up Rust work must run through mbx in the default dev shell without `CARGO_TARGET_DIR` or `RUSTC_WRAPPER` overrides.

```sh
npm install --save-exact --no-audit --no-fund @bytecodealliance/jco@1.43.0 componentize-qjs@0.6.2 esbuild@0.28.2 fast-text-encoding@1.0.6 forges@0.4.1 whatwg-url@14.2.0
npm ls componentize-qjs
bash build.sh
node run.mjs denied timeout split early-drop hello
# Optional public traffic: five anonymous API requests for PR 563
node run.mjs live
# Alternative independent backend; overwrites scratch outputs
BACKEND=direct bash build.sh
node run.mjs denied timeout split hello
```

- The Jco path used its nested `componentize-qjs@0.5.0`; `direct` uses 0.6.2. This specifies top-level versions, not a hermetic build. Retain the generated npm lock for local reruns. The tested `forges` integrity was `sha512-FFvFo0gSAGpR/MWs/Rr7p0a4sp+quMk2Ysbe4sbCbS7FVtTjzyjWynMIVV43V/AlLbQRZmynnaiOHF/7yEM23w==`.
- `direct.wasm` is the unmodified tool output, including P2 imports. `stub.wasm` is **not** executable evidence: the tool stubs all WASI, even HTTP. For diagnosis only, `build.sh` extracts the inner provider from its printed representation, renames its P3 exports, and uses WAC to satisfy only the P2 imports of the original. This depends on generator layout. Any use of those P2 functions still traps. Inspect `linked.wit` and run `linked.wasm`; do not ship this transformation. Replace it with a P3 runtime build or explicit tested adapters.
- `live` asserts a specific revision pair, both commits, first file, hunk, patch SHA-256, five HTTP successes and the next link. It does **not** fetch page two. The next link uses `/repositories/943015181/…`, not the allowed `/repos/dman-os/townframe/…` prefix. Re-check the public control if it moves; don't blindly follow an arbitrary returned URL.
- `denied` supplies a 403 body, **not** host authority. `timeout` races the first response against a P3 clock, cancels the pending import and checks the provider error; the fixture logs whether it saw a disconnect. `split` checks a delayed body. `early-drop` deliberately releases the transmission future too soon and reports the byte count for version comparison. The fixtures are not production code paths. `hello` checks a subsequent invocation, not reuse of the same instance.
- Only the exercised subset of Fetch is present. No general `AbortSignal`, retry timers, cancellation during body reads, credentials, streaming uploads, full error cleanup or TS checking. The guest copies chunks and decodes UTF-8 after collection. Each live response has a 1 MiB probe limit. There is no XRPC parser, capability attribution, browser integration or production policy here.

See the [ledger](../clay-js-runtime-ledger.md) for results and the separate interactive lifecycle question.
