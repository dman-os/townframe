# Sandboxed Lab on a laptop

## Laptop size checkpoint before the drawer UI

On 2026-12-05 the four real `wasm32-wasip3` components were built locally on an AMD Ryzen 9 7940HS with `--profile wasm-release` (opt level 3, thin LTO, line tables). This was the pre-rack, pre-Drawers guest source at the common layer-79 cut; the hashes below identify the actual measured files, not a hypothetical release. Sizes are bytes.

| Guest | SHA-256 prefix | As built | gzip -6 | Without `.debug_*` | Without `.debug_*`, gzip -6 |
|---|---|---:|---:|---:|---:|
| Counter | `b2b5f09f49e4` | 18,292,326 | 3,980,963 | 1,529,552 | 461,997 |
| Layout | `98ce827c2328` | 18,720,098 | 4,089,485 | 1,667,024 | 501,957 |
| Lab | `3810b992aca8` | 30,408,788 | 6,488,346 | 3,245,807 | 932,978 |
| Theme Lab | `217d40f2f8c4` | 21,390,397 | 4,548,313 | 2,284,926 | 635,966 |

For each component: `wasm-tools strip --delete '^[.]debug_' "$component" -o "$copy"` (wasm-tools 1.261.0), `wasm-tools validate --features all "$copy"`, `stat -c%s` and `gzip -n -6 -c | wc -c` on both files. Lab's `wasm-tools component wit` output was identical before and after. **Debug sections account for about 89% of Lab's uncompressed bytes.** No installed bytes or digests were changed. These are artifact sizes, not measured HTTP transfers, memory, or latency. Test release packaging *before* signing/indexing a component, preserve the matching debug artifact for diagnosis, and compare the same browser journey before drawing a runtime conclusion.

## Packaged pre-Drawers run: no runtime baseline yet

On `6ac07a092` the standard site served a 30,583,287-byte Lab component (BLAKE3 `4b4aa0144544b50835a9b359e2f0413b526c5784ad75b8b17da98a88d76d17c6`, verified against the index). This is a later build than the stripping experiment above. The host was 13,596,948 bytes; the four indexed guests totaled 89,723,655 bytes. These counts are decoded bodies, not compressed transfers.

**0 of 3 fresh Chromium profiles passed strict mode** (Chromium 156.0.8078.4, Playwright 1.64.1). All three reached the reply in Mock review, but each reported four host panics and four corresponding `pageerror: unreachable` events. Do not use their timing, CPU or memory samples. In this host's Wasm disassembly the only direct caller of `SystemTime::elapsed` is Dioxus `SerializedVisibleData::from`. The pinned `49e05de` serializer reads the *age* of the observation while its decoder expects its *timestamp* (`packages/html/src/events/visible.rs`). That clock read also panics on `wasm32-unknown-unknown`. Tests replaying already-serialized events bypass the failing conversion; keep a real visibility event in the strict browser journey when verifying a fork fix.

[The one-commit Dioxus repair and its round-trip test](dioxus-visible-time.patch) apply to `49e05de24022388ee0e36802edf59897dbe41db3` in the **Dioxus fork**, not in this repository. The encoder now writes the same millisecond offset that `get_time` decodes, without calling the host clock. The patch is a reproducibility input for this benchmark; Townframe does not apply it at build time. Publishing the fork commit and changing the dependency pins is a separate step.

## First Lab build with the scoped Drawers query

The locally built guest importing `wasi:http/client@0.3.0` came within 4,533,994 bytes of the native cartridge loader's 64 MiB limit. Compare the actual component files, not the pre-rack estimate:

| Lab build (BLAKE3 prefix) | As built | gzip -6 | Without `.debug_*` | Without `.debug_*`, gzip -6 |
|---|---:|---:|---:|---:|
| Served pre-Drawers, `4b4aa0144544` | 30,583,287 | 6,510,808 | 3,247,591 | 933,730 |
| Drawers candidate, `1ec477d3d22d` | 62,574,870 | 12,695,891 | 3,996,834 | 1,151,289 |

Of the 31,991,583-byte raw increase, 749,243 bytes remain after removing the debug sections. All four files validated; stripping each copy left its WIT unchanged. The Drawers row is a local artifact, not evidence of an HTTP transfer, a mounted cartridge or permission to list a drawer. Raising the loader limit would not address the size of the debug payload.

## Run the interaction benchmark

From the repo root in `nix develop`, with daytxt_web's pinned Playwright already provisioned:

```sh
DAYTXT_GUI_STRICT=1 deno run --allow-all x/daytxt-gui.ts run src/daytxt_web/gui/bench/micro-lab.ts --browser chromium > /tmp/micro-lab.json
```

The wrapper builds/serves on a free local port. To reuse a manager-served build **without building or opening a listener**, use the existing driver directly (replace the example origin with the agreed one):

```sh
DAYTXT_GUI_STRICT=1 node src/daytxt_web/gui/driver.ts '{"action":"run","script":"src/daytxt_web/gui/bench/micro-lab.ts","base":"http://127.0.0.1:4518","browser":"chromium","width":1280,"height":800}' > /tmp/micro-lab.json
```

Use the JSON only from a successful exit. The default viewport is 1280×800, headless Chromium, no CPU or network throttling. Each invocation gets a fresh browser profile. For comparisons, record the build revision and power mode, and run several invocations on the same idle laptop. Keep first-show and same-page re-show samples separate.

- **Journeys.** From Layout with Lab hidden, four rounds show Lab, open **Large diff** until a unified diff line number is visible, go back, then hide Lab and wait for detachment. A separate same-page re-show opens **Mock review → Cap the retry backoff → src/retry.rs → thread on line 6** and submits a reply, waiting for its text in Comments. These are driver-observed times, not compile or paint measurements. The rounds are sequential, not concurrent mounts.
- **Idle.** At three checkpoints (last large diff, Layout after hiding Lab, and the mock file with its inline thread), the driver sends no input or polling requests for five seconds. CDP `Performance.getMetrics` supplies the deltas of `TaskDuration` in the `threadTicks` domain and wall `Timestamp`; `percentOfOneThread = 100 × rendererTaskMs / wallMs`. This measures renderer main-thread task activity, including any pending app work, not whole-process, guest, or system CPU. The hidden sample is after use, not a fresh page.
- **Memory and DOM.** Lab presentation elements are counted from live open shadow roots. Chromium heap, backing store and DOM nodes are wider than Lab and sampled without forced GC; a hidden snapshot is not evidence of reclamation or a leak.
- **Bytes.** `packageFetches` contains natural resource timings: HTTP transfer, encoded and decoded body bytes (transfer can be zero on cache hits). Only after all timings and snapshots does `guestSizes` fetch the served index and read every indexed component body, including Layout and Counter when packaged. `servedDecodedBytes` is the body size; `recompressedGzipBytes` is Chromium gzip-compressing those bytes for comparison, **not** the HTTP transfer size. A package absent from the index has no size, not size zero.
