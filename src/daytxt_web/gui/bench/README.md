# Sandboxed Lab on a laptop

## Drawer MVP: one owner and two members

Run from the repository root inside `nix develop` with the pinned Playwright package. Use a fresh output path per run. The normal suite includes all five drawer scenarios and excludes the two separate Bombadil explorations.

```sh
DAYTXT_WEB_TRAPPER=1 deno run --allow-all x/daytxt-web.ts --build
# In one terminal; note the loopback port printed by Deno.
HOST=127.0.0.1 PORT=0 deno run --allow-all x/daytxt-web.ts --serve-only
# In another terminal, set DAYTXT_WEB_PORT to that port.
DRAWER_BENCH_OUT="$TMPDIR/drawer.json" pnpm -C src/daytxt_web exec playwright test --workers=1 --trace off --grep-invert @bombadil
```

For just the drawer cases, replace `--grep-invert @bombadil` with `e2e/drawers.spec.ts`. The test starts two more loopback origins using the owner's relay, or accepts `DAYTXT_WEB_ORIGIN_2` and `DAYTXT_WEB_ORIGIN_3` for two already-served copies sharing that relay. Do not record traces: the handoff includes a transferable invitation. The report contains counters, not frame bodies, notes or invitations. It is written only at the end of the three-origin case; check the test result as well as the file.

- The driver times a save from before the click to seeing the exact new text on another device. The local receipt is a separate observation. The burst includes filling and saving five times; only the final value has to be observed on both peers.
- Byte windows start before filling the first field and end 250 ms after the visibility checks. They count WebSocket message payloads observed by Chromium, including background traffic, not TCP/TLS overhead or an isolated document size. Sent and received views overlap; do not add both sides to estimate unique traffic.
- Five-second idle samples and memory snapshots are taken with the shared drawer open before reload. Renderer main-thread task time excludes node-worker CPU. Heap, backing storage and DOM counters are not process RSS or per-guest attribution. See [the shell ledger](../../../../docs/scratch/dayframe-shell-ledger.md) for consent, waiting and revocation states.

### Passing release sample, 2026-12-12

**18/18 passed** in 7.4 minutes, including all five drawer cases. The three-origin case took 2.0 minutes. One run, Chromium 156.0.8078.4 on Linux x64, Ryzen 9 7940HS (16 logical CPUs), load averages 4.18 / 4.88 / 5.57 at report time. Source at `33de69f82` on node-157. The release site included the trap fixture: 17,684,292 host bytes and 171,296,714 guest bytes. Lab `78bc12f938af` served 63,110,814 decoded bytes (13,136,554 recompressed gzip). These are observations, not a performance threshold or proof that intermittent failures are gone.

| Driver observation | Elapsed (ms) |
|---|---:|
| Fresh navigation through grant and opening Drawers, owner / Bob / Carol | 21,026 / 19,955 / 26,568 |
| Small owner edit, local receipt / visible to Bob / visible to Carol | 814 / 1,317 / 813 |
| Bob edits, visible to owner / Carol | 826 / 826 |
| Five owner edits through final value visible to both members | 2,504 |
| Owner and Bob reload together through Drawers ready | 7,822 |
| New owner edit after reload, visible to Bob / Carol | 834 / 834 |
| New owner edit after removing Bob, visible to Carol | 1,310 |

| Node | Small edit sent / received (bytes) | Five edits sent / received (bytes) | Idle task ms / 5 s | JS heap used / backing store (bytes) | DOM nodes |
|---|---:|---:|---:|---:|---:|
| Owner | 20,868 / 9,963 | 28,111 / 20,876 | 1.90 (0.038%) | 5,654,248 / 194,063 | 821 |
| Bob | 5,105 / 10,695 | 10,737 / 14,155 | 2.32 (0.046%) | 4,951,608 / 162,306 | 723 |
| Carol | 4,858 / 10,173 | 10,139 / 13,956 | Not sampled | 5,278,576 / 164,652 | 719 |

## Laptop size checkpoint before the drawer UI

On 2026-12-05 the four real `wasm32-wasip3` components were built locally on an AMD Ryzen 9 7940HS with `--profile wasm-release` (opt level 3, thin LTO, line tables). This was the pre-rack, pre-Drawers guest source at the common layer-79 cut; the hashes below identify the actual measured files, not a hypothetical release. Sizes are bytes.

| Guest | SHA-256 prefix | As built | gzip -6 | Without `.debug_*` | Without `.debug_*`, gzip -6 |
|---|---|---:|---:|---:|---:|
| Counter | `b2b5f09f49e4` | 18,292,326 | 3,980,963 | 1,529,552 | 461,997 |
| Layout | `98ce827c2328` | 18,720,098 | 4,089,485 | 1,667,024 | 501,957 |
| Lab | `3810b992aca8` | 30,408,788 | 6,488,346 | 3,245,807 | 932,978 |
| Theme Lab | `217d40f2f8c4` | 21,390,397 | 4,548,313 | 2,284,926 | 635,966 |

For each component: `wasm-tools strip --delete '^[.]debug_' "$component" -o "$copy"` (wasm-tools 1.261.0), `wasm-tools validate --features all "$copy"`, `stat -c%s` and `gzip -n -6 -c | wc -c` on both files. Lab's `wasm-tools component wit` output was identical before and after. **Debug sections account for about 89% of Lab's uncompressed bytes.** No installed bytes or digests were changed. These are artifact sizes, not measured HTTP transfers, memory, or latency. Test release packaging *before* signing/indexing a component, preserve the matching debug artifact for diagnosis, and compare the same browser journey before drawing a runtime conclusion.

## Packaged pre-Drawers run: original pin fails strict mode

On `6ac07a092` the standard site served a 30,583,287-byte Lab component (BLAKE3 `4b4aa0144544b50835a9b359e2f0413b526c5784ad75b8b17da98a88d76d17c6`, verified against the index). This is a later build than the stripping experiment above. The host was 13,596,948 bytes; the four indexed guests totaled 89,723,655 bytes. These counts are decoded bodies, not compressed transfers.

**0 of 3 fresh Chromium profiles passed strict mode** (Chromium 156.0.8078.4, Playwright 1.64.1). All three reached the reply in Mock review, but each reported four host panics and four corresponding `pageerror: unreachable` events. Do not use their timing, CPU or memory samples. In this host's Wasm disassembly the only direct caller of `SystemTime::elapsed` is Dioxus `SerializedVisibleData::from`. The pinned `49e05de` serializer reads the *age* of the observation while its decoder expects its *timestamp* (`packages/html/src/events/visible.rs`). That clock read also panics on `wasm32-unknown-unknown`. Tests replaying already-serialized events bypass the failing conversion; keep a real visibility event in the strict browser journey when verifying a fork fix.

[The one-commit Dioxus repair and its round-trip test](dioxus-visible-time.patch) apply to `49e05de24022388ee0e36802edf59897dbe41db3` in the **Dioxus fork**, not in this repository. The encoder now writes the same millisecond offset that `get_time` decodes, without calling the host clock. The patch is a reproducibility input for this benchmark; Townframe does not apply it at build time. Publishing the fork commit and changing the dependency pins is a separate step.

## Passing baseline with the private timestamp repair

The same pre-Drawers source (`6ac07a092`) with Dioxus `231fb9b128aaf31e320971ca826dfbe5985060ef` passed **3/3 fresh strict Chromium runs**. Every run completed all four Large diff cycles and the Mock review reply with empty stderr. This is a baseline for the repaired build, **not a measured speedup** over the failed runs. Standard packaging rebuilt the host and all four guests. All five served hashes changed; the four guest hashes matched both the served index and every browser inventory. Repaired Lab was 30,587,092 bytes, BLAKE3 `58f38e5c815ba41717afaea1acb0f890feae80d04729342832f6815d68cdcdfb`.

Driver-observed milliseconds: median (min–max), not paint time. First show is one sample per profile; re-shows are three more on the same page, **not nine independent starts**. Before the size inventory, Resource Timing recorded five Lab fetches per profile: 30,587,092 encoded and decoded body bytes each, **152,936,960 transfer bytes per profile** including reported overhead. On this local server a re-show fetched the component again.

| Transition | First (n=3) | Re-show (n=9) |
|---|---:|---:|
| Show Lab → experiment list | 888 (744–958) | 813 (587–1,726) |
| Open Large diff → visible line number | 720 (442–833) | 389 (227–648) |
| Back → list | 120 (100–152) | 119 (85–155) |
| Hide → detached | 155 (84–169) | 80 (55–107) |

Layout ready took 2,375 ms median; submitting the Mock review reply to seeing it took 160 ms. Over ~5 s with no input, median renderer main-thread task time was 4.13 ms with Large diff visible, 7.24 ms after hiding Lab and 2.01 ms at the Mock review file. The median Layout-only / first-diff / fourth-hide checkpoints had 4.03 / 5.59 / 5.23 MiB JS heap used, 18.14 / 58.52 / 58.56 MiB backing storage and 186 / 1,349 / 2,528 target DOM nodes. No Lab presentation or rendered line remained at the hide checkpoints. No forced GC: these are whole-target/isolate counters, not guest memory or a leak test.

Ryzen 9 7940HS, 16 logical CPUs, mains, balanced profile; one-minute load 21.59–25.53 at trial boundaries. Chromium 156.0.8078.4, Playwright 1.64.1, headless 1280×800. Use this as a busy-laptop observation of the packaged pre-Drawers UI, not a drawer, network or peer-sync measurement.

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
