# Sandboxed Lab on a laptop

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
