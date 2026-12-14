# Pierre runtime comparison spike

Research harness only. The Rust pane builds the existing
`pierre_diffs_dioxus::CodeViewView` from Clay `4807c01fd` (matching its
committed Dioxus pin). The QuickJS pane bundles published `@pierre/diffs` 1.6.4
without changing its source; it runs in a `componentize-qjs` component
transpiled with `jco`. The browser-JS control runs the same upstream code and
fixture. None of these runs passes through the production Clay runtime.

## Build and run

From the Townframe dev shell, with Node 22+, a read-only Clay checkout
containing `4807c01fd`, and `wasm-bindgen` 0.2.128 on PATH:

```sh
cd docs/scratch/pierre-mvp
npm ci --ignore-scripts
npm run build
CLAY_CHECKOUT=/path/to/townframe-claytxt bash build-rust.sh
export PORT="${PORT:-${PASEO_PORT:?set PORT to your assigned port}}"
npm run serve
```

`build-rust.sh` archives only the two committed port crates, seeds the build
from Clay's Cargo lock, and changes manifests only in the standalone build
directory. Do not copy either crate or upgrade its upstream pin just to run this
comparison. Both builds write into ignored `dist/`. `?run=pair` is the
side-by-side view; use `?run=rust`, `?run=quickjs`, and `?run=browser` for
isolated test pages. Add `&files=512` for a larger fixture.

For the browser runner, use Linux (`/proc/*/smaps_rollup`), Playwright 1.64.1,
and the pinned Townframe browser farm. Set `PLAYWRIGHT_CORE` to the installation
path of `playwright-core`, use the dev shell's `PLAYWRIGHT_BROWSERS_PATH`, and
export the same `PORT` in the test terminal. `RUNS` and `FILES` select a smoke
configuration. `SCREENSHOT` can point to a scratch PNG for `RUNS=pair`.

```sh
results=$(mktemp -d)
(
  set -e
  for i in 1 2 3; do
    RUNS=pair,rust,quickjs,browser FILES=128 node test.mjs > "$results/run-$i.jsonl"
  done
)
printf 'Results: %s\n' "$results"
```

The runner checks that each viewport has rendered content at seven scroll
positions (including a far jump and the last file), samples the row window,
resizes the viewport, then drives wheel input. It compares the upstream modes on
scroll position, extent, mounted-row count, and first/last visible code line and
count. Rust must match scroll position, extent and the leading line; other
summary deltas are reported rather than hidden.

Each mode launches a fresh browser. The runner measures browser-process-tree
RSS/PSS/private dirty memory on `about:blank` and again after the trace, without
forced GC. Time to first rows includes module loading, initialization, parsing
and rendering. Animation-frame gaps cover wheel input and the settle interval,
not the latency of a far jump. These are exploratory measurements, not CI
performance gates. Single-pane launches use the same viewport; the paired launch
is an interactive comparison, not a basis for attributing memory. See the
[ledger](../clay-js-runtime-ledger.md#evidence-5--pierre-in-quickjs-with-real-browser-dom)
for the alpha results and raw artifact names.

## Scope and caveats

- The synthetic patch contains multiple hunks per file, long lines, additions
  and deletions; the first experiment is the read-only virtualized path. The
  Rust CodeView is view-only at this pin. Do not infer hunk-click, selection or
  wrapped layout parity from it. The data phase parses identical unified-patch
  bytes; it is not a separate pre-parsed control. No real PR fixture or syntax
  highlighting comparison has run yet.
- `host.mjs` is a diagnostic, synchronous JSON bridge. It applies
  upstream-generated HTML into the browser and uses real layout, shadow roots
  and observers. Use only the pinned package and the generated fixture. It is
  **not a safe host for untrusted cartridges**: there is no production HTML
  admission, general DOM capability model, handle reclamation or event
  cancellation contract. Reloading the page releases this experiment's handles.
  Its boundaries are deliberately visible in the measurements; do not take them
  as the cost of optimized or batched Clay.
- Guest shims cover the fixture, not all of WebIDL. The actual upstream
  custom-element registration runs on the host. QuickJS runs the upstream
  CodeView, patch parser and render logic. The build prunes unused
  language-loader inputs; the fixture uses plain text and the JS-regexp Shiki
  path. It is not an npm-general compatibility test.
- `dist/` is not a workspace build. Outputs and measurement logs are scratch
  artifacts, not checked in. Published package pins are in `package-lock.json`.
