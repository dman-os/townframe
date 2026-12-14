#!/usr/bin/env node
// Componentizes a bundled nodule against the kit's `nodule` world with componentize-qjs and the
// kit's QuickJS runtime for wasm32-wasip3 (runtime/README.md says how it is built and why).
//
//   node componentize.mjs <bundle.js> <out.wasm>
//
// The runtime is read from $BIG_NDK_TS_RUNTIME and must be the build the kit was tested with:
// its SHA-256 is pinned in runtime/componentize-qjs-runtime.sha256.
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import {
  cpSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const kit = dirname(fileURLToPath(import.meta.url));
const [bundle, output, option] = process.argv.slice(2);
if (!bundle || !output || (option && option !== "--kv")) {
  console.error("usage: componentize.mjs <bundle.js> <out.wasm> [--kv]");
  process.exit(2);
}
const runtime = process.env.BIG_NDK_TS_RUNTIME;
if (!runtime) {
  console.error(
    "BIG_NDK_TS_RUNTIME must name the wasm32-wasip3 QuickJS runtime (runtime/README.md)",
  );
  process.exit(2);
}
const pinned = readFileSync(
  join(kit, "runtime/componentize-qjs-runtime.sha256"),
  "utf8",
).split(/\s/)[0];
const actual = createHash("sha256").update(readFileSync(runtime)).digest("hex");
if (actual !== pinned) {
  console.error(
    `${runtime} is not the pinned runtime: sha256 ${actual}, expected ${pinned}`,
  );
  process.exit(1);
}
const cli = join(
  dirname(
    createRequire(import.meta.url).resolve("componentize-qjs/package.json"),
  ),
  "cli.mjs",
);
// Keep the default world and fetched WIT tree untouched. The optional world adds only
// store (and its types), not atomics, CAS or batch.
const wit = join(kit, "wit");
const extra = option ? mkdtempSync(join(tmpdir(), "ndk-kv-")) : undefined;
if (extra) {
  process.on("exit", () => rmSync(extra, { recursive: true }));
  cpSync(wit, extra, { recursive: true });
  cpSync(
    join(kit, "wasmcloud-keyvalue.wit"),
    join(extra, "deps/wasmcloud-keyvalue.wit"),
  );
  writeFileSync(
    join(extra, "kv.wit"),
    `package townframe:big-ndk-ts@0.1.0;
world nodule-kv {
  include nodule;
  import wasmcloud:keyvalue/store@0.2.0;
}
`,
  );
}
const run = spawnSync(
  process.execPath,
  [
    cli,
    "--wit",
    extra ?? wit,
    "--world",
    extra ? "nodule-kv" : "nodule",
    "--js",
    bundle,
    "--runtime",
    runtime,
    "--output",
    output,
  ],
  { stdio: "inherit" },
);
process.exit(run.status ?? 1);
