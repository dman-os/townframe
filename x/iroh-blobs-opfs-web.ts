#!/usr/bin/env node

// Build and serve the `iroh_blobs_opfs_web` browser host.
//
//   node x/iroh-blobs-opfs-web.ts            build and serve on HOST:PORT
//   node x/iroh-blobs-opfs-web.ts --build    build only
//
// The page starts a dedicated worker (the same wasm module) that runs the durable blob store on
// OPFS and reports each step it passes; `src/browser_tests/iroh_blobs_opfs_web/e2e` drives it. Built like
// `x/big-hive-web.ts`, minus the relay fixture: this host has no network.

import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { serve, siteFile } from "./serve.ts";
import { $, output, root, run } from "./utils.ts";

const buildOnly = process.argv.includes("--build");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

// SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`: see `x/big-hive-web.ts` for
// why the compiler and its flags are named here.
await run(
  $`cargo build --locked ${isolated} -p iroh_blobs_opfs_web --bin iroh_blobs_opfs_web --target wasm32-unknown-unknown --profile wasm-release`,
  {
    env: {
      CC_wasm32_unknown_unknown: "clang",
      CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
      NIX_HARDENING_ENABLE: "",
    },
  },
);
const metadata = JSON.parse(
  await output($`cargo metadata --locked --no-deps --format-version 1`),
);
const target: string = metadata.target_directory;

const lockedBindgen = (await readFile(`${root}/Cargo.lock`, "utf8")).match(
  /\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/,
)?.[1];
const cliBindgen = (await output($`wasm-bindgen --version`)).split(" ")[1];
if (lockedBindgen !== cliBindgen) {
  throw new Error(
    `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
  );
}

const site = `${target}/iroh_blobs_opfs_web/site`;
await rm(site, { recursive: true, force: true });
await mkdir(site, { recursive: true });
await run(
  $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name iroh_blobs_opfs_web ${target}/wasm32-unknown-unknown/wasm-release/iroh_blobs_opfs_web.wasm`,
);
await writeFile(
  `${site}/worker.js`,
  `// The store's dedicated worker: the same wasm module, which serves when it finds itself without a
// window (OPFS's synchronous access handles exist only here).
import init from "./iroh_blobs_opfs_web.js";
await init();
`,
);
await writeFile(
  `${site}/index.html`,
  `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>iroh_blobs_opfs web host</title>
  </head>
  <body>
    <h1>iroh_blobs_opfs web host</h1>
    <p>status: <span id="status">running</span></p>
    <ul id="steps"></ul>
    <script type="module">
      import init from "./iroh_blobs_opfs_web.js";
      await init();
    </script>
  </body>
</html>
`,
);

if (!buildOnly) {
  const hostname = process.env.HOST ?? "127.0.0.1";
  const port = Number(process.env.PORT ?? "0");
  await serve({ hostname, port }, (url) => {
    const path = decodeURIComponent(url.pathname);
    const name = path === "/" ? "index.html" : path.slice(1);
    // Browsers probe this without a <link rel="icon">; an empty 204 keeps console clean.
    if (name === "favicon.ico") return { status: 204 };
    return siteFile(site, name);
  });
}
