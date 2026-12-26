#!/usr/bin/env -S deno run --allow-all

// Build and serve the `iroh_blobs_opfs_web` browser host.
//
//   deno run --allow-all x/iroh-blobs-opfs-web.ts            build and serve on HOST:PORT
//   deno run --allow-all x/iroh-blobs-opfs-web.ts --build    build only
//
// The page starts a dedicated worker (the same wasm module) that runs the durable blob store on
// OPFS and reports each step it passes; `src/iroh_blobs_opfs_web/e2e` drives it. Built like
// `x/big-hive-web.ts`, minus the relay fixture: this host has no network.

import { $ } from "./utils.ts";

const buildOnly = Deno.args.includes("--build");
const root = $.relativeDir("../");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

// SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`: see `x/big-hive-web.ts` for
// why the compiler and its flags are named here.
await $`cargo build --locked ${isolated} -p iroh_blobs_opfs_web --bin iroh_blobs_opfs_web --target wasm32-unknown-unknown --profile wasm-release`.env(
  {
    CC_wasm32_unknown_unknown: "clang",
    CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
    NIX_HARDENING_ENABLE: "",
  },
);
const metadata =
  await $`cargo metadata --locked --no-deps --format-version 1`.json<{
    target_directory: string;
  }>();
const target = $.path(metadata.target_directory);

const lockedBindgen = (await root.join("Cargo.lock").readText()).match(
  /\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/,
)?.[1];
const cliBindgen = (await $`wasm-bindgen --version`.text()).split(" ")[1];
if (lockedBindgen !== cliBindgen) {
  throw new Error(
    `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
  );
}

const site = target.join("iroh_blobs_opfs_web/site");
await $`rm -rf ${site}`;
await Deno.mkdir(site.toString(), { recursive: true });
await $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name iroh_blobs_opfs_web ${target.join(
  "wasm32-unknown-unknown/wasm-release/iroh_blobs_opfs_web.wasm",
)}`;
await site.join("worker.js").writeText(
  `// The store's dedicated worker: the same wasm module, which serves when it finds itself without a
// window (OPFS's synchronous access handles exist only here).
import init from "./iroh_blobs_opfs_web.js";
await init();
`,
);
await site.join("index.html").writeText(`<!doctype html>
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
`);

if (!buildOnly) {
  const types: Record<string, string> = {
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".wasm": "application/wasm",
  };
  const hostname = Deno.env.get("HOST") ?? "127.0.0.1";
  const port = Number(Deno.env.get("PORT") ?? "0");
  Deno.serve({ hostname, port }, async (request) => {
    const path = decodeURIComponent(new URL(request.url).pathname);
    const name = path === "/" ? "index.html" : path.slice(1);
    // Browsers probe this without a <link rel="icon">; an empty 204 keeps console clean.
    if (name === "favicon.ico") {
      return new Response(null, { status: 204 });
    }
    const file = site.resolve(name);
    if (
      !file.toString().startsWith(`${site}/`) ||
      !(await file.stat())?.isFile
    ) {
      return new Response("not found", { status: 404 });
    }
    const extension = name.slice(name.lastIndexOf("."));
    return new Response((await Deno.open(file.toString())).readable, {
      headers: {
        "content-type": types[extension] ?? "application/octet-stream",
      },
    });
  });
}
