#!/usr/bin/env -S deno run --allow-all

// Build and serve the `big_hive_web` browser host.
//
//   deno run --allow-all x/big-hive-web.ts            build and serve on HOST:PORT
//   deno run --allow-all x/big-hive-web.ts --build    build only
//
// The page opens in-memory SQLite databases (SQLite compiled from Rust, linked into the wasm
// module) and runs the hive's stores on them; it needs nothing but static files.

import { $ } from "./utils.ts";

const buildOnly = Deno.args.includes("--build");
const root = $.relativeDir("../");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

// SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`. A shell that exports
// `CC=gcc` (ci-desktop) would hand it a host compiler, whose objects fail at link, so the
// target-specific variable names a clang, which targets wasm32 itself (and the wrapper's
// hardening flags, which wasm32 rejects, are switched off).
await $`cargo build --locked ${isolated} -p big_hive_web --bin big_hive_web --target wasm32-unknown-unknown --profile wasm-release`
  .env({
    CC_wasm32_unknown_unknown: "clang",
    // Nix's clang wrapper adds hardening flags (`-fzero-call-used-regs`) that wasm32 rejects.
    NIX_HARDENING_ENABLE: "",
  });
const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
  .json<{ target_directory: string }>();
const target = $.path(metadata.target_directory);

const lockedBindgen = (await root.join("Cargo.lock").readText())
  .match(/\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/)?.[1];
const cliBindgen = (await $`wasm-bindgen --version`.text()).split(" ")[1];
if (lockedBindgen !== cliBindgen) {
  throw new Error(
    `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
  );
}

const site = target.join("big_hive_web/site");
await $`rm -rf ${site}`;
await Deno.mkdir(site.toString(), { recursive: true });
await $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_hive_web ${
  target.join("wasm32-unknown-unknown/wasm-release/big_hive_web.wasm")
}`;
await site.join("index.html").writeText(`<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>big_hive web host</title>
  </head>
  <body>
    <p>status: <span id="status">running</span></p>
    <ul id="steps"></ul>
    <script type="module">
      import init from "./big_hive_web.js";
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
      !file.toString().startsWith(`${site}/`) || !(await file.stat())?.isFile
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
