#!/usr/bin/env node

// Build and serve the `big_automata_web` browser host, beside the native peer it syncs from.
//
//   node x/big-automata-web.ts            build, start the peer, serve on HOST:PORT
//   node x/big-automata-web.ts --build    build only
//
// The peer is `big_hive_iroh`'s `web_fixture` example: an in-process iroh relay and a node
// serving a part store through it. Its first stdout line (relay URL, node id, the part and its
// object count) is served as `/fixture.json`, which the page reads to connect. The peer runs
// until its stdin closes (its commands, `dial <id>` and `pull <id>`, are served at `POST /dial/<id>` and `POST /pull/<id>`), so this script's death (however it ends) takes the peer along.

import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { serve, siteFile, startFixture } from "./serve.ts";
import { $, output, root, run } from "./utils.ts";

const buildOnly = process.argv.includes("--build");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`); the native fixture build uses the workspace's.
const isolated = ["--config", 'resolver.feature-unification="selected"'];

// The browser endpoint's rustls provider is `ring`, which compiles C (and assembly) for wasm32.
// A shell that exports `CC=gcc` (ci-desktop) would hand it a host compiler, whose objects fail at
// link, so the target-specific variable names a clang, which targets wasm32 itself.
await run(
  $`cargo build --locked ${isolated} -p big_automata_web --bin big_automata_web --target wasm32-unknown-unknown --profile wasm-release`,
  { env: { CC_wasm32_unknown_unknown: "clang" } },
);
await run($`cargo build --locked -p big_hive_iroh --example web_fixture`);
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

const site = `${target}/big_automata_web/site`;
await rm(site, { recursive: true, force: true });
await mkdir(site, { recursive: true });
await run(
  $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_automata_web ${target}/wasm32-unknown-unknown/wasm-release/big_automata_web.wasm`,
);
await writeFile(
  `${site}/index.html`,
  `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>big_automata web host</title>
  </head>
  <body>
    <p>status: <span id="status">connecting</span></p>
    <p>objects: <span id="objects"></span> of <span id="expected"></span></p>
    <pre id="bench"></pre>
    <p>serving: <span id="served"></span> objects</p>
    <p>accept probe: node <span id="node_id"></span>, echoed <span id="echoed"></span>, closed <span id="closed"></span>, echo <span id="echo"></span></p>
    <script type="module">
      import init from "./big_automata_web.js";
      await init();
    </script>
  </body>
</html>
`,
);

if (!buildOnly) {
  const fixture = await startFixture(`${target}/debug/examples/web_fixture`);
  console.log(`fixture ${fixture.ready}`);

  const hostname = process.env.HOST ?? "127.0.0.1";
  const port = Number(process.env.PORT ?? "0");
  await serve({ hostname, port }, async (url, request) => {
    const path = decodeURIComponent(url.pathname);
    const name = path === "/" ? "index.html" : path.slice(1);
    // Browsers probe this without a <link rel="icon">; an empty 204 keeps console clean.
    if (name === "favicon.ico") return { status: 204 };
    // `POST /dial/<endpoint id>`: the fixture dials that browser endpoint over the relay (the
    // accept probe) and answers `ok` or `err <why>`. `POST /pull/<endpoint id>`: it syncs part 1
    // from that page (`?mode=serve`) over the relay and answers `synced <objects>` or `err <why>`.
    const command = name.match(/^(dial|pull)\/(.*)$/);
    if (request.method === "POST" && command) {
      return { body: await fixture.ask(`${command[1]} ${command[2]}`) };
    }
    if (name === "fixture.json") {
      return {
        headers: { "content-type": "application/json" },
        body: fixture.ready,
      };
    }
    return siteFile(site, name);
  });
  // The peer's end is the script's end: a crashed fixture must not leave a page syncing from
  // nothing.
  throw new Error(`the fixture exited (${await fixture.ended})`);
}
