#!/usr/bin/env node

// Build and serve the `big_hive_web` browser host.
//
//   node x/big-hive-web.ts            build and serve on HOST:PORT
//   node x/big-hive-web.ts --build    build only
//
// The page opens in-memory SQLite databases (SQLite compiled from Rust, linked into the wasm
// module) and runs the hive's stores on them; its worker runs a real BigHive on OPFS and serves
// it on a relay-only iroh endpoint.
//
// The relay is the one `big_hive_iroh`'s `web_fixture` example runs (the same fixture as
// `x/big-automata-web.ts`): an in-process iroh relay in plain-HTTP dev mode, which a page
// reaches over a WebSocket. Its first stdout line is served as `/fixture.json`, from which each
// worker reads the relay's URL. The fixture runs until its stdin closes, so this script's death
// (however it ends) takes it along.

import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { serve, siteFile, startFixture } from "./serve.ts";
import { $, output, root, run } from "./utils.ts";

const buildOnly = process.argv.includes("--build");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

// SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`. A shell that exports
// `CC=gcc` (ci-desktop) would hand it a host compiler, whose objects fail at link, so the
// target-specific variable names a clang, which targets wasm32 itself (and the wrapper's
// hardening flags, which wasm32 rejects, are switched off).
await run(
  $`cargo build --locked ${isolated} -p big_hive_web --bin big_hive_web --target wasm32-unknown-unknown --profile wasm-release`,
  {
    env: {
      CC_wasm32_unknown_unknown: "clang",
      // The endpoint's rustls provider, `ring`, compiles C for wasm32 too, and its `<stdint.h>`
      // is clang's, which (hosted) includes the next one: the Nix wrapper's glibc, whose 32-bit
      // stubs a 64-bit glibc lacks (ci-desktop). wasm32-unknown-unknown has no libc to include.
      CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
      // The endpoint's rustls provider, `ring`, compiles C for wasm32 too, and its `<stdint.h>`
      // is clang's, which (hosted) includes the next one: the Nix wrapper's glibc, whose 32-bit
      // stubs a 64-bit glibc lacks. wasm32-unknown-unknown has no libc to include, so say so.
      // Nix's clang wrapper adds hardening flags (`-fzero-call-used-regs`) that wasm32 rejects.
      NIX_HARDENING_ENABLE: "",
    },
  },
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

const site = `${target}/big_hive_web/site`;
await rm(site, { recursive: true, force: true });
await mkdir(site, { recursive: true });
await run(
  $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_hive_web ${target}/wasm32-unknown-unknown/wasm-release/big_hive_web.wasm`,
);
await writeFile(
  `${site}/worker.js`,
  `// The node's dedicated worker: the same wasm module, which serves messages when it finds
// itself without a window (OPFS's synchronous access handles exist only here).
import init from "./big_hive_web.js";
await init();
`,
);
await writeFile(
  `${site}/index.html`,
  `<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>big_hive web host</title>
  </head>
  <body>
    <h1>big_hive web host</h1>
    <section aria-labelledby="memory">
      <h2 id="memory">In-memory databases</h2>
      <p>status: <span id="status">running</span></p>
      <ul id="steps"></ul>
    </section>
    <section aria-labelledby="persistent">
      <h2 id="persistent">Hive (OPFS, in a worker)</h2>
      <p>worker: <span id="worker-status">starting</span></p>
      <button type="button" id="create" disabled>Create document</button>
      <button type="button" id="race" disabled>Race</button>
      <ul id="documents" aria-label="Documents"></ul>
      <form id="kv">
        <label>Document <input id="doc"></label>
        <label>Key <input id="key"></label>
        <label>Value <input id="value"></label>
        <button type="button" id="write" disabled>Write</button>
        <button type="button" id="read" disabled>Read</button>
      </form>
      <p>result: <output id="result"></output></p>
      <ul id="heard" aria-label="Heard"></ul>
    </section>
    <script type="module">
      import init from "./big_hive_web.js";
      await init();
    </script>
    <script type="module">
      const workerStatus = document.getElementById("worker-status");
      const result = document.getElementById("result");
      const buttons = ["create", "race", "write", "read"].map((id) => document.getElementById(id));
      const documents = document.getElementById("documents");
      const worker = new Worker("./worker.js", { type: "module" });
      worker.onerror = (event) => {
        workerStatus.textContent = "failed: " + event.message;
        console.error("worker failed", event.message);
      };
      let next = 0;
      const pending = new Map();
      const heard = document.getElementById("heard");
      worker.onmessage = (event) => {
        const message = JSON.parse(event.data);
        if (message.heard !== undefined) {
          const item = document.createElement("li");
          item.textContent = message.heard;
          heard.append(item);
        } else if (message.ready) {
          workerStatus.textContent = "ready";
          for (const button of buttons) button.disabled = false;
          refresh();
        } else {
          pending.get(message.id)(message);
          pending.delete(message.id);
        }
      };
      const ask = (request) =>
        new Promise((resolve) => {
          const id = next++;
          pending.set(id, resolve);
          worker.postMessage(JSON.stringify({ id, ...request }));
        });
      // the network's requests (identity, dial, grant, sync, ephemeral) have no controls: a
      // driver (the e2e) asks the worker directly
      window.askHive = ask;
      const field = (id) => document.getElementById(id).value;
      const refresh = async () => {
        const reply = await ask({ op: "list" });
        documents.replaceChildren(...reply.docs.map((doc) => {
          const item = document.createElement("li");
          item.textContent = doc;
          return item;
        }));
      };
      document.getElementById("race").onclick = async () => {
        const reply = await ask({ op: "race" });
        result.textContent = reply.value;
        await refresh();
      };
      document.getElementById("create").onclick = async () => {
        const reply = await ask({ op: "create_doc" });
        result.textContent = "created: " + reply.doc;
        document.getElementById("doc").value = reply.doc;
        await refresh();
      };
      document.getElementById("write").onclick = async () => {
        const reply = await ask({ op: "write", doc: field("doc"), key: field("key"), value: field("value") });
        result.textContent = reply.error ?? "written";
      };
      document.getElementById("read").onclick = async () => {
        const reply = await ask({ op: "read", doc: field("doc"), key: field("key") });
        result.textContent = reply.error ?? (reply.value === null ? "not found" : "value: " + reply.value);
      };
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
  await serve({ hostname, port }, (url) => {
    const path = decodeURIComponent(url.pathname);
    const name = path === "/" ? "index.html" : path.slice(1);
    // Browsers probe this without a <link rel="icon">; an empty 204 keeps console clean.
    if (name === "favicon.ico") return { status: 204 };
    if (name === "fixture.json") {
      return {
        headers: { "content-type": "application/json" },
        body: fixture.ready,
      };
    }
    return siteFile(site, name);
  });
  // The fixture's end is the script's end: a crashed relay must not leave pages syncing through
  // nothing.
  throw new Error(`the fixture exited (${await fixture.ended})`);
}
