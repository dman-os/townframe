#!/usr/bin/env -S deno run --allow-all

// Build and serve the `big_hive_web` browser host.
//
//   deno run --allow-all x/big-hive-web.ts            build and serve on HOST:PORT
//   deno run --allow-all x/big-hive-web.ts --build    build only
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
await $`cargo build --locked ${isolated} -p big_hive_web --bin big_hive_web --target wasm32-unknown-unknown --profile wasm-release`.env(
  {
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
);
await $`cargo build --locked -p big_hive_iroh --example web_fixture`;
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

const site = target.join("big_hive_web/site");
await $`rm -rf ${site}`;
await Deno.mkdir(site.toString(), { recursive: true });
await $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_hive_web ${target.join(
  "wasm32-unknown-unknown/wasm-release/big_hive_web.wasm",
)}`;
await site.join("worker.js").writeText(
  `// The node's dedicated worker: the same wasm module, which serves messages when it finds
// itself without a window (OPFS's synchronous access handles exist only here).
import init from "./big_hive_web.js";
await init();
`,
);
await site.join("index.html").writeText(`<!doctype html>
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
`);

if (!buildOnly) {
  const relay = new Deno.Command(
    target.join("debug/examples/web_fixture").toString(),
    { stdin: "piped", stdout: "piped", stderr: "inherit" },
  ).spawn();
  // Held for the process's life: closing it is the fixture's cue to stop.
  const relayStdin = relay.stdin.getWriter();
  const lines = relay.stdout.pipeThrough(new TextDecoderStream()).getReader();
  let first = "";
  while (!first.includes("\n")) {
    const chunk = await lines.read();
    if (chunk.done) throw new Error("the fixture exited before printing");
    first += chunk.value;
  }
  const fixture = first.slice(0, first.indexOf("\n"));
  JSON.parse(fixture); // a malformed line fails here, not in a page
  console.log(`fixture ${fixture}`);
  globalThis.addEventListener("unload", () => relayStdin.close());

  const types: Record<string, string> = {
    ".html": "text/html; charset=utf-8",
    ".json": "application/json",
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
    if (name === "fixture.json") {
      return new Response(fixture, {
        headers: { "content-type": types[".json"] },
      });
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
  // The fixture's end is the script's end: a crashed relay must not leave pages syncing through
  // nothing.
  const status = await relay.status;
  throw new Error(`the fixture exited (${status.code})`);
}
