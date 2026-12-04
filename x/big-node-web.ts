#!/usr/bin/env -S deno run --allow-all

// Build and serve the `big_node_web` browser host.
//
//   deno run --allow-all x/big-node-web.ts            build and serve on HOST:PORT
//   deno run --allow-all x/big-node-web.ts --build    build only
//   ... --dev                                         the lighter wasm-dev profile, for debug cycles
//
// The page starts a dedicated worker that takes the origin's leader lock, boots `big_node_core` over
// OPFS (`?ephemeral` asks for a node that forgets everything), asks it for its node info in process
// and stops it, reporting each step; `src/big_node_web/e2e` drives it. Built like
// `x/iroh-blobs-opfs-web.ts`: this host has no network.

import { $ } from "./utils.ts";

const buildOnly = Deno.args.includes("--build");
const serveOnly = Deno.args.includes("--serve-only");
// `--dev` builds the `wasm-dev` profile: a faster, lighter link for debug cycles.
const profile = Deno.args.includes("--dev") ? "wasm-dev" : "wasm-release";
const root = $.relativeDir("../");

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
  .json<{ target_directory: string }>();
const target = $.path(metadata.target_directory);
const site = target.join("big_node_web/site");

if (!serveOnly) {
  // SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`: see `x/big-hive-web.ts` for
  // why the compiler and its flags are named here.
  await $`cargo build --locked ${isolated} -p big_node_web --bin big_node_web --target wasm32-unknown-unknown --profile ${profile}`
    .env({
      CC_wasm32_unknown_unknown: "clang",
      CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
      NIX_HARDENING_ENABLE: "",
    });

  // The node's core cartridge (`micros_nodule_guest`) and the e2e test fixture (`test_nodule_guest`)
  // are wasip3 components built in the guest workspace and served as plain `.wasm` assets alongside
  // the worker, rather than embedded in `big_node_web.wasm`.
  const guestManifest = root.join("src/wasm_utils_rs/Cargo.toml");
  await $`cargo build --locked --manifest-path ${guestManifest} -p micros_nodule_guest -p test_nodule_guest --target wasm32-wasip3 --release`;
  const guestMetadata =
    await $`cargo metadata --locked --no-deps --format-version 1 --manifest-path ${guestManifest}`
      .json<{ target_directory: string }>();
  const guestTarget = $.path(guestMetadata.target_directory).join(
    "wasm32-wasip3/release",
  );

  const lockedBindgen = (await root.join("Cargo.lock").readText())
    .match(/\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/)?.[1];
  const cliBindgen = (await $`wasm-bindgen --version`.text()).split(" ")[1];
  if (lockedBindgen !== cliBindgen) {
    throw new Error(
      `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
    );
  }

  await $`rm -rf ${site}`;
  await Deno.mkdir(site.toString(), { recursive: true });
  await $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_node_web ${
    target.join(`wasm32-unknown-unknown/${profile}/big_node_web.wasm`)
  }`;
  for (const guest of ["micros_nodule_guest.wasm", "test_nodule_guest.wasm"]) {
    await Deno.copyFile(
      guestTarget.join(guest).toString(),
      site.join(guest).toString(),
    );
  }
  // The worker takes the origin's leader lock (a reload starts a new worker while the old one is torn
  // down, and OPFS's exclusive handles cannot be opened by two), then boots the node through the
  // module's `boot` and reports each step.
  await site.join("worker.js").writeText(
    `import init, { boot, trace_to_console } from "./big_node_web.js";
const post = (message) => self.postMessage(JSON.stringify(message));
const params = new URL(self.location.href).searchParams;
// Messages from the page wait here from the first line: a module worker that awaits at its top level
// can miss one that arrives before its listener is added.
const inbox = [];
let wake = () => {};
self.addEventListener("message", (event) => {
  inbox.push(event.data);
  wake();
});
const next = async () => {
  while (inbox.length === 0) await new Promise((resolve) => (wake = resolve));
  return inbox.shift();
};
const coreComponentPromise = fetch("./micros_nodule_guest.wasm").then(
  async (response) => {
    if (!response.ok) {
      throw new Error(\`micros_nodule_guest.wasm: \${response.status}\`);
    }
    return new Uint8Array(await response.arrayBuffer());
  },
);
await init();
trace_to_console(params.get("trace") ?? "info");
await new Promise((granted) =>
  navigator.locks.request("big-node-web", () => {
    granted();
    // never settles: the lock is held for the life of the worker
    return new Promise(() => {});
  })
);
post({ step: "the worker holds the leader lock" });
try {
  const ephemeral = params.has("ephemeral");
  const coreComponent = await coreComponentPromise;
  const node = await boot(ephemeral, coreComponent);
  post({ step: ephemeral ? "the node booted (ephemeral)" : "the node booted" });
  if (params.has("port")) {
    // the page hands over one end of a MessageChannel, the node serves its XRPC on it, and the
    // page says when it is done
    const { port } = await next();
    node.serve_port(port);
    post({ step: "the node serves the page's port" });
    await next();
  } else {
    const info = JSON.parse(await node.node_info());
    post({
      step: \`node info answered in process: node \${info.nodeId}, \${
        info.peers === null ? "no peers" : "peers"
      }\`,
    });
  }
  await node.stop();
  post({ step: "the node stopped" });
  post({ done: true });
} catch (error) {
  post({ failed: String(error?.message ?? error) });
  throw error;
}
`,
  );
  await site.join("index.html").writeText(`<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <title>big_node web host</title>
  </head>
  <body>
    <h1>big_node web host</h1>
    <p>status: <span id="status">running</span></p>
    <ul id="steps"></ul>
    <script type="module">
      import init, { page_scenario } from "./big_node_web.js";
      const status = document.getElementById("status");
      const steps = document.getElementById("steps");
      const step = (text) => {
        const item = document.createElement("li");
        item.textContent = text;
        steps.appendChild(item);
      };
      const fail = (reason) => { status.textContent = "failed: " + reason; };
      const worker = new Worker("./worker.js" + location.search, { type: "module" });
      const port = location.search.includes("port") ? new MessageChannel() : null;
      const testGuestPromise = port
        ? fetch("./test_nodule_guest.wasm").then(async (response) => {
            if (!response.ok) {
              throw new Error("test_nodule_guest.wasm: " + response.status);
            }
            return new Uint8Array(await response.arrayBuffer());
          })
        : null;
      if (port) worker.postMessage({ port: port.port2 }, [port.port2]);
      worker.onmessage = async (event) => {
        const message = JSON.parse(event.data);
        if (message.step) {
          step(message.step);
          if (port && message.step === "the node serves the page's port") {
            try {
              const [, testGuest] = await Promise.all([init(), testGuestPromise]);
              for (const text of JSON.parse(await page_scenario(port.port1, testGuest))) step(text);
              worker.postMessage({ stop: true });
            } catch (error) {
              fail(String(error?.message ?? error));
            }
          }
        } else if (message.done) {
          status.textContent = "ok";
        } else if (message.failed) {
          fail(message.failed);
        }
      };
      worker.onerror = (event) => {
        if (status.textContent === "running") fail(event.message);
      };
    </script>
  </body>
</html>
`);
}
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
