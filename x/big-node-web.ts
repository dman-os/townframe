#!/usr/bin/env -S deno run --allow-all

// Build and serve the `big_node_web` browser host.
//
//   deno run --allow-all x/big-node-web.ts            build and serve on HOST:PORT
//   deno run --allow-all x/big-node-web.ts --build    build only
//   ... --dev                                         the lighter wasm-dev profile, for debug cycles
//
// The page starts a dedicated worker that takes the origin's leader lock, boots `big_node_core` over
// OPFS (`?ephemeral` asks for a node that forgets everything; `?relay` attaches the relay-only peers
// service against `/fixture.json` from `big_hive_iroh --example web_fixture`; `?audit` exposes
// secret-store inspection; `?peer` opens a `PageClient` for multi-context peering e2e), and serves
// XRPC over `MessagePort`; `src/big_node_web/e2e` drives it.
//
// `?port` also reaches a `#net` fixture: a second listener, this one HTTPS with a self-signed
// certificate for `net.example.org`, so a nodule's browser-workable `#net` request leaves the worker
// through the page's `fetch` to a server the test controls. A permbind never names `localhost` or a
// private address, so the fixture's name is a public one; the spec's browser resolves it to this
// machine (`playwright.config.ts`).

import { $ } from "./utils.ts";

const buildOnly = Deno.args.includes("--build");
const serveOnly = Deno.args.includes("--serve-only");
// `--dev` builds the `wasm-dev` profile: a faster, lighter link for debug cycles.
const profile = Deno.args.includes("--dev") ? "wasm-dev" : "wasm-release";
const root = $.relativeDir("../");
const port = Number(Deno.env.get("PORT") ?? "0");
const tlsPort = Number(
  Deno.env.get("BIG_NODE_WEB_TLS_PORT") ?? String(port + 1),
);
const netHost = "net.example.org";
const netOrigin = `https://${netHost}:${tlsPort}`;

// Web builds resolve features in isolation (see CONTRIBUTING.md on
// `resolver.feature-unification`).
const isolated = ["--config", 'resolver.feature-unification="selected"'];

const metadata =
  await $`cargo metadata --locked --no-deps --format-version 1`.json<{
    target_directory: string;
  }>();
const target = $.path(metadata.target_directory);
const site = target.join("big_node_web/site");

if (!serveOnly) {
  // SQLite's C amalgamation is compiled for wasm32 by `sqlite-wasm-rs`: see `x/big-hive-web.ts` for
  // why the compiler and its flags are named here.
  await $`cargo build --locked ${isolated} -p big_node_web --bin big_node_web --target wasm32-unknown-unknown --profile ${profile}`.env(
    {
      CC_wasm32_unknown_unknown: "clang",
      CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
      NIX_HARDENING_ENABLE: "",
    },
  );

  // The node's core cartridge (`micros_nodule_guest`) and the e2e test fixture (`test_nodule_guest`)
  // are wasip3 components built in the guest workspace and served as plain `.wasm` assets alongside
  // the worker, rather than embedded in `big_node_web.wasm`.
  const guestManifest = root.join("src/wasm_utils_rs/Cargo.toml");
  await $`cargo build --locked --manifest-path ${guestManifest} -p micros_nodule_guest -p test_nodule_guest --target wasm32-wasip3 --release`;
  const guestMetadata =
    await $`cargo metadata --locked --no-deps --format-version 1 --manifest-path ${guestManifest}`.json<{
      target_directory: string;
    }>();
  const guestTarget = $.path(guestMetadata.target_directory).join(
    "wasm32-wasip3/release",
  );

  // Local plain-HTTP WebSocket relay for `?relay` peering tests.
  await $`cargo build --locked -p big_hive_iroh --example web_fixture`;
  // Native opt-in ciphertext host connected only through that relay.
  await $`cargo build --locked -p big_node --example cipher_host_fixture`;

  const lockedBindgen = (await root.join("Cargo.lock").readText()).match(
    /\[\[package\]\]\nname = "wasm-bindgen"\nversion = "([^"]+)"/,
  )?.[1];
  const cliBindgen = (await $`wasm-bindgen --version`.text()).split(" ")[1];
  if (lockedBindgen !== cliBindgen) {
    throw new Error(
      `wasm-bindgen CLI ${cliBindgen} does not match Cargo.lock's ${lockedBindgen}; use nix develop .#ci-desktop`,
    );
  }

  await $`rm -rf ${site}`;
  await Deno.mkdir(site.toString(), { recursive: true });
  await $`wasm-bindgen --target web --no-typescript --out-dir ${site} --out-name big_node_web ${target.join(
    `wasm32-unknown-unknown/${profile}/big_node_web.wasm`,
  )}`;
  for (const guest of ["micros_nodule_guest.wasm", "test_nodule_guest.wasm"]) {
    await Deno.copyFile(
      guestTarget.join(guest).toString(),
      site.join(guest).toString(),
    );
  }
  // The optional forge proof runs the production cartridge, even against the Playwright fixture.
  if (Deno.env.get("BIG_NDK_TS_RUNTIME")) {
    const forge = root.join("src/forges_nodule");
    await $`node tools/build.ts`.cwd(forge);
    for (const asset of ["forges_nodule.wasm", "forges.json"]) {
      await Deno.copyFile(
        forge.join("dist", asset).toString(),
        site.join(asset).toString(),
      );
    }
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
const relayUrlPromise = params.has("relay")
  ? fetch("./fixture.json").then(async (response) => {
      if (!response.ok) {
        throw new Error(\`fixture.json: \${response.status}\`);
      }
      const fixture = await response.json();
      return fixture.relay_url;
    })
  : Promise.resolve(undefined);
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
  const [coreComponent, relayUrl] = await Promise.all([
    coreComponentPromise,
    relayUrlPromise,
  ]);
  const node = await boot(ephemeral, coreComponent, relayUrl);
  post({ step: ephemeral ? "the node booted (ephemeral)" : "the node booted" });
  if (params.has("guest")) {
    const { port, guestPort } = await next();
    node.serve_port(port);
    node.serve_guest_port(guestPort);
    post({ step: "the node serves the operator and guest ports", ready: true });
    await next();
  } else if (params.has("peer")) {
    const { port } = await next();
    node.serve_port(port);
    post({ step: "the node serves the page's port", ready: true });
    while (true) {
      const raw = await next();
      const req = typeof raw === "string" ? JSON.parse(raw) : raw;
      if (req.op === "stop") {
        post({ id: req.id, value: null });
        break;
      }
      try {
        if (req.op === "introduce_ticket") {
          await node.introduce_ticket(req.ticket);
          post({ id: req.id, value: null });
        } else if (req.op === "connect_ticket") {
          await node.connect_ticket(req.ticket);
          post({ id: req.id, value: null });
        } else if (req.op === "realm_card") {
          post({ id: req.id, value: await node.realm_card(req.drawer) });
        } else if (req.op === "introduce_realm") {
          await node.introduce_realm(req.card);
          post({ id: req.id, value: null });
        } else if (req.op === "welcome_realm") {
          await node.welcome_realm(req.drawer, req.ticket, req.prepared);
          post({ id: req.id, value: null });
        } else {
          post({ id: req.id, error: \`unknown worker op: \${req.op}\` });
        }
      } catch (error) {
        post({ id: req.id, error: String(error?.message ?? error) });
      }
    }
  } else if (params.has("port")) {
    // the page hands over one end of a MessageChannel, the node serves its XRPC on it, and the
    // page says when it is done
    const { port } = await next();
    node.serve_port(port);
    post({ step: "the node serves the page's port" });
    await next();
  } else {
    await node.wait_online();
    const info = JSON.parse(await node.node_info());
    if (params.has("audit")) {
      post({ audit: JSON.parse(await node.audit_secrets()) });
    }
    post({
      step:
        info.peers === null
          ? \`node info answered in process: node \${info.nodeId}, no peers\`
          : \`node info answered in process: node \${info.nodeId}, endpoint \${node.endpoint_id()}, ticket \${info.peers.address}\`,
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
      import init, { forges_scenario, guest_port_scenario, open_page_client, page_scenario } from "./big_node_web.js";
      const status = document.getElementById("status");
      const steps = document.getElementById("steps");
      const params = new URLSearchParams(location.search);
      const hasPort = params.has("port");
      const isPeer = params.has("peer");
      const isGuest = params.has("guest");
      const netHost = ${JSON.stringify(netHost)};
      const netPort = ${tlsPort};
      const step = (text) => {
        const item = document.createElement("li");
        item.textContent = text;
        steps.appendChild(item);
      };
      const fail = (reason) => { status.textContent = "failed: " + reason; };
      const worker = new Worker("./worker.js" + location.search, { type: "module" });
      const channel = hasPort || isPeer || isGuest ? new MessageChannel() : null;
      const guestChannel = isGuest ? new MessageChannel() : null;
      const asset = async (name) => {
        const response = await fetch(name);
        if (!response.ok) throw new Error(name + ": " + response.status);
        return new Uint8Array(await response.arrayBuffer());
      };
      if (channel && guestChannel) {
        worker.postMessage(
          { port: channel.port2, guestPort: guestChannel.port2 },
          [channel.port2, guestChannel.port2],
        );
      } else if (channel) {
        worker.postMessage({ port: channel.port2 }, [channel.port2]);
      }
      let nextId = 1;
      const pending = new Map();
      const askWorker = (request) =>
        new Promise((resolve, reject) => {
          const id = nextId++;
          pending.set(id, { resolve, reject });
          worker.postMessage(JSON.stringify({ id, ...request }));
        });
      worker.onmessage = async (event) => {
        const message = JSON.parse(event.data);
        if (message.audit !== undefined) {
          window.lastAudit = message.audit;
        }
        if (message.id !== undefined) {
          const waiter = pending.get(message.id);
          pending.delete(message.id);
          if (waiter) {
            if (message.error) waiter.reject(new Error(message.error));
            else waiter.resolve(message.value);
          }
          return;
        }
        if (message.step) {
          step(message.step);
          if (isGuest && message.ready) {
            try {
              await init();
              window.lastGuestEgress = JSON.parse(
                await guest_port_scenario(channel.port1, guestChannel.port1),
              );
              worker.postMessage({ stop: true });
            } catch (error) {
              fail(String(error?.message ?? error));
            }
          } else if (isPeer && message.ready) {
            try {
              await init();
              const client = open_page_client(channel.port1);
              window.peerNode = {
                nodeInfo: async () => JSON.parse(await client.node_info()),
                introduceTicket: (ticket) => askWorker({ op: "introduce_ticket", ticket }),
                connectTicket: (ticket) => askWorker({ op: "connect_ticket", ticket }),
                createDrawer: async () => JSON.parse(await client.create_shared_drawer()),
                issueInvite: async (drawer, grantRole, title) =>
                  JSON.parse(await client.issue_invite(JSON.stringify({
                    drawer,
                    grantRole,
                    notice: { tier: "titled", title },
                    baseUrl: location.origin + location.pathname + location.search,
                  }))),
                openInvite: async (link = location.hash) => JSON.parse(await client.open_invite(link)),
                submitInviteBid: async (link, displayName) =>
                  JSON.parse(await client.submit_invite_bid(link, displayName)),
                // Bids on the invite this page was opened with, then drops the transferable link
                // from the address bar.
                submitBid: async (displayName) => {
                  await client.submit_invite_bid(location.hash, displayName);
                  history.replaceState(null, "", location.pathname + location.search);
                },
                listInvites: async (drawer) => JSON.parse(await client.list_invites(JSON.stringify(drawer))),
                admitBid: (drawer, inviteDrawer, inviteRealm) => client.manage_invite(JSON.stringify({
                  action: "admitBid", drawer, inviteDrawer, inviteRealm,
                })),
                listMembers: async (drawer) => JSON.parse(await client.list_members(JSON.stringify(drawer))),
                requestAnchoring: async (body) => JSON.parse(await client.request_anchoring(JSON.stringify(body))),
                getAnchorship: async (body) => JSON.parse(await client.get_anchorship(JSON.stringify(body))),
                listAnchorships: async () => JSON.parse(await client.list_anchorships()),
                realmCard: (drawer) => askWorker({ op: "realm_card", drawer }),
                prepareAdmission: async (drawerRef) =>
                  JSON.parse(await client.prepare_drawer_admission(JSON.stringify(drawerRef))),
                introduceRealm: (card) => askWorker({ op: "introduce_realm", card }),
                welcomeRealm: (drawer, ticket, prepared) =>
                  askWorker({
                    op: "welcome_realm",
                    drawer,
                    ticket,
                    prepared: JSON.stringify(prepared),
                  }),
                admitMember: (drawerRef, group) =>
                  client.admit_drawer_member(JSON.stringify(drawerRef), JSON.stringify(group)),
                holdsDrawer: (drawer) => client.holds_drawer(drawer),
                createNote: (drawer, command, text) =>
                  client.create_note_in_drawer(drawer, command, text),
                readNote: (docId) => client.read_note(docId),
                stop: () => askWorker({ op: "stop" }),
              };
              status.textContent = "ready";
            } catch (error) {
              fail(String(error?.message ?? error));
            }
          } else if (hasPort && message.step === "the node serves the page's port") {
            try {
              if (params.has("forges") && params.has("ephemeral")) {
                const [, wasm, recipe] = await Promise.all([
                  init(), asset("./forges_nodule.wasm"), asset("./forges.json"),
                ]);
                window.forgeProof = JSON.parse(
                  await forges_scenario(channel.port1, wasm, recipe, params.has("push")),
                );
              } else {
                const [, testGuest] = await Promise.all([init(), asset("./test_nodule_guest.wasm")]);
                for (const text of JSON.parse(
                  await page_scenario(channel.port1, testGuest, netHost, netPort),
                )) step(text);
              }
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
        if (status.textContent === "running" || status.textContent === "ready") {
          fail(event.message);
        }
      };
    </script>
  </body>
</html>
`);
}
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
  const fixtureLine = first.slice(0, first.indexOf("\n"));
  const fixtureData = JSON.parse(fixtureLine); // a malformed line fails here, not in a page

  const cipherHost = new Deno.Command(
    target.join("debug/examples/cipher_host_fixture").toString(),
    {
      args: [fixtureData.relay_url],
      stdin: "piped",
      stdout: "piped",
      stderr: "inherit",
    },
  ).spawn();
  const hostStdin = cipherHost.stdin.getWriter();
  const hostLines = cipherHost.stdout
    .pipeThrough(new TextDecoderStream())
    .getReader();
  let hostBuf = "";
  const readHostLine = async () => {
    while (!hostBuf.includes("\n")) {
      const chunk = await hostLines.read();
      if (chunk.done) throw new Error("the cipher host fixture exited early");
      hostBuf += chunk.value;
    }
    const idx = hostBuf.indexOf("\n");
    const line = hostBuf.slice(0, idx);
    hostBuf = hostBuf.slice(idx + 1);
    return line;
  };
  const hostInfo = JSON.parse(await readHostLine());
  const fixture = JSON.stringify({ ...fixtureData, ...hostInfo });
  console.log(`fixture ${fixture}`);
  globalThis.addEventListener("unload", () => {
    hostStdin.close();
    relayStdin.close();
  });
  let hostQueue: Promise<unknown> = Promise.resolve();
  const askCipherHost = (command: string): Promise<string> => {
    const run = hostQueue.then(async () => {
      await hostStdin.write(new TextEncoder().encode(`${command}\n`));
      return await readHostLine();
    });
    hostQueue = run.catch(() => {});
    return run;
  };

  const types: Record<string, string> = {
    ".html": "text/html; charset=utf-8",
    ".json": "application/json",
    ".js": "text/javascript; charset=utf-8",
    ".wasm": "application/wasm",
  };
  const hostname = Deno.env.get("HOST") ?? "127.0.0.1";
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
    if (name === "host/holds") {
      const doc = new URL(request.url).searchParams.get("doc") ?? "";
      const answer = await askCipherHost(`holds ${doc}`);
      return new Response(JSON.stringify({ answer }), {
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
  // The `#net` fixture: HTTPS on its own port, for the host a browser-workable permbind names.
  // The certificate is thrown away with the build and self-signed; the spec's browser context
  // ignores the error it raises. A cross-origin `fetch` from the page's worker is answered for
  // whoever asks, preflight included: what a request carried is the test's to see, and the host
  // under test decides what may leave.
  const tls = target.join("big_node_web/tls");
  await $`mkdir -p ${tls}`;
  await $`openssl req -x509 -newkey rsa:2048 -nodes -keyout ${tls}/key.pem -out ${tls}/cert.pem -days 30 -subj /CN=${netHost} -addext subjectAltName=DNS:${netHost},IP:127.0.0.1`;
  const certificate = Deno.readTextFileSync(tls.join("cert.pem").toString());
  const key = Deno.readTextFileSync(tls.join("key.pem").toString());
  Deno.serve({ hostname, port: tlsPort, cert: certificate, key }, (request) => {
    const url = new URL(request.url);
    const headers = new Headers({
      "access-control-allow-origin": "*",
      "access-control-allow-headers":
        request.headers.get("access-control-request-headers") ?? "*",
      "access-control-allow-methods": "GET, POST, OPTIONS",
    });
    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers });
    }
    if (url.pathname === "/redirect") {
      headers.set("location", `${netOrigin}/thing?followed=yes`);
      return new Response(null, { status: 302, headers });
    }
    if (url.pathname === "/elsewhere") {
      headers.set("location", `https://127.0.0.1:${tlsPort}/thing`);
      return new Response(null, { status: 302, headers });
    }
    headers.set("content-type", "application/json");
    headers.set("set-cookie", "session=1; Secure");
    const seen: Record<string, string> = {};
    request.headers.forEach((value, name) => (seen[name] = value));
    return new Response(
      JSON.stringify({ path: url.pathname, search: url.search, seen }),
      { headers },
    );
  });
  // The fixture's end is the script's end: a crashed relay must not leave pages syncing through
  // nothing.
  const status = await relay.status;
  throw new Error(`the fixture exited (${status.code})`);
}
