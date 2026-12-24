#!/usr/bin/env -S deno run --allow-all

// Build and serve the `daytxt_web` shell (ADR 018 migration steps 6–7): the shared
// composition plus every package in `packages/index.json`. Each entry's manifest is the
// sidecar `<name>.manifest.json` beside the component (STAND-IN until `big_cartridges` delivers
// manifests) and is pinned with the BLAKE3 digest of the component bytes; the shell fetches a
// package only when an instance activates and verifies the digest before `wcmp` compiles it.
//
//   deno run --allow-all x/daytxt-web.ts               build, then serve on HOST:PORT
//   deno run --allow-all x/daytxt-web.ts --build       build only
//   deno run --allow-all x/daytxt-web.ts --ui          rebuild all but the node, for a running server
//   deno run --allow-all x/daytxt-web.ts --serve-only  serve an already-built site on HOST:PORT

import { prepareDaytxtPackages } from "./daytxt-packages.ts";
import { $ } from "./utils.ts";

const buildOnly = Deno.args.includes("--build");
const serveOnly = Deno.args.includes("--serve-only");
// Rebuilds the shell and the guest packages, the shell in a light profile, into the site a full
// build made. For work on a page: the node and the relay do not change with it, and they are most of
// a full build. A running server serves the result on the next load.
const uiOnly = Deno.args.includes("--ui");
const root = $.relativeDir("../");

// Web builds resolve features in isolation; workspace unification would pull the desktop
// renderer's native-tls into wasm32. See CONTRIBUTING.md on `resolver.feature-unification`.
const isolated = ["--config", 'resolver.feature-unification="selected"'];

const metadata = await $`cargo metadata --locked --no-deps --format-version 1`
  .json<{ target_directory: string }>();
const target = $.path(metadata.target_directory);
const site = target.join("daytxt_web/site");

if (uiOnly) {
  const packageDirectory =
    (await prepareDaytxtPackages({ testFixtures: false }))[
      "DAYTXT_PACKAGE_DIR"
    ];
  await $`cargo build --locked ${isolated} -p daytxt_web --bin daytxt_web --target wasm32-unknown-unknown --profile wasm-ui`;
  await $`deno run --no-config --allow-read --allow-write --allow-run x/daytxt-site.ts --shell-only --wasm ${
    target.join("wasm32-unknown-unknown/wasm-ui/daytxt_web.wasm")
  } --packages ${packageDirectory} --out ${site}`;
} else if (!serveOnly) {
  // Only e2e builds include the trapper and the supplier/cards pair. Playwright sets
  // DAYTXT_WEB_TRAPPER=1; a plain serve never packages these test guests.
  const packageDirectory = (await prepareDaytxtPackages({
    testFixtures: false,
    trapper: Deno.env.get("DAYTXT_WEB_TRAPPER") === "1",
  }))["DAYTXT_PACKAGE_DIR"];

  // `wasm-release`, as `cargo x guardrails check-matrix` builds it: a debug build also links
  // Dioxus devtools, whose hot-reload socket finds no `dx serve` here and logs an error per retry.
  await $`cargo build --locked ${isolated} -p daytxt_web --bin daytxt_web --target wasm32-unknown-unknown --profile wasm-release`;
  await $`cargo build --locked ${isolated} -p big_node_web --bin big_node_web --target wasm32-unknown-unknown --profile wasm-release`
    .env({
      CC_wasm32_unknown_unknown: "clang",
      CFLAGS_wasm32_unknown_unknown: "-ffreestanding",
      NIX_HARDENING_ENABLE: "",
    });
  const guestManifest = root.join("src/wasm_utils_rs/Cargo.toml");
  await $`cargo build --locked --manifest-path ${guestManifest} -p micros_nodule_guest --target wasm32-wasip3 --release`;
  const guestMetadata =
    await $`cargo metadata --locked --no-deps --format-version 1 --manifest-path ${guestManifest}`
      .json<{ target_directory: string }>();
  const coreNodule = $.path(guestMetadata.target_directory).join(
    "wasm32-wasip3/release/micros_nodule_guest.wasm",
  );
  await $`cargo build --locked -p big_hive_iroh --example web_fixture`;

  // The forge service is a TypeScript nodule compiled against the pinned QuickJS runtime. When
  // the runtime is available, build the production recipe/component pair for the site; the
  // shell installs it on its node so intxt can read GitHub without `#net` itself.
  const forged = Deno.env.get("BIG_NDK_TS_RUNTIME") !== undefined;
  if (forged) {
    const forgeDir = root.join("src/forges_nodule");
    const built = await new Deno.Command("node", {
      args: ["tools/build.ts"],
      cwd: forgeDir.toString(),
      stdout: "piped",
      stderr: "inherit",
    }).output();
    if (!built.success) {
      throw new Error(`forges service build exited with ${built.code}`);
    }
  } else {
    console.log(
      "BIG_NDK_TS_RUNTIME is unset: the daytxt site has no bundled forge service",
    );
  }

  // The site (bindgen outputs, core nodule, package index, assets, boot module) is assembled by
  // `x/daytxt-site.ts`, the same script the `daytxt-web` Nix package runs.
  await $`rm -rf ${site}`;
  await $`deno run --no-config --allow-read --allow-write --allow-run x/daytxt-site.ts --wasm ${
    target.join("wasm32-unknown-unknown/wasm-release/daytxt_web.wasm")
  } --node-wasm ${
    target.join("wasm32-unknown-unknown/wasm-release/big_node_web.wasm")
  } --core-nodule ${coreNodule} --packages ${packageDirectory} --cargo-lock ${
    root.join("Cargo.lock")
  } --out ${site} ${
    forged
      ? [
        "--service-manifest",
        root.join("src/forges_nodule/dist/forges.json").toString(),
        "--service-wasm",
        root.join("src/forges_nodule/dist/forges_nodule.wasm").toString(),
      ]
      : []
  }`;
}

if (!buildOnly && !uiOnly) {
  let fixtureText: string;
  const externalRelay = Deno.env.get("RELAY_URL");
  if (externalRelay) {
    fixtureText = JSON.stringify({ relay_url: externalRelay });
  } else {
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
    fixtureText = first.slice(0, first.indexOf("\n"));
    globalThis.addEventListener("unload", () => relayStdin.close());
  }
  const parsedFixture = JSON.parse(fixtureText) as { relay_url?: string };
  const relayAllow = parsedFixture.relay_url
    ? (() => {
      const url = new URL(parsedFixture.relay_url);
      return ` http://${url.host} ws://${url.host}`;
    })()
    : "";

  // Backstop for the guest surface vocabulary (`clay_surface` value policy): if a URL-bearing value
  // ever slips past validation, the browser still refuses to fetch or run it. `img-src` also governs
  // CSS `url()` images, so a `style:` value that reached the DOM fetches nothing foreign.
  // `'wasm-unsafe-eval'` is what `WebAssembly.compile` of the host and every guest component needs.
  // `style-src-attr 'unsafe-inline'` is for the Dioxus interpreter writing per-property styles.
  // `form-action` and `base-uri` do not fall back to `default-src`, so they are set explicitly.
  // `connect-src` admits `'self'`, the local Iroh relay port so the node worker can sync across
  // browser origins, and GitHub's API for the bundled forge service's browser `#net` requests
  // (each is still admitted only by an explicit `#net` grant on the node). Every other origin
  // remains blocked.
  const contentSecurityPolicy = [
    "default-src 'none'",
    "script-src 'self' 'wasm-unsafe-eval'",
    `connect-src 'self'${relayAllow} https://api.github.com`,
    "img-src 'self' blob: data:",
    "font-src 'self'",
    "style-src 'self'",
    "style-src-elem 'self'",
    "style-src-attr 'unsafe-inline'",
    "form-action 'none'",
    "base-uri 'none'",
    "object-src 'none'",
    "frame-src 'none'",
    "frame-ancestors 'none'",
    "worker-src 'self' blob:",
    "manifest-src 'self'",
  ].join("; ");

  const types: Record<string, string> = {
    ".css": "text/css; charset=utf-8",
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".json": "application/json",
    ".wasm": "application/wasm",
    ".webp": "image/webp",
    ".woff2": "font/woff2",
  };
  const headersFor = (contentType: string) => ({
    "content-type": contentType,
    "content-security-policy": contentSecurityPolicy,
    "referrer-policy": "no-referrer",
    "x-content-type-options": "nosniff",
  });
  const hostname = Deno.env.get("HOST") ?? "127.0.0.1";
  const port = Number(Deno.env.get("PORT") ?? "0");
  Deno.serve({ hostname, port }, async (request) => {
    const path = decodeURIComponent(new URL(request.url).pathname);
    if (path === "/fixture.json") {
      return new Response(fixtureText, {
        headers: headersFor("application/json"),
      });
    }
    const name = path === "/" || path === "/invite-unstable"
      ? "index.html"
      : path.slice(1);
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
      headers: headersFor(types[extension] ?? "application/octet-stream"),
    });
  });
}
